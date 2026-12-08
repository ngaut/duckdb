//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_grouped_update_runtime.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_grouped_aggregate_input_vector_groups.hpp"
#include "sljit_grouped_update_sources.hpp"
#include "sljit_grouped_aggregate_input_vector_update_runtime.hpp"
#include "sljit_pending_preaggregated_group_batch_runtime.hpp"

#include "duckdb/common/vector/dictionary_vector.hpp"

namespace duckdb {

//! One thread's update of one grouped aggregate from batches whose group keys are columns of the batch. It owns what
//! spans batches: the small batches it gathers into a vector's worth of rows, and the pre-aggregated groups of key runs
//! waiting to reach the table, with the contract they keep with it (a proven-unique append). Every path that updates
//! an aggregate from such batches goes through one, so what the update decides about the aggregate it decides once
class SljitGroupedUpdate {
public:
	//! Updates the aggregate with a batch. The batch gathers small batches into a vector's worth of rows: a batch of
	//! half a vector or more updates the aggregate as it is when nothing waits. A key that resolves its groups once per
	//! dictionary entry keeps its dictionary: the gathered rows keep their entries and copy the other columns, and rows
	//! of another dictionary, or none, flush what waits first. False, with a reason, when the update cannot take it
	bool Consume(ExecutionRegionRuntime &runtime, SljitRegionExecutionScratch &scratch, idx_t op_idx,
	             SljitExecutableRegionOp &op, DataChunk &input, const SljitGroupedUpdateSources &sources,
	             bool source_key0_int64_to_int32_unchecked, string &failure) {
		scratch_ptr = &scratch;
		const auto count = input.size();
		if (gathered_count != 0 && gathered_unchecked != source_key0_int64_to_int32_unchecked &&
		    !FlushGathered(runtime, op_idx, op, sources, failure)) {
			return false;
		}
		if (gathered_count == 0 && count * 2 >= STANDARD_VECTOR_SIZE) {
			return Execute(runtime, scratch, op_idx, op, input, sources, source_key0_int64_to_int32_unchecked, failure);
		}
		const bool dictionary_key = SljitInputVectorGroupKeyResolvesPerEntry(input, *sources.group_sources);
		buffer_ptr<DictionaryEntry> key_dictionary;
		if (dictionary_key) {
			key_dictionary = input.data[KeyColumn(sources)].BufferMutable().Cast<DictionaryBuffer>().GetEntryPtr();
		}
		if (gathered_count != 0 &&
		    (gathered_key_dictionary != key_dictionary || gathered_count + count > STANDARD_VECTOR_SIZE) &&
		    !FlushGathered(runtime, op_idx, op, sources, failure)) {
			return false;
		}
		gathered.Ensure(runtime.GetAllocator(), input.GetTypes());
		// the gathered rows copy the columns the update reads: its keys' and payloads' (a dictionary key keeps its
		// entries instead)
		const auto key_column = dictionary_key ? KeyColumn(sources) : DConstants::INVALID_INDEX;
		for (idx_t column = 0; column < input.ColumnCount(); column++) {
			if (column != key_column && SourcesRead(sources, column)) {
				VectorOperations::Copy(input.data[column], gathered.chunk.data[column], count, 0, gathered_count);
			}
		}
		if (dictionary_key) {
			auto &entries = DictionaryVector::SelVector(input.data[key_column]);
			for (idx_t row_idx = 0; row_idx < count; row_idx++) {
				key_selection.set_index(gathered_count + row_idx, entries.get_index(row_idx));
			}
		}
		gathered_key_dictionary = std::move(key_dictionary);
		gathered_unchecked = source_key0_int64_to_int32_unchecked;
		gathered_count += count;
		gathered.chunk.SetChildCardinality(gathered_count);
		if (gathered_count == STANDARD_VECTOR_SIZE) {
			return FlushGathered(runtime, op_idx, op, sources, failure);
		}
		return true;
	}

	//! Updates the aggregate with every row the update still holds: the gathered batch, then the pre-aggregated groups
	bool Flush(ExecutionRegionRuntime &runtime, idx_t op_idx, SljitExecutableRegionOp &op,
	           const SljitGroupedUpdateSources &sources, string &failure) {
		if (!FlushGathered(runtime, op_idx, op, sources, failure)) {
			return false;
		}
		if (!pending.HasPending()) {
			return true;
		}
		auto &grouped_state = GroupedState(op_idx);
		if (!SljitFlushPendingPreaggregatedPrimitiveGroups(runtime, *scratch_ptr, op_idx, op, pending, grouped_state)) {
			failure = "pending_preaggregated_flush";
			return false;
		}
		return true;
	}

	//! DuckDB's sink takes the aggregate's next rows and looks their groups up: every held row reaches the table first,
	//! and groups appended without a lookup make the table rehash them at the end
	bool BeginNativeDelegation(ExecutionRegionRuntime &runtime, idx_t op_idx, SljitExecutableRegionOp &op,
	                           const SljitGroupedUpdateSources &sources, string &failure) {
		if (!Flush(runtime, op_idx, op, sources, failure)) {
			return false;
		}
		if (pending.proven_unique_append_active) {
			SljitInvalidateProvenUniqueAppendContract(runtime, op, pending, GroupedState(op_idx));
		}
		return true;
	}

	//! The pre-aggregated groups waiting to reach the table, for producers that pre-aggregate their own rows
	SljitPendingPreaggregatedPrimitiveGroupBatch &Pending(SljitRegionExecutionScratch &scratch) {
		scratch_ptr = &scratch;
		return pending;
	}

	//! Whether the update pre-aggregates its key runs: undecided until its first batch samples them
	SljitPendingRunStrategy RunStrategy() const {
		return pending.run_strategy;
	}

	//! Decides, before a row arrived, that the update has no key runs to pre-aggregate
	void DecideNoRuns() {
		pending.run_strategy = SljitPendingRunStrategy::BUFFERED;
	}

	bool HoldsRows() const {
		return gathered_count != 0 || pending.HasPending();
	}

private:
	static bool SourcesRead(const SljitGroupedUpdateSources &sources, idx_t column) {
		for (auto &source : *sources.group_sources) {
			if (source.source_kind == ExecutionRowPointerGroupKeySourceKind::INPUT_VECTOR &&
			    source.input_vector_index == column) {
				return true;
			}
		}
		for (auto source_idx : *sources.payload_source_indices) {
			if (source_idx == column) {
				return true;
			}
		}
		return false;
	}

	static idx_t KeyColumn(const SljitGroupedUpdateSources &sources) {
		return (*sources.group_sources)[0].input_vector_index;
	}

	ExecutionGroupedAggregateStateAddressBinding &GroupedState(idx_t op_idx) {
		if (!scratch_ptr) {
			throw InternalException("SLJIT grouped update holds rows without its scratch state");
		}
		auto &binding = scratch_ptr->SinkBinding(op_idx);
		if (!binding.ready || !binding.aggregate_update.ready || !binding.aggregate_update.grouped_state.ready ||
		    !binding.aggregate_update.grouped_state.state) {
			throw InternalException("SLJIT grouped update holds rows without a grouped state");
		}
		return binding.aggregate_update.grouped_state;
	}

	bool FlushGathered(ExecutionRegionRuntime &runtime, idx_t op_idx, SljitExecutableRegionOp &op,
	                   const SljitGroupedUpdateSources &sources, string &failure) {
		if (gathered_count == 0) {
			return true;
		}
		auto &batch = gathered.chunk;
		if (gathered_key_dictionary) {
			batch.data[KeyColumn(sources)].Dictionary(gathered_key_dictionary, key_selection, gathered_count);
		}
		const auto updated = Execute(runtime, *scratch_ptr, op_idx, op, batch, sources, gathered_unchecked, failure);
		batch.Reset();
		gathered_count = 0;
		gathered_unchecked = false;
		gathered_key_dictionary.reset();
		return updated;
	}

	bool Execute(ExecutionRegionRuntime &runtime, SljitRegionExecutionScratch &scratch, idx_t op_idx,
	             SljitExecutableRegionOp &op, DataChunk &input, const SljitGroupedUpdateSources &sources,
	             bool source_key0_int64_to_int32_unchecked, string &failure) {
		batch_group_sources = *sources.group_sources;
		SljitApplyInputVectorGroupBatchCastProofs(input, batch_group_sources, input.size());
		if (!SljitTryExecuteNativeInputVectorGroupedAggregateUpdate(
		        runtime, runtime.ExecutionOperators(), scratch, op_idx, op, input, batch_group_sources,
		        *sources.payload_source_indices, sources.payload_source_layout, true,
		        source_key0_int64_to_int32_unchecked, sources.dense_domain, optional_ptr<string>(&failure),
		        optional_ptr<SljitPendingPreaggregatedPrimitiveGroupBatch>(&pending),
		        sources.payload_source_not_null)) {
			if (failure.empty()) {
				failure = "unknown";
			}
			return false;
		}
		RecordSljitRegionMaterializationElision(runtime, op.Kind(), sources.elision_path, input.size());
		return true;
	}

private:
	optional_ptr<SljitRegionExecutionScratch> scratch_ptr;
	SljitPendingPreaggregatedPrimitiveGroupBatch pending;
	SljitDataChunkBatch gathered;
	idx_t gathered_count = 0;
	bool gathered_unchecked = false;
	buffer_ptr<DictionaryEntry> gathered_key_dictionary;
	SelectionVector key_selection {STANDARD_VECTOR_SIZE};
	vector<ExecutionRowPointerGroupKeySource> batch_group_sources;
};

} // namespace duckdb
