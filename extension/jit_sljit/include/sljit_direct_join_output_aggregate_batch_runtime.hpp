//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_direct_join_output_aggregate_batch_runtime.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_join_input_complementary_sum_api.hpp"

#include "sljit_dense_group_domain.hpp"
#include "sljit_direct_join_output_aggregate_state.hpp"
#include "sljit_grouped_aggregate_input_vector_groups.hpp"
#include "sljit_grouped_aggregate_input_vector_update_runtime.hpp"
#include "sljit_projection_aggregate_descriptor.hpp"
#include "sljit_region_runtime_state.hpp"
#include "sljit_region_runtime_trace.hpp"
#include "sljit_row_pointer_grouped_aggregate_update_runtime.hpp"
#include "sljit_string_set_complementary_sum_runtime.hpp"

namespace duckdb {

static bool SljitTryBuildDirectJoinOutputAggregateDenseDomain(const SljitDirectJoinOutputAggregateStrategy &strategy,
                                                              const SljitJoinProjectionAggregateDescriptor &descriptor,
                                                              ExecutionDenseGroupDomain &domain) {
	domain = ExecutionDenseGroupDomain();
	if (!strategy.source_distinct_counts || !strategy.source_min_values || !strategy.source_max_values ||
	    descriptor.group_sources.size() != 1) {
		return false;
	}
	auto &group_source = descriptor.group_sources[0];
	if (group_source.source_kind != ExecutionRowPointerGroupKeySourceKind::INPUT_VECTOR ||
	    group_source.input_vector_index >= descriptor.input_sources.size()) {
		return false;
	}
	if (group_source.cast_kind != ExecutionRowPointerGroupKeyCastKind::NONE &&
	    group_source.cast_kind != ExecutionRowPointerGroupKeyCastKind::INT64_TO_INT32) {
		return false;
	}
	auto &input_source = descriptor.input_sources[group_source.input_vector_index];
	if (input_source.kind != SljitJoinProjectionAggregateInputKind::HASH_JOIN_LHS_INPUT) {
		return false;
	}
	const auto source_idx = input_source.input_idx;
	if (source_idx >= strategy.source_distinct_counts->size() || source_idx >= strategy.source_min_values->size() ||
	    source_idx >= strategy.source_max_values->size()) {
		return false;
	}
	return SljitTryBuildDenseGroupDomainFromStats(
	    group_source.target_physical_type, (*strategy.source_distinct_counts)[source_idx],
	    (*strategy.source_min_values)[source_idx], (*strategy.source_max_values)[source_idx], domain);
}

static bool SljitExecutePendingRowPointerBatchUpdate(ExecutionRegionRuntime &runtime, idx_t aggregate_idx,
                                                     SljitExecutableRegionOp &aggregate_op,
                                                     SljitJoinProjectionAggregateDescriptor &descriptor,
                                                     SljitPendingRowPointerPayloadBatch &batch,
                                                     const vector<ExecutionRowPointerGroupKeySource> &group_sources) {
	return SljitTryExecuteNativeRowPointerGroupedAggregateUpdate(
	    runtime, runtime.ExecutionOperators(), *batch.scratch, aggregate_idx, aggregate_op, batch.columns,
	    batch.row_pointers, group_sources, descriptor.payload_source_indices, descriptor.payload_source_layout, true,
	    batch.source_key0_int64_to_int32_unchecked);
}

static bool SljitExecutePendingRowPointerBatchUpdate(ExecutionRegionRuntime &runtime, idx_t aggregate_idx,
                                                     SljitExecutableRegionOp &aggregate_op,
                                                     SljitJoinProjectionAggregateDescriptor &descriptor,
                                                     SljitPendingRowPointerClassBatch &batch,
                                                     const vector<ExecutionRowPointerGroupKeySource> &group_sources) {
	return SljitTryExecuteNativeRowPointerStringSetClassUpdate(
	    runtime, runtime.ExecutionOperators(), *batch.scratch, aggregate_idx, aggregate_op, batch.columns,
	    batch.row_pointers, group_sources, descriptor.payload_source_indices, true);
}

template <class LAYOUT>
static void SljitFlushPendingRowPointerBatch(ExecutionRegionRuntime &runtime, idx_t aggregate_idx,
                                             SljitExecutableRegionOp &aggregate_op,
                                             SljitJoinProjectionAggregateDescriptor &descriptor,
                                             SljitPendingRowPointerBatch<LAYOUT> &batch) {
	const auto pending_count = batch.Count();
	if (pending_count == 0) {
		return;
	}
	if (!batch.scratch) {
		throw InternalException("SLJIT batched direct row-pointer aggregate has no scratch state");
	}
	SljitApplyJoinProjectionGroupCastProofs(descriptor.group_sources, batch.source_key0_int64_to_int32_unchecked);
	auto batch_group_sources = descriptor.group_sources;
	SljitApplyInputVectorGroupBatchCastProofs(batch.columns, batch_group_sources, pending_count);
	SljitApplyRowPointerGroupBatchCastProofs(batch.row_pointers, batch_group_sources, pending_count);
	if (!SljitExecutePendingRowPointerBatchUpdate(runtime, aggregate_idx, aggregate_op, descriptor, batch,
	                                              batch_group_sources)) {
		throw InternalException("SLJIT batched direct row-pointer aggregate update failed");
	}
	RecordSljitRegionMaterializationElision(runtime, aggregate_op.Kind(),
	                                        "projection_aggregate.row_pointer_grouped_update", pending_count);
	batch.Reset();
}

static void SljitFlushPendingRowPointerAggregateBatch(ExecutionRegionRuntime &runtime, idx_t aggregate_idx,
                                                      SljitExecutableRegionOp &aggregate_op,
                                                      SljitJoinProjectionAggregateDescriptor &descriptor,
                                                      SljitPendingRowPointerAggregateBatches &batches) {
	SljitFlushPendingRowPointerBatch(runtime, aggregate_idx, aggregate_op, descriptor, batches.payload);
	SljitFlushPendingRowPointerBatch(runtime, aggregate_idx, aggregate_op, descriptor, batches.classes);
}

//! Updates the aggregate with one chunk of the direct join output's aggregate inputs
static void SljitExecuteInputVectorAggregateBatch(ExecutionRegionRuntime &runtime, SljitRegionExecutionScratch &scratch,
                                                  idx_t aggregate_idx, SljitExecutableRegionOp &aggregate_op,
                                                  SljitDirectJoinOutputAggregateStrategy &strategy,
                                                  DataChunk &aggregate_input,
                                                  bool source_key0_int64_to_int32_unchecked) {
	const auto count = aggregate_input.size();
	auto batch_group_sources = strategy.descriptor.group_sources;
	SljitApplyInputVectorGroupBatchCastProofs(aggregate_input, batch_group_sources, count);
	ExecutionDenseGroupDomain dense_domain;
	optional_ptr<const ExecutionDenseGroupDomain> dense_domain_ptr;
	if (SljitTryBuildDirectJoinOutputAggregateDenseDomain(strategy, strategy.descriptor, dense_domain)) {
		dense_domain_ptr = &dense_domain;
		RecordSljitRegionRuntimePath(runtime, aggregate_op.Kind(), "projection_aggregate.dense_group_domain", count);
	}
	string input_vector_failure;
	if (!strategy.pending_preaggregated_groups) {
		strategy.pending_preaggregated_groups = make_shared_ptr<SljitPendingPreaggregatedPrimitiveGroupBatch>();
	}
	strategy.pending_preaggregated_scratch = &scratch;
	if (!SljitTryExecuteNativeInputVectorGroupedAggregateUpdate(
	        runtime, runtime.ExecutionOperators(), scratch, aggregate_idx, aggregate_op, aggregate_input,
	        batch_group_sources, strategy.descriptor.payload_source_indices, strategy.descriptor.payload_source_layout,
	        true, source_key0_int64_to_int32_unchecked, dense_domain_ptr, optional_ptr<string>(&input_vector_failure),
	        optional_ptr<SljitPendingPreaggregatedPrimitiveGroupBatch>(strategy.pending_preaggregated_groups.get()))) {
		throw InternalException("SLJIT batched direct input-vector aggregate update failed: %s",
		                        input_vector_failure.empty() ? "unknown" : input_vector_failure.c_str());
	}
	RecordSljitRegionMaterializationElision(runtime, aggregate_op.Kind(),
	                                        "projection_aggregate.input_vector_grouped_update", count);
}

static void SljitFlushPendingInputVectorAggregateBatch(ExecutionRegionRuntime &runtime,
                                                       SljitRegionExecutionScratch &scratch, idx_t aggregate_idx,
                                                       SljitExecutableRegionOp &aggregate_op,
                                                       SljitDirectJoinOutputAggregateStrategy &strategy) {
	auto &batch = strategy.pending_input_vector_batch;
	if (batch.Count() == 0) {
		return;
	}
	if (batch.key_dictionary) {
		batch.input.data[strategy.descriptor.group_sources[0].input_vector_index].Dictionary(
		    batch.key_dictionary, batch.key_selection, batch.Count());
	}
	SljitExecuteInputVectorAggregateBatch(runtime, scratch, aggregate_idx, aggregate_op, strategy, batch.input,
	                                      batch.source_key0_int64_to_int32_unchecked);
	batch.Reset();
}

static optional_ptr<const SljitStringSetComplementarySumDescriptor>
SljitGetDirectJoinOutputStringSetClassification(SljitDirectJoinOutputAggregateStrategy &strategy,
                                                SljitExecutableRegionOp &aggregate_op, DataChunk &aggregate_input) {
	auto &descriptor = strategy.descriptor;
	if (!strategy.string_set_classification_checked ||
	    strategy.string_set_classification_payload_sources != descriptor.payload_source_indices) {
		strategy.string_set_classification_checked = true;
		strategy.string_set_classification_payload_sources = descriptor.payload_source_indices;
		strategy.string_set_classification_ready = SljitTryBindStringSetComplementarySumDescriptor(
		    aggregate_op, descriptor.payload_source_indices, strategy.string_set_classification);
	}
	if (!strategy.string_set_classification_ready ||
	    !ExecutionRowPointerGroupKeySourcesAreRowPointerFields(descriptor.group_sources) ||
	    !SljitStringSetComplementarySumInputIsVarchar(aggregate_input, strategy.string_set_classification)) {
		return nullptr;
	}
	return &strategy.string_set_classification;
}

static void SljitAppendStringSetClasses(SljitPendingRowPointerClassBatch &batch,
                                        const SljitStringSetComplementarySumDescriptor &classification,
                                        DataChunk &aggregate_input) {
	auto &classes = batch.columns;
	auto &target = classes.data[0];
	const auto old_count = classes.size();
	const auto append_count = aggregate_input.size();
	auto target_data = FlatVector::GetDataMutable<uint8_t>(target);
	auto &target_validity = FlatVector::ValidityMutable(target);
	UnifiedVectorFormat predicate_format;
	aggregate_input.data[classification.predicate_source_idx].ToUnifiedFormat(predicate_format);
	auto predicate_data = UnifiedVectorFormat::GetData<string_t>(predicate_format);
	auto predicate_sel = predicate_format.sel;
	auto &predicate_validity = predicate_format.validity;
	for (idx_t idx = 0; idx < append_count; idx++) {
		const auto target_idx = old_count + idx;
		const auto predicate_idx = predicate_sel->get_index(idx);
		if (!predicate_validity.RowIsValid(predicate_idx)) {
			target_validity.SetInvalid(target_idx);
			target_data[target_idx] = 0;
			continue;
		}
		target_validity.SetValid(target_idx);
		auto predicate = predicate_data[predicate_idx];
		target_data[target_idx] =
		    SljitStringEqualsConstant(predicate, classification.constants[0], classification.signatures[0]) ||
		            SljitStringEqualsConstant(predicate, classification.constants[1], classification.signatures[1])
		        ? 1
		        : 0;
	}
	classes.SetChildCardinality(old_count + append_count);
}

static void SljitAppendPayloadSources(SljitPendingRowPointerPayloadBatch &batch, DataChunk &aggregate_input) {
	if (batch.columns.ColumnCount() == 0) {
		batch.columns.SetChildCardinality(batch.Count() + aggregate_input.size());
		return;
	}
	batch.columns.Append(aggregate_input, VectorAppendMode::ERROR_ON_NO_SPACE);
}

static void SljitAppendPendingInputVectorAggregateBatch(ExecutionRegionRuntime &runtime, idx_t aggregate_idx,
                                                        SljitExecutableRegionOp &aggregate_op,
                                                        SljitDirectJoinOutputAggregateStrategy &strategy,
                                                        SljitRegionExecutionScratch &scratch,
                                                        DataChunk &aggregate_input,
                                                        bool source_key0_int64_to_int32_unchecked) {
	auto &batch = strategy.pending_input_vector_batch;
	batch.scratch = &scratch;
	batch.Ensure(runtime.GetAllocator(), strategy.descriptor);
	if (batch.Count() != 0 && batch.source_key0_int64_to_int32_unchecked != source_key0_int64_to_int32_unchecked) {
		SljitFlushPendingInputVectorAggregateBatch(runtime, scratch, aggregate_idx, aggregate_op, strategy);
		batch.Ensure(runtime.GetAllocator(), strategy.descriptor);
	}
	batch.source_key0_int64_to_int32_unchecked = source_key0_int64_to_int32_unchecked;
	// the batch gathers small chunks into a vector's worth of rows: a chunk of half a vector or more updates the
	// aggregate as it is when nothing waits. A key that resolves its groups once per dictionary entry keeps its
	// dictionary: the batch gathers the rows' entries and copies the other columns, and rows of another dictionary, or
	// none, flush it first
	const auto append_count = aggregate_input.size();
	if (batch.Count() == 0 && append_count * 2 >= STANDARD_VECTOR_SIZE) {
		SljitExecuteInputVectorAggregateBatch(runtime, scratch, aggregate_idx, aggregate_op, strategy, aggregate_input,
		                                      source_key0_int64_to_int32_unchecked);
		return;
	}
	if (SljitInputVectorGroupKeyResolvesPerEntry(aggregate_input, strategy.descriptor.group_sources)) {
		const auto key_column = strategy.descriptor.group_sources[0].input_vector_index;
		auto &key = aggregate_input.data[key_column];
		auto key_dictionary = key.BufferMutable().Cast<DictionaryBuffer>().GetEntryPtr();
		if (batch.Count() != 0 &&
		    (batch.key_dictionary != key_dictionary || batch.Count() + append_count > STANDARD_VECTOR_SIZE)) {
			SljitFlushPendingInputVectorAggregateBatch(runtime, scratch, aggregate_idx, aggregate_op, strategy);
			batch.Ensure(runtime.GetAllocator(), strategy.descriptor);
			batch.source_key0_int64_to_int32_unchecked = source_key0_int64_to_int32_unchecked;
		}
		const auto offset = batch.Count();
		for (idx_t column = 0; column < aggregate_input.ColumnCount(); column++) {
			if (column != key_column) {
				VectorOperations::Copy(aggregate_input.data[column], batch.input.data[column], append_count, 0, offset);
			}
		}
		auto &entries = DictionaryVector::SelVector(key);
		for (idx_t row_idx = 0; row_idx < append_count; row_idx++) {
			batch.key_selection.set_index(offset + row_idx, entries.get_index(row_idx));
		}
		batch.key_dictionary = std::move(key_dictionary);
		batch.input.SetChildCardinality(offset + append_count);
		if (batch.Count() == STANDARD_VECTOR_SIZE) {
			SljitFlushPendingInputVectorAggregateBatch(runtime, scratch, aggregate_idx, aggregate_op, strategy);
		}
		return;
	}
	if (batch.key_dictionary) {
		SljitFlushPendingInputVectorAggregateBatch(runtime, scratch, aggregate_idx, aggregate_op, strategy);
		batch.Ensure(runtime.GetAllocator(), strategy.descriptor);
		batch.source_key0_int64_to_int32_unchecked = source_key0_int64_to_int32_unchecked;
	}
	if (batch.Count() + aggregate_input.size() > STANDARD_VECTOR_SIZE) {
		SljitFlushPendingInputVectorAggregateBatch(runtime, scratch, aggregate_idx, aggregate_op, strategy);
		batch.Ensure(runtime.GetAllocator(), strategy.descriptor);
		batch.source_key0_int64_to_int32_unchecked = source_key0_int64_to_int32_unchecked;
	}
	batch.input.Append(aggregate_input, VectorAppendMode::ERROR_ON_NO_SPACE);
	if (batch.Count() == STANDARD_VECTOR_SIZE) {
		SljitFlushPendingInputVectorAggregateBatch(runtime, scratch, aggregate_idx, aggregate_op, strategy);
	}
}

template <class LAYOUT, class APPEND_COLUMNS>
static void SljitAppendPendingRowPointerBatch(ExecutionRegionRuntime &runtime, idx_t aggregate_idx,
                                              SljitExecutableRegionOp &aggregate_op,
                                              SljitJoinProjectionAggregateDescriptor &descriptor,
                                              SljitPendingRowPointerBatch<LAYOUT> &batch,
                                              SljitRegionExecutionScratch &scratch, idx_t append_count,
                                              Vector &row_pointers, bool source_key0_int64_to_int32_unchecked,
                                              APPEND_COLUMNS append_columns) {
	batch.scratch = &scratch;
	batch.Ensure(runtime.GetAllocator(), descriptor);
	if (batch.Count() != 0 && (batch.source_key0_int64_to_int32_unchecked != source_key0_int64_to_int32_unchecked ||
	                           batch.Count() + append_count > STANDARD_VECTOR_SIZE)) {
		SljitFlushPendingRowPointerBatch(runtime, aggregate_idx, aggregate_op, descriptor, batch);
	}
	batch.source_key0_int64_to_int32_unchecked = source_key0_int64_to_int32_unchecked;
	append_columns(batch);
	batch.row_pointers.Append(row_pointers, append_count, VectorAppendMode::ERROR_ON_NO_SPACE);
}

static void SljitAppendPendingRowPointerAggregateBatch(
    ExecutionRegionRuntime &runtime, idx_t aggregate_idx, SljitExecutableRegionOp &aggregate_op,
    SljitJoinProjectionAggregateDescriptor &descriptor, SljitPendingRowPointerAggregateBatches &batches,
    SljitRegionExecutionScratch &scratch, DataChunk &aggregate_input, Vector &row_pointers,
    bool source_key0_int64_to_int32_unchecked,
    optional_ptr<const SljitStringSetComplementarySumDescriptor> classification) {
	const auto append_count = aggregate_input.size();
	if (classification) {
		SljitFlushPendingRowPointerBatch(runtime, aggregate_idx, aggregate_op, descriptor, batches.payload);
		SljitAppendPendingRowPointerBatch(runtime, aggregate_idx, aggregate_op, descriptor, batches.classes, scratch,
		                                  append_count, row_pointers, source_key0_int64_to_int32_unchecked,
		                                  [&](SljitPendingRowPointerClassBatch &batch) {
			                                  SljitAppendStringSetClasses(batch, *classification, aggregate_input);
		                                  });
		return;
	}
	SljitFlushPendingRowPointerBatch(runtime, aggregate_idx, aggregate_op, descriptor, batches.classes);
	SljitAppendPendingRowPointerBatch(
	    runtime, aggregate_idx, aggregate_op, descriptor, batches.payload, scratch, append_count, row_pointers,
	    source_key0_int64_to_int32_unchecked,
	    [&](SljitPendingRowPointerPayloadBatch &batch) { SljitAppendPayloadSources(batch, aggregate_input); });
}

static void SljitFlushPendingDirectInputVectorAggregate(ExecutionRegionRuntime &runtime,
                                                        SljitExecutableRegionOp &aggregate_op,
                                                        SljitDirectJoinOutputAggregateStrategy &strategy) {
	if (strategy.pending_input_vector_batch.Count() != 0) {
		if (!strategy.pending_input_vector_batch.scratch) {
			throw InternalException("SLJIT batched direct input-vector aggregate has no scratch state");
		}
		SljitFlushPendingInputVectorAggregateBatch(runtime, *strategy.pending_input_vector_batch.scratch,
		                                           strategy.aggregate_idx, aggregate_op, strategy);
	}
	if (strategy.pending_preaggregated_groups && strategy.pending_preaggregated_groups->HasPending()) {
		if (!strategy.pending_preaggregated_scratch) {
			throw InternalException("SLJIT pending direct preaggregation has no scratch state");
		}
		auto &scratch = *strategy.pending_preaggregated_scratch;
		auto &binding = scratch.SinkBinding(strategy.aggregate_idx);
		if (!binding.ready || !binding.aggregate_update.ready || !binding.aggregate_update.grouped_state.ready ||
		    !binding.aggregate_update.grouped_state.state) {
			throw InternalException("SLJIT pending direct input-vector preaggregation has no grouped state");
		}
		if (!SljitFlushPendingPreaggregatedPrimitiveGroups(runtime, scratch, strategy.aggregate_idx, aggregate_op,
		                                                   *strategy.pending_preaggregated_groups,
		                                                   binding.aggregate_update.grouped_state)) {
			throw InternalException("SLJIT pending direct preaggregation flush failed");
		}
	}
}

static void SljitFlushDirectJoinOutputAggregate(ExecutionRegionRuntime &runtime, vector<SljitExecutableRegionOp> &ops,
                                                optional_ptr<SljitDirectJoinOutputAggregateStrategy> strategy_ptr) {
	if (!strategy_ptr) {
		return;
	}
	auto &strategy = *strategy_ptr;
	if (strategy.aggregate_idx >= ops.size()) {
		throw InternalException("SLJIT direct join-output aggregate index is out of range");
	}
	auto &aggregate_op = ops[strategy.aggregate_idx];
	if (!SljitFlushJoinInputComplementarySumAccumulator(runtime, aggregate_op, strategy)) {
		throw InternalException("SLJIT join-input complementary accumulator flush failed");
	}
	SljitFlushPendingDirectInputVectorAggregate(runtime, aggregate_op, strategy);
	SljitFlushPendingRowPointerAggregateBatch(runtime, strategy.aggregate_idx, aggregate_op, strategy.descriptor,
	                                          strategy.pending_batch);
}

} // namespace duckdb
