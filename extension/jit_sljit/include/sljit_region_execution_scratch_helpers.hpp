//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_region_execution_scratch_helpers.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_group_key_runs.hpp"
#include "sljit_hash_join_runtime.hpp"
#include "sljit_grouped_reduction_lane.hpp"
#include "sljit_region_adapter_scratch.hpp"
#include "sljit_region_executable.hpp"
#include "sljit_region_runtime_source.hpp"
#include "sljit_scratch_access.hpp"

#include "duckdb/common/allocator.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/types/hugeint.hpp"
#include "duckdb/common/types/vector.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/execution/execution_operator_runtime.hpp"

#include <array>

namespace duckdb {

struct SljitFlatHashJoinKeySourceDataDispatch {
	Vector &source;
	const_data_ptr_t data = nullptr;

	template <class T>
	void Execute() {
		data = reinterpret_cast<const_data_ptr_t>(FlatVector::GetData<T>(source));
	}
};

static const_data_ptr_t SljitFlatHashJoinKeySourceData(Vector &source, SljitNativeHashJoinKeyKind kind) {
	SljitFlatHashJoinKeySourceDataDispatch dispatch {source};
	if (!SljitDispatchHashJoinKeyKind(kind, dispatch)) {
		throw InternalException("Unknown SLJIT native hash join key kind");
	}
	return dispatch.data;
}

//! The cached hashes of a key's dictionary entries, where the key is a storage dictionary over flat entries whose
//! hashes DuckDB caches (its unified format then selects the entries and their hashes alike)
static const hash_t *SljitCachedDictionaryHashes(Vector &key) {
	if (key.GetVectorType() != VectorType::DICTIONARY_VECTOR || !DictionaryVector::CanCacheHashes(key) ||
	    DictionaryVector::Child(key).GetVectorType() != VectorType::FLAT_VECTOR) {
		return nullptr;
	}
	return FlatVector::GetData<hash_t>(DictionaryVector::GetCachedHashes(key));
}

struct SljitHashJoinProbeSourceScratch {
	void Resize(idx_t key_count) {
		sources.Resize(key_count);
	}

	bool Prepare(DataChunk &input, const SljitNativeHashJoinProbePlan &plan) {
		if (sources.Count() != plan.keys.size()) {
			throw InternalException("SLJIT native hash join probe key scratch width mismatch");
		}
		bool source_key0_int64_to_int32 = false;
		key0_hashes = nullptr;
		for (idx_t key_idx = 0; key_idx < plan.keys.size(); key_idx++) {
			auto &key = plan.keys[key_idx];
			auto &source_vector = input.data[key.key_input_index];
			if (key_idx == 0) {
				key0_hashes = SljitCachedDictionaryHashes(source_vector);
			}
			if (SljitHashJoinKeyCanUseInt64SourceForInt32Key(key_idx, key.key_kind,
			                                                 source_vector.GetType().InternalType())) {
				if (source_vector.GetVectorType() == VectorType::FLAT_VECTOR &&
				    sources.PrepareFlatSource(
				        input, key.key_input_index, key_idx,
				        reinterpret_cast<const_data_ptr_t>(FlatVector::GetData<int64_t>(source_vector)), input.size(),
				        "SLJIT native hash join probe key source is out of range", key.source_known_not_null)) {
					source_key0_int64_to_int32 = true;
					continue;
				}
				auto &format = sources.PrepareFormat(input, key.key_input_index, key_idx,
				                                     "SLJIT native hash join probe key source is out of range");
				sources.SetData(key_idx,
				                reinterpret_cast<const_data_ptr_t>(UnifiedVectorFormat::GetData<int64_t>(format)));
				source_key0_int64_to_int32 = true;
			} else {
				if (source_vector.GetVectorType() == VectorType::FLAT_VECTOR &&
				    sources.PrepareFlatSource(input, key.key_input_index, key_idx,
				                              SljitFlatHashJoinKeySourceData(source_vector, key.key_kind), input.size(),
				                              "SLJIT native hash join probe key source is out of range",
				                              key.source_known_not_null)) {
					continue;
				}
				auto &format = sources.PrepareFormat(input, key.key_input_index, key_idx,
				                                     "SLJIT native hash join probe key source is out of range");
				sources.SetData(key_idx, NativeHashJoinKeySourceData(format, key.key_kind));
			}
			sources.FinishSource(key_idx, nullptr, input.size(), key.source_known_not_null);
		}
		return source_key0_int64_to_int32;
	}

	const_data_ptr_t *DataArray() {
		return sources.DataArray();
	}

	const hash_t *Key0Hashes() const {
		return key0_hashes;
	}

	const sel_t **SelectionArrayOrNull() {
		return sources.SelectionArrayOrNull();
	}

	const validity_t **ValidityArrayOrNull() {
		return sources.ValidityArrayOrNull();
	}

	bool HasCommonSelection() const {
		return sources.HasCommonSelection();
	}

	SljitHashJoinBloomFilterVerdict &BloomFilterVerdict() {
		return bloom_filter_verdict;
	}

	SljitTimedChoice &MarkProbeChoice() {
		return mark_probe_choice;
	}

	//! A probe's lists of rows and their build rows: allocated on first use, STANDARD_VECTOR_SIZE entries each
	void PrepareProbeLists(SljitNativeRegularHashJoinProbeInput &input) {
		if (!probe_rows) {
			probe_rows = make_unsafe_uniq_array_uninitialized<sel_t>(STANDARD_VECTOR_SIZE);
			probe_pointers = make_unsafe_uniq_array_uninitialized<data_ptr_t>(STANDARD_VECTOR_SIZE);
		}
		input.probe_rows = probe_rows.get();
		input.probe_pointers = probe_pointers.get();
	}

private:
	SljitSourceVectorScratch sources;
	const hash_t *key0_hashes = nullptr;
	unsafe_unique_array<sel_t> probe_rows;
	unsafe_unique_array<data_ptr_t> probe_pointers;
	SljitHashJoinBloomFilterVerdict bloom_filter_verdict;
	SljitTimedChoice mark_probe_choice;
};

struct SljitDirectAggregateUpdateTracker {
	explicit SljitDirectAggregateUpdateTracker(idx_t miss_limit_p) : miss_limit(miss_limit_p) {
	}

	bool Disabled() const {
		return disabled;
	}

	void Record(bool updated) {
		if (updated) {
			misses = 0;
			return;
		}
		if (++misses >= miss_limit) {
			disabled = true;
		}
	}

	bool disabled = false;
	idx_t misses = 0;
	idx_t miss_limit;
};

enum class SljitBoundGroupedAggregateStrategy : uint8_t {
	UNBOUND,
	PERFECT_HASH_FUSED,
	GROUPED_STATE_FUSED,
	GROUPED_STATE_PER_PAYLOAD
};

struct SljitBoundGroupedPrimitiveAggregateUpdate {
	bool IsBound() const {
		return strategy != SljitBoundGroupedAggregateStrategy::UNBOUND;
	}
	idx_t op_idx = DConstants::INVALID_INDEX;
	optional_ptr<SljitExecutableRegionOp> op;
	optional_ptr<const vector<SljitAggregatePayloadDescriptor>> payload_descriptors;
	optional_ptr<const vector<const ExecutionPrimitiveAggregateUpdateLane *>> payload_lanes;
	optional_ptr<const vector<SljitGroupedReductionLaneBinding>> reduction_lanes;
	optional_ptr<SljitAggregatePayloadAdapterScratch> payload_scratch;
	optional_ptr<ExecutionGroupedAggregateStateAddressBinding> grouped_state;
	SljitBoundGroupedAggregateStrategy strategy = SljitBoundGroupedAggregateStrategy::UNBOUND;
};

struct SljitAggregateOperatorScratch {
	unique_ptr<Vector> state_addresses;
	unique_ptr<DataChunk> preaggregated_groups;
	unique_ptr<DataChunk> preaggregated_group_slice;
	unique_ptr<Vector> preaggregated_row_pointers;
	SljitPreaggregatedPrimitiveAggregateScratch preaggregate_scratch;
	SljitPreaggregatedPrimitiveAggregateScratch preaggregate_scratch_slice;
	SljitGroupKeyRuns group_key_runs;
	SljitAggregatePayloadAdapterScratch payload_scratch;
	//! the payload stage's chunks: the slots its computed lanes read, and the staged lanes (the input columns, then the
	//! computed lanes); each computed lane's scratch; the staged column of each aggregate's lane
	unique_ptr<DataChunk> payload_stage_slots;
	unique_ptr<DataChunk> payload_stage_chunk;
	vector<SljitExpressionAdapterScratch> payload_stage_lanes;
	vector<idx_t> payload_stage_columns;
	vector<const ExecutionPrimitiveAggregateUpdateLane *> payload_lanes;
	bool payload_lanes_ready = false;
	optional_ptr<const ExecutionPrimitiveAggregateUpdateLane> count_one_lane;
	vector<SljitGroupedReductionLaneBinding> grouped_reduction_lanes;
	bool grouped_reduction_lanes_ready = false;
	SljitDirectAggregateUpdateTracker direct_new {8};
	SljitDirectAggregateUpdateTracker direct_append_new {2};
	SljitDirectAggregateUpdateTracker row_pointer_preaggregate {8};
	SljitBoundGroupedPrimitiveAggregateUpdate bound_grouped_update;
};

struct SljitAggregateUpdateScratchState {
	void Resize(idx_t count) {
		operators.resize(count);
	}

	Vector &StateAddresses(idx_t op_idx) {
		auto &state = Operator(op_idx);
		if (!state.state_addresses) {
			throw InternalException("SLJIT aggregate update has no grouped state-address scratch");
		}
		return *state.state_addresses;
	}

	SljitAggregatePayloadAdapterScratch &PayloadScratch(idx_t op_idx) {
		return Operator(op_idx).payload_scratch;
	}

	SljitBoundGroupedPrimitiveAggregateUpdate &BoundGroupedUpdate(idx_t op_idx) {
		return Operator(op_idx).bound_grouped_update;
	}

	unique_ptr<DataChunk> &PayloadStageSlots(idx_t op_idx) {
		return Operator(op_idx).payload_stage_slots;
	}

	unique_ptr<DataChunk> &PayloadStageChunk(idx_t op_idx) {
		return Operator(op_idx).payload_stage_chunk;
	}

	vector<idx_t> &PayloadStageColumns(idx_t op_idx) {
		return Operator(op_idx).payload_stage_columns;
	}

	SljitExpressionAdapterScratch &PayloadStageLane(idx_t op_idx, idx_t lane_idx) {
		auto &state = Operator(op_idx);
		if (lane_idx >= state.payload_stage_lanes.size()) {
			throw InternalException("SLJIT aggregate payload stage has no scratch for a computed lane");
		}
		return state.payload_stage_lanes[lane_idx];
	}

	DataChunk &PreaggregatedGroups(idx_t op_idx) {
		auto &state = Operator(op_idx);
		if (!state.preaggregated_groups) {
			throw InternalException("SLJIT aggregate update has no preaggregated group scratch");
		}
		return *state.preaggregated_groups;
	}

	DataChunk &PreaggregatedGroupSlice(idx_t op_idx) {
		auto &state = Operator(op_idx);
		if (!state.preaggregated_group_slice) {
			throw InternalException("SLJIT aggregate update has no preaggregated group slice scratch");
		}
		return *state.preaggregated_group_slice;
	}

	Vector &PreaggregatedRowPointers(idx_t op_idx) {
		auto &state = Operator(op_idx);
		if (!state.preaggregated_row_pointers) {
			throw InternalException("SLJIT aggregate update has no preaggregated row-pointer scratch");
		}
		return *state.preaggregated_row_pointers;
	}

	SljitPreaggregatedPrimitiveAggregateScratch &PreaggregateScratch(idx_t op_idx) {
		return Operator(op_idx).preaggregate_scratch;
	}

	SljitPreaggregatedPrimitiveAggregateScratch &PreaggregateScratchSlice(idx_t op_idx) {
		return Operator(op_idx).preaggregate_scratch_slice;
	}

	SljitGroupKeyRuns &GroupKeyRuns(idx_t op_idx) {
		return Operator(op_idx).group_key_runs;
	}

	const vector<const ExecutionPrimitiveAggregateUpdateLane *> &
	PayloadLanes(idx_t op_idx, const vector<SljitAggregatePayloadDescriptor> &payload_descriptors,
	             const ExecutionPrimitiveAggregateUpdateBinding &primitive) {
		auto &state = Operator(op_idx);
		if (state.payload_lanes_ready) {
			return state.payload_lanes;
		}
		auto &lanes = state.payload_lanes;
		lanes.assign(payload_descriptors.size(), nullptr);
		for (idx_t payload_idx = 0; payload_idx < payload_descriptors.size(); payload_idx++) {
			auto aggregate_index = payload_descriptors[payload_idx].aggregate_index;
			auto lane = primitive.FindLane(aggregate_index);
			if (!lane) {
				throw InternalException("SLJIT aggregate primitive lane missing for aggregate %llu",
				                        static_cast<unsigned long long>(aggregate_index));
			}
			lanes[payload_idx] = lane;
		}
		state.payload_lanes_ready = true;
		if (lanes.size() == 1 && SljitAggregatePayloadDescriptorMatchesLane(payload_descriptors[0], *lanes[0]) &&
		    (lanes[0]->kind == AggregatePrimitiveUpdateKind::COUNT ||
		     lanes[0]->kind == AggregatePrimitiveUpdateKind::COUNT_STAR)) {
			state.count_one_lane = lanes[0];
		}
		return lanes;
	}

	optional_ptr<const ExecutionPrimitiveAggregateUpdateLane> CountOneLane(idx_t op_idx) const {
		auto &state = Operator(op_idx);
		D_ASSERT(state.payload_lanes_ready);
		return state.count_one_lane;
	}

	const vector<SljitGroupedReductionLaneBinding> &
	GroupedReductionLanes(idx_t op_idx, const ExecutionRegionAggregateContract &contract,
	                      const vector<SljitAggregatePayloadDescriptor> &payload_descriptors,
	                      const vector<const ExecutionPrimitiveAggregateUpdateLane *> &payload_lanes) {
		auto &state = Operator(op_idx);
		if (state.grouped_reduction_lanes_ready) {
			return state.grouped_reduction_lanes;
		}
		auto &lanes = state.grouped_reduction_lanes;
		if (!SljitTryBindGroupedReductionLanes(contract, payload_descriptors, payload_lanes, lanes)) {
			throw InternalException("SLJIT grouped aggregate reduction lane binding failed");
		}
		state.grouped_reduction_lanes_ready = true;
		return lanes;
	}

	bool DirectNewDisabled(idx_t op_idx) const {
		return Operator(op_idx).direct_new.Disabled();
	}

	void RecordDirectNewResult(idx_t op_idx, bool updated) {
		Operator(op_idx).direct_new.Record(updated);
	}

	bool DirectAppendNewDisabled(idx_t op_idx) const {
		return Operator(op_idx).direct_append_new.Disabled();
	}

	void RecordDirectAppendNewResult(idx_t op_idx, bool updated) {
		Operator(op_idx).direct_append_new.Record(updated);
	}

	bool RowPointerPreaggregateDisabled(idx_t op_idx) const {
		return Operator(op_idx).row_pointer_preaggregate.Disabled();
	}

	void RecordRowPointerPreaggregateResult(idx_t op_idx, bool updated) {
		Operator(op_idx).row_pointer_preaggregate.Record(updated);
	}

	void Initialize(Allocator &allocator, idx_t op_idx, const SljitExecutableRegionOp &op) {
		if (op_idx >= operators.size() || operators[op_idx]) {
			throw InternalException("SLJIT aggregate update scratch initialized more than once");
		}
		operators[op_idx] = make_uniq<SljitAggregateOperatorScratch>();
		if (!op.AggregateUpdate().plan.use_grouped_state_addresses) {
			return;
		}
		auto &state = *operators[op_idx];
		state.state_addresses = make_uniq<Vector>(LogicalType::POINTER);
		state.preaggregated_row_pointers = make_uniq<Vector>(LogicalType::POINTER);
		state.payload_stage_lanes.resize(op.AggregateUpdate().payload_stage.computed.size());
		auto &groups = op.AggregateUpdate().plan.sink_info.groups;
		if (groups.empty()) {
			return;
		}
		vector<LogicalType> group_types;
		group_types.reserve(groups.size());
		for (auto &group : groups) {
			group_types.push_back(group.type);
		}
		SljitInitializeScratchChunk(allocator, group_types, state.preaggregated_groups);
		SljitInitializeScratchChunk(allocator, group_types, state.preaggregated_group_slice);
	}

private:
	SljitAggregateOperatorScratch &Operator(idx_t op_idx) {
		if (op_idx >= operators.size() || !operators[op_idx]) {
			throw InternalException("SLJIT aggregate update has no operator scratch");
		}
		return *operators[op_idx];
	}

	const SljitAggregateOperatorScratch &Operator(idx_t op_idx) const {
		if (op_idx >= operators.size() || !operators[op_idx]) {
			throw InternalException("SLJIT aggregate update has no operator scratch");
		}
		return *operators[op_idx];
	}

	vector<unique_ptr<SljitAggregateOperatorScratch>> operators;
};

} // namespace duckdb
