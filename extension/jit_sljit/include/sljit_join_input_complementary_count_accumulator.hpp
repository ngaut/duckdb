//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_join_input_complementary_count_accumulator.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_join_input_complementary_count_api.hpp"
#include "sljit_direct_join_output_grouped_update.hpp"
#include "sljit_grouped_aggregate_preaggregated_update_runtime.hpp"
#include "sljit_typed_local_group_index.hpp"

#include <array>

namespace duckdb {

static constexpr idx_t SLJIT_JOIN_INPUT_COMPLEMENTARY_ACCUMULATOR_MAX_GROUPS = SLJIT_LOCAL_SUM_GROUP_LIMIT;
static constexpr idx_t SLJIT_JOIN_INPUT_COMPLEMENTARY_ACCUMULATOR_ADMISSION_GROUPS =
    SLJIT_JOIN_INPUT_COMPLEMENTARY_ACCUMULATOR_MAX_GROUPS / 2;
static constexpr idx_t SLJIT_JOIN_INPUT_COMPLEMENTARY_ACCUMULATOR_HOT_GROUPS = 8;

template <class T, bool PREDICATE_ALL_VALID = false>
struct SljitTypedJoinInputComplementaryCountAccumulator final
    : public SljitJoinInputRowPointerComplementaryCountAccumulator {
	SljitTypedJoinInputComplementaryCountAccumulator()
	    : SljitJoinInputRowPointerComplementaryCountAccumulator(GetTypeId<T>(), PREDICATE_ALL_VALID) {
	}

	bool Accumulate(bool group_is_valid, const T &key, bool predicate_is_valid, bool predicate_matches) {
		idx_t group_idx;
		bool created;
		if (!groups.FindOrCreate(group_is_valid, key, group_idx, created)) {
			return false;
		}
		AddRow(group_idx, predicate_is_valid, predicate_matches);
		return true;
	}

	//! An all-valid predicate counts every row in one of the two lanes, so their sum is the represented row count.
	void AddRow(idx_t group_idx, bool predicate_is_valid, bool predicate_matches) {
		if constexpr (!PREDICATE_ALL_VALID) {
			represented_rows[group_idx]++;
		} else {
			D_ASSERT(predicate_is_valid);
		}
		matching_counts[group_idx] += predicate_matches;
		non_matching_counts[group_idx] += predicate_is_valid && !predicate_matches;
	}

	bool HasOneOrTwoGroups() const {
		return groups.Count() > 0 && groups.Count() <= 2;
	}

	bool MatchesKnownGroup(idx_t group_idx, bool group_is_valid, const T &key) const {
		D_ASSERT(group_idx < groups.Count());
		return groups.IsValid(group_idx) == group_is_valid &&
		       (!group_is_valid || SljitLocalGroupKeyOperations<T>::Equals(groups.Key(group_idx), key));
	}

	void AddAllValidKnownGroup(idx_t group_idx, int64_t matching_delta, int64_t non_matching_delta) {
		D_ASSERT(PREDICATE_ALL_VALID);
		D_ASSERT(group_idx < groups.Count());
		D_ASSERT(matching_delta >= 0);
		D_ASSERT(non_matching_delta >= 0);
		matching_counts[group_idx] += matching_delta;
		non_matching_counts[group_idx] += non_matching_delta;
	}

	bool Empty() const override {
		return groups.Count() == 0;
	}

	idx_t Count() const {
		return groups.Count();
	}

	idx_t RepresentedRows() const {
		idx_t result = 0;
		for (idx_t group_idx = 0; group_idx < groups.Count(); group_idx++) {
			result += RepresentedRows(group_idx);
		}
		return result;
	}

	idx_t RepresentedRows(idx_t group_idx) const {
		if constexpr (PREDICATE_ALL_VALID) {
			return UnsafeNumericCast<idx_t>(matching_counts[group_idx] + non_matching_counts[group_idx]);
		}
		return represented_rows[group_idx];
	}

	void Reset() override {
		groups.Reset();
		matching_counts = {};
		non_matching_counts = {};
		represented_rows = {};
	}

	// The index starts with a bounded direct tier and permanently switches to its
	// already-populated hash table when the ninth distinct runtime key appears.
	// This decision is exact even when catalog NDV statistics are approximate.
	SljitTypedLocalGroupIndex<T, SLJIT_JOIN_INPUT_COMPLEMENTARY_ACCUMULATOR_MAX_GROUPS,
	                          SLJIT_JOIN_INPUT_COMPLEMENTARY_ACCUMULATOR_HOT_GROUPS>
	    groups;
	std::array<int64_t, SLJIT_JOIN_INPUT_COMPLEMENTARY_ACCUMULATOR_MAX_GROUPS> matching_counts {};
	std::array<int64_t, SLJIT_JOIN_INPUT_COMPLEMENTARY_ACCUMULATOR_MAX_GROUPS> non_matching_counts {};
	std::array<idx_t, SLJIT_JOIN_INPUT_COMPLEMENTARY_ACCUMULATOR_MAX_GROUPS> represented_rows {};
	std::array<T, STANDARD_VECTOR_SIZE> prepared_group_keys {};
	std::array<uint8_t, STANDARD_VECTOR_SIZE> prepared_group_validity {};
};

static bool SljitJoinInputComplementaryCountAccumulatorEnabled(SljitDirectJoinOutputAggregateStrategy &strategy,
                                                               SljitJoinInputRowPointerComplementaryCountPlan &plan) {
	if (plan.pipeline_accumulator_checked) {
		return plan.pipeline_accumulator_enabled;
	}
	plan.pipeline_accumulator_checked = true;
	if (!strategy.source_distinct_counts ||
	    plan.join_input_group_column_idx >= strategy.source_distinct_counts->size()) {
		return false;
	}
	const auto distinct_count = (*strategy.source_distinct_counts)[plan.join_input_group_column_idx];
	plan.pipeline_accumulator_enabled =
	    distinct_count > 0 && distinct_count <= SLJIT_JOIN_INPUT_COMPLEMENTARY_ACCUMULATOR_ADMISSION_GROUPS;
	return plan.pipeline_accumulator_enabled;
}

template <class T, bool PREDICATE_ALL_VALID = false>
static SljitTypedJoinInputComplementaryCountAccumulator<T, PREDICATE_ALL_VALID> &
SljitGetJoinInputComplementaryCountAccumulator(SljitDirectJoinOutputAggregateStrategy &strategy) {
	if (!strategy.join_input_complementary_count_accumulator) {
		strategy.join_input_complementary_count_accumulator =
		    make_uniq<SljitTypedJoinInputComplementaryCountAccumulator<T, PREDICATE_ALL_VALID>>();
	}
	auto &accumulator = *strategy.join_input_complementary_count_accumulator;
	if (accumulator.physical_type != GetTypeId<T>() || accumulator.predicate_all_valid != PREDICATE_ALL_VALID) {
		throw InternalException("SLJIT join-input complementary accumulator contract changed within one pipeline");
	}
	return static_cast<SljitTypedJoinInputComplementaryCountAccumulator<T, PREDICATE_ALL_VALID> &>(accumulator);
}

template <class T, bool PREDICATE_ALL_VALID>
static bool SljitMaterializeJoinInputComplementaryCountAccumulator(
    SljitTypedJoinInputComplementaryCountAccumulator<T, PREDICATE_ALL_VALID> &accumulator,
    const SljitStringSetComplementaryCountDescriptor &classification,
    const vector<const ExecutionPrimitiveAggregateUpdateLane *> &payload_lanes, DataChunk &compact_groups,
    SljitPreaggregatedPrimitiveAggregateScratch &preaggregate_scratch, idx_t &represented_row_count) {
	const auto group_count = accumulator.Count();
	if (group_count == 0 || compact_groups.ColumnCount() != 1 ||
	    compact_groups.data[0].GetType().InternalType() != GetTypeId<T>()) {
		return false;
	}
	auto compact_group_data = PrepareFlatPreaggregatedGroupTarget<T>(compact_groups);
	auto &target_validity = FlatVector::ValidityMutable(compact_groups.data[0]);
	target_validity.Reset(group_count);
	target_validity.SetAllValid(group_count);
	for (idx_t group_idx = 0; group_idx < group_count; group_idx++) {
		compact_group_data[group_idx] = accumulator.groups.Key(group_idx);
		if (!accumulator.groups.IsValid(group_idx)) {
			target_validity.SetInvalid(group_idx);
		}
	}
	FlatVector::SetSize(compact_groups.data[0], count_t(group_count));
	compact_groups.SetChildCardinality(group_count);

	preaggregate_scratch.Prepare(payload_lanes, group_count);
	for (idx_t group_idx = 0; group_idx < group_count; group_idx++) {
		preaggregate_scratch.group_row_counts.push_back(accumulator.RepresentedRows(group_idx));
	}
	for (idx_t payload_idx = 0; payload_idx < preaggregate_scratch.payloads.size(); payload_idx++) {
		auto &payload = preaggregate_scratch.payloads[payload_idx];
		const bool matching_payload = payload_idx == classification.matching_payload_idx;
		for (idx_t group_idx = 0; group_idx < group_count; group_idx++) {
			const auto delta =
			    matching_payload ? accumulator.matching_counts[group_idx] : accumulator.non_matching_counts[group_idx];
			payload.int64_values.push_back(delta);
		}
	}
	represented_row_count = accumulator.RepresentedRows();
	return true;
}

template <class T, bool PREDICATE_ALL_VALID>
static bool SljitTryMaterializeTypedJoinInputComplementaryCountAccumulator(
    SljitDirectJoinOutputAggregateStrategy &strategy, const SljitStringSetComplementaryCountDescriptor &classification,
    const vector<const ExecutionPrimitiveAggregateUpdateLane *> &payload_lanes, DataChunk &compact_groups,
    SljitPreaggregatedPrimitiveAggregateScratch &preaggregate_scratch, idx_t &represented_row_count) {
	auto &base = *strategy.join_input_complementary_count_accumulator;
	if (base.physical_type != GetTypeId<T>()) {
		return false;
	}
	if (base.predicate_all_valid != PREDICATE_ALL_VALID) {
		return false;
	}
	return SljitMaterializeJoinInputComplementaryCountAccumulator(
	    static_cast<SljitTypedJoinInputComplementaryCountAccumulator<T, PREDICATE_ALL_VALID> &>(base), classification,
	    payload_lanes, compact_groups, preaggregate_scratch, represented_row_count);
}

struct SljitJoinInputComplementaryAccumulatorMaterializeDispatch {
	SljitDirectJoinOutputAggregateStrategy &strategy;
	const SljitStringSetComplementaryCountDescriptor &classification;
	const vector<const ExecutionPrimitiveAggregateUpdateLane *> &payload_lanes;
	DataChunk &compact_groups;
	SljitPreaggregatedPrimitiveAggregateScratch &preaggregate_scratch;
	idx_t &represented_row_count;

	template <class T>
	bool Execute() {
		if (strategy.join_input_complementary_count_accumulator->predicate_all_valid) {
			return SljitTryMaterializeTypedJoinInputComplementaryCountAccumulator<T, true>(
			    strategy, classification, payload_lanes, compact_groups, preaggregate_scratch, represented_row_count);
		}
		return SljitTryMaterializeTypedJoinInputComplementaryCountAccumulator<T, false>(
		    strategy, classification, payload_lanes, compact_groups, preaggregate_scratch, represented_row_count);
	}
};

static bool SljitTryMaterializeJoinInputComplementaryCountAccumulator(
    SljitDirectJoinOutputAggregateStrategy &strategy, const SljitStringSetComplementaryCountDescriptor &classification,
    const vector<const ExecutionPrimitiveAggregateUpdateLane *> &payload_lanes, DataChunk &compact_groups,
    SljitPreaggregatedPrimitiveAggregateScratch &preaggregate_scratch, idx_t &represented_row_count) {
	if (!strategy.join_input_complementary_count_accumulator) {
		return false;
	}
	SljitJoinInputComplementaryAccumulatorMaterializeDispatch dispatch {
	    strategy, classification, payload_lanes, compact_groups, preaggregate_scratch, represented_row_count};
	return SljitDispatchPreaggregatedInputVectorGroupTargetType(
	    strategy.join_input_complementary_count_accumulator->physical_type, dispatch);
}

bool SljitFlushJoinInputComplementaryCountAccumulator(ExecutionRegionRuntime &runtime,
                                                      SljitExecutableRegionOp &aggregate_op,
                                                      SljitDirectJoinOutputAggregateStrategy &strategy) {
	auto accumulator = optional_ptr<SljitJoinInputRowPointerComplementaryCountAccumulator>(
	    strategy.join_input_complementary_count_accumulator.get());
	if (!accumulator || accumulator->Empty()) {
		return true;
	}
	if (!strategy.join_input_complementary_count_scratch) {
		return false;
	}
	auto &scratch = *strategy.join_input_complementary_count_scratch;
	auto &binding = scratch.SinkBinding(strategy.aggregate_idx);
	if (!binding.ready || !binding.aggregate_update.ready || !binding.aggregate_update.primitive.ready ||
	    !binding.aggregate_update.grouped_state.ready || !binding.aggregate_update.grouped_state.state) {
		return false;
	}
	auto &payload_lanes = scratch.AggregatePayloadLanes(
	    strategy.aggregate_idx, aggregate_op.AggregateUpdate().payload_descriptors, binding.aggregate_update.primitive);
	auto &compact_groups = scratch.AggregatePreaggregatedGroups(strategy.aggregate_idx);
	auto &preaggregate_scratch = scratch.AggregatePreaggregateScratch(strategy.aggregate_idx);
	idx_t represented_row_count;
	if (!SljitTryMaterializeJoinInputComplementaryCountAccumulator(
	        strategy, strategy.join_input_complementary_count_plan.classification, payload_lanes, compact_groups,
	        preaggregate_scratch, represented_row_count)) {
		return false;
	}
	if (!SljitBufferPreaggregatedPrimitiveGroups(
	        runtime, scratch, strategy.aggregate_idx, aggregate_op, compact_groups, preaggregate_scratch, payload_lanes,
	        binding.aggregate_update.grouped_state, SljitDirectJoinOutputGroupedUpdate(strategy).Pending(scratch))) {
		return false;
	}
	RecordSljitRegionMaterializationElision(runtime, aggregate_op.Kind(),
	                                        "join_input_pipeline_complementary_count_accumulator_flush",
	                                        represented_row_count);
	accumulator->Reset();
	return true;
}

} // namespace duckdb
