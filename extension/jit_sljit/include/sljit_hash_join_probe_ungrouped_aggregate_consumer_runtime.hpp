//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_hash_join_probe_ungrouped_aggregate_consumer_runtime.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_aggregate_payload_lane_runtime.hpp"
#include "sljit_direct_join_output_aggregate_state.hpp"
#include "sljit_hash_join_all_valid_probe_api.hpp"
#include "sljit_hash_join_all_valid_probe_base_runtime.hpp"
#include "sljit_hash_join_direct_ungrouped_aggregate_probe_consumer_runtime.hpp"
#include "sljit_hash_join_probe_path_runtime.hpp"
#include "sljit_hash_join_rhs_fixed_column_runtime.hpp"
#include "sljit_hash_join_single_key_reader_runtime.hpp"
#include "sljit_native_binding_runtime.hpp"
#include "sljit_region_runtime_trace.hpp"

namespace duckdb {

//! The state lane of an ungrouped aggregate with one payload, bound for a chunk of probe rows it consumes itself
static const ExecutionPrimitiveAggregateUpdateLane &
SljitBindDirectUngroupedAggregateLane(ExecutionRegionRuntime &runtime, ExecutionOperatorRuntime &native_runtime,
                                      SljitRegionExecutionScratch &scratch, idx_t aggregate_idx,
                                      SljitExecutableRegionOp &aggregate_op, DataChunk &aggregate_input) {
	auto &sink_binding = SljitBindRecordedNativeSink(
	    runtime, native_runtime, scratch, aggregate_idx, aggregate_op.Kind(), aggregate_input,
	    aggregate_op.AggregateUpdate().plan.sink_info, "aggregate-update-runtime-binding-failed",
	    "SLJIT direct hash-join ungrouped aggregate consumer");
	if (!sink_binding.ready || !sink_binding.aggregate_update.ready || !sink_binding.aggregate_update.primitive.ready) {
		throw InternalException("SLJIT direct hash-join ungrouped aggregate sink binding is incomplete");
	}
	auto &payload_lanes = scratch.AggregatePayloadLanes(
	    aggregate_idx, aggregate_op.AggregateUpdate().payload_descriptors, sink_binding.aggregate_update.primitive);
	if (payload_lanes.size() != 1 || !payload_lanes[0] ||
	    !SljitAggregatePayloadDescriptorMatchesLane(aggregate_op.AggregateUpdate().payload_descriptors[0],
	                                                *payload_lanes[0])) {
		throw InternalException("SLJIT direct hash-join ungrouped aggregate primitive lane is incomplete");
	}
	return *payload_lanes[0];
}

static void SljitRecordDirectUngroupedAggregateRows(ExecutionOperatorRuntime &native_runtime,
                                                    const ExecutionPrimitiveAggregateUpdateLane &lane, idx_t count) {
	*lane.row_count += count;
	if (native_runtime.RecordSinkResult(count, SinkResultType::NEED_MORE_INPUT) != SinkResultType::NEED_MORE_INPUT) {
		throw InternalException("SLJIT direct hash-join ungrouped aggregate sink unexpectedly blocked");
	}
}

//! Counts the rows of an all-valid key whose bit a direct membership table has set
struct SljitHashJoinMembershipCount {
	const SljitNativeRegularHashJoinProbeInput &input;
	idx_t matched_count = 0;

	template <class KEY_READER>
	void Execute() {
		const KEY_READER reader(input);
		const SljitHashJoinDirectory directory(input);
		const auto key_sel = input.source_sel ? input.source_sel[0] : nullptr;
		idx_t matched = 0;
		if (key_sel) {
			for (idx_t row_idx = 0; row_idx < input.count; row_idx++) {
				matched += directory.Find<true>(reader.Load(key_sel[row_idx]));
			}
		} else {
			for (idx_t row_idx = 0; row_idx < input.count; row_idx++) {
				matched += directory.Find<true>(reader.Load(UnsafeNumericCast<sel_t>(row_idx)));
			}
		}
		matched_count = matched;
	}
};

//! COUNT(*) over a semi or anti join whose build side is a membership table: no row is selected, only counted
static bool SljitTryCountHashJoinMembership(ExecutionRegionRuntime &runtime, ExecutionOperatorRuntime &native_runtime,
                                            SljitRegionExecutionScratch &scratch, idx_t hash_join_idx,
                                            SljitExecutableRegionOp &hash_join_op,
                                            const SljitNativeHashJoinProbePlan &plan,
                                            const ExecutionHashJoinProbeBinding &probe,
                                            SljitDirectJoinOutputAggregateStrategy &strategy,
                                            SljitExecutableRegionOp &aggregate_op, DataChunk &probe_input,
                                            bool source_key0_int64_to_int32_unchecked, idx_t &counted_rows) {
	const bool counts_matches = plan.output_mode == ExecutionHashJoinProbeOutputMode::MATCHED_PROBE_ONLY;
	auto &layout = probe.table_layout;
	auto &payloads = aggregate_op.AggregateUpdate().payload_descriptors;
	if ((!counts_matches && plan.output_mode != ExecutionHashJoinProbeOutputMode::UNMATCHED_PROBE_ONLY) ||
	    probe.output_mode != plan.output_mode || probe.empty_build_side ||
	    probe.layout_kind != ExecutionHashJoinProbeLayoutKind::REGULAR_HASH_TABLE ||
	    layout.lookup != ExecutionHashJoinLookup::BITMAP || plan.residual_predicate || plan.mark_build_match ||
	    plan.keys.size() != 1 || plan.equality_key_count != 1 ||
	    aggregate_op.AggregateUpdate().plan.sink_info.Kind() != ExecutionRegionSinkKind::UNGROUPED_AGGREGATE_UPDATE ||
	    payloads.size() != 1 || payloads[0].primitive_kind != AggregatePrimitiveUpdateKind::COUNT_STAR) {
		return false;
	}
	SljitHashJoinProbeDrainState state;
	auto prepared = SljitPrepareRegularHashJoinProbeInput(
	    runtime, hash_join_idx, hash_join_op.Kind(), plan, layout, probe_input, scratch.FilterSelection(hash_join_idx),
	    scratch.HashJoinRowPointers(hash_join_idx), scratch.HashJoinSources(hash_join_idx), state,
	    SljitHashJoinTableLayoutKind(layout), source_key0_int64_to_int32_unchecked, false, false);
	if (prepared.native_input.source_validity) {
		return false;
	}
	auto stage_start = SljitRegionStageStart(runtime);
	SljitHashJoinMembershipCount membership {prepared.native_input};
	if (!SljitDispatchHashJoinIntegralKeyReader(plan, prepared.native_input, membership)) {
		return false;
	}
	counted_rows = counts_matches ? membership.matched_count : probe_input.size() - membership.matched_count;
	auto &lane = SljitBindDirectUngroupedAggregateLane(runtime, native_runtime, scratch, strategy.aggregate_idx,
	                                                   aggregate_op, probe_input);
	SljitValidateUngroupedCountPrimitiveLane(lane, "SLJIT hash-join membership count lane is incomplete");
	*lane.sum_int64_value += UnsafeNumericCast<int64_t>(counted_rows);
	SljitRecordDirectUngroupedAggregateRows(native_runtime, lane, counted_rows);
	runtime.RecordHashJoinProbeLayout(SljitHashJoinProbeLayoutName(probe.layout_kind));
	RecordSljitRegionStageRuntimePath(runtime, hash_join_idx, hash_join_op.Kind(), "regular_probe.membership_count",
	                                  stage_start);
	RecordSljitRegionBackendWork(runtime, counted_rows);
	return true;
}

static bool SljitTryExecuteHashJoinDirectUngroupedAggregateConsumer(
    ExecutionRegionRuntime &runtime, ExecutionOperatorRuntime &native_runtime, SljitRegionExecutionScratch &scratch,
    idx_t hash_join_idx, SljitExecutableRegionOp &hash_join_op, const SljitNativeHashJoinProbePlan &probe_plan,
    SljitNativeRegularHashJoinProbeInput &native_input, bool selected, SljitDirectJoinOutputAggregateStrategy &strategy,
    SljitExecutableRegionOp &aggregate_op, DataChunk &probe_input, idx_t &matched_count) {
	auto &plan = strategy.descriptor.direct_ungrouped_aggregate;
	auto &hash_join_binding = scratch.OperatorBinding(hash_join_idx).hash_join_probe;
	if (!plan.Ready()) {
		return false;
	}
	ExecutionHashJoinRHSFixedColumnSource rhs_source;
	if (plan.primitive_kind != AggregatePrimitiveUpdateKind::COUNT_STAR &&
	    (!ExecutionGetHashJoinRHSFixedColumnSource(hash_join_binding, plan.rhs_output_idx, rhs_source) ||
	     !SljitHashJoinRHSFixedColumnSourceCanLoad(rhs_source) || rhs_source.type != plan.rhs_type ||
	     rhs_source.physical_type != plan.rhs_physical_type)) {
		return false;
	}
	strategy.descriptor.EnsureInput(runtime.GetAllocator());
	auto &aggregate_input = strategy.descriptor.input.chunk;
	aggregate_input.Reset();
	aggregate_input.SetChildCardinality(probe_input.size());
	auto &lane = SljitBindDirectUngroupedAggregateLane(runtime, native_runtime, scratch, strategy.aggregate_idx,
	                                                   aggregate_op, aggregate_input);
	auto probe_start = SljitRegionStageStart(runtime);
	switch (plan.primitive_kind) {
	case AggregatePrimitiveUpdateKind::COUNT_STAR: {
		SljitValidateUngroupedCountPrimitiveLane(lane, "SLJIT direct hash-join count-star lane is incomplete");
		break;
	}
	case AggregatePrimitiveUpdateKind::COUNT: {
		SljitValidateUngroupedCountPrimitiveLane(lane, "SLJIT direct hash-join count lane is incomplete");
		break;
	}
	case AggregatePrimitiveUpdateKind::SUM_INT64:
	case AggregatePrimitiveUpdateKind::SUM_HUGEINT: {
		const bool has_sum = plan.primitive_kind == AggregatePrimitiveUpdateKind::SUM_INT64
		                         ? lane.sum_int64_value != nullptr
		                         : lane.sum_hugeint_value != nullptr;
		if (!lane.ready || !has_sum || !lane.state_is_set || !lane.row_count) {
			SljitThrowIncompletePrimitiveLane(lane, "SLJIT direct hash-join sum lane is incomplete: %s",
			                                  "aggregate-primitive-lane-incomplete");
		}
		break;
	}
	default:
		return false;
	}
	if (!SljitTryListAllValidSingleKeyNoChainMatches(selected, probe_plan, native_input)) {
		return false;
	}
	SljitHashJoinDirectUngroupedAggregateProbeConsumer consumer(plan.primitive_kind, rhs_source);
	consumer.Consume(native_input.probe_pointers, native_input.selected_count);
	matched_count = native_input.selected_count;
	if (native_input.error) {
		std::rethrow_exception(native_input.error);
	}
	if (AggregatePrimitiveFacts(plan.primitive_kind).IsCount()) {
		*lane.sum_int64_value += UnsafeNumericCast<int64_t>(consumer.AggregateDelta());
	} else if (consumer.AggregateDelta() != 0) {
		if (plan.primitive_kind == AggregatePrimitiveUpdateKind::SUM_INT64) {
			*lane.sum_int64_value += consumer.LocalInt64Sum();
		} else {
			*lane.sum_hugeint_value = Hugeint::Add(*lane.sum_hugeint_value, consumer.LocalSum());
		}
		*lane.state_is_set = true;
	}
	SljitRecordDirectUngroupedAggregateRows(native_runtime, lane, matched_count);
	RecordSljitRegionStageRuntimePath(
	    runtime, hash_join_idx, hash_join_op.Kind(),
	    selected ? "regular_probe.all_valid.selected.single_key.no_chain.direct_ungrouped_aggregate_consumer"
	             : "regular_probe.all_valid.flat.single_key.no_chain.direct_ungrouped_aggregate_consumer",
	    probe_start);
	RecordSljitRegionMaterializationElision(runtime, aggregate_op.Kind(),
	                                        "join_output_probe_consumer_ungrouped_aggregate", matched_count);
	const char *source_path = "join_output_probe_consumer_ungrouped_aggregate.source_none";
	if (plan.primitive_kind != AggregatePrimitiveUpdateKind::COUNT_STAR) {
		source_path = rhs_source.storage_kind == ExecutionHashJoinRHSFixedColumnStorageKind::DICTIONARY
		                  ? "join_output_probe_consumer_ungrouped_aggregate.dictionary_source"
		                  : "join_output_probe_consumer_ungrouped_aggregate.row_source";
	}
	RecordSljitRegionRuntimePath(runtime, aggregate_op.Kind(), source_path, matched_count);
	return true;
}

} // namespace duckdb
