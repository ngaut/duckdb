//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_row_pointer_grouped_aggregate_update_runtime.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_aggregate_preaggregated_update_runtime.hpp"
#include "sljit_grouped_aggregate_input_vector_groups.hpp"
#include "sljit_grouped_aggregate_input_vector_update_runtime.hpp"
#include "sljit_grouped_aggregate_direct_update_capability_runtime.hpp"
#include "sljit_grouped_aggregate_state_address_update_runtime.hpp"
#include "sljit_grouped_aggregate_state_runtime.hpp"
#include "sljit_native_binding_runtime.hpp"
#include "sljit_region_runtime_trace.hpp"
#include "sljit_string_set_complementary_sum_runtime.hpp"

namespace duckdb {

static bool TryExecuteDirectRowPointerGroupedTargetPayloadUpdate(
    ExecutionRegionRuntime &runtime, SljitRegionExecutionScratch &scratch, idx_t op_idx, SljitExecutableRegionOp &op,
    DataChunk &payload_input, Vector &row_pointers, idx_t count,
    const vector<ExecutionRowPointerGroupKeySource> &group_sources, const vector<idx_t> &payload_source_indices,
    const vector<const ExecutionPrimitiveAggregateUpdateLane *> &payload_lanes,
    ExecutionGroupedAggregateStateAddressBinding &grouped_state, SljitAggregatePayloadAdapterScratch &payload_scratch) {
	auto stage_start = SljitRegionStageStart(runtime);
	const char *stage_name = "row_pointer_grouped_lookup_update";
	const char *miss_stage_name = "row_pointer_grouped_lookup_update_miss";
	ExecutionGroupedAggregateStateTargetBatch targets;
	auto updated =
	    ExecuteSljitRegionRecordedOperation(runtime, op_idx, op.Kind(), stage_name, stage_start,
	                                        [&](optional_ptr<ExecutionOperatorStageRecorder> recorder) {
		                                        return grouped_state.state->TryFindOrCreateRowPointerGroupStateTargets(
		                                            payload_input, row_pointers, count, group_sources,
		                                            op.AggregateUpdate().plan.sink_info, targets, recorder);
	                                        });
	if (updated) {
		auto target_payload_start = SljitRegionStageStart(runtime);
		auto &reduction_lanes = scratch.GroupedReductionLanes(op_idx, op.AggregateUpdate().plan.sink_info.contract,
		                                                      op.AggregateUpdate().payload_descriptors, payload_lanes);
		auto update_state =
		    SljitBuildGroupedStateAddressUpdateState(op, payload_input, payload_lanes, reduction_lanes, payload_scratch,
		                                             optional_ptr<const vector<idx_t>>(&payload_source_indices));
		SljitExecuteGroupedStateTargetBatch(targets, update_state);
		RecordSljitRegionStageRuntime(runtime, op_idx, op.Kind(), "direct_row_pointer_grouped_target_payload_update",
		                              target_payload_start);
	}
	scratch.RecordDirectNewAggregateUpdateResult(op_idx, updated);
	RecordSljitRegionStageRuntimePath(runtime, op_idx, op.Kind(), updated ? stage_name : miss_stage_name, stage_start);
	if (updated) {
		RecordSljitRegionMaterializationElision(runtime, op.Kind(), stage_name, count);
	}
	return updated;
}

static bool SljitTryExecuteRowPointerCountOneGroupedAggregateUpdate(
    ExecutionRegionRuntime &runtime, SljitRegionExecutionScratch &scratch, idx_t op_idx, SljitExecutableRegionOp &op,
    DataChunk &payload_input, Vector &row_pointers, idx_t count,
    const vector<ExecutionRowPointerGroupKeySource> &group_sources, const vector<idx_t> &payload_source_indices,
    ExecutionGroupedAggregateStateAddressBinding &grouped_state) {
	auto &sink_info = op.AggregateUpdate().plan.sink_info;
	SljitPrimitiveCountOneUpdateState count_one_update {scratch.AggregateCountOneLane(op_idx).get()};
	if (!count_one_update.lane || !SljitInputVectorCountPayloadIsCountOne(payload_input, payload_source_indices)) {
		return false;
	}

	ExecutionGroupedAggregateStateTargetBatch targets;
	auto lookup_start = SljitRegionStageStart(runtime);
	auto found_targets = ExecuteSljitRegionRecordedOperation(
	    runtime, op_idx, op.Kind(), "direct_row_pointer_group_count_one_lookup", lookup_start,
	    [&](optional_ptr<ExecutionOperatorStageRecorder> recorder) {
		    return grouped_state.state->TryFindOrCreateRowPointerGroupStateTargets(
		        payload_input, row_pointers, count, group_sources, sink_info, targets, recorder);
	    });
	if (!found_targets) {
		RecordSljitRegionStageRuntimePath(runtime, op_idx, op.Kind(), "direct_row_pointer_group_count_one_lookup_miss",
		                                  lookup_start);
		return false;
	}
	RecordSljitRegionStageRuntimePath(runtime, op_idx, op.Kind(), "direct_row_pointer_group_count_one_lookup",
	                                  lookup_start);

	auto update_start = SljitRegionStageStart(runtime);
	ExecuteSljitPrimitiveCountOneTargetBatch(targets, count_one_update);
	RecordSljitRegionStageRuntime(runtime, op_idx, op.Kind(), "direct_row_pointer_group_count_one_update",
	                              update_start);
	scratch.RecordDirectNewAggregateUpdateResult(op_idx, true);
	RecordSljitRegionMaterializationElision(runtime, op.Kind(), "direct_row_pointer_group_count_one_update", count);
	return true;
}

//! The sink binding, lanes, and proven group sources every row-pointer grouped update reads
struct SljitRowPointerGroupedUpdateContext {
	vector<ExecutionRowPointerGroupKeySource> proven_group_sources;
	optional_ptr<ExecutionGroupedAggregateStateAddressBinding> grouped_state;
	optional_ptr<const vector<const ExecutionPrimitiveAggregateUpdateLane *>> payload_lanes;
	optional_ptr<const vector<SljitGroupedReductionLaneBinding>> reduction_lanes;
	optional_ptr<SljitAggregatePayloadAdapterScratch> payload_scratch;
};

static bool SljitTryPrepareRowPointerGroupedAggregateUpdate(
    ExecutionRegionRuntime &runtime, ExecutionOperatorRuntime &native_runtime, SljitRegionExecutionScratch &scratch,
    idx_t op_idx, SljitExecutableRegionOp &op, DataChunk &input, Vector &row_pointers,
    const vector<ExecutionRowPointerGroupKeySource> &group_sources, const vector<idx_t> &payload_source_indices,
    SljitRowPointerGroupedUpdateContext &context) {
	auto record_unsupported = [&](const char *reason) {
		RecordSljitRegionRuntimePath(runtime, op.Kind(), "row_pointer_grouped_lookup_update_unsupported.", reason, 1);
	};
	const auto count = input.size();
	if (count == 0) {
		return false;
	}
	if (row_pointers.GetVectorType() != VectorType::FLAT_VECTOR) {
		record_unsupported("non_flat_row_pointers");
		return false;
	}
	if (payload_source_indices.empty()) {
		record_unsupported("payload_sources");
		return false;
	}
	context.proven_group_sources = group_sources;
	SljitApplyExecutableIntegralGroupKeyRangeProofs(op.AggregateUpdate().integral_group_key_ranges,
	                                                context.proven_group_sources);
	SljitApplyInputVectorGroupBatchCastProofs(input, context.proven_group_sources, count);
	SljitApplyRowPointerGroupBatchCastProofs(row_pointers, context.proven_group_sources, count);
	auto &binding = SljitBindRecordedNativeSink(
	    runtime, native_runtime, scratch, op_idx, op.Kind(), input, op.AggregateUpdate().plan.sink_info,
	    "aggregate-update-runtime-binding-failed", "SLJIT aggregate update sink");
	if (!binding.ready || !binding.aggregate_update.ready || !op.AggregateUpdate().plan.UsesPrimitivePayloads()) {
		record_unsupported("sink_binding");
		return false;
	}
	auto &primitive = binding.aggregate_update.primitive;
	if (!primitive.ready) {
		record_unsupported("primitive_binding");
		return false;
	}
	if (!NeedsGroupedAggregateStateAddressPlan(op.AggregateUpdate())) {
		record_unsupported("grouped_state_plan");
		return false;
	}
	auto &grouped_state = binding.aggregate_update.grouped_state;
	if (!grouped_state.ready || !grouped_state.state) {
		record_unsupported("grouped_state_binding");
		return false;
	}
	auto &aggregates = op.AggregateUpdate().plan.sink_info.aggregates;
	if (aggregates.size() != op.AggregateUpdate().payloads.size()) {
		record_unsupported("aggregate_payload_count");
		return false;
	}
	auto &payload_lanes = scratch.AggregatePayloadLanes(op_idx, op.AggregateUpdate().payload_descriptors, primitive);
	context.reduction_lanes = &scratch.GroupedReductionLanes(op_idx, op.AggregateUpdate().plan.sink_info.contract,
	                                                         op.AggregateUpdate().payload_descriptors, payload_lanes);
	context.grouped_state = &grouped_state;
	context.payload_lanes = &payload_lanes;
	context.payload_scratch = &scratch.AggregatePayloadScratch(op_idx);
	SljitTryReserveGroupedAggregateGroups(runtime, scratch, op_idx, op, grouped_state, count);
	return true;
}

//! Updates a batch in the payload layout: the descriptor's payload sources
static bool SljitTryExecuteNativeRowPointerGroupedAggregateUpdate(
    ExecutionRegionRuntime &runtime, ExecutionOperatorRuntime &native_runtime, SljitRegionExecutionScratch &scratch,
    idx_t op_idx, SljitExecutableRegionOp &op, DataChunk &payload_input, Vector &row_pointers,
    const vector<ExecutionRowPointerGroupKeySource> &group_sources, const vector<idx_t> &payload_source_indices,
    SljitAggregatePayloadSourceLayout payload_source_layout) {
	auto record_unsupported = [&](const char *reason) {
		RecordSljitRegionRuntimePath(runtime, op.Kind(), "row_pointer_grouped_lookup_update_unsupported.", reason, 1);
	};
	SljitRowPointerGroupedUpdateContext context;
	if (!SljitTryPrepareRowPointerGroupedAggregateUpdate(runtime, native_runtime, scratch, op_idx, op, payload_input,
	                                                     row_pointers, group_sources, payload_source_indices,
	                                                     context)) {
		return false;
	}
	const auto count = payload_input.size();
	auto &proven_group_sources = context.proven_group_sources;
	auto &grouped_state = *context.grouped_state;
	auto &payload_lanes = *context.payload_lanes;
	auto &payload_scratch = *context.payload_scratch;
	auto &reduction_lanes = *context.reduction_lanes;
	if (payload_source_layout == SljitAggregatePayloadSourceLayout::DIRECT_PER_LANE &&
	    ExecutionRowPointerGroupKeySourcesAreRowPointerFields(proven_group_sources) &&
	    SljitTryExecuteRowPointerCountOneGroupedAggregateUpdate(runtime, scratch, op_idx, op, payload_input,
	                                                            row_pointers, count, proven_group_sources,
	                                                            payload_source_indices, grouped_state)) {
		return true;
	}
	if (SljitCanExecuteDirectGroupedStateAddressPayloadUpdate(scratch, op_idx, op, payload_input, reduction_lanes,
	                                                          nullptr, count) &&
	    TryExecuteDirectRowPointerGroupedTargetPayloadUpdate(runtime, scratch, op_idx, op, payload_input, row_pointers,
	                                                         count, proven_group_sources, payload_source_indices,
	                                                         payload_lanes, grouped_state, payload_scratch)) {
		return true;
	}
	record_unsupported("row_pointer_payload_update");
	return false;
}

//! Updates a batch in the string-set class layout: one class per row in place of the payload sources
static bool SljitTryExecuteNativeRowPointerStringSetClassUpdate(
    ExecutionRegionRuntime &runtime, ExecutionOperatorRuntime &native_runtime, SljitRegionExecutionScratch &scratch,
    idx_t op_idx, SljitExecutableRegionOp &op, DataChunk &classes, Vector &row_pointers,
    const vector<ExecutionRowPointerGroupKeySource> &group_sources, const vector<idx_t> &payload_source_indices) {
	SljitRowPointerGroupedUpdateContext context;
	if (!SljitTryPrepareRowPointerGroupedAggregateUpdate(runtime, native_runtime, scratch, op_idx, op, classes,
	                                                     row_pointers, group_sources, payload_source_indices,
	                                                     context)) {
		return false;
	}
	return TryExecuteDirectRowPointerPreclassifiedStringSetComplementarySumUpdate(
	    runtime, scratch, op_idx, op, classes, row_pointers, classes.size(), context.proven_group_sources,
	    payload_source_indices, *context.payload_lanes, *context.grouped_state);
}

} // namespace duckdb
