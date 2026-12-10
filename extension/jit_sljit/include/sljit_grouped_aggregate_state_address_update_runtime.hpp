//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_grouped_aggregate_state_address_update_runtime.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_aggregate_payload_runtime.hpp"
#include "sljit_grouped_aggregate_state_runtime.hpp"
#include "sljit_region_runtime_trace.hpp"

namespace duckdb {

struct SljitGroupedStateAddressUpdateState {
	vector<SljitExecutableRegionExpression> *payloads = nullptr;
	SljitNativeAggregateUpdateFunction function = nullptr;
	const ExecutionRegionAggregateContract *contract = nullptr;
	const vector<SljitAggregatePayloadDescriptor> *payload_descriptors = nullptr;
	SljitAggregatePayloadSourceLayout payload_source_layout = SljitAggregatePayloadSourceLayout::DIRECT_PER_LANE;
	const vector<idx_t> *combined_payload_source_indices = nullptr;
	const vector<bool> *combined_payload_source_not_null = nullptr;
	const vector<const ExecutionPrimitiveAggregateUpdateLane *> *lanes = nullptr;
	const vector<SljitGroupedReductionLaneBinding> *reduction_lanes = nullptr;
	DataChunk *input = nullptr;
	SljitAggregatePayloadAdapterScratch *adapter_scratch = nullptr;
	optional_ptr<const vector<idx_t>> input_source_indices_override;
	optional_ptr<const vector<bool>> input_source_not_null_override;
	//! Where the update appends the rows whose state address is null, when some may be; how many it appended
	sel_t *deferred_rows = nullptr;
	idx_t deferred_row_count = 0;
	//! SljitNativeVectorInput::keys_repeat
	bool keys_repeat = false;
	//! SljitNativeVectorInput::aggregate_state_address_runs
	bool state_address_runs = false;
};

static SljitGroupedStateAddressUpdateState
SljitBuildGroupedStateAddressUpdateState(SljitExecutableRegionOp &op, DataChunk &payload_input,
                                         const vector<const ExecutionPrimitiveAggregateUpdateLane *> &payload_lanes,
                                         const vector<SljitGroupedReductionLaneBinding> &reduction_lanes,
                                         SljitAggregatePayloadAdapterScratch &payload_scratch,
                                         optional_ptr<const vector<idx_t>> input_source_indices_override = nullptr,
                                         optional_ptr<const vector<bool>> input_source_not_null_override = nullptr) {
	auto &aggregate_update = op.AggregateUpdate();
	SljitGroupedStateAddressUpdateState update_state;
	update_state.payloads = &aggregate_update.payloads;
	update_state.function = aggregate_update.fused_payload_update.Function();
	update_state.contract = &aggregate_update.plan.sink_info.contract;
	update_state.payload_descriptors = &aggregate_update.payload_descriptors;
	update_state.payload_source_layout = aggregate_update.payload_source_layout;
	update_state.combined_payload_source_indices = &aggregate_update.combined_payload_source_indices;
	update_state.combined_payload_source_not_null = &aggregate_update.combined_payload_source_not_null;
	update_state.lanes = &payload_lanes;
	update_state.reduction_lanes = &reduction_lanes;
	update_state.input = &payload_input;
	update_state.adapter_scratch = &payload_scratch;
	update_state.input_source_indices_override = input_source_indices_override;
	update_state.input_source_not_null_override = input_source_not_null_override;
	return update_state;
}

static void SljitExecuteGroupedSelectedStateAddressUpdate(const uintptr_t *addresses, const sel_t *address_sel,
                                                          const sel_t *execute_sel, idx_t count, void *state_p) {
	auto &state = *reinterpret_cast<SljitGroupedStateAddressUpdateState *>(state_p);
	if (!state.payloads || !state.function || !state.contract || !state.payload_descriptors ||
	    !state.combined_payload_source_indices || !state.combined_payload_source_not_null || !state.lanes ||
	    !state.reduction_lanes || !state.input || !state.adapter_scratch) {
		throw InternalException("SLJIT grouped selected state-address callback is incomplete");
	}
	SelectionVector execute_selection(const_cast<sel_t *>(execute_sel), execute_sel ? count : 0);
	const bool state_addresses_by_loop_index = execute_sel && !address_sel;
	SljitExecuteFusedGroupedPrimitiveAggregatePayloadUpdate(
	    *state.payloads, state.function, *state.contract, *state.payload_descriptors, state.payload_source_layout,
	    *state.combined_payload_source_indices, *state.combined_payload_source_not_null, *state.reduction_lanes,
	    *state.input, addresses, address_sel, execute_sel ? &execute_selection : nullptr, state_addresses_by_loop_index,
	    count, *state.adapter_scratch, state.input_source_indices_override, state.input_source_not_null_override,
	    state.deferred_rows, &state.deferred_row_count, state.keys_repeat, state.state_address_runs);
}

static void SljitExecuteGroupedStateTargetSpan(const ExecutionGroupedAggregateStateTargetSpan &span,
                                               SljitGroupedStateAddressUpdateState &state) {
	if (!span.HasTargets()) {
		return;
	}
	SljitExecuteGroupedSelectedStateAddressUpdate(span.addresses, span.address_sel, span.row_sel, span.count, &state);
}

static void SljitExecuteGroupedStateTargetBatch(const ExecutionGroupedAggregateStateTargetBatch &targets,
                                                SljitGroupedStateAddressUpdateState &state) {
	SljitExecuteGroupedStateTargetSpan(targets.InputOrder(), state);
}

static idx_t SljitDenseGroupDomainReserveCount(const ExecutionDenseGroupDomain &domain) {
	if (!domain.ready || domain.distinct_count == 0 || domain.max_key < domain.min_key ||
	    domain.max_key - domain.min_key == NumericLimits<idx_t>::Maximum()) {
		return 0;
	}
	const auto domain_range = domain.max_key - domain.min_key + 1;
	if (domain_range > EXECUTION_DENSE_GROUP_DOMAIN_MAX_TARGET_ENTRIES) {
		return domain.distinct_count;
	}
	static constexpr idx_t DENSE_DOMAIN_RESERVE_DISTINCT_MULTIPLIER = 4;
	const auto max_distinct_reserve =
	    domain.distinct_count > NumericLimits<idx_t>::Maximum() / DENSE_DOMAIN_RESERVE_DISTINCT_MULTIPLIER
	        ? NumericLimits<idx_t>::Maximum()
	        : domain.distinct_count * DENSE_DOMAIN_RESERVE_DISTINCT_MULTIPLIER;
	return MinValue(domain_range, MaxValue(domain.distinct_count, max_distinct_reserve));
}

static bool SljitTryReserveGroupedAggregateGroups(ExecutionRegionRuntime &runtime, SljitRegionExecutionScratch &scratch,
                                                  idx_t op_idx, SljitExecutableRegionOp &op,
                                                  ExecutionGroupedAggregateStateAddressBinding &grouped_state,
                                                  idx_t runtime_group_count = 0) {
	if (!grouped_state.ready || !grouped_state.state) {
		return false;
	}
	const auto reserve = scratch.AggregateParameters(op_idx).group_reserve_count;
	if (reserve == 0 && runtime_group_count == 0) {
		return false;
	}
	if (!runtime.TryMarkOnce(ExecutionRegionRuntimeOnceFlag::AGGREGATE_GROUP_RESERVE, op_idx)) {
		return false;
	}
	auto reserve_group_count = MaxValue<idx_t>(reserve, runtime_group_count);
	if (op.AggregateUpdate().dense_group_domain.ready) {
		reserve_group_count =
		    MaxValue(reserve_group_count, SljitDenseGroupDomainReserveCount(op.AggregateUpdate().dense_group_domain));
	}
	const auto parallelism = MaxValue<idx_t>(runtime.MaxThreads(), 1);
	reserve_group_count = reserve_group_count / parallelism + (reserve_group_count % parallelism != 0 ? 1 : 0);
	reserve_group_count = MaxValue<idx_t>(reserve_group_count, STANDARD_VECTOR_SIZE);
	RecordSljitRegionRuntimePath(runtime, op.Kind(), "grouped_aggregate_reserve_target", reserve_group_count);
	auto reserve_stage_start = SljitRegionStageStart(runtime);
	auto reserved = ExecuteSljitRegionRecordedOperation(
	    runtime, op_idx, op.Kind(), "grouped_aggregate_reserve", reserve_stage_start,
	    [&](optional_ptr<ExecutionOperatorStageRecorder> recorder) {
		    return grouped_state.state->ReserveGroups(reserve_group_count, recorder);
	    });
	RecordSljitRegionStageRuntimePath(runtime, op_idx, op.Kind(),
	                                  reserved ? "grouped_aggregate_reserve" : "grouped_aggregate_reserve_miss",
	                                  reserve_stage_start);
	return reserved;
}

static bool TryExecuteDirectGroupedStateAddressPayloadUpdate(
    ExecutionRegionRuntime &runtime, SljitRegionExecutionScratch &scratch, idx_t op_idx, SljitExecutableRegionOp &op,
    DataChunk &input, const vector<const ExecutionPrimitiveAggregateUpdateLane *> &payload_lanes,
    ExecutionGroupedAggregateStateAddressBinding &grouped_state, SljitAggregatePayloadAdapterScratch &payload_scratch) {
	// Pushed sources can lack a cardinality estimate. Direct checked updates need
	// the same observed-batch reservation as preaggregated updates.
	SljitTryReserveGroupedAggregateGroups(runtime, scratch, op_idx, op, grouped_state, input.size());
	auto stage_start = SljitRegionStageStart(runtime);
	auto &reduction_lanes = scratch.GroupedReductionLanes(op_idx, op.AggregateUpdate().plan.sink_info.contract,
	                                                      op.AggregateUpdate().payload_descriptors, payload_lanes);
	auto update_state =
	    SljitBuildGroupedStateAddressUpdateState(op, input, payload_lanes, reduction_lanes, payload_scratch);
	const char *stage_name = "direct_new_grouped_primitive_payload_update";
	const char *miss_stage_name = "direct_new_grouped_primitive_payload_update_miss";
	auto updated = ExecuteSljitRegionRecordedOperation(
	    runtime, op_idx, op.Kind(), stage_name, stage_start,
	    [&](optional_ptr<ExecutionOperatorStageRecorder> recorder) {
		    return grouped_state.state->TryUpdateNewGroupsWithSelectedStateAddresses(
		        input, op.AggregateUpdate().plan.sink_info, SljitExecuteGroupedSelectedStateAddressUpdate,
		        &update_state, recorder, nullptr);
	    });
	scratch.RecordDirectNewAggregateUpdateResult(op_idx, updated);
	RecordSljitRegionStageRuntimePath(runtime, op_idx, op.Kind(), updated ? stage_name : miss_stage_name, stage_start);
	if (updated) {
		RecordSljitRegionMaterializationElision(runtime, op.Kind(), stage_name, input.size());
	}
	return updated;
}

static bool TryExecuteDirectProjectedGroupedStateAddressPayloadUpdate(
    ExecutionRegionRuntime &runtime, SljitRegionExecutionScratch &scratch, idx_t op_idx, SljitExecutableRegionOp &op,
    DataChunk &groups, DataChunk &payload_input, const vector<idx_t> &payload_source_indices,
    const vector<const ExecutionPrimitiveAggregateUpdateLane *> &payload_lanes,
    ExecutionGroupedAggregateStateAddressBinding &grouped_state, SljitAggregatePayloadAdapterScratch &payload_scratch,
    optional_ptr<Vector> precomputed_hashes = nullptr) {
	if (groups.size() != payload_input.size()) {
		return false;
	}
	SljitTryReserveGroupedAggregateGroups(runtime, scratch, op_idx, op, grouped_state, groups.size());
	auto stage_start = SljitRegionStageStart(runtime);
	auto &reduction_lanes = scratch.GroupedReductionLanes(op_idx, op.AggregateUpdate().plan.sink_info.contract,
	                                                      op.AggregateUpdate().payload_descriptors, payload_lanes);
	auto update_state = SljitBuildGroupedStateAddressUpdateState(op, payload_input, payload_lanes, reduction_lanes,
	                                                             payload_scratch, &payload_source_indices);
	const char *stage_name = "direct_projected_group_payload_update";
	const char *miss_stage_name = "direct_projected_group_payload_update_miss";
	auto updated = ExecuteSljitRegionRecordedOperation(
	    runtime, op_idx, op.Kind(), stage_name, stage_start,
	    [&](optional_ptr<ExecutionOperatorStageRecorder> recorder) {
		    return grouped_state.state->TryUpdateGroupKeysWithSelectedStateAddresses(
		        groups, op.AggregateUpdate().plan.sink_info, SljitExecuteGroupedSelectedStateAddressUpdate,
		        &update_state, recorder, precomputed_hashes);
	    });
	scratch.RecordDirectNewAggregateUpdateResult(op_idx, updated);
	if (updated) {
		RecordSljitRegionStageRuntime(runtime, op_idx, op.Kind(), stage_name, stage_start);
		RecordSljitRegionMaterializationElision(runtime, op.Kind(), stage_name, payload_input.size());
	} else {
		RecordSljitRegionStageRuntimePath(runtime, op_idx, op.Kind(), miss_stage_name, stage_start);
	}
	return updated;
}

// Shared admission core for applying preaggregated primitive payloads through
// DuckDB's grouped state addresses: the plan must own primitive payloads with
// grouped state addressing, and the scratch payload lanes must match the bound
// descriptors exactly. Callers add their own input-shape checks.
static bool SljitPreaggregatedGroupedPrimitiveUpdateContractApplies(
    SljitExecutableRegionOp &op, idx_t group_column_count,
    SljitPreaggregatedPrimitiveAggregateScratch &preaggregate_scratch,
    const vector<const ExecutionPrimitiveAggregateUpdateLane *> &payload_lanes,
    ExecutionGroupedAggregateStateAddressBinding &grouped_state) {
	if (op.AggregateUpdate().plan.sink_info.Kind() != ExecutionRegionSinkKind::HASH_AGGREGATE_UPDATE ||
	    !op.AggregateUpdate().plan.UsesPrimitivePayloads() || !op.AggregateUpdate().plan.use_grouped_state_addresses ||
	    !grouped_state.ready || !grouped_state.state) {
		return false;
	}
	auto &sink_info = op.AggregateUpdate().plan.sink_info;
	if (sink_info.groups.size() != group_column_count ||
	    sink_info.aggregates.size() != op.AggregateUpdate().payloads.size() ||
	    sink_info.aggregates.size() != op.AggregateUpdate().payload_descriptors.size() ||
	    sink_info.aggregates.size() != payload_lanes.size() ||
	    sink_info.aggregates.size() != preaggregate_scratch.payloads.size()) {
		return false;
	}
	for (idx_t payload_idx = 0; payload_idx < sink_info.aggregates.size(); payload_idx++) {
		if (op.AggregateUpdate().payload_descriptors[payload_idx].primitive_kind !=
		    preaggregate_scratch.payloads[payload_idx].kind) {
			return false;
		}
	}
	return true;
}

} // namespace duckdb
