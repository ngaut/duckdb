//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_grouped_aggregate_direct_update_capability_runtime.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_aggregate_fused_payload_sources.hpp"
#include "sljit_aggregate_payload_source_indices.hpp"
#include "sljit_aggregate_primitive_preaggregation_runtime.hpp"
#include "sljit_grouped_reduction_lane.hpp"
#include "sljit_grouped_aggregate_state_runtime.hpp"
#include "sljit_region_runtime_state.hpp"

namespace duckdb {

static bool SljitCanExecuteDirectGroupedStateAddressPayloadUpdate(
    SljitRegionExecutionScratch &scratch, idx_t op_idx, SljitExecutableRegionOp &op, DataChunk &input,
    const vector<SljitGroupedReductionLaneBinding> &reduction_lanes, const SelectionVector *execute_sel, idx_t count) {
	auto &aggregate_update = op.AggregateUpdate();
	auto &plan = aggregate_update.plan;
	auto &sink_info = plan.sink_info;
	if (scratch.DirectNewAggregateUpdateDisabled(op_idx) || execute_sel != nullptr || count != input.size() ||
	    !plan.UsesPrimitivePayloads() || !plan.use_grouped_state_addresses || plan.use_perfect_hash_group_lookup ||
	    aggregate_update.fused_payload_update_owns_group_lookup || !aggregate_update.fused_payload_update.Function() ||
	    sink_info.Kind() != ExecutionRegionSinkKind::HASH_AGGREGATE_UPDATE ||
	    sink_info.aggregates.size() != aggregate_update.payloads.size() ||
	    sink_info.aggregates.size() != reduction_lanes.size() || !SljitGroupedReductionLanesReady(reduction_lanes)) {
		return false;
	}
	return SljitFusedGroupedAggregatePayloadsUseRuntimeInputAdapter(aggregate_update.payloads,
	                                                                aggregate_update.payload_descriptors);
}

enum class SljitFusedPayloadSourceOverrideStatus : uint8_t { NONE, READY, INVALID };

static SljitFusedPayloadSourceOverrideStatus
SljitGetFusedPayloadSourceOverrideStatus(const SljitExecutableAggregateUpdate &aggregate_update,
                                         const DataChunk &payload_input, const vector<idx_t> &payload_source_indices) {
	if (!aggregate_update.fused_payload_update.Function()) {
		return SljitFusedPayloadSourceOverrideStatus::NONE;
	}
	if (aggregate_update.payload_source_layout != SljitAggregatePayloadSourceLayout::FUSED_COMBINED) {
		return SljitFusedPayloadSourceOverrideStatus::NONE;
	}
	if (aggregate_update.combined_payload_source_not_null.size() !=
	    aggregate_update.combined_payload_source_indices.size()) {
		return SljitFusedPayloadSourceOverrideStatus::INVALID;
	}
	auto &fused_payload_sources = aggregate_update.combined_payload_source_indices;
	if (payload_source_indices.size() != fused_payload_sources.size()) {
		return SljitFusedPayloadSourceOverrideStatus::INVALID;
	}
	for (auto source_idx : payload_source_indices) {
		if (source_idx >= payload_input.ColumnCount()) {
			return SljitFusedPayloadSourceOverrideStatus::INVALID;
		}
	}
	return SljitFusedPayloadSourceOverrideStatus::READY;
}

} // namespace duckdb
