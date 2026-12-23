//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_grouped_aggregate_update_primitive.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_aggregate_contract_utils.hpp"
#include "sljit_region_executable.hpp"

namespace duckdb {

struct SljitProjectedInputGroupedAggregateDescriptor;

enum class SljitGroupedAggregateUpdateInputKind : uint8_t { MATERIALIZED, PROJECTED_INPUT };

struct SljitGroupedAggregateUpdatePrimitive {
	idx_t aggregate_idx = DConstants::INVALID_INDEX;
	idx_t filter_idx = DConstants::INVALID_INDEX;
	idx_t first_projection_idx = DConstants::INVALID_INDEX;
	idx_t final_projection_idx = DConstants::INVALID_INDEX;
	SljitGroupedAggregateUpdateInputKind input_kind = SljitGroupedAggregateUpdateInputKind::MATERIALIZED;
	shared_ptr<SljitProjectedInputGroupedAggregateDescriptor> projected_direct_update;

	//! Whether the update executes the filter before it
	bool IsFiltered() const {
		return filter_idx != DConstants::INVALID_INDEX;
	}
};

//! The grouped aggregate's fused perfect-hash kernel evaluates the filter in the pass that updates the groups
static bool SljitGroupedAggregateHasFusedFilteredKernel(const SljitExecutableRegionOp &aggregate) {
	return aggregate.Kind() == SljitNativeRegionOpKind::AGGREGATE_UPDATE &&
	       aggregate.AggregateUpdate().filtered_update.IsExecutable();
}

static bool SljitGroupedAggregateUpdateCanUseDirectPrimitivePayloadUpdate(const SljitExecutableRegionOp &op) {
	if (op.Kind() != SljitNativeRegionOpKind::AGGREGATE_UPDATE ||
	    !op.AggregateUpdate().plan.GeneratesUpdate(ExecutionRegionSinkKind::HASH_AGGREGATE_UPDATE)) {
		return false;
	}
	auto &sink_info = op.AggregateUpdate().plan.sink_info;
	if (SljitAggregateSinkHasDistinctState(sink_info)) {
		return false;
	}
	return !sink_info.groups.empty() && sink_info.aggregates.size() == op.AggregateUpdate().payloads.size();
}

//! A filtered grouped update executes through the fused kernel, or selects rows with the filter's compiled
//! selection and updates the selected rows directly. A recipe step that owns its filter leaves it without a
//! standalone selector, so the second way needs one compiled already (a filter whose codegen deferred to the
//! fused kernel has none).
static bool SljitCanBindFilteredGroupedAggregateUpdatePrimitive(const vector<SljitExecutableRegionOp> &ops,
                                                                idx_t filter_idx, idx_t aggregate_idx) {
	if (filter_idx >= ops.size() || ops[filter_idx].Kind() != SljitNativeRegionOpKind::FILTER ||
	    aggregate_idx >= ops.size()) {
		return false;
	}
	auto &aggregate = ops[aggregate_idx];
	auto &filter = ops[filter_idx].Filter();
	return SljitGroupedAggregateHasFusedFilteredKernel(aggregate) ||
	       (filter && filter->expression.HasSelectionKernel() &&
	        SljitGroupedAggregateUpdateCanUseDirectPrimitivePayloadUpdate(aggregate));
}

static bool SljitTryBindGroupedAggregateUpdatePrimitive(const vector<SljitExecutableRegionOp> &ops, idx_t aggregate_idx,
                                                        SljitGroupedAggregateUpdatePrimitive &primitive) {
	if (aggregate_idx >= ops.size() ||
	    !SljitGroupedAggregateUpdateCanUseDirectPrimitivePayloadUpdate(ops[aggregate_idx])) {
		return false;
	}
	SljitGroupedAggregateUpdatePrimitive candidate;
	candidate.aggregate_idx = aggregate_idx;
	primitive = std::move(candidate);
	return true;
}

static bool SljitTryBindFilteredGroupedAggregateUpdatePrimitive(const vector<SljitExecutableRegionOp> &ops,
                                                                idx_t filter_idx, idx_t aggregate_idx,
                                                                SljitGroupedAggregateUpdatePrimitive &primitive) {
	if (!SljitCanBindFilteredGroupedAggregateUpdatePrimitive(ops, filter_idx, aggregate_idx)) {
		return false;
	}
	SljitGroupedAggregateUpdatePrimitive candidate;
	candidate.aggregate_idx = aggregate_idx;
	candidate.filter_idx = filter_idx;
	primitive = std::move(candidate);
	return true;
}

} // namespace duckdb
