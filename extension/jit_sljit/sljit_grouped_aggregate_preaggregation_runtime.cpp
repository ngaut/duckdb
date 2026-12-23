//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_grouped_aggregate_preaggregation_runtime.cpp
//
//
//===----------------------------------------------------------------------===//

#include "sljit_grouped_aggregate_preaggregation_api.hpp"
#include "sljit_grouped_aggregate_pending_preaggregation_runtime.hpp"

namespace duckdb {

bool SljitTryPreaggregateInputVectorFusedAffinePrimitiveGroupsIntoPending(
    ExecutionRegionRuntime &runtime, SljitRegionExecutionScratch &scratch, idx_t op_idx, SljitExecutableRegionOp &op,
    DataChunk &input, const vector<ExecutionRowPointerGroupKeySource> &group_sources,
    const vector<idx_t> &payload_source_indices,
    const vector<const ExecutionPrimitiveAggregateUpdateLane *> &payload_lanes,
    ExecutionGroupedAggregateStateAddressBinding &grouped_state,
    SljitPendingPreaggregatedPrimitiveGroupBatch &pending) {
	return TryPreaggregateInputVectorFusedAffinePrimitiveGroupsIntoPending(runtime, scratch, op_idx, op, input,
	                                                                       group_sources, payload_source_indices,
	                                                                       payload_lanes, grouped_state, pending);
}

bool SljitTryPreaggregateInputVectorPrimitiveGroupsIntoPending(
    ExecutionRegionRuntime &runtime, SljitRegionExecutionScratch &scratch, idx_t op_idx, SljitExecutableRegionOp &op,
    DataChunk &input, const vector<ExecutionRowPointerGroupKeySource> &group_sources,
    const vector<idx_t> &payload_source_indices,
    const vector<const ExecutionPrimitiveAggregateUpdateLane *> &payload_lanes,
    ExecutionGroupedAggregateStateAddressBinding &grouped_state,
    SljitPendingPreaggregatedPrimitiveGroupBatch &pending) {
	return TryPreaggregateInputVectorPrimitiveGroupsIntoPending(runtime, scratch, op_idx, op, input, group_sources,
	                                                            payload_source_indices, payload_lanes, grouped_state,
	                                                            pending);
}

} // namespace duckdb
