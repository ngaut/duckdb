//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_grouped_aggregate_preaggregation_api.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/optional_ptr.hpp"

namespace duckdb {

class DataChunk;
class ExecutionRegionRuntime;
struct ExecutionGroupedAggregateStateAddressBinding;
struct ExecutionPrimitiveAggregateUpdateLane;
struct ExecutionRowPointerGroupKeySource;
struct SljitAggregatePayloadAdapterScratch;
enum class SljitAggregatePayloadSourceLayout : uint8_t;
struct SljitExecutableRegionOp;
struct SljitGroupedReductionLaneBinding;
struct SljitPendingPreaggregatedPrimitiveGroupBatch;
struct SljitPreaggregatedPrimitiveAggregateScratch;
struct SljitRegionExecutionScratch;

bool SljitTryPreaggregateInputVectorFusedAffinePrimitiveGroupsIntoPending(
    ExecutionRegionRuntime &runtime, SljitRegionExecutionScratch &scratch, idx_t op_idx, SljitExecutableRegionOp &op,
    DataChunk &input, const vector<ExecutionRowPointerGroupKeySource> &group_sources,
    const vector<idx_t> &payload_source_indices,
    const vector<const ExecutionPrimitiveAggregateUpdateLane *> &payload_lanes,
    ExecutionGroupedAggregateStateAddressBinding &grouped_state, SljitPendingPreaggregatedPrimitiveGroupBatch &pending);

bool SljitTryPreaggregateInputVectorPrimitiveGroupsIntoPending(
    ExecutionRegionRuntime &runtime, SljitRegionExecutionScratch &scratch, idx_t op_idx, SljitExecutableRegionOp &op,
    DataChunk &input, const vector<ExecutionRowPointerGroupKeySource> &group_sources,
    const vector<idx_t> &payload_source_indices,
    const vector<const ExecutionPrimitiveAggregateUpdateLane *> &payload_lanes,
    ExecutionGroupedAggregateStateAddressBinding &grouped_state, SljitPendingPreaggregatedPrimitiveGroupBatch &pending);

} // namespace duckdb
