//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_ungrouped_aggregate_payload_update_runtime.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_aggregate_payload_runtime.hpp"
#include "sljit_native_binding_runtime.hpp"
#include "sljit_region_runtime_state.hpp"
#include "sljit_region_runtime_trace.hpp"

namespace duckdb {

static SinkResultType SljitExecuteNativeUngroupedAggregateUpdateFromInput(
    ExecutionRegionRuntime &runtime, ExecutionOperatorRuntime &native_runtime, SljitRegionExecutionScratch &scratch,
    idx_t op_idx, SljitExecutableRegionOp &op, DataChunk &payload_input, const vector<idx_t> &kernel_source_indices,
    const char *stage_name, const char *runtime_path) {
	auto &sink_info = op.AggregateUpdate().plan.sink_info;
	if (sink_info.Kind() != ExecutionRegionSinkKind::UNGROUPED_AGGREGATE_UPDATE ||
	    !op.AggregateUpdate().plan.UsesPrimitivePayloads() || op.AggregateUpdate().plan.use_grouped_state_addresses) {
		throw InternalException("SLJIT ungrouped aggregate direct update received a non-ungrouped aggregate");
	}
	auto &binding =
	    SljitBindRecordedNativeSink(runtime, native_runtime, scratch, op_idx, op.Kind(), payload_input, sink_info,
	                                "aggregate-update-runtime-binding-failed", "SLJIT aggregate update sink");
	if (!binding.ready || !binding.aggregate_update.ready || !binding.aggregate_update.primitive.ready) {
		throw InternalException("SLJIT ungrouped aggregate direct update sink binding is incomplete");
	}
	auto &kernel = op.AggregateUpdate().ungrouped_kernel;
	if (!kernel.IsExecutable()) {
		throw InternalException("SLJIT ungrouped aggregate direct update has no kernel");
	}
	auto &payload_lanes = scratch.AggregatePayloadLanes(op_idx, op.AggregateUpdate().payload_descriptors,
	                                                    binding.aggregate_update.primitive);
	if (payload_lanes.size() != sink_info.aggregates.size()) {
		throw InternalException("SLJIT ungrouped aggregate direct update primitive lane count mismatch");
	}
	auto &payload_scratch = scratch.AggregatePayloadScratch(op_idx);
	auto payload_stage_start = SljitRegionStageStart(runtime);
	SljitExecuteUngroupedUpdateKernel(kernel, kernel_source_indices, op.AggregateUpdate().payload_descriptors,
	                                  payload_lanes, payload_input, nullptr, payload_input.size(), payload_scratch);
	RecordSljitRegionStageRuntime(runtime, op_idx, op.Kind(), stage_name, payload_stage_start);
	RecordSljitRegionMaterializationElision(runtime, op.Kind(), runtime_path, payload_input.size());
	RecordSljitRegionGeneratedWork(runtime, op.Kind(), payload_input.size());
	return native_runtime.RecordSinkResult(payload_input.size(), SinkResultType::NEED_MORE_INPUT);
}

} // namespace duckdb
