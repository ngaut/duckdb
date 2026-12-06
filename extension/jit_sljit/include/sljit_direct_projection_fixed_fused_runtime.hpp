//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_direct_projection_fixed_fused_runtime.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_direct_projection_fixed_source_runtime.hpp"
#include "sljit_region_runtime_trace.hpp"

#include "duckdb/common/exception.hpp"

namespace duckdb {

//! Points the fused loop at its sources over the slice, which it reads as flat and valid: false when one is not, and
//! the projections then run one at a time
template <class PROJECTION_SCRATCH>
static bool TryPrepareFusedProjectionSources(SljitExecutableRegionOp &op, DataChunk &input, idx_t source_offset,
                                             idx_t count,
                                             optional_ptr<SljitFixedDirectProjectionSourceCache> source_cache,
                                             PROJECTION_SCRATCH &adapter_scratch) {
	auto &fused_plan = op.FusedProjectionPlan();
	if (fused_plan.projection_indices.empty() || !op.FusedProjection().Function()) {
		return false;
	}
	adapter_scratch.Prepare(op.Projections().size(), true);
	adapter_scratch.sources.Resize(fused_plan.input_sources.size());
	for (idx_t source_idx = 0; source_idx < fused_plan.input_sources.size(); source_idx++) {
		const auto input_index = fused_plan.input_sources[source_idx];
		UnifiedVectorFormat local_source_format;
		UnifiedVectorFormat *source_format;
		if (!PrepareFixedDirectProjectionSource(input, input_index, source_offset, count, source_cache,
		                                        local_source_format, source_format)) {
			return false;
		}
		adapter_scratch.sources.SetData(
		    source_idx, OffsetFixedSizeData(source_format->data, input.data[input_index].GetType(), source_offset));
	}
	for (auto projection_idx : fused_plan.projection_indices) {
		adapter_scratch.fused[projection_idx] = 1;
	}
	return true;
}

static bool SljitFusedProjectionTargetsAreBound(SljitExecutableRegionOp &op, DirectAppendSlice &slice) {
	if (slice.targets.size() != op.Projections().size()) {
		return false;
	}
	for (auto projection_idx : op.FusedProjectionPlan().projection_indices) {
		if (projection_idx >= slice.targets.size() || !slice.targets[projection_idx]) {
			return false;
		}
	}
	return true;
}

//! Runs the fused loop over the rows of the prepared sources into the result pointers, the i-th fused projection's at
//! result_data[i]
template <class PROJECTION_SCRATCH>
static void RunFusedProjection(ExecutionRegionRuntime &runtime, SljitExecutableRegionOp &op, idx_t count,
                               PROJECTION_SCRATCH &adapter_scratch) {
	SljitNativeVectorInput native_input;
	native_input.source_data_array = adapter_scratch.sources.DataArray();
	native_input.result_data_array = adapter_scratch.result_data.data();
	native_input.count = count;
	native_input.has_error = false;
	SljitExecuteNativeFunction(op.FusedProjection().Function(), native_input);
	RecordSljitRegionGeneratedWork(runtime, SljitNativeRegionOpKind::PROJECTION, count);
	if (runtime.TraceRuntime()) {
		runtime.RecordJitRuntimePath("projection.fused_loop", count);
	}
}

} // namespace duckdb
