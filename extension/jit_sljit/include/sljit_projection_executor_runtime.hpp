//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_projection_executor_runtime.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_direct_projection_batch_runtime.hpp"
#include "sljit_direct_projection_fixed_fused_runtime.hpp"
#include "sljit_direct_projection_fixed_materialization_runtime.hpp"
#include "sljit_direct_projection_fixed_source_runtime.hpp"
#include "sljit_filter_runtime.hpp"
#include "sljit_inline_string_decompress_projection_runtime.hpp"
#include "sljit_projection_expression_runtime.hpp"
#include "sljit_region_runtime_state.hpp"

namespace duckdb {

template <class SCRATCH>
static void SljitExecuteProjection(ExecutionRegionRuntime &runtime, SCRATCH &scratch, idx_t op_idx,
                                   SljitExecutableRegionOp &op, DataChunk &input, DataChunk &output,
                                   const SelectionVector *execute_sel = nullptr,
                                   idx_t count = DConstants::INVALID_INDEX) {
	if (count == DConstants::INVALID_INDEX) {
		count = input.size();
	}
	if (!execute_sel && SljitTryFastInlineStringDecompressProjection(op, input, output, count)) {
		RecordSljitRegionBackendWork(runtime, count);
		return;
	}
	// the fused loop writes its projections' output vectors at once over a batch whose sources are flat and valid
	auto &projection_scratch = scratch.ProjectionScratch(op_idx);
	auto &fused_indices = op.FusedProjectionPlan().projection_indices;
	const bool fused =
	    !execute_sel && TryPrepareFusedProjectionSources(op, input, 0, count, nullptr, projection_scratch);
	if (fused) {
		for (idx_t fused_idx = 0; fused_idx < fused_indices.size(); fused_idx++) {
			auto &result = output.data[fused_indices[fused_idx]];
			result.SetVectorType(VectorType::FLAT_VECTOR);
			FlatVector::ValidityMutable(result).Reset(count);
			projection_scratch.result_data[fused_idx] = FlatVector::GetDataMutable(result);
		}
		RunFusedProjection(runtime, op, count, projection_scratch);
		for (auto projection_idx : fused_indices) {
			FlatVector::SetSize(output.data[projection_idx], count_t(count));
		}
	}
	for (idx_t col_idx = 0; col_idx < op.Projections().size(); col_idx++) {
		if (fused && projection_scratch.fused[col_idx]) {
			continue;
		}
		SljitExecuteProjectionExpression(op.Projections()[col_idx], input, output.data[col_idx], execute_sel, count,
		                                 scratch.ExpressionAdapterScratch(op_idx, col_idx), &runtime);
	}
	output.SetChildCardinality(count);
}

static bool SljitTryBindProjectionExpressionBatchTarget(Vector &target, const LogicalType &return_type,
                                                        idx_t current_size, idx_t count, data_ptr_t &target_data,
                                                        bool require_direct_projection_type = true) {
	if (target.GetVectorType() != VectorType::FLAT_VECTOR || target.GetType() != return_type ||
	    FlatVector::GetCapacity(target) < current_size + count ||
	    (require_direct_projection_type && !SljitDirectProjectionBatchSupportsType(target.GetType()))) {
		return false;
	}
	target_data = FlatVector::GetDataMutable(target) + current_size * GetTypeIdSize(target.GetType().InternalType());
	return true;
}

static void SljitExecuteProjectionExpressionToFlatBatchTarget(SljitExecutableRegionExpression &expr, DataChunk &input,
                                                              Vector &target, data_ptr_t target_data,
                                                              idx_t current_size, idx_t count,
                                                              const SelectionVector *execute_sel,
                                                              SljitExpressionAdapterScratch &adapter_scratch,
                                                              optional_ptr<ExecutionRegionRuntime> runtime) {
	Vector result(expr.plan.return_type, target_data, count);
	SljitExecuteProjectionExpression(expr, input, result, execute_sel, count, adapter_scratch, runtime);
	SljitCopyDirectProjectionResultToBatch(result, target, target_data, current_size, count);
}

static void SljitExecuteProjectionExpressionToFlatBatchTarget(SljitExecutableRegionExpression &expr, DataChunk &input,
                                                              Vector &target, idx_t current_size, idx_t count,
                                                              const SelectionVector *execute_sel,
                                                              SljitExpressionAdapterScratch &adapter_scratch,
                                                              optional_ptr<ExecutionRegionRuntime> runtime) {
	data_ptr_t target_data;
	if (!SljitTryBindProjectionExpressionBatchTarget(target, expr.plan.return_type, current_size, count, target_data)) {
		throw InternalException("SLJIT projection expression batch target is incompatible");
	}
	SljitExecuteProjectionExpressionToFlatBatchTarget(expr, input, target, target_data, current_size, count,
	                                                  execute_sel, adapter_scratch, runtime);
}

static bool SljitTryExecuteProjectionExpressionToBatch(SljitExecutableRegionExpression &expr, DataChunk &input,
                                                       Vector &target, idx_t current_size, idx_t count,
                                                       const SelectionVector *execute_sel,
                                                       SljitExpressionAdapterScratch &adapter_scratch,
                                                       optional_ptr<ExecutionRegionRuntime> runtime) {
	data_ptr_t target_data;
	if (!SljitTryBindProjectionExpressionBatchTarget(target, expr.plan.return_type, current_size, count, target_data)) {
		return false;
	}
	if (DirectAppendSupportsFixedSizeType(target.GetType())) {
		SljitExecuteProjectionExpressionToFlatBatchTarget(expr, input, target, target_data, current_size, count,
		                                                  execute_sel, adapter_scratch, runtime);
		return true;
	}
	Vector result(expr.plan.return_type);
	SljitExecuteProjectionExpression(expr, input, result, execute_sel, count, adapter_scratch, runtime);
	target.Copy(result, *FlatVector::IncrementalSelectionVector(), count, 0, current_size, count);
	return true;
}

template <class SCRATCH>
static void SljitExecuteProjectionExpressionsToBatch(ExecutionRegionRuntime &runtime, SCRATCH &scratch,
                                                     idx_t projection_idx, SljitExecutableRegionOp &projection_op,
                                                     DataChunk &input, DataChunk &batch,
                                                     const vector<uint8_t> &skip_projection,
                                                     const vector<idx_t> &projection_to_output) {
	const auto current_size = batch.size();
	const auto count = input.size();
	for (idx_t projected_idx = 0; projected_idx < projection_op.Projections().size(); projected_idx++) {
		if (projected_idx < skip_projection.size() && skip_projection[projected_idx]) {
			continue;
		}
		if (projected_idx >= projection_to_output.size() ||
		    projection_to_output[projected_idx] == DConstants::INVALID_INDEX) {
			throw InternalException("SLJIT direct batch projection target mapping is missing");
		}
		const auto output_idx = projection_to_output[projected_idx];
		auto &target = batch.data[output_idx];
		auto &projection = projection_op.Projections()[projected_idx];
		SljitExecuteProjectionExpressionToFlatBatchTarget(
		    projection, input, target, current_size, count, nullptr,
		    scratch.ExpressionAdapterScratch(projection_idx, projected_idx), &runtime);
	}
	SljitFinishDirectProjectionBatchTargets(batch, current_size + count, false);
}

template <class SCRATCH>
static bool SljitTryDirectMaterializeFixedProjectionToBatch(
    ExecutionRegionRuntime &runtime, SCRATCH &scratch, idx_t projection_idx, SljitExecutableRegionOp &projection_op,
    DataChunk &input, DataChunk &batch, optional_ptr<const vector<idx_t>> output_to_projection = nullptr,
    optional_ptr<const vector<uint8_t>> extra_skip_projection = nullptr,
    optional_ptr<Vector> projected_hashes = nullptr) {
	if (input.size() == 0) {
		return false;
	}

	const auto current_size = batch.size();
	DirectAppendSlice slice;
	slice.source_offset = 0;
	slice.count = input.size();
	vector<uint8_t> skip_projection;
	vector<idx_t> projection_to_output;
	if (!SljitPrepareDirectProjectionBatchTargets(batch, projection_op, output_to_projection, slice, skip_projection,
	                                              projection_to_output, extra_skip_projection)) {
		return false;
	}

	SljitFixedDirectProjectionSourceCache source_cache;
	source_cache.Reset(input.ColumnCount());
	auto source_cache_ptr = optional_ptr<SljitFixedDirectProjectionSourceCache>(&source_cache);
	const auto stage_start = SljitRegionStageStart(runtime);
	auto &projection_scratch = scratch.ProjectionScratch(projection_idx);
	const bool remapped_projection = output_to_projection;
	auto materialize_with_expression_runtime = [&]() {
		SljitExecuteProjectionExpressionsToBatch(runtime, scratch, projection_idx, projection_op, input, batch,
		                                         skip_projection, projection_to_output);
		SljitFinishDirectProjectionBatchMaterialization(runtime, projection_idx, projection_op, remapped_projection,
		                                                batch, projected_hashes, input.size(), stage_start);
	};
	auto can_materialize_direct_fixed_projection = [&](optional_ptr<vector<uint8_t>> skip_projection_ptr) {
		return SljitTryDirectMaterializeFixedProjection(projection_op, input, nullptr, source_cache_ptr,
		                                                skip_projection_ptr);
	};
	auto materialize_direct_fixed_projection = [&](optional_ptr<vector<uint8_t>> skip_projection_ptr,
	                                               const char *shape_changed_message) {
		if (!SljitTryDirectMaterializeFixedProjection(projection_op, input, &slice, source_cache_ptr,
		                                              skip_projection_ptr,
		                                              optional_ptr<ExecutionRegionRuntime>(&runtime), projection_idx)) {
			throw InternalException(shape_changed_message);
		}
	};
	if (TryPrepareFusedProjectionSources(projection_op, input, slice.source_offset, slice.count, source_cache_ptr,
	                                     projection_scratch) &&
	    SljitFusedProjectionTargetsAreBound(projection_op, slice)) {
		vector<uint8_t> post_fused_skip;
		SljitBuildPostFusedProjectionSkip(skip_projection, projection_scratch.fused, post_fused_skip);
		auto post_fused_skip_ptr = optional_ptr<vector<uint8_t>>(&post_fused_skip);
		if (!can_materialize_direct_fixed_projection(post_fused_skip_ptr)) {
			materialize_with_expression_runtime();
			return true;
		}
		auto &fused_indices = projection_op.FusedProjectionPlan().projection_indices;
		for (idx_t fused_idx = 0; fused_idx < fused_indices.size(); fused_idx++) {
			projection_scratch.result_data[fused_idx] = slice.targets[fused_indices[fused_idx]];
		}
		RunFusedProjection(runtime, projection_op, slice.count, projection_scratch);
		materialize_direct_fixed_projection(post_fused_skip_ptr,
		                                    "SLJIT fused direct batch projection source shape changed after preflight");
	} else {
		auto skip_projection_ptr = optional_ptr<vector<uint8_t>>(&skip_projection);
		if (!can_materialize_direct_fixed_projection(skip_projection_ptr)) {
			materialize_with_expression_runtime();
			return true;
		}
		materialize_direct_fixed_projection(skip_projection_ptr,
		                                    "SLJIT fixed direct batch projection source shape changed after preflight");
	}

	SljitFinishDirectProjectionBatchTargets(batch, current_size + input.size());
	SljitFinishDirectProjectionBatchMaterialization(runtime, projection_idx, projection_op, remapped_projection, batch,
	                                                projected_hashes, input.size(), stage_start);
	return true;
}

} // namespace duckdb
