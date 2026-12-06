//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_executable_projection_codegen.cpp
//
//
//===----------------------------------------------------------------------===//

#include "sljit_executable_expression_codegen.hpp"

#include "sljit_native_codegen.hpp"
#include "sljit_typed_expression_plan.hpp"

#include "duckdb/storage/table/direct_append_stats.hpp"

namespace duckdb {

//! Renumbers the tree's references, which name the projection's sources, as the fused loop's sources
static void RemapSljitFusedProjectionReferences(ExecutionExpressionIR &node, const vector<idx_t> &source_indices,
                                                SljitFusedProjectionPlan &plan) {
	if (node.kind == ExecutionExpressionIRKind::REFERENCE) {
		const auto input_index = source_indices[node.ref_index];
		idx_t fused_index = 0;
		while (fused_index < plan.input_sources.size() && plan.input_sources[fused_index] != input_index) {
			fused_index++;
		}
		if (fused_index == plan.input_sources.size()) {
			plan.input_sources.push_back(input_index);
		}
		node.ref_index = fused_index;
		return;
	}
	for (auto child : {node.left.get(), node.right.get(), node.else_node.get()}) {
		if (child) {
			RemapSljitFusedProjectionReferences(*child, source_indices, plan);
		}
	}
	for (auto &child : node.children) {
		RemapSljitFusedProjectionReferences(*child, source_indices, plan);
	}
}

//! A typed tree the fused loop computes: its result and its sources are fixed-size values
static bool SljitProjectionJoinsFusedLoop(const SljitExecutableRegionOp &op,
                                          const SljitExecutableRegionExpression &expr) {
	auto &plan = expr.plan;
	if (plan.kind != SljitNativeRegionExpressionKind::TYPED_EXPRESSION_TREE || !plan.expression_tree ||
	    !DirectAppendSupportsFixedSizeType(plan.return_type) ||
	    !SljitTypedExpressionTreeProjectionFuses(*plan.expression_tree)) {
		return false;
	}
	auto &source_indices =
	    expr.input_source_indices.empty() ? plan.expression_tree_source_indices : expr.input_source_indices;
	for (auto input_index : source_indices) {
		if (input_index >= op.input_types.size() || !DirectAppendSupportsFixedSizeType(op.input_types[input_index])) {
			return false;
		}
	}
	return true;
}

bool SljitTryBuildFusedProjection(SljitExecutableRegionOp &op, string &error) {
	auto &fused_plan = op.FusedProjectionPlan();
	fused_plan = SljitFusedProjectionPlan();
	vector<unique_ptr<ExecutionExpressionIR>> trees;
	for (idx_t projection_idx = 0; projection_idx < op.Projections().size(); projection_idx++) {
		auto &expr = op.Projections()[projection_idx];
		if (!SljitProjectionJoinsFusedLoop(op, expr)) {
			continue;
		}
		auto &source_indices =
		    expr.input_source_indices.empty() ? expr.plan.expression_tree_source_indices : expr.input_source_indices;
		auto tree = expr.plan.expression_tree->Copy();
		RemapSljitFusedProjectionReferences(*tree, source_indices, fused_plan);
		fused_plan.projection_indices.push_back(projection_idx);
		trees.push_back(std::move(tree));
	}
	if (trees.empty()) {
		return true;
	}
	vector<reference<const ExecutionExpressionIR>> roots;
	for (auto &tree : trees) {
		roots.push_back(*tree);
	}
	SljitNativeVectorFunction function = nullptr;
	auto code = BuildSljitNativeTypedExpressionTreeProjection(roots, function, error);
	if (!code || !function) {
		return false;
	}
	op.FusedProjection() = SljitCompiledFunction<SljitNativeVectorFunction>(std::move(code), function);
	return true;
}

} // namespace duckdb
