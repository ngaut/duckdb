//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_executable_expression_inputs.cpp
//
//
//===----------------------------------------------------------------------===//

#include "sljit_codegen_internal.hpp"
#include "sljit_executable_expression_codegen.hpp"

#include "duckdb/common/exception.hpp"

namespace duckdb {

static void PopulateSljitExecutableInputSourceFacts(const vector<idx_t> &input_sources,
                                                    vector<bool> &input_source_not_null,
                                                    const vector<bool> *input_not_null) {
	input_source_not_null.clear();
	input_source_not_null.reserve(input_sources.size());
	for (auto input_source : input_sources) {
		input_source_not_null.push_back(SljitSourceKnownNotNull(input_not_null, input_source));
	}
}

static void PrepareExecutableRegionExpressionInputs(SljitExecutableRegionExpression &expr,
                                                    const vector<bool> *input_not_null) {
	auto &semantic = expr.plan;
	expr.input_source_indices.clear();
	expr.input_source_not_null.clear();
	expr.input_source_validity_only.clear();
	switch (semantic.kind) {
	case SljitNativeRegionExpressionKind::STRING_FORMULA:
	case SljitNativeRegionExpressionKind::TYPED_EXPRESSION_TREE:
		// the tree reads its sources by its own positions, which expression_tree_source_indices maps to input columns
		expr.input_source_indices = semantic.expression_tree_source_indices;
		PopulateSljitExecutableInputSourceFacts(expr.input_source_indices, expr.input_source_not_null, input_not_null);
		if (semantic.kind == SljitNativeRegionExpressionKind::TYPED_EXPRESSION_TREE && semantic.expression_tree) {
			expr.input_source_validity_only = CollectSljitTypedExpressionTreeValidityOnlySources(
			    {*semantic.expression_tree}, expr.input_source_indices.size());
		} else if (semantic.string_formula_tree) {
			expr.input_source_validity_only = CollectSljitTypedExpressionTreeValidityOnlySources(
			    {*semantic.string_formula_tree}, expr.input_source_indices.size());
		}
		return;
	default:
		return;
	}
}

void SljitPrepareExecutableRegionExpression(const SljitNativeRegionExpressionPlan &plan,
                                            SljitExecutableRegionExpression &expr, const vector<bool> *input_not_null,
                                            bool copy_auxiliary_expression_tree) {
	expr.plan = plan.Copy(copy_auxiliary_expression_tree, false);
	PrepareExecutableRegionExpressionInputs(expr, input_not_null);
}

SljitNativeRegionExpressionPlan SljitCopySemanticExpressionPlan(const SljitExecutableRegionExpression &expr) {
	return expr.plan.Copy(true, false);
}

} // namespace duckdb
