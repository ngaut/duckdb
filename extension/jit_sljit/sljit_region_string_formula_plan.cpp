//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_region_string_formula_plan.cpp
//
//
//===----------------------------------------------------------------------===//

#include "sljit_region_plan_internal.hpp"

#include "sljit_native_codegen.hpp"
#include "sljit_register_layout.hpp"
#include "sljit_typed_expression_plan.hpp"
#include "sljit_typed_expression_simd_codegen.hpp"

namespace duckdb {

bool TryReadNativeRegionStringFormula(const ExecutionExpressionIR &root, bool require_boolean,
                                      SljitNativeRegionExpressionPlan &expr) {
	if (root.return_type.id() != LogicalTypeId::BOOLEAN) {
		return false;
	}
	SljitNativeRegionExpressionPlan plan;
	plan.kind = SljitNativeRegionExpressionKind::STRING_FORMULA;
	plan.return_type = root.return_type;
	AttachSljitNativeExpressionTree(root, plan);
	auto &tree = *plan.expression_tree;
	SljitStringMatchFormula formula;
	if (TryReadSljitStringMatchFormula(tree, formula)) {
		if (!formula.HasNonMatchTest()) {
			return false;
		}
		plan.string_formulas.push_back(std::move(formula));
		expr = std::move(plan);
		return true;
	}
	if (!require_boolean || tree.kind != ExecutionExpressionIRKind::CONJUNCTION ||
	    tree.conjunction_op != ExecutionExpressionConjunctionOp::AND) {
		return false;
	}
	// the conjuncts the trees evaluate select first, and the formulas narrow the rows they keep: a conjunct after a
	// formula then runs on rows the formula rejects, which it may only when it cannot raise an error
	vector<unique_ptr<ExecutionExpressionIR>> tree_conjuncts;
	for (auto &child : tree.children) {
		if (TryReadSljitStringMatchFormula(*child, formula) && formula.HasNonMatchTest()) {
			plan.string_formulas.push_back(std::move(formula));
			continue;
		}
		if (!plan.string_formulas.empty() && !SljitExpressionIRCannotThrow(*child)) {
			return false;
		}
		tree_conjuncts.push_back(child->Copy());
	}
	if (plan.string_formulas.empty()) {
		return false;
	}
	if (!tree_conjuncts.empty()) {
		plan.string_formula_tree = TryPrepareSljitTypedExpressionTree(*MakeSljitTreeAnd(std::move(tree_conjuncts)));
		if (!plan.string_formula_tree) {
			return false;
		}
	}
	expr = std::move(plan);
	return true;
}

bool SljitStringFilterHasPackedPrefix(const SljitNativeRegionExpressionPlan &filter) {
	if (!GetSljitNativeVectorRegisterLayout().HasOptionalInvariant() || !filter.expression_tree) {
		return false;
	}
	switch (filter.kind) {
	case SljitNativeRegionExpressionKind::STRING_FORMULA:
		// the formulas follow the AND's leading packed conjuncts
		return TryPlanSljitTypedExpressionTreePackedPrefix(*filter.expression_tree).supported;
	case SljitNativeRegionExpressionKind::TYPED_EXPRESSION_TREE:
		return SljitTypedExpressionTreeReadsStrings(*filter.expression_tree) &&
		       GetSljitTypedExpressionTreeSelectFacts(*filter.expression_tree).packed_prefix;
	default:
		return false;
	}
}

} // namespace duckdb
