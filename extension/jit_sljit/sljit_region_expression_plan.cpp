//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_region_expression_plan.cpp
//
//
//===----------------------------------------------------------------------===//

#include "sljit_region_plan_internal.hpp"

#include "sljit_native_codegen.hpp"
#include "sljit_native_plan.hpp"
#include "sljit_native_util.hpp"
#include "sljit_register_layout.hpp"
#include "sljit_typed_expression_plan.hpp"
#include "sljit_typed_expression_simd_codegen.hpp"

#include "duckdb/common/types/decimal.hpp"

#include <algorithm>

namespace duckdb {

static bool TryReadNativeRegionExpressionKind(const ExecutionExpressionIR &root, bool require_boolean,
                                              SljitNativeRegionExpressionPlan &expr) {
	if (!require_boolean && root.kind == ExecutionExpressionIRKind::CONSTANT) {
		expr.kind = SljitNativeRegionExpressionKind::CONSTANT;
		expr.return_type = root.return_type;
		expr.constant_value = root.constant;
		return true;
	}

	if (!require_boolean && root.kind == ExecutionExpressionIRKind::REFERENCE) {
		expr.kind = SljitNativeRegionExpressionKind::REFERENCE;
		expr.return_type = root.return_type;
		expr.source_index = root.ref_index;
		return true;
	}

	if (!require_boolean && TryReadNativeScalarIntrinsicRegionExpression(root, expr)) {
		return true;
	}

	// any other expression is a typed tree, whose generated selector chooses packed evaluation, a packed prefix with
	// its residual, or a generated scalar loop from the same plan
	return TryBuildSljitNativeTypedExpressionTreePlan(root, expr);
}

bool SljitStringFilterHasPackedPrefix(const SljitNativeRegionExpressionPlan &filter) {
	return GetSljitNativeVectorRegisterLayout().HasOptionalInvariant() &&
	       filter.kind == SljitNativeRegionExpressionKind::TYPED_EXPRESSION_TREE && filter.expression_tree &&
	       SljitTypedExpressionTreeReadsStrings(*filter.expression_tree) &&
	       GetSljitTypedExpressionTreeSelectFacts(*filter.expression_tree).packed_prefix;
}

//! Every plan carries the typed expression tree of its expression when the trees evaluate it, so the kernels that
//! evaluate trees take any plan, and whether the expression can raise an error
bool TryReadNativeRegionExpression(const ExecutionExpressionIR &root, bool require_boolean,
                                   SljitNativeRegionExpressionPlan &expr) {
	if (!TryReadNativeRegionExpressionKind(root, require_boolean, expr)) {
		return false;
	}
	expr.cannot_throw = SljitExpressionIRCannotThrow(root);
	if (!expr.expression_tree) {
		SljitNativeRegionExpressionPlan expression_tree;
		if (TryBuildSljitNativeTypedExpressionTreePlan(root, expression_tree)) {
			expr.expression_tree = std::move(expression_tree.expression_tree);
			expr.expression_tree_source_indices = std::move(expression_tree.expression_tree_source_indices);
		}
	}
	return true;
}

//! The type a narrow signed value compares as: INTEGER for TINYINT/SMALLINT, the same-scale DECIMAL64 for a DECIMAL
//! stored in 16 or 32 bits (whose raw integer the generated loops sign-extend), or nothing for any other type
static bool TryGetSljitWidenedComparisonType(const ExecutionExpressionIR &node, LogicalType &widened) {
	if (node.return_type.id() == LogicalTypeId::DECIMAL) {
		if (node.physical_type != PhysicalType::INT16 && node.physical_type != PhysicalType::INT32) {
			return false;
		}
		widened = LogicalType::DECIMAL(Decimal::MAX_WIDTH_INT64, DecimalType::GetScale(node.return_type));
		return true;
	}
	if (!node.return_type.IsIntegral() ||
	    (node.physical_type != PhysicalType::INT8 && node.physical_type != PhysicalType::INT16)) {
		return false;
	}
	widened = LogicalType::INTEGER;
	return true;
}

//! A narrow signed column or constant, or a column widened to another narrow type of the same scale, with the type
//! it compares as
static bool TryGetSljitNarrowSignedValue(const ExecutionExpressionIR &node, LogicalType &widened) {
	if (!TryGetSljitWidenedComparisonType(node, widened)) {
		return false;
	}
	if (node.kind == ExecutionExpressionIRKind::CAST) {
		LogicalType source_widened;
		return !node.try_cast && node.left && node.left->kind == ExecutionExpressionIRKind::REFERENCE &&
		       TryGetSljitWidenedComparisonType(*node.left, source_widened) && source_widened == widened &&
		       GetTypeIdSize(node.left->physical_type) <= GetTypeIdSize(node.physical_type);
	}
	return node.kind == ExecutionExpressionIRKind::REFERENCE || node.kind == ExecutionExpressionIRKind::CONSTANT;
}

//! A narrow signed value as the type it compares as: a constant converts exactly, a column takes a widening cast,
//! and a widening cast widens to that type instead
static void SljitWidenNarrowSignedValue(unique_ptr<ExecutionExpressionIR> &node, const LogicalType &widened) {
	if (node->kind == ExecutionExpressionIRKind::CONSTANT) {
		node->constant = node->constant.DefaultCastAs(widened);
		node->return_type = widened;
		node->physical_type = widened.InternalType();
		return;
	}
	if (node->kind != ExecutionExpressionIRKind::CAST) {
		auto cast = make_uniq<ExecutionExpressionIR>();
		cast->kind = ExecutionExpressionIRKind::CAST;
		cast->validity = ExecutionExpressionValidityKind::CHILD;
		cast->source = ExecutionExpressionSourceKind::DERIVED;
		cast->left = std::move(node);
		node = std::move(cast);
	}
	node->return_type = widened;
	node->physical_type = widened.InternalType();
	node->exception_behavior = ExecutionExpressionExceptionKind::NONE;
}

//! Widening never changes a comparison, and the generated loops read a narrow column with one sign-extending load
bool SljitWidenNarrowSignedComparisons(ExecutionExpressionIR &node) {
	LogicalType left_widened;
	LogicalType right_widened;
	if (node.kind == ExecutionExpressionIRKind::BINARY && SljitTypedExpressionTreeComparisonSupported(node.binary_op) &&
	    node.left && node.right && TryGetSljitNarrowSignedValue(*node.left, left_widened) &&
	    TryGetSljitNarrowSignedValue(*node.right, right_widened) && left_widened == right_widened) {
		SljitWidenNarrowSignedValue(node.left, left_widened);
		SljitWidenNarrowSignedValue(node.right, right_widened);
		return true;
	}
	bool changed = false;
	for (auto child : {node.left.get(), node.right.get(), node.else_node.get()}) {
		if (child) {
			changed = SljitWidenNarrowSignedComparisons(*child) || changed;
		}
	}
	for (auto &child : node.children) {
		changed = SljitWidenNarrowSignedComparisons(*child) || changed;
	}
	return changed;
}

bool SljitExpressionMatchesStringPattern(const ExecutionExpressionIR &node) {
	SljitStringMatch match;
	if (TryReadSljitStringMatchShape(node, match)) {
		return !match.HasValueWithoutSearch() || match.kind == SljitStringMatchKind::ENDS_WITH;
	}
	return (node.left && SljitExpressionMatchesStringPattern(*node.left)) ||
	       (node.right && SljitExpressionMatchesStringPattern(*node.right)) ||
	       std::any_of(node.children.begin(), node.children.end(), [](const unique_ptr<ExecutionExpressionIR> &child) {
		       return SljitExpressionMatchesStringPattern(*child);
	       });
}

//! What the string tests of a node cost a row next to its other tests, in rough units
static idx_t SljitStringTestCost(const ExecutionExpressionIR &node) {
	static constexpr idx_t SEARCH_COST = 8;
	SljitStringMatch match;
	if (TryReadSljitStringMatchShape(node, match)) {
		return match.HasValueWithoutSearch() ? 1 : SEARCH_COST;
	}
	idx_t cost = 0;
	for (auto child : {node.left.get(), node.right.get(), node.else_node.get()}) {
		cost += child ? SljitStringTestCost(*child) : 0;
	}
	for (auto &child : node.children) {
		cost += SljitStringTestCost(*child);
	}
	return cost;
}

bool SljitOrderConjunctionsByCost(ExecutionExpressionIR &node) {
	bool changed = false;
	for (auto child : {node.left.get(), node.right.get(), node.else_node.get()}) {
		if (child) {
			changed = SljitOrderConjunctionsByCost(*child) || changed;
		}
	}
	for (auto &child : node.children) {
		changed = SljitOrderConjunctionsByCost(*child) || changed;
	}
	if (node.kind != ExecutionExpressionIRKind::CONJUNCTION || !SljitExpressionIRCannotThrow(node)) {
		return changed;
	}
	auto cheaper = [](const unique_ptr<ExecutionExpressionIR> &left, const unique_ptr<ExecutionExpressionIR> &right) {
		return SljitStringTestCost(*left) < SljitStringTestCost(*right);
	};
	if (std::is_sorted(node.children.begin(), node.children.end(), cheaper)) {
		return changed;
	}
	std::stable_sort(node.children.begin(), node.children.end(), cheaper);
	return true;
}

bool TryLowerNativeRegionExpression(const ExecutionExpressionFragment &fragment, bool require_boolean,
                                    SljitNativeRegionExpressionPlan &expr, string &error, bool render_diagnostics) {
	if (!fragment.root) {
		error = "sljit-expression-lowering-missing-root";
		return false;
	}
	auto rewritten = fragment.root->Copy();
	bool changed = require_boolean && SljitExpandFilterConstantOrNull(rewritten);
	changed = SljitWidenNarrowSignedComparisons(*rewritten) || changed;
	changed = SljitOrderConjunctionsByCost(*rewritten) || changed;
	const auto &root = changed ? *rewritten : *fragment.root;
	if (!TryReadNativeRegionExpression(root, require_boolean, expr)) {
		error = "sljit-expression-lowering-unsupported";
		error += ";root_kind=" + string(ExecutionExpressionIRKindToString(root.kind));
		error += ";logical_type=" + root.return_type.ToString();
		error += require_boolean ? ";required=boolean" : ";required=value";
		if (render_diagnostics && !fragment.ir.empty()) {
			error += ";ir=" + fragment.ir;
		}
		return false;
	}
	if (render_diagnostics) {
		expr.ir = fragment.ir;
	}
	return true;
}

} // namespace duckdb
