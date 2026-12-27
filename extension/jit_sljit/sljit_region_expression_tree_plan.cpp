//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_region_expression_tree_plan.cpp
//
//
//===----------------------------------------------------------------------===//

#include "sljit_region_plan_internal.hpp"

#include "sljit_native_plan.hpp"
#include "sljit_typed_expression_plan.hpp"

namespace duckdb {

static void RemapSljitNativeTreeReferences(ExecutionExpressionIR &node, vector<idx_t> &source_indices) {
	if (node.kind == ExecutionExpressionIRKind::REFERENCE) {
		auto source_idx = node.ref_index;
		for (idx_t map_idx = 0; map_idx < source_indices.size(); map_idx++) {
			if (source_indices[map_idx] == source_idx) {
				node.ref_index = map_idx;
				return;
			}
		}
		node.ref_index = source_indices.size();
		source_indices.push_back(source_idx);
		return;
	}
	if (node.left) {
		RemapSljitNativeTreeReferences(*node.left, source_indices);
	}
	if (node.right) {
		RemapSljitNativeTreeReferences(*node.right, source_indices);
	}
	if (node.else_node) {
		RemapSljitNativeTreeReferences(*node.else_node, source_indices);
	}
	for (auto &child : node.children) {
		RemapSljitNativeTreeReferences(*child, source_indices);
	}
}

void AttachSljitNativeExpressionTree(const ExecutionExpressionIR &root, SljitNativeRegionExpressionPlan &expr) {
	expr.expression_tree = root.Copy();
	expr.expression_tree_source_indices.clear();
	RemapSljitNativeTreeReferences(*expr.expression_tree, expr.expression_tree_source_indices);
}

static unique_ptr<ExecutionExpressionIR> MakeSljitTreeBoolean(ExecutionExpressionIRKind kind,
                                                              ExecutionExpressionValidityKind validity) {
	auto node = make_uniq<ExecutionExpressionIR>();
	node->kind = kind;
	node->return_type = LogicalType::BOOLEAN;
	node->physical_type = PhysicalType::BOOL;
	node->validity = validity;
	node->source = ExecutionExpressionSourceKind::DERIVED;
	node->exception_behavior = ExecutionExpressionExceptionKind::NONE;
	return node;
}

//! `column op value`; a comparison with a NULL constant is the NULL boolean
static unique_ptr<ExecutionExpressionIR> MakeSljitTreeComparison(ExecutionExpressionBinaryOp op,
                                                                 const ExecutionExpressionIR &column,
                                                                 unique_ptr<ExecutionExpressionIR> value) {
	if (value->kind == ExecutionExpressionIRKind::CONSTANT && value->constant.IsNull()) {
		auto null =
		    MakeSljitTreeBoolean(ExecutionExpressionIRKind::CONSTANT, ExecutionExpressionValidityKind::CONSTANT_NULL);
		null->constant = Value(LogicalType::BOOLEAN);
		null->source = ExecutionExpressionSourceKind::CONSTANT;
		return null;
	}
	auto comparison = MakeSljitTreeBoolean(ExecutionExpressionIRKind::BINARY,
	                                       ExecutionExpressionValidityKind::CHILDREN_NULL_PROPAGATING);
	comparison->binary_op = op;
	comparison->left = column.Copy();
	comparison->right = std::move(value);
	return comparison;
}

static unique_ptr<ExecutionExpressionIR> MakeSljitTreeConjunction(ExecutionExpressionConjunctionOp op,
                                                                  vector<unique_ptr<ExecutionExpressionIR>> children,
                                                                  bool negated) {
	auto conjunction = MakeSljitTreeBoolean(ExecutionExpressionIRKind::CONJUNCTION,
	                                        ExecutionExpressionValidityKind::THREE_VALUED_BOOLEAN);
	conjunction->conjunction_op = op;
	conjunction->children = std::move(children);
	if (!negated) {
		return conjunction;
	}
	auto negation = MakeSljitTreeBoolean(ExecutionExpressionIRKind::UNARY, ExecutionExpressionValidityKind::CHILD);
	negation->unary_op = ExecutionExpressionUnaryOp::NOT;
	negation->left = std::move(conjunction);
	return negation;
}

//! A column whose values trees compare as integers: an integer, a decimal, a date or a time. Sets of strings are string
//! matches, and floating-point values compare as themselves
static bool SljitTreeColumnComparesAsInteger(const ExecutionExpressionIR &column) {
	switch (SljitTypedExpressionTreeValueClass(column)) {
	case SljitTypedValueClass::INTEGER:
	case SljitTypedValueClass::MOVED_INTEGER:
	case SljitTypedValueClass::DECIMAL:
	case SljitTypedValueClass::ORDERED:
		return true;
	default:
		return false;
	}
}

//! An integer-valued column's IN list and BETWEEN read as the comparisons they abbreviate: three-valued OR and AND give
//! SQL's NULL semantics, a NULL list item or bound included
static void ExpandSljitTreeColumnSetPredicates(unique_ptr<ExecutionExpressionIR> &node) {
	for (auto child : {&node->left, &node->right, &node->else_node}) {
		if (*child) {
			ExpandSljitTreeColumnSetPredicates(*child);
		}
	}
	for (auto &child : node->children) {
		ExpandSljitTreeColumnSetPredicates(child);
	}
	if ((node->kind != ExecutionExpressionIRKind::IN_LIST && node->kind != ExecutionExpressionIRKind::BETWEEN) ||
	    node->children.empty() || node->children[0]->kind != ExecutionExpressionIRKind::REFERENCE ||
	    !SljitTreeColumnComparesAsInteger(*node->children[0])) {
		return;
	}
	auto &column = *node->children[0];
	vector<unique_ptr<ExecutionExpressionIR>> comparisons;
	if (node->kind == ExecutionExpressionIRKind::IN_LIST) {
		for (idx_t item_idx = 1; item_idx < node->children.size(); item_idx++) {
			comparisons.push_back(MakeSljitTreeComparison(ExecutionExpressionBinaryOp::COMPARE_EQUAL, column,
			                                              std::move(node->children[item_idx])));
		}
		node = MakeSljitTreeConjunction(ExecutionExpressionConjunctionOp::OR, std::move(comparisons), node->not_in);
		return;
	}
	D_ASSERT(node->children.size() == 3);
	comparisons.push_back(MakeSljitTreeComparison(node->lower_inclusive
	                                                  ? ExecutionExpressionBinaryOp::COMPARE_GREATERTHANOREQUALTO
	                                                  : ExecutionExpressionBinaryOp::COMPARE_GREATERTHAN,
	                                              column, std::move(node->children[1])));
	comparisons.push_back(MakeSljitTreeComparison(node->upper_inclusive
	                                                  ? ExecutionExpressionBinaryOp::COMPARE_LESSTHANOREQUALTO
	                                                  : ExecutionExpressionBinaryOp::COMPARE_LESSTHAN,
	                                              column, std::move(node->children[2])));
	node = MakeSljitTreeConjunction(ExecutionExpressionConjunctionOp::AND, std::move(comparisons), node->not_between);
}

static unique_ptr<ExecutionExpressionIR> MakeSljitTreeConstant(Value constant, const LogicalType &type) {
	auto node = make_uniq<ExecutionExpressionIR>();
	node->kind = ExecutionExpressionIRKind::CONSTANT;
	node->return_type = type;
	node->physical_type = type.InternalType();
	node->validity = constant.IsNull() ? ExecutionExpressionValidityKind::CONSTANT_NULL
	                                   : ExecutionExpressionValidityKind::CONSTANT_VALID;
	node->source = ExecutionExpressionSourceKind::CONSTANT;
	node->exception_behavior = ExecutionExpressionExceptionKind::NONE;
	node->constant = std::move(constant);
	return node;
}

//! An integral TRY_CAST as the CASE it abbreviates: a value in the target type's range casts and keeps itself, any
//! other is NULL. One whose target type holds every source value is a cast that cannot fail
static void ExpandSljitTreeIntegralTryCasts(unique_ptr<ExecutionExpressionIR> &node) {
	for (auto child : {&node->left, &node->right, &node->else_node}) {
		if (*child) {
			ExpandSljitTreeIntegralTryCasts(*child);
		}
	}
	for (auto &child : node->children) {
		ExpandSljitTreeIntegralTryCasts(child);
	}
	SljitTypedExpressionTreeCastCheck check;
	if (!node->try_cast || !TryGetSljitTypedExpressionTreeCastCheck(*node, check)) {
		return;
	}
	node->try_cast = false;
	node->validity = ExecutionExpressionValidityKind::CHILD;
	node->exception_behavior = ExecutionExpressionExceptionKind::NONE;
	if (!check.Checks()) {
		return;
	}
	node->value_preserving_cast = true;
	auto &source = *node->left;
	vector<unique_ptr<ExecutionExpressionIR>> bounds;
	if (check.check_min) {
		bounds.push_back(MakeSljitTreeComparison(
		    ExecutionExpressionBinaryOp::COMPARE_GREATERTHANOREQUALTO, source,
		    MakeSljitTreeConstant(Value::BIGINT(check.min).DefaultCastAs(source.return_type), source.return_type)));
	}
	if (check.check_max) {
		bounds.push_back(MakeSljitTreeComparison(
		    ExecutionExpressionBinaryOp::COMPARE_LESSTHANOREQUALTO, source,
		    MakeSljitTreeConstant(Value::BIGINT(check.max).DefaultCastAs(source.return_type), source.return_type)));
	}
	auto guarded = make_uniq<ExecutionExpressionIR>();
	guarded->kind = ExecutionExpressionIRKind::CASE;
	guarded->return_type = node->return_type;
	guarded->physical_type = node->physical_type;
	guarded->validity = ExecutionExpressionValidityKind::SELECTED_BRANCH;
	guarded->source = ExecutionExpressionSourceKind::DERIVED;
	guarded->exception_behavior = ExecutionExpressionExceptionKind::NONE;
	guarded->children.push_back(
	    bounds.size() == 1 ? std::move(bounds[0])
	                       : MakeSljitTreeConjunction(ExecutionExpressionConjunctionOp::AND, std::move(bounds), false));
	guarded->else_node = MakeSljitTreeConstant(Value(node->return_type), node->return_type);
	guarded->children.push_back(std::move(node));
	node = std::move(guarded);
}

unique_ptr<ExecutionExpressionIR> MakeSljitTreeAnd(vector<unique_ptr<ExecutionExpressionIR>> children) {
	D_ASSERT(!children.empty());
	if (children.size() == 1) {
		return std::move(children[0]);
	}
	return MakeSljitTreeConjunction(ExecutionExpressionConjunctionOp::AND, std::move(children), false);
}

//! guard IS NOT NULL of each guard of a constant_or_null, taken from it. Returns false where a constant guard is NULL
static bool TakeSljitTreeGuardsValid(ExecutionExpressionIR &node,
                                     vector<unique_ptr<ExecutionExpressionIR>> &guards_valid) {
	for (idx_t child_idx = 1; child_idx < node.children.size(); child_idx++) {
		auto &guard = node.children[child_idx];
		if (guard->kind == ExecutionExpressionIRKind::CONSTANT) {
			if (guard->constant.IsNull()) {
				return false;
			}
			// a constant that is no NULL makes no row NULL
			continue;
		}
		auto valid = MakeSljitTreeBoolean(ExecutionExpressionIRKind::UNARY, ExecutionExpressionValidityKind::NOT_NULL);
		valid->unary_op = ExecutionExpressionUnaryOp::IS_NOT_NULL;
		valid->left = std::move(guard);
		guards_valid.push_back(std::move(valid));
	}
	return true;
}

bool SljitExpandFilterConstantOrNull(unique_ptr<ExecutionExpressionIR> &node) {
	if (node->kind == ExecutionExpressionIRKind::CONJUNCTION) {
		bool changed = false;
		for (auto &child : node->children) {
			changed = SljitExpandFilterConstantOrNull(child) || changed;
		}
		return changed;
	}
	if (node->kind != ExecutionExpressionIRKind::CONSTANT_OR_NULL || node->children.size() < 2) {
		return false;
	}
	vector<unique_ptr<ExecutionExpressionIR>> tests;
	if (!TakeSljitTreeGuardsValid(*node, tests)) {
		node = MakeSljitTreeConstant(Value(node->return_type), node->return_type);
		return true;
	}
	if (tests.empty() || !SljitExpressionIRIsTrue(*node->children[0])) {
		tests.push_back(std::move(node->children[0]));
	}
	node = MakeSljitTreeAnd(std::move(tests));
	return true;
}

//! constant_or_null(value, guards...) is NULL where a guard is NULL and the value elsewhere: the CASE that says so
static void ExpandSljitTreeConstantOrNull(unique_ptr<ExecutionExpressionIR> &node) {
	for (auto child : {&node->left, &node->right, &node->else_node}) {
		if (*child) {
			ExpandSljitTreeConstantOrNull(*child);
		}
	}
	for (auto &child : node->children) {
		ExpandSljitTreeConstantOrNull(child);
	}
	if (node->kind != ExecutionExpressionIRKind::CONSTANT_OR_NULL || node->children.size() < 2) {
		return;
	}
	vector<unique_ptr<ExecutionExpressionIR>> guards_valid;
	if (!TakeSljitTreeGuardsValid(*node, guards_valid)) {
		node = MakeSljitTreeConstant(Value(node->return_type), node->return_type);
		return;
	}
	if (guards_valid.empty()) {
		node = std::move(node->children[0]);
		return;
	}
	auto guarded = make_uniq<ExecutionExpressionIR>();
	guarded->kind = ExecutionExpressionIRKind::CASE;
	guarded->return_type = node->return_type;
	guarded->physical_type = node->return_type.InternalType();
	guarded->validity = ExecutionExpressionValidityKind::SELECTED_BRANCH;
	guarded->source = ExecutionExpressionSourceKind::DERIVED;
	guarded->exception_behavior = ExecutionExpressionExceptionKind::NONE;
	guarded->children.push_back(MakeSljitTreeAnd(std::move(guards_valid)));
	guarded->children.push_back(std::move(node->children[0]));
	guarded->else_node = MakeSljitTreeConstant(Value(node->return_type), node->return_type);
	node = std::move(guarded);
}

unique_ptr<ExecutionExpressionIR> TryPrepareSljitTypedExpressionTree(const ExecutionExpressionIR &root) {
	auto tree = root.Copy();
	ExpandSljitTreeConstantOrNull(tree);
	ExpandSljitTreeColumnSetPredicates(tree);
	ExpandSljitTreeIntegralTryCasts(tree);
	SljitWidenNarrowSignedComparisons(*tree);
	SljitOrderConjunctionsByCost(*tree);
	if (!SljitTypedExpressionTreeIsSupported(*tree)) {
		return nullptr;
	}
	return tree;
}

bool TryBuildSljitNativeTypedExpressionTreePlan(const ExecutionExpressionIR &root,
                                                SljitNativeRegionExpressionPlan &expr) {
	auto tree = TryPrepareSljitTypedExpressionTree(root);
	if (!tree) {
		return false;
	}
	expr.kind = SljitNativeRegionExpressionKind::TYPED_EXPRESSION_TREE;
	expr.integer_kind = SljitTypedExpressionTreeIntegerKind(*tree);
	expr.return_type = tree->return_type;
	AttachSljitNativeExpressionTree(*tree, expr);
	return true;
}

bool SljitTryReadColumnCast(const SljitNativeRegionExpressionPlan &plan, SljitColumnCast &cast) {
	if (plan.kind != SljitNativeRegionExpressionKind::TYPED_EXPRESSION_TREE || !plan.expression_tree ||
	    plan.expression_tree->kind != ExecutionExpressionIRKind::CAST) {
		return false;
	}
	cast.cannot_fail = true;
	reference<const ExecutionExpressionIR> node(*plan.expression_tree);
	while (node.get().kind == ExecutionExpressionIRKind::CAST) {
		SljitTypedExpressionTreeCastCheck check;
		if (node.get().try_cast || !TryGetSljitTypedExpressionTreeCastCheck(node.get(), check)) {
			return false;
		}
		cast.cannot_fail = cast.cannot_fail && !check.Checks();
		node = *node.get().left;
	}
	if (node.get().kind != ExecutionExpressionIRKind::REFERENCE ||
	    node.get().ref_index >= plan.expression_tree_source_indices.size()) {
		return false;
	}
	cast.source_index = plan.expression_tree_source_indices[node.get().ref_index];
	cast.source_type = node.get().return_type;
	cast.target_type = plan.expression_tree->return_type;
	cast.chain = ReadNativeIntegerCastChain(*plan.expression_tree);
	return true;
}

bool SljitTryReadColumnCompression(const SljitNativeRegionExpressionPlan &plan, SljitColumnCompression &compression) {
	if (plan.kind != SljitNativeRegionExpressionKind::TYPED_EXPRESSION_TREE || !plan.expression_tree) {
		return false;
	}
	auto &root = *plan.expression_tree;
	SljitTypedExpressionTreeIntegralCompression tree_compression;
	if (!TryGetSljitTypedExpressionTreeIntegralCompression(root, tree_compression) ||
	    root.children[0]->kind != ExecutionExpressionIRKind::REFERENCE ||
	    root.children[0]->ref_index >= plan.expression_tree_source_indices.size()) {
		return false;
	}
	compression.source_index = plan.expression_tree_source_indices[root.children[0]->ref_index];
	compression.source_type = root.children[0]->return_type;
	compression.target_type = root.return_type;
	compression.compress = tree_compression.compress;
	compression.minimum = tree_compression.minimum;
	return true;
}

} // namespace duckdb
