//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_region_filter_projection_plan.cpp
//
//
//===----------------------------------------------------------------------===//

#include "sljit_region_plan_internal.hpp"

#include "sljit_executable_range_analysis.hpp"
#include "sljit_typed_expression_plan.hpp"

#include "duckdb/common/types/cast_helpers.hpp"
#include "duckdb/common/types/decimal.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/function/scalar/compressed_materialization_utils.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"

namespace duckdb {

static SljitRegionNodePlan SljitUnsupportedExpressionBoundaryNode(const string &error) {
	string reason = "region IR node is unsupported by SLJIT native contract lowering";
	if (!error.empty()) {
		reason += ";";
		reason += error;
	}
	return SljitRegionBoundaryNode(std::move(reason));
}

bool SljitExpressionTreeHasTabulation(const ExecutionExpressionIR &node) {
	if (node.tabulation) {
		return true;
	}
	for (auto child : {node.left.get(), node.right.get(), node.else_node.get()}) {
		if (child && SljitExpressionTreeHasTabulation(*child)) {
			return true;
		}
	}
	for (auto &child : node.children) {
		if (child && SljitExpressionTreeHasTabulation(*child)) {
			return true;
		}
	}
	return false;
}

//! The result nodes of a CASE whose every result is a constant: its THEN nodes and its ELSE; empty for any other node
static vector<reference<ExecutionExpressionIR>> SljitConstantCaseResults(ExecutionExpressionIR &node) {
	vector<reference<ExecutionExpressionIR>> results;
	if (node.kind != ExecutionExpressionIRKind::CASE || !node.else_node || node.children.size() % 2 != 0) {
		return results;
	}
	for (idx_t child_idx = 1; child_idx < node.children.size(); child_idx += 2) {
		results.push_back(*node.children[child_idx]);
	}
	results.push_back(*node.else_node);
	for (auto &result : results) {
		if (result.get().kind != ExecutionExpressionIRKind::CONSTANT) {
			results.clear();
			break;
		}
	}
	return results;
}

static bool SljitIsCompressedConstantCase(const ExecutionExpressionIR &node) {
	return node.kind == ExecutionExpressionIRKind::INTRINSIC &&
	       node.intrinsic == ExecutionExpressionIntrinsicKind::STRING_COMPRESS && node.children.size() == 1 &&
	       node.children[0] && node.children[0]->kind == ExecutionExpressionIRKind::CASE;
}

static bool SljitExpressionTreeHasCompressedConstantCase(const ExecutionExpressionIR &node) {
	if (SljitIsCompressedConstantCase(node)) {
		return true;
	}
	for (auto child : {node.left.get(), node.right.get(), node.else_node.get()}) {
		if (child && SljitExpressionTreeHasCompressedConstantCase(*child)) {
			return true;
		}
	}
	for (auto &child : node.children) {
		if (child && SljitExpressionTreeHasCompressedConstantCase(*child)) {
			return true;
		}
	}
	return false;
}

//! A string compression of a CASE whose results are constants as the CASE of their compressions, which DuckDB's own
//! compress function computes here: the typed tree chooses among integers where it has no string values
static void SljitFoldCompressedConstantCases(unique_ptr<ExecutionExpressionIR> &node, ClientContext &context) {
	for (auto child : {&node->left, &node->right, &node->else_node}) {
		if (*child) {
			SljitFoldCompressedConstantCases(*child, context);
		}
	}
	for (auto &child : node->children) {
		if (child) {
			SljitFoldCompressedConstantCases(child, context);
		}
	}
	if (!SljitIsCompressedConstantCase(*node)) {
		return;
	}
	auto folded = node->children[0]->Copy();
	auto results = SljitConstantCaseResults(*folded);
	if (results.empty()) {
		return;
	}
	BoundScalarFunction compress(CMStringCompressFun::GetFunction(node->return_type));
	compress.SetReturnType(node->return_type);
	for (auto &result : results) {
		auto &constant = result.get();
		vector<unique_ptr<Expression>> arguments;
		arguments.push_back(make_uniq<BoundConstantExpression>(constant.constant));
		BoundFunctionExpression call(compress, std::move(arguments), nullptr);
		Value compressed;
		if (!ExpressionExecutor::TryEvaluateScalar(context, call, compressed)) {
			return;
		}
		constant.constant = std::move(compressed);
		constant.return_type = node->return_type;
		constant.physical_type = node->physical_type;
	}
	folded->return_type = node->return_type;
	folded->physical_type = node->physical_type;
	node = std::move(folded);
}

static bool TryGetSljitIntegerRangeBound(const Value &value, int64_t &result) {
	if (value.IsNull()) {
		return false;
	}
	switch (value.type().InternalType()) {
	case PhysicalType::INT8:
		result = value.GetValueUnsafe<int8_t>();
		return true;
	case PhysicalType::INT16:
		result = value.GetValueUnsafe<int16_t>();
		return true;
	case PhysicalType::INT32:
		result = value.GetValueUnsafe<int32_t>();
		return true;
	case PhysicalType::INT64:
		result = value.GetValueUnsafe<int64_t>();
		return true;
	default:
		return false;
	}
}

void BindSljitExpressionTreeTables(ExecutionExpressionIR &node, ClientContext &context, const vector<Value> &min_values,
                                   const vector<Value> &max_values) {
	for (auto child : {node.left.get(), node.right.get(), node.else_node.get()}) {
		if (child) {
			BindSljitExpressionTreeTables(*child, context, min_values, max_values);
		}
	}
	for (auto &child : node.children) {
		if (child) {
			BindSljitExpressionTreeTables(*child, context, min_values, max_values);
		}
	}
	if (!node.tabulation || node.children.size() != 1 ||
	    node.children[0]->kind != ExecutionExpressionIRKind::REFERENCE) {
		return;
	}
	const auto column = node.children[0]->ref_index;
	int64_t minimum;
	int64_t maximum;
	if (column >= min_values.size() || column >= max_values.size() ||
	    !TryGetSljitIntegerRangeBound(min_values[column], minimum) ||
	    !TryGetSljitIntegerRangeBound(max_values[column], maximum)) {
		return;
	}
	node.table = node.tabulation->Tabulate(context, minimum, maximum);
}

//! A cast to DOUBLE of a DECIMAL64 that DuckDB converts as `raw / 10^scale` only where |raw| <= 2^53: one wider than 15
//! digits with fractional digits that 15 digits hold
static bool SljitIsWideDecimalDoubleCast(const ExecutionExpressionIR &node) {
	if (node.kind != ExecutionExpressionIRKind::CAST || node.try_cast || !node.left ||
	    node.return_type.id() != LogicalTypeId::DOUBLE || node.left->return_type.id() != LogicalTypeId::DECIMAL ||
	    node.left->return_type.InternalType() != PhysicalType::INT64) {
		return false;
	}
	const auto width = DecimalType::GetWidth(node.left->return_type);
	const auto scale = DecimalType::GetScale(node.left->return_type);
	return width > SLJIT_EXACT_DOUBLE_DECIMAL_WIDTH && scale > 0 && scale <= SLJIT_EXACT_DOUBLE_DECIMAL_WIDTH;
}

static bool SljitExpressionTreeHasWideDecimalDoubleCast(const ExecutionExpressionIR &node) {
	if (SljitIsWideDecimalDoubleCast(node)) {
		return true;
	}
	for (auto child : {node.left.get(), node.right.get(), node.else_node.get()}) {
		if (child && SljitExpressionTreeHasWideDecimalDoubleCast(*child)) {
			return true;
		}
	}
	for (auto &child : node.children) {
		if (child && SljitExpressionTreeHasWideDecimalDoubleCast(*child)) {
			return true;
		}
	}
	return false;
}

//! A wide DECIMAL's cast to DOUBLE whose source values the ranges bound below 10^15 reads them through a cast to 15
//! digits that keeps every value: |raw| < 10^15 < 2^53, where DuckDB's conversion is `raw / 10^scale`
static void SljitNarrowStatsProvenDoubleCasts(ExecutionExpressionIR &node, const vector<Value> &min_values,
                                              const vector<Value> &max_values) {
	for (auto child : {node.left.get(), node.right.get(), node.else_node.get()}) {
		if (child) {
			SljitNarrowStatsProvenDoubleCasts(*child, min_values, max_values);
		}
	}
	for (auto &child : node.children) {
		if (child) {
			SljitNarrowStatsProvenDoubleCasts(*child, min_values, max_values);
		}
	}
	if (!SljitIsWideDecimalDoubleCast(node)) {
		return;
	}
	const auto limit = Hugeint::Convert(NumericHelper::POWERS_OF_TEN[SLJIT_EXACT_DOUBLE_DECIMAL_WIDTH]);
	SljitExecutableInt128Range range;
	if (!SljitExecutableExpressionTreeRange(*node.left, min_values, max_values, range) || range.min <= -limit ||
	    range.max >= limit) {
		return;
	}
	auto narrowed = make_uniq<ExecutionExpressionIR>();
	narrowed->kind = ExecutionExpressionIRKind::CAST;
	narrowed->return_type =
	    LogicalType::DECIMAL(SLJIT_EXACT_DOUBLE_DECIMAL_WIDTH, DecimalType::GetScale(node.left->return_type));
	narrowed->physical_type = PhysicalType::INT64;
	narrowed->validity = ExecutionExpressionValidityKind::CHILD;
	narrowed->source = ExecutionExpressionSourceKind::DERIVED;
	narrowed->exception_behavior = ExecutionExpressionExceptionKind::NONE;
	narrowed->value_preserving_cast = true;
	narrowed->left = std::move(node.left);
	node.left = std::move(narrowed);
}

//! A cast into a DECIMAL128 of an integer whose type range is too wide for the scaled value to stay a 64-bit integer
static bool SljitIsWideIntegerDecimal128Cast(const ExecutionExpressionIR &node) {
	if (node.kind != ExecutionExpressionIRKind::CAST || node.try_cast || !node.left ||
	    node.return_type.id() != LogicalTypeId::DECIMAL || node.physical_type != PhysicalType::INT128 ||
	    !node.left->return_type.IsIntegral() || SljitTypedExpressionTreeIsNarrowDecimal128Node(node)) {
		return false;
	}
	uint64_t bound;
	uint8_t scale;
	return TryGetSljitTypedExpressionTreeRawBound(*node.left, bound, scale);
}

static bool SljitExpressionTreeHasWideIntegerDecimal128Cast(const ExecutionExpressionIR &node) {
	if (SljitIsWideIntegerDecimal128Cast(node)) {
		return true;
	}
	for (auto child : {node.left.get(), node.right.get(), node.else_node.get()}) {
		if (child && SljitExpressionTreeHasWideIntegerDecimal128Cast(*child)) {
			return true;
		}
	}
	for (auto &child : node.children) {
		if (child && SljitExpressionTreeHasWideIntegerDecimal128Cast(*child)) {
			return true;
		}
	}
	return false;
}

//! An integer's cast into a DECIMAL128 whose source values the ranges bound below 10^digits reads them through a cast
//! to DECIMAL(digits, 0) that keeps every value: where digits plus the scale fit 18 digits, the scaled value stays a
//! 64-bit integer and the DECIMAL128 is narrow (TryGetSljitTypedExpressionTreeNarrowDecimal128Bound). Narrow values
//! compose only through additions and subtractions, so only a cast at the root or under one narrows; a product's
//! operands keep their casts, which the widening multiply reads
static void SljitNarrowStatsProvenDecimal128Casts(ExecutionExpressionIR &node, const vector<Value> &min_values,
                                                  const vector<Value> &max_values, bool narrows) {
	const bool children_narrow =
	    node.kind == ExecutionExpressionIRKind::BINARY &&
	    (node.binary_op == ExecutionExpressionBinaryOp::ADD || node.binary_op == ExecutionExpressionBinaryOp::SUBTRACT);
	for (auto child : {node.left.get(), node.right.get(), node.else_node.get()}) {
		if (child) {
			SljitNarrowStatsProvenDecimal128Casts(*child, min_values, max_values, children_narrow);
		}
	}
	for (auto &child : node.children) {
		if (child) {
			SljitNarrowStatsProvenDecimal128Casts(*child, min_values, max_values, false);
		}
	}
	if (!narrows || !SljitIsWideIntegerDecimal128Cast(node)) {
		return;
	}
	SljitExecutableInt128Range range;
	if (!SljitExecutableExpressionTreeRange(*node.left, min_values, max_values, range)) {
		return;
	}
	const auto scale = DecimalType::GetScale(node.return_type);
	// fewer than 10 digits would store the narrowed value in 16 or 32 bits instead of a DECIMAL64
	uint8_t digits = Decimal::MAX_WIDTH_INT32 + 1;
	while (digits + scale <= 18 && (range.min <= -Hugeint::Convert(NumericHelper::POWERS_OF_TEN[digits]) ||
	                                range.max >= Hugeint::Convert(NumericHelper::POWERS_OF_TEN[digits]))) {
		digits++;
	}
	if (digits + scale > 18) {
		return;
	}
	auto narrowed = make_uniq<ExecutionExpressionIR>();
	narrowed->kind = ExecutionExpressionIRKind::CAST;
	narrowed->return_type = LogicalType::DECIMAL(digits, 0);
	narrowed->physical_type = narrowed->return_type.InternalType();
	narrowed->validity = ExecutionExpressionValidityKind::CHILD;
	narrowed->source = ExecutionExpressionSourceKind::DERIVED;
	narrowed->exception_behavior = ExecutionExpressionExceptionKind::NONE;
	narrowed->value_preserving_cast = true;
	narrowed->left = std::move(node.left);
	node.left = std::move(narrowed);
}

unique_ptr<ExecutionExpressionFragment> SljitExpressionRangeBinding::Bind(const ExecutionExpressionFragment &fragment,
                                                                          bool narrow) const {
	if (!min_values || !max_values || !fragment.root) {
		return nullptr;
	}
	const bool tabulates = context && SljitExpressionTreeHasTabulation(*fragment.root);
	const bool folds = context && SljitExpressionTreeHasCompressedConstantCase(*fragment.root);
	narrow = narrow && (SljitExpressionTreeHasWideDecimalDoubleCast(*fragment.root) ||
	                    SljitExpressionTreeHasWideIntegerDecimal128Cast(*fragment.root));
	if (!tabulates && !folds && !narrow) {
		return nullptr;
	}
	auto result = make_uniq<ExecutionExpressionFragment>(fragment);
	optional_ptr<ClientContext> evaluation_context = context;
	if (folds) {
		SljitFoldCompressedConstantCases(result->root, *evaluation_context);
	}
	if (tabulates) {
		BindSljitExpressionTreeTables(*result->root, *evaluation_context, *min_values, *max_values);
	}
	if (narrow) {
		SljitNarrowStatsProvenDoubleCasts(*result->root, *min_values, *max_values);
		SljitNarrowStatsProvenDecimal128Casts(*result->root, *min_values, *max_values, true);
	}
	// a rendered expression shows the tables it reads and the casts it narrows
	if (!result->ir.empty()) {
		auto prefix_end = result->ir.find(';');
		auto prefix = prefix_end == string::npos ? string() : result->ir.substr(0, prefix_end + 1);
		result->ir = prefix + DescribeExecutionExpressionIR(*result->root);
	}
	return result;
}

unique_ptr<ExecutionExpressionFragment>
SljitExpressionRangeBinding::Bind(const ExecutionExpressionFragment &fragment) const {
	return Bind(fragment, false);
}

unique_ptr<ExecutionExpressionFragment>
SljitExpressionRangeBinding::BindProjection(const ExecutionExpressionFragment &fragment) const {
	return Bind(fragment, true);
}

SljitRegionNodePlan PlanSljitFilterNode(const ExecutionRegionNode &node, const SljitExpressionRangeBinding &ranges,
                                        bool render_diagnostics) {
	if (!node.ExpressionsLowered() || !node.filter) {
		return SljitNodeBlockerBoundary(node, "filter expression unsupported by SLJIT IR lowering");
	}

	SljitNativeRegionOpPlan native_op;
	native_op.SetKind(SljitNativeRegionOpKind::FILTER);
	native_op.output_types = node.output_types;
	string error;
	auto bound_filter = ranges.Bind(*node.filter);
	auto &filter = bound_filter ? *bound_filter : *node.filter;
	if (!TryLowerNativeRegionExpression(filter, true, native_op.Filter(), error, render_diagnostics)) {
		return SljitUnsupportedExpressionBoundaryNode(error);
	}

	auto reason = "generated typed predicate filter;expr=" + DescribeNativeRegionExpression(native_op.Filter());
	return SljitNativeNode(std::move(native_op), std::move(reason));
}

static bool TryPlanDirectSljitProjection(const ExecutionRegionNode &node,
                                         const vector<const ExecutionExpressionFragment *> &projections,
                                         SljitNativeRegionOpPlan &native_op, const vector<LogicalType> &input_types,
                                         string &error, bool render_diagnostics) {
	native_op = SljitNativeRegionOpPlan();
	native_op.SetKind(SljitNativeRegionOpKind::PROJECTION);
	native_op.input_types = input_types;
	native_op.output_types = node.output_types;
	for (auto expression : projections) {
		SljitNativeRegionExpressionPlan native_expression;
		if (!TryLowerNativeRegionExpression(*expression, false, native_expression, error, render_diagnostics)) {
			return false;
		}
		native_op.Projections().push_back(std::move(native_expression));
	}
	return true;
}

static bool TryPlanExpandedSljitProjection(const ExecutionRegionNode &node,
                                           const vector<const ExecutionExpressionFragment *> &projections,
                                           const vector<LogicalType> &input_types,
                                           vector<SljitNativeRegionOpPlan> &native_ops, string &error,
                                           bool render_diagnostics) {
	if (input_types.empty() && !node.output_types.empty()) {
		error = "projection expression graph lowering requires input types";
		return false;
	}

	SljitProjectionGraphLowering graph(input_types, render_diagnostics);
	vector<SljitNativeRegionExpressionPlan> final_projections;
	final_projections.reserve(projections.size());
	for (auto fragment : projections) {
		if (!fragment->root) {
			error = "projection expression graph lowering requires rooted JIT IR";
			return false;
		}
		SljitNativeRegionExpressionPlan projection;
		if (!TryBuildSljitProjectionGraphExpression(*fragment->root, graph, projection)) {
			return false;
		}
		if (render_diagnostics) {
			projection.ir = fragment->ir;
		}
		final_projections.push_back(std::move(projection));
	}

	SljitNativeRegionOpPlan final_op;
	final_op.SetKind(SljitNativeRegionOpKind::PROJECTION);
	final_op.input_types = graph.current_types;
	final_op.output_types = node.output_types;
	final_op.Projections() = std::move(final_projections);
	graph.native_ops.push_back(std::move(final_op));
	native_ops = std::move(graph.native_ops);
	return true;
}

SljitRegionNodePlan PlanSljitProjectionNode(const ExecutionRegionNode &node, const vector<LogicalType> &input_types,
                                            const SljitExpressionRangeBinding &ranges, bool render_diagnostics) {
	if (!node.ExpressionsLowered() || node.projections.empty()) {
		return SljitNodeBlockerBoundary(node, "projection has no lowered JIT IR expressions");
	}
	vector<unique_ptr<ExecutionExpressionFragment>> bound_projections;
	vector<const ExecutionExpressionFragment *> projections;
	for (auto &fragment : node.projections) {
		auto bound = ranges.BindProjection(*fragment);
		projections.push_back(bound ? bound.get() : fragment.get());
		bound_projections.push_back(std::move(bound));
	}

	SljitNativeRegionOpPlan native_op;
	string direct_error;
	if (TryPlanDirectSljitProjection(node, projections, native_op, input_types, direct_error, render_diagnostics)) {
		return SljitNativeNode(std::move(native_op), "native projection");
	}

	vector<SljitNativeRegionOpPlan> native_ops;
	string expanded_error;
	if (!TryPlanExpandedSljitProjection(node, projections, input_types, native_ops, expanded_error,
	                                    render_diagnostics)) {
		return SljitUnsupportedExpressionBoundaryNode(expanded_error.empty() ? direct_error : expanded_error);
	}
	return SljitNativeNode(std::move(native_ops), "generated typed projection expression graph");
}

} // namespace duckdb
