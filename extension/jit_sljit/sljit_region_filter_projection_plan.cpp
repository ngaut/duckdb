//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_region_filter_projection_plan.cpp
//
//
//===----------------------------------------------------------------------===//

#include "sljit_region_plan_internal.hpp"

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

unique_ptr<ExecutionExpressionFragment>
SljitExpressionTableBinding::Bind(const ExecutionExpressionFragment &fragment) const {
	if (!context || !min_values || !max_values || !fragment.root || !SljitExpressionTreeHasTabulation(*fragment.root)) {
		return nullptr;
	}
	auto result = make_uniq<ExecutionExpressionFragment>(fragment);
	optional_ptr<ClientContext> evaluation_context = context;
	BindSljitExpressionTreeTables(*result->root, *evaluation_context, *min_values, *max_values);
	// a rendered expression shows the tables it reads
	if (!result->ir.empty()) {
		auto prefix_end = result->ir.find(';');
		auto prefix = prefix_end == string::npos ? string() : result->ir.substr(0, prefix_end + 1);
		result->ir = prefix + DescribeExecutionExpressionIR(*result->root);
	}
	return result;
}

SljitRegionNodePlan PlanSljitFilterNode(const ExecutionRegionNode &node, const SljitExpressionTableBinding &tables,
                                        bool render_diagnostics) {
	if (!node.ExpressionsLowered() || !node.filter) {
		return SljitNodeBlockerBoundary(node, "filter expression unsupported by SLJIT IR lowering");
	}

	SljitNativeRegionOpPlan native_op;
	native_op.SetKind(SljitNativeRegionOpKind::FILTER);
	native_op.output_types = node.output_types;
	string error;
	auto bound_filter = tables.Bind(*node.filter);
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
                                            const SljitExpressionTableBinding &tables, bool render_diagnostics) {
	if (!node.ExpressionsLowered() || node.projections.empty()) {
		return SljitNodeBlockerBoundary(node, "projection has no lowered JIT IR expressions");
	}
	vector<unique_ptr<ExecutionExpressionFragment>> bound_projections;
	vector<const ExecutionExpressionFragment *> projections;
	for (auto &fragment : node.projections) {
		auto bound = tables.Bind(*fragment);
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
