//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_generated_source_filter_plan.cpp
//
//
//===----------------------------------------------------------------------===//

#include "sljit_region_plan_internal.hpp"

#include "sljit_fsst_string_matcher.hpp"
#include "sljit_native_plan.hpp"

#include <algorithm>

namespace duckdb {

static bool SljitSourceContractCanUseGeneratedInputLayout(const ExecutionRegionNode &node,
                                                          ExecutionRegionScanFilterMode scan_filter_mode) {
	if (!node.source || !node.source->table_scan_contract.present) {
		return false;
	}
	auto &contract = node.source->table_scan_contract;
	auto &projection_map = contract.source_contract_output_projection_map;
	if (contract.source_contract_input_types.empty() || projection_map.size() != node.output_types.size()) {
		return false;
	}
	for (idx_t output_idx = 0; output_idx < projection_map.size(); output_idx++) {
		auto input_idx = projection_map[output_idx];
		if (input_idx >= contract.source_contract_input_types.size()) {
			return false;
		}
		if (contract.source_contract_input_types[input_idx] != node.output_types[output_idx]) {
			return false;
		}
	}
	for (auto &filter : node.source->filters) {
		if (!ExecutionRegionScanRunsFilter(scan_filter_mode, filter) && !filter.generated_source_stage_candidate) {
			return false;
		}
	}
	return true;
}

static void RewriteSljitSourceFilterExpressionReferences(ExecutionExpressionIR &expression,
                                                         const vector<idx_t> &source_columns) {
	if (expression.kind == ExecutionExpressionIRKind::REFERENCE) {
		expression.ref_index = source_columns[expression.ref_index];
	}
	for (auto side : {expression.left.get(), expression.right.get(), expression.else_node.get()}) {
		if (side) {
			RewriteSljitSourceFilterExpressionReferences(*side, source_columns);
		}
	}
	for (auto &child : expression.children) {
		if (child) {
			RewriteSljitSourceFilterExpressionReferences(*child, source_columns);
		}
	}
}

//! The filter's expression reading its inputs as source_columns; its tabulations read tables over the inputs'
//! statistics when there is a context to compute them in
static bool TryBuildSljitGeneratedSourceFilterExpression(const ExecutionRegionSourceFilter &filter,
                                                         const ExecutionRegionTableScanContract &contract,
                                                         unique_ptr<ExecutionExpressionIR> &expression,
                                                         const vector<idx_t> &source_columns,
                                                         optional_ptr<ClientContext> context, string &error) {
	if (!filter.generated_source_stage_candidate || !filter.expression || !filter.expression->root) {
		error = "source filter has no generated expression contract";
		return false;
	}
	auto fragment = *filter.expression;
	D_ASSERT(source_columns.size() == filter.scan_columns.size());
	RewriteSljitSourceFilterExpressionReferences(*fragment.root, source_columns);
	if (context && SljitExpressionTreeHasTabulation(*fragment.root)) {
		const auto column_count = *std::max_element(source_columns.begin(), source_columns.end()) + 1;
		vector<Value> min_values(column_count);
		vector<Value> max_values(column_count);
		for (idx_t input = 0; input < source_columns.size(); input++) {
			const auto scan_column = filter.scan_columns[input];
			if (scan_column < contract.source_contract_input_min_values.size() &&
			    scan_column < contract.source_contract_input_max_values.size()) {
				min_values[source_columns[input]] = contract.source_contract_input_min_values[scan_column];
				max_values[source_columns[input]] = contract.source_contract_input_max_values[scan_column];
			}
		}
		BindSljitExpressionTreeTables(*fragment.root, *context, min_values, max_values);
	}
	expression = std::move(fragment.root);
	return true;
}

bool SljitSourceFilterIsConstantTrue(const ExecutionRegionSourceFilter &filter) {
	if (!filter.expression || !filter.expression->root) {
		return false;
	}
	return SljitExpressionIRIsTrue(*filter.expression->root);
}

static idx_t SljitGeneratedSourceFilterTypeCost(const LogicalType &type) {
	if (type.id() == LogicalTypeId::DECIMAL) {
		return 64;
	}
	switch (type.InternalType()) {
	case PhysicalType::BOOL:
	case PhysicalType::INT8:
	case PhysicalType::INT16:
	case PhysicalType::INT32:
	case PhysicalType::UINT8:
	case PhysicalType::UINT16:
	case PhysicalType::UINT32:
		return 1;
	case PhysicalType::INT64:
	case PhysicalType::UINT64:
	case PhysicalType::FLOAT:
	case PhysicalType::DOUBLE:
		return 2;
	case PhysicalType::INT128:
		return 4;
	case PhysicalType::VARCHAR:
		return 256;
	default:
		return 64;
	}
}

static bool SljitSourceFilterValueAsDouble(const LogicalType &type, const Value &value, double &result) {
	if (value.IsNull()) {
		return false;
	}
	if (type.id() == LogicalTypeId::DATE) {
		result = static_cast<double>(value.GetValue<date_t>().days);
		return true;
	}
	auto double_value = value.DefaultTryCastAs(LogicalType::DOUBLE);
	if (!double_value || double_value->IsNull()) {
		return false;
	}
	result = double_value->GetValue<double>();
	return true;
}

static bool SljitSourceFilterColumnRange(const ExecutionRegionTableScanContract &contract, idx_t source_index,
                                         double &min_value, double &max_value) {
	if (source_index >= contract.source_contract_input_types.size() ||
	    source_index >= contract.source_contract_input_min_values.size() ||
	    source_index >= contract.source_contract_input_max_values.size()) {
		return false;
	}
	auto &type = contract.source_contract_input_types[source_index];
	if (!SljitSourceFilterValueAsDouble(type, contract.source_contract_input_min_values[source_index], min_value) ||
	    !SljitSourceFilterValueAsDouble(type, contract.source_contract_input_max_values[source_index], max_value)) {
		return false;
	}
	return max_value > min_value;
}

static idx_t SljitSelectivityToBasisPoints(double selectivity) {
	if (selectivity <= 0) {
		return 1;
	}
	if (selectivity >= 1) {
		return 10000;
	}
	return MaxValue<idx_t>(1, static_cast<idx_t>(selectivity * 10000.0));
}

static bool SljitSourceFilterReferenceAndConstant(const ExecutionExpressionIR &expression, idx_t &ref_index,
                                                  const ExecutionExpressionIR *&constant, bool &constant_on_left) {
	if (!expression.left || !expression.right) {
		return false;
	}
	if (expression.left->kind == ExecutionExpressionIRKind::REFERENCE &&
	    expression.right->kind == ExecutionExpressionIRKind::CONSTANT) {
		ref_index = expression.left->ref_index;
		constant = expression.right.get();
		constant_on_left = false;
		return true;
	}
	if (expression.left->kind == ExecutionExpressionIRKind::CONSTANT &&
	    expression.right->kind == ExecutionExpressionIRKind::REFERENCE) {
		ref_index = expression.right->ref_index;
		constant = expression.left.get();
		constant_on_left = true;
		return true;
	}
	return false;
}

static ExecutionExpressionBinaryOp SljitReverseComparisonOp(ExecutionExpressionBinaryOp op) {
	switch (op) {
	case ExecutionExpressionBinaryOp::COMPARE_LESSTHAN:
		return ExecutionExpressionBinaryOp::COMPARE_GREATERTHAN;
	case ExecutionExpressionBinaryOp::COMPARE_GREATERTHAN:
		return ExecutionExpressionBinaryOp::COMPARE_LESSTHAN;
	case ExecutionExpressionBinaryOp::COMPARE_LESSTHANOREQUALTO:
		return ExecutionExpressionBinaryOp::COMPARE_GREATERTHANOREQUALTO;
	case ExecutionExpressionBinaryOp::COMPARE_GREATERTHANOREQUALTO:
		return ExecutionExpressionBinaryOp::COMPARE_LESSTHANOREQUALTO;
	default:
		return op;
	}
}

static idx_t SljitEstimateComparisonSelectivityBasisPoints(const ExecutionRegionTableScanContract &contract,
                                                           idx_t source_index, ExecutionExpressionBinaryOp op,
                                                           const Value &constant) {
	double min_value;
	double max_value;
	if (!SljitSourceFilterColumnRange(contract, source_index, min_value, max_value)) {
		return 10000;
	}
	double constant_value;
	auto &source_type = contract.source_contract_input_types[source_index];
	if (!SljitSourceFilterValueAsDouble(source_type, constant, constant_value)) {
		return 10000;
	}
	auto domain = max_value - min_value;
	switch (op) {
	case ExecutionExpressionBinaryOp::COMPARE_EQUAL:
	case ExecutionExpressionBinaryOp::COMPARE_NOT_DISTINCT_FROM:
		if (constant_value < min_value || constant_value > max_value) {
			return 1;
		}
		if (source_index < contract.source_contract_input_distinct_counts.size() &&
		    contract.source_contract_input_distinct_counts[source_index] > 0) {
			return MaxValue<idx_t>(1, 10000 / contract.source_contract_input_distinct_counts[source_index]);
		}
		return SljitSelectivityToBasisPoints(1.0 / (domain + 1.0));
	case ExecutionExpressionBinaryOp::COMPARE_NOTEQUAL:
	case ExecutionExpressionBinaryOp::COMPARE_DISTINCT_FROM:
		return 10000;
	case ExecutionExpressionBinaryOp::COMPARE_LESSTHAN:
	case ExecutionExpressionBinaryOp::COMPARE_LESSTHANOREQUALTO:
		return SljitSelectivityToBasisPoints((constant_value - min_value) / domain);
	case ExecutionExpressionBinaryOp::COMPARE_GREATERTHAN:
	case ExecutionExpressionBinaryOp::COMPARE_GREATERTHANOREQUALTO:
		return SljitSelectivityToBasisPoints((max_value - constant_value) / domain);
	default:
		return 10000;
	}
}

static idx_t SljitEstimateSourceFilterSelectivityBasisPoints(const ExecutionExpressionIR &expression,
                                                             const ExecutionRegionTableScanContract &contract,
                                                             const vector<idx_t> &scan_columns);

static idx_t SljitEstimateConjunctionSelectivityBasisPoints(const ExecutionExpressionIR &expression,
                                                            const ExecutionRegionTableScanContract &contract,
                                                            const vector<idx_t> &scan_columns) {
	if (expression.conjunction_op != ExecutionExpressionConjunctionOp::AND) {
		return 10000;
	}
	idx_t result = 10000;
	for (auto &child : expression.children) {
		if (!child) {
			continue;
		}
		auto child_selectivity = SljitEstimateSourceFilterSelectivityBasisPoints(*child, contract, scan_columns);
		result = MaxValue<idx_t>(1, result * child_selectivity / 10000);
	}
	return result;
}

static idx_t SljitEstimateInListSelectivityBasisPoints(const ExecutionExpressionIR &expression,
                                                       const ExecutionRegionTableScanContract &contract,
                                                       const vector<idx_t> &scan_columns) {
	if (expression.children.size() < 2 || expression.children[0]->kind != ExecutionExpressionIRKind::REFERENCE) {
		return 10000;
	}
	const auto source_index = scan_columns[expression.children[0]->ref_index];
	if (source_index >= contract.source_contract_input_distinct_counts.size()) {
		return 10000;
	}
	auto distinct_count = contract.source_contract_input_distinct_counts[source_index];
	if (distinct_count == 0) {
		return 10000;
	}
	idx_t constant_count = 0;
	for (idx_t child_idx = 1; child_idx < expression.children.size(); child_idx++) {
		auto &child = expression.children[child_idx];
		if (child && child->kind == ExecutionExpressionIRKind::CONSTANT && !child->constant.IsNull()) {
			constant_count++;
		}
	}
	auto match_basis_points = MinValue<idx_t>(10000, constant_count * 10000 / distinct_count);
	return expression.not_in ? 10000 - match_basis_points : MaxValue<idx_t>(1, match_basis_points);
}

static idx_t SljitEstimateSourceFilterSelectivityBasisPoints(const ExecutionExpressionIR &expression,
                                                             const ExecutionRegionTableScanContract &contract,
                                                             const vector<idx_t> &scan_columns) {
	switch (expression.kind) {
	case ExecutionExpressionIRKind::BINARY: {
		const ExecutionExpressionIR *constant = nullptr;
		bool constant_on_left = false;
		idx_t ref_index = 0;
		if (!SljitSourceFilterReferenceAndConstant(expression, ref_index, constant, constant_on_left)) {
			return 10000;
		}
		auto op = constant_on_left ? SljitReverseComparisonOp(expression.binary_op) : expression.binary_op;
		return SljitEstimateComparisonSelectivityBasisPoints(contract, scan_columns[ref_index], op, constant->constant);
	}
	case ExecutionExpressionIRKind::CONJUNCTION:
		return SljitEstimateConjunctionSelectivityBasisPoints(expression, contract, scan_columns);
	case ExecutionExpressionIRKind::IN_LIST:
		return SljitEstimateInListSelectivityBasisPoints(expression, contract, scan_columns);
	default:
		return 10000;
	}
}

static idx_t SljitGeneratedSourceFilterOrderCost(const ExecutionRegionSourceFilter &filter,
                                                 const ExecutionRegionTableScanContract &contract) {
	idx_t result = filter.expression ? filter.expression->traits.expression_cost : 1024;
	for (auto column : filter.scan_columns) {
		result += SljitGeneratedSourceFilterTypeCost(contract.source_contract_input_types[column]);
	}

	if (filter.expression && filter.expression->root) {
		auto selectivity =
		    SljitEstimateSourceFilterSelectivityBasisPoints(*filter.expression->root, contract, filter.scan_columns);
		result = MaxValue<idx_t>(1, result * selectivity / 10000);
	}
	return result;
}

static vector<const ExecutionRegionSourceFilter *>
SljitOrderGeneratedSourceFilters(const ExecutionRegionNode &node, const ExecutionRegionTableScanContract &contract,
                                 ExecutionRegionScanFilterMode scan_filter_mode) {
	vector<const ExecutionRegionSourceFilter *> ordered_filters;
	ordered_filters.reserve(node.source->filters.size());
	for (auto &filter : node.source->filters) {
		if (SljitSourceFilterIsConstantTrue(filter) || ExecutionRegionScanRunsFilter(scan_filter_mode, filter)) {
			continue;
		}
		ordered_filters.push_back(&filter);
	}
	std::stable_sort(ordered_filters.begin(), ordered_filters.end(),
	                 [&](const ExecutionRegionSourceFilter *left, const ExecutionRegionSourceFilter *right) {
		                 return SljitGeneratedSourceFilterOrderCost(*left, contract) <
		                        SljitGeneratedSourceFilterOrderCost(*right, contract);
	                 });
	return ordered_filters;
}

static bool TryPlanSljitGeneratedSourceFilter(const ExecutionRegionNode &node,
                                              const ExecutionRegionTableScanContract &contract,
                                              const vector<LogicalType> &source_input_types,
                                              ExecutionRegionScanFilterMode scan_filter_mode,
                                              SljitNativeRegionOpPlan &native_op, string &error,
                                              optional_ptr<ClientContext> context, bool render_diagnostics) {
	vector<unique_ptr<ExecutionExpressionIR>> predicates;
	predicates.reserve(node.source->filters.size());
	auto ordered_filters = SljitOrderGeneratedSourceFilters(node, contract, scan_filter_mode);
	for (auto filter : ordered_filters) {
		unique_ptr<ExecutionExpressionIR> predicate;
		if (!TryBuildSljitGeneratedSourceFilterExpression(*filter, contract, predicate, filter->scan_columns, context,
		                                                  error)) {
			return false;
		}
		predicates.push_back(std::move(predicate));
	}
	if (predicates.empty()) {
		error = "generated source filters contain no executable predicate";
		return false;
	}

	ExecutionExpressionFragment expression;
	expression.expression_index = 0;
	expression.return_type = LogicalType::BOOLEAN;
	if (predicates.size() == 1) {
		expression.root = std::move(predicates[0]);
	} else {
		auto root = make_uniq<ExecutionExpressionIR>();
		root->kind = ExecutionExpressionIRKind::CONJUNCTION;
		root->return_type = LogicalType::BOOLEAN;
		root->physical_type = PhysicalType::BOOL;
		root->validity = ExecutionExpressionValidityKind::THREE_VALUED_BOOLEAN;
		root->source = ExecutionExpressionSourceKind::DERIVED;
		root->exception_behavior = ExecutionExpressionExceptionKind::NONE;
		root->conjunction_op = ExecutionExpressionConjunctionOp::AND;
		root->children = std::move(predicates);
		expression.root = std::move(root);
	}
	if (render_diagnostics) {
		expression.ir = "duckdb.expr typed-vector-ir;" + DescribeExecutionExpressionIR(*expression.root);
	}
	native_op = SljitNativeRegionOpPlan();
	native_op.SetKind(SljitNativeRegionOpKind::FILTER);
	native_op.operator_index = node.operator_index;
	native_op.input_types = source_input_types;
	native_op.output_types = source_input_types;
	if (!TryLowerNativeRegionExpression(expression, true, native_op.Filter(), error, render_diagnostics)) {
		return false;
	}
	return true;
}

static bool SljitSourceProjectionRepairRequired(const ExecutionRegionTableScanContract &contract,
                                                const vector<LogicalType> &source_input_types,
                                                const vector<LogicalType> &node_output_types) {
	auto &projection_map = contract.source_contract_output_projection_map;
	if (projection_map.size() != node_output_types.size() || projection_map.size() != source_input_types.size()) {
		return true;
	}
	for (idx_t output_idx = 0; output_idx < projection_map.size(); output_idx++) {
		if (projection_map[output_idx] != output_idx ||
		    source_input_types[output_idx] != node_output_types[output_idx]) {
			return true;
		}
	}
	return false;
}

static bool TryPlanSljitSourceProjectionRepair(const ExecutionRegionNode &node,
                                               const vector<LogicalType> &source_input_types,
                                               SljitNativeRegionOpPlan &native_op, string &error) {
	auto &projection_map = node.source->table_scan_contract.source_contract_output_projection_map;
	if (projection_map.size() != node.output_types.size()) {
		error = "source projection repair requires a valid source output projection map";
		return false;
	}
	native_op = SljitNativeRegionOpPlan();
	native_op.SetKind(SljitNativeRegionOpKind::PROJECTION);
	native_op.operator_index = node.operator_index;
	native_op.input_types = source_input_types;
	native_op.output_types = node.output_types;
	native_op.Projections().reserve(projection_map.size());
	for (idx_t output_idx = 0; output_idx < projection_map.size(); output_idx++) {
		auto input_idx = projection_map[output_idx];
		if (input_idx >= source_input_types.size() || source_input_types[input_idx] != node.output_types[output_idx]) {
			error = "source projection repair map is incompatible with source input layout";
			return false;
		}
		native_op.Projections().push_back(
		    SljitNativeReferenceExpression(input_idx, node.output_types[output_idx], string(), true));
	}
	return true;
}

//! Counts for each column the largest formulas of string matches that read it, and the reads outside them
static void CollectSljitStringTests(const ExecutionExpressionIR &expression, vector<idx_t> &reads,
                                    vector<SljitStringMatchFormula> &formulas) {
	SljitStringMatchFormula formula;
	if (TryReadSljitStringMatchFormula(expression, formula)) {
		reads[formula.source_index]++;
		formulas.push_back(std::move(formula));
		return;
	}
	if (expression.kind == ExecutionExpressionIRKind::REFERENCE) {
		reads[expression.ref_index]++;
	}
	for (auto side : {expression.left.get(), expression.right.get(), expression.else_node.get()}) {
		if (side) {
			CollectSljitStringTests(*side, reads, formulas);
		}
	}
	for (auto &child : expression.children) {
		if (child) {
			CollectSljitStringTests(*child, reads, formulas);
		}
	}
}

//! The string columns that one test in one generated filter alone reads, when an automaton can test their compressed
//! strings
static vector<SljitNativeStringTestPlan> PlanSljitSourceStringTests(const ExecutionRegionNode &node) {
	auto &contract = node.source->table_scan_contract;
	vector<SljitNativeStringTestPlan> result;
	if (!contract.compressed_storage) {
		return result;
	}
	vector<idx_t> reads(contract.source_contract_input_types.size(), 0);
	vector<SljitStringMatchFormula> formulas;
	for (auto &filter : node.source->filters) {
		if (SljitSourceFilterIsConstantTrue(filter)) {
			continue;
		}
		unique_ptr<ExecutionExpressionIR> expression;
		string error;
		if (!TryBuildSljitGeneratedSourceFilterExpression(filter, contract, expression, filter.scan_columns, nullptr,
		                                                  error)) {
			return result;
		}
		CollectSljitStringTests(*expression, reads, formulas);
	}
	for (auto &formula : formulas) {
		const auto column = formula.source_index;
		const auto &filter_columns = contract.row_filter_columns;
		if (reads[column] == 1 &&
		    std::find(filter_columns.begin(), filter_columns.end(), column) != filter_columns.end() &&
		    SljitStringPatternAutomatonSupports(formula)) {
			SljitNativeStringTestPlan test;
			test.scan_column = column;
			test.formula = std::move(formula);
			result.push_back(std::move(test));
		}
	}
	return result;
}

bool TryPlanSljitGeneratedSourceFilters(const ExecutionRegionNode &node, ExecutionRegionScanFilterMode scan_filter_mode,
                                        SljitSourceContractPlan &contract_plan,
                                        vector<SljitNativeRegionOpPlan> &native_ops, string &error,
                                        optional_ptr<ClientContext> context, bool render_diagnostics) {
	if (!node.source || node.source->filters.empty()) {
		return false;
	}
	if (!SljitSourceContractCanUseGeneratedInputLayout(node, scan_filter_mode)) {
		error = "generated source filters require a valid source input layout";
		return false;
	}

	auto &table_scan_contract = node.source->table_scan_contract;
	auto source_input_types = table_scan_contract.source_contract_input_types;
	native_ops.clear();
	native_ops.reserve(2);
	SljitNativeRegionOpPlan filter_op;
	if (!TryPlanSljitGeneratedSourceFilter(node, table_scan_contract, source_input_types, scan_filter_mode, filter_op,
	                                       error, context, render_diagnostics)) {
		return false;
	}
	native_ops.push_back(std::move(filter_op));
	if (SljitSourceProjectionRepairRequired(table_scan_contract, source_input_types, node.output_types)) {
		SljitNativeRegionOpPlan projection_op;
		if (!TryPlanSljitSourceProjectionRepair(node, source_input_types, projection_op, error)) {
			return false;
		}
		native_ops.push_back(std::move(projection_op));
	}
	vector<bool> filtered(source_input_types.size(), false);
	for (auto &source_filter : node.source->filters) {
		for (auto column : source_filter.scan_columns) {
			filtered[column] = true;
		}
	}
	for (auto &proof : node.source->exact_filter_proofs) {
		if (proof.source_input_index < filtered.size()) {
			filtered[proof.source_input_index] = true;
		}
	}
	contract_plan.scan_filter_mode = scan_filter_mode;
	contract_plan.string_tests = PlanSljitSourceStringTests(node);
	contract_plan.deferrable_columns.clear();
	for (idx_t column = 0; column < filtered.size(); column++) {
		if (!filtered[column]) {
			contract_plan.deferrable_columns.push_back(column);
		}
	}
	contract_plan.source_contract_input_types = std::move(source_input_types);
	contract_plan.source_output_types = contract_plan.source_contract_input_types;
	return true;
}

static bool SljitSourceColumnIsUnread(const ExecutionRegionTableScanContract &contract, idx_t scan_column_index) {
	const auto &read = contract.read_columns;
	return std::find(read.begin(), read.end(), scan_column_index) == read.end();
}

//! A string column repeats its values within a segment, so storage filters each dictionary entry once
static bool SljitSourceStringColumnRepeats(const ExecutionRegionTableScanContract &contract, idx_t scan_column_index) {
	static constexpr idx_t ROWS_PER_VALUE = 16;
	const auto &distinct_counts = contract.source_contract_input_distinct_counts;
	const auto segment_rows = MinValue(contract.estimated_source_cardinality, contract.row_group_size);
	return scan_column_index < distinct_counts.size() && distinct_counts[scan_column_index] > 0 &&
	       distinct_counts[scan_column_index] * ROWS_PER_VALUE <= segment_rows;
}

bool SljitSourceFilterMatchesCompressedStrings(const ExecutionRegionTableScanContract &contract,
                                               const ExecutionRegionSourceFilter &filter) {
	if (!contract.compressed_storage || filter.scan_columns.size() != 1 ||
	    !SljitSourceColumnIsUnread(contract, filter.scan_columns[0]) ||
	    SljitSourceStringColumnRepeats(contract, filter.scan_columns[0])) {
		return false;
	}
	unique_ptr<ExecutionExpressionIR> expression;
	SljitStringMatchFormula formula;
	string error;
	return TryBuildSljitGeneratedSourceFilterExpression(filter, contract, expression, {0}, nullptr, error) &&
	       TryReadSljitStringMatchFormula(*expression, formula) && SljitStringPatternAutomatonSupports(formula);
}

//! Whether the predicate reads only its columns' validity: IS [NOT] NULL tests of columns, alone or under AND
static bool SljitPredicateReadsOnlyValidity(const ExecutionExpressionIR &predicate) {
	switch (predicate.kind) {
	case ExecutionExpressionIRKind::UNARY:
		return (predicate.unary_op == ExecutionExpressionUnaryOp::IS_NULL ||
		        predicate.unary_op == ExecutionExpressionUnaryOp::IS_NOT_NULL) &&
		       predicate.left && predicate.left->kind == ExecutionExpressionIRKind::REFERENCE;
	case ExecutionExpressionIRKind::CONJUNCTION:
		if (predicate.conjunction_op != ExecutionExpressionConjunctionOp::AND || predicate.children.empty()) {
			return false;
		}
		for (auto &child : predicate.children) {
			if (!child || !SljitPredicateReadsOnlyValidity(*child)) {
				return false;
			}
		}
		return true;
	default:
		return false;
	}
}

void PlanSljitStorageScanFilters(const ExecutionRegionNode &node, vector<SljitNativeScanFilterPlan> &scan_filters,
                                 optional_ptr<ClientContext> context, bool render_diagnostics) {
	scan_filters.clear();
	if (!node.source || !node.source->table_scan_contract.present) {
		return;
	}
	auto &contract = node.source->table_scan_contract;
	for (auto &source_filter : node.source->filters) {
		if (SljitSourceFilterIsConstantTrue(source_filter)) {
			continue;
		}
		// a kernel filters the vector of one column; the scan evaluates a filter of several itself
		if (source_filter.scan_columns.size() != 1) {
			continue;
		}
		const auto scan_column = source_filter.scan_columns[0];
		// The exact runtime membership operation remains storage-owned and
		// dominates an additional compiled predicate on the same source input.
		bool exact_filter_owns_column = false;
		for (auto &proof : node.source->exact_filter_proofs) {
			if (proof.source_input_index == scan_column) {
				exact_filter_owns_column = true;
				break;
			}
		}
		if (exact_filter_owns_column) {
			continue;
		}
		unique_ptr<ExecutionExpressionIR> predicate;
		string error;
		if (!TryBuildSljitGeneratedSourceFilterExpression(source_filter, contract, predicate, {0}, context, error)) {
			continue;
		}
		// DuckDB's storage selects a validity test's rows a mask word at a time, where generated code tests each row
		if (SljitPredicateReadsOnlyValidity(*predicate)) {
			continue;
		}
		ExecutionExpressionFragment fragment;
		fragment.expression_index = source_filter.filter_index;
		fragment.return_type = LogicalType::BOOLEAN;
		fragment.root = std::move(predicate);
		if (render_diagnostics) {
			fragment.ir = "duckdb.storage-filter typed-vector-ir;" + DescribeExecutionExpressionIR(*fragment.root);
		}

		SljitNativeScanFilterPlan scan_filter;
		scan_filter.filter_index = source_filter.filter_index;
		scan_filter.input_type = contract.source_contract_input_types[scan_column];
		scan_filter.input_not_null = scan_column < contract.source_contract_input_not_null.size() &&
		                             contract.source_contract_input_not_null[scan_column];
		if (!TryLowerNativeRegionExpression(fragment, true, scan_filter.filter, error, render_diagnostics)) {
			continue;
		}
		scan_filter.matches_compressed_rows = SljitSourceFilterMatchesCompressedStrings(contract, source_filter);
		scan_filters.push_back(std::move(scan_filter));
	}
}

} // namespace duckdb
