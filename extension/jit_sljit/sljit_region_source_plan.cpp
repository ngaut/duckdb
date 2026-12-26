//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_region_source_plan.cpp
//
//
//===----------------------------------------------------------------------===//

#include "sljit_region_plan_internal.hpp"

#include <algorithm>

namespace duckdb {

static SljitSourceContractPlan
SljitDuckDBScanFilteredSourceContractPlan(ExecutionRegionScanFilterMode mode = ExecutionRegionScanFilterMode::ALL) {
	SljitSourceContractPlan contract_plan;
	contract_plan.scan_filter_mode = mode;
	return contract_plan;
}

void AppendSljitSourceFilterFacts(string &reason, const ExecutionRegionNode &node,
                                  const ExecutionRegionTableScanContract &contract, bool include_input_columns) {
	D_ASSERT(node.source);
	reason += ";source_filter_count=" + std::to_string(node.source->filters.size());
	if (include_input_columns) {
		reason += ";source_contract_input_columns=" + std::to_string(contract.source_contract_input_types.size());
	}
}

static void
AppendSljitSourceIR(string &reason, const ExecutionRegionNode &node, bool render_diagnostics,
                    ExecutionRegionSourceExecutionKind execution = ExecutionRegionSourceExecutionKind::NONE) {
	if (!render_diagnostics || !node.source) {
		return;
	}
	reason += ";";
	reason += DescribeExecutionRegionSourceInfo(*node.source, execution);
}

static SljitRegionNodePlan SljitNativeSourceNode(string reason, const ExecutionRegionNode &node,
                                                 bool render_diagnostics, SljitSourceContractPlan contract_plan = {},
                                                 vector<SljitNativeRegionOpPlan> native_ops = {}) {
	SljitRegionNodePlan result;
	result.kind = ExecutionRegionLoweringKind::NATIVE;
	if (contract_plan.source_output_types.empty()) {
		contract_plan.source_output_types = node.output_types;
	}
	result.source_contract = contract_plan;
	result.native_ops = std::move(native_ops);
	result.reason = std::move(reason);
	AppendSljitSourceIR(result.reason, node, render_diagnostics, ExecutionRegionSourceExecutionKind::SOURCE_CONTRACT);
	return result;
}

//! Storage runs the source's filters, except those of several columns that can be generated: storage would interpret
//! them on the decoded rows, which generated code filters faster and fuses with what follows
static SljitRegionNodePlan SljitStorageFilteredSourceNode(string reason, const ExecutionRegionNode &node,
                                                          optional_ptr<ClientContext> context,
                                                          bool render_diagnostics) {
	SljitSourceContractPlan contract_plan;
	vector<SljitNativeRegionOpPlan> generated_filter_ops;
	string error;
	if (node.source->kind != ExecutionRegionSourceKind::DUCKDB_TABLE_SCAN ||
	    !TryPlanSljitGeneratedSourceFilters(node, ExecutionRegionScanFilterMode::COLUMN_FILTERS, contract_plan,
	                                        generated_filter_ops, error, context, render_diagnostics)) {
		contract_plan = SljitDuckDBScanFilteredSourceContractPlan();
		generated_filter_ops.clear();
	} else {
		reason += ";source_contract_input_layout=true";
		if (render_diagnostics) {
			reason += ";generated_source_filter=" + DescribeNativeRegionExpression(generated_filter_ops[0].Filter());
		}
	}
	auto result = SljitNativeSourceNode(std::move(reason), node, render_diagnostics, std::move(contract_plan),
	                                    std::move(generated_filter_ops));
	PlanSljitStorageScanFilters(node, result.scan_filters, context, render_diagnostics);
	if (render_diagnostics) {
		result.reason += ";compiled_storage_filter_count=" + std::to_string(result.scan_filters.size());
	}
	return result;
}

static const char *SljitSourceKindName(const ExecutionRegionNode &node) {
	return node.source->kind == ExecutionRegionSourceKind::TABLE_FUNCTION_SCAN ? "table-function" : "table scan";
}

static string SljitSourceContractName(const ExecutionRegionNode &node) {
	return string(SljitSourceKindName(node)) + " source contract";
}

struct SljitDirectBuildStorageFilterFacts {
	bool supported = false;
	bool has_string_match = false;
	bool is_string_set = false;
};

static SljitDirectBuildStorageFilterFacts
SljitDirectBuildStorageFilterExpressionFacts(const ExecutionExpressionIR &expression) {
	if (expression.kind == ExecutionExpressionIRKind::BINARY) {
		if (expression.binary_op != ExecutionExpressionBinaryOp::COMPARE_EQUAL || !expression.left ||
		    !expression.right) {
			return {};
		}
		auto reference = expression.left->kind == ExecutionExpressionIRKind::REFERENCE ? expression.left.get()
		                                                                               : expression.right.get();
		auto constant = reference == expression.left.get() ? expression.right.get() : expression.left.get();
		if (reference->kind != ExecutionExpressionIRKind::REFERENCE ||
		    constant->kind != ExecutionExpressionIRKind::CONSTANT) {
			return {};
		}
		return {true, false, reference->return_type.id() == LogicalTypeId::VARCHAR};
	}
	if (expression.kind == ExecutionExpressionIRKind::IN_LIST) {
		if (expression.not_in || expression.children.size() < 2 || !expression.children[0] ||
		    expression.children[0]->kind != ExecutionExpressionIRKind::REFERENCE) {
			return {};
		}
		for (idx_t child_idx = 1; child_idx < expression.children.size(); child_idx++) {
			if (!expression.children[child_idx] ||
			    expression.children[child_idx]->kind != ExecutionExpressionIRKind::CONSTANT) {
				return {};
			}
		}
		return {true, false, expression.children[0]->return_type.id() == LogicalTypeId::VARCHAR};
	}
	if (expression.kind == ExecutionExpressionIRKind::INTRINSIC) {
		if (expression.intrinsic != ExecutionExpressionIntrinsicKind::STRING_PREFIX &&
		    expression.intrinsic != ExecutionExpressionIntrinsicKind::STRING_SUFFIX) {
			return {};
		}
		if (expression.children.size() != 2 || !expression.children[0] || !expression.children[1] ||
		    expression.children[0]->kind != ExecutionExpressionIRKind::REFERENCE ||
		    expression.children[1]->kind != ExecutionExpressionIRKind::CONSTANT) {
			return {};
		}
		return {true, true, false};
	}
	if (expression.kind != ExecutionExpressionIRKind::CONJUNCTION ||
	    expression.conjunction_op != ExecutionExpressionConjunctionOp::AND || expression.children.empty()) {
		return {};
	}
	SljitDirectBuildStorageFilterFacts result {true, false, true};
	for (auto &child : expression.children) {
		if (!child) {
			return {};
		}
		auto child_facts = SljitDirectBuildStorageFilterExpressionFacts(*child);
		if (!child_facts.supported) {
			return {};
		}
		result.has_string_match = result.has_string_match || child_facts.has_string_match;
		result.is_string_set = result.is_string_set && child_facts.is_string_set;
	}
	return result;
}

static bool SljitSourceHasOnlyDirectBuildStorageFilters(const ExecutionRegionNode &node) {
	if (!node.source || node.source->filters.empty()) {
		return false;
	}
	bool has_string_match = false;
	bool all_string_sets = true;
	for (auto &filter : node.source->filters) {
		if (!filter.expression || !filter.expression->root) {
			return false;
		}
		auto facts = SljitDirectBuildStorageFilterExpressionFacts(*filter.expression->root);
		if (!facts.supported) {
			return false;
		}
		has_string_match = has_string_match || facts.has_string_match;
		all_string_sets = all_string_sets && facts.is_string_set;
	}
	return has_string_match || all_string_sets;
}

//! Whether the expression searches a string with a contains or LIKE
static bool SljitExpressionHasStringSearch(const ExecutionExpressionIR &expression) {
	if (expression.kind == ExecutionExpressionIRKind::INTRINSIC &&
	    (expression.intrinsic == ExecutionExpressionIntrinsicKind::STRING_CONTAINS ||
	     expression.intrinsic == ExecutionExpressionIntrinsicKind::STRING_LIKE)) {
		return true;
	}
	if (expression.left && SljitExpressionHasStringSearch(*expression.left)) {
		return true;
	}
	if (expression.right && SljitExpressionHasStringSearch(*expression.right)) {
		return true;
	}
	if (expression.else_node && SljitExpressionHasStringSearch(*expression.else_node)) {
		return true;
	}
	for (auto &child : expression.children) {
		if (child && SljitExpressionHasStringSearch(*child)) {
			return true;
		}
	}
	return false;
}

//! Whether the filter compares a 128-bit column
static bool SljitExpressionComparesInt128(const ExecutionExpressionIR &expression) {
	SljitTypedExpressionTreeInt128Compare compare;
	if (TryReadSljitTypedExpressionTreeInt128Compare(expression, compare)) {
		return true;
	}
	return std::any_of(
	    expression.children.begin(), expression.children.end(),
	    [](const unique_ptr<ExecutionExpressionIR> &child) { return child && SljitExpressionComparesInt128(*child); });
}

//! Whether the filter only tests columns for NULL: IS NULL or IS NOT NULL of a column, or a conjunction of such tests.
//! With null_rows it must keep the NULL rows, which are usually a column's fewer rows: IS NULL alone.
static bool SljitExpressionTestsValidity(const ExecutionExpressionIR &expression, bool null_rows) {
	switch (expression.kind) {
	case ExecutionExpressionIRKind::UNARY:
		return (expression.unary_op == ExecutionExpressionUnaryOp::IS_NULL ||
		        (!null_rows && expression.unary_op == ExecutionExpressionUnaryOp::IS_NOT_NULL)) &&
		       expression.left && expression.left->kind == ExecutionExpressionIRKind::REFERENCE;
	case ExecutionExpressionIRKind::CONJUNCTION:
		if (expression.conjunction_op != ExecutionExpressionConjunctionOp::AND || expression.children.empty()) {
			return false;
		}
		for (auto &child : expression.children) {
			if (!child || !SljitExpressionTestsValidity(*child, null_rows)) {
				return false;
			}
		}
		return true;
	default:
		return false;
	}
}

//! The share of a column's rows that hold one of some constants, when every distinct value is as frequent
static double SljitEqualityKeepFraction(idx_t column, idx_t constant_count,
                                        const ExecutionRegionTableScanContract &contract) {
	const auto distinct_count = column < contract.source_contract_input_distinct_counts.size()
	                                ? contract.source_contract_input_distinct_counts[column]
	                                : 0;
	return distinct_count > constant_count ? double(constant_count) / double(distinct_count) : 1;
}

//! The share of a column's rows the comparison of its reference with a constant keeps, estimated from the column's
//! statistics: an equality keeps one distinct value, a list one for each constant, a range compare its share of the
//! column's range. A predicate of another form keeps every row
static double SljitComparisonKeepFraction(const ExecutionExpressionIR &predicate, const vector<idx_t> &scan_columns,
                                          const ExecutionRegionTableScanContract &contract) {
	switch (predicate.kind) {
	case ExecutionExpressionIRKind::CONJUNCTION: {
		if (predicate.conjunction_op != ExecutionExpressionConjunctionOp::AND) {
			return 1;
		}
		double result = 1;
		for (auto &child : predicate.children) {
			result *= child ? SljitComparisonKeepFraction(*child, scan_columns, contract) : 1;
		}
		return result;
	}
	case ExecutionExpressionIRKind::IN_LIST: {
		if (predicate.not_in || predicate.children.size() < 2 || !predicate.children[0] ||
		    predicate.children[0]->kind != ExecutionExpressionIRKind::REFERENCE) {
			return 1;
		}
		return SljitEqualityKeepFraction(scan_columns[predicate.children[0]->ref_index], predicate.children.size() - 1,
		                                 contract);
	}
	case ExecutionExpressionIRKind::BINARY:
		break;
	default:
		return 1;
	}
	if (!predicate.left || !predicate.right) {
		return 1;
	}
	auto op = predicate.binary_op;
	const ExecutionExpressionIR *reference = predicate.left.get();
	const ExecutionExpressionIR *constant = predicate.right.get();
	if (predicate.left->kind == ExecutionExpressionIRKind::CONSTANT &&
	    predicate.right->kind == ExecutionExpressionIRKind::REFERENCE) {
		std::swap(reference, constant);
		switch (op) {
		case ExecutionExpressionBinaryOp::COMPARE_LESSTHAN:
			op = ExecutionExpressionBinaryOp::COMPARE_GREATERTHAN;
			break;
		case ExecutionExpressionBinaryOp::COMPARE_GREATERTHAN:
			op = ExecutionExpressionBinaryOp::COMPARE_LESSTHAN;
			break;
		case ExecutionExpressionBinaryOp::COMPARE_LESSTHANOREQUALTO:
			op = ExecutionExpressionBinaryOp::COMPARE_GREATERTHANOREQUALTO;
			break;
		case ExecutionExpressionBinaryOp::COMPARE_GREATERTHANOREQUALTO:
			op = ExecutionExpressionBinaryOp::COMPARE_LESSTHANOREQUALTO;
			break;
		default:
			break;
		}
	} else if (predicate.left->kind != ExecutionExpressionIRKind::REFERENCE ||
	           predicate.right->kind != ExecutionExpressionIRKind::CONSTANT) {
		return 1;
	}
	if (constant->constant.IsNull()) {
		return 1;
	}
	const auto column = scan_columns[reference->ref_index];
	if (op == ExecutionExpressionBinaryOp::COMPARE_EQUAL) {
		return SljitEqualityKeepFraction(column, 1, contract);
	}
	if (column >= contract.source_contract_input_min_values.size() ||
	    column >= contract.source_contract_input_max_values.size()) {
		return 1;
	}
	auto as_double = [](const Value &value, double &result) {
		if (value.IsNull()) {
			return false;
		}
		auto cast = value.DefaultTryCastAs(LogicalType::DOUBLE);
		if (!cast || cast->IsNull()) {
			return false;
		}
		result = cast->GetValue<double>();
		return true;
	};
	double min = 0, max = 0, value = 0;
	if (!as_double(contract.source_contract_input_min_values[column], min) ||
	    !as_double(contract.source_contract_input_max_values[column], max) || !as_double(constant->constant, value)) {
		return 1;
	}
	if (!(max > min)) {
		return 1;
	}
	double below = (value - min) / (max - min);
	below = below < 0 ? 0 : (below > 1 ? 1 : below);
	switch (op) {
	case ExecutionExpressionBinaryOp::COMPARE_LESSTHAN:
	case ExecutionExpressionBinaryOp::COMPARE_LESSTHANOREQUALTO:
		return below;
	case ExecutionExpressionBinaryOp::COMPARE_GREATERTHAN:
	case ExecutionExpressionBinaryOp::COMPARE_GREATERTHANOREQUALTO:
		return 1 - below;
	default:
		return 1;
	}
}

//! Whether a filter reads a string column
static bool SljitSourceFilterReadsString(const ExecutionRegionSourceFilter &filter,
                                         const ExecutionRegionTableScanContract &contract) {
	return std::any_of(filter.scan_columns.begin(), filter.scan_columns.end(), [&](idx_t column) {
		return column < contract.source_contract_input_types.size() &&
		       contract.source_contract_input_types[column].InternalType() == PhysicalType::VARCHAR;
	});
}

//! The share of the scan's rows its static filters keep, estimated from their columns' statistics
static double SljitStaticFilterKeepFraction(const ExecutionRegionNode &node,
                                            const ExecutionRegionTableScanContract &contract) {
	double result = 1;
	for (auto &filter : node.source->filters) {
		if (filter.expression && filter.expression->root) {
			result *= SljitComparisonKeepFraction(*filter.expression->root, filter.scan_columns, contract);
		}
	}
	return result;
}

//! Source-local cost heuristic, not a dictionary-encoding capability or a whole-pipeline admission rule. Compressed
//! storage evaluates a filter on a low-cardinality string column once per dictionary entry and scans the other
//! filtered columns only for the rows it keeps. A generated filter reads that column row by row through the
//! dictionary selection, which only pays when a packed SIMD prefix discards rows first. The prefix still loses to a
//! string filter that keeps at most a third of the rows, by the column's statistics, when every other filter reads
//! several columns: storage then spares all of them for the rows the string filter drops. So storage keeps the filters
//! when one of them searches a compressed string column, or matches the compressed strings of a column the pipeline
//! does not read, or searches a low-cardinality one, or when one reads such a column, the storage compresses, the
//! filters keep at least half the rows (a generated filter only sees the dynamic filters' survivors), and the
//! generated filter has no prefix that pays.
static bool SljitPreferStorageFilters(const ExecutionRegionNode &node, const ExecutionRegionTableScanContract &contract,
                                      const vector<SljitNativeRegionOpPlan> &generated_filter_ops,
                                      ExecutionRegionSinkKind sink_kind) {
	if (contract.estimated_source_cardinality < STANDARD_VECTOR_SIZE) {
		return false;
	}
	double string_keep_fraction = 1;
	bool other_filters_read_several_columns = true;
	for (auto &filter : node.source->filters) {
		if (SljitSourceFilterIsConstantTrue(filter)) {
			continue;
		}
		if (!SljitSourceFilterReadsString(filter, contract)) {
			other_filters_read_several_columns = other_filters_read_several_columns && filter.scan_columns.size() > 1;
		} else if (filter.expression && filter.expression->root) {
			string_keep_fraction *=
			    SljitComparisonKeepFraction(*filter.expression->root, filter.scan_columns, contract);
		}
	}
	static constexpr double SELECTIVE_STRING_KEEP_FRACTION = 1.0 / 3;
	const bool selective_string_filter =
	    string_keep_fraction <= SELECTIVE_STRING_KEEP_FRACTION && other_filters_read_several_columns;
	const bool row_by_row_string_filter =
	    contract.compressed_storage &&
	    node.source->estimated_source_cardinality * 2 >= contract.estimated_source_cardinality &&
	    // the generated filter is the first generated op; a projection repair may follow it
	    (selective_string_filter || generated_filter_ops.empty() ||
	     !SljitStringFilterHasPackedPrefix(generated_filter_ops[0].Filter()));
	const auto distinct_count_limit = contract.estimated_source_cardinality / STANDARD_VECTOR_SIZE;
	// Storage tests a column for NULL from its validity, a word of rows at a time and without the column's values.
	// When the filters test nothing else, generated code could only test each row's bit, of columns it then has to
	// read. That pays in one place: a perfect-hash aggregate's update, which runs the test inside its loop over the
	// scan's flat rows, where storage would hand it the kept rows through a selection.
	// A comparison of 128-bit values also pays there alone: no packed loop takes one, so a row costs as much generated
	// as in storage, which decodes the other columns only for the rows it keeps. Where those are few, storage tests
	// them under every sink.
	bool compares_int128 = false;
	bool tests_validity = false;
	bool tests_values = false;
	for (auto &filter : node.source->filters) {
		if (SljitSourceFilterIsConstantTrue(filter)) {
			continue;
		}
		const bool has_root = filter.expression && filter.expression->root;
		// storage also decodes the other columns only for the NULL rows it keeps; a generated filter reads every row
		// of them
		if (has_root && SljitExpressionTestsValidity(*filter.expression->root, true)) {
			return true;
		}
		if (has_root && SljitExpressionTestsValidity(*filter.expression->root, false)) {
			tests_validity = true;
		} else {
			tests_values = true;
		}
		compares_int128 = compares_int128 || (has_root && SljitExpressionComparesInt128(*filter.expression->root));
		// a filter of several columns is not one storage matches in compressed form
		if (filter.scan_columns.size() != 1) {
			continue;
		}
		const auto scan_column = filter.scan_columns[0];
		const bool string_column =
		    scan_column < contract.source_contract_input_types.size() &&
		    scan_column < contract.source_contract_input_distinct_counts.size() &&
		    contract.source_contract_input_types[scan_column].InternalType() == PhysicalType::VARCHAR &&
		    contract.source_contract_input_distinct_counts[scan_column] > 0;
		if (!string_column) {
			continue;
		}
		const auto distinct_count = contract.source_contract_input_distinct_counts[scan_column];
		// compressed storage searches each dictionary entry once, while a generated filter decompresses every row
		// first; on a column the pipeline does not read, storage runs any filter a byte automaton expresses on the
		// compressed strings themselves
		if (contract.compressed_storage && filter.expression && filter.expression->root &&
		    (SljitExpressionHasStringSearch(*filter.expression->root) ||
		     SljitSourceFilterMatchesCompressedStrings(contract, filter))) {
			return true;
		}
		if (distinct_count > distinct_count_limit) {
			continue;
		}
		if (row_by_row_string_filter || (filter.expression && filter.expression->root &&
		                                 SljitExpressionHasStringSearch(*filter.expression->root))) {
			return true;
		}
	}
	static constexpr double SELECTIVE_INT128_KEEP_FRACTION = 1.0 / 3;
	if (compares_int128 && SljitStaticFilterKeepFraction(node, contract) <= SELECTIVE_INT128_KEEP_FRACTION) {
		return true;
	}
	return sink_kind != ExecutionRegionSinkKind::PERFECT_HASH_AGGREGATE_UPDATE &&
	       (compares_int128 || (tests_validity && !tests_values));
}

//! Whether a scan with runtime join filters keeps its static filters in storage, which orders all of them by what each
//! costs and keeps, and decodes a later filter's column only for the rows the earlier ones keep. A generated static
//! filter runs behind the join filters instead, so these test every row, each at the cost of a cache miss where a
//! bloom filter outgrows the caches. That costs more than generated code saves unless the static filters keep nearly
//! every row.
//! Static filters that do keep nearly every row still stay in storage when the finalized join filters keep at most
//! half of the rows (the source estimate then stays below the table's rows; join filters that keep more turn
//! themselves off) and the pipeline reads payload, columns that no filter reads: behind the join filters a generated
//! filter sees rows whose payload the scan already decoded, while storage decodes it only for the rows every filter
//! keeps.
static bool SljitStorageOrdersJoinFilters(const ExecutionRegionNode &node,
                                          const ExecutionRegionTableScanContract &contract) {
	static constexpr double UNSELECTIVE_KEEP_FRACTION = 0.8;
	if (SljitStaticFilterKeepFraction(node, contract) <= UNSELECTIVE_KEEP_FRACTION) {
		return true;
	}
	if (!contract.finalized_dynamic_filter_cardinality_estimate ||
	    node.source->estimated_source_cardinality >= contract.estimated_source_cardinality) {
		return false;
	}
	vector<idx_t> filter_columns = contract.dynamic_filter_columns;
	for (auto &filter : node.source->filters) {
		filter_columns.insert(filter_columns.end(), filter.scan_columns.begin(), filter.scan_columns.end());
	}
	return std::any_of(contract.read_columns.begin(), contract.read_columns.end(), [&](idx_t column) {
		return std::find(filter_columns.begin(), filter_columns.end(), column) == filter_columns.end();
	});
}

static SljitRegionNodePlan SljitSourceBoundaryRequiresContract(const ExecutionRegionNode &node,
                                                               const ExecutionRegionTableScanContract &contract,
                                                               bool include_strategy, bool render_diagnostics) {
	SljitRegionNodePlan result;
	result.kind = ExecutionRegionLoweringKind::BOUNDARY;
	result.fusion_blocker = "source-contract-blocker:requires-source-contract;source_execution=duckdb-source-boundary";
	result.reason = "DuckDB source boundary;source-contract-blocker:requires-source-contract;"
	                "source_execution=duckdb-source-boundary";
	if (include_strategy) {
		result.reason += ";source-strategy=duckdb-source-boundary";
	}
	AppendSljitSourceFilterFacts(result.reason, node, contract, true);
	AppendSljitSourceIR(result.reason, node, render_diagnostics,
	                    ExecutionRegionSourceExecutionKind::DUCKDB_SOURCE_BOUNDARY);
	return result;
}

static SljitRegionNodePlan PlanSljitSourceContractNode(const ExecutionRegionNode &node, bool render_diagnostics,
                                                       ExecutionRegionSinkKind sink_kind,
                                                       optional_ptr<ClientContext> context) {
	D_ASSERT(node.source);
	auto &table_scan_contract = node.source->table_scan_contract;
	if (!table_scan_contract.present) {
		return SljitRegionBoundaryNode("source contract requires typed table scan contract IR");
	}
	if (node.source->filters.empty()) {
		if (table_scan_contract.dynamic_filters && table_scan_contract.filter_pushdown) {
			string reason = "vectorized dynamic " + string(SljitSourceKindName(node)) +
			                " filters;source-strategy=duckdb-scan-filtered-source-contract";
			AppendSljitSourceFilterFacts(reason, node, table_scan_contract, false);
			reason += ";source_contract_filter_pushdown=true";
			reason += ";source_contract_dynamic_filters=true";
			return SljitStorageFilteredSourceNode(std::move(reason), node, context, render_diagnostics);
		}
		if (table_scan_contract.pruning_filters && table_scan_contract.filter_pushdown) {
			// the scan keeps its filters: they skip row groups and filter no row
			return SljitNativeSourceNode(SljitSourceContractName(node) + ";source_contract_pruning_filters=true", node,
			                             render_diagnostics, SljitDuckDBScanFilteredSourceContractPlan());
		}
		return SljitNativeSourceNode(SljitSourceContractName(node), node, render_diagnostics);
	}
	vector<SljitNativeRegionOpPlan> generated_filter_ops;
	SljitSourceContractPlan generated_filter_contract;
	string generated_filter_error;
	const bool generated_filters_ready =
	    TryPlanSljitGeneratedSourceFilters(node, ExecutionRegionScanFilterMode::NONE, generated_filter_contract,
	                                       generated_filter_ops, generated_filter_error, context, render_diagnostics);
	if (sink_kind == ExecutionRegionSinkKind::HASH_JOIN_BUILD && table_scan_contract.filter_pushdown &&
	    SljitSourceHasOnlyDirectBuildStorageFilters(node)) {
		string reason = "vectorized " + string(SljitSourceKindName(node)) +
		                " filters before direct hash build;source-strategy=duckdb-scan-filtered-source-contract";
		AppendSljitSourceFilterFacts(reason, node, table_scan_contract, false);
		reason += ";source_contract_filter_pushdown=true";
		return SljitStorageFilteredSourceNode(std::move(reason), node, context, render_diagnostics);
	}
	if (table_scan_contract.dynamic_filters && table_scan_contract.filter_pushdown) {
		if (generated_filters_ready) {
			const bool storage_sensitive =
			    SljitPreferStorageFilters(node, table_scan_contract, generated_filter_ops, sink_kind);
			if (storage_sensitive || SljitStorageOrdersJoinFilters(node, table_scan_contract)) {
				string reason = "vectorized static and dynamic " + string(SljitSourceKindName(node)) +
				                " filters;source-strategy=duckdb-scan-filtered-source-contract";
				AppendSljitSourceFilterFacts(reason, node, table_scan_contract, false);
				reason += storage_sensitive ? ";source_strategy_reason=storage-sensitive-filter"
				                            : ";source_strategy_reason=storage-orders-join-filters";
				reason += ";source_contract_filter_pushdown=true";
				reason += ";source_contract_dynamic_filters=true";
				return SljitStorageFilteredSourceNode(std::move(reason), node, context, render_diagnostics);
			}
			generated_filter_contract.scan_filter_mode =
			    ExecutionRegionScanFilterMode::DYNAMIC_FILTERS_WITH_STATIC_PRUNING;
			string reason = "generated static " + string(SljitSourceKindName(node)) +
			                " filters with vectorized dynamic filters;source-strategy=mixed-source-filter";
			AppendSljitSourceFilterFacts(reason, node, table_scan_contract, false);
			reason += ";source_contract_filter_pushdown=static-pruning-plus-dynamic-residual";
			reason += ";source_contract_dynamic_filters=true";
			reason += ";source_contract_input_layout=true";
			if (render_diagnostics && !generated_filter_ops.empty()) {
				reason +=
				    ";generated_source_filter=" + DescribeNativeRegionExpression(generated_filter_ops[0].Filter());
			}
			return SljitNativeSourceNode(std::move(reason), node, render_diagnostics,
			                             std::move(generated_filter_contract), std::move(generated_filter_ops));
		}
		string reason = "vectorized dynamic " + string(SljitSourceKindName(node)) +
		                " filters;source-strategy=duckdb-scan-filtered-source-contract";
		AppendSljitSourceFilterFacts(reason, node, table_scan_contract, false);
		reason += ";source_contract_filter_pushdown=true";
		reason += ";source_contract_dynamic_filters=true";
		if (!generated_filter_error.empty()) {
			reason += ";generated-source-filter-blocker:" + generated_filter_error;
		}
		return SljitStorageFilteredSourceNode(std::move(reason), node, context, render_diagnostics);
	}
	if (generated_filters_ready && table_scan_contract.filter_pushdown &&
	    SljitPreferStorageFilters(node, table_scan_contract, generated_filter_ops, sink_kind)) {
		string reason = "vectorized " + string(SljitSourceKindName(node)) +
		                " filters;source-strategy=duckdb-scan-filtered-source-contract";
		AppendSljitSourceFilterFacts(reason, node, table_scan_contract, false);
		reason += ";source_strategy_reason=storage-sensitive-filter";
		reason += ";source_contract_filter_pushdown=true";
		return SljitStorageFilteredSourceNode(std::move(reason), node, context, render_diagnostics);
	}

	if (generated_filters_ready) {
		if (node.source->kind == ExecutionRegionSourceKind::DUCKDB_TABLE_SCAN && table_scan_contract.filter_pushdown) {
			generated_filter_contract.scan_filter_mode = ExecutionRegionScanFilterMode::STATIC_PRUNING_ONLY;
		}
		string reason =
		    "generated " + string(SljitSourceKindName(node)) + " filters;source-strategy=generated-source-filter";
		AppendSljitSourceFilterFacts(reason, node, table_scan_contract, false);
		reason += generated_filter_contract.scan_filter_mode == ExecutionRegionScanFilterMode::STATIC_PRUNING_ONLY
		              ? ";source_contract_filter_pushdown=prune-only"
		              : ";source_contract_filter_pushdown=false";
		reason += ";source_contract_input_layout=true";
		if (render_diagnostics && !generated_filter_ops.empty()) {
			reason += ";generated_source_filter=" + DescribeNativeRegionExpression(generated_filter_ops[0].Filter());
		}
		return SljitNativeSourceNode(std::move(reason), node, render_diagnostics, std::move(generated_filter_contract),
		                             std::move(generated_filter_ops));
	}
	if (generated_filter_error.empty()) {
		generated_filter_error = "generated source filters are unavailable";
	}

	if (table_scan_contract.filter_pushdown) {
		string reason = "vectorized " + string(SljitSourceKindName(node)) +
		                " filters;source-strategy=duckdb-scan-filtered-source-contract";
		AppendSljitSourceFilterFacts(reason, node, table_scan_contract, false);
		reason += ";generated-source-filter-blocker:" + generated_filter_error;
		reason += ";source_contract_filter_pushdown=true";
		return SljitStorageFilteredSourceNode(std::move(reason), node, context, render_diagnostics);
	}

	return SljitRegionBoundaryNode(string(SljitSourceKindName(node)) +
	                               " source filters require DuckDB scan filter pushdown");
}

static SljitRegionNodePlan PlanSljitNativeStateScanSourceNode(const ExecutionRegionNode &node,
                                                              bool render_diagnostics) {
	D_ASSERT(node.source);
	if (node.source->native_state_scan_contract.status != ExecutionRegionStateContractStatus::READY) {
		return SljitRegionBoundaryNode("native state scan source requires a ready state-scan contract");
	}
	if (!node.source->filters.empty()) {
		return SljitRegionBoundaryNode("native state scan source does not own source-pushed filters");
	}

	string reason = "state scan source contract";
	if (render_diagnostics) {
		reason += ";native-state-scan-contract-status=";
		reason += ExecutionRegionStateContractStatusToString(node.source->native_state_scan_contract.status);
		reason += ";native-state-scan-capability=" + node.source->native_state_scan_contract.required_capability;
		reason += ";native-state-scan-contract-version=" + node.source->native_state_scan_contract.contract_version;
	}
	return SljitNativeSourceNode(std::move(reason), node, render_diagnostics);
}

static SljitRegionNodePlan PlanSljitNativeStatefulSourceNode(const ExecutionRegionNode &node, bool render_diagnostics) {
	D_ASSERT(node.source);
	if (node.source->source_contract.status != ExecutionRegionSourceContractStatus::READY) {
		return SljitRegionBoundaryNode("stateful source requires a ready source contract");
	}
	if (!node.source->filters.empty()) {
		return SljitRegionBoundaryNode("native stateful source does not own source-pushed filters");
	}

	string reason = "stateful source contract";
	if (render_diagnostics) {
		reason += ";source-contract-status=";
		reason += ExecutionRegionSourceContractStatusToString(node.source->source_contract.status);
		reason += ";source-contract-capability=" + node.source->source_contract.required_capability;
		reason += ";source-contract-version=" + node.source->source_contract.contract_version;
	}
	return SljitNativeSourceNode(std::move(reason), node, render_diagnostics);
}

SljitRegionNodePlan PlanSljitSourceNode(const ExecutionRegionNode &node, ExecutionRegionSinkKind sink_kind,
                                        optional_ptr<ClientContext> context, bool render_diagnostics) {
	if (!node.source) {
		return SljitRegionBoundaryNode("source boundary requires typed source IR");
	}
	auto source_execution = node.source->execution;
	auto &source_contract = node.source->source_contract;
	if (source_contract.status == ExecutionRegionSourceContractStatus::NONE ||
	    source_contract.required_capability.empty() || source_contract.contract_version.empty() ||
	    (source_contract.status == ExecutionRegionSourceContractStatus::BLOCKED && source_contract.blocker.empty())) {
		return SljitRegionBoundaryNode("source boundary requires source contract IR");
	}
	if (source_execution == ExecutionRegionSourceExecutionKind::DUCKDB_SOURCE_BOUNDARY &&
	    !node.source->filters.empty()) {
		if (!node.source->table_scan_contract.present) {
			return SljitRegionBoundaryNode("source-pushed filters require typed table scan contract IR");
		}
		auto &table_scan_contract = node.source->table_scan_contract;
		return SljitSourceBoundaryRequiresContract(node, table_scan_contract, true, render_diagnostics);
	}
	if (source_execution == ExecutionRegionSourceExecutionKind::SOURCE_CONTRACT &&
	    source_contract.status == ExecutionRegionSourceContractStatus::READY) {
		if (node.source->kind == ExecutionRegionSourceKind::STATEFUL_OPERATOR) {
			if (node.source->native_state_scan_contract.status == ExecutionRegionStateContractStatus::READY) {
				return PlanSljitNativeStateScanSourceNode(node, render_diagnostics);
			}
			return PlanSljitNativeStatefulSourceNode(node, render_diagnostics);
		}
		return PlanSljitSourceContractNode(node, render_diagnostics, sink_kind, context);
	}
	if (node.operator_kind == ExecutionRegionOperatorKind::TABLE_SCAN && !node.source->table_scan_contract.present) {
		return SljitRegionBoundaryNode("table scan source boundary requires typed table scan contract IR");
	}
	if (!node.source->filters.empty()) {
		if (!node.source->table_scan_contract.present) {
			return SljitRegionBoundaryNode("source-pushed filters require typed table scan contract IR");
		}
		auto &table_scan_contract = node.source->table_scan_contract;
		auto reason = "source-pushed filters require DuckDB scan source contract ownership;source_execution=" +
		              string(ExecutionRegionSourceExecutionKindToString(node.source->execution));
		AppendSljitSourceFilterFacts(reason, node, table_scan_contract, true);
		return SljitSourceBoundaryRequiresContract(node, table_scan_contract, false, render_diagnostics);
	}
	auto boundary_reason = "DuckDB source boundary;" + node.blocker_reason;
	AppendSljitSourceIR(boundary_reason, node, render_diagnostics,
	                    ExecutionRegionSourceExecutionKind::DUCKDB_SOURCE_BOUNDARY);
	auto result = SljitRegionBoundaryNode(std::move(boundary_reason));
	if (source_contract.status == ExecutionRegionSourceContractStatus::BLOCKED &&
	    !source_contract.required_capability.empty() && !source_contract.contract_version.empty() &&
	    !source_contract.blocker.empty()) {
		result.fusion_blocker =
		    "source-contract-blocker:requires-source-contract;source_execution=duckdb-source-boundary";
	}
	return result;
}

} // namespace duckdb
