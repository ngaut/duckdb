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

//! The rows an AND of tests of single columns keeps, estimated from the columns' statistics
class SljitKeepEstimate {
public:
	explicit SljitKeepEstimate(const ExecutionRegionTableScanContract &contract) : contract(contract) {
	}

	//! Adds a predicate the rows also pass: a comparison of a column with a constant, a list, or an AND of them. A
	//! predicate of another form keeps every row
	void Add(const ExecutionExpressionIR &predicate, const vector<idx_t> &scan_columns);
	//! The share of the rows that pass them all, as if the columns were independent
	double KeepFraction() const {
		double result = 1;
		for (auto &column : columns) {
			// a range keeps the rows of one value at least
			const auto distinct_count = DistinctCount(column.first);
			result *= column.second.equal * MaxValue(column.second.below - column.second.above,
			                                         distinct_count ? 1 / double(distinct_count) : 0.0);
		}
		return result;
	}

private:
	struct ColumnRows {
		//! the shares of the column's range that its range comparisons cut off below and leave below their upper end
		double above = 0;
		double below = 1;
		//! the share its equalities and lists keep, when every distinct value is as frequent
		double equal = 1;
	};

	//! 0 when unknown
	idx_t DistinctCount(idx_t column) const {
		const auto &counts = contract.source_contract_input_distinct_counts;
		return column < counts.size() ? counts[column] : 0;
	}

	void AddEquality(idx_t column, idx_t constant_count) {
		const auto distinct_count = DistinctCount(column);
		if (distinct_count > constant_count) {
			auto &rows = columns[column];
			rows.equal = MinValue(rows.equal, double(constant_count) / double(distinct_count));
		}
	}
	//! Where a value lies in its type's order, as a number; a value of a type that has none is no estimate
	static bool TryGetPosition(const Value &value, double &result) {
		if (value.IsNull()) {
			return false;
		}
		switch (value.type().id()) {
		case LogicalTypeId::DATE:
			result = value.GetValueUnsafe<int32_t>();
			return true;
		case LogicalTypeId::TIMESTAMP:
		case LogicalTypeId::TIMESTAMP_TZ:
			result = double(value.GetValueUnsafe<int64_t>());
			return true;
		default:
			break;
		}
		auto cast = value.DefaultTryCastAs(LogicalType::DOUBLE);
		if (!cast || cast->IsNull()) {
			return false;
		}
		result = cast->GetValue<double>();
		return true;
	}

	//! Where a string lies among those that start with a prefix, by the bytes that follow it
	static double StringPosition(const string &value, const string &prefix) {
		static constexpr idx_t POSITION_BYTES = 6;
		if (!StringUtil::StartsWith(value, prefix)) {
			return value < prefix ? 0 : 1;
		}
		double result = 0;
		double weight = 1;
		for (idx_t i = prefix.size(); i < MinValue<idx_t>(value.size(), prefix.size() + POSITION_BYTES); i++) {
			weight /= 256;
			result += weight * double(uint8_t(value[i]));
		}
		return result;
	}
	//! Where a constant lies between a column's least and greatest value
	bool TryGetPositions(idx_t column, const Value &constant, double &min, double &max, double &value) const {
		if (column >= contract.source_contract_input_min_values.size()) {
			return false;
		}
		if (constant.type().id() == LogicalTypeId::VARCHAR) {
			auto &least_value = contract.source_contract_input_min_strings[column];
			auto &greatest_value = contract.source_contract_input_max_strings[column];
			if (least_value.IsNull() || greatest_value.IsNull()) {
				return false;
			}
			auto &least = StringValue::Get(least_value);
			auto &greatest = StringValue::Get(greatest_value);
			idx_t shared = 0;
			while (shared < MinValue(least.size(), greatest.size()) && least[shared] == greatest[shared]) {
				shared++;
			}
			const auto prefix = least.substr(0, shared);
			min = StringPosition(least, prefix);
			max = StringPosition(greatest, prefix);
			value = StringPosition(StringValue::Get(constant), prefix);
		} else if (!TryGetPosition(contract.source_contract_input_min_values[column], min) ||
		           !TryGetPosition(contract.source_contract_input_max_values[column], max) ||
		           !TryGetPosition(constant, value)) {
			return false;
		}
		return max > min;
	}

private:
	const ExecutionRegionTableScanContract &contract;
	map<idx_t, ColumnRows> columns;
};

void SljitKeepEstimate::Add(const ExecutionExpressionIR &predicate, const vector<idx_t> &scan_columns) {
	switch (predicate.kind) {
	case ExecutionExpressionIRKind::CONJUNCTION:
		if (predicate.conjunction_op == ExecutionExpressionConjunctionOp::AND) {
			for (auto &child : predicate.children) {
				if (child) {
					Add(*child, scan_columns);
				}
			}
		}
		return;
	case ExecutionExpressionIRKind::IN_LIST:
		if (!predicate.not_in && predicate.children.size() >= 2 && predicate.children[0] &&
		    predicate.children[0]->kind == ExecutionExpressionIRKind::REFERENCE) {
			AddEquality(scan_columns[predicate.children[0]->ref_index], predicate.children.size() - 1);
		}
		return;
	case ExecutionExpressionIRKind::BINARY:
		break;
	default:
		return;
	}
	if (!predicate.left || !predicate.right) {
		return;
	}
	const bool constant_first = predicate.left->kind == ExecutionExpressionIRKind::CONSTANT;
	auto &reference = constant_first ? *predicate.right : *predicate.left;
	auto &constant = constant_first ? *predicate.left : *predicate.right;
	if (reference.kind != ExecutionExpressionIRKind::REFERENCE ||
	    constant.kind != ExecutionExpressionIRKind::CONSTANT || constant.constant.IsNull()) {
		return;
	}
	const auto column = scan_columns[reference.ref_index];
	bool keeps_below;
	bool keeps_constant = false;
	switch (predicate.binary_op) {
	case ExecutionExpressionBinaryOp::COMPARE_EQUAL:
		AddEquality(column, 1);
		return;
	case ExecutionExpressionBinaryOp::COMPARE_LESSTHANOREQUALTO:
		keeps_constant = true;
		DUCKDB_EXPLICIT_FALLTHROUGH;
	case ExecutionExpressionBinaryOp::COMPARE_LESSTHAN:
		keeps_below = !constant_first;
		break;
	case ExecutionExpressionBinaryOp::COMPARE_GREATERTHANOREQUALTO:
		keeps_constant = true;
		DUCKDB_EXPLICIT_FALLTHROUGH;
	case ExecutionExpressionBinaryOp::COMPARE_GREATERTHAN:
		keeps_below = constant_first;
		break;
	default:
		return;
	}
	double min = 0, max = 0, value = 0;
	if (!TryGetPositions(column, constant.constant, min, max, value)) {
		return;
	}
	// the distinct values lie evenly over the range: each takes a share of it, the constant's kept or not
	const auto distinct_count = DistinctCount(column);
	const double step = distinct_count > 1 ? (max - min) / double(distinct_count - 1) : 0;
	const auto end = value + (keeps_below == keeps_constant ? step : 0);
	const auto position = MinValue(MaxValue((end - min) / (max - min + step), 0.0), 1.0);
	auto &rows = columns[column];
	if (keeps_below) {
		rows.below = MinValue(rows.below, position);
	} else {
		rows.above = MaxValue(rows.above, position);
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
	SljitKeepEstimate rows(contract);
	for (auto &filter : node.source->filters) {
		if (filter.expression && filter.expression->root) {
			rows.Add(*filter.expression->root, filter.scan_columns);
		}
	}
	return rows.KeepFraction();
}

idx_t SljitStaticFilterRows(const ExecutionRegionNode &node, const ExecutionRegionTableScanContract &contract) {
	return LossyNumericCast<idx_t>(SljitStaticFilterKeepFraction(node, contract) *
	                               double(contract.estimated_source_cardinality));
}

//! Whether every group key of the region's grouped aggregate is computed from scan columns whose values come in runs,
//! through filters and projections alone
static bool SljitGroupKeysComeInRuns(const ExecutionRegionIR &region_ir) {
	auto &nodes = region_ir.nodes;
	vector<idx_t> columns;
	for (auto &group : nodes.back().sink->Aggregate().groups) {
		columns.push_back(group.input_index);
	}
	for (idx_t node_idx = nodes.size() - 2; node_idx > 0; node_idx--) {
		auto &node = nodes[node_idx];
		if (node.filter) {
			continue;
		}
		if (node.projections.empty()) {
			return false;
		}
		vector<idx_t> inputs;
		for (auto column : columns) {
			if (column >= node.projections.size() || !node.projections[column] || !node.projections[column]->root) {
				return false;
			}
			CollectSljitTypedExpressionTreeReferences(*node.projections[column]->root, inputs);
		}
		columns = std::move(inputs);
	}
	auto &contract = nodes[0].source->table_scan_contract;
	auto &scan_columns = contract.source_contract_output_projection_map;
	return std::all_of(columns.begin(), columns.end(), [&](idx_t column) {
		return column < scan_columns.size() && contract.ColumnComesInRuns(scan_columns[column]);
	});
}

bool SljitStorageFiltersPay(const ExecutionRegionIR &region_ir, ExecutionRegionSinkKind sink_kind) {
	if (region_ir.nodes.size() < 2 || !region_ir.nodes[0].source ||
	    !region_ir.nodes[0].source->table_scan_contract.present) {
		return false;
	}
	auto &node = region_ir.nodes[0];
	auto &contract = node.source->table_scan_contract;
	if (!contract.filter_pushdown || contract.estimated_source_cardinality < STANDARD_VECTOR_SIZE) {
		return false;
	}
	double pays_below = 1.0 / 3;
	if (sink_kind == ExecutionRegionSinkKind::PERFECT_HASH_AGGREGATE_UPDATE) {
		pays_below = SljitGroupKeysComeInRuns(region_ir) ? 0.6 : 0.12;
	}
	return SljitStaticFilterKeepFraction(node, contract) <= pays_below;
}

//! Whether storage tests the source's static filters for less than generated code does, whatever share of the rows
//! they keep and whatever reads the rows: it scans the other filtered columns only for the rows a filter keeps, and
//! tests some columns without reading their values.
static bool SljitPreferStorageFilters(const ExecutionRegionNode &node, const ExecutionRegionTableScanContract &contract,
                                      ExecutionRegionSinkKind sink_kind) {
	if (contract.estimated_source_cardinality < STANDARD_VECTOR_SIZE) {
		return false;
	}
	// An ungrouped or perfect-hash aggregate takes a generated filter into its own loop over the scan's flat rows,
	// where storage would hand it the kept rows through a selection
	const bool ungrouped = sink_kind == ExecutionRegionSinkKind::UNGROUPED_AGGREGATE_UPDATE;
	const bool perfect_hash = sink_kind == ExecutionRegionSinkKind::PERFECT_HASH_AGGREGATE_UPDATE;
	// ... and a region that generates a filter of several columns has a loop of its own
	const bool filters_in_loop =
	    ungrouped || perfect_hash ||
	    std::any_of(node.source->filters.begin(), node.source->filters.end(),
	                [](const ExecutionRegionSourceFilter &filter) { return filter.scan_columns.size() > 1; });
	const bool reads_compressed = contract.CompressesAnyColumn();
	bool compares_int128 = false;
	bool tests_validity = false;
	bool tests_values = false;
	bool matches_pattern = false;
	vector<idx_t> filtered_columns;
	for (auto &filter : node.source->filters) {
		if (SljitSourceFilterIsConstantTrue(filter)) {
			continue;
		}
		filtered_columns.insert(filtered_columns.end(), filter.scan_columns.begin(), filter.scan_columns.end());
		const bool has_root = filter.expression && filter.expression->root;
		// Storage tests a column for NULL from its validity, a word of rows at a time. A filter that keeps only NULL
		// rows also spares it decoding the other columns for the rest, which uncompressed columns do not need.
		if (has_root && SljitExpressionTestsValidity(*filter.expression->root, true) &&
		    (reads_compressed || !filters_in_loop)) {
			return true;
		}
		const bool only_validity = has_root && SljitExpressionTestsValidity(*filter.expression->root, false);
		tests_validity = tests_validity || only_validity;
		tests_values = tests_values || !only_validity;
		compares_int128 = compares_int128 || (has_root && SljitExpressionComparesInt128(*filter.expression->root));
		// A filter of several columns is not one storage tests by itself. Of a string column, compressed storage tests
		// the dictionary's entries or the compressed strings. An uncompressed one costs more to read than any other
		// column: only an ungrouped aggregate gains more from the filter in its loop
		if (filter.scan_columns.size() == 1 && SljitSourceFilterReadsString(filter, contract)) {
			if (contract.CompressesColumn(filter.scan_columns[0]) || (!ungrouped && !only_validity)) {
				return true;
			}
			matches_pattern =
			    matches_pattern || (has_root && SljitExpressionMatchesStringPattern(*filter.expression->root));
		}
	}
	// a pattern keeps few rows, for which alone storage then reads the other filtered columns
	if (matches_pattern && std::any_of(filtered_columns.begin(), filtered_columns.end(),
	                                   [&](idx_t column) { return column != filtered_columns[0]; })) {
		return true;
	}
	// no packed loop compares 128-bit values, so such a row costs as much generated as in storage
	return !perfect_hash && (compares_int128 || (tests_validity && !tests_values));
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
                                                       SljitSourceFilterSite filter_site,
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
	auto storage_tests_filters = [&]() {
		switch (filter_site) {
		case SljitSourceFilterSite::GENERATED:
			return false;
		case SljitSourceFilterSite::STORAGE:
			return true;
		default:
			return SljitPreferStorageFilters(node, table_scan_contract, sink_kind);
		}
	};
	if (table_scan_contract.dynamic_filters && table_scan_contract.filter_pushdown) {
		if (generated_filters_ready) {
			const bool storage_sensitive = storage_tests_filters();
			if (storage_sensitive || (filter_site != SljitSourceFilterSite::GENERATED &&
			                          SljitStorageOrdersJoinFilters(node, table_scan_contract))) {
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
	if (generated_filters_ready && table_scan_contract.filter_pushdown && storage_tests_filters()) {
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
                                        SljitSourceFilterSite filter_site, optional_ptr<ClientContext> context,
                                        bool render_diagnostics) {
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
		return PlanSljitSourceContractNode(node, render_diagnostics, sink_kind, filter_site, context);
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
