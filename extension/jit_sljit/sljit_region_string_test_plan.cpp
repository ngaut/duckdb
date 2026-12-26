//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_region_string_test_plan.cpp
//
//
//===----------------------------------------------------------------------===//

#include "sljit_region_plan_internal.hpp"

#include "sljit_fsst_string_matcher.hpp"

#include "duckdb/planner/table_filter_state.hpp"

namespace duckdb {

static void SetSljitExpressionReferences(ExecutionExpressionIR &expression, idx_t column) {
	if (expression.kind == ExecutionExpressionIRKind::REFERENCE) {
		expression.ref_index = column;
	}
	for (auto side : {expression.left.get(), expression.right.get(), expression.else_node.get()}) {
		if (side) {
			SetSljitExpressionReferences(*side, column);
		}
	}
	for (auto &child : expression.children) {
		if (child) {
			SetSljitExpressionReferences(*child, column);
		}
	}
}

namespace {

//! Finds the scan columns only tests read, and their tests
class SljitStringTestReads {
public:
	explicit SljitStringTestReads(idx_t scan_column_count) : column_reads(scan_column_count) {
	}

	//! columns: the scan column behind each input of the expression, INVALID_INDEX for a computed one
	void Read(const ExecutionExpressionIR &expression, const vector<idx_t> &columns) {
		SljitStringMatchFormula formula;
		if (TryReadSljitStringMatchFormula(expression, formula)) {
			const auto column = columns[formula.source_index];
			if (column != DConstants::INVALID_INDEX) {
				AddTest(expression, std::move(formula), column);
			}
			return;
		}
		if (expression.kind == ExecutionExpressionIRKind::REFERENCE) {
			ReadValues(columns[expression.ref_index]);
		}
		for (auto side : {expression.left.get(), expression.right.get(), expression.else_node.get()}) {
			if (side) {
				Read(*side, columns);
			}
		}
		for (auto &child : expression.children) {
			if (child) {
				Read(*child, columns);
			}
		}
	}

	void ReadValues(idx_t column) {
		if (column != DConstants::INVALID_INDEX) {
			column_reads[column].values_read = true;
		}
	}

	void ReadValues(const vector<idx_t> &columns) {
		for (auto column : columns) {
			ReadValues(column);
		}
	}

	vector<SljitNativeStringTestPlan> Finish() {
		vector<SljitNativeStringTestPlan> result;
		for (idx_t column = 0; column < column_reads.size(); column++) {
			auto &reads = column_reads[column];
			if (reads.values_read || reads.formulas.empty()) {
				continue;
			}
			SljitNativeStringTestPlan plan;
			plan.scan_column = column;
			plan.formulas = std::move(reads.formulas);
			result.push_back(std::move(plan));
		}
		return result;
	}

private:
	struct ColumnReads {
		//! Whether anything but the tests reads the column
		bool values_read = false;
		//! The different tests, reading the scan column
		vector<unique_ptr<ExecutionExpressionIR>> tests;
		vector<SljitStringMatchFormula> formulas;
	};

	void AddTest(const ExecutionExpressionIR &expression, SljitStringMatchFormula formula, idx_t column) {
		auto &reads = column_reads[column];
		if (reads.values_read) {
			return;
		}
		auto test = expression.Copy();
		SetSljitExpressionReferences(*test, column);
		for (auto &other : reads.tests) {
			if (ExecutionExpressionIREquals(*other, *test)) {
				return;
			}
		}
		if (reads.tests.size() == ColumnStringTests::MAX_TESTS || !SljitStringPatternAutomatonSupports(formula)) {
			reads.values_read = true;
			return;
		}
		reads.tests.push_back(std::move(test));
		reads.formulas.push_back(std::move(formula));
	}

	vector<ColumnReads> column_reads;
};

} // namespace

static bool SljitSinkIsAggregate(ExecutionRegionSinkKind kind) {
	return kind == ExecutionRegionSinkKind::HASH_AGGREGATE_UPDATE ||
	       kind == ExecutionRegionSinkKind::PERFECT_HASH_AGGREGATE_UPDATE ||
	       kind == ExecutionRegionSinkKind::UNGROUPED_AGGREGATE_UPDATE;
}

//! Reads the columns an aggregate consumes; false when its contract does not tell them all
static bool TryReadSljitAggregateColumns(const ExecutionRegionAggregateSinkInfo &aggregate,
                                         const vector<idx_t> &columns, SljitStringTestReads &reads) {
	for (auto &group : aggregate.groups) {
		if (!group.expression_ready) {
			return false;
		}
		reads.Read(*group.expression.root, columns);
	}
	for (auto &input : aggregate.aggregates) {
		if (!input.payload_expressions_ready || input.has_order_bys) {
			return false;
		}
		for (auto &child : input.child_expressions) {
			reads.Read(*child.root, columns);
		}
	}
	return true;
}

vector<SljitNativeStringTestPlan> PlanSljitRegionStringTests(const ExecutionRegionIR &region_ir) {
	if (region_ir.nodes.empty() || !region_ir.nodes[0].source) {
		return {};
	}
	auto &source = *region_ir.nodes[0].source;
	auto &contract = source.table_scan_contract;
	if (!contract.present || !contract.CompressesAnyColumn()) {
		return {};
	}
	auto &scan_types = contract.source_contract_input_types;
	if (std::find(scan_types.begin(), scan_types.end(), LogicalType::VARCHAR) == scan_types.end()) {
		return {};
	}
	auto columns = contract.source_contract_output_projection_map;
	SljitStringTestReads reads(scan_types.size());
	for (idx_t column = 0; column < scan_types.size(); column++) {
		// the scan returns a column that repeats its values as a storage dictionary, which generated code tests once
		// per entry
		if (!contract.CompressesColumn(column) || SljitSourceStringColumnRepeats(contract, column)) {
			reads.ReadValues(column);
		}
	}
	for (auto &filter : source.filters) {
		if (SljitSourceFilterIsConstantTrue(filter)) {
			continue;
		}
		if (filter.scan_columns.size() == 1 || !filter.expression || !filter.expression->root) {
			// the scan may filter the strings itself
			reads.ReadValues(filter.scan_columns);
			continue;
		}
		reads.Read(*filter.expression->root, filter.scan_columns);
	}
	for (idx_t node_idx = 1; node_idx < region_ir.nodes.size(); node_idx++) {
		auto &node = region_ir.nodes[node_idx];
		if (node.kind == ExecutionRegionNodeKind::FILTER && node.filter && node.filter->root) {
			reads.Read(*node.filter->root, columns);
			continue;
		}
		if (node.kind == ExecutionRegionNodeKind::PROJECTION && node.ExpressionsLowered()) {
			vector<idx_t> outputs;
			for (auto &projection : node.projections) {
				if (projection->root->kind == ExecutionExpressionIRKind::REFERENCE) {
					outputs.push_back(columns[projection->root->ref_index]);
				} else {
					reads.Read(*projection->root, columns);
					outputs.push_back(DConstants::INVALID_INDEX);
				}
			}
			columns = std::move(outputs);
			continue;
		}
		if (node.sink && SljitSinkIsAggregate(node.sink->Kind()) &&
		    TryReadSljitAggregateColumns(node.sink->Aggregate(), columns, reads)) {
			columns.clear();
		}
		break;
	}
	// what is behind an operator that does not tell its reads may read every column
	reads.ReadValues(columns);
	return reads.Finish();
}

} // namespace duckdb
