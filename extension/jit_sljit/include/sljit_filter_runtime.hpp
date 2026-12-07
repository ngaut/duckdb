//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_filter_runtime.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_native_runtime.hpp"
#include "sljit_region_executable.hpp"
#include "sljit_region_runtime_source.hpp"
#include "sljit_region_runtime_trace.hpp"
#include "sljit_string_formula_runtime.hpp"
#include "sljit_typed_expression_plan.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/vector/unified_vector_format.hpp"

#include <limits>
#include <type_traits>

namespace duckdb {

template <class ADAPTER_SCRATCH>
static idx_t SljitSelectExpression(const SljitExecutableRegionExpression &expression, DataChunk &input,
                                   SelectionVector &filter_selection, ADAPTER_SCRATCH &adapter_scratch,
                                   const SelectionVector *execute_sel, idx_t count,
                                   bool materialize_all_true_selection = true,
                                   optional_ptr<ExecutionRegionRuntime> runtime = nullptr) {
	auto &filter = expression.plan;
	if (filter.kind == SljitNativeRegionExpressionKind::STRING_FORMULA) {
		// the conjuncts the trees evaluate select first; each formula narrows the rows kept so far
		const SelectionVector *rows = execute_sel;
		idx_t selected_count = count;
		if (expression.select.Function()) {
			SljitNativeVectorInput native_input;
			adapter_scratch.PrepareExpressionTree(input, expression, native_input, execute_sel, count);
			native_input.execute_sel = execute_sel ? execute_sel->data() : nullptr;
			native_input.true_sel = filter_selection.data();
			native_input.count = count;
			SljitExecuteNativeFunction(expression.select.Function(), native_input);
			selected_count = native_input.selected_count;
			if (selected_count == count) {
				for (idx_t row_idx = 0; row_idx < count; row_idx++) {
					filter_selection.set_index(row_idx, execute_sel ? execute_sel->get_index(row_idx) : row_idx);
				}
			}
			rows = &filter_selection;
		}
		auto &formula_caches = adapter_scratch.string_formula_caches;
		formula_caches.resize(filter.string_formulas.size());
		for (idx_t formula_idx = 0; formula_idx < filter.string_formulas.size(); formula_idx++) {
			auto &formula = filter.string_formulas[formula_idx];
			auto &source = input.data[expression.InputColumn(formula.source_index)];
			selected_count = SljitSelectStringFormula(formula, source, input.size(), rows, selected_count,
			                                          filter_selection, formula_caches[formula_idx]);
			rows = &filter_selection;
		}
		if (runtime) {
			RecordSljitRegionGeneratedWork(*runtime, SljitNativeRegionOpKind::FILTER, count);
		}
		return selected_count;
	}
	if (filter.kind == SljitNativeRegionExpressionKind::TYPED_EXPRESSION_TREE) {
		if (!expression.select.Function()) {
			throw InternalException("SLJIT typed filter expression has no generated selector");
		}
		SljitNativeVectorInput native_input;
		adapter_scratch.PrepareExpressionTree(input, expression, native_input, execute_sel, count);
		native_input.execute_sel = execute_sel ? execute_sel->data() : nullptr;
		native_input.true_sel = filter_selection.data();
		native_input.false_sel = nullptr;
		native_input.selected_count = 0;
		native_input.count = count;
		SljitExecuteNativeFunction(expression.select.Function(), native_input);
		if (runtime) {
			RecordSljitRegionGeneratedWork(*runtime, SljitNativeRegionOpKind::FILTER, count);
		}
		// A generated selector may leave an all-true identity vector unwritten.
		// Ordinary filters represent that result by count alone; direct selector
		// consumers request concrete indices here without burdening every generated
		// lane group with a runtime mode branch.
		if (materialize_all_true_selection && native_input.selected_count == count) {
			for (idx_t row_idx = 0; row_idx < count; row_idx++) {
				filter_selection.set_index(row_idx, execute_sel ? execute_sel->get_index(row_idx) : row_idx);
			}
		}
		return native_input.selected_count;
	}
	throw InternalException("SLJIT filter expression has no generated selector");
}

template <class ADAPTER_SCRATCH>
static idx_t SljitSelectExpression(const SljitExecutableRegionExpression &expression, DataChunk &input,
                                   SelectionVector &filter_selection, ADAPTER_SCRATCH &adapter_scratch,
                                   bool materialize_all_true_selection = true) {
	return SljitSelectExpression(expression, input, filter_selection, adapter_scratch, nullptr, input.size(),
	                             materialize_all_true_selection);
}

template <class ADAPTER_SCRATCH>
static idx_t SljitSelectFilter(SljitExecutableRegionOp &op, DataChunk &input, SelectionVector &filter_selection,
                               ADAPTER_SCRATCH &adapter_scratch, const SelectionVector *execute_sel = nullptr,
                               idx_t count = DConstants::INVALID_INDEX,
                               optional_ptr<ExecutionRegionRuntime> runtime = nullptr) {
	// Every filter primitive represents selected_count == count as the unchanged
	// input view, so its selector need not write an all-true selection.
	if (count == DConstants::INVALID_INDEX) {
		count = input.size();
	}
	D_ASSERT(op.Filter());
	auto &filter = *op.Filter();
	return SljitSelectExpression(filter.expression, input, filter_selection, adapter_scratch, execute_sel, count, false,
	                             runtime);
}

} // namespace duckdb
