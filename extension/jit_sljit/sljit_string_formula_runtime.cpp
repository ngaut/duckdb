//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_string_formula_runtime.cpp
//
//
//===----------------------------------------------------------------------===//

#include "sljit_string_formula_runtime.hpp"

#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector/unified_vector_format.hpp"

namespace duckdb {

idx_t SljitSelectStringFormula(const SljitStringMatchFormula &formula, Vector &source, idx_t source_size,
                               const SelectionVector *rows, idx_t count, SelectionVector &result,
                               SljitStringMatchFormulaCache &cache) {
	auto result_data = result.data();
	idx_t selected = 0;
	if (source.GetVectorType() == VectorType::DICTIONARY_VECTOR &&
	    DictionaryVector::Child(source).GetVectorType() == VectorType::FLAT_VECTOR) {
		auto entries = const_data_ptr_cast(FlatVector::GetData<string_t>(DictionaryVector::Child(source)));
		if (auto pass = SljitStringMatchFormulaPassTable(source, entries, formula, count, cache)) {
			// a row's slot is written before the next row is read: the rows may be the result's own
			auto &entry_sel = DictionaryVector::SelVector(source);
			for (idx_t row_idx = 0; row_idx < count; row_idx++) {
				const auto row = rows ? rows->get_index(row_idx) : row_idx;
				result_data[selected] = UnsafeNumericCast<sel_t>(row);
				selected += pass[entry_sel.get_index(row)];
			}
			return selected;
		}
	}
	UnifiedVectorFormat format;
	source.ToUnifiedFormat(source_size, format);
	auto strings = UnifiedVectorFormat::GetData<string_t>(format);
	// a formula of one test, or NOT of one, tests each valid row directly: a NULL string keeps no row either way
	const auto &test = formula.nodes.back();
	const bool single_test =
	    formula.nodes.size() == 1 ||
	    (formula.nodes.size() == 2 && formula.nodes[0].kind == SljitStringMatchFormula::NodeKind::NOT);
	if (single_test && test.kind != SljitStringMatchFormula::NodeKind::MATCH) {
		const bool keep = formula.nodes.size() == 1;
		for (idx_t row_idx = 0; row_idx < count; row_idx++) {
			const auto row = rows ? rows->get_index(row_idx) : row_idx;
			const auto entry = format.sel->get_index(row);
			if (format.validity.RowIsValid(entry) && formula.TestPasses(test, strings[entry]) == keep) {
				result_data[selected++] = UnsafeNumericCast<sel_t>(row);
			}
		}
		return selected;
	}
	for (idx_t row_idx = 0; row_idx < count; row_idx++) {
		const auto row = rows ? rows->get_index(row_idx) : row_idx;
		const auto entry = format.sel->get_index(row);
		if (formula.Passes(strings[entry], format.validity.RowIsValid(entry))) {
			result_data[selected++] = UnsafeNumericCast<sel_t>(row);
		}
	}
	return selected;
}

void SljitEvaluateStringFormula(const SljitStringMatchFormula &formula, Vector &source, idx_t count, bool *result_data,
                                ValidityMask &result_validity) {
	UnifiedVectorFormat format;
	source.ToUnifiedFormat(count, format);
	auto strings = UnifiedVectorFormat::GetData<string_t>(format);
	for (idx_t row = 0; row < count; row++) {
		const auto entry = format.sel->get_index(row);
		const auto truth = formula.Truth(strings[entry], format.validity.RowIsValid(entry));
		result_data[row] = truth == SljitStringMatchTruth::TRUE_VALUE;
		if (truth == SljitStringMatchTruth::NULL_VALUE) {
			result_validity.SetInvalid(row);
		}
	}
}

} // namespace duckdb
