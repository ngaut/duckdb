//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_string_formula_runtime.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_string_match_results.hpp"
#include "sljit_typed_expression_plan.hpp"

#include "duckdb/common/types/selection_vector.hpp"
#include "duckdb/common/types/validity_mask.hpp"
#include "duckdb/common/types/vector.hpp"

namespace duckdb {

//! Narrows rows to those a formula keeps, in order: the count rows `rows` names (the first count rows when it is
//! nullptr) of a string vector of source_size rows, into result, which may be rows' own buffer. A source that brings a
//! small dictionary looks each row's entry up in the formula's results per entry; others decide row by row
idx_t SljitSelectStringFormula(const SljitStringMatchFormula &formula, Vector &source, idx_t source_size,
                               const SelectionVector *rows, idx_t count, SelectionVector &result,
                               SljitStringMatchFormulaCache &cache);
//! The formula's value at each of a string vector's count rows: TRUE or FALSE into result_data, NULL as an invalid
//! row of result_validity (which the caller starts valid)
void SljitEvaluateStringFormula(const SljitStringMatchFormula &formula, Vector &source, idx_t count, bool *result_data,
                                ValidityMask &result_validity);

} // namespace duckdb
