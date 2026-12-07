//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_native_predicate_simd_plan.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_native_types.hpp"
#include "sljit_typed_expression_simd_codegen.hpp"

namespace duckdb {

// A semantics-preserving split of a native AND predicate. The leading typed
// children execute as a packed mask; rows that survive continue through the
// specialized native residual. Keeping a prefix (rather than collecting
// arbitrary supported children) preserves the original evaluation order.
struct SljitNativePredicatePartialSimdPlan {
	bool supported = false;
	unique_ptr<ExecutionExpressionIR> packed_prefix;
	unique_ptr<SljitNativePredicate> residual;
	SljitTypedExpressionTreeSimdPlan simd;
	//! The one source the residual reads, when it reads one: a chunk that brings that source as a dictionary vector
	//! evaluates the residual once per dictionary entry instead of once per row
	idx_t residual_dictionary_source = DConstants::INVALID_INDEX;

	bool HasResidualDictionary() const {
		return residual_dictionary_source != DConstants::INVALID_INDEX;
	}
};

//! The registers the packed loop and the residual pass keep: the count of rows appended, and, for a residual that
//! reads one dictionary source, its pass table and the source's dictionary selection. The packed loop calls no helper:
//! it holds its compaction tables in the scratch register SLJIT_PREDICATE_COMPACT_TABLES
struct SljitPredicatePartialSimdRegisters {
	sljit_s32 match_count = 0;
	sljit_s32 pass_table = 0;
	sljit_s32 dictionary_selection = 0;
};
static constexpr sljit_s32 SLJIT_PREDICATE_COMPACT_TABLES = SLJIT_R5;

//! The packed loop's registers, saved registers past the predicate kernel's (its residual rows may call helpers), and
//! the saved register count the kernel enters with; false when the target has none to spare
bool TryPlanSljitPredicatePartialSimdRegisters(bool dictionary_residual, SljitPredicatePartialSimdRegisters &registers,
                                               sljit_s32 &saved_register_count);

SljitNativePredicatePartialSimdPlan TryPlanSljitNativePredicatePartialSimd(const ExecutionExpressionIR &root,
                                                                           const vector<bool> &source_not_null);

struct SljitNativeRegionExpressionPlan;
//! Whether a filter is a predicate the predicate kernel runs behind a packed prefix: its AND discards rows a lane group
//! at a time before it reads any row alone, and a source filter so leaves the scan's other columns unread for the rows
//! it rejects
bool SljitPredicateFilterHasPackedPrefix(const SljitNativeRegionExpressionPlan &filter);

} // namespace duckdb
