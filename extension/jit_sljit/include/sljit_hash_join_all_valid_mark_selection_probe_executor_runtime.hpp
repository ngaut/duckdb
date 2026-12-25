//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_hash_join_all_valid_mark_selection_probe_executor_runtime.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_hash_join_all_valid_probe_base_runtime.hpp"
#include "sljit_hash_join_all_valid_probe_consumer_runtime.hpp"

#include <chrono>

namespace duckdb {

//! A probe that decides each row by whether it has a match: it lists the rows' first matches as an inner join does, in
//! passes that branch on no row's outcome, and the consumer makes of the list what the join emits
template <bool SELECTED, bool USE_SALT, bool HAS_BLOOM, class MATCHER, class CONSUMER>
static void ExecuteAllValidHashJoinMarkProbe(SljitNativeRegularHashJoinProbeInput &input, const MATCHER &matcher,
                                             CONSUMER &consumer) {
	const auto matched = SljitHashJoinListFirstMatches<SELECTED, USE_SALT, HAS_BLOOM>(input, matcher, input.probe_rows,
	                                                                                  input.probe_pointers);
	consumer.EmitMatches(input.probe_rows, input.probe_pointers, matched);
	consumer.Finish();
}

template <bool SELECTED, class MATCHER, class CONSUMER>
static void ExecuteAllValidHashJoinMarkProbeForInput(SljitNativeRegularHashJoinProbeInput &input,
                                                     const MATCHER &matcher, CONSUMER &consumer) {
	if (SljitHashJoinProbeLayoutUsesSalt(input.layout_kind)) {
		if (input.bloom_filter_bits) {
			ExecuteAllValidHashJoinMarkProbe<SELECTED, true, true>(input, matcher, consumer);
		} else {
			ExecuteAllValidHashJoinMarkProbe<SELECTED, true, false>(input, matcher, consumer);
		}
	} else {
		if (input.bloom_filter_bits) {
			ExecuteAllValidHashJoinMarkProbe<SELECTED, false, true>(input, matcher, consumer);
		} else {
			ExecuteAllValidHashJoinMarkProbe<SELECTED, false, false>(input, matcher, consumer);
		}
	}
}

//! A direct table decides each row by one lookup, whatever its chains
template <bool SELECTED, bool BITMAP, bool MARK_BUILD_MATCH, class MATCHER, class CONSUMER>
static void SljitHashJoinDirectoryMarkProbe(SljitNativeRegularHashJoinProbeInput &input, const MATCHER &matcher,
                                            CONSUMER &consumer) {
	static_assert(!BITMAP || !MARK_BUILD_MATCH, "a bitmap finds no build row to mark");
	const SljitHashJoinDirectory directory(input);
	const auto key_sel = SELECTED ? input.source_sel[0] : nullptr;
	for (idx_t row_idx = input.input_offset; row_idx < input.count; row_idx++) {
		const auto source_idx = SELECTED ? key_sel[row_idx] : UnsafeNumericCast<sel_t>(row_idx);
		const auto found = directory.template Find<BITMAP>(matcher.Load(source_idx).key);
		if (MARK_BUILD_MATCH && found) {
			consumer.MarkBuildMatch(cast_uint64_to_pointer(found));
		}
		consumer.EmitOutcome(row_idx, found != 0);
	}
	consumer.Finish();
}

template <bool SELECTED, SljitHashJoinMarkSelectionMode MODE, bool MARK_BUILD_MATCH, class MATCHER>
static void ExecuteAllValidHashJoinEqualityMarkSelectionProbeWithMatcherMode(
    const SljitNativeHashJoinProbePlan &plan, SljitNativeRegularHashJoinProbeInput &input, MATCHER matcher) {
	SljitHashJoinMarkSelectionConsumer<MODE, MARK_BUILD_MATCH> consumer(input, plan);
	if constexpr (MATCHER::SINGLE_INTEGER_KEY) {
		if (input.lookup == ExecutionHashJoinLookup::ROWS) {
			return SljitHashJoinDirectoryMarkProbe<SELECTED, false, MARK_BUILD_MATCH>(input, matcher, consumer);
		}
		if (input.lookup == ExecutionHashJoinLookup::BITMAP) {
			if constexpr (MARK_BUILD_MATCH) {
				throw InternalException("SLJIT mark probe of a bitmap has no build row to mark");
			} else {
				return SljitHashJoinDirectoryMarkProbe<SELECTED, true, false>(input, matcher, consumer);
			}
		}
	}
	ExecuteAllValidHashJoinMarkProbeForInput<SELECTED>(input, matcher, consumer);
}

template <bool SELECTED, SljitHashJoinMarkSelectionMode MODE, class MATCHER>
static void ExecuteAllValidHashJoinEqualityMarkSelectionProbeWithMatcher(const SljitNativeHashJoinProbePlan &plan,
                                                                         SljitNativeRegularHashJoinProbeInput &input,
                                                                         MATCHER matcher) {
	if (plan.mark_build_match) {
		ExecuteAllValidHashJoinEqualityMarkSelectionProbeWithMatcherMode<SELECTED, MODE, true>(plan, input, matcher);
	} else {
		ExecuteAllValidHashJoinEqualityMarkSelectionProbeWithMatcherMode<SELECTED, MODE, false>(plan, input, matcher);
	}
}

} // namespace duckdb
