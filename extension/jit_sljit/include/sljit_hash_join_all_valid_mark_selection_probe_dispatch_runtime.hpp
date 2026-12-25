//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_hash_join_all_valid_mark_selection_probe_dispatch_runtime.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_hash_join_all_valid_probe_facts.hpp"
#include "sljit_hash_join_all_valid_mark_selection_probe_executor_runtime.hpp"
#include "sljit_hash_join_all_valid_probe_matcher_runtime.hpp"

namespace duckdb {

static bool SljitHashJoinCanUseAllValidMarkSelectionProbe(const SljitNativeHashJoinProbePlan &plan,
                                                          const SljitNativeRegularHashJoinProbeInput &input,
                                                          bool selected,
                                                          SljitHashJoinMarkSelectionMode mark_selection_mode) {
	// a MARK join emits its matches, its non-matches or every row's mark; an ANTI join its non-matches
	const bool marks_rows = plan.output_mode == ExecutionHashJoinProbeOutputMode::MARK_PROBE;
	const bool emits_non_matches = plan.output_mode == ExecutionHashJoinProbeOutputMode::UNMATCHED_PROBE_ONLY &&
	                               mark_selection_mode == SljitHashJoinMarkSelectionMode::NON_MATCHES;
	if ((!marks_rows && !emits_non_matches) || plan.residual_predicate || input.source_validity ||
	    input.output_capacity < input.count || input.resume_row_pointer) {
		return false;
	}
	return selected ? input.source_sel && input.source_sel[0] : !input.source_sel;
}

static bool SljitHashJoinCanUseAllValidNoChainMarkSelectionProbe(const SljitNativeHashJoinProbePlan &plan,
                                                                 const SljitNativeRegularHashJoinProbeInput &input,
                                                                 bool selected,
                                                                 SljitHashJoinMarkSelectionMode mark_selection_mode) {
	return SljitHashJoinCanUseAllValidMarkSelectionProbe(plan, input, selected, mark_selection_mode) &&
	       !SljitHashJoinProbeLayoutChainsLongerThanOne(input.layout_kind);
}

static bool SljitHashJoinCanUseAllValidChainMarkSelectionProbe(const SljitNativeHashJoinProbePlan &plan,
                                                               const SljitNativeRegularHashJoinProbeInput &input,
                                                               bool selected, bool can_use_chain_input,
                                                               SljitHashJoinMarkSelectionMode mark_selection_mode) {
	return SljitHashJoinCanUseAllValidMarkSelectionProbe(plan, input, selected, mark_selection_mode) &&
	       can_use_chain_input;
}

template <class KEY_READER, bool SELECTED, bool CHAIN>
static void ExecuteAllValidSingleKeyMarkSelectionProbeForInput(const SljitNativeHashJoinProbePlan &plan,
                                                               SljitNativeRegularHashJoinProbeInput &input,
                                                               SljitHashJoinMarkSelectionMode mark_selection_mode) {
	SljitHashJoinSingleKeyMatcher<KEY_READER> matcher(plan, input);
	switch (mark_selection_mode) {
	case SljitHashJoinMarkSelectionMode::NONE:
		return ExecuteAllValidHashJoinEqualityMarkSelectionProbeWithMatcher<SELECTED, CHAIN,
		                                                                    SljitHashJoinMarkSelectionMode::NONE>(
		    plan, input, matcher);
	case SljitHashJoinMarkSelectionMode::MATCHES:
		return ExecuteAllValidHashJoinEqualityMarkSelectionProbeWithMatcher<SELECTED, CHAIN,
		                                                                    SljitHashJoinMarkSelectionMode::MATCHES>(
		    plan, input, matcher);
	case SljitHashJoinMarkSelectionMode::NON_MATCHES:
		return ExecuteAllValidHashJoinEqualityMarkSelectionProbeWithMatcher<
		    SELECTED, CHAIN, SljitHashJoinMarkSelectionMode::NON_MATCHES>(plan, input, matcher);
	}
}

template <bool SELECTED, bool CHAIN>
struct SljitAllValidSingleKeyMarkSelectionProbeDispatch {
	const SljitNativeHashJoinProbePlan &plan;
	SljitNativeRegularHashJoinProbeInput &input;
	SljitHashJoinMarkSelectionMode mark_selection_mode;

	template <class KEY_READER>
	void Execute() {
		ExecuteAllValidSingleKeyMarkSelectionProbeForInput<KEY_READER, SELECTED, CHAIN>(plan, input,
		                                                                                mark_selection_mode);
	}
};

template <bool SELECTED, bool CHAIN>
static bool TryExecuteAllValidSingleKeyMarkSelectionProbe(const SljitNativeHashJoinProbePlan &plan,
                                                          SljitNativeRegularHashJoinProbeInput &input,
                                                          const SljitAllValidHashJoinProbeFacts &facts,
                                                          SljitHashJoinMarkSelectionMode mark_selection_mode) {
	if constexpr (CHAIN) {
		if (!SljitHashJoinCanUseSingleKeyProbe(plan) ||
		    !SljitHashJoinCanUseAllValidChainMarkSelectionProbe(plan, input, SELECTED, facts.can_use_chain_input,
		                                                        mark_selection_mode)) {
			return false;
		}
	} else {
		if (!SljitHashJoinCanUseSingleKeyProbe(plan) ||
		    !SljitHashJoinCanUseAllValidNoChainMarkSelectionProbe(plan, input, SELECTED, mark_selection_mode)) {
			return false;
		}
	}
	SljitAllValidSingleKeyMarkSelectionProbeDispatch<SELECTED, CHAIN> dispatch {plan, input, mark_selection_mode};
	return SljitDispatchHashJoinSingleKeyReader(plan, input, dispatch);
}

} // namespace duckdb
