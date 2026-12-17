//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_hash_join_all_valid_probe_dispatch_runtime.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_hash_join_all_valid_mark_selection_probe_dispatch_runtime.hpp"
#include "sljit_hash_join_all_valid_probe_executor_runtime.hpp"
#include "sljit_hash_join_all_valid_probe_matcher_runtime.hpp"

namespace duckdb {

//! The width of a 32 or 64-bit integer key, or 0 for another key
static idx_t SljitHashJoinIntegerPairKeyWidth(const SljitNativeHashJoinProbeKeyPlan &key) {
	switch (key.key_kind) {
	case SljitNativeHashJoinKeyKind::INT32:
	case SljitNativeHashJoinKeyKind::UINT32:
		return sizeof(uint32_t);
	case SljitNativeHashJoinKeyKind::INT64:
	case SljitNativeHashJoinKeyKind::UINT64:
		return sizeof(uint64_t);
	default:
		return 0;
	}
}

static bool SljitHashJoinHasIntegerPairEqualityKeys(const SljitNativeHashJoinProbePlan &plan,
                                                    const SljitNativeRegularHashJoinProbeInput &input) {
	if (plan.keys.size() != 2 || plan.equality_key_count != 2 || input.source_key0_int64_to_int32) {
		return false;
	}
	for (auto &key : plan.keys) {
		if (!SljitHashJoinHasAllValidEqualityKey(key) || SljitHashJoinIntegerPairKeyWidth(key) == 0) {
			return false;
		}
	}
	return true;
}

template <class T0, class T1, bool SELECTED, bool CHAIN>
static void ExecuteAllValidIntegerPairProbe(const SljitNativeHashJoinProbePlan &plan,
                                            SljitNativeRegularHashJoinProbeInput &input) {
	SljitHashJoinIntegerPairMatcher<T0, T1> matcher(plan, input);
	ExecuteAllValidHashJoinProbeWithMatcher<SELECTED, CHAIN>(plan, input, matcher);
}

template <bool SELECTED, bool CHAIN>
static bool TryExecuteAllValidIntegerPairProbe(const SljitNativeHashJoinProbePlan &plan,
                                               SljitNativeRegularHashJoinProbeInput &input,
                                               bool can_use_equality_chain_input = false) {
	if (!SljitHashJoinHasIntegerPairEqualityKeys(plan, input)) {
		return false;
	}
	if constexpr (CHAIN) {
		if (!SljitHashJoinCanUseAllValidEqualityChainProbe(plan, input, SELECTED, can_use_equality_chain_input)) {
			return false;
		}
	} else {
		if (!SljitHashJoinCanUseAllValidNoChainProbe(plan, input, SELECTED)) {
			return false;
		}
	}
	const bool wide0 = SljitHashJoinIntegerPairKeyWidth(plan.keys[0]) == sizeof(uint64_t);
	const bool wide1 = SljitHashJoinIntegerPairKeyWidth(plan.keys[1]) == sizeof(uint64_t);
	if (wide0 && wide1) {
		ExecuteAllValidIntegerPairProbe<uint64_t, uint64_t, SELECTED, CHAIN>(plan, input);
	} else if (wide0) {
		ExecuteAllValidIntegerPairProbe<uint64_t, uint32_t, SELECTED, CHAIN>(plan, input);
	} else if (wide1) {
		ExecuteAllValidIntegerPairProbe<uint32_t, uint64_t, SELECTED, CHAIN>(plan, input);
	} else {
		ExecuteAllValidIntegerPairProbe<uint32_t, uint32_t, SELECTED, CHAIN>(plan, input);
	}
	return true;
}

template <class KEY_READER, bool SELECTED, bool CHAIN>
static void ExecuteAllValidSingleKeyProbeForInput(const SljitNativeHashJoinProbePlan &plan,
                                                  SljitNativeRegularHashJoinProbeInput &input) {
	SljitHashJoinSingleKeyMatcher<KEY_READER> matcher(plan, input);
	ExecuteAllValidHashJoinProbeWithMatcher<SELECTED, CHAIN>(plan, input, matcher);
}

//! A no-chain single-key probe whose INT64 keys narrow to the table's INT32 keys without a check
template <bool SELECTED>
static bool TryExecuteAllValidUncheckedInt64ToInt32SingleKeyNoChainProbe(const SljitNativeHashJoinProbePlan &plan,
                                                                         SljitNativeRegularHashJoinProbeInput &input) {
	if (!input.source_key0_int64_to_int32 || !input.source_key0_int64_to_int32_unchecked || plan.keys.size() != 1 ||
	    plan.keys[0].key_kind != SljitNativeHashJoinKeyKind::INT32 ||
	    !SljitHashJoinHasAllValidEqualityKey(plan.keys[0]) || plan.mark_build_match || plan.residual_predicate ||
	    !SljitHashJoinCanUseAllValidNoChainProbe(plan, input, SELECTED)) {
		return false;
	}
	ExecuteAllValidSingleKeyProbeForInput<SljitHashJoinInt64ToInt32KeyReader<true>, SELECTED, false>(plan, input);
	return true;
}

template <bool SELECTED, bool CHAIN>
struct SljitAllValidSingleKeyProbeDispatch {
	const SljitNativeHashJoinProbePlan &plan;
	SljitNativeRegularHashJoinProbeInput &input;

	template <class KEY_READER>
	void Execute() {
		ExecuteAllValidSingleKeyProbeForInput<KEY_READER, SELECTED, CHAIN>(plan, input);
	}
};

template <bool SELECTED, bool CHAIN>
static bool TryExecuteAllValidSingleKeyProbe(const SljitNativeHashJoinProbePlan &plan,
                                             SljitNativeRegularHashJoinProbeInput &input,
                                             bool can_use_equality_chain_input = false) {
	if constexpr (CHAIN) {
		if (!SljitHashJoinCanUseSingleKeyProbe(plan) || plan.mark_build_match ||
		    !SljitHashJoinCanUseAllValidEqualityChainProbe(plan, input, SELECTED, can_use_equality_chain_input)) {
			return false;
		}
	} else {
		if (!SljitHashJoinCanUseSingleKeyProbe(plan) ||
		    !SljitHashJoinCanUseAllValidNoChainProbe(plan, input, SELECTED)) {
			return false;
		}
	}
	SljitAllValidSingleKeyProbeDispatch<SELECTED, CHAIN> dispatch {plan, input};
	return SljitDispatchHashJoinSingleKeyReader(plan, input, dispatch);
}

template <class KEY_READER, bool SELECTED>
static void ListAllValidSingleKeyNoChainMatches(const SljitNativeHashJoinProbePlan &plan,
                                                SljitNativeRegularHashJoinProbeInput &input) {
	SljitHashJoinSingleKeyMatcher<KEY_READER> matcher(plan, input);
	SljitHashJoinMatchListConsumer consumer(input);
	ExecuteAllValidHashJoinNoChainProbeForInput<SELECTED>(input, matcher, consumer);
}

template <bool SELECTED>
struct SljitAllValidSingleKeyNoChainListDispatch {
	const SljitNativeHashJoinProbePlan &plan;
	SljitNativeRegularHashJoinProbeInput &input;

	template <class KEY_READER>
	void Execute() {
		ListAllValidSingleKeyNoChainMatches<KEY_READER, SELECTED>(plan, input);
	}
};

//! Lists a no-chain single-key probe's matches in the input's probe lists
template <bool SELECTED>
static bool TryListAllValidSingleKeyNoChainMatches(const SljitNativeHashJoinProbePlan &plan,
                                                   SljitNativeRegularHashJoinProbeInput &input) {
	if (!SljitHashJoinCanUseSingleKeyProbe(plan) || plan.mark_build_match ||
	    plan.output_mode != ExecutionHashJoinProbeOutputMode::MATCHED_PROBE_AND_BUILD || input.input_offset != 0 ||
	    !SljitHashJoinCanUseAllValidNoChainProbe(plan, input, SELECTED)) {
		return false;
	}
	SljitAllValidSingleKeyNoChainListDispatch<SELECTED> dispatch {plan, input};
	return SljitDispatchHashJoinSingleKeyReader(plan, input, dispatch);
}

} // namespace duckdb
