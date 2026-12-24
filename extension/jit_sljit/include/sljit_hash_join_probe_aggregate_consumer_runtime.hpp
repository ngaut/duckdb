//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_hash_join_probe_aggregate_consumer_runtime.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_direct_join_output_aggregate_api.hpp"
#include "sljit_hash_join_all_valid_probe_api.hpp"
#include "sljit_hash_join_consumer_result.hpp"
#include "sljit_hash_join_probe_execution_contract.hpp"
#include "sljit_hash_join_probe_executor_runtime.hpp"
#include "sljit_hash_join_probe_input_filter_runtime.hpp"
#include "sljit_hash_join_probe_ungrouped_aggregate_consumer_runtime.hpp"
#include "sljit_join_input_row_pointer_complementary_count_runtime.hpp"
#include "sljit_native_binding_runtime.hpp"
#include "sljit_region_runtime_trace.hpp"

#include "duckdb/common/vector/dictionary_vector.hpp"

namespace duckdb {

//! A dictionary group vector resolves each dictionary entry its rows reference to an accumulator group once, so a row
//! costs a dictionary-index load instead of a string transform and a group lookup. Every referenced entry is proven
//! convertible and fits the accumulator before any group is created: a declined vector leaves no state behind, and no
//! group is ever created without a row.
template <class GROUP_TYPE, bool PREDICATE_ALL_VALID, class FLUSH_ACCUMULATOR>
static bool SljitTryResolveDictionaryStringGroups(
    SljitTypedJoinInputComplementaryCountAccumulator<GROUP_TYPE, PREDICATE_ALL_VALID> &accumulator, Vector &group_input,
    const SelectionVector &match_selection, const ExecutionRowPointerGroupKeySource &group_source,
    FLUSH_ACCUMULATOR &flush_accumulator, idx_t count, std::array<uint16_t, STANDARD_VECTOR_SIZE> &entry_groups) {
	if (group_source.cast_kind != ExecutionRowPointerGroupKeyCastKind::STRING_COMPRESS ||
	    group_source.source_physical_type != PhysicalType::VARCHAR ||
	    group_input.GetVectorType() != VectorType::DICTIONARY_VECTOR || count > STANDARD_VECTOR_SIZE) {
		return false;
	}
	const auto dictionary_size = DictionaryVector::DictionarySize(group_input);
	if (!dictionary_size.IsValid() || dictionary_size.GetIndex() > STANDARD_VECTOR_SIZE) {
		return false;
	}
	auto &entry_selection = DictionaryVector::SelVector(group_input);
	UnifiedVectorFormat dictionary_format;
	DictionaryVector::Child(group_input).ToUnifiedFormat(dictionary_format);
	auto dictionary_data = UnifiedVectorFormat::GetData<string_t>(dictionary_format);

	static constexpr uint16_t UNREFERENCED = NumericLimits<uint16_t>::Maximum();
	static_assert(SLJIT_JOIN_INPUT_COMPLEMENTARY_ACCUMULATOR_MAX_GROUPS < UNREFERENCED,
	              "a dictionary entry's group index must fit its uint16_t slot");
	std::fill_n(entry_groups.begin(), dictionary_size.GetIndex(), UNREFERENCED);
	std::array<sel_t, STANDARD_VECTOR_SIZE> referenced_entries;
	idx_t referenced_count = 0;
	SljitSelectedInputGroupStringCompress<GROUP_TYPE> convert;
	for (idx_t match_idx = 0; match_idx < count; match_idx++) {
		const auto entry = entry_selection.get_index(match_selection.get_index(match_idx));
		if (entry_groups[entry] != UNREFERENCED) {
			continue;
		}
		const auto source_idx = dictionary_format.sel->get_index(entry);
		if (dictionary_format.validity.RowIsValid(source_idx) && !convert.CanConvert(dictionary_data[source_idx])) {
			return false;
		}
		entry_groups[entry] = 0;
		referenced_entries[referenced_count++] = UnsafeNumericCast<sel_t>(entry);
	}
	if (referenced_count > SLJIT_JOIN_INPUT_COMPLEMENTARY_ACCUMULATOR_MAX_GROUPS) {
		return false;
	}
	if (accumulator.Count() + referenced_count > SLJIT_JOIN_INPUT_COMPLEMENTARY_ACCUMULATOR_MAX_GROUPS &&
	    !flush_accumulator()) {
		throw InternalException("SLJIT direct probe consumer accumulator overflow flush failed");
	}
	for (idx_t referenced_idx = 0; referenced_idx < referenced_count; referenced_idx++) {
		const auto entry = referenced_entries[referenced_idx];
		const auto source_idx = dictionary_format.sel->get_index(entry);
		const bool valid = dictionary_format.validity.RowIsValid(source_idx);
		GROUP_TYPE key {};
		if (valid) {
			convert.ConvertPreflighted(dictionary_data[source_idx], key);
		}
		idx_t group_idx;
		bool created;
		if (!accumulator.groups.FindOrCreate(valid, key, group_idx, created)) {
			throw InternalException("SLJIT direct probe consumer accumulator full after reserving dictionary groups");
		}
		entry_groups[entry] = UnsafeNumericCast<uint16_t>(group_idx);
	}
	return true;
}

template <class FLUSH_ACCUMULATOR>
struct SljitComplementaryCountProbeConsumerGroupDispatch {
	SljitNativeRegularHashJoinProbeInput &input;
	SljitDirectJoinOutputAggregateStrategy &strategy;
	Vector &group_input;
	const ExecutionRowPointerGroupKeySource &group_source;
	const SljitComplementaryCountRowClass *classes;
	FLUSH_ACCUMULATOR &flush_accumulator;
	bool &used_dictionary_groups;

	template <class GROUP_TYPE>
	bool Execute() {
		auto &accumulator = SljitGetJoinInputComplementaryCountAccumulator<GROUP_TYPE>(strategy);
		std::array<uint16_t, STANDARD_VECTOR_SIZE> entry_groups;
		if (SljitTryResolveDictionaryStringGroups(accumulator, group_input,
		                                          SelectionVector(input.probe_rows, input.selected_count), group_source,
		                                          flush_accumulator, input.selected_count, entry_groups)) {
			auto &entry_selection = DictionaryVector::SelVector(group_input);
			for (idx_t match_idx = 0; match_idx < input.selected_count; match_idx++) {
				accumulator.AddRow(entry_groups[entry_selection.get_index(input.probe_rows[match_idx])],
				                   classes[match_idx] != SljitComplementaryCountRowClass::NULL_VALUE,
				                   classes[match_idx] == SljitComplementaryCountRowClass::MATCHING);
			}
			used_dictionary_groups = true;
			return true;
		}
		auto consume_group_loader = [&](auto &&, auto &&preflight, auto &&preflighted_load_group, auto &&prepare,
		                                auto stage_prepared_keys) {
			if constexpr (decltype(stage_prepared_keys)::value) {
				if (!prepare(input.count, accumulator.prepared_group_keys.data(),
				             accumulator.prepared_group_validity.data())) {
					return false;
				}
				ConsumeRows(accumulator, [&](idx_t row_idx, GROUP_TYPE &key, bool &valid) {
					key = accumulator.prepared_group_keys[row_idx];
					valid = accumulator.prepared_group_validity[row_idx] != 0;
					return true;
				});
				return true;
			}
			if (!preflight(input.count)) {
				return false;
			}
			ConsumeRows(accumulator, preflighted_load_group);
			return true;
		};
		return SljitDispatchSelectedInputVectorGroupKey<GROUP_TYPE>(
		    group_input, *FlatVector::IncrementalSelectionVector(), group_source, input.source_key0_int64_to_int32,
		    consume_group_loader);
	}

private:
	template <class GROUP_TYPE, class LOAD_GROUP>
	void ConsumeRows(SljitTypedJoinInputComplementaryCountAccumulator<GROUP_TYPE> &accumulator,
	                 LOAD_GROUP &&load_group) {
		for (idx_t match_idx = 0; match_idx < input.selected_count; match_idx++) {
			GROUP_TYPE key {};
			bool group_is_valid;
			if (!load_group(input.probe_rows[match_idx], key, group_is_valid)) {
				throw InternalException(
				    "SLJIT direct probe consumer group transform failed after successful preflight");
			}
			const bool predicate_is_valid = classes[match_idx] != SljitComplementaryCountRowClass::NULL_VALUE;
			const bool predicate_matches = classes[match_idx] == SljitComplementaryCountRowClass::MATCHING;
			if (!accumulator.Accumulate(group_is_valid, key, predicate_is_valid, predicate_matches)) {
				if (!flush_accumulator()) {
					throw InternalException("SLJIT direct probe consumer accumulator overflow flush failed");
				}
				if (!accumulator.Accumulate(group_is_valid, key, predicate_is_valid, predicate_matches)) {
					throw InternalException("SLJIT direct probe consumer accumulator remained full after flush");
				}
			}
		}
	}
};

template <class FLUSH_ACCUMULATOR>
static bool SljitTryExecuteComplementaryCountProbeConsumer(
    bool selected, const SljitNativeHashJoinProbePlan &plan, SljitNativeRegularHashJoinProbeInput &input,
    SljitDirectJoinOutputAggregateStrategy &strategy, Vector &group_input,
    const ExecutionRowPointerGroupKeySource &group_source, const SljitComplementaryCountRHSField &predicate_field,
    const SljitStringSetComplementaryCountDescriptor &classification, FLUSH_ACCUMULATOR &flush_accumulator,
    bool &used_dictionary_groups) {
	if (!SljitTryListAllValidSingleKeyNoChainMatches(selected, plan, input)) {
		return false;
	}
	D_ASSERT(input.selected_count <= STANDARD_VECTOR_SIZE);
	std::array<SljitComplementaryCountRowClass, STANDARD_VECTOR_SIZE> classes;
	SljitClassifyComplementaryCountRows(predicate_field, classification, input.probe_pointers, input.selected_count,
	                                    classes.data());
	SljitComplementaryCountProbeConsumerGroupDispatch<FLUSH_ACCUMULATOR> dispatch {
	    input, strategy, group_input, group_source, classes.data(), flush_accumulator, used_dictionary_groups};
	return SljitDispatchPreaggregatedInputVectorGroupTargetType(group_source.target_physical_type, dispatch);
}

struct SljitPerfectHashDictionaryComplementaryCountRHSMatcher {
	SljitPerfectHashDictionaryComplementaryCountRHSMatcher(
	    Vector &dictionary, const SljitComplementaryCountRHSField &field_p,
	    const SljitStringSetComplementaryCountDescriptor &classification_p)
	    : field(field_p), classification(classification_p) {
		D_ASSERT(dictionary.GetVectorType() == VectorType::FLAT_VECTOR);
		data = FlatVector::GetData(dictionary);
		validity = &FlatVector::Validity(dictionary);
		all_valid = validity->CannotHaveNull();
	}

	bool AllValid() const {
		return all_valid;
	}

	bool Match(sel_t build_idx, bool &valid) const {
		const auto dictionary_idx = NumericCast<idx_t>(build_idx);
		valid = all_valid || validity->RowIsValid(dictionary_idx);
		if (!valid) {
			return false;
		}
		return MatchKnownValid(dictionary_idx);
	}

	bool MatchAllValid(sel_t build_idx) const {
		D_ASSERT(all_valid);
		return MatchKnownValid(NumericCast<idx_t>(build_idx));
	}

private:
	bool MatchKnownValid(idx_t dictionary_idx) const {
		const auto value_size = field.compressed_size != 0 ? field.compressed_size : sizeof(string_t);
		return SljitComplementaryCountValueMatches(data + dictionary_idx * value_size, field, classification);
	}

public:
	const SljitComplementaryCountRHSField &field;
	const SljitStringSetComplementaryCountDescriptor &classification;
	const_data_ptr_t data = nullptr;
	optional_ptr<const ValidityMask> validity;
	bool all_valid = false;
};

//! A compressed RHS has one immutable physical storage width for the lifetime
//! of the vector. Bind that width and its constants before entering the direct
//! consumer so its hot loop only loads and compares the physical value.
template <class STORAGE>
struct SljitPerfectHashAllValidCompressedRHSMatcher {
	SljitPerfectHashAllValidCompressedRHSMatcher(Vector &dictionary, const SljitComplementaryCountRHSField &field) {
		D_ASSERT(dictionary.GetVectorType() == VectorType::FLAT_VECTOR);
		D_ASSERT(field.compressed_size == sizeof(STORAGE));
		D_ASSERT(FlatVector::Validity(dictionary).CannotHaveNull());
		data = FlatVector::GetData<STORAGE>(dictionary);
		first = Load<STORAGE>(field.compressed_constants[0].data());
		second = Load<STORAGE>(field.compressed_constants[1].data());
	}

	bool AllValid() const {
		return true;
	}

	bool Match(sel_t build_idx, bool &valid) const {
		valid = true;
		return MatchAllValid(build_idx);
	}

	bool MatchAllValid(sel_t build_idx) const {
		const auto value = data[NumericCast<idx_t>(build_idx)];
		return SljitPhysicalEquals(value, first) || SljitPhysicalEquals(value, second);
	}

	const STORAGE *data = nullptr;
	STORAGE first {};
	STORAGE second {};
};

using SljitPerfectHashAllValidByteRHSMatcher = SljitPerfectHashAllValidCompressedRHSMatcher<uint8_t>;
using SljitPerfectHashAllValidUhugeintRHSMatcher = SljitPerfectHashAllValidCompressedRHSMatcher<uhugeint_t>;

static uint8_t SljitPerfectHashPredicateClassificationCode(bool valid, bool matches) {
	return static_cast<uint8_t>(valid ? (matches ? SljitPerfectHashPredicateClassification::MATCHING
	                                             : SljitPerfectHashPredicateClassification::NON_MATCHING)
	                                  : SljitPerfectHashPredicateClassification::NULL_VALUE);
}

static bool SljitPerfectHashPredicateNeedsDictionaryClassification(const SljitComplementaryCountRHSField &field) {
	// The shared cache activates only after direct probe volume covers this RHS
	// dictionary. At that point a byte classification replaces every remaining
	// uncompressed string fetch and equality check, including the packed inline
	// case. Compressed fields are already narrower than the classifier value.
	return field.compressed_size == 0;
}

struct SljitSharedPerfectHashDictionaryComplementaryCountRHSMatcher {
	explicit SljitSharedPerfectHashDictionaryComplementaryCountRHSMatcher(
	    const SljitPerfectHashPredicateClassificationArtifact &artifact_p)
	    : artifact(artifact_p) {
	}

	bool AllValid() const {
		return artifact.all_valid;
	}

	bool Match(sel_t build_idx, bool &valid) const {
		const auto classification = artifact.classifications[NumericCast<idx_t>(build_idx)];
		valid = classification != static_cast<uint8_t>(SljitPerfectHashPredicateClassification::NULL_VALUE);
		return classification == static_cast<uint8_t>(SljitPerfectHashPredicateClassification::MATCHING);
	}

	bool MatchAllValid(sel_t build_idx) const {
		D_ASSERT(AllValid());
		return artifact.classifications[NumericCast<idx_t>(build_idx)] ==
		       static_cast<uint8_t>(SljitPerfectHashPredicateClassification::MATCHING);
	}

	const SljitPerfectHashPredicateClassificationArtifact &artifact;
};

template <class GROUP_TYPE, bool PREDICATE_ALL_VALID, class LOAD_GROUP, class PREDICATE_MATCHER,
          class FLUSH_ACCUMULATOR>
struct SljitPerfectHashComplementaryCountProbeConsumer {
	SljitPerfectHashComplementaryCountProbeConsumer(
	    SljitTypedJoinInputComplementaryCountAccumulator<GROUP_TYPE, PREDICATE_ALL_VALID> &accumulator_p,
	    LOAD_GROUP &load_group_p, const SelectionVector &build_selection_p, PREDICATE_MATCHER &predicate_matcher_p,
	    FLUSH_ACCUMULATOR &flush_accumulator_p)
	    : accumulator(accumulator_p), load_group(load_group_p), build_selection(build_selection_p),
	      predicate_matcher(predicate_matcher_p), flush_accumulator(flush_accumulator_p) {
	}

	bool Consume(idx_t count) {
		if constexpr (PREDICATE_ALL_VALID) {
			if (ConsumeOneOrTwoKnownGroups(count)) {
				return true;
			}
		}
		for (idx_t match_idx = 0; match_idx < count; match_idx++) {
			ConsumeOne(match_idx);
		}
		return false;
	}

private:
	bool ConsumeOneOrTwoKnownGroups(idx_t count) {
		if (!accumulator.HasOneOrTwoGroups()) {
			return false;
		}
		const auto group_count = accumulator.Count();
		D_ASSERT(group_count <= 2);
		int64_t matching_counts[2] = {0, 0};
		int64_t non_matching_counts[2] = {0, 0};
		auto commit = [&]() {
			for (idx_t group_idx = 0; group_idx < group_count; group_idx++) {
				accumulator.AddAllValidKnownGroup(group_idx, matching_counts[group_idx],
				                                  non_matching_counts[group_idx]);
			}
		};
		for (idx_t match_idx = 0; match_idx < count; match_idx++) {
			GROUP_TYPE key {};
			bool group_is_valid;
			if (!load_group(match_idx, key, group_is_valid)) {
				throw InternalException("SLJIT direct perfect probe group transform failed after successful preflight");
			}
			idx_t group_idx;
			if (accumulator.MatchesKnownGroup(0, group_is_valid, key)) {
				group_idx = 0;
			} else if (group_count == 2 && accumulator.MatchesKnownGroup(1, group_is_valid, key)) {
				group_idx = 1;
			} else {
				commit();
				for (idx_t remainder_idx = match_idx; remainder_idx < count; remainder_idx++) {
					ConsumeOne(remainder_idx);
				}
				return true;
			}
			const auto build_idx = build_selection.get_index(match_idx);
			if (predicate_matcher.MatchAllValid(build_idx)) {
				matching_counts[group_idx]++;
			} else {
				non_matching_counts[group_idx]++;
			}
		}
		commit();
		return true;
	}

	inline void ConsumeOne(idx_t match_idx) {
		GROUP_TYPE key {};
		bool group_is_valid;
		if (!load_group(match_idx, key, group_is_valid)) {
			throw InternalException("SLJIT direct perfect probe group transform failed after successful preflight");
		}
		const auto build_idx = build_selection.get_index(match_idx);
		bool predicate_matches;
		bool accumulated;
		if constexpr (PREDICATE_ALL_VALID) {
			predicate_matches = predicate_matcher.MatchAllValid(build_idx);
			accumulated = accumulator.Accumulate(group_is_valid, key, true, predicate_matches);
		} else {
			bool predicate_is_valid;
			predicate_matches = predicate_matcher.Match(build_idx, predicate_is_valid);
			accumulated = accumulator.Accumulate(group_is_valid, key, predicate_is_valid, predicate_matches);
		}
		if (!accumulated) {
			if (!flush_accumulator()) {
				throw InternalException("SLJIT direct perfect probe accumulator overflow flush failed");
			}
			if constexpr (PREDICATE_ALL_VALID) {
				accumulated = accumulator.Accumulate(group_is_valid, key, true, predicate_matches);
			} else {
				bool predicate_is_valid;
				predicate_matches = predicate_matcher.Match(build_idx, predicate_is_valid);
				accumulated = accumulator.Accumulate(group_is_valid, key, predicate_is_valid, predicate_matches);
			}
			if (!accumulated) {
				throw InternalException("SLJIT direct perfect probe accumulator remained full after flush");
			}
		}
	}

	SljitTypedJoinInputComplementaryCountAccumulator<GROUP_TYPE, PREDICATE_ALL_VALID> &accumulator;
	LOAD_GROUP &load_group;
	const SelectionVector &build_selection;
	PREDICATE_MATCHER &predicate_matcher;
	FLUSH_ACCUMULATOR &flush_accumulator;
};

template <class GROUP_TYPE, class PREDICATE_MATCHER>
static bool SljitTryExecutePerfectHashInlineStringKnownGroupConsumer(
    SljitDirectJoinOutputAggregateStrategy &strategy, Vector &group_input, const SelectionVector &match_selection,
    const SelectionVector &build_selection, const ExecutionRowPointerGroupKeySource &group_source,
    PREDICATE_MATCHER &predicate_matcher, idx_t count, bool &used_identity_selection) {
	if (group_source.cast_kind != ExecutionRowPointerGroupKeyCastKind::STRING_COMPRESS ||
	    group_source.source_physical_type != PhysicalType::VARCHAR ||
	    group_input.GetType().id() != LogicalTypeId::VARCHAR) {
		return false;
	}
	auto &accumulator = SljitGetJoinInputComplementaryCountAccumulator<GROUP_TYPE, true>(strategy);
	if (!accumulator.HasOneOrTwoGroups()) {
		return false;
	}
	const auto group_count = accumulator.Count();
	D_ASSERT(group_count <= 2);
	std::array<SljitInlineStringStorageSignature, 2> group_signatures {};
	std::array<bool, 2> group_validity {};
	for (idx_t group_idx = 0; group_idx < group_count; group_idx++) {
		group_validity[group_idx] = accumulator.groups.IsValid(group_idx);
		if (group_validity[group_idx] &&
		    !SljitTryInlineStringStorageSignature(accumulator.groups.Key(group_idx), group_signatures[group_idx])) {
			return false;
		}
	}

	UnifiedVectorFormat group_format;
	group_input.ToUnifiedFormat(group_format);
	auto group_data = UnifiedVectorFormat::GetData<string_t>(group_format);
	// A compact probe result and a flat all-valid group vector share the same
	// ordinal space. Keep that normal case contiguous instead of reapplying two
	// identity selections and a null-mask lookup to every row.
	if (&match_selection == FlatVector::IncrementalSelectionVector() &&
	    group_format.sel == FlatVector::IncrementalSelectionVector() && group_format.validity.CannotHaveNull()) {
		int64_t matching_counts[2] = {0, 0};
		int64_t non_matching_counts[2] = {0, 0};
		for (idx_t match_idx = 0; match_idx < count; match_idx++) {
			idx_t group_idx = DConstants::INVALID_INDEX;
			if (!SljitTryClassifyOneOrTwoInlineStringStorageSignatures(group_data[match_idx], true, group_validity,
			                                                           group_signatures, group_count, group_idx)) {
				return false;
			}
			const auto build_idx = build_selection.get_index(match_idx);
			if (predicate_matcher.MatchAllValid(build_idx)) {
				matching_counts[group_idx]++;
			} else {
				non_matching_counts[group_idx]++;
			}
		}
		for (idx_t group_idx = 0; group_idx < group_count; group_idx++) {
			accumulator.AddAllValidKnownGroup(group_idx, matching_counts[group_idx], non_matching_counts[group_idx]);
		}
		used_identity_selection = true;
		return true;
	}
	// These counters are local to the vector. An unseen key returns before the
	// commit below, so the generated predicate can run in the validation pass
	// without exposing any partial accumulator update or staging row-local keys.
	int64_t matching_counts[2] = {0, 0};
	int64_t non_matching_counts[2] = {0, 0};
	for (idx_t match_idx = 0; match_idx < count; match_idx++) {
		const auto source_idx = group_format.sel->get_index(match_selection.get_index(match_idx));
		idx_t group_idx = DConstants::INVALID_INDEX;
		if (!SljitTryClassifyOneOrTwoInlineStringStorageSignatures(
		        group_data[source_idx], group_format.validity.RowIsValid(source_idx), group_validity, group_signatures,
		        group_count, group_idx)) {
			return false;
		}
		const auto build_idx = build_selection.get_index(match_idx);
		if (predicate_matcher.MatchAllValid(build_idx)) {
			matching_counts[group_idx]++;
		} else {
			non_matching_counts[group_idx]++;
		}
	}
	for (idx_t group_idx = 0; group_idx < group_count; group_idx++) {
		accumulator.AddAllValidKnownGroup(group_idx, matching_counts[group_idx], non_matching_counts[group_idx]);
	}
	return true;
}

template <class GROUP_TYPE, class PREDICATE_MATCHER, class FLUSH_ACCUMULATOR>
static bool SljitTryExecutePerfectHashDictionaryStringGroupConsumer(
    SljitDirectJoinOutputAggregateStrategy &strategy, Vector &group_input, const SelectionVector &match_selection,
    const SelectionVector &build_selection, const ExecutionRowPointerGroupKeySource &group_source,
    PREDICATE_MATCHER &predicate_matcher, FLUSH_ACCUMULATOR &flush_accumulator, idx_t count) {
	auto &accumulator = SljitGetJoinInputComplementaryCountAccumulator<GROUP_TYPE, true>(strategy);
	std::array<uint16_t, STANDARD_VECTOR_SIZE> entry_groups;
	if (!SljitTryResolveDictionaryStringGroups(accumulator, group_input, match_selection, group_source,
	                                           flush_accumulator, count, entry_groups)) {
		return false;
	}
	auto &entry_selection = DictionaryVector::SelVector(group_input);
	for (idx_t match_idx = 0; match_idx < count; match_idx++) {
		const auto entry = entry_selection.get_index(match_selection.get_index(match_idx));
		accumulator.AddRow(entry_groups[entry], true,
		                   predicate_matcher.MatchAllValid(build_selection.get_index(match_idx)));
	}
	return true;
}

template <bool PREDICATE_ALL_VALID, class PREDICATE_MATCHER, class FLUSH_ACCUMULATOR>
struct SljitPerfectHashComplementaryCountProbeConsumerGroupDispatch {
	SljitDirectJoinOutputAggregateStrategy &strategy;
	Vector &group_input;
	const SelectionVector &match_selection;
	const SelectionVector &build_selection;
	const ExecutionRowPointerGroupKeySource &group_source;
	PREDICATE_MATCHER &predicate_matcher;
	idx_t count;
	bool source_key0_int64_to_int32_unchecked;
	FLUSH_ACCUMULATOR &flush_accumulator;
	bool &used_one_or_two_known_groups;
	bool &used_inline_string_known_groups;
	bool &used_inline_string_identity_selection;
	bool &used_dictionary_groups;

	template <class GROUP_TYPE>
	bool Execute() {
		if constexpr (PREDICATE_ALL_VALID && SljitInlineStringStorageSignatureSupported<GROUP_TYPE>::value) {
			if (SljitTryExecutePerfectHashInlineStringKnownGroupConsumer<GROUP_TYPE>(
			        strategy, group_input, match_selection, build_selection, group_source, predicate_matcher, count,
			        used_inline_string_identity_selection)) {
				used_one_or_two_known_groups = true;
				used_inline_string_known_groups = true;
				return true;
			}
		}
		// one or two inline groups compare their storage signatures directly; more groups resolve per dictionary entry
		if constexpr (PREDICATE_ALL_VALID) {
			if (SljitTryExecutePerfectHashDictionaryStringGroupConsumer<GROUP_TYPE>(
			        strategy, group_input, match_selection, build_selection, group_source, predicate_matcher,
			        flush_accumulator, count)) {
				used_dictionary_groups = true;
				return true;
			}
		}
		auto consume_group_loader = [&](auto &&, auto &&preflight, auto &&preflighted_load_group, auto &&prepare,
		                                auto stage_prepared_keys) {
			if constexpr (decltype(stage_prepared_keys)::value) {
				auto &accumulator =
				    SljitGetJoinInputComplementaryCountAccumulator<GROUP_TYPE, PREDICATE_ALL_VALID>(strategy);
				if (!prepare(count, accumulator.prepared_group_keys.data(),
				             accumulator.prepared_group_validity.data())) {
					return false;
				}
				auto prepared_load_group = [&](idx_t match_idx, GROUP_TYPE &key, bool &valid) {
					key = accumulator.prepared_group_keys[match_idx];
					valid = accumulator.prepared_group_validity[match_idx] != 0;
					return true;
				};
				SljitPerfectHashComplementaryCountProbeConsumer<GROUP_TYPE, PREDICATE_ALL_VALID,
				                                                decltype(prepared_load_group), PREDICATE_MATCHER,
				                                                FLUSH_ACCUMULATOR>
				    consumer(accumulator, prepared_load_group, build_selection, predicate_matcher, flush_accumulator);
				used_one_or_two_known_groups |= consumer.Consume(count);
				return true;
			}
			if (!preflight(count)) {
				return false;
			}
			auto &accumulator =
			    SljitGetJoinInputComplementaryCountAccumulator<GROUP_TYPE, PREDICATE_ALL_VALID>(strategy);
			SljitPerfectHashComplementaryCountProbeConsumer<
			    GROUP_TYPE, PREDICATE_ALL_VALID, decltype(preflighted_load_group), PREDICATE_MATCHER, FLUSH_ACCUMULATOR>
			    consumer(accumulator, preflighted_load_group, build_selection, predicate_matcher, flush_accumulator);
			used_one_or_two_known_groups |= consumer.Consume(count);
			return true;
		};
		return SljitDispatchSelectedInputVectorGroupKey<GROUP_TYPE>(
		    group_input, match_selection, group_source, source_key0_int64_to_int32_unchecked, consume_group_loader);
	}
};

template <bool PREDICATE_ALL_VALID, class PREDICATE_MATCHER, class FLUSH_ACCUMULATOR>
static bool SljitExecutePerfectHashComplementaryCountProbeConsumer(
    SljitDirectJoinOutputAggregateStrategy &strategy, Vector &group_input, const SelectionVector &match_selection,
    const SelectionVector &build_selection, const ExecutionRowPointerGroupKeySource &group_source,
    PREDICATE_MATCHER &predicate_matcher, idx_t count, bool source_key0_int64_to_int32_unchecked,
    FLUSH_ACCUMULATOR &flush_accumulator, bool &used_one_or_two_known_groups, bool &used_inline_string_known_groups,
    bool &used_inline_string_identity_selection, bool &used_dictionary_groups) {
	SljitPerfectHashComplementaryCountProbeConsumerGroupDispatch<PREDICATE_ALL_VALID, PREDICATE_MATCHER,
	                                                             FLUSH_ACCUMULATOR>
	    dispatch {strategy,
	              group_input,
	              match_selection,
	              build_selection,
	              group_source,
	              predicate_matcher,
	              count,
	              source_key0_int64_to_int32_unchecked,
	              flush_accumulator,
	              used_one_or_two_known_groups,
	              used_inline_string_known_groups,
	              used_inline_string_identity_selection,
	              used_dictionary_groups};
	return SljitDispatchPreaggregatedInputVectorGroupTargetType(group_source.target_physical_type, dispatch);
}

template <class FLUSH_ACCUMULATOR>
static bool SljitTryExecutePerfectHashComplementaryCountProbeConsumer(
    ExecutionRegionRuntime &runtime, SljitDirectJoinOutputAggregateStrategy &strategy, Vector &group_input,
    const SelectionVector &match_selection, const SelectionVector &build_selection,
    const ExecutionRowPointerGroupKeySource &group_source,
    const buffer_ptr<DictionaryEntry> &predicate_dictionary_entry, Vector &predicate_dictionary,
    SljitSharedPerfectHashPredicateClassificationCache &shared_predicate_classification,
    const SljitComplementaryCountRHSField &predicate_field,
    const SljitStringSetComplementaryCountDescriptor &classification, idx_t count,
    bool source_key0_int64_to_int32_unchecked, FLUSH_ACCUMULATOR &flush_accumulator) {
	if (predicate_dictionary.GetVectorType() != VectorType::FLAT_VECTOR) {
		return false;
	}
	bool used_one_or_two_known_groups = false;
	bool used_inline_string_known_groups = false;
	bool used_inline_string_identity_selection = false;
	bool used_dictionary_groups = false;
	auto execute = [&](auto &active_predicate_matcher) {
		if (active_predicate_matcher.AllValid()) {
			runtime.RecordJitRuntimePath("hash_join_probe.perfect_probe.direct_aggregate_consumer.all_valid_rhs",
			                             count);
			const bool executed = SljitExecutePerfectHashComplementaryCountProbeConsumer<true>(
			    strategy, group_input, match_selection, build_selection, group_source, active_predicate_matcher, count,
			    source_key0_int64_to_int32_unchecked, flush_accumulator, used_one_or_two_known_groups,
			    used_inline_string_known_groups, used_inline_string_identity_selection, used_dictionary_groups);
			if (used_dictionary_groups) {
				runtime.RecordJitRuntimePath(
				    "hash_join_probe.perfect_probe.direct_aggregate_consumer.dictionary_groups", count);
			}
			if (used_inline_string_known_groups) {
				runtime.RecordJitRuntimePath(
				    "hash_join_probe.perfect_probe.direct_aggregate_consumer.inline_string_known_groups", count);
			}
			if (used_inline_string_identity_selection) {
				runtime.RecordJitRuntimePath(
				    "hash_join_probe.perfect_probe.direct_aggregate_consumer.inline_string_identity_known_groups",
				    count);
			}
			if (used_one_or_two_known_groups) {
				runtime.RecordJitRuntimePath(
				    "hash_join_probe.perfect_probe.direct_aggregate_consumer.one_or_two_known_groups", count);
			}
			return executed;
		}
		return SljitExecutePerfectHashComplementaryCountProbeConsumer<false>(
		    strategy, group_input, match_selection, build_selection, group_source, active_predicate_matcher, count,
		    source_key0_int64_to_int32_unchecked, flush_accumulator, used_one_or_two_known_groups,
		    used_inline_string_known_groups, used_inline_string_identity_selection, used_dictionary_groups);
	};
	if (predicate_field.compressed_size == sizeof(uhugeint_t) &&
	    FlatVector::Validity(predicate_dictionary).CannotHaveNull()) {
		SljitPerfectHashAllValidUhugeintRHSMatcher packed_predicate_matcher(predicate_dictionary, predicate_field);
		runtime.RecordJitRuntimePath(
		    "hash_join_probe.perfect_probe.direct_aggregate_consumer.compressed_uhugeint_predicate", count);
		return execute(packed_predicate_matcher);
	}
	if (predicate_field.compressed_size == sizeof(uint8_t) &&
	    FlatVector::Validity(predicate_dictionary).CannotHaveNull()) {
		SljitPerfectHashAllValidByteRHSMatcher byte_predicate_matcher(predicate_dictionary, predicate_field);
		runtime.RecordJitRuntimePath(
		    "hash_join_probe.perfect_probe.direct_aggregate_consumer.compressed_byte_predicate", count);
		return execute(byte_predicate_matcher);
	}
	SljitPerfectHashDictionaryComplementaryCountRHSMatcher predicate_matcher(predicate_dictionary, predicate_field,
	                                                                         classification);
	if (!SljitPerfectHashPredicateNeedsDictionaryClassification(predicate_field)) {
		return execute(predicate_matcher);
	}
	auto classification_observation = shared_predicate_classification.Observe(predicate_dictionary_entry, count, [&]() {
		SljitPerfectHashPredicateClassificationBuildResult result;
		result.all_valid = predicate_matcher.AllValid();
		result.classifications.reserve(predicate_dictionary_entry->data.size());
		for (idx_t dictionary_idx = 0; dictionary_idx < predicate_dictionary_entry->data.size(); dictionary_idx++) {
			bool valid;
			const bool matches = predicate_matcher.Match(NumericCast<sel_t>(dictionary_idx), valid);
			result.classifications.push_back(SljitPerfectHashPredicateClassificationCode(valid, matches));
		}
		return result;
	});
	if (classification_observation.started_dictionary_epoch) {
		runtime.RecordJitRuntimePath(
		    "hash_join_probe.perfect_probe.direct_aggregate_consumer.shared_predicate_classifier_dictionary_epoch");
	}
	if (classification_observation.activation_pending) {
		runtime.RecordJitRuntimePath(
		    "hash_join_probe.perfect_probe.direct_aggregate_consumer.shared_predicate_classifier_observing", count);
	}
	if (classification_observation.artifact) {
		runtime.RecordJitRuntimePath("hash_join_probe.perfect_probe.direct_aggregate_consumer.shared_predicate_cache",
		                             count);
		SljitSharedPerfectHashDictionaryComplementaryCountRHSMatcher shared_predicate_matcher(
		    *classification_observation.artifact);
		return execute(shared_predicate_matcher);
	}
	return execute(predicate_matcher);
}

SljitHashJoinAggregateConsumerResult SljitTryExecuteHashJoinAggregateConsumer(
    ExecutionRegionRuntime &runtime, ExecutionOperatorRuntime &native_runtime, vector<SljitExecutableRegionOp> &ops,
    SljitRegionExecutionScratch &scratch, const SljitHashJoinProbeSelectionPrimitive &probe_primitive,
    SljitExecutableRegionOp &hash_join_op, SljitDirectJoinOutputAggregateStrategy &strategy, DataChunk &join_input,
    SljitPostJoinProjectionStrategy &post_join_projection, idx_t probe_input_filter_idx,
    SljitHashJoinProbeInputFilterCache &probe_input_filter_cache,
    SljitSharedPerfectHashPredicateClassificationCache &shared_predicate_classification,
    SljitNativeRegionHashJoinProbeExecutor &execute_hash_join_probe) {
	SljitHashJoinAggregateConsumerResult result;
	const auto hash_join_idx = probe_primitive.hash_join_idx;
	if (hash_join_idx >= ops.size() || strategy.aggregate_idx >= ops.size()) {
		throw InternalException("SLJIT direct aggregate consumer operator binding is out of range");
	}
	if (join_input.size() == 0) {
		result.status = SljitHashJoinAggregateConsumerStatus::EMPTY;
		return result;
	}
	auto &plan = SljitBindHashJoinProbeExecutionPlan(
	    hash_join_op, optional_ptr<const SljitNativeHashJoinProbePlan>(probe_primitive.input_plan.get()),
	    SljitHashJoinProbeOutputContract::SELECTED_VIEW);
	auto &binding =
	    SljitBindRecordedNativeOperator(runtime, native_runtime, scratch, hash_join_idx, hash_join_op, join_input,
	                                    plan.operator_info, "SLJIT direct hash join aggregate consumer", &plan);
	auto &probe = binding.hash_join_probe;
	const bool regular_hash_join = probe.layout_kind == ExecutionHashJoinProbeLayoutKind::REGULAR_HASH_TABLE;
	const bool perfect_hash_join = probe.layout_kind == ExecutionHashJoinProbeLayoutKind::PERFECT_HASH_TABLE;
	if (probe_input_filter_idx == DConstants::INVALID_INDEX &&
	    SljitTryCountHashJoinMembership(runtime, native_runtime, scratch, hash_join_idx, hash_join_op, plan, probe,
	                                    strategy, ops[strategy.aggregate_idx], join_input,
	                                    probe_primitive.source_key0_int64_to_int32_unchecked, result.matched_count)) {
		result.status = SljitHashJoinAggregateConsumerStatus::EXECUTED;
		return result;
	}
	if (probe.output_mode != ExecutionHashJoinProbeOutputMode::MATCHED_PROBE_AND_BUILD ||
	    plan.output_mode != ExecutionHashJoinProbeOutputMode::MATCHED_PROBE_AND_BUILD) {
		return result;
	}
	if (probe.empty_build_side) {
		// no match, so nothing to aggregate
		result.status = SljitHashJoinAggregateConsumerStatus::EXECUTED;
		return result;
	}
	if ((!regular_hash_join && !perfect_hash_join) || plan.residual_predicate || plan.mark_build_match ||
	    plan.mark_build_match_after_residual || plan.keys.size() != 1 || plan.equality_key_count != 1 ||
	    probe.probe_key_input_indices.size() != plan.keys.size() ||
	    (probe_input_filter_idx != DConstants::INVALID_INDEX && bool(probe_primitive.output_layout))) {
		return result;
	}
	SljitHashJoinProbeLayoutKind table_layout_kind = SljitHashJoinProbeLayoutKind::NO_CHAIN;
	bool rhs_keys_have_null = false;
	if (regular_hash_join) {
		auto &layout = probe.table_layout;
		table_layout_kind = SljitHashJoinTableLayoutKind(layout);
		if (layout.needs_chain_matcher || layout.lookup == ExecutionHashJoinLookup::BITMAP ||
		    SljitHashJoinProbeLayoutChainsLongerThanOne(table_layout_kind)) {
			return result;
		}
		rhs_keys_have_null = layout.stored_keys_have_null;
	}
	auto filter_result =
	    SljitTryExecuteHashJoinProbeInputFilter(runtime, scratch, ops, hash_join_idx, probe_input_filter_idx, probe,
	                                            join_input.GetTypes(), join_input, probe_input_filter_cache);
	if (filter_result.status == SljitHashJoinProbeInputFilterStatus::NOT_APPLICABLE) {
		return result;
	}
	if (filter_result.status == SljitHashJoinProbeInputFilterStatus::EMPTY) {
		result.status = SljitHashJoinAggregateConsumerStatus::EXECUTED;
		return result;
	}
	D_ASSERT(filter_result.input);
	auto &probe_input = *filter_result.input;
	if (!SljitTryPrepareDirectJoinOutputAggregateDescriptor(
	        runtime, ops, scratch, optional_ptr<SljitDirectJoinOutputAggregateStrategy>(&strategy),
	        post_join_projection, probe_input.size(), probe_primitive.output_layout.get())) {
		return result;
	}
	auto &aggregate_op = ops[strategy.aggregate_idx];
	if (regular_hash_join && SljitRegularProbeAnsweredByExactSourceFilter(
	                             execute_hash_join_probe.ExactSourceFilterIdentity(hash_join_idx), probe, plan)) {
		// The source contract has already answered this probe with the hash table's exact membership filter. Let
		// the normal probe path consume that proof and skip the hash-table lookups.
		return result;
	}
	if (regular_hash_join) {
		// a single-payload ungrouped aggregate folds each build match into its state inside the probe loop
		SljitHashJoinProbeDrainState direct_state;
		auto direct_input = SljitPrepareRegularHashJoinProbeInput(
		    runtime, hash_join_idx, hash_join_op.Kind(), plan, probe.table_layout, probe_input,
		    scratch.FilterSelection(hash_join_idx), scratch.HashJoinRowPointers(hash_join_idx),
		    scratch.HashJoinSources(hash_join_idx), direct_state, table_layout_kind,
		    probe_primitive.source_key0_int64_to_int32_unchecked, rhs_keys_have_null, probe.use_bloom_filter);
		if (direct_input.input_kind != SljitHashJoinProbeInputKind::GENERIC &&
		    SljitTryExecuteHashJoinDirectUngroupedAggregateConsumer(
		        runtime, native_runtime, scratch, hash_join_idx, hash_join_op, plan, direct_input.native_input,
		        direct_input.input_kind == SljitHashJoinProbeInputKind::SELECTED_ALL_VALID, strategy, aggregate_op,
		        probe_input, result.matched_count)) {
			runtime.RecordHashJoinProbeLayout(SljitHashJoinProbeLayoutName(probe.layout_kind));
			result.status = SljitHashJoinAggregateConsumerStatus::EXECUTED;
			return result;
		}
	}
	SljitPreparedJoinInputComplementaryCountUpdate prepared_aggregate;
	string aggregate_failure;
	if (!SljitTryPrepareJoinInputComplementaryCountUpdate(runtime, native_runtime, scratch, hash_join_idx, aggregate_op,
	                                                      strategy, probe_input, probe_input.size(), prepared_aggregate,
	                                                      optional_ptr<string>(&aggregate_failure)) ||
	    !prepared_aggregate.pipeline_accumulator_enabled) {
		return result;
	}
	auto &complementary_plan = strategy.join_input_complementary_count_plan;
	const auto expected_predicate_storage = perfect_hash_join
	                                            ? SljitComplementaryCountPredicateStorage::PERFECT_HASH_DICTIONARY
	                                            : SljitComplementaryCountPredicateStorage::REGULAR_ROW_POINTER;
	if (complementary_plan.predicate_storage != expected_predicate_storage) {
		return result;
	}
	if (complementary_plan.join_input_group_column_idx >= probe_input.ColumnCount()) {
		throw InternalException("SLJIT direct hash join aggregate consumer group input is out of range");
	}
	auto flush_accumulator = [&]() {
		return SljitFlushJoinInputComplementaryCountAccumulator(runtime, aggregate_op, strategy);
	};
	if (perfect_hash_join) {
		if (complementary_plan.perfect_hash_rhs_output_idx >= probe.perfect_layout.rhs_dictionary_buffers.size() ||
		    !probe.perfect_layout.rhs_dictionary_buffers[complementary_plan.perfect_hash_rhs_output_idx]) {
			return result;
		}
		auto &join_output = scratch.TemporaryChunk(hash_join_idx);
		join_output.Reset();
		SljitHashJoinProbeDrainState state;
		execute_hash_join_probe(scratch, hash_join_idx, hash_join_op, probe_input, join_output, state,
		                        probe_primitive.source_key0_int64_to_int32_unchecked,
		                        SljitHashJoinProbeOutputContract::SELECTED_VIEW,
		                        optional_ptr<const SljitNativeHashJoinProbePlan>(probe_primitive.input_plan.get()));
		if (!state.finished) {
			return result;
		}
		if (join_output.size() == 0) {
			result.status = SljitHashJoinAggregateConsumerStatus::EXECUTED;
			return result;
		}
		const auto &predicate_dictionary_entry =
		    probe.perfect_layout.rhs_dictionary_buffers[complementary_plan.perfect_hash_rhs_output_idx];
		auto &predicate_dictionary = predicate_dictionary_entry->data;
		const auto &match_selection = state.output_proof.match_selection_is_identity
		                                  ? *FlatVector::IncrementalSelectionVector()
		                                  : scratch.FilterSelection(hash_join_idx);
		auto accumulate_start = SljitRegionStageStart(runtime);
		const bool executed = SljitTryExecutePerfectHashComplementaryCountProbeConsumer(
		    runtime, strategy, probe_input.data[complementary_plan.join_input_group_column_idx], match_selection,
		    scratch.HashJoinBuildSelection(hash_join_idx), prepared_aggregate.group_source, predicate_dictionary_entry,
		    predicate_dictionary, shared_predicate_classification, complementary_plan.predicate_field,
		    complementary_plan.classification, join_output.size(), state.output_proof.source_key0_int64_to_int32,
		    flush_accumulator);
		RecordSljitRegionStageRuntime(runtime, hash_join_idx, hash_join_op.Kind(),
		                              "perfect_direct_aggregate_consumer_accumulate", accumulate_start);
		if (!executed) {
			return result;
		}
		result.matched_count = join_output.size();
		runtime.RecordJitRuntimePath("hash_join_probe.perfect_probe.direct_aggregate_consumer", result.matched_count);
		RecordSljitRegionMaterializationElision(runtime, aggregate_op.Kind(),
		                                        "join_input_perfect_hash_probe_consumer_complementary_count",
		                                        result.matched_count);
		result.status = SljitHashJoinAggregateConsumerStatus::EXECUTED;
		return result;
	}

	auto &layout = probe.table_layout;
	SljitHashJoinProbeDrainState state;
	auto prepared_input = SljitPrepareRegularHashJoinProbeInput(
	    runtime, hash_join_idx, hash_join_op.Kind(), plan, layout, probe_input, scratch.FilterSelection(hash_join_idx),
	    scratch.HashJoinRowPointers(hash_join_idx), scratch.HashJoinSources(hash_join_idx), state, table_layout_kind,
	    probe_primitive.source_key0_int64_to_int32_unchecked, rhs_keys_have_null, probe.use_bloom_filter);
	if (prepared_input.input_kind == SljitHashJoinProbeInputKind::GENERIC) {
		return result;
	}
	auto &native_input = prepared_input.native_input;
	auto probe_start = SljitRegionStageStart(runtime);
	const bool selected = prepared_input.input_kind == SljitHashJoinProbeInputKind::SELECTED_ALL_VALID;
	bool used_dictionary_groups = false;
	const bool executed = SljitTryExecuteComplementaryCountProbeConsumer(
	    selected, plan, native_input, strategy, probe_input.data[complementary_plan.join_input_group_column_idx],
	    prepared_aggregate.group_source, complementary_plan.predicate_field, complementary_plan.classification,
	    flush_accumulator, used_dictionary_groups);
	if (!executed) {
		return result;
	}
	if (native_input.error) {
		std::rethrow_exception(native_input.error);
	}
	result.matched_count = native_input.selected_count;
	const bool used_unchecked_narrowing = native_input.source_key0_int64_to_int32_unchecked;
	runtime.RecordHashJoinProbeLayout(SljitHashJoinProbeLayoutName(probe.layout_kind));
	RecordSljitRegionStageRuntimePath(
	    runtime, hash_join_idx, hash_join_op.Kind(),
	    selected
	        ? (used_unchecked_narrowing
	               ? "regular_probe.all_valid.selected.single_key.unchecked_int64_to_int32.no_chain.direct_aggregate_"
	                 "consumer"
	               : "regular_probe.all_valid.selected.single_key.no_chain.direct_aggregate_consumer")
	        : (used_unchecked_narrowing ? "regular_probe.all_valid.flat.single_key.unchecked_int64_to_int32.no_chain."
	                                      "direct_aggregate_consumer"
	                                    : "regular_probe.all_valid.flat.single_key.no_chain.direct_aggregate_consumer"),
	    probe_start);
	if (used_dictionary_groups) {
		RecordSljitRegionMaterializationElision(runtime, aggregate_op.Kind(),
		                                        "join_input_probe_consumer_dictionary_groups", result.matched_count);
	}
	RecordSljitRegionMaterializationElision(runtime, aggregate_op.Kind(),
	                                        "join_input_probe_consumer_complementary_count", result.matched_count);
	RecordSljitRegionMaterializationElision(runtime, aggregate_op.Kind(),
	                                        "join_input_row_pointer_preaggregated_complementary_count_update",
	                                        result.matched_count);
	result.status = SljitHashJoinAggregateConsumerStatus::EXECUTED;
	return result;
}

} // namespace duckdb
