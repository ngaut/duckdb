//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_aggregate_payload_lane_runtime.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_aggregate_payload_lane_contract.hpp"
#include "sljit_region_runtime_state.hpp"
#include "sljit_typed_expression_plan.hpp"

#include "duckdb/common/vector/dictionary_vector.hpp"

namespace duckdb {

static const ExecutionPrimitiveAggregateUpdateLane &
SljitRequireAggregatePayloadLane(const vector<const ExecutionPrimitiveAggregateUpdateLane *> &lanes,
                                 const vector<SljitAggregatePayloadDescriptor> &descriptors, idx_t payload_idx,
                                 const char *message) {
	if (payload_idx >= lanes.size() || payload_idx >= descriptors.size() || !lanes[payload_idx] ||
	    !SljitAggregatePayloadDescriptorMatchesLane(descriptors[payload_idx], *lanes[payload_idx])) {
		auto aggregate_index =
		    payload_idx < descriptors.size() ? descriptors[payload_idx].aggregate_index : DConstants::INVALID_INDEX;
		throw InternalException(message, static_cast<unsigned long long>(aggregate_index));
	}
	return *lanes[payload_idx];
}

static void SljitThrowIncompletePrimitiveLane(const ExecutionPrimitiveAggregateUpdateLane &lane, const char *message,
                                              const char *default_blocker) {
	auto blocker = lane.blocker.empty() ? string(default_blocker) : lane.blocker;
	throw InternalException(message, blocker.c_str());
}

static void SljitValidateUngroupedCountPrimitiveLane(const ExecutionPrimitiveAggregateUpdateLane &lane,
                                                     const char *message) {
	if (!lane.ready || !lane.sum_int64_value || !lane.row_count) {
		SljitThrowIncompletePrimitiveLane(lane, message, "aggregate-count-lane-incomplete");
	}
}

static void SljitBindUngroupedCountPrimitiveLane(const ExecutionPrimitiveAggregateUpdateLane &lane,
                                                 vector<int64_t *> &aggregate_int64_values,
                                                 vector<idx_t *> &aggregate_row_counts, idx_t payload_idx,
                                                 const char *message) {
	SljitValidateUngroupedCountPrimitiveLane(lane, message);
	aggregate_int64_values[payload_idx] = lane.sum_int64_value;
	aggregate_row_counts[payload_idx] = lane.row_count;
}

static void SljitBindUngroupedSumPrimitiveLane(const ExecutionPrimitiveAggregateUpdateLane &lane,
                                               vector<int64_t *> &aggregate_int64_values,
                                               vector<hugeint_t *> &aggregate_hugeint_values,
                                               vector<double *> &aggregate_double_values,
                                               vector<bool *> &aggregate_state_is_sets,
                                               vector<idx_t *> &aggregate_row_counts, idx_t payload_idx,
                                               const char *message) {
	const auto has_sum_state = (lane.kind == AggregatePrimitiveUpdateKind::SUM_INT64 && lane.sum_int64_value) ||
	                           (lane.kind == AggregatePrimitiveUpdateKind::SUM_HUGEINT && lane.sum_hugeint_value) ||
	                           (lane.kind == AggregatePrimitiveUpdateKind::SUM_DOUBLE && lane.sum_double_value);
	if (!lane.ready || !has_sum_state || !lane.state_is_set || !lane.row_count) {
		SljitThrowIncompletePrimitiveLane(lane, message, "aggregate-primitive-lane-incomplete");
	}
	switch (lane.kind) {
	case AggregatePrimitiveUpdateKind::SUM_INT64:
		aggregate_int64_values[payload_idx] = lane.sum_int64_value;
		break;
	case AggregatePrimitiveUpdateKind::SUM_HUGEINT:
		aggregate_hugeint_values[payload_idx] = lane.sum_hugeint_value;
		break;
	default:
		aggregate_double_values[payload_idx] = lane.sum_double_value;
		break;
	}
	aggregate_state_is_sets[payload_idx] = lane.state_is_set;
	aggregate_row_counts[payload_idx] = lane.row_count;
}

static bool SljitSkipCountStarPrimitivePayload(const SljitAggregatePayloadDescriptor &descriptor,
                                               const ExecutionPrimitiveAggregateUpdateLane &lane,
                                               const char *unexpected_payload_message) {
	if (lane.kind != AggregatePrimitiveUpdateKind::COUNT_STAR) {
		return false;
	}
	if (descriptor.has_payload) {
		throw InternalException(unexpected_payload_message);
	}
	return true;
}

static void SljitRequireAggregatePayloadPrimitiveLane(const ExecutionPrimitiveAggregateUpdateLane &lane,
                                                      const char *unsupported_message) {
	if (!AggregatePrimitiveUpdateRequiresPayload(lane.kind)) {
		throw InternalException(unsupported_message);
	}
}

static void SljitValidateFusedAggregatePayloadPlan(const SljitNativeRegionExpressionPlan &plan,
                                                   const vector<idx_t> &source_indices, PhysicalType payload_type,
                                                   const char *out_of_range_message,
                                                   const char *unsupported_payload_message,
                                                   const char *type_mismatch_message) {
	if (plan.kind == SljitNativeRegionExpressionKind::REFERENCE) {
		if (plan.source_index >= source_indices.size()) {
			throw InternalException(out_of_range_message);
		}
	} else if (plan.kind != SljitNativeRegionExpressionKind::TYPED_EXPRESSION_TREE || !plan.expression_tree) {
		throw InternalException(unsupported_payload_message);
	}
	if (plan.return_type.InternalType() != payload_type) {
		throw InternalException(type_mismatch_message);
	}
}

static void SljitValidateReferenceAggregatePayloadPlan(const SljitNativeRegionExpressionPlan &plan,
                                                       PhysicalType payload_type,
                                                       const char *unsupported_payload_message,
                                                       const char *type_mismatch_message) {
	if (plan.kind != SljitNativeRegionExpressionKind::REFERENCE) {
		throw InternalException(unsupported_payload_message);
	}
	if (plan.return_type.InternalType() != payload_type) {
		throw InternalException(type_mismatch_message);
	}
}

static void SljitValidateUngroupedPrimitiveLaneState(const ExecutionPrimitiveAggregateUpdateLane &lane,
                                                     const char *message, const char *default_blocker) {
	const auto has_sum_state = (AggregatePrimitiveUpdateUsesInt64State(lane.kind) && lane.sum_int64_value) ||
	                           (AggregatePrimitiveUpdateUsesHugeintState(lane.kind) && lane.sum_hugeint_value) ||
	                           (AggregatePrimitiveUpdateUsesDoubleState(lane.kind) && lane.sum_double_value);
	const auto needs_state_is_set = AggregatePrimitiveUpdateHasStateIsSet(lane.kind);
	if (!lane.ready || !has_sum_state || (needs_state_is_set && !lane.state_is_set) || !lane.row_count) {
		SljitThrowIncompletePrimitiveLane(lane, message, default_blocker);
	}
}

static void SljitPrepareFusedAggregatePayloadSources(DataChunk &input, const vector<idx_t> &source_indices,
                                                     const SelectionVector *execute_sel, idx_t count,
                                                     SljitSourceVectorScratch &payload_sources,
                                                     const char *out_of_range_message,
                                                     const vector<bool> *source_not_null = nullptr,
                                                     const SljitCombinedSourceFacts *source_facts = nullptr) {
	for (idx_t source_idx = 0; source_idx < source_indices.size(); source_idx++) {
		const auto known_not_null = source_not_null && SljitInputSourceKnownNotNull(*source_not_null, source_idx);
		payload_sources.PrepareTypedExpressionSource(input, source_indices[source_idx], source_idx, execute_sel, count,
		                                             out_of_range_message, known_not_null);
	}
	if (source_facts) {
		payload_sources.SetValidityOnly(source_facts->validity_only_sources);
	}
}

static void SljitBindFusedAggregatePayloadSources(SljitNativeVectorInput &native_input,
                                                  SljitSourceVectorScratch &payload_sources,
                                                  const SelectionVector *execute_sel) {
	const auto native_execute_sel = execute_sel ? execute_sel->data() : nullptr;
	const auto source_common_sel = native_execute_sel ? nullptr : payload_sources.CanonicalizeCommonSourceSelection();
	native_input.source_data_array = payload_sources.DataArray();
	native_input.source_sel_array = payload_sources.SelectionArray();
	native_input.source_common_sel = source_common_sel;
	native_input.source_validity_array = payload_sources.ValidityArray();
	native_input.expression_tree_flat_no_selection =
	    payload_sources.FlatNoSelection(native_execute_sel, source_common_sel);
	native_input.expression_tree_flat_all_valid = payload_sources.FlatAllValid(native_execute_sel, source_common_sel);
	native_input.expression_tree_all_valid = payload_sources.AllValid();
}

static void SljitExecuteNativeAggregatePayloadFunction(SljitNativeAggregateUpdateFunction function,
                                                       SljitNativeVectorInput &native_input) {
	SljitExecuteNativeFunction(function, native_input);
}

//! Whether a batch matches a string source once per entry of its dictionary: the source is a dictionary vector whose
//! dictionary is flat and no larger than the batch
static bool SljitStringMatchHasDictionary(const Vector &source, idx_t count) {
	if (source.GetVectorType() != VectorType::DICTIONARY_VECTOR) {
		return false;
	}
	auto dictionary_size = DictionaryVector::DictionarySize(source);
	return dictionary_size.IsValid() && dictionary_size.GetIndex() <= count &&
	       DictionaryVector::Child(source).GetVectorType() == VectorType::FLAT_VECTOR;
}

//! A string match's result for each entry of its source's dictionary in this batch, FALSE for a NULL entry, when the
//! batch matches that source per entry and its dictionary is the data the kernel indexes; nullptr otherwise. A
//! storage dictionary keeps its id across batches: the results computed for it are kept for the next batch
static const uint8_t *SljitStringMatchDictionaryResults(const Vector &source, const_data_ptr_t source_data,
                                                        const SljitStringMatch &match, idx_t count,
                                                        SljitStringMatchDictionaryCache &cache) {
	D_ASSERT(!match.list_has_null);
	if (!SljitStringMatchHasDictionary(source, count)) {
		return nullptr;
	}
	auto &dictionary = DictionaryVector::Child(source);
	auto entries = FlatVector::GetData<string_t>(dictionary);
	if (const_data_ptr_cast(entries) != source_data) {
		return nullptr;
	}
	const auto entry_count = DictionaryVector::DictionarySize(source).GetIndex();
	const auto &dictionary_id = DictionaryVector::DictionaryId(source);
	if (!dictionary_id.empty() && cache.match == &match && cache.dictionary_id == dictionary_id &&
	    cache.results.size() == entry_count) {
		return cache.results.data();
	}
	auto &validity = FlatVector::Validity(dictionary);
	cache.results.resize(entry_count);
	for (idx_t entry_idx = 0; entry_idx < entry_count; entry_idx++) {
		cache.results[entry_idx] = validity.RowIsValid(entry_idx) && match.Matches(entries[entry_idx]) != match.negated;
	}
	cache.match = &match;
	cache.dictionary_id = dictionary_id;
	return cache.results.data();
}

//! The batch's results of a kernel's string matches, numbered as the kernel numbers them, kept in caches: nullptr for
//! a match whose source is no small dictionary in this batch, and nullptr for a kernel without matches
static const uint8_t *const *SljitBindStringMatchResults(const vector<SljitStringMatch> &matches, DataChunk &input,
                                                         const vector<idx_t> &source_indices,
                                                         const const_data_ptr_t *source_data, idx_t count,
                                                         vector<SljitStringMatchDictionaryCache> &caches,
                                                         vector<const uint8_t *> &results) {
	if (matches.empty()) {
		return nullptr;
	}
	caches.resize(matches.size());
	results.resize(matches.size());
	for (idx_t match_idx = 0; match_idx < matches.size(); match_idx++) {
		auto &match = matches[match_idx];
		results[match_idx] =
		    SljitStringMatchDictionaryResults(input.data[source_indices[match.source_index]],
		                                      source_data[match.source_index], match, count, caches[match_idx]);
	}
	return results.data();
}

//! A source the kernel reads only through string matches whose NULL decides FALSE (SljitCombinedSourceFacts::
//! match_only_sources) needs no look at its rows' validity in a batch that brought every one of its matches' dictionary
//! results: a NULL entry's result is FALSE. Its rows count as valid, so its NULLs leave the batch on the loops for
//! rows without NULLs
static void SljitTakeStringMatchOnlySourcesValid(const SljitCombinedSourceFacts &source_facts,
                                                 const uint8_t *const *results, SljitSourceVectorScratch &sources) {
	auto &match_only = source_facts.match_only_sources;
	for (idx_t source_idx = 0; source_idx < match_only.size(); source_idx++) {
		if (!match_only[source_idx]) {
			continue;
		}
		bool any_match = false;
		bool every_result = true;
		for (idx_t match_idx = 0; match_idx < source_facts.string_matches.size(); match_idx++) {
			if (source_facts.string_matches[match_idx].source_index == source_idx) {
				any_match = true;
				every_result = every_result && results && results[match_idx];
			}
		}
		if (any_match && every_result) {
			sources.SetValidity(source_idx, nullptr);
		}
	}
}

} // namespace duckdb
