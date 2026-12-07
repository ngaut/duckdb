//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_aggregate_filtered_payload_runtime.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_aggregate_payload_lane_runtime.hpp"
#include "sljit_region_runtime_state.hpp"

namespace duckdb {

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
//! batch matches that source per entry and its dictionary is the data the kernel indexes; nullptr otherwise
static const uint8_t *SljitStringMatchDictionaryResults(const Vector &source, const_data_ptr_t source_data,
                                                        const SljitStringMatch &match, idx_t count,
                                                        vector<uint8_t> &results) {
	D_ASSERT(!match.list_has_null);
	if (!SljitStringMatchHasDictionary(source, count)) {
		return nullptr;
	}
	auto &dictionary = DictionaryVector::Child(source);
	auto entries = FlatVector::GetData<string_t>(dictionary);
	if (const_data_ptr_cast(entries) != source_data) {
		return nullptr;
	}
	auto &validity = FlatVector::Validity(dictionary);
	results.resize(DictionaryVector::DictionarySize(source).GetIndex());
	for (idx_t entry_idx = 0; entry_idx < results.size(); entry_idx++) {
		results[entry_idx] = validity.RowIsValid(entry_idx) && match.Matches(entries[entry_idx]) != match.negated;
	}
	return results.data();
}

//! Runs an ungrouped kernel over combined input sources (sljit_aggregate_ungrouped_filtered_codegen.cpp), filtered or
//! over every row, on the rows the selection picks
static void SljitExecuteUngroupedCombinedSourceAggregateUpdate(
    SljitNativeAggregateUpdateFunction function, const vector<SljitExecutableRegionExpression> &payloads,
    const vector<SljitAggregatePayloadDescriptor> &payload_descriptors, const vector<idx_t> &source_indices,
    const vector<bool> &source_not_null, const SljitCombinedSourceFacts &source_facts,
    const vector<const ExecutionPrimitiveAggregateUpdateLane *> &lanes, DataChunk &input,
    const SelectionVector *execute_sel, idx_t count, SljitAggregatePayloadAdapterScratch &adapter_scratch) {
	if (!function) {
		throw InternalException("SLJIT ungrouped aggregate kernel is missing generated code");
	}
	if (payload_descriptors.size() != payloads.size() || payload_descriptors.size() != lanes.size() ||
	    source_not_null.size() != source_indices.size()) {
		throw InternalException("SLJIT ungrouped aggregate kernel inputs are not normalized");
	}

	adapter_scratch.PrepareFiltered(source_indices.size(), payload_descriptors.size());
	auto &aggregate_int64_values = adapter_scratch.aggregate_int64_values;
	auto &aggregate_hugeint_values = adapter_scratch.aggregate_hugeint_values;
	auto &aggregate_state_is_sets = adapter_scratch.aggregate_state_is_sets;
	auto &aggregate_row_counts = adapter_scratch.aggregate_row_counts;
	for (idx_t payload_idx = 0; payload_idx < payload_descriptors.size(); payload_idx++) {
		auto &lane =
		    SljitRequireAggregatePayloadLane(lanes, payload_descriptors, payload_idx,
		                                     "SLJIT ungrouped aggregate kernel lane invalid for aggregate %llu");
		if (lane.kind == AggregatePrimitiveUpdateKind::COUNT_STAR || lane.kind == AggregatePrimitiveUpdateKind::COUNT) {
			SljitBindUngroupedCountPrimitiveLane(lane, aggregate_int64_values, aggregate_row_counts, payload_idx,
			                                     "SLJIT ungrouped aggregate kernel count lane is incomplete: %s");
			continue;
		}
		if (lane.kind != AggregatePrimitiveUpdateKind::SUM_INT64 &&
		    lane.kind != AggregatePrimitiveUpdateKind::SUM_HUGEINT &&
		    lane.kind != AggregatePrimitiveUpdateKind::SUM_DOUBLE) {
			throw InternalException("SLJIT ungrouped aggregate kernel lane has unsupported state kind");
		}
		if (payloads[payload_idx].plan.return_type.InternalType() != lane.payload_type) {
			throw InternalException("SLJIT ungrouped aggregate kernel payload type mismatch");
		}
		SljitBindUngroupedSumPrimitiveLane(lane, aggregate_int64_values, aggregate_hugeint_values,
		                                   adapter_scratch.aggregate_double_values, aggregate_state_is_sets,
		                                   aggregate_row_counts, payload_idx,
		                                   "SLJIT ungrouped aggregate kernel lane is incomplete: %s");
	}

	// A source the filter reads only through string matches that a batch computes per dictionary entry needs no look
	// at its rows' validity: its NULL entries match FALSE, which decides the filter as NULL would. It is prepared as
	// valid, so its NULLs leave the batch on the fast path. Its validity is restored for the rows other sources' NULLs
	// send to the generic path, unless the kernel runs those rows on its fast loops too.
	auto &match_only = source_facts.match_only_sources;
	auto &matched_valid = adapter_scratch.string_matched_valid_sources;
	matched_valid = source_not_null;
	for (idx_t source_idx = 0; source_idx < match_only.size(); source_idx++) {
		matched_valid[source_idx] =
		    matched_valid[source_idx] ||
		    (match_only[source_idx] && SljitStringMatchHasDictionary(input.data[source_indices[source_idx]], count));
	}
	auto &payload_sources = adapter_scratch.payload_sources;
	SljitPrepareFusedAggregatePayloadSources(input, source_indices, execute_sel, count, payload_sources,
	                                         "SLJIT ungrouped aggregate kernel source is out of range", &matched_valid,
	                                         &source_facts);

	SljitNativeVectorInput native_input;
	native_input.execute_sel = execute_sel ? execute_sel->data() : nullptr;
	SljitBindFusedAggregatePayloadSources(native_input, payload_sources, execute_sel);
	// an ungrouped update writes nothing per row: the selection every source shares selects its logical rows
	if (native_input.source_common_sel) {
		native_input.execute_sel = native_input.source_common_sel;
		native_input.source_common_sel = nullptr;
	}
	native_input.expression_tree_logical_no_selection = !payload_sources.HasAnySelection();
	native_input.expression_tree_logical_all_valid =
	    native_input.expression_tree_logical_no_selection && native_input.expression_tree_all_valid;
	if (!source_facts.string_matches.empty()) {
		auto &storage = adapter_scratch.string_match_storage;
		auto &results = adapter_scratch.string_matches;
		storage.resize(source_facts.string_matches.size());
		results.resize(source_facts.string_matches.size());
		for (idx_t match_idx = 0; match_idx < results.size(); match_idx++) {
			auto &match = source_facts.string_matches[match_idx];
			auto &source = input.data[source_indices[match.source_index]];
			results[match_idx] = SljitStringMatchDictionaryResults(
			    source, payload_sources.DataArray()[match.source_index], match, count, storage[match_idx]);
			if (source_facts.fast_null_rows || match.source_index >= match_only.size() ||
			    !match_only[match.source_index] || !SljitStringMatchHasDictionary(source, count)) {
				continue;
			}
			if (!results[match_idx]) {
				throw InternalException("SLJIT ungrouped aggregate kernel matched a dictionary source without its "
				                        "results");
			}
			auto &validity = FlatVector::Validity(DictionaryVector::Child(source));
			payload_sources.SetValidity(match.source_index, validity.CannotHaveNull() ? nullptr : validity.GetData());
		}
		native_input.string_matches = results.data();
	}
	native_input.aggregate_int64_values = aggregate_int64_values.data();
	native_input.aggregate_hugeint_values = aggregate_hugeint_values.data();
	native_input.aggregate_double_values = adapter_scratch.aggregate_double_values.data();
	native_input.aggregate_state_is_sets = aggregate_state_is_sets.data();
	native_input.aggregate_row_counts = aggregate_row_counts.data();
	native_input.count = count;
	native_input.has_error = false;
	SljitExecuteNativeAggregatePayloadFunction(function, native_input);
}

static void
SljitExecuteFilteredPrimitiveAggregateUpdate(SljitExecutableFilteredAggregateUpdate &filtered_update,
                                             const vector<SljitAggregatePayloadDescriptor> &payload_descriptors,
                                             const vector<const ExecutionPrimitiveAggregateUpdateLane *> &lanes,
                                             DataChunk &input, idx_t count,
                                             SljitAggregatePayloadAdapterScratch &adapter_scratch) {
	SljitExecuteUngroupedCombinedSourceAggregateUpdate(
	    filtered_update.compiled.Function(), filtered_update.payloads, payload_descriptors,
	    filtered_update.input_source_indices, filtered_update.input_source_not_null, filtered_update.source_facts,
	    lanes, input, nullptr, count, adapter_scratch);
}

} // namespace duckdb
