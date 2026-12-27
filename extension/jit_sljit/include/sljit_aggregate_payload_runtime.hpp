//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_aggregate_payload_runtime.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_aggregate_filtered_payload_runtime.hpp"
#include "sljit_aggregate_payload_lane_runtime.hpp"
#include "sljit_aggregate_perfect_hash_payload_runtime.hpp"
#include "sljit_aggregate_payload_value_abi.hpp"
#include "sljit_group_key_runs.hpp"
#include "sljit_grouped_reduction_lane.hpp"
#include "sljit_region_runtime_state.hpp"

namespace duckdb {

//! The sources of an update whose payloads read the combined sources, and the string matches it reads by outcome
static const uint8_t *const *SljitPrepareCombinedGroupedPayloadSources(
    vector<SljitExecutableRegionExpression> &payloads, const vector<SljitAggregatePayloadDescriptor> &descriptors,
    const vector<SljitGroupedReductionLaneBinding> &reduction_lanes, const vector<idx_t> &sources,
    optional_ptr<const vector<bool>> source_not_null, const SljitCombinedSourceFacts &source_facts, DataChunk &input,
    idx_t count, SljitAggregatePayloadAdapterScratch &adapter_scratch) {
	adapter_scratch.PrepareGrouped(sources.size());
	auto &payload_sources = adapter_scratch.payload_sources;
	for (idx_t payload_idx = 0; payload_idx < payloads.size(); payload_idx++) {
		auto &lane = *reduction_lanes[payload_idx].runtime_lane;
		if (SljitSkipCountStarPrimitivePayload(descriptors[payload_idx], lane,
		                                       "SLJIT grouped count-star aggregate has unexpected payload")) {
			continue;
		}
		SljitRequireAggregatePayloadPrimitiveLane(lane, "SLJIT grouped aggregate lane has unsupported state kind");
		SljitValidateFusedAggregatePayloadPlan(payloads[payload_idx].plan, sources, lane.payload_type,
		                                       "SLJIT grouped aggregate reference source is out of range",
		                                       "SLJIT grouped aggregate payload is unsupported",
		                                       "SLJIT grouped aggregate payload type mismatch");
	}
	SljitPrepareFusedAggregatePayloadSources(input, sources, nullptr, count, payload_sources,
	                                         "SLJIT grouped aggregate source is out of range", source_not_null.get(),
	                                         &source_facts);
	const uint8_t *const *string_matches =
	    SljitBindStringMatchResults(source_facts.string_matches, input, sources, payload_sources.DataArray(), count,
	                                adapter_scratch.string_match_storage, adapter_scratch.string_matches);
	SljitReadStringMatchOnlySourcesAsOutcomes(source_facts, input, sources, count, adapter_scratch.string_match_storage,
	                                          adapter_scratch.string_matches, payload_sources);
	return string_matches;
}

//! The sources of an update whose payloads are all columns, one source each
static void SljitPrepareGroupedPayloadColumns(vector<SljitExecutableRegionExpression> &payloads,
                                              const vector<SljitAggregatePayloadDescriptor> &descriptors,
                                              const vector<SljitGroupedReductionLaneBinding> &reduction_lanes,
                                              optional_ptr<const vector<idx_t>> sources,
                                              optional_ptr<const vector<bool>> source_not_null, DataChunk &input,
                                              idx_t count, SljitAggregatePayloadAdapterScratch &adapter_scratch) {
	static constexpr const char *OUT_OF_RANGE = "SLJIT grouped aggregate reference source is out of range";
	adapter_scratch.PrepareGrouped(payloads.size());
	auto &payload_sources = adapter_scratch.payload_sources;
	if (sources && sources->size() != payloads.size()) {
		throw InternalException("SLJIT grouped aggregate payload source override size mismatch");
	}
	for (idx_t payload_idx = 0; payload_idx < payloads.size(); payload_idx++) {
		auto &lane = *reduction_lanes[payload_idx].runtime_lane;
		auto &payload = payloads[payload_idx];
		if (SljitSkipCountStarPrimitivePayload(descriptors[payload_idx], lane,
		                                       "SLJIT grouped count-star aggregate has unexpected payload")) {
			continue;
		}
		SljitRequireAggregatePayloadPrimitiveLane(lane, "SLJIT grouped aggregate lane has unsupported state kind");
		SljitValidateReferenceAggregatePayloadPlan(payload.plan, lane.payload_type,
		                                           "SLJIT grouped aggregate payload has unsupported expression kind",
		                                           "SLJIT grouped aggregate payload type mismatch");
		const auto source_index = sources ? (*sources)[payload_idx] : payload.InputColumn(payload.plan.source_index);
		const bool counts = lane.kind == AggregatePrimitiveUpdateKind::COUNT;
		if (counts && source_index == DConstants::INVALID_INDEX) {
			// a count of a value that is never NULL counts every row and has no column to read
			continue;
		}
		const auto known_not_null = sources
		                                ? source_not_null && SljitInputSourceKnownNotNull(*source_not_null, payload_idx)
		                                : SljitInputSourceKnownNotNull(payload.input_source_not_null, 0);
		if (counts) {
			payload_sources.PrepareValiditySource(input, source_index, payload_idx, nullptr, count, OUT_OF_RANGE,
			                                      known_not_null);
		} else {
			payload_sources.PrepareTypedExpressionSource(input, source_index, payload_idx, nullptr, count, OUT_OF_RANGE,
			                                             known_not_null);
		}
	}
}

//! Updates the state each row's address names: the address at the row, through grouped_state_address_sel, or, where
//! the batch's keys come in runs, at the row's run
static void SljitExecuteGroupedAggregatePayloadUpdate(
    vector<SljitExecutableRegionExpression> &payloads, SljitNativeAggregateUpdateFunction function,
    const ExecutionRegionAggregateContract &contract,
    const vector<SljitAggregatePayloadDescriptor> &payload_descriptors,
    SljitAggregatePayloadSourceLayout payload_source_layout, const vector<idx_t> &combined_payload_sources,
    const vector<bool> &combined_payload_source_not_null, const SljitCombinedSourceFacts &combined_payload_source_facts,
    const vector<SljitGroupedReductionLaneBinding> &reduction_lanes, DataChunk &input,
    const uintptr_t *grouped_state_addresses, const sel_t *grouped_state_address_sel, idx_t count,
    SljitAggregatePayloadAdapterScratch &adapter_scratch, optional_ptr<SljitGroupKeyRuns> runs, bool walks_runs,
    optional_ptr<const vector<idx_t>> input_source_indices_override = nullptr,
    optional_ptr<const vector<bool>> input_source_not_null_override = nullptr) {
	if (!function) {
		throw InternalException("SLJIT grouped aggregate update is missing generated code");
	}
	if (!grouped_state_addresses) {
		throw InternalException("SLJIT grouped aggregate update is missing state addresses");
	}
	if (payload_descriptors.size() != payloads.size()) {
		throw InternalException("SLJIT grouped aggregate payload count mismatch");
	}
	if (!contract.grouped_state_layout_ready || contract.grouped_state_offsets.size() < payload_descriptors.size()) {
		throw InternalException("SLJIT grouped aggregate state layout is incomplete");
	}
	if (reduction_lanes.size() != payload_descriptors.size() || !SljitGroupedReductionLanesReady(reduction_lanes)) {
		throw InternalException("SLJIT grouped aggregate lane layout mismatch");
	}
	if (input_source_not_null_override &&
	    (!input_source_indices_override ||
	     input_source_not_null_override->size() != input_source_indices_override->size())) {
		throw InternalException("SLJIT grouped aggregate payload source fact override size mismatch");
	}

	SljitNativeVectorInput native_input;
	if (payload_source_layout == SljitAggregatePayloadSourceLayout::FUSED_COMBINED) {
		optional_ptr<const vector<idx_t>> sources = combined_payload_sources;
		optional_ptr<const vector<bool>> source_not_null = combined_payload_source_not_null;
		if (combined_payload_source_not_null.size() != combined_payload_sources.size()) {
			throw InternalException("SLJIT grouped aggregate payload source facts are not normalized");
		}
		if (input_source_indices_override) {
			if (input_source_indices_override->size() != combined_payload_sources.size()) {
				throw InternalException("SLJIT grouped aggregate payload source override size mismatch");
			}
			sources = input_source_indices_override;
			source_not_null = input_source_not_null_override;
		}
		native_input.string_matches = SljitPrepareCombinedGroupedPayloadSources(
		    payloads, payload_descriptors, reduction_lanes, *sources, source_not_null, combined_payload_source_facts,
		    input, count, adapter_scratch);
	} else {
		SljitPrepareGroupedPayloadColumns(payloads, payload_descriptors, reduction_lanes, input_source_indices_override,
		                                  input_source_not_null_override, input, count, adapter_scratch);
	}
	// binding may move a selection the sources share out of them
	native_input.sources_often_null = runs && adapter_scratch.payload_sources.OftenNull(count);
	SljitBindFusedAggregatePayloadSources(native_input, adapter_scratch.payload_sources, nullptr);
	native_input.aggregate_state_addresses = grouped_state_addresses;
	if (runs && walks_runs) {
		native_input.aggregate_run_starts = runs->starts.data();
	} else {
		native_input.aggregate_state_address_sel = runs ? runs->RowRuns() : grouped_state_address_sel;
	}
	native_input.count = count;
	native_input.has_error = false;
	SljitExecuteNativeAggregatePayloadFunction(function, native_input);
}

} // namespace duckdb
