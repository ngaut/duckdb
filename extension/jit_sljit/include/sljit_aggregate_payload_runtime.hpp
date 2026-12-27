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
#include "sljit_grouped_reduction_lane.hpp"
#include "sljit_region_runtime_state.hpp"

namespace duckdb {

static void SljitExecuteFusedGroupedPrimitiveAggregatePayloadUpdate(
    vector<SljitExecutableRegionExpression> &payloads, SljitNativeAggregateUpdateFunction function,
    const ExecutionRegionAggregateContract &contract,
    const vector<SljitAggregatePayloadDescriptor> &payload_descriptors,
    SljitAggregatePayloadSourceLayout payload_source_layout, const vector<idx_t> &combined_payload_sources,
    const vector<bool> &combined_payload_source_not_null, const SljitCombinedSourceFacts &combined_payload_source_facts,
    const vector<SljitGroupedReductionLaneBinding> &reduction_lanes, DataChunk &input,
    const uintptr_t *grouped_state_addresses, const sel_t *grouped_state_address_sel,
    const SelectionVector *execute_sel, idx_t count, SljitAggregatePayloadAdapterScratch &adapter_scratch,
    optional_ptr<const vector<idx_t>> input_source_indices_override = nullptr,
    optional_ptr<const vector<bool>> input_source_not_null_override = nullptr, sel_t *deferred_rows = nullptr,
    optional_ptr<idx_t> deferred_row_count = nullptr, bool keys_repeat = false, bool state_address_runs = false) {
	if (!function) {
		throw InternalException("SLJIT fused grouped aggregate primitive payload update is missing generated code");
	}
	if (deferred_rows && payload_source_layout == SljitAggregatePayloadSourceLayout::FUSED_COMBINED) {
		throw InternalException("SLJIT fused grouped typed aggregate update cannot defer rows of unresolved groups");
	}
	if (!grouped_state_addresses) {
		throw InternalException("SLJIT fused grouped aggregate primitive payload update is missing state addresses");
	}
	if (payload_descriptors.size() != payloads.size()) {
		throw InternalException("SLJIT fused grouped aggregate primitive payload count mismatch");
	}
	if (!contract.grouped_state_layout_ready || contract.grouped_state_offsets.size() < payload_descriptors.size()) {
		throw InternalException("SLJIT fused grouped aggregate state layout is incomplete");
	}
	if (reduction_lanes.size() != payload_descriptors.size() || !SljitGroupedReductionLanesReady(reduction_lanes)) {
		throw InternalException("SLJIT fused grouped aggregate primitive lane layout mismatch");
	}

	if (payload_source_layout == SljitAggregatePayloadSourceLayout::FUSED_COMBINED) {
		if (execute_sel) {
			throw InternalException("SLJIT fused grouped typed aggregate updates every row of its batch");
		}
		optional_ptr<const vector<idx_t>> combined_sources = combined_payload_sources;
		optional_ptr<const vector<bool>> combined_source_not_null = combined_payload_source_not_null;
		if (combined_payload_source_not_null.size() != combined_payload_sources.size()) {
			throw InternalException("SLJIT fused grouped aggregate payload source facts are not normalized");
		}
		if (input_source_indices_override) {
			if (input_source_indices_override->size() != combined_sources->size()) {
				throw InternalException("SLJIT fused grouped typed aggregate payload source override size mismatch");
			}
			if (input_source_not_null_override &&
			    input_source_not_null_override->size() != input_source_indices_override->size()) {
				throw InternalException(
				    "SLJIT fused grouped typed aggregate payload source fact override size mismatch");
			}
			combined_sources = input_source_indices_override;
			combined_source_not_null = input_source_not_null_override;
		}

		adapter_scratch.PrepareGrouped(combined_sources->size());
		auto &payload_sources = adapter_scratch.payload_sources;

		for (idx_t payload_idx = 0; payload_idx < payloads.size(); payload_idx++) {
			auto &descriptor = payload_descriptors[payload_idx];
			auto &lane = *reduction_lanes[payload_idx].runtime_lane;
			auto &plan = payloads[payload_idx].plan;
			if (SljitSkipCountStarPrimitivePayload(
			        descriptor, lane, "SLJIT fused grouped typed count-star aggregate has unexpected payload")) {
				continue;
			}
			SljitRequireAggregatePayloadPrimitiveLane(
			    lane, "SLJIT fused grouped typed aggregate primitive lane has unsupported state kind");
			SljitValidateFusedAggregatePayloadPlan(
			    plan, *combined_sources, lane.payload_type,
			    "SLJIT fused grouped typed aggregate reference source is out of range",
			    "SLJIT fused grouped typed aggregate payload is unsupported",
			    "SLJIT fused grouped typed aggregate primitive payload type mismatch");
		}

		SljitPrepareFusedAggregatePayloadSources(input, *combined_sources, nullptr, count, payload_sources,
		                                         "SLJIT fused grouped typed aggregate source is out of range",
		                                         combined_source_not_null.get(), &combined_payload_source_facts);
		const uint8_t *const *string_matches = SljitBindStringMatchResults(
		    combined_payload_source_facts.string_matches, input, *combined_sources, payload_sources.DataArray(), count,
		    adapter_scratch.string_match_storage, adapter_scratch.string_matches);
		SljitReadStringMatchOnlySourcesAsOutcomes(combined_payload_source_facts, input, *combined_sources, count,
		                                          adapter_scratch.string_match_storage, adapter_scratch.string_matches,
		                                          payload_sources);

		SljitNativeVectorInput native_input;
		native_input.string_matches = string_matches;
		SljitBindFusedAggregatePayloadSources(native_input, payload_sources, nullptr);
		native_input.aggregate_state_addresses = grouped_state_addresses;
		native_input.aggregate_state_address_sel = grouped_state_address_sel;
		native_input.count = count;
		native_input.has_error = false;
		SljitExecuteNativeAggregatePayloadFunction(function, native_input);
		return;
	}

	adapter_scratch.PrepareGrouped(payloads.size());
	auto &payload_sources = adapter_scratch.payload_sources;
	if (input_source_indices_override && input_source_indices_override->size() != payloads.size()) {
		throw InternalException("SLJIT fused grouped aggregate payload source override size mismatch");
	}
	if (input_source_not_null_override &&
	    (!input_source_indices_override ||
	     input_source_not_null_override->size() != input_source_indices_override->size())) {
		throw InternalException("SLJIT fused grouped aggregate payload source fact override size mismatch");
	}

	for (idx_t payload_idx = 0; payload_idx < payloads.size(); payload_idx++) {
		auto &descriptor = payload_descriptors[payload_idx];
		auto &lane = *reduction_lanes[payload_idx].runtime_lane;
		auto &plan = payloads[payload_idx].plan;
		if (SljitSkipCountStarPrimitivePayload(descriptor, lane,
		                                       "SLJIT fused grouped count-star aggregate has unexpected payload")) {
			continue;
		}
		SljitRequireAggregatePayloadPrimitiveLane(
		    lane, "SLJIT fused grouped aggregate primitive lane has unsupported state kind");
		SljitValidateReferenceAggregatePayloadPlan(
		    plan, lane.payload_type, "SLJIT fused grouped aggregate payload has unsupported expression kind",
		    "SLJIT fused grouped aggregate primitive payload type mismatch");
		const auto source_index = input_source_indices_override ? (*input_source_indices_override)[payload_idx]
		                                                        : payloads[payload_idx].InputColumn(plan.source_index);
		if (lane.kind == AggregatePrimitiveUpdateKind::COUNT && source_index == DConstants::INVALID_INDEX) {
			// A count of a value that is never NULL counts every row and has no column to read
			continue;
		}
		if (lane.kind == AggregatePrimitiveUpdateKind::COUNT) {
			const auto known_not_null =
			    input_source_indices_override
			        ? input_source_not_null_override &&
			              SljitInputSourceKnownNotNull(*input_source_not_null_override, payload_idx)
			        : SljitInputSourceKnownNotNull(payloads[payload_idx].input_source_not_null, 0);
			payload_sources.PrepareValiditySource(input, source_index, payload_idx, execute_sel, count,
			                                      "SLJIT fused grouped aggregate reference source is out of range",
			                                      known_not_null);
		} else {
			const auto known_not_null =
			    input_source_indices_override
			        ? input_source_not_null_override &&
			              SljitInputSourceKnownNotNull(*input_source_not_null_override, payload_idx)
			        : SljitInputSourceKnownNotNull(payloads[payload_idx].input_source_not_null, 0);
			if (lane.kind == AggregatePrimitiveUpdateKind::SUM_DOUBLE) {
				payload_sources.PrepareTypedExpressionSource(
				    input, source_index, payload_idx, execute_sel, count,
				    "SLJIT fused grouped aggregate reference source is out of range", known_not_null);
			} else {
				payload_sources.PrepareIntegerSource(
				    input, source_index, payload_idx, plan.integer_kind, execute_sel, count,
				    "SLJIT fused grouped aggregate reference source is out of range", known_not_null);
			}
		}
	}

	SljitNativeVectorInput native_input;
	native_input.execute_sel = execute_sel ? execute_sel->data() : nullptr;
	native_input.source_data_array = payload_sources.DataArray();
	native_input.source_sel_array = payload_sources.SelectionArrayOrNull();
	native_input.source_validity_array = payload_sources.ValidityArrayOrNull();
	native_input.aggregate_state_addresses = grouped_state_addresses;
	native_input.aggregate_state_address_sel = grouped_state_address_sel;
	native_input.aggregate_state_deferred_rows = deferred_rows;
	native_input.keys_repeat = keys_repeat;
	native_input.aggregate_state_address_runs = state_address_runs;
	native_input.count = count;
	native_input.has_error = false;
	SljitExecuteNativeAggregatePayloadFunction(function, native_input);
	if (deferred_row_count) {
		*deferred_row_count = native_input.aggregate_state_deferred_row_count;
	}
}

} // namespace duckdb
