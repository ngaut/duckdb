//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_aggregate_perfect_hash_payload_runtime.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_aggregate_payload_lane_runtime.hpp"
#include "sljit_aggregate_perfect_hash_codegen.hpp"
#include "sljit_grouped_reduction_lane.hpp"
#include "sljit_projection_expression_runtime.hpp"
#include "sljit_region_runtime_state.hpp"

#include "duckdb/common/vector/dictionary_vector.hpp"

#include <algorithm>

namespace duckdb {

static bool SljitTryPreparePerfectHashStringDictionaryContributions(
    idx_t count, const SljitNativeRegionExpressionPlan &group_expression, Vector &group_source,
    const sel_t *group_selection, SljitPerfectHashDictionaryGroupCache &cache,
    SljitPerfectHashDictionaryGroupRuntime &runtime) {
	static constexpr idx_t MAX_DICTIONARY_SIZE = 20000;
	if (!SljitPerfectHashGroupKeyCachesDictionaryContributions(group_expression.kind,
	                                                           group_expression.string_compress_target_size)) {
		return false;
	}
	if (group_source.GetVectorType() != VectorType::DICTIONARY_VECTOR ||
	    DictionaryVector::Child(group_source).GetVectorType() != VectorType::FLAT_VECTOR || !group_selection) {
		return false;
	}
	const auto dictionary_size = DictionaryVector::DictionarySize(group_source);
	const auto &dictionary_id = DictionaryVector::DictionaryId(group_source);
	if (!dictionary_size.IsValid() || dictionary_size.GetIndex() == 0 ||
	    dictionary_size.GetIndex() > MAX_DICTIONARY_SIZE) {
		return false;
	}
	const auto size = dictionary_size.GetIndex();
	const bool identity_changed = cache.dictionary_size != size || cache.dictionary_id != dictionary_id;
	if (identity_changed) {
		cache.contributions.assign(size, DConstants::INVALID_INDEX);
		cache.active_indices.resize(size);
		cache.dictionary_id = dictionary_id;
		cache.dictionary_size = size;
		cache.active_count = 0;
		cache.disabled = false;
	} else if (dictionary_id.empty()) {
		cache.disabled = cache.disabled || cache.active_count >= (count + 1) / 2;
		for (idx_t active_idx = 0; active_idx < cache.active_count; active_idx++) {
			cache.contributions[cache.active_indices[active_idx]] = DConstants::INVALID_INDEX;
		}
		cache.active_count = 0;
	}
	if (cache.disabled) {
		return false;
	}
	runtime.contributions = cache.contributions.data();
	runtime.active_indices = cache.active_indices.data();
	runtime.active_count = &cache.active_count;
	return true;
}

//! Brings the computed keys to the group sources as columns: each evaluated once per entry of the dictionary its
//! column comes as. False, with the group sources as they were, where a key cannot come so: a flat column, whose rows
//! would each be evaluated all the same
static bool SljitTryBindRunCarriedComputedKeys(SljitExecutableRunCarriedUpdate &run_carried,
                                               const vector<ExecutionRegionGroupInput> &groups, DataChunk &input,
                                               idx_t count, SljitAggregatePayloadAdapterScratch &adapter_scratch) {
	auto &group_sources = adapter_scratch.group_sources;
	auto &entry_keys = adapter_scratch.perfect_hash_entry_keys;
	// a computed key has no data of its own
	auto is_computed = [&](idx_t group_idx) {
		return !group_sources.DataArray()[group_idx];
	};
	for (idx_t group_idx = 0; group_idx < groups.size(); group_idx++) {
		if (!is_computed(group_idx)) {
			continue;
		}
		if (run_carried.key_expressions.empty()) {
			return false;
		}
		if (!entry_keys) {
			vector<LogicalType> types;
			for (auto &group : groups) {
				types.push_back(group.type);
			}
			entry_keys = make_uniq<DataChunk>();
			entry_keys->InitializeEmpty(types);
			adapter_scratch.perfect_hash_entry_key_scratch.resize(groups.size());
		}
		if (!SljitTryExecuteProjectionExpressionOverDictionary(
		        run_carried.key_expressions[group_idx], input, entry_keys->data[group_idx], nullptr, count,
		        adapter_scratch.perfect_hash_entry_key_scratch[group_idx], nullptr)) {
			return false;
		}
	}
	for (idx_t group_idx = 0; group_idx < groups.size(); group_idx++) {
		if (!is_computed(group_idx)) {
			continue;
		}
		SljitNativeIntegerKind kind;
		if (!TryGetSljitPerfectHashGroupIntegerKind(groups[group_idx].type, kind)) {
			throw InternalException("SLJIT perfect-hash aggregate computed key has no integer type");
		}
		auto &format = group_sources.PrepareFormat(*entry_keys, group_idx, group_idx,
		                                           "SLJIT perfect-hash aggregate computed key is out of range");
		group_sources.SetData(group_idx, NativeIntegerSourceData(format, kind));
		group_sources.FinishSource(group_idx, nullptr, count);
	}
	return true;
}

//! Whether the payloads' sources, the first ones of the update's, are read at the row
static bool SljitRunCarriedPayloadsFlat(const SljitExecutableRunCarriedUpdate &run_carried,
                                        SljitSourceVectorScratch &payload_sources, const sel_t *execute_sel,
                                        const sel_t *source_common_sel) {
	for (idx_t source_idx = 0; source_idx < run_carried.payload_source_count; source_idx++) {
		if (source_common_sel || payload_sources.SelectionArray()[source_idx]) {
			return false;
		}
	}
	return !execute_sel;
}

static void SljitExecuteFusedPerfectHashGroupedPrimitiveAggregatePayloadUpdate(
    vector<SljitExecutableRegionExpression> &payloads, SljitNativeAggregateUpdateFunction function,
    const SljitPerfectHashGroupWitness &group_witness, optional_ptr<SljitExecutableRunCarriedUpdate> run_carried,
    const vector<ExecutionRegionGroupInput> &groups, const vector<SljitNativeRegionExpressionPlan> &group_expressions,
    const vector<bool> &group_source_not_null, const ExecutionRegionAggregateContract &contract,
    const vector<SljitAggregatePayloadDescriptor> &payload_descriptors, const vector<idx_t> &combined_payload_sources,
    const vector<bool> &combined_payload_source_not_null, const SljitCombinedSourceFacts &combined_payload_source_facts,
    const vector<SljitGroupedReductionLaneBinding> &reduction_lanes,
    const ExecutionPerfectAggregateStateAddressLayout &layout, DataChunk &input, const SelectionVector *execute_sel,
    idx_t count, SljitAggregatePayloadAdapterScratch &adapter_scratch) {
	if (!function) {
		throw InternalException("SLJIT fused perfect-hash aggregate update is missing generated code");
	}
	if (!layout.ready || !layout.data || !layout.group_is_set || !layout.group_states_marked ||
	    !layout.deferred_group_marks || layout.total_groups == 0) {
		auto blocker = layout.blocker.empty() ? "perfect-hash-state-layout-missing" : layout.blocker;
		throw InternalException("SLJIT fused perfect-hash aggregate state layout is incomplete: %s", blocker.c_str());
	}
	if (!contract.grouped_state_layout_ready || contract.grouped_state_offsets.size() < payload_descriptors.size()) {
		throw InternalException("SLJIT fused perfect-hash aggregate state contract is incomplete");
	}
	if (payload_descriptors.size() != payloads.size()) {
		throw InternalException("SLJIT fused perfect-hash aggregate primitive payload count mismatch");
	}
	if (contract.perfect_required_bits.size() != groups.size() ||
	    contract.perfect_group_minima.size() != groups.size()) {
		throw InternalException("SLJIT fused perfect-hash aggregate group contract is incomplete");
	}
	if (!group_expressions.empty() && group_expressions.size() != groups.size()) {
		throw InternalException("SLJIT fused perfect-hash aggregate group expression count mismatch");
	}
	if (group_source_not_null.size() != groups.size()) {
		throw InternalException("SLJIT fused perfect-hash aggregate group source fact count mismatch");
	}
	if (reduction_lanes.size() != payload_descriptors.size() || !SljitGroupedReductionLanesReady(reduction_lanes)) {
		throw InternalException("SLJIT fused perfect-hash aggregate primitive lane layout mismatch");
	}

	if (combined_payload_source_not_null.size() != combined_payload_sources.size()) {
		throw InternalException("SLJIT fused perfect-hash aggregate payload source facts are not normalized");
	}
	adapter_scratch.PreparePerfectHash(combined_payload_sources.size(), groups.size());
	auto &group_sources = adapter_scratch.group_sources;
	// the columns the keys read, until the thread decided whether its rows run in streams
	const bool decide_row_streams = !adapter_scratch.perfect_hash_row_streams.IsValid();
	vector<reference<Vector>> key_columns;
	for (idx_t group_idx = 0; group_idx < groups.size(); group_idx++) {
		auto &group = groups[group_idx];
		if (!group.supported_reference) {
			throw InternalException("SLJIT fused perfect-hash aggregate group source is unsupported");
		}
		SljitNativeRegionExpressionPlan reference_group;
		reference_group.kind = SljitNativeRegionExpressionKind::REFERENCE;
		reference_group.return_type = group.type;
		reference_group.source_index = group.input_index;
		auto &group_expression = group_expressions.empty() ? reference_group : group_expressions[group_idx];
		if (group_expression.return_type.InternalType() != group.type.InternalType()) {
			throw InternalException("SLJIT fused perfect-hash aggregate group expression is unsupported");
		}
		idx_t source_index = group_expression.source_index;
		SljitNativeIntegerKind group_kind;
		int64_t column_offset;
		const auto reads_column =
		    SljitTryReadPerfectHashGroupColumn(group_expression, group, source_index, group_kind, column_offset);
		if (!reads_column && group_expression.kind == SljitNativeRegionExpressionKind::TYPED_EXPRESSION_TREE) {
			if (!group_expression.expression_tree) {
				throw InternalException("SLJIT fused perfect-hash typed aggregate group expression is unsupported");
			}
			if (decide_row_streams) {
				// the tree's references index its own source list
				auto &tree_sources = group_expression.expression_tree_source_indices;
				vector<idx_t> references;
				CollectSljitTypedExpressionTreeReferences(*group_expression.expression_tree, references);
				for (auto reference : references) {
					if (reference >= tree_sources.size() || tree_sources[reference] >= input.ColumnCount()) {
						throw InternalException(
						    "SLJIT fused perfect-hash typed aggregate group source is out of range");
					}
					key_columns.push_back(input.data[tree_sources[reference]]);
				}
			}
			continue;
		}
		if (source_index >= input.ColumnCount()) {
			throw InternalException("SLJIT fused perfect-hash aggregate group expression is unsupported");
		}
		if (decide_row_streams) {
			key_columns.push_back(input.data[source_index]);
		}
		auto &group_format = group_sources.PrepareFormat(
		    input, source_index, group_idx, "SLJIT fused perfect-hash aggregate group expression is unsupported");
		if (reads_column) {
			group_sources.SetData(group_idx, NativeIntegerSourceData(group_format, group_kind));
		} else if (group_expression.kind == SljitNativeRegionExpressionKind::STRING_COMPRESS &&
		           group.type.InternalType() == PhysicalType::UINT8 &&
		           group_expression.string_compress_target_size == sizeof(uint8_t)) {
			group_sources.SetData(group_idx, reinterpret_cast<const_data_ptr_t>(group_format.data));
		} else {
			throw InternalException("SLJIT fused perfect-hash aggregate group expression is unsupported");
		}
		group_sources.FinishSource(group_idx, execute_sel, count, group_source_not_null[group_idx]);
		SljitTryPreparePerfectHashStringDictionaryContributions(
		    count, group_expression, input.data[source_index], group_sources.SelectionArray()[group_idx],
		    adapter_scratch.perfect_hash_dictionary_group_caches[group_idx],
		    adapter_scratch.perfect_hash_dictionary_groups[group_idx]);
	}

	auto &payload_sources = adapter_scratch.payload_sources;
	SljitPrepareFusedAggregatePayloadSources(input, combined_payload_sources, execute_sel, count, payload_sources,
	                                         "SLJIT fused perfect-hash aggregate source is out of range",
	                                         &combined_payload_source_not_null, &combined_payload_source_facts);
	const uint8_t *const *string_matches = SljitBindStringMatchResults(
	    combined_payload_source_facts.string_matches, input, combined_payload_sources, payload_sources.DataArray(),
	    count, adapter_scratch.string_match_storage, adapter_scratch.string_matches);
	SljitReadStringMatchOnlySourcesAsOutcomes(combined_payload_source_facts, input, combined_payload_sources, count,
	                                          adapter_scratch.string_match_storage, adapter_scratch.string_matches,
	                                          payload_sources);
	for (idx_t payload_idx = 0; payload_idx < payloads.size(); payload_idx++) {
		auto &descriptor = payload_descriptors[payload_idx];
		auto &lane = *reduction_lanes[payload_idx].runtime_lane;
		auto &plan = payloads[payload_idx].plan;
		if (SljitSkipCountStarPrimitivePayload(
		        descriptor, lane, "SLJIT fused perfect-hash count-star aggregate has unexpected payload")) {
			continue;
		}
		SljitRequireAggregatePayloadPrimitiveLane(
		    lane, "SLJIT fused perfect-hash aggregate primitive lane has unsupported state kind");
		SljitValidateFusedAggregatePayloadPlan(plan, combined_payload_sources, lane.payload_type,
		                                       "SLJIT fused perfect-hash aggregate source is out of range",
		                                       "SLJIT fused perfect-hash aggregate payload is unsupported",
		                                       "SLJIT fused perfect-hash aggregate primitive payload type mismatch");
	}

	bool dictionary_group_contributions_ready = !execute_sel && !groups.empty();
	for (auto &dictionary_group : adapter_scratch.perfect_hash_dictionary_groups) {
		dictionary_group_contributions_ready = dictionary_group_contributions_ready && dictionary_group.contributions;
	}
	const auto native_execute_sel = execute_sel ? execute_sel->data()
	                                            : (dictionary_group_contributions_ready
	                                                   ? nullptr
	                                                   : payload_sources.CanonicalizeCommonSelection(group_sources));
	const auto source_common_sel = !native_execute_sel ? payload_sources.CanonicalizeCommonSourceSelection() : nullptr;
	if (decide_row_streams) {
		adapter_scratch.perfect_hash_row_streams = SljitKeysSeparateInStreams(key_columns, input.size()) ? 1 : 0;
		adapter_scratch.perfect_hash_key_runs = SljitVectorsRepeatInRuns(key_columns, input.size());
	}
	const bool carries_runs =
	    run_carried && run_carried->keys != SljitRunCarriedKeys::NONE && adapter_scratch.perfect_hash_key_runs &&
	    SljitRunCarriedPayloadsFlat(*run_carried, payload_sources, native_execute_sel, source_common_sel) &&
	    (run_carried->keys == SljitRunCarriedKeys::FLAT_OR_SELECTED || !group_sources.HasAnySelection()) &&
	    SljitTryBindRunCarriedComputedKeys(*run_carried, groups, input, count, adapter_scratch);
	group_sources.CompleteSelections();
	// Payload expressions and group keys can expose different physical vector shapes. In particular, numeric payload
	// columns can be flat while compressed string group keys retain dictionary selections. Keep those facts
	// independent: expression lowering only consumes payload facts, group lookup only consumes group facts, and loops
	// that read both consume their explicit conjunction (perfect_hash_inputs_*).
	const bool payload_flat_no_selection = payload_sources.FlatNoSelection(native_execute_sel, source_common_sel);
	const bool payload_all_valid = payload_sources.AllValid();
	const bool payload_flat_all_valid = payload_flat_no_selection && payload_all_valid;
	const bool group_flat_no_selection = group_sources.FlatNoSelection(native_execute_sel);
	const bool group_all_valid = group_sources.AllValid();
	const bool group_flat_all_valid = group_flat_no_selection && group_all_valid;
	const auto group_selection_all_present = group_sources.AllSelectionsPresent();

	SljitNativeVectorInput native_input;
	native_input.execute_sel = native_execute_sel;
	native_input.source_data_array = payload_sources.DataArray();
	native_input.source_sel_array = payload_sources.SelectionArray();
	native_input.source_common_sel = source_common_sel;
	native_input.source_validity_array = payload_sources.ValidityArray();
	native_input.group_data_array = group_sources.DataArray();
	native_input.perfect_hash_dictionary_groups =
	    dictionary_group_contributions_ready ? adapter_scratch.perfect_hash_dictionary_groups.data() : nullptr;
	native_input.group_sel_array = group_sources.SelectionArray();
	native_input.group_validity_array = group_sources.ValidityArray();
	native_input.expression_tree_flat_no_selection = payload_flat_no_selection;
	native_input.expression_tree_flat_all_valid = payload_flat_all_valid;
	native_input.expression_tree_all_valid = payload_all_valid;
	native_input.perfect_hash_group_flat_all_valid = group_flat_all_valid;
	native_input.perfect_hash_group_all_valid = group_all_valid;
	native_input.perfect_hash_inputs_flat_no_selection = payload_flat_no_selection && group_flat_no_selection;
	native_input.perfect_hash_inputs_all_valid = payload_all_valid && group_all_valid;
	native_input.group_selection_all_present = group_selection_all_present;
	native_input.perfect_hash_state_base = layout.data + layout.aggregate_state_offset;
	native_input.perfect_hash_group_is_set = layout.group_is_set;
	native_input.perfect_hash_group_states_marked = layout.group_states_marked;
	native_input.perfect_hash_total_groups = layout.total_groups;
	native_input.perfect_hash_tuple_size = layout.tuple_size;
	native_input.count = count;
	native_input.has_error = false;
	native_input.string_matches = string_matches;
	native_input.keys_repeat = adapter_scratch.perfect_hash_row_streams.GetIndex() != 0;
	native_input.perfect_hash_carries_runs = carries_runs;
	if (carries_runs) {
		const auto payload_validity = payload_sources.ValidityArray();
		native_input.perfect_hash_run_payloads_valid =
		    std::all_of(payload_validity, payload_validity + run_carried->payload_source_count,
		                [](const validity_t *validity) { return !validity; });
	}
	if (group_witness.deferred) {
		auto &marks = *layout.deferred_group_marks;
		marks.pending = true;
		marks.offset = group_witness.offset;
		marks.width = group_witness.width;
	}
	SljitExecuteNativeAggregatePayloadFunction(function, native_input);
}

} // namespace duckdb
