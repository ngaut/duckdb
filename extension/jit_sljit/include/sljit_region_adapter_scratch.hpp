//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_region_adapter_scratch.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_native_runtime.hpp"
#include "sljit_region_executable.hpp"
#include "sljit_region_runtime_source.hpp"
#include "sljit_string_match_results.hpp"
#include "sljit_preaggregated_primitive_scratch.hpp"

namespace duckdb {

struct SljitPerfectHashDictionaryGroupCache {
	string dictionary_id;
	idx_t dictionary_size = 0;
	vector<idx_t> contributions;
	vector<sel_t> active_indices;
	idx_t active_count = 0;
	bool disabled = false;
};

//! A string match's results for the entries of one storage dictionary, kept for the batches that bring it again

struct SljitExpressionAdapterScratch {
	void PrepareExpressionTree(DataChunk &input, const SljitExecutableRegionExpression &expr,
	                           SljitNativeVectorInput &native_input, const SelectionVector *execute_sel, idx_t count) {
		auto &plan = expr.plan;
		auto &source_indices =
		    expr.input_source_indices.empty() ? plan.expression_tree_source_indices : expr.input_source_indices;
		sources.Resize(source_indices.size());
		for (idx_t source_idx = 0; source_idx < source_indices.size(); source_idx++) {
			auto input_index = source_indices[source_idx];
			auto known_not_null = SljitInputSourceKnownNotNull(expr.input_source_not_null, source_idx);
			sources.PrepareTypedExpressionSource(input, input_index, source_idx, execute_sel, count,
			                                     "SLJIT expression-tree source is out of range", known_not_null);
		}
		sources.SetValidityOnly(expr.input_source_validity_only);
		// a batch with the residual's pass table runs the packed prefix and looks its residual up there: the rows that
		// read the matches' own results are only those the packed loops leave, so it binds none
		auto &residual = expr.select_residual;
		auto pass_table = residual.nodes.empty()
		                      ? nullptr
		                      : SljitStringMatchFormulaPassTable(input.data[source_indices[residual.source_index]],
		                                                         sources.DataArray()[residual.source_index], residual,
		                                                         count, residual_pass_storage);
		if (pass_table) {
			// the residual's pass table follows the matches' results
			string_matches.assign(expr.select_string_matches.size() + 1, nullptr);
			string_matches.back() = pass_table;
			native_input.string_matches = string_matches.data();
		} else {
			native_input.string_matches =
			    SljitBindStringMatchResults(expr.select_string_matches, input, source_indices, sources.DataArray(),
			                                count, string_match_storage, string_matches);
			if (!residual.nodes.empty()) {
				string_matches.resize(expr.select_string_matches.size() + 1);
				string_matches.back() = nullptr;
				native_input.string_matches = string_matches.data();
			}
		}
		// a source the select reads only through string matches whose results this batch brings needs no look at its
		// rows' validity: a NULL entry's result is FALSE, which rejects the row as its NULL would. A batch whose
		// residual reads the pass table brings no match results: its rows outside the packed loops compare the strings
		// themselves, and see their NULLs
		for (auto source_idx : expr.select_match_only_sources) {
			bool every_result = native_input.string_matches != nullptr && !pass_table;
			for (idx_t match_idx = 0; every_result && match_idx < expr.select_string_matches.size(); match_idx++) {
				every_result = expr.select_string_matches[match_idx].source_index != source_idx ||
				               native_input.string_matches[match_idx] != nullptr;
			}
			if (every_result) {
				sources.SetValidity(source_idx, nullptr);
			}
		}
		const auto any_selection = sources.HasAnySelection();
		const auto all_valid = sources.AllValid();
		source_can_have_null = !all_valid;
		native_input.source_data_array = sources.DataArray();
		native_input.source_sel_array = sources.SelectionArray();
		native_input.source_validity_array = sources.ValidityArray();
		native_input.expression_tree_flat_no_selection = !execute_sel && !any_selection;
		native_input.expression_tree_flat_all_valid = !execute_sel && !any_selection && all_valid;
		native_input.expression_tree_logical_no_selection = !any_selection;
		native_input.expression_tree_logical_all_valid = !any_selection && all_valid;
		native_input.expression_tree_all_valid = all_valid;
	}

	SljitSourceVectorScratch sources;
	bool source_can_have_null = false;
	//! per string match of a select, its dictionary's results and the pointer the kernel reads
	vector<SljitStringMatchDictionaryCache> string_match_storage;
	SljitStringMatchFormulaCache residual_pass_storage;
	vector<const uint8_t *> string_matches;
	//! The expression's results over the entries of the storage dictionary named by dictionary_result_source_id
	buffer_ptr<DictionaryEntry> dictionary_result;
	string dictionary_result_source_id;
};

struct SljitAggregatePayloadAdapterScratch {
	void PrepareUngrouped(idx_t payload_count) {
		payload_sources.Resize(payload_count);
		aggregate_int64_values.assign(payload_count, nullptr);
		aggregate_hugeint_values.assign(payload_count, nullptr);
		aggregate_double_values.assign(payload_count, nullptr);
		aggregate_state_is_sets.assign(payload_count, nullptr);
		aggregate_row_counts.assign(payload_count, nullptr);
	}

	void PrepareExpressionSources(idx_t source_count) {
		payload_sources.Resize(source_count);
	}

	void PrepareFiltered(idx_t source_count, idx_t payload_count) {
		PrepareExpressionSources(source_count);
		string_matches.clear();
		aggregate_int64_values.assign(payload_count, nullptr);
		aggregate_hugeint_values.assign(payload_count, nullptr);
		aggregate_double_values.assign(payload_count, nullptr);
		aggregate_state_is_sets.assign(payload_count, nullptr);
		aggregate_row_counts.assign(payload_count, nullptr);
	}

	void PrepareGrouped(idx_t payload_count) {
		payload_sources.Resize(payload_count);
	}

	void PreparePerfectHash(idx_t payload_count, idx_t group_count) {
		PrepareGrouped(payload_count);
		group_sources.Resize(group_count);
		perfect_hash_dictionary_group_caches.resize(group_count);
		perfect_hash_dictionary_groups.assign(group_count, SljitPerfectHashDictionaryGroupRuntime());
	}

	DataChunk &PrepareInputVectorGroups(Allocator &allocator,
	                                    const vector<ExecutionRowPointerGroupKeySource> &sources) {
		bool reuse_groups = input_vector_group_types.size() == sources.size();
		if (reuse_groups) {
			for (idx_t source_idx = 0; source_idx < sources.size(); source_idx++) {
				if (input_vector_group_types[source_idx] != sources[source_idx].target_type) {
					reuse_groups = false;
					break;
				}
			}
		}
		if (!reuse_groups) {
			input_vector_group_types.clear();
			input_vector_group_types.reserve(sources.size());
			for (auto &source : sources) {
				input_vector_group_types.push_back(source.target_type);
			}
			if (!input_vector_groups) {
				input_vector_groups = make_uniq<DataChunk>();
			}
			input_vector_groups->Destroy();
			input_vector_groups->Initialize(allocator, input_vector_group_types);
		} else {
			D_ASSERT(input_vector_groups);
			input_vector_groups->Reset();
		}
		return *input_vector_groups;
	}

	SljitSourceVectorScratch payload_sources;
	SljitSourceVectorScratch group_sources;
	vector<SljitPerfectHashDictionaryGroupCache> perfect_hash_dictionary_group_caches;
	vector<SljitPerfectHashDictionaryGroupRuntime> perfect_hash_dictionary_groups;
	//! Whether the perfect-hash update's rows run in interleaved streams (SljitNativeVectorInput::
	//! keys_repeat), decided on the thread's first batch: unset until then
	optional_idx perfect_hash_row_streams;
	//! Whether the perfect-hash update's group keys repeat in runs (SljitNativeVectorInput::perfect_hash_key_runs),
	//! decided with perfect_hash_row_streams
	bool perfect_hash_key_runs = false;
	unique_ptr<DataChunk> input_vector_groups;
	vector<LogicalType> input_vector_group_types;
	//! The group keys of the entries of the storage dictionary dictionary_group_keys_id, and the rows they resolve to
	buffer_ptr<DictionaryEntry> dictionary_group_keys;
	string dictionary_group_keys_id;
	Vector dictionary_group_rows = Vector(LogicalType::POINTER);
	//! The rows of a batch whose dictionary entry had no row yet
	sel_t dictionary_deferred_rows[STANDARD_VECTOR_SIZE];
	vector<int64_t *> aggregate_int64_values;
	vector<hugeint_t *> aggregate_hugeint_values;
	vector<double *> aggregate_double_values;
	vector<bool *> aggregate_state_is_sets;
	vector<idx_t *> aggregate_row_counts;
	//! per string comparison of a filtered kernel, its dictionary's results and the pointer the kernel reads
	vector<SljitStringMatchDictionaryCache> string_match_storage;
	vector<const uint8_t *> string_matches;
	//! per input source of a filtered kernel, whether the batch prepares it as valid
	vector<bool> string_matched_valid_sources;
	//! A dictionary entry kernel's copies of every entry's states (SljitDictionaryEntryAggregate), zero between
	//! batches; per aggregate, the leaf each entry of the dictionary dictionary_entry_choices_id takes, and the scratch
	//! the choosers run in
	vector<hugeint_t> dictionary_entry_states;
	vector<vector<int32_t>> dictionary_entry_choices;
	string dictionary_entry_choices_id;
	SljitExpressionAdapterScratch dictionary_entry_chooser_scratch;
	//! whether the last batch ran by dictionary entry
	bool dictionary_entry_batch = false;
};

struct SljitProjectionAdapterScratch {
	void Prepare(idx_t projection_count, bool track_fused) {
		sources.Resize(projection_count);
		result_data.assign(projection_count, nullptr);
		if (track_fused) {
			fused.assign(projection_count, 0);
		} else {
			fused.clear();
		}
	}

	SljitSourceVectorScratch sources;
	vector<data_ptr_t> result_data;
	vector<uint8_t> fused;
};

} // namespace duckdb
