//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_aggregate_filtered_payload_runtime.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_aggregate_payload_lane_runtime.hpp"
#include "sljit_projection_expression_runtime.hpp"
#include "sljit_region_runtime_state.hpp"

namespace duckdb {

//! A constant leaf's integer, raw as its physical type stores it (a DECIMAL's unscaled value)
static int64_t SljitDictionaryEntryConstant(const Value &constant) {
	switch (constant.type().InternalType()) {
	case PhysicalType::INT8:
		return constant.GetValueUnsafe<int8_t>();
	case PhysicalType::INT16:
		return constant.GetValueUnsafe<int16_t>();
	case PhysicalType::INT32:
		return constant.GetValueUnsafe<int32_t>();
	case PhysicalType::INT64:
		return constant.GetValueUnsafe<int64_t>();
	default:
		throw InternalException("SLJIT dictionary entry aggregate constant is not an integer");
	}
}

//! Runs the kernel's aggregates by dictionary entry (SljitDictionaryEntryAggregate) where the batch brings their entry
//! source as a storage dictionary whose entries are few beside the batch's rows (adding up an entry's states costs
//! about what a row's update does); false where it does not
static bool SljitTryExecuteDictionaryEntryAggregate(SljitDictionaryEntryAggregate &entry,
                                                    const vector<idx_t> &source_indices,
                                                    const vector<const ExecutionPrimitiveAggregateUpdateLane *> &lanes,
                                                    DataChunk &input, const SelectionVector *execute_sel, idx_t count,
                                                    SljitAggregatePayloadAdapterScratch &scratch) {
	static constexpr idx_t ROWS_PER_ENTRY = 16;
	auto &entry_vector = input.data[source_indices[entry.entry_source]];
	if (entry_vector.GetVectorType() != VectorType::DICTIONARY_VECTOR) {
		return false;
	}
	const auto dictionary_size = DictionaryVector::DictionarySize(entry_vector);
	const auto &dictionary_id = DictionaryVector::DictionaryId(entry_vector);
	if (!dictionary_size.IsValid() || dictionary_id.empty()) {
		return false;
	}
	const auto entry_count = dictionary_size.GetIndex();
	const auto entry_sel = DictionaryVector::SelVector(entry_vector).data();
	if (entry_count > SljitDictionaryEntryAggregate::MAX_ENTRIES || entry_count * ROWS_PER_ENTRY > count ||
	    !entry_sel) {
		return false;
	}
	if (lanes.size() != entry.choosers.size()) {
		throw InternalException("SLJIT dictionary entry aggregate lane count mismatch");
	}

	// the leaf each entry takes, per aggregate, once per dictionary
	if (scratch.dictionary_entry_choices_id != dictionary_id) {
		DataChunk entries;
		entries.InitializeEmpty({entry_vector.GetType()});
		Vector entry_values(DictionaryVector::Child(entry_vector), 0, entry_count);
		entries.data[0].Reference(entry_values);
		entries.SetChildCardinality(entry_count);
		scratch.dictionary_entry_choices.resize(entry.choosers.size());
		for (idx_t aggregate_idx = 0; aggregate_idx < entry.choosers.size(); aggregate_idx++) {
			if (lanes[aggregate_idx]->kind == AggregatePrimitiveUpdateKind::COUNT_STAR) {
				continue;
			}
			Vector choices(LogicalType::INTEGER, entry_count);
			SljitExecuteProjectionExpression(entry.choosers[aggregate_idx], entries, choices, nullptr, entry_count,
			                                 scratch.dictionary_entry_chooser_scratch, nullptr);
			UnifiedVectorFormat format;
			choices.ToUnifiedFormat(entry_count, format);
			auto data = UnifiedVectorFormat::GetData<int32_t>(format);
			auto &result = scratch.dictionary_entry_choices[aggregate_idx];
			result.resize(entry_count);
			for (idx_t entry_idx = 0; entry_idx < entry_count; entry_idx++) {
				const auto choice_idx = format.sel->get_index(entry_idx);
				if (!format.validity.RowIsValid(choice_idx)) {
					throw InternalException("SLJIT dictionary entry aggregate chose no leaf");
				}
				result[entry_idx] = data[choice_idx];
			}
		}
		scratch.dictionary_entry_choices_id = dictionary_id;
	}

	auto &sources = scratch.payload_sources;
	sources.Resize(entry.sources.size());
	for (idx_t source_idx = 0; source_idx < entry.sources.size(); source_idx++) {
		sources.PrepareTypedExpressionSource(input, source_indices[entry.sources[source_idx]], source_idx, execute_sel,
		                                     count, "SLJIT dictionary entry aggregate source is out of range",
		                                     SljitInputSourceKnownNotNull(entry.sources_not_null, source_idx));
	}
	const auto state_words = SljitDictionaryEntryAggregate::MAX_ENTRIES * entry.EntryStride() / sizeof(hugeint_t);
	if (scratch.dictionary_entry_states.size() < state_words) {
		scratch.dictionary_entry_states.assign(state_words, hugeint_t(0));
	}
	const auto states = reinterpret_cast<data_ptr_t>(scratch.dictionary_entry_states.data());

	// the entry index is read at the logical row, so the sources keep their own selections
	SljitNativeVectorInput native_input;
	const auto any_selection = sources.HasAnySelection();
	const auto all_valid = sources.AllValid();
	native_input.execute_sel = execute_sel ? execute_sel->data() : nullptr;
	native_input.source_data_array = sources.DataArray();
	native_input.source_sel_array = sources.SelectionArray();
	native_input.source_validity_array = sources.ValidityArray();
	native_input.expression_tree_flat_no_selection = !execute_sel && !any_selection;
	native_input.expression_tree_flat_all_valid = !execute_sel && !any_selection && all_valid;
	native_input.expression_tree_logical_no_selection = !any_selection;
	native_input.expression_tree_logical_all_valid = !any_selection && all_valid;
	native_input.expression_tree_all_valid = all_valid;
	native_input.aggregate_state_address_sel = entry_sel;
	native_input.perfect_hash_state_base = states;
	native_input.count = count;
	native_input.has_error = false;
	SljitExecuteNativeAggregatePayloadFunction(entry.compiled.Function(), native_input);

	// each aggregate adds, per entry, the states of the leaf it takes there; the copies are zeroed for the next batch
	auto entry_state = [&](idx_t bank, idx_t entry_idx, idx_t offset) {
		return states + entry_idx * entry.EntryStride() + bank * entry.entry_size + offset;
	};
	// an entry that keeps nothing of its rows reads as taking one: it adds only its lanes' states, which hold zeros
	// where it took no row, and no constant other than 0 under a SUM
	using Rows = SljitDictionaryEntryAggregate::Rows;
	auto &batch = entry.batch_rows[all_valid ? 0 : 1];
	int64_t entry_rows[SljitDictionaryEntryAggregate::MAX_ENTRIES];
	int64_t taken_rows = 0;
	for (idx_t entry_idx = 0; entry_idx < entry_count; entry_idx++) {
		entry_rows[entry_idx] = batch.rows == Rows::NONE ? 1 : 0;
		for (idx_t bank = 0; batch.rows != Rows::NONE && bank < SljitDictionaryEntryAggregate::BANKS; bank++) {
			auto rows = entry_state(bank, entry_idx, entry.rows_offset);
			entry_rows[entry_idx] += batch.rows == Rows::COUNT ? Load<int64_t>(rows) : Load<uint8_t>(rows);
		}
		taken_rows += entry_rows[entry_idx];
	}
	// where the entries do not count their rows, the count only tells whether an aggregate took any: the batch's rows
	// stand in when no predicate rejected any
	if (batch.rows == Rows::NONE) {
		taken_rows = NumericCast<int64_t>(count);
	}
	for (idx_t aggregate_idx = 0; aggregate_idx < lanes.size(); aggregate_idx++) {
		auto &lane = *lanes[aggregate_idx];
		*lane.row_count += NumericCast<idx_t>(taken_rows);
		if (lane.kind == AggregatePrimitiveUpdateKind::COUNT_STAR) {
			*lane.sum_int64_value += taken_rows;
			continue;
		}
		bool is_set = false;
		auto &choices = scratch.dictionary_entry_choices[aggregate_idx];
		for (idx_t entry_idx = 0; entry_idx < entry_count; entry_idx++) {
			const auto rows = entry_rows[entry_idx];
			if (rows == 0) {
				continue;
			}
			const auto leaf_idx = NumericCast<idx_t>(choices[entry_idx]);
			auto &leaf = *entry.leaves[leaf_idx];
			if (leaf.kind == ExecutionExpressionIRKind::CONSTANT) {
				if (leaf.constant.IsNull()) {
					continue;
				}
				is_set = true;
				switch (lane.kind) {
				case AggregatePrimitiveUpdateKind::COUNT:
					*lane.sum_int64_value += rows;
					break;
				case AggregatePrimitiveUpdateKind::SUM_INT64:
					*lane.sum_int64_value += SljitDictionaryEntryConstant(leaf.constant) * rows;
					break;
				default:
					D_ASSERT(lane.kind == AggregatePrimitiveUpdateKind::SUM_HUGEINT);
					*lane.sum_hugeint_value += hugeint_t(SljitDictionaryEntryConstant(leaf.constant)) * hugeint_t(rows);
					break;
				}
				continue;
			}
			auto &entry_lane = entry.lanes[entry.aggregate_leaf_lanes[aggregate_idx][leaf_idx]];
			const auto value_offset = entry_lane.state_offset + entry_lane.descriptor.state_value_offset;
			const auto is_set_offset = entry_lane.state_offset + entry_lane.descriptor.state_is_set_offset;
			is_set = is_set || !batch.leaf_may_be_null[leaf_idx];
			for (idx_t bank = 0; bank < SljitDictionaryEntryAggregate::BANKS; bank++) {
				switch (lane.kind) {
				case AggregatePrimitiveUpdateKind::COUNT:
					*lane.sum_int64_value += Load<int64_t>(entry_state(bank, entry_idx, value_offset));
					break;
				case AggregatePrimitiveUpdateKind::SUM_INT64:
					*lane.sum_int64_value += Load<int64_t>(entry_state(bank, entry_idx, value_offset));
					is_set = is_set || Load<bool>(entry_state(bank, entry_idx, is_set_offset));
					break;
				default:
					*lane.sum_hugeint_value += Load<hugeint_t>(entry_state(bank, entry_idx, value_offset));
					is_set = is_set || Load<bool>(entry_state(bank, entry_idx, is_set_offset));
					break;
				}
			}
		}
		if (is_set && lane.kind != AggregatePrimitiveUpdateKind::COUNT) {
			*lane.state_is_set = true;
		}
	}
	memset(states, 0, entry_count * entry.EntryStride());
	scratch.dictionary_entry_batch = true;
	return true;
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

	adapter_scratch.dictionary_entry_batch = false;
	if (source_facts.dictionary_entry_aggregate &&
	    SljitTryExecuteDictionaryEntryAggregate(*source_facts.dictionary_entry_aggregate, source_indices, lanes, input,
	                                            execute_sel, count, adapter_scratch)) {
		return;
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
	native_input.string_matches =
	    SljitBindStringMatchResults(source_facts.string_matches, input, source_indices, payload_sources.DataArray(),
	                                count, adapter_scratch.string_match_storage, adapter_scratch.string_matches);
	if (!source_facts.string_matches.empty()) {
		auto &results = adapter_scratch.string_matches;
		for (idx_t match_idx = 0; match_idx < results.size(); match_idx++) {
			auto &match = source_facts.string_matches[match_idx];
			auto &source = input.data[source_indices[match.source_index]];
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
