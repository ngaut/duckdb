//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_grouped_aggregate_input_vector_update_runtime.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/execution/aggregate_hashtable.hpp"
#include "sljit_grouped_aggregate_direct_update_capability_runtime.hpp"
#include "sljit_grouped_aggregate_input_vector_groups.hpp"
#include "sljit_grouped_aggregate_preaggregation_api.hpp"
#include "sljit_grouped_aggregate_state_address_update_runtime.hpp"
#include "sljit_grouped_aggregate_state_runtime.hpp"
#include "sljit_native_binding_runtime.hpp"
#include "sljit_pending_preaggregated_group_batch_runtime.hpp"
#include "sljit_projection_expression_runtime.hpp"
#include "sljit_region_runtime_trace.hpp"
#include "sljit_runtime_batch_runtime.hpp"

namespace duckdb {

static bool TryExecuteDirectInputVectorGroupedTargetPayloadUpdate(
    ExecutionRegionRuntime &runtime, SljitRegionExecutionScratch &scratch, idx_t op_idx, SljitExecutableRegionOp &op,
    DataChunk &payload_input, const vector<ExecutionRowPointerGroupKeySource> &group_sources,
    const vector<idx_t> &payload_source_indices, optional_ptr<const vector<bool>> payload_source_not_null,
    const vector<const ExecutionPrimitiveAggregateUpdateLane *> &payload_lanes,
    const vector<SljitGroupedReductionLaneBinding> &reduction_lanes,
    ExecutionGroupedAggregateStateAddressBinding &grouped_state, SljitAggregatePayloadAdapterScratch &payload_scratch) {
	auto lookup_start = SljitRegionStageStart(runtime);
	const char *lookup_stage_name = "direct_input_vector_group_payload_update";
	const char *lookup_miss_stage_name = "direct_input_vector_group_payload_update_miss";
	ExecutionGroupedAggregateStateTargetBatch targets;
	auto updated =
	    ExecuteSljitRegionRecordedOperation(runtime, op_idx, op.Kind(), lookup_stage_name, lookup_start,
	                                        [&](optional_ptr<ExecutionOperatorStageRecorder> recorder) {
		                                        return grouped_state.state->TryFindOrCreateInputVectorGroupStateTargets(
		                                            payload_input, payload_input.size(), group_sources,
		                                            op.AggregateUpdate().plan.sink_info, targets, recorder);
	                                        });
	scratch.RecordDirectNewAggregateUpdateResult(op_idx, updated);
	if (!updated) {
		RecordSljitRegionStageRuntimePath(runtime, op_idx, op.Kind(), lookup_miss_stage_name, lookup_start);
		return false;
	}
	RecordSljitRegionStageRuntime(runtime, op_idx, op.Kind(), lookup_stage_name, lookup_start);

	auto update_start = SljitRegionStageStart(runtime);
	auto update_state = SljitBuildGroupedStateAddressUpdateState(
	    op, payload_input, payload_lanes, reduction_lanes, payload_scratch,
	    optional_ptr<const vector<idx_t>>(&payload_source_indices), payload_source_not_null);
	SljitExecuteGroupedStateTargetBatch(targets, update_state);
	RecordSljitRegionStageRuntime(runtime, op_idx, op.Kind(), "direct_input_vector_group_payload_target_update",
	                              update_start);
	return true;
}

//! Whether the batch's single group key is a dictionary vector that resolves its groups once per dictionary entry
static bool SljitInputVectorGroupKeyResolvesPerEntry(DataChunk &input,
                                                     const vector<ExecutionRowPointerGroupKeySource> &group_sources) {
	if (group_sources.size() != 1 || !group_sources[0].ready || group_sources[0].HasOutputTransform() ||
	    group_sources[0].source_kind != ExecutionRowPointerGroupKeySourceKind::INPUT_VECTOR ||
	    group_sources[0].input_vector_index >= input.ColumnCount()) {
		return false;
	}
	auto &key = input.data[group_sources[0].input_vector_index];
	return GroupedAggregateHashTable::ResolvesDictionaryGroupsPerEntry(key, input.size()) &&
	       !DictionaryVector::DictionaryId(key).empty();
}

//! A single group key that arrives as a storage dictionary resolves its groups once per dictionary entry: the key
//! is materialized for the dictionary's entries once per dictionary, DuckDB finds or creates the row of each entry the
//! rows use, and the generated update reaches every row's states through the dictionary's selection
static bool SljitTryExecuteDictionaryGroupedAggregateUpdate(
    ExecutionRegionRuntime &runtime, SljitRegionExecutionScratch &scratch, idx_t op_idx, SljitExecutableRegionOp &op,
    DataChunk &payload_input, const vector<ExecutionRowPointerGroupKeySource> &group_sources,
    const vector<idx_t> &payload_source_indices, optional_ptr<const vector<bool>> payload_source_not_null,
    const vector<const ExecutionPrimitiveAggregateUpdateLane *> &payload_lanes,
    const vector<SljitGroupedReductionLaneBinding> &reduction_lanes,
    ExecutionGroupedAggregateStateAddressBinding &grouped_state, SljitAggregatePayloadAdapterScratch &payload_scratch,
    SljitPendingPreaggregatedPrimitiveGroupBatch &pending_preaggregated_groups) {
	if (!op.AggregateUpdate().fused_payload_update.Function() ||
	    !SljitInputVectorGroupKeyResolvesPerEntry(payload_input, group_sources)) {
		return false;
	}
	auto &source = group_sources[0];
	auto &key = payload_input.data[source.input_vector_index];
	if (!SljitCanExecuteDirectGroupedStateAddressPayloadUpdate(scratch, op_idx, op, payload_input, reduction_lanes,
	                                                           nullptr, payload_input.size())) {
		return false;
	}
	const auto &dictionary_id = DictionaryVector::DictionaryId(key);
	if (payload_scratch.dictionary_group_keys_id != dictionary_id) {
		const auto dictionary_size = DictionaryVector::DictionarySize(key).GetIndex();
		DataChunk entries;
		entries.InitializeEmpty(payload_input.GetTypes());
		entries.data[source.input_vector_index].Reference(DictionaryVector::Child(key));
		entries.SetChildCardinality(dictionary_size);
		auto keys = DictionaryVector::CreateReusableDictionary(source.target_type, dictionary_size);
		payload_scratch.dictionary_group_keys_id.clear();
		if (!SljitTryMaterializeInputVectorGroupSource(entries, source, keys->data, dictionary_size, false)) {
			return false;
		}
		keys->data.Flatten();
		keys->id = dictionary_id;
		payload_scratch.dictionary_group_keys = std::move(keys);
		payload_scratch.dictionary_group_keys_id = dictionary_id;
	}
	if (pending_preaggregated_groups.HasPending() &&
	    !SljitFlushPendingPreaggregatedPrimitiveGroups(runtime, scratch, op_idx, op, pending_preaggregated_groups,
	                                                   grouped_state)) {
		return false;
	}
	SljitInvalidateProvenUniqueAppendContract(runtime, op, pending_preaggregated_groups, grouped_state);
	const auto count = payload_input.size();
	auto &groups = payload_scratch.PrepareInputVectorGroups(runtime.GetAllocator(), group_sources);
	groups.data[0].Dictionary(payload_scratch.dictionary_group_keys, DictionaryVector::SelVector(key), count);
	groups.SetChildCardinality(count);
	auto &rows = payload_scratch.dictionary_group_rows;
	auto resolve_rows = [&](GroupRowAddresses mode) {
		auto lookup_start = SljitRegionStageStart(runtime);
		return ExecuteSljitRegionRecordedOperation(runtime, op_idx, op.Kind(), "dictionary_group_rows", lookup_start,
		                                           [&](optional_ptr<ExecutionOperatorStageRecorder> recorder) {
			                                           return grouped_state.state->TryResolveGroupRows(groups, rows,
			                                                                                           mode, recorder);
		                                           });
	};
	auto update_state = SljitBuildGroupedStateAddressUpdateState(
	    op, payload_input, payload_lanes, reduction_lanes, payload_scratch,
	    optional_ptr<const vector<idx_t>>(&payload_source_indices), payload_source_not_null);
	auto update = [&](const sel_t *execute_sel, idx_t update_count) {
		UnifiedVectorFormat row_format;
		rows.ToUnifiedFormat(row_format);
		SljitExecuteGroupedSelectedStateAddressUpdate(UnifiedVectorFormat::GetData<uintptr_t>(row_format),
		                                              row_format.sel->data(), execute_sel, update_count, &update_state);
	};
	// the generic update defers the rows of entries without a row yet, which the scan for new entries then resolves
	// for a replay of just those rows; the typed update needs every entry resolved first
	const bool defer_unresolved =
	    update_state.payload_source_layout != SljitAggregatePayloadSourceLayout::FUSED_COMBINED;
	if (!resolve_rows(defer_unresolved ? GroupRowAddresses::PER_RESOLVED_DISTINCT_VALUE
	                                   : GroupRowAddresses::PER_DISTINCT_VALUE)) {
		return false;
	}
	auto update_start = SljitRegionStageStart(runtime);
	update_state.deferred_rows = defer_unresolved ? payload_scratch.dictionary_deferred_rows : nullptr;
	update(nullptr, count);
	if (update_state.deferred_row_count > 0) {
		const auto deferred_row_count = update_state.deferred_row_count;
		update_state.deferred_rows = nullptr;
		if (!resolve_rows(GroupRowAddresses::PER_DISTINCT_VALUE)) {
			throw InternalException("SLJIT dictionary grouped update lost its grouped state");
		}
		update(payload_scratch.dictionary_deferred_rows, deferred_row_count);
		RecordSljitRegionRuntimePath(runtime, op.Kind(), "dictionary_grouped_update.deferred_rows", deferred_row_count);
	}
	RecordSljitRegionStageRuntime(runtime, op_idx, op.Kind(), "dictionary_group_payload_update", update_start);
	RecordSljitRegionMaterializationElision(runtime, op.Kind(), "dictionary_grouped_update", count);
	return true;
}

//! Keys that repeat in runs resolve their groups once per run: DuckDB finds or creates the row of each run's keys,
//! and the generated update reaches every row's states through its run
static bool SljitTryExecuteRunGroupedAggregateUpdate(
    ExecutionRegionRuntime &runtime, SljitRegionExecutionScratch &scratch, idx_t op_idx, SljitExecutableRegionOp &op,
    DataChunk &payload_input, const vector<ExecutionRowPointerGroupKeySource> &group_sources,
    const vector<idx_t> &payload_source_indices, optional_ptr<const vector<bool>> payload_source_not_null,
    const vector<const ExecutionPrimitiveAggregateUpdateLane *> &payload_lanes,
    const vector<SljitGroupedReductionLaneBinding> &reduction_lanes,
    ExecutionGroupedAggregateStateAddressBinding &grouped_state, SljitAggregatePayloadAdapterScratch &payload_scratch,
    SljitPendingPreaggregatedPrimitiveGroupBatch &pending_preaggregated_groups) {
	if (!SljitGroupKeyRunsResolveOnce(op, group_sources) ||
	    !SljitCanExecuteDirectGroupedStateAddressPayloadUpdate(scratch, op_idx, op, payload_input, reduction_lanes,
	                                                           nullptr, payload_input.size())) {
		return false;
	}
	vector<reference<Vector>> keys;
	for (auto &source : group_sources) {
		if (source.input_vector_index >= payload_input.ColumnCount()) {
			return false;
		}
		keys.push_back(payload_input.data[source.input_vector_index]);
	}
	auto &runs = scratch.AggregateGroupKeyRuns(op_idx);
	auto &run_strategy = pending_preaggregated_groups.run_strategy;
	if (!SljitPrepareGroupKeyRunStarts(payload_input, keys, run_strategy, runs)) {
		return false;
	}
	DataChunk *groups = nullptr;
	if (!SljitTryBuildInputVectorGroups(runtime, payload_scratch, runs.start_rows, group_sources, groups, false) ||
	    !groups || groups->size() != runs.count) {
		return false;
	}
	if (pending_preaggregated_groups.HasPending() &&
	    !SljitFlushPendingPreaggregatedPrimitiveGroups(runtime, scratch, op_idx, op, pending_preaggregated_groups,
	                                                   grouped_state)) {
		return false;
	}
	SljitInvalidateProvenUniqueAppendContract(runtime, op, pending_preaggregated_groups, grouped_state);
	auto lookup_start = SljitRegionStageStart(runtime);
	const auto resolved = ExecuteSljitRegionRecordedOperation(
	    runtime, op_idx, op.Kind(), "run_group_rows", lookup_start,
	    [&](optional_ptr<ExecutionOperatorStageRecorder> recorder) {
		    return grouped_state.state->TryResolveGroupRows(*groups, runs.run_state_addresses,
		                                                    GroupRowAddresses::PER_DISTINCT_VALUE, recorder);
	    });
	if (!resolved) {
		throw InternalException("SLJIT run grouped update could not resolve its run groups");
	}
	runs.run_state_addresses.Flatten(runs.count);
	auto update_start = SljitRegionStageStart(runtime);
	auto update_state = SljitBuildGroupedStateAddressUpdateState(
	    op, payload_input, payload_lanes, reduction_lanes, payload_scratch,
	    optional_ptr<const vector<idx_t>>(&payload_source_indices), payload_source_not_null);
	update_state.keys_repeat = SljitRunsSeparateInStreams(runs);
	update_state.state_address_runs = true;
	SljitExecuteGroupedSelectedStateAddressUpdate(FlatVector::GetData<uintptr_t>(runs.run_state_addresses),
	                                              runs.row_runs.data(), nullptr, payload_input.size(), &update_state);
	RecordSljitRegionStageRuntime(runtime, op_idx, op.Kind(), "run_group_payload_update", update_start);
	RecordSljitRegionRuntimePath(runtime, op.Kind(), "resolve_run_state_addresses", payload_input.size());
	return true;
}

//! The stage's chunk, initialized again when a column's type differs from type_at's
template <class TYPE_AT>
static DataChunk &SljitPayloadStageChunk(Allocator &allocator, unique_ptr<DataChunk> &chunk, idx_t column_count,
                                         const TYPE_AT &type_at) {
	bool matches = chunk && chunk->ColumnCount() == column_count;
	for (idx_t column_idx = 0; matches && column_idx < column_count; column_idx++) {
		matches = chunk->data[column_idx].GetType() == type_at(column_idx);
	}
	if (!matches) {
		vector<LogicalType> types;
		for (idx_t column_idx = 0; column_idx < column_count; column_idx++) {
			types.push_back(type_at(column_idx));
		}
		chunk.reset();
		SljitInitializeScratchChunk(allocator, types, chunk);
	}
	return *chunk;
}

//! Produces the aggregate's payload lanes as the stage's chunk: the input columns as they are, then each computed lane
//! from its vector kernel over the payloads' combined slots (slot_columns maps them to input columns). Returns the
//! chunk and sets each aggregate's lane column
static DataChunk &SljitProduceAggregatePayloadStage(ExecutionRegionRuntime &runtime,
                                                    SljitRegionExecutionScratch &scratch, idx_t op_idx,
                                                    SljitExecutableAggregatePayloadStage &stage, DataChunk &input,
                                                    const vector<idx_t> &slot_columns,
                                                    const vector<idx_t> *&lane_columns) {
	D_ASSERT(slot_columns.size() == stage.slot_count);
	auto &allocator = runtime.GetAllocator();
	auto &slots = SljitPayloadStageChunk(
	    allocator, scratch.AggregatePayloadStageSlots(op_idx), stage.slot_count,
	    [&](idx_t slot) -> const LogicalType & { return input.data[slot_columns[slot]].GetType(); });
	slots.Reset();
	for (idx_t slot = 0; slot < stage.slot_count; slot++) {
		slots.data[slot].Reference(input.data[slot_columns[slot]]);
	}
	slots.SetCardinalityUnsafe(input.size());

	const auto input_columns = input.ColumnCount();
	auto &staged =
	    SljitPayloadStageChunk(allocator, scratch.AggregatePayloadStageChunk(op_idx),
	                           input_columns + stage.computed.size(), [&](idx_t column_idx) -> const LogicalType & {
		                           return column_idx < input_columns
		                                      ? input.data[column_idx].GetType()
		                                      : stage.computed[column_idx - input_columns].plan.return_type;
	                           });
	staged.Reset();
	for (idx_t column_idx = 0; column_idx < input_columns; column_idx++) {
		staged.data[column_idx].Reference(input.data[column_idx]);
	}
	for (idx_t lane_idx = 0; lane_idx < stage.computed.size(); lane_idx++) {
		SljitExecuteProjectionExpression(stage.computed[lane_idx], slots, staged.data[input_columns + lane_idx],
		                                 nullptr, input.size(), scratch.AggregatePayloadStageLane(op_idx, lane_idx),
		                                 &runtime);
	}
	staged.SetCardinalityUnsafe(input.size());

	auto &columns = scratch.AggregatePayloadStageColumns(op_idx);
	columns.clear();
	for (auto source : stage.lane_sources) {
		columns.push_back(source == DConstants::INVALID_INDEX ? source
		                  : source < stage.slot_count         ? slot_columns[source]
		                                                      : input_columns + (source - stage.slot_count));
	}
	lane_columns = &columns;
	return staged;
}

//! The input followed by the group keys its sources compute, and the sources that read those as they are
static bool SljitMaterializeInputVectorGroupKeys(ExecutionRegionRuntime &runtime,
                                                 SljitAggregatePayloadAdapterScratch &payload_scratch, DataChunk &input,
                                                 const vector<ExecutionRowPointerGroupKeySource> &group_sources,
                                                 DataChunk &keyed_input,
                                                 vector<ExecutionRowPointerGroupKeySource> &keyed_sources) {
	DataChunk *groups = nullptr;
	if (!SljitTryBuildInputVectorGroups(runtime, payload_scratch, input, group_sources, groups, false)) {
		return false;
	}
	const auto input_columns = input.ColumnCount();
	auto types = input.GetTypes();
	const auto group_types = groups->GetTypes();
	types.insert(types.end(), group_types.begin(), group_types.end());
	keyed_input.InitializeEmpty(types);
	for (idx_t column_idx = 0; column_idx < input_columns; column_idx++) {
		keyed_input.data[column_idx].Reference(input.data[column_idx]);
	}
	keyed_sources.resize(group_sources.size());
	for (idx_t group_idx = 0; group_idx < group_sources.size(); group_idx++) {
		const auto column_idx = input_columns + group_idx;
		keyed_input.data[column_idx].Reference(groups->data[group_idx]);
		SljitInitializeInputVectorGroupKeySource(column_idx, types[column_idx], types[column_idx],
		                                         keyed_sources[group_idx]);
		keyed_sources[group_idx].ready = true;
	}
	keyed_input.SetCardinalityUnsafe(input.size());
	return true;
}

static bool SljitTryExecuteInputVectorGroupedAggregateUpdate(
    ExecutionRegionRuntime &runtime, SljitRegionExecutionScratch &scratch, idx_t op_idx, SljitExecutableRegionOp &op,
    DataChunk &payload_input, const vector<ExecutionRowPointerGroupKeySource> &group_sources,
    const vector<idx_t> &payload_source_indices, optional_ptr<const vector<bool>> payload_source_not_null,
    SljitAggregatePayloadSourceLayout payload_source_layout,
    const vector<const ExecutionPrimitiveAggregateUpdateLane *> &payload_lanes,
    ExecutionGroupedAggregateStateAddressBinding &grouped_state, SljitAggregatePayloadAdapterScratch &payload_scratch,
    string &failure_reason, SljitPendingPreaggregatedPrimitiveGroupBatch &pending_preaggregated_groups) {
	auto record_unsupported = [&](const char *reason) {
		failure_reason = reason;
		RecordSljitRegionRuntimePath(runtime, op.Kind(), "direct_input_vector_grouped_update_unsupported.", reason,
		                             payload_input.size());
	};
	auto &sink_info = op.AggregateUpdate().plan.sink_info;
	auto &reduction_lanes = scratch.GroupedReductionLanes(op_idx, sink_info.contract,
	                                                      op.AggregateUpdate().payload_descriptors, payload_lanes);
	if (group_sources.empty() || group_sources.size() != sink_info.groups.size() || !grouped_state.ready ||
	    !grouped_state.state) {
		record_unsupported("shape");
		return false;
	}
	bool has_group_output_transform = false;
	for (auto &source : group_sources) {
		has_group_output_transform = has_group_output_transform || source.HasOutputTransform();
	}
	if (group_sources.size() == 1 && !pending_preaggregated_groups.ConfigureGroupOutputTransform(group_sources[0])) {
		record_unsupported("group_output_transform");
		return false;
	}
	const bool direct_payload_sources = payload_source_layout == SljitAggregatePayloadSourceLayout::DIRECT_PER_LANE;
	// keys whose runs are keyed by their ordinals or resolve once each take their runs, when a batch shows them,
	// instead of resolving their groups per dictionary entry. Keys without runs may go to DuckDB, except a storage
	// dictionary's, whose groups resolve once per entry
	bool ordinal_runs = false;
	if ((direct_payload_sources && SljitGroupKeyTupleRunsSupported(op, group_sources)) ||
	    SljitGroupKeyRunsResolveOnce(op, group_sources)) {
		auto &strategy = pending_preaggregated_groups.run_strategy;
		if (strategy == SljitPendingRunStrategy::UNDECIDED) {
			if (SljitInputVectorGroupKeysHaveProfitableRuns(op, payload_input, group_sources)) {
				strategy = SljitPendingRunStrategy::STREAMING;
			} else {
				strategy = SljitInputVectorGroupKeyResolvesPerEntry(payload_input, group_sources)
				               ? SljitPendingRunStrategy::DICTIONARY
				               : SljitPendingRunStrategy::BUFFERED;
			}
		}
		ordinal_runs = strategy == SljitPendingRunStrategy::STREAMING;
	}
	if (!ordinal_runs &&
	    SljitTryExecuteDictionaryGroupedAggregateUpdate(
	        runtime, scratch, op_idx, op, payload_input, group_sources, payload_source_indices, payload_source_not_null,
	        payload_lanes, reduction_lanes, grouped_state, payload_scratch, pending_preaggregated_groups)) {
		return true;
	}

	const bool count_one_payload =
	    direct_payload_sources && SljitInputVectorCountPayloadIsCountOne(payload_input, payload_source_indices);
	const bool descriptor_count_one_payload = direct_payload_sources && payload_source_indices.size() == 1 &&
	                                          payload_source_indices[0] == DConstants::INVALID_INDEX;
	SljitPrimitiveCountOneUpdateState count_one_update {scratch.AggregateCountOneLane(op_idx).get()};
	// The lane shape is bound once; whether this batch actually supplies ones remains a data-dependent fact.
	const bool count_one_update_ready = count_one_payload && count_one_update.lane;
	if (payload_source_layout == SljitAggregatePayloadSourceLayout::FUSED_COMBINED) {
		auto pending_preaggregate_start = SljitRegionStageStart(runtime);
		if (SljitTryPreaggregateInputVectorFusedAffinePrimitiveGroupsIntoPending(
		        runtime, scratch, op_idx, op, payload_input, group_sources, payload_source_indices, payload_lanes,
		        grouped_state, pending_preaggregated_groups)) {
			RecordSljitRegionStageRuntime(runtime, op_idx, op.Kind(),
			                              "local_preaggregate_input_vector_pending_fused_affine_primitive_group_runs",
			                              pending_preaggregate_start);
			RecordSljitRegionMaterializationElision(
			    runtime, op.Kind(), "direct_input_vector_pending_fused_affine_preaggregated_grouped_update",
			    payload_input.size());
			return true;
		}
	}
	if (direct_payload_sources) {
		auto pending_preaggregate_start = SljitRegionStageStart(runtime);
		if (SljitTryPreaggregateInputVectorPrimitiveGroupsIntoPending(
		        runtime, scratch, op_idx, op, payload_input, group_sources, payload_source_indices, payload_lanes,
		        grouped_state, pending_preaggregated_groups)) {
			RecordSljitRegionStageRuntime(runtime, op_idx, op.Kind(),
			                              "local_preaggregate_input_vector_pending_primitive_group_runs",
			                              pending_preaggregate_start);
			RecordSljitRegionMaterializationElision(
			    runtime, op.Kind(), "direct_input_vector_pending_preaggregated_grouped_update", payload_input.size());
			return true;
		}
	}
	auto &payload_stage = op.AggregateUpdate().payload_stage;
	if (payload_stage.Ready() && payload_source_layout == SljitAggregatePayloadSourceLayout::FUSED_COMBINED &&
	    payload_source_indices.size() == payload_stage.slot_count) {
		auto stage_start = SljitRegionStageStart(runtime);
		const vector<idx_t> *lane_columns = nullptr;
		auto &staged = SljitProduceAggregatePayloadStage(runtime, scratch, op_idx, payload_stage, payload_input,
		                                                 payload_source_indices, lane_columns);
		RecordSljitRegionStageRuntime(runtime, op_idx, op.Kind(), "aggregate_payload_stage", stage_start);
		auto pending_preaggregate_start = SljitRegionStageStart(runtime);
		if (SljitTryPreaggregateInputVectorPrimitiveGroupsIntoPending(runtime, scratch, op_idx, op, staged,
		                                                              group_sources, *lane_columns, payload_lanes,
		                                                              grouped_state, pending_preaggregated_groups)) {
			RecordSljitRegionStageRuntime(runtime, op_idx, op.Kind(),
			                              "local_preaggregate_payload_stage_pending_primitive_group_runs",
			                              pending_preaggregate_start);
			RecordSljitRegionMaterializationElision(
			    runtime, op.Kind(), "payload_stage_pending_preaggregated_grouped_update", payload_input.size());
			return true;
		}
	}
	if (SljitTryExecuteRunGroupedAggregateUpdate(
	        runtime, scratch, op_idx, op, payload_input, group_sources, payload_source_indices, payload_source_not_null,
	        payload_lanes, reduction_lanes, grouped_state, payload_scratch, pending_preaggregated_groups)) {
		return true;
	}

	// The paths below look groups up in the table instead of appending them, which voids any proven-unique append
	// the pending batch established; the batch must stop claiming it once one of them has updated the table.
	if (!SljitFlushPendingPreaggregatedPrimitiveGroups(runtime, scratch, op_idx, op, pending_preaggregated_groups,
	                                                   grouped_state)) {
		record_unsupported("pending_preaggregated_flush");
		return false;
	}
	SljitInvalidateProvenUniqueAppendContract(runtime, op, pending_preaggregated_groups, grouped_state);

	// only the pending runs replay a key's output transform: a lookup takes the key it computes, NULLs included
	DataChunk keyed_input;
	vector<ExecutionRowPointerGroupKeySource> keyed_sources;
	if (has_group_output_transform &&
	    !SljitMaterializeInputVectorGroupKeys(runtime, payload_scratch, payload_input, group_sources, keyed_input,
	                                          keyed_sources)) {
		record_unsupported("group_output_transform");
		return false;
	}
	auto &lookup_input = has_group_output_transform ? keyed_input : payload_input;
	auto &lookup_sources = has_group_output_transform ? keyed_sources : group_sources;

	bool updated = false;
	if (count_one_update_ready) {
		auto stage_start = SljitRegionStageStart(runtime);
		ExecutionGroupedAggregateStateTargetBatch targets;
		updated = ExecuteSljitRegionRecordedOperation(
		    runtime, op_idx, op.Kind(), "input_vector_group_targets.count_one_lookup", stage_start,
		    [&](optional_ptr<ExecutionOperatorStageRecorder> recorder) {
			    return grouped_state.state->TryFindOrCreateInputVectorGroupStateTargets(
			        lookup_input, lookup_input.size(), lookup_sources, sink_info, targets, recorder);
		    });
		scratch.RecordDirectNewAggregateUpdateResult(op_idx, updated);
		RecordSljitRegionStageRuntimePath(runtime, op_idx, op.Kind(),
		                                  updated ? "input_vector_group_targets.count_one_lookup"
		                                          : "input_vector_group_targets.count_one_lookup_miss",
		                                  stage_start);
		if (updated) {
			auto update_start = SljitRegionStageStart(runtime);
			ExecuteSljitPrimitiveCountOneTargetBatch(targets, count_one_update);
			RecordSljitRegionStageRuntime(runtime, op_idx, op.Kind(), "input_vector_group_targets.count_one_update",
			                              update_start);
			RecordSljitRegionMaterializationElision(runtime, op.Kind(), "input_vector_group_targets.count_one_update",
			                                        lookup_input.size());
			return true;
		}
		if (descriptor_count_one_payload) {
			failure_reason = "count_one_update";
			return false;
		}
	} else if (descriptor_count_one_payload) {
		record_unsupported("count_one_shape");
		return false;
	}

	if (op.AggregateUpdate().fused_payload_update.Function()) {
		if (!SljitCanExecuteDirectGroupedStateAddressPayloadUpdate(scratch, op_idx, op, lookup_input, reduction_lanes,
		                                                           nullptr, lookup_input.size())) {
			record_unsupported("state_address_payload_shape");
		}
		updated = TryExecuteDirectInputVectorGroupedTargetPayloadUpdate(
		    runtime, scratch, op_idx, op, lookup_input, lookup_sources, payload_source_indices, payload_source_not_null,
		    payload_lanes, reduction_lanes, grouped_state, payload_scratch);
		if (updated) {
			return true;
		}
		failure_reason = "state_address_target_payload_update";
	}
	scratch.RecordDirectNewAggregateUpdateResult(op_idx, false);
	return false;
}

static bool SljitTryExecuteNativeInputVectorGroupedAggregateUpdate(
    ExecutionRegionRuntime &runtime, ExecutionOperatorRuntime &native_runtime, SljitRegionExecutionScratch &scratch,
    idx_t op_idx, SljitExecutableRegionOp &op, DataChunk &payload_input,
    const vector<ExecutionRowPointerGroupKeySource> &group_sources, const vector<idx_t> &payload_source_indices,
    SljitAggregatePayloadSourceLayout payload_source_layout, string &failure_reason,
    SljitPendingPreaggregatedPrimitiveGroupBatch &pending_preaggregated_groups,
    optional_ptr<const vector<bool>> payload_source_not_null) {
	auto &binding = SljitBindRecordedNativeSink(
	    runtime, native_runtime, scratch, op_idx, op.Kind(), payload_input, op.AggregateUpdate().plan.sink_info,
	    "aggregate-update-runtime-binding-failed", "SLJIT aggregate update sink");
	if (!binding.ready || !binding.aggregate_update.ready || !binding.aggregate_update.primitive.ready ||
	    !binding.aggregate_update.grouped_state.ready || !binding.aggregate_update.grouped_state.state ||
	    !op.AggregateUpdate().plan.generated_update) {
		failure_reason = "binding";
		return false;
	}
	auto &aggregates = op.AggregateUpdate().plan.sink_info.aggregates;
	if (aggregates.size() != op.AggregateUpdate().payloads.size()) {
		failure_reason = "payload_count";
		return false;
	}
	auto &payload_lanes = scratch.AggregatePayloadLanes(op_idx, op.AggregateUpdate().payload_descriptors,
	                                                    binding.aggregate_update.primitive);
	auto &payload_scratch = scratch.AggregatePayloadScratch(op_idx);
	if (!SljitTryExecuteInputVectorGroupedAggregateUpdate(
	        runtime, scratch, op_idx, op, payload_input, group_sources, payload_source_indices, payload_source_not_null,
	        payload_source_layout, payload_lanes, binding.aggregate_update.grouped_state, payload_scratch,
	        failure_reason, pending_preaggregated_groups)) {
		return false;
	}
	return true;
}

} // namespace duckdb
