#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/execution/aggregate/radix_ht_sink_state.hpp"
#include "duckdb/execution/execution_aggregate_runtime.hpp"
#include "duckdb/execution/execution_operator_runtime.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"

#include <chrono>

namespace duckdb {

static constexpr double RADIX_HT_SKIP_LOOKUP_UNIQUE_PERCENTAGE_THRESHOLD = 0.95;

static std::chrono::steady_clock::time_point RadixTraceStart(optional_ptr<ExecutionOperatorStageRecorder> recorder) {
	return recorder ? std::chrono::steady_clock::now() : std::chrono::steady_clock::time_point();
}

static void RecordRadixTraceStage(optional_ptr<ExecutionOperatorStageRecorder> recorder, const string &stage,
                                  std::chrono::steady_clock::time_point start) {
	if (!recorder) {
		return;
	}
	auto end = std::chrono::steady_clock::now();
	auto elapsed = std::chrono::duration_cast<std::chrono::microseconds>(end - start).count();
	recorder->RecordStageRuntime(stage, elapsed);
}

static bool
RadixValidateStateAddressCallbackUpdate(const ExecutionRegionAggregateSinkInfo &sink_info,
                                        ExecutionGroupedAggregateStateAddressUpdateFunction update_function) {
	return update_function && sink_info.Kind() == ExecutionRegionSinkKind::HASH_AGGREGATE_UPDATE &&
	       sink_info.contract.grouped_state_layout_ready;
}

static bool
RadixValidateStateAddressCallbackUpdate(const ExecutionRegionAggregateSinkInfo &sink_info,
                                        ExecutionGroupedAggregateStateSelectedAddressUpdateFunction update_function) {
	return update_function && sink_info.Kind() == ExecutionRegionSinkKind::HASH_AGGREGATE_UPDATE &&
	       sink_info.contract.grouped_state_layout_ready;
}

static bool RadixValidateStateTargetLookup(const ExecutionRegionAggregateSinkInfo &sink_info) {
	return sink_info.Kind() == ExecutionRegionSinkKind::HASH_AGGREGATE_UPDATE &&
	       sink_info.contract.grouped_state_layout_ready;
}

static const uintptr_t *RadixStateAddressSpan(Vector &addresses) {
	D_ASSERT(addresses.GetVectorType() == VectorType::FLAT_VECTOR);
	return FlatVector::GetData<uintptr_t>(addresses);
}

void RadixPartitionedHashTable::PopulateGroupChunk(DataChunk &group_chunk, DataChunk &input_chunk,
                                                   const SelectionVector &selection, idx_t count) const {
	idx_t chunk_index = 0;
	for (auto &group_idx : grouping_set) {
		auto &group = op.groups[group_idx];
		D_ASSERT(group->GetExpressionType() == ExpressionType::BOUND_REF);
		auto &bound_ref_expr = group->Cast<BoundReferenceExpression>();
		auto &target = group_chunk.data[chunk_index++];
		target.Reference(input_chunk.data[bound_ref_expr.Index()]);
		target.Slice(selection, count);
	}
	group_chunk.SetChildCardinality(count);
	if (grouping_set.empty()) {
		FlatVector::SetSize(group_chunk.data[0], count_t(count));
	}
	group_chunk.Verify();
}

static void RecordRadixHTDirectAppendResult(RadixHTGlobalSinkState &gstate, RadixHTLocalSinkState &lstate,
                                            idx_t row_count, bool all_new,
                                            optional_ptr<ExecutionOperatorStageRecorder> recorder) {
	if (gstate.number_of_threads > RadixHTConfig::GROW_STRATEGY_THREAD_THRESHOLD || lstate.direct_append_adapted ||
	    row_count == 0) {
		return;
	}
	lstate.direct_append_attempted_rows += row_count;
	if (all_new) {
		lstate.direct_append_new_rows += row_count;
	}
	if (lstate.direct_append_attempted_rows < RadixHTLocalSinkState::DIRECT_APPEND_ADAPTIVITY_THRESHOLD) {
		return;
	}
	const auto new_percentage =
	    static_cast<double>(lstate.direct_append_new_rows) / static_cast<double>(lstate.direct_append_attempted_rows);
	if (new_percentage > RADIX_HT_SKIP_LOOKUP_UNIQUE_PERCENTAGE_THRESHOLD) {
		auto adapt_start = RadixTraceStart(recorder);
		lstate.ht->SkipLookups();
		RecordRadixTraceStage(recorder, "direct_append.adapt_skip_lookups", adapt_start);
	}
	lstate.direct_append_adapted = true;
}

// Every direct entry prepares the thread's hash table and governs it, recording both as stages.
class RadixSinkEntryScope {
public:
	RadixSinkEntryScope(ExecutionContext &context, OperatorSinkInput &input,
	                    optional_ptr<ExecutionOperatorStageRecorder> recorder, const char *prepare_stage,
	                    const char *finish_stage)
	    : client(context.client), recorder(recorder), finish_stage(finish_stage),
	      gstate(input.global_state.Cast<RadixHTGlobalSinkState>()),
	      lstate(input.local_state.Cast<RadixHTLocalSinkState>()) {
		auto prepare_start = RadixTraceStart(recorder);
		lstate.PrepareSink(client, gstate);
		RecordRadixTraceStage(recorder, prepare_stage, prepare_start);
	}

public:
	//! Entries that hand out row addresses govern before they resolve them, because governing can move the rows and the
	//! caller uses the addresses after the entry returns. The others govern after adding their rows.
	void Govern() {
		auto finish_start = RadixTraceStart(recorder);
		lstate.GovernSink(client, gstate);
		RecordRadixTraceStage(recorder, finish_stage, finish_start);
	}
	GroupedAggregateHashTable &HT() {
		return *lstate.ht;
	}
	RadixHTGlobalSinkState &GState() {
		return gstate;
	}
	RadixHTLocalSinkState &LState() {
		return lstate;
	}

private:
	ClientContext &client;
	optional_ptr<ExecutionOperatorStageRecorder> recorder;
	const char *finish_stage;
	RadixHTGlobalSinkState &gstate;
	RadixHTLocalSinkState &lstate;
};

static GroupedAggregateHashTable &PrepareRadixSink(ExecutionContext &context, OperatorSinkInput &input) {
	auto &gstate = input.global_state.Cast<RadixHTGlobalSinkState>();
	return input.local_state.Cast<RadixHTLocalSinkState>().PrepareSink(context.client, gstate);
}

void RadixPartitionedHashTable::ResolveStateAddresses(ExecutionContext &context, DataChunk &chunk,
                                                      OperatorSinkInput &input, Vector &addresses_out,
                                                      optional_ptr<ExecutionOperatorStageRecorder> recorder) const {
	auto &group_chunk = input.local_state.Cast<RadixHTLocalSinkState>().group_chunk;
	auto populate_start = RadixTraceStart(recorder);
	PopulateGroupChunk(group_chunk, chunk);
	RecordRadixTraceStage(recorder, "populate_group_chunk", populate_start);

	ResolveGroupRows(context, group_chunk, input, addresses_out, GroupRowAddresses::PER_DISTINCT_VALUE, recorder);
}

void RadixPartitionedHashTable::ResolveGroupRows(ExecutionContext &context, DataChunk &groups, OperatorSinkInput &input,
                                                 Vector &addresses_out, GroupRowAddresses mode,
                                                 optional_ptr<ExecutionOperatorStageRecorder> recorder) const {
	RadixSinkEntryScope scope(context, input, recorder, "prepare_sink_state", "finish_sink_state");
	scope.Govern();
	scope.HT().FindOrCreateGroupRows(groups, addresses_out, nullptr, mode);
}

bool RadixPartitionedHashTable::ReserveGroups(ExecutionContext &context, OperatorSinkInput &input, idx_t group_count,
                                              optional_ptr<ExecutionOperatorStageRecorder> recorder) const {
	// above the threshold the adaptive sink owns the capacity of a thread's table: a larger one costs its lookups cache
	// misses, and it abandons the table when it does not reduce the input
	if (group_count == 0 || input.global_state.Cast<RadixHTGlobalSinkState>().number_of_threads >
	                            RadixHTConfig::GROW_STRATEGY_THREAD_THRESHOLD) {
		return false;
	}
	auto prepare_start = RadixTraceStart(recorder);
	auto &ht = PrepareRadixSink(context, input);
	auto &lstate = input.local_state.Cast<RadixHTLocalSinkState>();
	RecordRadixTraceStage(recorder, "reserve_groups.prepare_sink_state", prepare_start);
	auto reserve_start = RadixTraceStart(recorder);
	if (ht.ReserveGroups(group_count)) {
		lstate.local_sink_capacity = ht.Capacity();
		RecordRadixTraceStage(recorder, "reserve_groups.resize", reserve_start);
	}
	return true;
}

bool RadixPartitionedHashTable::TryUpdateGroupKeysWithSelectedStateAddresses(
    ExecutionContext &context, DataChunk &groups, OperatorSinkInput &input,
    const ExecutionRegionAggregateSinkInfo &sink_info,
    ExecutionGroupedAggregateStateSelectedAddressUpdateFunction update_function, void *update_state,
    optional_ptr<ExecutionOperatorStageRecorder> recorder) const {
	if (!RadixValidateStateAddressCallbackUpdate(sink_info, update_function)) {
		return false;
	}

	RadixSinkEntryScope scope(context, input, recorder, "direct_group_keys_selected_state.prepare_sink_state",
	                          "direct_group_keys_selected_state.finish_sink_state");
	auto &ht = scope.HT();
	auto &lstate = scope.LState();

	auto append_start = RadixTraceStart(recorder);
	auto &addresses = lstate.existing_group_addresses;
	ht.FindOrCreateGroupRows(groups, addresses, nullptr);
	addresses.Flatten();
	update_function(RadixStateAddressSpan(addresses), nullptr, nullptr, groups.size(), update_state);
	RecordRadixTraceStage(recorder, "direct_group_keys_selected_state.append_update", append_start);
	scope.Govern();
	return true;
}

bool RadixPartitionedHashTable::TryFindOrCreateRowPointerGroupStateTargets(
    ExecutionContext &context, DataChunk &payload_input, Vector &row_pointers, idx_t count, OperatorSinkInput &input,
    const vector<ExecutionRowPointerGroupKeySource> &group_sources, const ExecutionRegionAggregateSinkInfo &sink_info,
    ExecutionGroupedAggregateStateTargetBatch &targets, optional_ptr<ExecutionOperatorStageRecorder> recorder) const {
	targets.Reset();
	if (!RadixValidateStateTargetLookup(sink_info) || payload_input.size() != count) {
		return false;
	}

	RadixSinkEntryScope scope(context, input, recorder, "row_pointer_grouped_targets.prepare_sink_state",
	                          "row_pointer_grouped_targets.finish_sink_state");
	scope.Govern();
	auto &ht = scope.HT();

	auto lookup_start = RadixTraceStart(recorder);
	if (!ht.TryFindOrCreateRowPointerGroupStateTargets(payload_input, row_pointers, count, group_sources, targets,
	                                                   recorder)) {
		RecordRadixTraceStage(recorder, "row_pointer_grouped_targets.lookup_miss", lookup_start);
		return false;
	}
	RecordRadixTraceStage(recorder, "row_pointer_grouped_targets.lookup", lookup_start);
	return true;
}

bool RadixPartitionedHashTable::TryFindOrCreateInputVectorGroupStateTargets(
    ExecutionContext &context, DataChunk &payload_input, idx_t count, OperatorSinkInput &input,
    const vector<ExecutionRowPointerGroupKeySource> &group_sources, const ExecutionRegionAggregateSinkInfo &sink_info,
    ExecutionGroupedAggregateStateTargetBatch &targets, optional_ptr<ExecutionOperatorStageRecorder> recorder) const {
	targets.Reset();
	if (!RadixValidateStateTargetLookup(sink_info) || payload_input.size() != count) {
		return false;
	}

	RadixSinkEntryScope scope(context, input, recorder, "direct_input_vector_grouped_targets.prepare_sink_state",
	                          "direct_input_vector_grouped_targets.finish_sink_state");
	scope.Govern();
	auto &ht = scope.HT();

	auto lookup_start = RadixTraceStart(recorder);
	if (!ht.TryFindOrCreateInputVectorGroupStateTargets(payload_input, count, group_sources, targets, recorder)) {
		RecordRadixTraceStage(recorder, "direct_input_vector_grouped_targets.lookup_miss", lookup_start);
		return false;
	}
	RecordRadixTraceStage(recorder, "direct_input_vector_grouped_targets.lookup", lookup_start);
	return true;
}

bool RadixPartitionedHashTable::TryAppendNewGroupsWithStateAddresses(
    ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input,
    const ExecutionRegionAggregateSinkInfo &sink_info,
    ExecutionGroupedAggregateStateAddressUpdateFunction update_function, void *update_state,
    optional_ptr<ExecutionOperatorStageRecorder> recorder,
    optional_ptr<const ExecutionDenseGroupDomain> dense_domain) const {
	if (!RadixValidateStateAddressCallbackUpdate(sink_info, update_function)) {
		return false;
	}

	RadixSinkEntryScope scope(context, input, recorder, "direct_append_new_state_address.prepare_sink_state",
	                          "direct_append_new_state_address.finish_sink_state");
	auto &ht = scope.HT();
	auto &lstate = scope.LState();

	auto &group_chunk = lstate.group_chunk;
	auto populate_start = RadixTraceStart(recorder);
	PopulateGroupChunk(group_chunk, chunk);
	RecordRadixTraceStage(recorder, "direct_append_new_state_address.populate_group_chunk", populate_start);

	auto append_start = RadixTraceStart(recorder);
	if (!ht.TryAppendNewGroupsWithStateAddressesFast(group_chunk, update_function, update_state, recorder,
	                                                 dense_domain)) {
		RecordRadixHTDirectAppendResult(scope.GState(), lstate, group_chunk.size(), false, recorder);
		RecordRadixTraceStage(recorder, "direct_append_new_state_address.append_miss", append_start);
		return false;
	}
	RecordRadixHTDirectAppendResult(scope.GState(), lstate, group_chunk.size(), true, recorder);
	RecordRadixTraceStage(recorder, "direct_append_new_state_address.append", append_start);

	scope.Govern();
	return true;
}

bool RadixPartitionedHashTable::TryEnableProvenUniqueAppend(ExecutionContext &context, OperatorSinkInput &input,
                                                            DataChunk &groups,
                                                            ExecutionGroupedAggregateAppendProof append_proof) const {
	auto &lstate = input.local_state.Cast<RadixHTLocalSinkState>();
	auto &ht = PrepareRadixSink(context, input);
	if (!ht.TryContinueProvenUniqueAppend(groups, append_proof)) {
		return false;
	}
	lstate.direct_append_adapted = true;
	return true;
}

void RadixPartitionedHashTable::RequireAppendFinalCombine(ExecutionContext &context, OperatorSinkInput &input) const {
	auto &ht = PrepareRadixSink(context, input);
	ht.RequireFinalCombine();
}

void RadixPartitionedHashTable::RecordDirectStateAddressUpdates(ExecutionContext &context, OperatorSinkInput &input,
                                                                idx_t count) const {
	auto &ht = PrepareRadixSink(context, input);
	ht.RecordSinkCount(count);
}

} // namespace duckdb
