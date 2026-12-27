//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_grouped_primitive_aggregate_update_runtime.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_grouped_aggregate_state_address_update_runtime.hpp"
#include "sljit_native_binding_runtime.hpp"
#include "sljit_region_runtime_trace.hpp"

namespace duckdb {

static void SljitBindGroupedPrimitiveAggregateUpdate(ExecutionOperatorRuntime &native_runtime,
                                                     SljitRegionExecutionScratch &scratch, idx_t op_idx,
                                                     SljitExecutableRegionOp &op, DataChunk &input,
                                                     SljitBoundGroupedPrimitiveAggregateUpdate &bound,
                                                     optional_ptr<bool> sink_bound = nullptr) {
	if (sink_bound) {
		*sink_bound = false;
	}
	if (bound.IsBound()) {
		return;
	}
	auto &sink_info = op.AggregateUpdate().plan.sink_info;
	if (sink_info.Kind() == ExecutionRegionSinkKind::UNGROUPED_AGGREGATE_UPDATE ||
	    !op.AggregateUpdate().plan.generated_update || !op.AggregateUpdate().fused_payload_update.Function()) {
		throw InternalException("SLJIT grouped primitive aggregate update received an aggregate without a kernel");
	}
	auto &binding = SljitBindNativeSink(native_runtime, scratch, op_idx, input, sink_info,
	                                    "aggregate-update-runtime-binding-failed",
	                                    "SLJIT grouped aggregate update sink", sink_bound);
	if (!binding.ready || !binding.aggregate_update.ready) {
		throw InternalException("SLJIT grouped aggregate update sink binding did not return a ready aggregate state");
	}
	auto &primitive = binding.aggregate_update.primitive;
	if (!primitive.ready) {
		auto blocker = primitive.blocker.empty() ? "aggregate-primitive-binding-missing" : primitive.blocker;
		throw InternalException("SLJIT grouped aggregate primitive update binding failed: %s", blocker.c_str());
	}
	auto &aggregates = sink_info.aggregates;
	if (aggregates.size() != op.AggregateUpdate().payloads.size()) {
		throw InternalException("SLJIT grouped aggregate primitive payload count mismatch");
	}
	auto &payload_lanes = scratch.AggregatePayloadLanes(op_idx, op.AggregateUpdate().payload_descriptors, primitive);
	bound.reduction_lanes = &scratch.GroupedReductionLanes(op_idx, sink_info.contract,
	                                                       op.AggregateUpdate().payload_descriptors, payload_lanes);
	auto &payload_scratch = scratch.AggregatePayloadScratch(op_idx);
	auto &state_binding = binding.aggregate_update.grouped_state;
	if (!state_binding.ready || !state_binding.state) {
		auto blocker =
		    state_binding.blocker.empty() ? "aggregate-grouped-state-binding-missing" : state_binding.blocker;
		throw InternalException("SLJIT aggregate grouped-state binding failed: %s", blocker.c_str());
	}
	bound.op_idx = op_idx;
	bound.payload_descriptors = &op.AggregateUpdate().payload_descriptors;
	bound.payload_lanes = &payload_lanes;
	bound.payload_scratch = &payload_scratch;
	bound.grouped_state = &state_binding;
	// the operator is the bound state: it is published last, after every invariant is validated
	bound.op = &op;
}

static void SljitBindRecordedGroupedPrimitiveAggregateUpdate(ExecutionRegionRuntime &runtime,
                                                             ExecutionOperatorRuntime &native_runtime,
                                                             SljitRegionExecutionScratch &scratch, idx_t op_idx,
                                                             SljitExecutableRegionOp &op, DataChunk &input,
                                                             SljitBoundGroupedPrimitiveAggregateUpdate &bound) {
	auto bind_stage_start = SljitRegionStageStart(runtime);
	bool sink_bound = false;
	SljitBindGroupedPrimitiveAggregateUpdate(native_runtime, scratch, op_idx, op, input, bound,
	                                         optional_ptr<bool>(&sink_bound));
	if (sink_bound) {
		RecordSljitRegionStageRuntime(runtime, op_idx, op.Kind(), "bind_sink_contract", bind_stage_start);
	}
}

//! Resolves the table states of a batch whose keys repeat in runs with one lookup per run, as the runs' addresses.
//! run_strategy, when given, is the owner's decision whether the keys repeat; keys that do not resolve per row
static bool SljitResolveRunStateAddresses(ExecutionRegionRuntime &runtime, SljitRegionExecutionScratch &scratch,
                                          SljitBoundGroupedPrimitiveAggregateUpdate &bound, DataChunk &input,
                                          optional_ptr<SljitPendingRunStrategy> run_strategy) {
	auto &op = *bound.op;
	const auto count = input.size();
	vector<reference<Vector>> keys;
	for (auto &group : op.AggregateUpdate().plan.sink_info.groups) {
		if (group.input_index >= input.ColumnCount()) {
			return false;
		}
		keys.push_back(input.data[group.input_index]);
	}
	auto &runs = scratch.AggregateGroupKeyRuns(bound.op_idx);
	if (!SljitPrepareGroupKeyRunStarts(input, keys, run_strategy ? *run_strategy : runs.run_strategy, runs)) {
		return false;
	}
	auto &start_rows = runs.start_rows.chunk;
	for (auto &group : op.AggregateUpdate().plan.sink_info.groups) {
		start_rows.data[group.input_index].Flatten();
	}
	auto resolve_stage_start = SljitRegionStageStart(runtime);
	ExecuteSljitRegionRecordedOperation(
	    runtime, bound.op_idx, op.Kind(), "resolve_run_state_addresses", resolve_stage_start,
	    [&](optional_ptr<ExecutionOperatorStageRecorder> recorder) {
		    bound.grouped_state->state->ResolveStateAddresses(start_rows, runs.run_state_addresses, recorder);
	    });
	runs.run_state_addresses.Flatten(runs.count);
	RecordSljitRegionRuntimePath(runtime, op.Kind(), "resolve_run_state_addresses", count);
	return true;
}

static SinkResultType
SljitExecuteBoundGroupedPrimitiveAggregateUpdate(ExecutionRegionRuntime &runtime, SljitRegionExecutionScratch &scratch,
                                                 SljitBoundGroupedPrimitiveAggregateUpdate &bound, DataChunk &input,
                                                 const SelectionVector *execute_sel, idx_t count,
                                                 optional_ptr<SljitPendingRunStrategy> run_strategy = nullptr) {
	if (!bound.IsBound()) {
		throw InternalException("SLJIT grouped primitive aggregate update executed before binding");
	}
	auto &op = *bound.op;
	auto &aggregate_update = op.AggregateUpdate();
	auto &reduction_lanes = *bound.reduction_lanes;
	auto &payload_scratch = *bound.payload_scratch;
	if (aggregate_update.plan.GeneratesUpdate(ExecutionRegionSinkKind::PERFECT_HASH_AGGREGATE_UPDATE)) {
		auto payload_stage_start = SljitRegionStageStart(runtime);
		SljitExecuteFusedPerfectHashGroupedPrimitiveAggregatePayloadUpdate(
		    aggregate_update.payloads, aggregate_update.fused_payload_update.Function(),
		    aggregate_update.fused_payload_group_witness, &aggregate_update.run_carried_update,
		    aggregate_update.plan.sink_info.groups, aggregate_update.plan.group_expressions,
		    aggregate_update.group_source_not_null, aggregate_update.plan.sink_info.contract,
		    aggregate_update.payload_descriptors, aggregate_update.combined_payload_source_indices,
		    aggregate_update.combined_payload_source_not_null, aggregate_update.combined_payload_source_facts,
		    reduction_lanes, bound.grouped_state->perfect_hash_layout, input, execute_sel, count, payload_scratch);
		RecordSljitRegionMaterializationElision(runtime, op.Kind(),
		                                        "fused_payload_update_owns_perfect_hash_group_lookup");
		RecordSljitRegionStageRuntime(runtime, bound.op_idx, op.Kind(), "primitive_payload_update_fused",
		                              payload_stage_start);
		return SinkResultType::NEED_MORE_INPUT;
	}

	auto &grouped_state = *bound.grouped_state;
	auto &state_addresses = scratch.AggregateStateAddresses(bound.op_idx);
	auto &runs = scratch.AggregateGroupKeyRuns(bound.op_idx);
	// keys repeating in runs take one lookup per run; other batches look their rows up
	const bool run_state_addresses =
	    !execute_sel && SljitResolveRunStateAddresses(runtime, scratch, bound, input, run_strategy);
	if (!run_state_addresses) {
		if (execute_sel) {
			// Resolving group addresses finds or creates a group for every row of the chunk it reads: the selected
			// rows go on as a chunk of their own, or every rejected row would leave an empty group behind
			DataChunk selected_input;
			selected_input.Initialize(runtime.GetAllocator(), input.GetTypes(), count);
			input.Copy(selected_input, *execute_sel, count);
			return SljitExecuteBoundGroupedPrimitiveAggregateUpdate(runtime, scratch, bound, selected_input, nullptr,
			                                                        count, run_strategy);
		}
		SljitTryReserveGroupedAggregateGroups(runtime, scratch, bound.op_idx, op, grouped_state, count);
		auto resolve_stage_start = SljitRegionStageStart(runtime);
		ExecuteSljitRegionRecordedOperation(
		    runtime, bound.op_idx, op.Kind(), "resolve_grouped_state_addresses", resolve_stage_start,
		    [&](optional_ptr<ExecutionOperatorStageRecorder> recorder) {
			    grouped_state.state->ResolveStateAddresses(input, state_addresses, recorder);
		    });
		RecordSljitRegionRuntimePath(runtime, op.Kind(), "resolve_grouped_state_addresses");
	}
	auto payload_stage_start = SljitRegionStageStart(runtime);
	// constant or dictionary groups resolve one address per distinct value, which each row reaches through the
	// selection
	UnifiedVectorFormat state_address_format;
	(run_state_addresses ? runs.run_state_addresses : state_addresses).ToUnifiedFormat(state_address_format);
	SljitExecuteGroupedAggregatePayloadUpdate(
	    aggregate_update.payloads, aggregate_update.fused_payload_update.Function(),
	    aggregate_update.plan.sink_info.contract, aggregate_update.payload_descriptors,
	    aggregate_update.payload_source_layout, aggregate_update.combined_payload_source_indices,
	    aggregate_update.combined_payload_source_not_null, aggregate_update.combined_payload_source_facts,
	    reduction_lanes, input, UnifiedVectorFormat::GetData<uintptr_t>(state_address_format),
	    state_address_format.sel->data(), count, payload_scratch,
	    run_state_addresses ? optional_ptr<SljitGroupKeyRuns>(runs) : nullptr,
	    aggregate_update.fused_payload_update_walks_runs);
	RecordSljitRegionMaterializationElision(runtime, op.Kind(), "fused_payload_update_with_grouped_state_addresses");
	RecordSljitRegionStageRuntime(runtime, bound.op_idx, op.Kind(), "primitive_payload_update_fused",
	                              payload_stage_start);
	return SinkResultType::NEED_MORE_INPUT;
}

} // namespace duckdb
