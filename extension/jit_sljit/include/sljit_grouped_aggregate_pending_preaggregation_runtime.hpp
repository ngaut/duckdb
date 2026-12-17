//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_grouped_aggregate_pending_preaggregation_runtime.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_grouped_aggregate_preaggregation_common_runtime.hpp"
#include "sljit_pending_preaggregated_group_batch_runtime.hpp"

namespace duckdb {

template <class TARGET_TYPE>
static bool SljitPendingPreaggregatedPrimitiveLastGroupMatches(SljitPendingPreaggregatedPrimitiveGroupBatch &pending,
                                                               TARGET_TYPE key) {
	if (pending.Empty() || pending.groups.chunk.ColumnCount() != 1) {
		return false;
	}
	auto data = FlatVector::GetData<TARGET_TYPE>(pending.groups.chunk.data[0]);
	return data[pending.Count() - 1] == key;
}

template <class TARGET_TYPE>
static bool SljitPendingPreaggregatedPrimitiveContinuesTailStep(SljitPendingPreaggregatedPrimitiveGroupBatch &pending,
                                                                TARGET_TYPE key) {
	if (!pending.GeneratedAppendProof().groups_strictly_increasing) {
		return true;
	}
	auto data = FlatVector::GetData<TARGET_TYPE>(pending.groups.chunk.data[0]);
	const auto last_key = data[pending.Count() - 1];
	if (key <= last_key) {
		return true;
	}
	// a rise from a lone group has no step to compare: it may cross a scheduler gap, whose keys other threads hold
	if (pending.Count() < 2) {
		return false;
	}
	const auto previous_key = data[pending.Count() - 2];
	if constexpr (std::is_integral<TARGET_TYPE>::value && !std::is_same<TARGET_TYPE, bool>::value) {
		using UNSIGNED_TARGET_TYPE = typename std::make_unsigned<TARGET_TYPE>::type;
		const auto previous_step =
		    static_cast<UNSIGNED_TARGET_TYPE>(last_key) - static_cast<UNSIGNED_TARGET_TYPE>(previous_key);
		const auto next_step = static_cast<UNSIGNED_TARGET_TYPE>(key) - static_cast<UNSIGNED_TARGET_TYPE>(last_key);
		return next_step == previous_step;
	} else {
		return true;
	}
}

template <class TARGET_TYPE>
static bool SljitExecuteBoundGeneratedPrimitiveRunsIntoPending(
    ExecutionRegionRuntime &runtime, SljitRegionExecutionScratch &scratch, idx_t op_idx, SljitExecutableRegionOp &op,
    SljitPreaggregatedInputVectorGroupKeySource &group_source,
    ExecutionGroupedAggregateStateAddressBinding &grouped_state, SljitPendingPreaggregatedPrimitiveGroupBatch &pending,
    idx_t count, SljitNativePrimitiveRunInput &native_input, SljitNativePrimitiveRunFunction function,
    const char *path_name, bool shared_affine_output, bool shared_payload_validity) {
	TARGET_TYPE first_key {};
	if (!pending.Empty()) {
		if (!SljitLoadPreaggregatedInputVectorGroupKey(group_source, 0, first_key)) {
			throw InternalException("SLJIT generated primitive run update lost its proven first group key");
		}
		if (!SljitPendingPreaggregatedPrimitiveLastGroupMatches<TARGET_TYPE>(pending, first_key) &&
		    !SljitPendingPreaggregatedPrimitiveContinuesTailStep<TARGET_TYPE>(pending, first_key)) {
			if (!SljitFlushPendingPreaggregatedPrimitiveGroups(runtime, scratch, op_idx, op, pending, grouped_state)) {
				throw InternalException(
				    "SLJIT generated primitive run update could not preserve its progression boundary");
			}
			RecordSljitRegionRuntimePath(runtime, op.Kind(), "pending_preaggregated_group_progression_boundary_flush");
		}
	}
	const bool output_bound = shared_affine_output ? SljitBindGeneratedFusedAffinePrimitiveRunOutput<TARGET_TYPE>(
	                                                     pending.groups.chunk, pending.scratch, pending.Count(),
	                                                     SLJIT_PENDING_PREAGGREGATED_GROUP_CAPACITY, native_input)
	                                               : SljitBindGeneratedPrimitiveRunOutput<TARGET_TYPE>(
	                                                     pending.groups.chunk, pending.scratch, pending.lanes,
	                                                     pending.generated_run_lane_inputs, pending.Count(),
	                                                     SLJIT_PENDING_PREAGGREGATED_GROUP_CAPACITY, native_input);
	if (!output_bound) {
		return false;
	}
	pending.BeginGeneratedAppendProof();
	native_input.output_groups_strictly_increasing = pending.GeneratedAppendProof().groups_strictly_increasing ? 1 : 0;
	bool merge_existing_affine_group = false;
	if (!pending.Empty()) {
		if (SljitPendingPreaggregatedPrimitiveLastGroupMatches<TARGET_TYPE>(pending, first_key)) {
			RecordSljitRegionRuntimePath(runtime, op.Kind(), "pending_preaggregated_group_boundary_merge");
			merge_existing_affine_group = shared_affine_output;
		}
	}

	auto generated_start = SljitRegionStageStart(runtime);
	while (native_input.input_offset < native_input.input_count) {
		const auto input_offset_before = native_input.input_offset;
		const auto output_count_before = native_input.output_count;
		hugeint_t existing_affine_value;
		if (merge_existing_affine_group) {
			if (output_count_before == 0 || pending.scratch.shared_int64_values.size() < output_count_before ||
			    pending.scratch.shared_hugeint_values.size() < output_count_before ||
			    pending.scratch.shared_value_is_wide.size() < output_count_before) {
				throw InternalException("SLJIT generated affine run lost its pending boundary delta slot");
			}
			existing_affine_value = SljitLoadSharedAffineValue(pending.scratch, output_count_before - 1);
			pending.scratch.shared_int64_values[output_count_before - 1] = 0;
		}
		function(&native_input);
		if (native_input.input_offset > native_input.input_count ||
		    native_input.output_count > native_input.output_capacity ||
		    (native_input.input_offset == input_offset_before && native_input.output_count == 0)) {
			throw InternalException("SLJIT generated primitive run update violated its streaming ABI");
		}
		if (shared_affine_output) {
			if (pending.scratch.shared_hugeint_values.size() < native_input.output_count ||
			    pending.scratch.shared_int64_values.size() < native_input.output_count ||
			    pending.scratch.shared_value_is_wide.size() < native_input.output_count) {
				throw InternalException("SLJIT generated affine run output is incomplete");
			}
			std::fill(pending.scratch.shared_value_is_wide.begin() + UnsafeNumericCast<int64_t>(output_count_before),
			          pending.scratch.shared_value_is_wide.begin() +
			              UnsafeNumericCast<int64_t>(native_input.output_count),
			          0);
			if (merge_existing_affine_group) {
				const auto boundary_idx = output_count_before - 1;
				if (!SljitStoreSharedAffineValue(pending.scratch, boundary_idx,
				                                 existing_affine_value +
				                                     hugeint_t(pending.scratch.shared_int64_values[boundary_idx]))) {
					throw InternalException("SLJIT generated affine run could not publish its boundary value");
				}
			}
			merge_existing_affine_group = false;
		}
		pending.UpdateGeneratedAppendProof(native_input.output_groups_strictly_increasing != 0);
		pending.count = native_input.output_count;
		pending.represented_row_count += native_input.input_offset - input_offset_before;
		if (native_input.input_offset == native_input.input_count) {
			break;
		}
		if (pending.Empty() ||
		    !SljitFlushPendingPreaggregatedPrimitiveGroups(runtime, scratch, op_idx, op, pending, grouped_state)) {
			throw InternalException("SLJIT generated primitive run update could not flush a full output batch");
		}
		pending.BeginGeneratedAppendProof();
		native_input.output_groups_strictly_increasing = 1;
		const bool rebound = shared_affine_output ? SljitBindGeneratedFusedAffinePrimitiveRunOutput<TARGET_TYPE>(
		                                                pending.groups.chunk, pending.scratch, pending.Count(),
		                                                SLJIT_PENDING_PREAGGREGATED_GROUP_CAPACITY, native_input)
		                                          : SljitBindGeneratedPrimitiveRunOutput<TARGET_TYPE>(
		                                                pending.groups.chunk, pending.scratch, pending.lanes,
		                                                pending.generated_run_lane_inputs, pending.Count(),
		                                                SLJIT_PENDING_PREAGGREGATED_GROUP_CAPACITY, native_input);
		if (!rebound) {
			throw InternalException("SLJIT generated primitive run update lost its fixed output binding");
		}
	}
	RecordSljitRegionStageRuntime(runtime, op_idx, op.Kind(), path_name, generated_start);
	RecordSljitRegionRuntimePath(runtime, op.Kind(), path_name, count);
	if (shared_payload_validity) {
		RecordSljitRegionRuntimePath(runtime, op.Kind(), "generated_primitive_group_runs.shared_payload_validity",
		                             count);
	}
	if (group_source.source->cast_kind == ExecutionRowPointerGroupKeyCastKind::INTEGRAL_COMPRESS) {
		RecordSljitRegionRuntimePath(runtime, op.Kind(), "generated_primitive_group_cast.integral_compress", count);
	}
	RecordSljitRegionGeneratedWork(runtime, op.Kind(), count);
	return true;
}

template <class TARGET_TYPE>
static bool
TryExecuteGeneratedPrimitiveRunsIntoPending(ExecutionRegionRuntime &runtime, SljitRegionExecutionScratch &scratch,
                                            idx_t op_idx, SljitExecutableRegionOp &op,
                                            SljitPreaggregatedInputVectorGroupKeySource &group_source,
                                            SljitPreaggregatedPrimitivePayloadSources &payload_sources,
                                            const vector<const ExecutionPrimitiveAggregateUpdateLane *> &payload_lanes,
                                            ExecutionGroupedAggregateStateAddressBinding &grouped_state,
                                            SljitPendingPreaggregatedPrimitiveGroupBatch &pending, idx_t count) {
	auto reject = [&](const char *blocker) {
		RecordSljitRegionRuntimePath(runtime, op.Kind(), "generated_pending_primitive_group_runs_miss.", blocker,
		                             count);
		return false;
	};
	SljitNativePrimitiveRunInput native_input;
	SljitNativePrimitiveRunFunction function = nullptr;
	bool shared_payload_validity = false;
	const char *blocker = nullptr;
	if (!SljitTryBindGeneratedPrimitiveRunSource(
	        runtime, op.AggregateUpdate().primitive_run_update, group_source, payload_sources, payload_lanes, count,
	        pending.generated_run_lane_inputs, native_input, function, shared_payload_validity, blocker)) {
		return reject(blocker ? blocker : "binding");
	}
	if (!SljitExecuteBoundGeneratedPrimitiveRunsIntoPending<TARGET_TYPE>(
	        runtime, scratch, op_idx, op, group_source, grouped_state, pending, count, native_input, function,
	        "generated_pending_primitive_group_runs", false, shared_payload_validity)) {
		return reject("output");
	}
	return true;
}

template <class TARGET_TYPE>
static bool TryExecuteGeneratedFusedAffinePrimitiveRunsIntoPending(
    ExecutionRegionRuntime &runtime, SljitRegionExecutionScratch &scratch, idx_t op_idx, SljitExecutableRegionOp &op,
    DataChunk &input, SljitPreaggregatedInputVectorGroupKeySource &group_source,
    const vector<idx_t> &payload_source_indices,
    const vector<const ExecutionPrimitiveAggregateUpdateLane *> &payload_lanes,
    ExecutionGroupedAggregateStateAddressBinding &grouped_state, SljitPendingPreaggregatedPrimitiveGroupBatch &pending,
    idx_t count) {
	auto reject = [&](const char *blocker) {
		RecordSljitRegionRuntimePath(runtime, op.Kind(), "generated_pending_fused_affine_primitive_group_runs_miss.",
		                             blocker, count);
		return false;
	};
	SljitPreaggregatedPrimitivePayloadSource payload_source;
	SljitNativePrimitiveRunInput native_input;
	SljitNativePrimitiveRunFunction function = nullptr;
	const char *blocker = nullptr;
	if (!SljitTryBindGeneratedFusedAffinePrimitiveRunSource(runtime, op, input, group_source, payload_source_indices,
	                                                        payload_lanes, count, payload_source, native_input,
	                                                        function, blocker)) {
		return reject(blocker ? blocker : "binding");
	}
	const bool valid_counts_are_row_counts = native_input.payload_validity == nullptr;
	if (!pending.Empty() && pending.scratch.shared_valid_counts_are_row_counts != valid_counts_are_row_counts) {
		if (!SljitFlushPendingPreaggregatedPrimitiveGroups(runtime, scratch, op_idx, op, pending, grouped_state)) {
			return reject("valid_count_representation");
		}
	}
	pending.scratch.shared_valid_counts_are_row_counts = valid_counts_are_row_counts;
	if (runtime.TraceRuntime()) {
		if (valid_counts_are_row_counts) {
			RecordSljitRegionRuntimePath(runtime, op.Kind(), "generated_fused_affine.valid_count_row_alias", count);
		}
		if (op.AggregateUpdate().fused_affine_run_update.lanes_form_arithmetic_progression) {
			RecordSljitRegionRuntimePath(runtime, op.Kind(), "generated_fused_affine.lane_progression", count);
		}
	}
	if (!SljitExecuteBoundGeneratedPrimitiveRunsIntoPending<TARGET_TYPE>(
	        runtime, scratch, op_idx, op, group_source, grouped_state, pending, count, native_input, function,
	        "generated_pending_fused_affine_primitive_group_runs", true, false)) {
		return reject("output");
	}
	return true;
}

template <class TARGET_TYPE>
static bool
SljitTryPreparePendingPrimitiveRunInput(ExecutionRegionRuntime &runtime, SljitExecutableRegionOp &op, DataChunk &input,
                                        const vector<ExecutionRowPointerGroupKeySource> &group_sources,
                                        const vector<const ExecutionPrimitiveAggregateUpdateLane *> &payload_lanes,
                                        SljitPendingPreaggregatedPrimitiveGroupBatch &pending,
                                        SljitPreaggregatedInputVectorGroupKeySource &group_source,
                                        SljitPreaggregatedPrimitivePayloadLayout payload_layout, const char *&blocker) {
	blocker = nullptr;
	auto &sink_info = op.AggregateUpdate().plan.sink_info;
	if (input.size() < 2 || sink_info.groups.size() != 1 || group_sources.size() != 1 ||
	    sink_info.groups[0].type.InternalType() != group_sources[0].target_physical_type) {
		blocker = "shape";
		return false;
	}
	if (!SljitPreaggregatedInputVectorGroupKeyCastReplayable(group_sources[0])) {
		blocker = "group_cast";
		return false;
	}
	if (!SljitPreparePreaggregatedInputVectorGroupKeySource(input, group_sources[0], group_source)) {
		blocker = "group_prepare";
		return false;
	}
	// the run kernel reads the keys where the rows lie: selected keys leave their runs to the update that resolves
	// them once each
	if (group_source.format.sel->IsSet()) {
		blocker = "group_selection";
		return false;
	}
	if (!SljitPreaggregatedInputVectorGroupRowsAllValid(group_source)) {
		blocker = "group_null";
		return false;
	}
	if (!SljitRunStrategyMayTakeRuns(pending.run_strategy)) {
		blocker = "buffered_strategy";
		return false;
	}
	const auto &equivalence_type = SljitGroupKeyEquivalenceType(group_sources[0]);
	if (!pending.groups.Initialized()) {
		pending.groups.Ensure(runtime.GetAllocator(), vector<LogicalType> {equivalence_type});
	}
	if (pending.groups.chunk.ColumnCount() != 1 || pending.groups.chunk.data[0].GetType() != equivalence_type) {
		blocker = "group_output";
		return false;
	}
	if (pending.run_strategy == SljitPendingRunStrategy::UNDECIDED) {
		auto load_key = [&](idx_t row_idx, TARGET_TYPE &key) {
			return SljitLoadPreaggregatedInputVectorGroupKey(group_source, row_idx, key);
		};
		bool profitable_pending_runs;
		if (!SljitTryInputVectorHasProfitablePrimitiveRuns<TARGET_TYPE>(input.size(), load_key,
		                                                                profitable_pending_runs)) {
			blocker = "sample";
			return false;
		}
		pending.run_strategy =
		    profitable_pending_runs ? SljitPendingRunStrategy::STREAMING : SljitPendingRunStrategy::BUFFERED;
		if (!profitable_pending_runs) {
			blocker = "economics";
			return false;
		}
	}
	if (!pending.EnsureFixedScratch(payload_lanes, payload_layout)) {
		blocker = "scratch";
		return false;
	}
	return true;
}

template <class TARGET_TYPE>
static bool TryPreaggregateInputVectorFusedAffinePrimitiveGroupsIntoPendingTemplated(
    ExecutionRegionRuntime &runtime, SljitRegionExecutionScratch &scratch, idx_t op_idx, SljitExecutableRegionOp &op,
    DataChunk &input, const vector<ExecutionRowPointerGroupKeySource> &group_sources,
    const vector<idx_t> &payload_source_indices,
    const vector<const ExecutionPrimitiveAggregateUpdateLane *> &payload_lanes,
    ExecutionGroupedAggregateStateAddressBinding &grouped_state,
    SljitPendingPreaggregatedPrimitiveGroupBatch &pending) {
	auto reject = [&](const char *blocker) {
		RecordSljitRegionRuntimePath(runtime, op.Kind(), "pending_fused_affine_primitive_group_runs_miss.", blocker,
		                             input.size());
		return false;
	};
	SljitPreaggregatedInputVectorGroupKeySource group_source;
	const char *blocker = nullptr;
	if (!SljitTryPreparePendingPrimitiveRunInput<TARGET_TYPE>(
	        runtime, op, input, group_sources, payload_lanes, pending, group_source,
	        SljitPreaggregatedPrimitivePayloadLayout::SHARED_AFFINE, blocker)) {
		return reject(blocker ? blocker : "binding");
	}
	if (!TryExecuteGeneratedFusedAffinePrimitiveRunsIntoPending<TARGET_TYPE>(
	        runtime, scratch, op_idx, op, input, group_source, payload_source_indices, payload_lanes, grouped_state,
	        pending, input.size())) {
		pending.InvalidateGeneratedAppendProof();
		return reject("generated");
	}
	return true;
}

template <class TARGET_TYPE>
static bool TryPreaggregateInputVectorPrimitiveGroupsIntoPendingTemplated(
    ExecutionRegionRuntime &runtime, SljitRegionExecutionScratch &scratch, idx_t op_idx, SljitExecutableRegionOp &op,
    DataChunk &input, const vector<ExecutionRowPointerGroupKeySource> &group_sources,
    const vector<idx_t> &payload_source_indices,
    const vector<const ExecutionPrimitiveAggregateUpdateLane *> &payload_lanes,
    ExecutionGroupedAggregateStateAddressBinding &grouped_state,
    SljitPendingPreaggregatedPrimitiveGroupBatch &pending) {
	const auto count = input.size();
	auto reject = [&](const char *blocker) {
		RecordSljitRegionRuntimePath(runtime, op.Kind(), "pending_primitive_group_runs_miss.", blocker, count);
		return false;
	};
	SljitPreaggregatedInputVectorGroupKeySource group_source;
	const char *blocker = nullptr;
	if (!SljitTryPreparePendingPrimitiveRunInput<TARGET_TYPE>(
	        runtime, op, input, group_sources, payload_lanes, pending, group_source,
	        SljitPreaggregatedPrimitivePayloadLayout::PER_LANE, blocker)) {
		return reject(blocker ? blocker : "binding");
	}
	auto &payload_sources = pending.payload_sources;
	if (!payload_sources.Prepare(input, payload_source_indices, payload_lanes)) {
		return reject("payload_prepare");
	}
	if (!SljitPrimitiveAggregateLanesReplayable(payload_lanes)) {
		return reject("payload_replay");
	}
	if (TryExecuteGeneratedPrimitiveRunsIntoPending<TARGET_TYPE>(runtime, scratch, op_idx, op, group_source,
	                                                             payload_sources, payload_lanes, grouped_state, pending,
	                                                             count)) {
		return true;
	}
	pending.InvalidateGeneratedAppendProof();
	return reject("generated");
}

struct SljitPendingPreaggregationTargetDispatch {
	ExecutionRegionRuntime &runtime;
	SljitRegionExecutionScratch &scratch;
	idx_t op_idx;
	SljitExecutableRegionOp &op;
	DataChunk &input;
	const vector<ExecutionRowPointerGroupKeySource> &group_sources;
	const vector<idx_t> &payload_source_indices;
	const vector<const ExecutionPrimitiveAggregateUpdateLane *> &payload_lanes;
	ExecutionGroupedAggregateStateAddressBinding &grouped_state;
	SljitPendingPreaggregatedPrimitiveGroupBatch &pending;

	template <class TARGET_TYPE>
	bool Execute() {
		return TryPreaggregateInputVectorPrimitiveGroupsIntoPendingTemplated<TARGET_TYPE>(
		    runtime, scratch, op_idx, op, input, group_sources, payload_source_indices, payload_lanes, grouped_state,
		    pending);
	}
};

struct SljitPendingFusedAffinePreaggregationTargetDispatch {
	ExecutionRegionRuntime &runtime;
	SljitRegionExecutionScratch &scratch;
	idx_t op_idx;
	SljitExecutableRegionOp &op;
	DataChunk &input;
	const vector<ExecutionRowPointerGroupKeySource> &group_sources;
	const vector<idx_t> &payload_source_indices;
	const vector<const ExecutionPrimitiveAggregateUpdateLane *> &payload_lanes;
	ExecutionGroupedAggregateStateAddressBinding &grouped_state;
	SljitPendingPreaggregatedPrimitiveGroupBatch &pending;

	template <class TARGET_TYPE>
	bool Execute() {
		return TryPreaggregateInputVectorFusedAffinePrimitiveGroupsIntoPendingTemplated<TARGET_TYPE>(
		    runtime, scratch, op_idx, op, input, group_sources, payload_source_indices, payload_lanes, grouped_state,
		    pending);
	}
};

static bool TryPreaggregateInputVectorFusedAffinePrimitiveGroupsIntoPending(
    ExecutionRegionRuntime &runtime, SljitRegionExecutionScratch &scratch, idx_t op_idx, SljitExecutableRegionOp &op,
    DataChunk &input, const vector<ExecutionRowPointerGroupKeySource> &group_sources,
    const vector<idx_t> &payload_source_indices,
    const vector<const ExecutionPrimitiveAggregateUpdateLane *> &payload_lanes,
    ExecutionGroupedAggregateStateAddressBinding &grouped_state,
    SljitPendingPreaggregatedPrimitiveGroupBatch &pending) {
	if (group_sources.size() != 1 || !op.AggregateUpdate().fused_affine_run_update.Ready()) {
		return false;
	}
	SljitPendingFusedAffinePreaggregationTargetDispatch dispatch {
	    runtime,       scratch,       op_idx, op, input, group_sources, payload_source_indices,
	    payload_lanes, grouped_state, pending};
	return SljitDispatchPreaggregatedInputVectorGroupTargetType(SljitGroupKeyEquivalencePhysicalType(group_sources[0]),
	                                                            dispatch);
}

//! A key tuple preaggregates the runs of each batch: the rows' run ordinals key the generated run update, and each run
//! reaches the table once, under the tuple of the row it starts at. A false result is an admission miss: no row of the
//! batch reached the table
static bool
TryPreaggregateInputVectorGroupKeyTupleRuns(ExecutionRegionRuntime &runtime, SljitRegionExecutionScratch &scratch,
                                            idx_t op_idx, SljitExecutableRegionOp &op, DataChunk &input,
                                            const vector<ExecutionRowPointerGroupKeySource> &group_sources,
                                            const vector<idx_t> &payload_source_indices,
                                            const vector<const ExecutionPrimitiveAggregateUpdateLane *> &payload_lanes,
                                            ExecutionGroupedAggregateStateAddressBinding &grouped_state,
                                            SljitPendingPreaggregatedPrimitiveGroupBatch &pending) {
	const auto count = input.size();
	auto reject = [&](const char *blocker) {
		RecordSljitRegionRuntimePath(runtime, op.Kind(), "group_key_tuple_runs_miss.", blocker, count);
		return false;
	};
	if (!SljitGroupKeyTupleRunsSupported(op, group_sources)) {
		return reject("shape");
	}
	if (!SljitRunStrategyMayTakeRuns(pending.run_strategy)) {
		return reject("buffered_strategy");
	}
	// the run kernel reads the payloads where the rows lie: selected payloads (a filter's survivors) leave their runs
	// to the update that resolves them once each, before any run is computed here
	auto &payload_sources = pending.payload_sources;
	if (!payload_sources.Prepare(input, payload_source_indices, payload_lanes)) {
		return reject("payload_prepare");
	}
	for (idx_t lane_idx = 0; lane_idx < payload_lanes.size(); lane_idx++) {
		auto payload_source = payload_sources.GetSource(lane_idx);
		if (payload_source && payload_source->type != PhysicalType::INVALID && payload_source->format.sel->IsSet()) {
			return reject("payload_selection");
		}
	}
	auto &runs = scratch.AggregateGroupKeyRuns(op_idx);
	if (!SljitComputeGroupKeyRuns(input, group_sources, runs)) {
		return reject("group_source");
	}
	if (pending.run_strategy == SljitPendingRunStrategy::UNDECIDED) {
		const auto sample_count = MinValue<idx_t>(count, SLJIT_PRIMITIVE_RUN_SAMPLE_SIZE);
		const auto profitable =
		    sample_count >= 2 &&
		    SljitPrimitiveRunsProfitable(
		        NumericCast<idx_t>(FlatVector::GetData<int64_t>(runs.ordinals)[sample_count - 1]), sample_count);
		pending.run_strategy = profitable ? SljitPendingRunStrategy::STREAMING : SljitPendingRunStrategy::BUFFERED;
		if (!profitable) {
			return reject("economics");
		}
	}
	ExecutionRowPointerGroupKeySource ordinal_source;
	SljitInitializeInputVectorGroupKeySource(0, LogicalType::BIGINT, LogicalType::BIGINT, ordinal_source);
	ordinal_source.ready = true;
	SljitPreaggregatedInputVectorGroupKeySource group_source;
	group_source.source = &ordinal_source;
	runs.ordinals.ToUnifiedFormat(count, group_source.format);
	group_source.count = count;
	group_source.rows_all_valid = true;
	runs.lane_inputs.resize(payload_lanes.size());
	SljitNativePrimitiveRunInput native_input;
	SljitNativePrimitiveRunFunction function = nullptr;
	bool shared_payload_validity = false;
	const char *blocker = nullptr;
	if (!SljitTryBindGeneratedPrimitiveRunSource(runtime, op.AggregateUpdate().primitive_run_update, group_source,
	                                             payload_sources, payload_lanes, count, runs.lane_inputs, native_input,
	                                             function, shared_payload_validity, blocker)) {
		return reject(blocker ? blocker : "binding");
	}
	auto &preaggregate_scratch = scratch.AggregatePreaggregateScratch(op_idx);
	if ((!preaggregate_scratch.HasFixedCapacity(payload_lanes, STANDARD_VECTOR_SIZE) &&
	     !preaggregate_scratch.PrepareFixed(payload_lanes, STANDARD_VECTOR_SIZE)) ||
	    !SljitPreaggregatedGroupedPrimitiveUpdateContractApplies(op, group_sources.size(), preaggregate_scratch,
	                                                             payload_lanes, grouped_state)) {
		return reject("scratch");
	}
	if (runs.run_keys.ColumnCount() == 0) {
		runs.run_keys.Initialize(runtime.GetAllocator(), vector<LogicalType> {LogicalType::BIGINT});
	}
	if (!SljitBindGeneratedPrimitiveRunOutput<int64_t>(runs.run_keys, preaggregate_scratch, payload_lanes,
	                                                   runs.lane_inputs, 0, STANDARD_VECTOR_SIZE, native_input)) {
		return reject("output");
	}
	runs.start_rows.Destroy();
	runs.start_rows.InitializeEmpty(input.GetTypes());
	runs.start_rows.Slice(input, runs.starts, runs.count);
	DataChunk *groups = nullptr;
	if (!SljitTryBuildInputVectorGroups(runtime, scratch.AggregatePayloadScratch(op_idx), runs.start_rows,
	                                    group_sources, groups, false) ||
	    !groups || groups->size() != runs.count) {
		return reject("group_build");
	}
	auto generated_start = SljitRegionStageStart(runtime);
	function(&native_input);
	if (native_input.input_offset != count || native_input.output_count != runs.count) {
		throw InternalException("SLJIT generated key tuple run update did not preaggregate one group per run");
	}
	RecordSljitRegionStageRuntime(runtime, op_idx, op.Kind(), "generated_group_key_tuple_runs", generated_start);
	if (!TryExecutePreaggregatedGroupedPrimitiveAggregateUpdateBatches(
	        runtime, scratch, op_idx, op, *groups, preaggregate_scratch, payload_lanes, grouped_state, count, true)) {
		return reject("publish");
	}
	RecordSljitRegionRuntimePath(runtime, op.Kind(), "generated_group_key_tuple_runs", count);
	RecordSljitRegionGeneratedWork(runtime, op.Kind(), count);
	return true;
}

// A false result is an admission miss: no row from this input batch has been
// published into pending storage. Validated failures after publication throw.
static bool TryPreaggregateInputVectorPrimitiveGroupsIntoPending(
    ExecutionRegionRuntime &runtime, SljitRegionExecutionScratch &scratch, idx_t op_idx, SljitExecutableRegionOp &op,
    DataChunk &input, const vector<ExecutionRowPointerGroupKeySource> &group_sources,
    const vector<idx_t> &payload_source_indices,
    const vector<const ExecutionPrimitiveAggregateUpdateLane *> &payload_lanes,
    ExecutionGroupedAggregateStateAddressBinding &grouped_state,
    SljitPendingPreaggregatedPrimitiveGroupBatch &pending) {
	// pending groups hold deltas of the accumulations alone: other updates resolve their run states in the table
	if (!SljitPrimitiveAggregateLanesReplayable(payload_lanes)) {
		return false;
	}
	if (SljitGroupKeyTupleRunsSupported(op, group_sources)) {
		return TryPreaggregateInputVectorGroupKeyTupleRuns(runtime, scratch, op_idx, op, input, group_sources,
		                                                   payload_source_indices, payload_lanes, grouped_state,
		                                                   pending);
	}
	if (group_sources.size() != 1) {
		return false;
	}
	SljitPendingPreaggregationTargetDispatch dispatch {
	    runtime,       scratch,       op_idx, op, input, group_sources, payload_source_indices,
	    payload_lanes, grouped_state, pending};
	return SljitDispatchPreaggregatedInputVectorGroupTargetType(SljitGroupKeyEquivalencePhysicalType(group_sources[0]),
	                                                            dispatch);
}

} // namespace duckdb
