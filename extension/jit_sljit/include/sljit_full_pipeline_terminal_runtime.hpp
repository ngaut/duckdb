//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_full_pipeline_terminal_runtime.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_full_pipeline_primitive_contract.hpp"
#include "sljit_full_pipeline_runtime.hpp"
#include "sljit_grouped_aggregate_update_runtime_state.hpp"
#include "sljit_hash_join_build_sink_runtime.hpp"
#include "sljit_native_tail_delegation_runtime.hpp"
#include "sljit_post_join_projection_aggregate_runtime.hpp"
#include "sljit_runtime_batch_view.hpp"
#include "sljit_ungrouped_aggregate_update_primitive.hpp"

namespace duckdb {

struct SljitFullPipelineTerminalRuntimeState {
	bool prepared = false;
	SljitFullPipelinePrimitiveKind kind = SljitFullPipelinePrimitiveKind::INVALID;
	SljitHashJoinAggregateConsumerDispatch direct_aggregate_consumer_dispatch =
	    SljitHashJoinAggregateConsumerDispatch::UNBOUND;
	SljitUngroupedAggregateUpdateRuntimeState ungrouped_aggregate_update;
	SljitGroupedAggregateUpdateRuntimeState grouped_aggregate_update;
	SljitPostJoinProjectionAggregateRuntimeState post_join_projection_aggregate;
	SljitHashJoinBuildSinkRuntimeState hash_join_build_sink;
	bool grouped_aggregate_native_pipeline = false;
};

class SljitFullPipelineTerminalRuntime {
public:
	SljitFullPipelineTerminalRuntime(
	    const vector<idx_t> &source_distinct_counts_p, const vector<Value> &source_min_values_p,
	    const vector<Value> &source_max_values_p,
	    vector<SljitSharedPerfectHashPredicateClassificationCache> &shared_predicate_classifications_p,
	    SljitFullPipelineTerminalRuntimeState &state_p)
	    : source_distinct_counts(source_distinct_counts_p), source_min_values(source_min_values_p),
	      source_max_values(source_max_values_p), shared_predicate_classifications(shared_predicate_classifications_p),
	      state(state_p) {
	}

	bool Prepare(ExecutionRegionRuntime &runtime, vector<SljitExecutableRegionOp> &ops,
	             SljitRegionExecutionScratch &scratch, const SljitFullPipelinePrimitiveStep &terminal_step) {
		if (state.prepared) {
			if (state.kind != terminal_step.kind) {
				throw InternalException("SLJIT pipeline-local terminal state changed primitive kind");
			}
			return true;
		}
		bool prepared = false;
		switch (terminal_step.kind) {
		case SljitFullPipelinePrimitiveKind::UNGROUPED_AGGREGATE_UPDATE:
			prepared = state.ungrouped_aggregate_update.Prepare(runtime, ops, scratch,
			                                                    terminal_step.ungrouped_aggregate_update);
			break;
		case SljitFullPipelinePrimitiveKind::GROUPED_AGGREGATE_UPDATE:
			prepared = state.grouped_aggregate_update.Prepare(ops, terminal_step.grouped_aggregate_update);
			break;
		case SljitFullPipelinePrimitiveKind::POST_JOIN_PROJECTION_AGGREGATE_UPDATE:
			state.post_join_projection_aggregate.Prepare(ops, terminal_step.post_join_projection_aggregate,
			                                             source_distinct_counts, source_min_values, source_max_values);
			prepared = true;
			break;
		case SljitFullPipelinePrimitiveKind::HASH_JOIN_BUILD_SINK:
			prepared = true;
			break;
		case SljitFullPipelinePrimitiveKind::PRIMITIVE_AGGREGATE_UPDATE:
		case SljitFullPipelinePrimitiveKind::NATIVE_TAIL_DELEGATION:
			prepared = true;
			break;
		default:
			return false;
		}
		if (prepared) {
			state.prepared = true;
			state.kind = terminal_step.kind;
		}
		return prepared;
	}

	bool Execute(ExecutionRegionRuntime &runtime, ExecutionRegionResult &result, vector<SljitExecutableRegionOp> &ops,
	             SljitRegionExecutionScratch &scratch, const SljitFullPipelinePrimitiveStep &terminal_step,
	             const SljitRuntimeBatchView &input) {
		switch (terminal_step.kind) {
		case SljitFullPipelinePrimitiveKind::UNGROUPED_AGGREGATE_UPDATE:
			return state.ungrouped_aggregate_update.Execute(runtime, result, ops, scratch,
			                                                terminal_step.ungrouped_aggregate_update, input);
		case SljitFullPipelinePrimitiveKind::GROUPED_AGGREGATE_UPDATE:
			return ExecuteGroupedAggregateUpdate(runtime, result, ops, scratch, terminal_step, input);
		case SljitFullPipelinePrimitiveKind::POST_JOIN_PROJECTION_AGGREGATE_UPDATE:
			return state.post_join_projection_aggregate.Execute(runtime, result, ops, scratch,
			                                                    terminal_step.post_join_projection_aggregate, input);
		case SljitFullPipelinePrimitiveKind::HASH_JOIN_BUILD_SINK:
			return ExecuteHashJoinBuildSink(runtime, result, ops, scratch, terminal_step, input);
		case SljitFullPipelinePrimitiveKind::PRIMITIVE_AGGREGATE_UPDATE:
			return ExecutePrimitiveAggregateUpdate(runtime, result, ops, scratch, terminal_step.primitive_aggregate_idx,
			                                       input);
		case SljitFullPipelinePrimitiveKind::NATIVE_TAIL_DELEGATION:
			return native_tail_delegation.Execute(runtime, result, ops, scratch, terminal_step.native_tail_start_idx,
			                                      input);
		default:
			throw InternalException("SLJIT primitive sequence contains an unsupported terminal primitive");
		}
	}

	SljitHashJoinAggregateConsumerResult
	TryExecuteHashJoinProbeConsumer(ExecutionRegionRuntime &runtime, vector<SljitExecutableRegionOp> &ops,
	                                SljitRegionExecutionScratch &scratch,
	                                const SljitHashJoinDirectAggregateConsumerContract &contract,
	                                const SljitHashJoinProbeSelectionPrimitive &probe_primitive, DataChunk &join_input,
	                                SljitNativeRegionHashJoinProbeExecutor &execute_hash_join_probe) {
		D_ASSERT(contract.IsBound());
		if (probe_primitive.hash_join_idx >= shared_predicate_classifications.size()) {
			throw InternalException("SLJIT shared predicate-classification cache index is out of range");
		}
		return state.post_join_projection_aggregate.TryExecuteHashJoinProbeConsumer(
		    runtime, ops, scratch, contract, probe_primitive, join_input,
		    shared_predicate_classifications[probe_primitive.hash_join_idx], execute_hash_join_probe,
		    contract.probe_input_filter_idx);
	}

	//! A grouped aggregate terminal without group runs to win on hands the pipeline to the native operators: source
	//! chunks start at the first operator, and batches the steps still hold start at the operator they feed.
	bool DelegatesToNativePipeline(const SljitFullPipelinePrimitiveStep &terminal_step) const {
		return terminal_step.kind == SljitFullPipelinePrimitiveKind::GROUPED_AGGREGATE_UPDATE &&
		       state.grouped_aggregate_update.DelegatesToNativePipeline(terminal_step.grouped_aggregate_update);
	}

	//! A hash aggregate terminal hands its batches to DuckDB's operators unless generated group runs update it:
	//! decided on the first source chunk, before any step saw a row, so one writer owns the aggregate states.
	//! Counting rows into a dense key domain keeps the pipeline; otherwise the chunk's sample of the group key decides,
	//! and a key it cannot sample leaves the decision pending on the update's own batches
	SljitNativeHandover HandsOverToNative(ExecutionRegionRuntime &runtime, vector<SljitExecutableRegionOp> &ops,
	                                      SljitRegionExecutionScratch &scratch,
	                                      const SljitFullPipelinePrimitiveStep &terminal_step, DataChunk &source_chunk,
	                                      const SljitExecutableNativeContinuation &continuation) {
		idx_t aggregate_idx;
		switch (terminal_step.kind) {
		case SljitFullPipelinePrimitiveKind::GROUPED_AGGREGATE_UPDATE:
			aggregate_idx = terminal_step.grouped_aggregate_update.aggregate_idx;
			break;
		case SljitFullPipelinePrimitiveKind::POST_JOIN_PROJECTION_AGGREGATE_UPDATE:
			aggregate_idx = terminal_step.post_join_projection_aggregate.aggregate_idx;
			break;
		default:
			return SljitNativeHandover::GENERATED;
		}
		auto &aggregate_update = ops[aggregate_idx].AggregateUpdate();
		if (aggregate_update.plan.sink_info.Kind() != ExecutionRegionSinkKind::HASH_AGGREGATE_UPDATE) {
			return SljitNativeHandover::GENERATED;
		}
		if (terminal_step.kind == SljitFullPipelinePrimitiveKind::GROUPED_AGGREGATE_UPDATE) {
			switch (state.grouped_aggregate_update.SampleSourceGroupRuns(
			    ops, terminal_step.grouped_aggregate_update, source_chunk, continuation.group_key_source_column)) {
			case SljitSourceGroupRuns::ABSENT:
				return state.grouped_aggregate_update.DelegateToNativePipeline(terminal_step.grouped_aggregate_update)
				           ? HandsOverDelegatedPipeline(runtime, ops, scratch, terminal_step)
				           : SljitNativeHandover::NATIVE;
			case SljitSourceGroupRuns::PRESENT:
				return SljitNativeHandover::GENERATED;
			case SljitSourceGroupRuns::UNKNOWN:
				return PendingHandover(runtime, ops, scratch, terminal_step);
			}
		}
		if (GroupKeyResolvesPerBuildRow(runtime, ops, aggregate_update, continuation)) {
			return SljitNativeHandover::GENERATED;
		}
		// a join's output preaggregates runs of a single key, which the probe's source column carries
		const auto column = continuation.group_key_source_column;
		return aggregate_update.plan.sink_info.groups.size() == 1 && column < source_chunk.ColumnCount() &&
		               !SljitVectorHasProfitableRuns(source_chunk.data[column], source_chunk.size())
		           ? SljitNativeHandover::NATIVE
		           : SljitNativeHandover::GENERATED;
	}

	//! A group key that is a perfect hash join's build column arrives as a dictionary over the join's build rows: a
	//! generated update resolves its groups once per build row, as DuckDB's does, when the rows are few enough to cache
	static bool GroupKeyResolvesPerBuildRow(ExecutionRegionRuntime &runtime, vector<SljitExecutableRegionOp> &ops,
	                                        const SljitExecutableAggregateUpdate &aggregate_update,
	                                        const SljitExecutableNativeContinuation &continuation) {
		if (continuation.group_key_build_join_idx == DConstants::INVALID_INDEX ||
		    !aggregate_update.fused_payload_update.Function()) {
			return false;
		}
		auto &join_op = ops[continuation.group_key_build_join_idx];
		const auto readiness = runtime.ExecutionOperators().GetOperatorReadiness(
		    join_op.operator_index, join_op.HashJoinProbe().plan.operator_info);
		return readiness.Ready() && readiness.perfect_hash_build_rows != 0 &&
		       GroupedAggregateHashTable::CachesDictionaryGroupsPerEntry(readiness.perfect_hash_build_rows);
	}

	//! A grouped update whose batches found no group runs hands the pipeline to DuckDB's operators at the next source
	//! chunk, as its own batches already do at the aggregate; until its batches decide, the decision stays pending
	SljitNativeHandover PendingHandover(ExecutionRegionRuntime &runtime, vector<SljitExecutableRegionOp> &ops,
	                                    SljitRegionExecutionScratch &scratch,
	                                    const SljitFullPipelinePrimitiveStep &terminal_step) {
		if (terminal_step.kind != SljitFullPipelinePrimitiveKind::GROUPED_AGGREGATE_UPDATE) {
			return SljitNativeHandover::GENERATED;
		}
		if (DelegatesToNativePipeline(terminal_step)) {
			return HandsOverDelegatedPipeline(runtime, ops, scratch, terminal_step);
		}
		return state.grouped_aggregate_update.MayDelegateToNativePipeline(terminal_step.grouped_aggregate_update)
		           ? SljitNativeHandover::PENDING
		           : SljitNativeHandover::GENERATED;
	}

	//! An update whose batches take DuckDB's operators: generated ops that compute keep their code and feed the
	//! operator the batches start at, else the pipeline continues on DuckDB's operators from the source
	SljitNativeHandover HandsOverDelegatedPipeline(ExecutionRegionRuntime &runtime,
	                                               vector<SljitExecutableRegionOp> &ops,
	                                               SljitRegionExecutionScratch &scratch,
	                                               const SljitFullPipelinePrimitiveStep &terminal_step) {
		if (state.grouped_aggregate_update.NativePipelineFollowsComputingOps()) {
			return SljitNativeHandover::GENERATED;
		}
		BeginNativePipeline(runtime, ops, scratch, terminal_step);
		return SljitNativeHandover::NATIVE;
	}

	bool ExecuteNativePipeline(ExecutionRegionRuntime &runtime, ExecutionRegionResult &result,
	                           vector<SljitExecutableRegionOp> &ops, SljitRegionExecutionScratch &scratch,
	                           const SljitFullPipelinePrimitiveStep &terminal_step, idx_t start_idx,
	                           const SljitRuntimeBatchView &input) {
		D_ASSERT(DelegatesToNativePipeline(terminal_step));
		// The declared handoff: every delegation that follows serves the rows recorded here
		RecordSljitRegionRuntimePath(runtime, ops[terminal_step.grouped_aggregate_update.aggregate_idx].Kind(),
		                             "no_group_runs_native_pipeline", input.count);
		BeginNativePipeline(runtime, ops, scratch, terminal_step);
		return native_tail_delegation.Execute(runtime, result, ops, scratch, start_idx, input);
	}

	bool Flush(ExecutionRegionRuntime &runtime, ExecutionRegionResult &result, vector<SljitExecutableRegionOp> &ops,
	           SljitRegionExecutionScratch &scratch, const SljitFullPipelinePrimitiveStep &terminal_step) {
		switch (terminal_step.kind) {
		case SljitFullPipelinePrimitiveKind::UNGROUPED_AGGREGATE_UPDATE:
			return state.ungrouped_aggregate_update.Flush(runtime, ops, scratch,
			                                              terminal_step.ungrouped_aggregate_update);
		case SljitFullPipelinePrimitiveKind::GROUPED_AGGREGATE_UPDATE:
			return state.grouped_aggregate_update.Flush(runtime, ops, scratch, terminal_step.grouped_aggregate_update);
		case SljitFullPipelinePrimitiveKind::POST_JOIN_PROJECTION_AGGREGATE_UPDATE:
			return state.post_join_projection_aggregate.Flush(runtime, result, ops, scratch);
		case SljitFullPipelinePrimitiveKind::HASH_JOIN_BUILD_SINK:
		case SljitFullPipelinePrimitiveKind::PRIMITIVE_AGGREGATE_UPDATE:
		case SljitFullPipelinePrimitiveKind::NATIVE_TAIL_DELEGATION:
			return false;
		default:
			throw InternalException("SLJIT primitive sequence has an unsupported terminal flush primitive");
		}
	}

private:
	void BeginNativePipeline(ExecutionRegionRuntime &runtime, vector<SljitExecutableRegionOp> &ops,
	                         SljitRegionExecutionScratch &scratch,
	                         const SljitFullPipelinePrimitiveStep &terminal_step) {
		if (!state.grouped_aggregate_native_pipeline) {
			state.grouped_aggregate_update.BeginNativePipelineDelegation(runtime, ops, scratch,
			                                                             terminal_step.grouped_aggregate_update);
			state.grouped_aggregate_native_pipeline = true;
		}
	}

	bool ExecuteGroupedAggregateUpdate(ExecutionRegionRuntime &runtime, ExecutionRegionResult &result,
	                                   vector<SljitExecutableRegionOp> &ops, SljitRegionExecutionScratch &scratch,
	                                   const SljitFullPipelinePrimitiveStep &terminal_step,
	                                   const SljitRuntimeBatchView &input) {
		auto &primitive = terminal_step.grouped_aggregate_update;
		// a probe's output view holds build-side row pointers only the generated steps read
		if (DelegatesToNativePipeline(terminal_step) && !input.HasHashJoinSelection()) {
			return ExecuteNativePipeline(
			    runtime, result, ops, scratch, terminal_step,
			    SljitGroupedDirectPrimitivePayloadUpdateRuntimeState::NativePipelineStart(primitive), input);
		}
		return state.grouped_aggregate_update.Execute(runtime, result, ops, scratch, primitive, input);
	}

	//! The aggregate's generated payload update, through the state layout its sink kind exposes
	bool ExecutePrimitiveAggregateUpdate(ExecutionRegionRuntime &runtime, ExecutionRegionResult &result,
	                                     vector<SljitExecutableRegionOp> &ops, SljitRegionExecutionScratch &scratch,
	                                     idx_t aggregate_idx, const SljitRuntimeBatchView &input) {
		if (input.count == 0) {
			return false;
		}
		if (input.HasHashJoinSelection()) {
			throw InternalException("SLJIT primitive aggregate update received a hash join selection view");
		}
		auto &chunk = SljitBindRuntimeBatchInput(input, "SLJIT primitive aggregate update");
		auto &native_runtime = runtime.ExecutionOperators();
		auto sink_result = SljitExecutePrimitiveAggregateUpdate(
		    runtime, native_runtime, scratch, aggregate_idx, ops[aggregate_idx], chunk, input.selection, input.count);
		sink_result = native_runtime.RecordSinkResult(input.count, sink_result);
		return SljitNativeSinkResultStopsExecution(runtime, sink_result, result);
	}

	bool ExecuteHashJoinBuildSink(ExecutionRegionRuntime &runtime, ExecutionRegionResult &result,
	                              vector<SljitExecutableRegionOp> &ops, SljitRegionExecutionScratch &scratch,
	                              const SljitFullPipelinePrimitiveStep &terminal_step,
	                              const SljitRuntimeBatchView &input) {
		return state.hash_join_build_sink.Execute(runtime, result, ops, scratch, terminal_step.hash_join_build_sink,
		                                          input);
	}

	const vector<idx_t> &source_distinct_counts;
	const vector<Value> &source_min_values;
	const vector<Value> &source_max_values;
	vector<SljitSharedPerfectHashPredicateClassificationCache> &shared_predicate_classifications;
	SljitFullPipelineTerminalRuntimeState &state;
	SljitNativeTailDelegationRuntimeState native_tail_delegation;
};

} // namespace duckdb
