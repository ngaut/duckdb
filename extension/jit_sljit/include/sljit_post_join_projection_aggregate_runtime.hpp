//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_post_join_projection_aggregate_runtime.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_direct_join_output_aggregate_runtime.hpp"
#include "sljit_full_pipeline_runtime.hpp"
#include "sljit_hash_join_aggregate_consumer_api.hpp"
#include "sljit_hash_join_probe_input_filter_runtime.hpp"
#include "sljit_hash_join_probe_runtime.hpp"
#include "sljit_hash_join_projection_runtime.hpp"
#include "sljit_native_tail_delegation_runtime.hpp"
#include "sljit_post_join_projection_aggregate_primitive.hpp"
#include "sljit_projection_executor_runtime.hpp"
#include "sljit_projection_reference_runtime.hpp"
#include "sljit_projected_aggregate_sink.hpp"

namespace duckdb {

static void SljitProjectProjectionStep(ExecutionRegionRuntime &runtime, SljitRegionExecutionScratch &scratch,
                                       vector<SljitExecutableRegionOp> &ops, idx_t projection_idx, DataChunk &input,
                                       DataChunk &output) {
	auto &projection_op = ops[projection_idx];
	output.Reset();
	auto projection_stage_start = SljitRegionStageStart(runtime);
	if (SljitTryReferenceProjection(output, input, projection_op)) {
		RecordSljitRegionStageRuntime(runtime, projection_idx, projection_op.Kind(), "post_join_reference_projection",
		                              projection_stage_start);
		return;
	}
	SljitExecuteProjection(runtime, scratch, projection_idx, projection_op, input, output);
	RecordSljitRegionStageRuntime(runtime, projection_idx, projection_op.Kind(), "post_join_batch_projection",
	                              projection_stage_start);
}

//! Generic post-join projection fallback for batches the direct join-output
//! aggregate does not own: project the materialized join output step by step.
static void SljitProjectPostJoinProjectionChain(ExecutionRegionRuntime &runtime, SljitRegionExecutionScratch &scratch,
                                                vector<SljitExecutableRegionOp> &ops, idx_t first_projection_idx,
                                                idx_t final_projection_idx, DataChunk &input, DataChunk &projected) {
	DataChunk *current = &input;
	for (idx_t projection_idx = first_projection_idx; projection_idx <= final_projection_idx; projection_idx++) {
		auto &projection_output =
		    projection_idx == final_projection_idx ? projected : scratch.TemporaryChunk(projection_idx);
		SljitProjectProjectionStep(runtime, scratch, ops, projection_idx, *current, projection_output);
		current = &projection_output;
		if (current->size() == 0) {
			projected.Reset();
			return;
		}
	}
}

struct SljitPostJoinProjectionAggregateRuntimeState {
	void Prepare(const SljitPostJoinProjectionAggregatePrimitive &primitive,
	             const vector<idx_t> &source_distinct_counts) {
		post_join_projection = primitive.post_join_projection.MakeStrategy();
		post_join_projection.aggregate_projection = primitive.projection.get();
		direct_join_output_aggregate_strategy =
		    make_uniq<SljitDirectJoinOutputAggregateStrategy>(primitive.aggregate_idx, source_distinct_counts);
		prepared = true;
	}

	SljitHashJoinAggregateConsumerResult
	TryExecuteHashJoinProbeConsumer(ExecutionRegionRuntime &runtime, vector<SljitExecutableRegionOp> &ops,
	                                SljitRegionExecutionScratch &scratch,
	                                const SljitHashJoinDirectAggregateConsumerContract &contract,
	                                const SljitHashJoinProbeSelectionPrimitive &probe_primitive, DataChunk &join_input,
	                                SljitSharedPerfectHashPredicateClassificationCache &shared_predicate_classification,
	                                SljitNativeRegionHashJoinProbeExecutor &execute_hash_join_probe,
	                                idx_t probe_input_filter_idx = DConstants::INVALID_INDEX) {
		SljitHashJoinAggregateConsumerResult result;
		if (!prepared) {
			throw InternalException("SLJIT bound direct aggregate terminal was not prepared");
		}
		if (!contract.IsBound() || contract.hash_join_idx != probe_primitive.hash_join_idx ||
		    contract.hash_join_idx != post_join_projection.hash_join_idx) {
			throw InternalException("SLJIT bound direct aggregate terminal has inconsistent hash-join ownership");
		}
		auto strategy_ptr = DirectAggregateStrategyPtr();
		if (strategy_ptr && strategy_ptr->aggregate_idx != contract.aggregate_idx) {
			throw InternalException("SLJIT bound direct aggregate terminal has inconsistent aggregate ownership");
		}
		if (!strategy_ptr || strategy_ptr->disabled || native_sink) {
			return result;
		}
		strategy_ptr->last_failure.clear();
		auto &hash_join_op = ops[probe_primitive.hash_join_idx];
		result = SljitTryExecuteHashJoinAggregateConsumer(
		    runtime, runtime.ExecutionOperators(), ops, scratch, probe_primitive, hash_join_op, *strategy_ptr,
		    join_input, post_join_projection, probe_input_filter_idx, probe_input_filter_cache,
		    shared_predicate_classification, execute_hash_join_probe);
		return result;
	}

	bool Execute(ExecutionRegionRuntime &runtime, ExecutionRegionResult &result, vector<SljitExecutableRegionOp> &ops,
	             SljitRegionExecutionScratch &scratch, const SljitPostJoinProjectionAggregatePrimitive &primitive,
	             const SljitRuntimeBatchView &input) {
		auto selected = input.BindHashJoinSelection("SLJIT post-join aggregate primitive");
		if (selected.hash_join_idx != primitive.post_join_projection.hash_join_idx) {
			throw InternalException("SLJIT post-join aggregate primitive received an invalid hash-join selection view");
		}
		auto &join_output = scratch.TemporaryChunk(selected.hash_join_idx);
		join_output.SetChildCardinality(selected.count);
		return ExecuteSelectedJoinOutput(runtime, result, ops, scratch, selected.SourceInput(), join_output,
		                                 selected.MatchSelection(), selected.BuildSelection(), selected.RowPointers(),
		                                 selected.output_proof, selected.OutputLayout());
	}

	bool ExecuteSelectedJoinOutput(ExecutionRegionRuntime &runtime, ExecutionRegionResult &result,
	                               vector<SljitExecutableRegionOp> &ops, SljitRegionExecutionScratch &scratch,
	                               DataChunk &join_input, DataChunk &join_output,
	                               const SelectionVector &match_selection, const SelectionVector &build_selection,
	                               Vector &row_pointers, ExecutionHashJoinProbeOutputProof output_proof,
	                               optional_ptr<const SljitBatchLayout> output_layout = nullptr) {
		if (!prepared) {
			throw InternalException("SLJIT post-join aggregate runtime state was not prepared");
		}
		if (join_output.size() == 0) {
			return false;
		}
		auto hash_join_idx = post_join_projection.hash_join_idx;
		auto &hash_join_op = ops[hash_join_idx];
		if (!native_sink && GeneratedUpdateLosesToNativeSink(ops, scratch)) {
			native_sink = true;
			if (Flush(runtime, result, ops, scratch)) {
				return true;
			}
			HandOverHeldRows(runtime, ops);
		}
		if (native_sink) {
			auto source = SljitBindHashJoinOutputSource(runtime, ops, scratch, hash_join_idx, join_input, output_proof,
			                                            output_layout);
			if (!SljitMaterializeSelectionOnlyHashJoinProbeOutput(runtime, hash_join_idx, hash_join_op, source,
			                                                      match_selection, build_selection, row_pointers,
			                                                      join_output.size(), join_output)) {
				return false;
			}
			const auto start_idx = post_join_projection.HasProjectionChain() ? post_join_projection.first_projection_idx
			                                                                 : AggregateIndex();
			return native_tail.Execute(runtime, result, ops, scratch, start_idx,
			                           SljitRuntimeBatchViewFromChunk(join_output));
		}
		auto direct_strategy = DirectAggregateStrategyPtr();
		if (!post_join_projection.HasProjectionChain()) {
			if (SljitTryExecuteDirectJoinOutputAggregate(runtime, ops, scratch, direct_strategy, post_join_projection,
			                                             join_input, match_selection, build_selection, row_pointers,
			                                             join_output, output_proof, output_layout)) {
				return false;
			}
			auto source = SljitBindHashJoinOutputSource(runtime, ops, scratch, hash_join_idx, join_input, output_proof,
			                                            output_layout);
			if (!SljitMaterializeSelectionOnlyHashJoinProbeOutput(runtime, hash_join_idx, hash_join_op, source,
			                                                      match_selection, build_selection, row_pointers,
			                                                      join_output.size(), join_output)) {
				return false;
			}
			return ExecuteMaterializedAggregateBatch(runtime, result, ops, scratch, join_output);
		}

		auto aggregate_sink = MakeAggregateSink(runtime, result, ops, scratch);
		auto &projected = scratch.TemporaryChunk(post_join_projection.final_projection_idx);
		if (SljitTryExecuteDirectJoinOutputAggregate(runtime, ops, scratch, direct_strategy, post_join_projection,
		                                             join_input, match_selection, build_selection, row_pointers,
		                                             join_output, output_proof, output_layout)) {
			return false;
		}
		auto source = SljitBindHashJoinOutputSource(runtime, ops, scratch, hash_join_idx, join_input, output_proof,
		                                            output_layout);
		if (!SljitMaterializeSelectionOnlyHashJoinProbeOutput(runtime, hash_join_idx, hash_join_op, source,
		                                                      match_selection, build_selection, row_pointers,
		                                                      join_output.size(), join_output)) {
			return false;
		}
		projected.Reset();
		SljitProjectPostJoinProjectionChain(runtime, scratch, ops, post_join_projection.first_projection_idx,
		                                    post_join_projection.final_projection_idx, join_output, projected);
		return aggregate_sink.AppendProjectedBatch(projected);
	}

	bool Flush(ExecutionRegionRuntime &runtime, ExecutionRegionResult &result, vector<SljitExecutableRegionOp> &ops,
	           SljitRegionExecutionScratch &scratch) {
		if (!prepared) {
			return false;
		}
		// The direct join-output aggregate batches rows whether or not a projection chain follows the join
		SljitFlushDirectJoinOutputAggregate(runtime, ops, DirectAggregateStrategyPtr());
		if (!post_join_projection.HasProjectionChain()) {
			return false;
		}
		auto aggregate_sink = MakeAggregateSink(runtime, result, ops, scratch);
		if (aggregate_sink.FlushProjectedBatch()) {
			return true;
		}
		aggregate_sink.FinishDeferredGroupedUpdate();
		return false;
	}

private:
	idx_t AggregateIndex() const {
		return direct_join_output_aggregate_strategy->aggregate_idx;
	}

	//! The generated update of a hash aggregate wins where it pre-aggregates: the runs of a single key the join's
	//! output holds, or the string-set classes of build-row keys, until neither finds groups to add up. It also wins
	//! where it computes a DECIMAL128 payload in one register, which DuckDB computes in two. Elsewhere it looks every
	//! row's groups up, which DuckDB's sink does faster, so the sink takes the join's output after the generated probe,
	//! as it does when the update cannot read the join's output. A perfect-hash aggregate keeps its generated lookup
	bool GeneratedUpdateLosesToNativeSink(vector<SljitExecutableRegionOp> &ops, SljitRegionExecutionScratch &scratch) {
		const auto aggregate_idx = AggregateIndex();
		auto &aggregate_update = ops[aggregate_idx].AggregateUpdate();
		if (aggregate_update.plan.sink_info.Kind() != ExecutionRegionSinkKind::HASH_AGGREGATE_UPDATE) {
			return false;
		}
		auto &strategy = *direct_join_output_aggregate_strategy;
		if (!strategy.descriptor.Built()) {
			return false;
		}
		if (!strategy.descriptor.Ready() || strategy.disabled) {
			return true;
		}
		for (auto &payload : aggregate_update.payload_descriptors) {
			if (payload.typed_payload_kind == SljitAggregateTypedPayloadKind::NARROW_DECIMAL128) {
				return false;
			}
		}
		const bool build_row_keys = SljitDescriptorUsesRowPointerGroupSource(strategy.descriptor);
		if (build_row_keys && strategy.string_set_classification_ready) {
			return scratch.RowPointerPreaggregateDisabled(aggregate_idx);
		}
		return build_row_keys || strategy.descriptor.group_sources.size() != 1 ||
		       (strategy.grouped_update && strategy.grouped_update->RunStrategy() == SljitPendingRunStrategy::BUFFERED);
	}

	//! Groups appended without a lookup stop claiming uniqueness before DuckDB's sink looks groups up
	void HandOverHeldRows(ExecutionRegionRuntime &runtime, vector<SljitExecutableRegionOp> &ops) {
		auto &strategy = *direct_join_output_aggregate_strategy;
		if (!strategy.grouped_update) {
			return;
		}
		string failure;
		if (!strategy.grouped_update->HandOver(runtime, strategy.aggregate_idx, ops[strategy.aggregate_idx],
		                                       strategy.grouped_update_sources, failure)) {
			throw InternalException("SLJIT post-join grouped update failed handing its rows to DuckDB's sink: %s",
			                        failure.c_str());
		}
	}

	optional_ptr<SljitDirectJoinOutputAggregateStrategy> DirectAggregateStrategyPtr() {
		return optional_ptr<SljitDirectJoinOutputAggregateStrategy>(direct_join_output_aggregate_strategy.get());
	}

	bool ExecuteMaterializedAggregateBatch(ExecutionRegionRuntime &runtime, ExecutionRegionResult &result,
	                                       vector<SljitExecutableRegionOp> &ops, SljitRegionExecutionScratch &scratch,
	                                       DataChunk &input) {
		auto aggregate_idx = AggregateIndex();
		auto &aggregate_op = ops[aggregate_idx];
		if (SljitExecuteProjectedAggregateBatch(runtime, runtime.ExecutionOperators(), scratch, aggregate_idx,
		                                        aggregate_op, input, result)) {
			return true;
		}
		return false;
	}

	SljitProjectedAggregateSink MakeAggregateSink(ExecutionRegionRuntime &runtime, ExecutionRegionResult &result,
	                                              vector<SljitExecutableRegionOp> &ops,
	                                              SljitRegionExecutionScratch &scratch) {
		auto aggregate_idx = AggregateIndex();
		auto final_projection_idx = post_join_projection.final_projection_idx;
		auto &aggregate_op = ops[aggregate_idx];
		return SljitProjectedAggregateSink(ops, runtime, runtime.ExecutionOperators(), scratch, result,
		                                   final_projection_idx, ops[final_projection_idx], aggregate_idx, aggregate_op,
		                                   projected_batch, "post_join_projection_buffer_append",
		                                   DirectAggregateStrategyPtr());
	}

private:
	bool prepared = false;
	SljitDataChunkBatch projected_batch;
	SljitPostJoinProjectionStrategy post_join_projection;
	unique_ptr<SljitDirectJoinOutputAggregateStrategy> direct_join_output_aggregate_strategy;
	SljitHashJoinProbeInputFilterCache probe_input_filter_cache;
	//! DuckDB's operators after the join take its materialized output
	bool native_sink = false;
	SljitNativeTailDelegationRuntimeState native_tail;
};

} // namespace duckdb
