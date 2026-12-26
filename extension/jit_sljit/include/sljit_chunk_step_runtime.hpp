//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_chunk_step_runtime.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/execution/execution_region_kernel.hpp"

#include "sljit_hash_join_probe_drain_runtime.hpp"
#include "sljit_native_continuation_runtime.hpp"
#include "sljit_source_pipeline_runtime.hpp"

namespace duckdb {

//! A chunk step stops mid-chunk only because the sink finished: the executor owns the source, so there is nothing to
//! defer or yield on
static SinkResultType SljitChunkStepResult(bool stopped, ExecutionRegionResult result) {
	if (!stopped) {
		return SinkResultType::NEED_MORE_INPUT;
	}
	if (result != ExecutionRegionResult::FINISHED) {
		throw InternalException("SLJIT chunk step stopped mid-chunk for a reason other than its sink");
	}
	return SinkResultType::FINISHED;
}

//! A primitive recipe bound to one pipeline executor: its step runtimes, and the rows they batch, live as long as the
//! binding
template <class KERNEL>
class SljitPrimitiveRecipeChunkStep final : public ExecutionRegionChunkStep, private ExecutionSourceReadChoice {
	using HashJoinProbeExecutor = SljitRecordedHashJoinProbeCallback<KERNEL>;

public:
	SljitPrimitiveRecipeChunkStep(
	    KERNEL &kernel_p, ExecutionRegionRuntime &runtime_p, vector<SljitExecutableRegionOp> &ops,
	    const SljitFullPipelineRecipe &recipe, const vector<idx_t> &source_distinct_counts,
	    vector<SljitSharedPerfectHashPredicateClassificationCache> &shared_predicate_classifications,
	    SljitRegionExecutionScratch &scratch, SljitFullPipelineTerminalRuntimeState &terminal_state,
	    optional_ptr<SljitExecutableNativeContinuation> native_continuation_plan,
	    std::array<SljitNativeLegPool, 2> &native_leg_pools)
	    : kernel(kernel_p), runtime(runtime_p), traces_runtime(runtime_p.TraceRuntime()),
	      hash_join_probe(SljitMakeRecordedHashJoinProbeCallback(kernel_p, runtime_p, runtime_p.ExecutionOperators())),
	      executor(runtime_p, result, ops, recipe, hash_join_probe, source_distinct_counts,
	               shared_predicate_classifications, scratch, terminal_state),
	      native_continuation(runtime_p, native_continuation_plan, native_leg_pools) {
		executor.PrepareChunks();
	}

	optional_ptr<DataChunk> ContinuesNatively(DataChunk &input, ExecutionSourceChunkProof proof) override {
		SljitCastErrorScope cast_errors(SljitCastErrorBindings(runtime));
		SljitLoopVersionScope loop_versions(runtime, traces_runtime);
		return native_continuation.ContinuesNatively(
		    input, proof.read_natively,
		    [&](const SljitExecutableNativeContinuation &plan) { return executor.HandsOverToNative(input, plan); },
		    [&]() { return SljitChunkStepResult(executor.FlushChunks(), result) == SinkResultType::FINISHED; });
	}

	optional_ptr<ExecutionSourceReadChoice> SourceReadChoice() override {
		if (!native_continuation.MayContinueNatively()) {
			return nullptr;
		}
		return this;
	}

	SinkResultType ExecuteChunk(DataChunk &input, ExecutionSourceChunkProof proof) override {
		SljitCastErrorScope cast_errors(SljitCastErrorBindings(runtime));
		SljitLoopVersionScope loop_versions(runtime, traces_runtime);
		return SljitChunkStepResult(executor.ExecuteChunk(input, proof), result);
	}

	SinkResultType FlushChunks() override {
		SljitCastErrorScope cast_errors(SljitCastErrorBindings(runtime));
		SljitLoopVersionScope loop_versions(runtime, traces_runtime);
		return SljitChunkStepResult(executor.FlushChunks(), result);
	}

	SinkResultType FinishChunks() override {
		SljitCastErrorScope cast_errors(SljitCastErrorBindings(runtime));
		SljitLoopVersionScope loop_versions(runtime, traces_runtime);
		auto flushed = SljitChunkStepResult(executor.FlushChunks(), result);
		kernel.RecordExecutedFilterRows(runtime);
		return flushed;
	}

private:
	bool BeginRead(bool table_filters_hold) override {
		return native_continuation.BeginRead(table_filters_hold, [&]() {
			// a handover updates the aggregate with the rows it still holds
			SljitCastErrorScope cast_errors(SljitCastErrorBindings(runtime));
			SljitLoopVersionScope loop_versions(runtime, traces_runtime);
			return executor.PendingHandover();
		});
	}

	void EndRead(idx_t scanned_rows) override {
		native_continuation.EndRead(scanned_rows);
	}

private:
	KERNEL &kernel;
	ExecutionRegionRuntime &runtime;
	//! a step's runtime traces from its binding on, or never
	const bool traces_runtime;
	ExecutionRegionResult result = ExecutionRegionResult::NOT_FINISHED;
	HashJoinProbeExecutor hash_join_probe;
	SljitFullPipelinePrimitiveSequenceBatchExecutor<HashJoinProbeExecutor> executor;
	SljitNativeContinuationDecision native_continuation;
};

} // namespace duckdb
