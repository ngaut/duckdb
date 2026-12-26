//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_hash_join_probe_executor_runtime.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_hash_join_probe_execution_contract.hpp"
#include "sljit_hash_join_probe_primitive.hpp"
#include "sljit_hash_join_probe_passes.hpp"
#include "sljit_hash_join_probe_path_runtime.hpp"
#include "sljit_hash_join_probe_runtime.hpp"
#include "sljit_hash_join_runtime.hpp"
#include "sljit_hash_join_key_reader_runtime.hpp"
#include "sljit_native_binding_runtime.hpp"
#include "sljit_native_function_runtime.hpp"
#include "sljit_region_runtime_trace.hpp"

#include "duckdb/common/exception.hpp"

#include <numeric>

namespace duckdb {

//! Empty-build-side, LEFT-unmatched and MARK-null outputs are data-dependent
//! correctness paths of every admitted probe; they cannot be refused at plan time.
static void SljitMaterializeLeftHashJoinProbeUnmatchedOutput(ExecutionRegionRuntime &runtime, idx_t op_idx,
                                                             SljitExecutableRegionOp &op,
                                                             const ExecutionHashJoinProbeBinding &probe,
                                                             DataChunk &input, DataChunk &output,
                                                             SelectionVector &match_selection,
                                                             SljitHashJoinProbeDrainState &state) {
	auto materialize_stage_start = SljitRegionStageStart(runtime);
	SljitRegionStageRecorder recorder(runtime, op_idx, op.Kind(), "materialize_left_unmatched");
	SljitMaterializeLeftHashJoinProbeUnmatched(probe, input, output, match_selection, state, &recorder);
	RecordSljitRegionStageRuntime(runtime, op_idx, op.Kind(), "materialize_left_unmatched", materialize_stage_start);
}

static void SljitExecuteMarkProbeNoTrueNonMatches(ExecutionRegionRuntime &runtime, SljitExecutableRegionOp &op,
                                                  DataChunk &output, SljitHashJoinProbeDrainState &state,
                                                  idx_t input_count) {
	state.input_offset = input_count;
	state.finished = true;
	state.output_proof.Reset();
	RecordSljitRegionRuntimePath(runtime, op.Kind(), "mark_nonmatch_empty_due_to_build_null");
	runtime.RecordJitRuntimeProof(ExecutionRegionJitRuntimeProof::NO_WORK);
	output.Reset();
}

static void SljitExecuteEmptyHashJoinProbe(
    ExecutionRegionRuntime &runtime, idx_t op_idx, SljitExecutableRegionOp &op,
    const ExecutionHashJoinProbeBinding &probe, DataChunk &input, DataChunk &output, SelectionVector &match_selection,
    Vector &row_pointers, SljitHashJoinProbeDrainState &state,
    SljitHashJoinProbeOutputContract output_contract = SljitHashJoinProbeOutputContract::MATERIALIZED_OUTPUT) {
	state.finished = true;
	RecordSljitRegionRuntimePath(runtime, op.Kind(), "empty_build_side");
	runtime.RecordJitRuntimeProof(ExecutionRegionJitRuntimeProof::NO_WORK);
	switch (op.HashJoinProbe().plan.output_mode) {
	case ExecutionHashJoinProbeOutputMode::LEFT_PROBE_AND_BUILD:
		return SljitMaterializeLeftHashJoinProbeUnmatchedOutput(runtime, op_idx, op, probe, input, output,
		                                                        match_selection, state);
	case ExecutionHashJoinProbeOutputMode::MARK_PROBE: {
		if (SljitHashJoinProbeOutputIsFilteredMarkNonMatches(output_contract)) {
			// Against an empty build side every probe row is a non-match marked false, a NULL key included: only a
			// build side that held NULLs makes the mark NULL, and that case never reaches here
			for (idx_t row_idx = 0; row_idx < input.size(); row_idx++) {
				match_selection.set_index(row_idx, row_idx);
			}
			output.SetChildCardinality(input.size());
			break;
		}
		if (SljitHashJoinProbeOutputIsFilteredMarkMatches(output_contract)) {
			output.Reset();
			break;
		}
		if (SljitHashJoinProbeProducesSelectedView(output_contract)) {
			for (idx_t row_idx = 0; row_idx < input.size(); row_idx++) {
				match_selection.set_index(row_idx, 0);
			}
			output.SetChildCardinality(input.size());
			break;
		}
		auto materialize_stage_start = SljitRegionStageStart(runtime);
		SljitRegionStageRecorder recorder(runtime, op_idx, op.Kind(), "materialize_output");
		ExecutionMaterializeHashJoinProbe(probe, input, row_pointers, match_selection, input.size(), output, &recorder);
		RecordSljitRegionStageRuntime(runtime, op_idx, op.Kind(), "materialize_output", materialize_stage_start);
	} break;
	case ExecutionHashJoinProbeOutputMode::UNMATCHED_PROBE_ONLY: {
		for (idx_t row_idx = 0; row_idx < input.size(); row_idx++) {
			match_selection.set_index(row_idx, row_idx);
		}
		state.output_proof.match_selection_is_identity = true;
		if (SljitHashJoinProbeProducesSelectedView(output_contract)) {
			output.SetChildCardinality(input.size());
			break;
		}
		SljitRegionStageRecorder recorder(runtime, op_idx, op.Kind(), "materialize_output");
		ExecutionMaterializeHashJoinProbe(probe, input, row_pointers, match_selection, input.size(), output, &recorder);
		break;
	}
	case ExecutionHashJoinProbeOutputMode::MATCHED_PROBE_AND_BUILD:
	case ExecutionHashJoinProbeOutputMode::MATCHED_PROBE_ONLY:
	case ExecutionHashJoinProbeOutputMode::MARK_BUILD_ONLY:
		output.Reset();
		break;
	default:
		throw InternalException("SLJIT native hash join probe cannot execute empty build side for output mode");
	}
}

//! The probe of rows that the source already filtered to the build side's keys (ExactSourceFilterAnswersProbe)
static void SljitAnswerHashJoinProbeByExactSourceFilter(ExecutionRegionRuntime &runtime,
                                                        const SljitNativeHashJoinProbePlan &plan,
                                                        const ExecutionHashJoinProbeBinding &probe, DataChunk &input,
                                                        DataChunk &output, SelectionVector &match_selection,
                                                        SelectionVector &build_selection,
                                                        SljitHashJoinProbeDrainState &state,
                                                        SljitHashJoinProbeOutputContract output_contract) {
	const auto count = input.size();
	std::iota(match_selection.data(), match_selection.data() + count, sel_t(0));
	// any build row serves as the source of outputs nothing reads
	std::fill_n(build_selection.data(), count, sel_t(0));
	state.input_offset = count;
	state.finished = true;
	state.output_proof.source_key0_int64_to_int32 =
	    count != 0 && SljitHashJoinKeyCanUseInt64SourceForInt32Key(
	                      0, plan.keys[0].key_kind, input.data[plan.keys[0].key_input_index].GetType().InternalType());
	state.output_proof.match_selection_is_identity = true;
	runtime.RecordJitRuntimePath("hash_join_probe.answered_by_source_filter", count);
	RecordSljitRegionBackendWork(runtime, count);
	if (SljitHashJoinProbeProducesSelectedView(output_contract)) {
		output.SetChildCardinality(count);
		return;
	}
	output.Reset();
	for (idx_t col_idx = 0; col_idx < probe.lhs_output_column_indices.size(); col_idx++) {
		output.data[col_idx].Reference(input.data[probe.lhs_output_column_indices[col_idx]]);
	}
	for (idx_t col_idx = probe.lhs_output_column_indices.size(); col_idx < output.ColumnCount(); col_idx++) {
		ConstantVector::SetNull(output.data[col_idx], count_t(count));
	}
	output.SetChildCardinality(count);
}

template <class OWNER>
static void SljitExecutePerfectHashJoinProbe(
    OWNER &owner, ExecutionRegionRuntime &runtime, idx_t op_idx, SljitExecutableRegionOp &op,
    const SljitNativeHashJoinProbePlan &plan,
    const shared_ptr<ExecutionRuntimeFilterIdentity> &exact_source_filter_identity,
    const ExecutionHashJoinProbeBinding &probe, DataChunk &input, DataChunk &output, SelectionVector &match_selection,
    SelectionVector &build_selection, SljitHashJoinProbeDrainState &state,
    bool source_key0_int64_to_int32_unchecked = false,
    SljitHashJoinProbeOutputContract output_contract = SljitHashJoinProbeOutputContract::MATERIALIZED_OUTPUT) {
	const bool exact_membership_filter =
	    exact_source_filter_identity && exact_source_filter_identity == probe.perfect_layout.runtime_filter_identity;
	if (exact_source_filter_identity) {
		runtime.RecordJitRuntimePath("hash_join_probe.perfect_probe.exact_source_filter_candidate");
	}
	auto &key = plan.keys[0];
	auto function = owner.EnsurePerfectHashJoinProbeCode(runtime, op.HashJoinProbe());
	SljitPreparedPerfectHashJoinProbeInput prepared_input;
	SljitPreparePerfectHashJoinProbeInput(key, probe.perfect_layout, input, match_selection, build_selection, state,
	                                      source_key0_int64_to_int32_unchecked, prepared_input);
	auto &native_input = prepared_input.native_input;
	native_input.source_key0_cast.runtime = &runtime;
	// the scan applied the build side's exact keys, but may skip the filter on some rows
	native_input.expects_every_match = exact_membership_filter && state.input_offset == 0;

	auto generated_stage_start = SljitRegionStageStart(runtime);
	SljitExecuteNativeFunction(function, native_input);
	RecordSljitRegionGeneratedWork(runtime, op.Kind(), input.size());
	if (native_input.error) {
		std::rethrow_exception(native_input.error);
	}
	if (native_input.expects_every_match && native_input.selected_count == input.size()) {
		std::iota(match_selection.data(), match_selection.data() + input.size(), sel_t(0));
	}
	RecordSljitRegionStageRuntimePath(runtime, op_idx, op.Kind(), SljitGeneratedPerfectHashJoinProbeStage(),
	                                  generated_stage_start);
	if (exact_membership_filter) {
		runtime.RecordJitRuntimePath("hash_join_probe.perfect_probe.exact_source_filter", native_input.selected_count);
		RecordSljitRegionBackendWork(runtime, native_input.selected_count);
	}
	state.input_offset = native_input.input_offset;
	state.finished = native_input.finished;
	state.output_proof.source_key0_int64_to_int32 =
	    native_input.selected_count != 0 && native_input.source_key0_int64_to_int32;
	state.output_proof.match_selection_is_identity = native_input.selected_count == input.size();
	if (native_input.selected_count == 0) {
		output.Reset();
		return;
	}
	if (SljitHashJoinProbeProducesSelectedView(output_contract)) {
		output.SetChildCardinality(native_input.selected_count);
		return;
	}
	auto materialize_stage_start = SljitRegionStageStart(runtime);
	SljitRegionStageRecorder recorder(runtime, op_idx, op.Kind(), "materialize_output");
	ExecutionMaterializePerfectHashJoinProbe(probe, input, match_selection, build_selection,
	                                         native_input.selected_count, output, &recorder);
	RecordSljitRegionStageRuntime(runtime, op_idx, op.Kind(), "materialize_output", materialize_stage_start);
}

struct SljitExactRegularHashJoinMembershipFilterDispatch {
	const ExecutionHashJoinTableLayout &layout;
	SljitNativeRegularHashJoinProbeInput &input;

	template <class KEY_READER>
	void Execute() {
		KEY_READER reader(input);
		const auto key_sel = input.source_sel ? input.source_sel[0] : nullptr;
		const auto key_validity = input.source_validity ? input.source_validity[0] : nullptr;
		idx_t selected_count = 0;
		for (idx_t row_idx = 0; row_idx < input.count; row_idx++) {
			const auto source_idx = key_sel ? key_sel[row_idx] : UnsafeNumericCast<sel_t>(row_idx);
			if (key_validity && !(key_validity[source_idx / ValidityMask::BITS_PER_VALUE] &
			                      (validity_t(1) << (source_idx % ValidityMask::BITS_PER_VALUE)))) {
				continue;
			}
			if (!layout.exact_membership_filter.Contains<true>(reader.Load(source_idx))) {
				continue;
			}
			input.match_sel[selected_count++] = UnsafeNumericCast<sel_t>(row_idx);
		}
		input.selected_count = selected_count;
	}
};

//! Whether the source already applied this hash table's exact membership filter in a form that answers the probe
//! without lookups: unique single build keys and every build output available from the probe input
static bool SljitRegularProbeAnsweredByExactSourceFilter(
    const shared_ptr<ExecutionRuntimeFilterIdentity> &exact_source_filter_identity,
    const ExecutionHashJoinProbeBinding &probe, const SljitNativeHashJoinProbePlan &plan) {
	auto &layout = probe.table_layout;
	return exact_source_filter_identity && exact_source_filter_identity == layout.runtime_filter_identity &&
	       layout.exact_membership_filter_build_keys_unique && layout.exact_membership_filter.bitmap &&
	       plan.keys.size() == 1 && plan.equality_key_count == 1 && !plan.residual_predicate &&
	       !plan.mark_build_match && !layout.stored_keys_have_null &&
	       probe.exact_rhs_output_probe_input_indices.size() == probe.rhs_output_column_count &&
	       std::all_of(probe.exact_rhs_output_probe_input_indices.begin(),
	                   probe.exact_rhs_output_probe_input_indices.end(),
	                   [](idx_t input_idx) { return input_idx != DConstants::INVALID_INDEX; }) &&
	       (plan.output_mode == ExecutionHashJoinProbeOutputMode::MATCHED_PROBE_AND_BUILD ||
	        plan.output_mode == ExecutionHashJoinProbeOutputMode::MATCHED_PROBE_ONLY);
}

template <class OWNER>
static void SljitExecuteRegularHashJoinProbe(
    OWNER &owner, ExecutionRegionRuntime &runtime, SljitRegionExecutionScratch &scratch, idx_t op_idx,
    SljitExecutableRegionOp &op, const SljitNativeHashJoinProbePlan &plan,
    const shared_ptr<ExecutionRuntimeFilterIdentity> &exact_source_filter_identity,
    const ExecutionHashJoinProbeBinding &probe, DataChunk &input, DataChunk &output, SelectionVector &match_selection,
    Vector &row_pointers, SljitHashJoinProbeSourceScratch &source_scratch, DataChunk *residual_chunk,
    SelectionVector *residual_selection, SelectionVector *compact_match_selection, Vector *compact_row_pointers,
    SljitHashJoinProbeDrainState &state, bool left_probe_output, bool source_key0_int64_to_int32_unchecked = false,
    SljitHashJoinProbeOutputContract output_contract = SljitHashJoinProbeOutputContract::MATERIALIZED_OUTPUT) {
	auto &layout = probe.table_layout;
	const auto table_layout_kind = SljitHashJoinTableLayoutKind(layout);
	if (exact_source_filter_identity) {
		runtime.RecordJitRuntimePath("hash_join_probe.regular_probe.exact_source_filter_candidate");
	}
	auto native_input = SljitPrepareRegularHashJoinProbeInput(
	    runtime, op_idx, op.Kind(), plan, layout, input, match_selection, row_pointers, source_scratch, state,
	    table_layout_kind, source_key0_int64_to_int32_unchecked, layout.stored_keys_have_null, probe.use_bloom_filter);
	if (SljitRegularProbeAnsweredByExactSourceFilter(exact_source_filter_identity, probe, plan) &&
	    SljitHashJoinProbeProducesSelectedView(output_contract)) {
		SljitExactRegularHashJoinMembershipFilterDispatch dispatch {layout, native_input};
		SljitDispatchHashJoinDirectoryKeyReader(plan, native_input, dispatch);
		state.input_offset = input.size();
		state.finished = true;
		state.output_proof.source_key0_int64_to_int32 =
		    native_input.selected_count != 0 && native_input.source_key0_int64_to_int32;
		state.output_proof.SetBuildOutputsAreProbeColumns(probe.exact_rhs_output_probe_input_indices,
		                                                  native_input.selected_count == input.size());
		output.SetChildCardinality(native_input.selected_count);
		runtime.RecordJitRuntimePath("hash_join_probe.regular_probe.exact_source_filter", native_input.selected_count);
		RecordSljitRegionBackendWork(runtime, native_input.selected_count);
		return;
	}
	const auto mark_selection_mode = plan.output_mode == ExecutionHashJoinProbeOutputMode::UNMATCHED_PROBE_ONLY
	                                     ? SljitHashJoinMarkSelectionMode::NON_MATCHES
	                                     : SljitHashJoinMarkSelectionModeForOutputContract(output_contract);

	auto probe_stage_start = SljitRegionStageStart(runtime);
	const auto probe_stage = SljitExecuteHashJoinProbePasses(plan, native_input, mark_selection_mode);
	RecordSljitRegionBackendWork(runtime, native_input.count);
	RecordSljitRegionStageRuntimePath(runtime, op_idx, op.Kind(), probe_stage, probe_stage_start);
	state.input_offset = native_input.input_offset;
	state.chain_walk = native_input.chain_walk;
	state.finished = native_input.finished;
	auto selected_count = native_input.selected_count;
	if (plan.residual_predicate) {
		auto residual_stage_start = SljitRegionStageStart(runtime);
		SljitRegionStageRecorder residual_recorder(runtime, op_idx, op.Kind(), "residual_predicate");
		auto &residual_scratch = scratch.ExpressionAdapterScratch(op_idx, 0);
		selected_count = SljitApplyNativeHashJoinResidualPredicate(
		    op, probe, input, row_pointers, match_selection, selected_count, residual_chunk, residual_selection,
		    compact_match_selection, compact_row_pointers, &residual_scratch, &residual_recorder);
		RecordSljitRegionStageRuntime(runtime, op_idx, op.Kind(), "residual_predicate", residual_stage_start);
	}
	if (left_probe_output && !SljitHashJoinProbeLayoutChainsLongerThanOne(table_layout_kind)) {
		// a probe row matches one build row at most: the join's output is the input beside the build rows
		auto materialize_stage_start = SljitRegionStageStart(runtime);
		SljitRegionStageRecorder recorder(runtime, op_idx, op.Kind(), "materialize_left_output");
		D_ASSERT(state.finished && !plan.mark_build_match_after_residual &&
		         !SljitHashJoinProbeProducesSelectedView(output_contract));
		FlatVector::SetSize(row_pointers, count_t(selected_count));
		ExecutionMaterializeHashJoinProbeLeft(probe, input, row_pointers, match_selection, selected_count, output,
		                                      &recorder);
		state.left_unmatched_emitted = true;
		RecordSljitRegionStageRuntimePath(runtime, op_idx, op.Kind(), "materialize_left_output",
		                                  materialize_stage_start);
		return;
	}
	if (left_probe_output && selected_count != 0) {
		auto mark_stage_start = SljitRegionStageStart(runtime);
		SljitMarkLeftHashJoinProbeMatches(state, match_selection, selected_count);
		RecordSljitRegionStageRuntime(runtime, op_idx, op.Kind(), "mark_left_matches", mark_stage_start);
	}
	if (plan.ResidualDecidesProbeRows()) {
		selected_count = SljitKeepFirstHashJoinProbeMatches(state, match_selection, row_pointers, selected_count);
	}
	if (plan.mark_build_match_after_residual) {
		auto mark_build_stage_start = SljitRegionStageStart(runtime);
		SljitMarkHashJoinBuildMatchesAfterResidual(plan, row_pointers, selected_count);
		RecordSljitRegionStageRuntime(runtime, op_idx, op.Kind(), "mark_build_matches", mark_build_stage_start);
	}
	state.output_proof.source_key0_int64_to_int32 = selected_count != 0 && native_input.source_key0_int64_to_int32;
	if (plan.output_mode == ExecutionHashJoinProbeOutputMode::MARK_BUILD_ONLY) {
		output.Reset();
		return;
	}
	if (selected_count == 0) {
		if (left_probe_output && state.finished) {
			return SljitMaterializeLeftHashJoinProbeUnmatchedOutput(runtime, op_idx, op, probe, input, output,
			                                                        match_selection, state);
		}
		output.Reset();
		return;
	}
	if (layout.lookup == ExecutionHashJoinLookup::BITMAP &&
	    plan.output_mode == ExecutionHashJoinProbeOutputMode::MATCHED_PROBE_AND_BUILD) {
		// the build outputs are the join's key, which the probe rows hold as well
		state.output_proof.SetBuildOutputsAreProbeColumns(probe.exact_rhs_output_probe_input_indices,
		                                                  selected_count == input.size());
	}
	const bool mark_probe = plan.output_mode == ExecutionHashJoinProbeOutputMode::MARK_PROBE;
	if (!mark_probe) {
		FlatVector::SetSize(row_pointers, count_t(selected_count));
	}
	if (SljitHashJoinProbeProducesSelectedView(output_contract)) {
		output.SetChildCardinality(selected_count);
		return;
	}
	auto materialize_stage_start = SljitRegionStageStart(runtime);
	SljitRegionStageRecorder recorder(runtime, op_idx, op.Kind(), "materialize_output");
	ExecutionMaterializeHashJoinProbe(probe, input, row_pointers, match_selection, selected_count, output, &recorder,
	                                  state.output_proof);
	RecordSljitRegionStageRuntime(runtime, op_idx, op.Kind(), "materialize_output", materialize_stage_start);
}

template <class OWNER>
static void SljitExecuteNativeHashJoinProbe(
    OWNER &owner, ExecutionRegionRuntime &runtime, ExecutionOperatorRuntime &native_runtime,
    SljitRegionExecutionScratch &scratch, idx_t op_idx, SljitExecutableRegionOp &op, DataChunk &input,
    DataChunk &output, SelectionVector &match_selection, SelectionVector &build_selection, Vector &row_pointers,
    SljitHashJoinProbeSourceScratch &source_scratch, DataChunk *residual_chunk, SelectionVector *residual_selection,
    SelectionVector *compact_match_selection, Vector *compact_row_pointers, SljitHashJoinProbeDrainState &state,
    bool source_key0_int64_to_int32_unchecked = false,
    SljitHashJoinProbeOutputContract output_contract = SljitHashJoinProbeOutputContract::MATERIALIZED_OUTPUT,
    optional_ptr<const SljitNativeHashJoinProbePlan> input_plan = nullptr) {
	auto &plan = SljitBindHashJoinProbeExecutionPlan(op, input_plan, output_contract);
	auto &binding = SljitBindRecordedNativeOperator(runtime, native_runtime, scratch, op_idx, op, input,
	                                                plan.operator_info, "SLJIT native hash join probe", &plan);
	auto &probe = binding.hash_join_probe;
	auto &exact_source_filter_identity = owner.ExactSourceFilterIdentity(plan.exact_source_filter_binding);
	const bool left_probe_output = SljitIsLeftHashJoinProbeOutputMode(plan.output_mode);
	if (left_probe_output || plan.ResidualDecidesProbeRows()) {
		SljitInitializeHashJoinProbeFoundMatch(state, input.size());
	}
	if (left_probe_output && state.finished && !state.left_unmatched_emitted) {
		return SljitMaterializeLeftHashJoinProbeUnmatchedOutput(runtime, op_idx, op, probe, input, output,
		                                                        match_selection, state);
	}
	state.output_proof.Reset();
	if (SljitHashJoinProbeOutputIsFilteredMarkNonMatches(output_contract)) {
		if (!probe.hash_table) {
			throw InternalException("SLJIT native MARK non-match probe requires a bound hash join table");
		}
		if (probe.build_side_has_filtered_null) {
			return SljitExecuteMarkProbeNoTrueNonMatches(runtime, op, output, state, input.size());
		}
	}
	if (probe.empty_build_side) {
		return SljitExecuteEmptyHashJoinProbe(runtime, op_idx, op, probe, input, output, match_selection, row_pointers,
		                                      state, output_contract);
	}
	runtime.RecordHashJoinProbeLayout(SljitHashJoinProbeLayoutName(probe.layout_kind));
	// a column holds the filter of one of the joins that probe it: the others still probe
	const auto perfect_hash_table = probe.layout_kind == ExecutionHashJoinProbeLayoutKind::PERFECT_HASH_TABLE;
	auto &build_identity =
	    perfect_hash_table ? probe.perfect_layout.runtime_filter_identity : probe.table_layout.runtime_filter_identity;
	// a table built for a perfect hash join may turn out to repeat keys: only the perfect one holds each key once
	const auto one_match_per_row =
	    perfect_hash_table || plan.output_mode == ExecutionHashJoinProbeOutputMode::MATCHED_PROBE_ONLY;
	if (plan.ExactSourceFilterAnswersProbe() && one_match_per_row && exact_source_filter_identity == build_identity &&
	    !(scratch.skipped_required_filters >> plan.exact_source_filter_binding & 1)) {
		return SljitAnswerHashJoinProbeByExactSourceFilter(runtime, plan, probe, input, output, match_selection,
		                                                   build_selection, state, output_contract);
	}
	switch (probe.layout_kind) {
	case ExecutionHashJoinProbeLayoutKind::PERFECT_HASH_TABLE:
		return SljitExecutePerfectHashJoinProbe(owner, runtime, op_idx, op, plan, exact_source_filter_identity, probe,
		                                        input, output, match_selection, build_selection, state,
		                                        source_key0_int64_to_int32_unchecked, output_contract);
	case ExecutionHashJoinProbeLayoutKind::REGULAR_HASH_TABLE:
		return SljitExecuteRegularHashJoinProbe(
		    owner, runtime, scratch, op_idx, op, plan, exact_source_filter_identity, probe, input, output,
		    match_selection, row_pointers, source_scratch, residual_chunk, residual_selection, compact_match_selection,
		    compact_row_pointers, state, left_probe_output, source_key0_int64_to_int32_unchecked, output_contract);
	default:
		throw InternalException("SLJIT native hash join probe received an unknown layout kind");
	}
}

} // namespace duckdb
