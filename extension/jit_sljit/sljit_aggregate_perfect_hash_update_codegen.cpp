#include "sljit_native_codegen.hpp"

#include "sljit_aggregate_perfect_hash_codegen.hpp"
#include "sljit_aggregate_perfect_hash_update_codegen.hpp"
#include "sljit_codegen_internal.hpp"
#include "sljit_codegen_util.hpp"
#include "sljit_region_executable.hpp"

#include "sljitLir.h"

namespace duckdb {

static unique_ptr<ExecutionRegionCodeHandle> BuildSljitNativePerfectHashGroupedFusedAggregateUpdateInternal(
    const ExecutionExpressionIR *predicate, const vector<SljitNativeRegionExpressionPlan> &payloads,
    const vector<ExecutionRegionAggregateInput> &aggregates, const vector<ExecutionRegionGroupInput> &groups,
    const vector<SljitNativeRegionExpressionPlan> &group_expressions, const ExecutionRegionAggregateContract &contract,
    const vector<bool> &source_not_null, const vector<Value> &source_min_values, const vector<Value> &source_max_values,
    SljitNativeAggregateUpdateFunction &function, SljitPerfectHashGroupWitness &group_witness,
    SljitCombinedSourceFacts &string_match_facts, string &error) {
	SljitPerfectHashFusedUpdatePlan update_plan;
	if (!TryBuildSljitPerfectHashFusedUpdatePlan(predicate, payloads, aggregates, groups, group_expressions, contract,
	                                             source_not_null, source_min_values, source_max_values, update_plan,
	                                             error)) {
		return nullptr;
	}

	auto compiler = sljit_create_compiler(nullptr);
	if (!compiler) {
		error = "failed to create SLJIT compiler";
		return nullptr;
	}

	const auto &group_plans = update_plan.group_plans;
	const auto &codegen_plan = update_plan.codegen_plan;
	const auto &dense_reduction_plan = update_plan.dense_reduction_plan;
	const auto perfect_hash_group_count = update_plan.perfect_hash_group_count;
	const auto local_size = update_plan.local_size;
	const auto state_pointer_offset = update_plan.state_pointer_offset;
	const auto group_index_offset = update_plan.group_index_offset;
	const auto binary_shared_value_offset = update_plan.binary_shared_value_offset;
	const auto dedicated_state_register = update_plan.dedicated_state_register;
	const auto state_pointer_reg = update_plan.state_pointer_reg;
	const auto reduction_state_reg = update_plan.reduction_state_reg;
	const auto saved_register_count = update_plan.saved_register_count;
	const auto scratch_register_count = update_plan.scratch_register_count;

	vector<SljitArithmeticOverflowSite> overflows;
	vector<sljit_jump *> group_out_of_range;
	vector<SljitPerfectHashFirstTouchSite> first_touch_sites;
	sljit_emit_enter(compiler, 0, SLJIT_ARGS1V(P), SljitTypedExpressionTreeEnterScratches(scratch_register_count),
	                 saved_register_count, local_size);
	EmitZeroSljitDensePerfectHashAggregateReduction(compiler, dense_reduction_plan);
	EmitInitSljitNativeVectorLoop(compiler);
	EmitInitSljitNativeVectorSourceArrays(compiler);
	EmitLoadSljitPerfectHashTableRegisters(compiler, update_plan.table_registers, update_plan.valid_row_group_marking);
	EmitLoadSljitPerfectHashGroupKeyData(compiler, update_plan.group_key_registers);
	for (auto &hoist : update_plan.source_data_hoists) {
		if (hoist.source_index != DConstants::INVALID_INDEX) {
			sljit_emit_op1(compiler, SLJIT_MOV_P, hoist.location.operand, 0, SLJIT_MEM1(SLJIT_S5),
			               SljitPointerArrayOffset(hoist.source_index));
		}
	}
	EmitSljitTypedExpressionTreeConstantHoists(compiler, update_plan.source_data_hoists);
	SljitPerfectHashFusedUpdateEmitContext emit_context {
	    compiler,
	    predicate,
	    payloads,
	    aggregates,
	    group_plans,
	    contract,
	    codegen_plan,
	    dense_reduction_plan,
	    first_touch_sites,
	    overflows,
	    group_out_of_range,
	    perfect_hash_group_count,
	    state_pointer_offset,
	    group_index_offset,
	    binary_shared_value_offset,
	    dedicated_state_register,
	    state_pointer_reg,
	    reduction_state_reg,
	    update_plan.valid_row_group_marking,
	    update_plan.guard_offset,
	    update_plan.shared_guard,
	    update_plan.guard_sample_offset,
	    update_plan.predicate_sample_offset,
	    update_plan.compact_selection_offset,
	    update_plan.compact_cursor,
	    update_plan.compact_simd_plan,
	    update_plan.table_registers,
	    update_plan.group_key_registers,
	    update_plan.slot_hoists,
	    update_plan.interleave_offset,
	};
	EmitSljitPerfectHashFusedUpdateLoops(emit_context, update_plan);
	EmitSljitDensePerfectHashAggregateReductionCommit(compiler, dense_reduction_plan, codegen_plan.payload_descriptors,
	                                                  contract);
	sljit_emit_return_void(compiler);

	EmitSljitPerfectHashFirstTouchBlocks(compiler, first_touch_sites, codegen_plan.payload_descriptors, contract);

	auto overflow_returns = EmitSljitArithmeticOverflowStubs(compiler, overflows);
	SetSljitJumpLabels(overflow_returns, sljit_emit_label(compiler));
	sljit_emit_return_void(compiler);

	auto range_error_label = sljit_emit_label(compiler);
	for (auto jump : group_out_of_range) {
		sljit_set_label(jump, range_error_label);
	}
	sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_S0, 0);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R1, 0, SLJIT_S4, 0);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R2, 0, SLJIT_IMM, NumericCast<sljit_sw>(perfect_hash_group_count));
	sljit_emit_icall(compiler, SLJIT_CALL, SLJIT_ARGS3V(P, W, W), SLJIT_IMM,
	                 SLJIT_FUNC_ADDR(SljitNativePerfectHashGroupOutOfRange));
	sljit_emit_return_void(compiler);

	group_witness = update_plan.group_witness;
	string_match_facts.string_matches = update_plan.string_matches;
	string_match_facts.match_only_sources = update_plan.string_match_only_sources;
	return FinishSljitCode(compiler, function, error);
}

unique_ptr<ExecutionRegionCodeHandle> BuildSljitNativePerfectHashGroupedFusedAggregateUpdate(
    const vector<SljitNativeRegionExpressionPlan> &payloads, const vector<ExecutionRegionAggregateInput> &aggregates,
    const vector<ExecutionRegionGroupInput> &groups, const vector<SljitNativeRegionExpressionPlan> &group_expressions,
    const ExecutionRegionAggregateContract &contract, const vector<bool> &source_not_null,
    const vector<Value> &source_min_values, const vector<Value> &source_max_values,
    SljitNativeAggregateUpdateFunction &function, SljitPerfectHashGroupWitness &group_witness,
    SljitCombinedSourceFacts &string_match_facts, string &error) {
	return BuildSljitNativePerfectHashGroupedFusedAggregateUpdateInternal(
	    nullptr, payloads, aggregates, groups, group_expressions, contract, source_not_null, source_min_values,
	    source_max_values, function, group_witness, string_match_facts, error);
}

unique_ptr<ExecutionRegionCodeHandle> BuildSljitNativeFilteredPerfectHashGroupedFusedAggregateUpdate(
    const ExecutionExpressionIR &predicate, const vector<SljitNativeRegionExpressionPlan> &payloads,
    const vector<ExecutionRegionAggregateInput> &aggregates, const vector<ExecutionRegionGroupInput> &groups,
    const vector<SljitNativeRegionExpressionPlan> &group_expressions, const ExecutionRegionAggregateContract &contract,
    const vector<bool> &source_not_null, const vector<Value> &source_min_values, const vector<Value> &source_max_values,
    SljitNativeAggregateUpdateFunction &function, SljitPerfectHashGroupWitness &group_witness,
    SljitCombinedSourceFacts &string_match_facts, string &error) {
	return BuildSljitNativePerfectHashGroupedFusedAggregateUpdateInternal(
	    &predicate, payloads, aggregates, groups, group_expressions, contract, source_not_null, source_min_values,
	    source_max_values, function, group_witness, string_match_facts, error);
}

} // namespace duckdb
