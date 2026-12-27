#include "sljit_native_codegen.hpp"

#include "sljit_aggregate_perfect_hash_codegen.hpp"
#include "sljit_aggregate_perfect_hash_update_codegen.hpp"
#include "sljit_aggregate_run_carried_codegen.hpp"
#include "sljit_codegen_internal.hpp"
#include "sljit_codegen_util.hpp"
#include "sljit_platform.hpp"
#include "sljit_region_executable.hpp"

#include "sljitLir.h"

#include <algorithm>

namespace duckdb {

//! The registers of a perfect-hash update whose rows carry each run of a group's states (SljitRunCarriedLane): its
//! keys are column values, those the runtime evaluated per entry among them, and each payload a column or COUNT(*)
struct SljitPerfectHashRunCarriedPlan {
	vector<SljitRunCarriedLane> lanes;
	vector<idx_t> lane_sources;
	//! each key's data pointer and validity mask (none where the column has no NULLs)
	vector<sljit_s32> key_data;
	vector<sljit_s32> key_validity;
	//! each key's selection, for keys a scan hands over as dictionaries; empty where the registers run out, and such
	//! keys take the update's other loops
	vector<sljit_s32> key_selection;
	sljit_s32 scratch_count = 0;
	sljit_s32 float_count = 0;
	sljit_s32 saved_count = 0;

	bool Ready() const {
		return !lanes.empty();
	}
};

//! The run loop's saved registers: S4 to S6 (EmitSljitRunCarriedRows), and the run's group index in S3
static constexpr sljit_s32 SLJIT_PERFECT_HASH_RUN_SAVED_REGISTERS = 7;

static SljitPerfectHashRunCarriedPlan
PlanSljitPerfectHashRunCarriedRows(const ExecutionExpressionIR *predicate, const SljitPerfectHashFusedUpdatePlan &plan,
                                   const vector<SljitNativeRegionExpressionPlan> &payloads,
                                   const ExecutionRegionAggregateContract &contract) {
	SljitPerfectHashRunCarriedPlan result;
	// the kernel enters with the saved registers of both its loops
	result.saved_count = MaxValue<sljit_s32>(plan.saved_register_count, SLJIT_PERFECT_HASH_RUN_SAVED_REGISTERS);
	if (predicate || payloads.empty() ||
	    std::any_of(payloads.begin(), payloads.end(),
	                [](const SljitNativeRegionExpressionPlan &payload) { return payload.ComputesTree(); })) {
		return result;
	}
	for (auto &group : plan.group_plans) {
		if (group.expression_kind != SljitNativeRegionExpressionKind::REFERENCE && !group.evaluates_per_entry) {
			return result;
		}
	}
	auto &descriptors = plan.codegen_plan.payload_descriptors;
	vector<SljitRunCarriedLane> lanes;
	if (!PlanSljitRunCarriedLanes(payloads, descriptors, contract, result.saved_count, lanes, result.scratch_count,
	                              result.float_count)) {
		return result;
	}
	for (idx_t group_idx = 0; group_idx < plan.group_plans.size(); group_idx++) {
		result.key_data.push_back(SLJIT_R(result.scratch_count++));
		result.key_validity.push_back(SLJIT_R(result.scratch_count++));
	}
	if (!GetSljitTargetCapabilities().registers.CanEnter(result.scratch_count, result.saved_count)) {
		result.key_data.clear();
		return result;
	}
	const auto key_count = NumericCast<sljit_s32>(plan.group_plans.size());
	if (GetSljitTargetCapabilities().registers.CanEnter(result.scratch_count + key_count, result.saved_count)) {
		for (sljit_s32 group_idx = 0; group_idx < key_count; group_idx++) {
			result.key_selection.push_back(SLJIT_R(result.scratch_count++));
		}
	}
	PlanSljitRunCarriedData(payloads, descriptors, result.saved_count, lanes, result.scratch_count);
	for (idx_t lane_idx = 0; lane_idx < payloads.size(); lane_idx++) {
		const auto source = payloads[lane_idx].source_index;
		result.lane_sources.push_back(descriptors[lane_idx].has_payload ? source : 0);
	}
	result.lanes = std::move(lanes);
	return result;
}

//! Batches whose runs the runtime has the update carry (SljitNativeVectorInput::perfect_hash_carries_runs) keep each
//! run's states in registers and return; other batches continue to the jump returned. The keys are all flat or all
//! selected. A selected key is read at the entry its selection names: a scan hands an encoded key that repeats in runs
//! over as a dictionary, and a computed key comes as its values over its column's entries. A NULL key takes its NULL
//! slot, as in the update's other loops
static sljit_jump *EmitSljitPerfectHashRunCarriedRows(struct sljit_compiler *compiler,
                                                      const SljitPerfectHashFusedUpdatePlan &plan,
                                                      const SljitPerfectHashRunCarriedPlan &run_plan,
                                                      const vector<SljitNativeRegionExpressionPlan> &payloads,
                                                      vector<sljit_jump *> &group_out_of_range) {
	sljit_emit_op1(compiler, SLJIT_MOV_U8, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
	               offsetof(SljitNativeVectorInput, perfect_hash_carries_runs));
	auto other_rows = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0);
	sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
	               offsetof(SljitNativeVectorInput, group_data_array));
	for (idx_t group_idx = 0; group_idx < run_plan.key_data.size(); group_idx++) {
		sljit_emit_op1(compiler, SLJIT_MOV_P, run_plan.key_data[group_idx], 0, SLJIT_MEM1(SLJIT_R0),
		               SljitPointerArrayOffset(group_idx));
	}
	// the keys' validity masks: none at all where the array is absent
	sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
	               offsetof(SljitNativeVectorInput, group_validity_array));
	for (auto validity : run_plan.key_validity) {
		sljit_emit_op1(compiler, SLJIT_MOV, validity, 0, SLJIT_R0, 0);
	}
	auto no_validity_array = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0);
	for (idx_t group_idx = 0; group_idx < run_plan.key_validity.size(); group_idx++) {
		sljit_emit_op1(compiler, SLJIT_MOV_P, run_plan.key_validity[group_idx], 0, SLJIT_MEM1(SLJIT_R0),
		               SljitPointerArrayOffset(group_idx));
	}
	sljit_set_label(no_validity_array, sljit_emit_label(compiler));
	auto &groups = plan.group_plans;
	auto &descriptors = plan.codegen_plan.payload_descriptors;
	// the run key is the row's group index; a NULL key adds nothing to it
	bool nullable_keys = false;
	bool selected_keys = false;
	auto emit_key = [&]() {
		if (nullable_keys) {
			sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R0, 0, SLJIT_IMM, 0);
		}
		for (idx_t group_idx = 0; group_idx < groups.size(); group_idx++) {
			vector<sljit_jump *> key_is_null;
			auto key_index = SLJIT_S1;
			if (selected_keys) {
				key_index = SLJIT_R1;
				sljit_emit_op1(compiler, SLJIT_MOV_U32, key_index, 0,
				               SLJIT_MEM2(run_plan.key_selection[group_idx], SLJIT_S1), 2);
			}
			if (nullable_keys) {
				const auto validity = run_plan.key_validity[group_idx];
				auto key_valid = sljit_emit_cmp(compiler, SLJIT_EQUAL, validity, 0, SLJIT_IMM, 0);
				key_is_null.push_back(EmitJumpIfSljitValidityBitClear(compiler, validity, key_index, SLJIT_R4));
				sljit_set_label(key_valid, sljit_emit_label(compiler));
			}
			EmitLoadFusedAggregateGroupData(compiler, group_idx, groups[group_idx], key_index, SLJIT_R2,
			                                run_plan.key_data[group_idx], false, false);
			EmitSljitPerfectHashNormalizeGroupContribution(compiler, groups[group_idx], false);
			if (nullable_keys || group_idx != 0) {
				sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R0, 0, SLJIT_R0, 0, SLJIT_R2, 0);
			} else {
				sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R0, 0, SLJIT_R2, 0);
			}
			SetSljitJumpLabels(key_is_null, sljit_emit_label(compiler));
		}
	};
	// a run's group, in range, is an output group whose states the run sets
	auto emit_state = [&]() {
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_S4, 0, SLJIT_S3, 0);
		group_out_of_range.push_back(sljit_emit_cmp(compiler, SLJIT_GREATER_EQUAL, SLJIT_S4, 0, SLJIT_IMM,
		                                            NumericCast<sljit_sw>(plan.perfect_hash_group_count)));
		EmitSljitPerfectHashSetOutputGroup(compiler, SLJIT_S4, SljitPerfectHashTableRegisters());
		if (plan.valid_row_group_marking == SljitPerfectHashGroupMarking::FIRST_TOUCH) {
			sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
			               offsetof(SljitNativeVectorInput, perfect_hash_group_states_marked));
			sljit_emit_op1(compiler, SLJIT_MOV_U8, SLJIT_MEM2(SLJIT_R0, SLJIT_S4), 0, SLJIT_IMM, 1);
		}
		EmitSljitPerfectHashStatePointer(compiler, SLJIT_S4, SLJIT_S4, SljitPerfectHashTableRegisters());
	};
	// a loop for each of: keys with or without NULLs, payloads with or without NULLs
	auto emit_loops = [&]() {
		EmitSljitLoopMark(compiler,
		                  {SljitLoopKernel::PERFECT_HASH_AGGREGATE, SljitRunCarriedLoopVersion(selected_keys)});
		sljit_emit_op1(compiler, SLJIT_MOV_U8, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
		               offsetof(SljitNativeVectorInput, perfect_hash_group_all_valid));
		auto keys_with_nulls = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0);
		for (auto keys_nullable : {false, true}) {
			if (keys_nullable) {
				sljit_set_label(keys_with_nulls, sljit_emit_label(compiler));
			}
			nullable_keys = keys_nullable;
			sljit_emit_op1(compiler, SLJIT_MOV_U8, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
			               offsetof(SljitNativeVectorInput, perfect_hash_run_payloads_valid));
			auto nullable_rows = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0);
			for (auto shape : {SljitRunCarriedRowShape::FLAT, SljitRunCarriedRowShape::FLAT_NULLABLE}) {
				if (shape == SljitRunCarriedRowShape::FLAT_NULLABLE) {
					sljit_set_label(nullable_rows, sljit_emit_label(compiler));
				}
				EmitSljitRunCarriedRows(compiler, payloads, descriptors, run_plan.lanes, run_plan.lane_sources, shape,
				                        SLJIT_S3, -1, emit_key, emit_state);
				sljit_emit_return_void(compiler);
			}
		}
	};
	struct sljit_jump *flat_keys = nullptr;
	if (!run_plan.key_selection.empty()) {
		sljit_emit_op1(compiler, SLJIT_MOV_U8, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
		               offsetof(SljitNativeVectorInput, group_selection_all_present));
		flat_keys = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0);
		// the runtime completes the keys' selections (SljitSourceVectorScratch::CompleteSelections)
		sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
		               offsetof(SljitNativeVectorInput, group_sel_array));
		for (idx_t group_idx = 0; group_idx < run_plan.key_selection.size(); group_idx++) {
			sljit_emit_op1(compiler, SLJIT_MOV_P, run_plan.key_selection[group_idx], 0, SLJIT_MEM1(SLJIT_R0),
			               SljitPointerArrayOffset(group_idx));
		}
		selected_keys = true;
		emit_loops();
		sljit_set_label(flat_keys, sljit_emit_label(compiler));
	}
	selected_keys = false;
	emit_loops();
	return other_rows;
}

static unique_ptr<ExecutionRegionCodeHandle> BuildSljitNativePerfectHashGroupedFusedAggregateUpdateInternal(
    const ExecutionExpressionIR *predicate, const vector<SljitNativeRegionExpressionPlan> &payloads,
    const vector<ExecutionRegionAggregateInput> &aggregates, const vector<ExecutionRegionGroupInput> &groups,
    const vector<SljitNativeRegionExpressionPlan> &group_expressions, const ExecutionRegionAggregateContract &contract,
    const vector<bool> &source_not_null, const vector<Value> &source_min_values, const vector<Value> &source_max_values,
    SljitNativeAggregateUpdateFunction &function, SljitPerfectHashGroupWitness &group_witness,
    SljitRunCarriedKeys &run_keys, SljitCombinedSourceFacts &string_match_facts, string &error) {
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
	const auto run_plan = PlanSljitPerfectHashRunCarriedRows(predicate, update_plan, payloads, contract);
	auto enter_scratches = SljitTypedExpressionTreeEnterScratches(scratch_register_count);
	auto enter_saved = saved_register_count;
	if (run_plan.Ready()) {
		const auto float_count = MaxValue<sljit_s32>((enter_scratches >> 8) & 0xff, run_plan.float_count);
		enter_scratches =
		    MaxValue<sljit_s32>(enter_scratches & 0xff, run_plan.scratch_count) | SLJIT_ENTER_FLOAT(float_count);
		enter_saved = run_plan.saved_count;
	}
	sljit_emit_enter(compiler, 0, SLJIT_ARGS1V(P), enter_scratches, enter_saved, local_size);
	if (run_plan.Ready()) {
		EmitInitSljitNativeVectorLoop(compiler);
		auto other_rows =
		    EmitSljitPerfectHashRunCarriedRows(compiler, update_plan, run_plan, payloads, group_out_of_range);
		sljit_set_label(other_rows, sljit_emit_label(compiler));
	}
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
	    update_plan.null_sample_offset,
	    update_plan.null_guarded,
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
	run_keys = !run_plan.Ready()                ? SljitRunCarriedKeys::NONE
	           : run_plan.key_selection.empty() ? SljitRunCarriedKeys::FLAT
	                                            : SljitRunCarriedKeys::FLAT_OR_SELECTED;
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
    SljitRunCarriedKeys &run_keys, SljitCombinedSourceFacts &string_match_facts, string &error) {
	return BuildSljitNativePerfectHashGroupedFusedAggregateUpdateInternal(
	    nullptr, payloads, aggregates, groups, group_expressions, contract, source_not_null, source_min_values,
	    source_max_values, function, group_witness, run_keys, string_match_facts, error);
}

unique_ptr<ExecutionRegionCodeHandle> BuildSljitNativeFilteredPerfectHashGroupedFusedAggregateUpdate(
    const ExecutionExpressionIR &predicate, const vector<SljitNativeRegionExpressionPlan> &payloads,
    const vector<ExecutionRegionAggregateInput> &aggregates, const vector<ExecutionRegionGroupInput> &groups,
    const vector<SljitNativeRegionExpressionPlan> &group_expressions, const ExecutionRegionAggregateContract &contract,
    const vector<bool> &source_not_null, const vector<Value> &source_min_values, const vector<Value> &source_max_values,
    SljitNativeAggregateUpdateFunction &function, SljitPerfectHashGroupWitness &group_witness,
    SljitCombinedSourceFacts &string_match_facts, string &error) {
	// an update that filters its rows carries no runs
	SljitRunCarriedKeys run_keys;
	return BuildSljitNativePerfectHashGroupedFusedAggregateUpdateInternal(
	    &predicate, payloads, aggregates, groups, group_expressions, contract, source_not_null, source_min_values,
	    source_max_values, function, group_witness, run_keys, string_match_facts, error);
}

} // namespace duckdb
