#include "sljit_aggregate_perfect_hash_update_codegen.hpp"

#include "sljit_aggregate_fused_codegen.hpp"
#include "sljit_aggregate_perfect_hash_codegen.hpp"
#include "sljit_aggregate_perfect_hash_local_codegen.hpp"
#include "sljit_codegen_internal.hpp"
#include "sljit_codegen_util.hpp"
#include "sljit_row_shape_loops.hpp"

#include "sljitLir.h"

#include <algorithm>
#include <functional>

namespace duckdb {

static sljit_s32 SljitPerfectHashGroupSelectionArrayBaseReg() {
	return GetSljitNativeVectorRegisterLayout().optional_invariant;
}

static void EmitSljitPerfectHashGroupSelectionArrayBase(struct sljit_compiler *compiler) {
	const auto group_selection_array_base = SljitPerfectHashGroupSelectionArrayBaseReg();
	if (group_selection_array_base == 0) {
		return;
	}
	sljit_emit_op1(compiler, SLJIT_MOV_P, group_selection_array_base, 0, SLJIT_MEM1(SLJIT_S0),
	               offsetof(SljitNativeVectorInput, group_sel_array));
}

struct SljitPerfectHashUpdateLoopOptions {
	bool reset_index = false;
	bool direct_logical_index = false;
	bool predicate_fast_path = false;
	bool all_valid = false;
	bool no_source_selection = false;
	const vector<SljitTypedExpressionTreeLoopHoist> *predicate_data_hoists = nullptr;
	bool load_fast_group_data_array_base = false;
	bool load_fast_group_dictionary_runtime_array_base = false;
	SljitPerfectHashGroupLookupOptions group_lookup;
	bool load_common_selected_source_index = false;
	SljitPerfectHashPayloadUpdateOptions payload_update;
	//! the packed loop the rows run first where they branch on the predicate, leaving S1 at the first row it did not
	//! take
	std::function<void()> branching_prelude;
};

static void EmitSljitPerfectHashFastGroupDataArrayBase(struct sljit_compiler *compiler) {
	sljit_emit_op1(compiler, SLJIT_MOV_P, GetSljitPerfectHashRegisterLayout().state, 0, SLJIT_MEM1(SLJIT_S0),
	               offsetof(SljitNativeVectorInput, group_data_array));
}

static void EmitSljitPerfectHashFastGroupDictionaryRuntimeArrayBase(struct sljit_compiler *compiler) {
	sljit_emit_op1(compiler, SLJIT_MOV_P, GetSljitPerfectHashRegisterLayout().state, 0, SLJIT_MEM1(SLJIT_S0),
	               offsetof(SljitNativeVectorInput, perfect_hash_dictionary_groups));
}

static void EmitSljitPerfectHashRowUpdate(const SljitPerfectHashFusedUpdateEmitContext &context,
                                          const SljitPerfectHashGroupLookupOptions &group_lookup,
                                          const SljitPerfectHashPayloadUpdateOptions &payload_update,
                                          bool load_common_selected_source_index) {
	auto compiler = context.compiler;
	D_ASSERT(group_lookup.group_marking == SljitPerfectHashGroupMarking::PER_ROW || payload_update.all_valid);
	EmitSljitPerfectHashGroupLookup(context, group_lookup);
	if (load_common_selected_source_index) {
		EmitLoadSljitCommonSelectedSourceIndex(compiler);
	}
	auto updates = payload_update;
	updates.states_marked_on_first_touch = group_lookup.group_marking == SljitPerfectHashGroupMarking::FIRST_TOUCH;
	EmitSljitPerfectHashPayloadUpdates(context, updates);
}

//! Rows whose predicate and payloads read valid values update by the predicate's outcome where the plan allows it
//! (SljitPerfectHashFusedUpdatePlan::row_guard_offset) and a batch's sample chooses it (SLJIT_PREDICATE_SAMPLE_ROWS)
static bool SljitPerfectHashLoopGuardsRows(const SljitPerfectHashFusedUpdateEmitContext &context,
                                           const SljitPerfectHashUpdateLoopOptions &options) {
	return context.row_guard_offset >= 0 && context.predicate && options.all_valid &&
	       options.payload_update.all_valid && !options.payload_update.null_rows;
}

static sljit_jump *EmitSljitPerfectHashUpdateLoop(const SljitPerfectHashFusedUpdateEmitContext &context,
                                                  const SljitPerfectHashUpdateLoopOptions &options) {
	auto compiler = context.compiler;
	if (options.reset_index) {
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_S1, 0, SLJIT_IMM, 0);
	}
	auto group_lookup = options.group_lookup;
	group_lookup.expression_fast_path = options.payload_update.fast_path;
	group_lookup.expression_all_valid = options.payload_update.all_valid;
	// the payloads read their rows through the common selection the row loads after the lookup: a group expression,
	// evaluated before that load, resolves each source's selection itself
	group_lookup.expression_no_source_selection =
	    options.payload_update.no_source_selection && !options.load_common_selected_source_index;
	group_lookup.expression_data_hoists = options.payload_update.payload_data_hoists;
	auto emit_row_start = [&]() {
		EmitLoadFusedAggregateExecuteIndex(compiler, options.direct_logical_index);
	};
	auto emit_array_bases = [&]() {
		if (options.load_fast_group_data_array_base) {
			EmitSljitPerfectHashFastGroupDataArrayBase(compiler);
		}
		if (options.load_fast_group_dictionary_runtime_array_base) {
			EmitSljitPerfectHashFastGroupDictionaryRuntimeArrayBase(compiler);
		}
	};
	auto emit_predicate_value = [&]() {
		EmitSljitPerfectHashPredicateValue(context, options.predicate_fast_path, options.all_valid,
		                                   options.no_source_selection, options.predicate_data_hoists);
	};
	auto emit_branching_rows = [&]() {
		if (options.branching_prelude) {
			options.branching_prelude();
		}
		vector<sljit_jump *> done;
		auto loop = EmitSljitRowLoopHead(compiler, done);
		emit_row_start();
		auto predicate_skip_jumps =
		    EmitSljitPerfectHashPredicateSkipJumps(context, options.predicate_fast_path, options.all_valid,
		                                           options.no_source_selection, options.predicate_data_hoists);
		emit_array_bases();
		EmitSljitPerfectHashRowUpdate(context, group_lookup, options.payload_update,
		                              options.load_common_selected_source_index);
		EmitSljitPerfectHashPredicateSkipLabel(compiler, predicate_skip_jumps);
		return EmitSljitRowLoopLatchExit(compiler, loop, done);
	};
	if (!SljitPerfectHashLoopGuardsRows(context, options)) {
		return emit_branching_rows();
	}
	// the batch's first rows count what the predicate keeps; then every row runs guarded, or branching on it
	const auto guard_offset = context.row_guard_offset;
	const auto kept_offset = guard_offset + NumericCast<sljit_sw>(sizeof(sljit_sw));
	const auto count_offset = guard_offset + NumericCast<sljit_sw>(2 * sizeof(sljit_sw));
	const auto start_offset = guard_offset + NumericCast<sljit_sw>(3 * sizeof(sljit_sw));
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_SP), kept_offset, SLJIT_IMM, 0);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_SP), count_offset, SLJIT_S2, 0);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_SP), start_offset, SLJIT_S1, 0);
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R0, 0, SLJIT_S1, 0, SLJIT_IMM, SLJIT_PREDICATE_SAMPLE_ROWS);
	auto whole_batch = sljit_emit_cmp(compiler, SLJIT_GREATER_EQUAL, SLJIT_R0, 0, SLJIT_S2, 0);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_S2, 0, SLJIT_R0, 0);
	sljit_set_label(whole_batch, sljit_emit_label(compiler));
	vector<sljit_jump *> sample_done;
	auto sample_loop = EmitSljitRowLoopHead(compiler, sample_done);
	emit_row_start();
	emit_predicate_value();
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_MEM1(SLJIT_SP), kept_offset, SLJIT_MEM1(SLJIT_SP), kept_offset, SLJIT_R2,
	               0);
	sljit_set_label(EmitSljitRowLoopLatchExit(compiler, sample_loop, sample_done), sljit_emit_label(compiler));
	sljit_emit_op2(compiler, SLJIT_SUB, SLJIT_R0, 0, SLJIT_S1, 0, SLJIT_MEM1(SLJIT_SP), start_offset);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_S1, 0, SLJIT_MEM1(SLJIT_SP), start_offset);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_S2, 0, SLJIT_MEM1(SLJIT_SP), count_offset);
	auto branching = EmitSljitPredicateSampleBranchJumps(compiler, SLJIT_MEM1(SLJIT_SP), kept_offset, SLJIT_R0);

	vector<sljit_jump *> guarded_exits;
	auto guarded_loop = EmitSljitRowLoopHead(compiler, guarded_exits);
	emit_row_start();
	emit_predicate_value();
	sljit_emit_op2(compiler, SLJIT_SUB, SLJIT_MEM1(SLJIT_SP), guard_offset, SLJIT_IMM, 0, SLJIT_R2, 0);
	emit_array_bases();
	auto guarded_updates = options.payload_update;
	guarded_updates.row_guarded = true;
	EmitSljitPerfectHashRowUpdate(context, group_lookup, guarded_updates, options.load_common_selected_source_index);
	vector<sljit_jump *> done {EmitSljitRowLoopLatchExit(compiler, guarded_loop, guarded_exits)};
	SetSljitJumpLabels(branching, sljit_emit_label(compiler));
	done.push_back(emit_branching_rows());
	SetSljitJumpLabels(done, sljit_emit_label(compiler));
	return sljit_emit_jump(compiler, SLJIT_JUMP);
}

static void EmitSljitPerfectHashFastSourceDataHoists(struct sljit_compiler *compiler,
                                                     const SljitPerfectHashFusedUpdatePlan &update_plan) {
	if (!update_plan.hoist_fast_source_data_pointers) {
		return;
	}
	for (idx_t hoist_idx = update_plan.source_data_hoists.size();
	     hoist_idx < update_plan.fast_source_data_hoists.size(); hoist_idx++) {
		auto &hoist = update_plan.fast_source_data_hoists[hoist_idx];
		sljit_emit_op1(compiler, SLJIT_MOV_P, hoist.location.operand, 0, SLJIT_MEM1(SLJIT_S5),
		               SljitPointerArrayOffset(hoist.source_index));
	}
}

static SljitPerfectHashGroupLookupOptions
SljitPerfectHashDirectGroupLookupOptions(const SljitPerfectHashFusedUpdateEmitContext &context,
                                         bool use_fast_group_data_array_base);
static SljitPerfectHashPayloadUpdateOptions
SljitPerfectHashPayloadUpdateOptionsForLoop(bool fast_path, bool all_valid, bool no_source_selection,
                                            const vector<SljitTypedExpressionTreeLoopHoist> *payload_data_hoists);

static SljitPerfectHashGroupLookupOptions
SljitPerfectHashDirectGroupLookupOptions(const SljitPerfectHashFusedUpdateEmitContext &context,
                                         bool use_fast_group_data_array_base) {
	SljitPerfectHashGroupLookupOptions result;
	result.materialize_state_pointer = !context.dense_reduction_plan.Ready();
	result.group_marking = context.valid_row_group_marking;
	result.direct_group_index = true;
	result.use_fast_group_data_array_base = use_fast_group_data_array_base;
	return result;
}

static SljitPerfectHashGroupLookupOptions
SljitPerfectHashSelectedGroupLookupOptions(const SljitPerfectHashFusedUpdateEmitContext &context) {
	SljitPerfectHashGroupLookupOptions result;
	result.materialize_state_pointer = !context.dense_reduction_plan.Ready();
	result.group_marking = context.valid_row_group_marking;
	return result;
}

static SljitPerfectHashPayloadUpdateOptions
SljitPerfectHashPayloadUpdateOptionsForLoop(bool fast_path, bool all_valid, bool no_source_selection,
                                            const vector<SljitTypedExpressionTreeLoopHoist> *payload_data_hoists) {
	SljitPerfectHashPayloadUpdateOptions result;
	result.fast_path = fast_path;
	result.all_valid = all_valid;
	result.no_source_selection = no_source_selection;
	result.payload_data_hoists = payload_data_hoists;
	return result;
}

//! Loads the key registers of a loop whose keys are all selected, with their dictionary contribution maps when the
//! loop caches contributions, for its lookup to read
static void EmitSljitPerfectHashAllSelectedGroupKeys(struct sljit_compiler *compiler,
                                                     const SljitPerfectHashFusedUpdatePlan &update_plan,
                                                     bool contributions, SljitPerfectHashGroupLookupOptions &lookup) {
	EmitSljitPerfectHashGroupSelectionArrayBase(compiler);
	EmitLoadSljitPerfectHashGroupKeyRegisters(compiler, update_plan.group_key_registers, contributions);
	lookup.group_keys = &update_plan.group_key_registers;
}

static SljitPerfectHashUpdateLoopOptions SljitPerfectHashDictionaryGroupLoopOptions(
    const SljitPerfectHashFusedUpdateEmitContext &context, const SljitPerfectHashFusedUpdatePlan &update_plan,
    const vector<SljitTypedExpressionTreeLoopHoist> *data_hoists, bool payload_uses_common_selection) {
	SljitPerfectHashUpdateLoopOptions result;
	result.reset_index = true;
	result.direct_logical_index = true;
	result.all_valid = true;
	result.predicate_data_hoists = data_hoists;
	const auto &registers = GetSljitPerfectHashRegisterLayout();
	// the rows read the runtime array only for the contribution maps no key register holds
	const auto &keys = update_plan.group_key_registers;
	const bool maps_in_registers = std::all_of(
	    keys.begin(), keys.end(), [](const SljitPerfectHashGroupKeyRegisters &key) { return key.contributions != 0; });
	result.load_fast_group_dictionary_runtime_array_base = registers.has_dedicated_state && !maps_in_registers;
	result.group_lookup = SljitPerfectHashSelectedGroupLookupOptions(context);
	result.group_lookup.group_selection_all_present = true;
	result.group_lookup.use_dictionary_group_contributions = true;
	result.group_lookup.group_sel_array_base_reg = SljitPerfectHashGroupSelectionArrayBaseReg();
	result.group_lookup.group_dictionary_runtime_array_base_reg =
	    result.load_fast_group_dictionary_runtime_array_base ? registers.state : 0;
	result.load_common_selected_source_index = payload_uses_common_selection;
	result.payload_update =
	    SljitPerfectHashPayloadUpdateOptionsForLoop(false, true, payload_uses_common_selection, data_hoists);
	return result;
}

// The packed-predicate hybrid loop emits this body once per matching lane: load the
// selected execute index, re-establish the hoisted group array base the packed loop
// may have clobbered, and update the row through the fast expression path.
static void EmitSljitPerfectHashSimdLaneRowUpdate(const SljitPerfectHashFusedUpdateEmitContext &context,
                                                  SljitPerfectHashGroupLookupOptions lookup,
                                                  const SljitPerfectHashPayloadUpdateOptions &payload_update,
                                                  const vector<SljitTypedExpressionTreeLoopHoist> *data_hoists,
                                                  void (*emit_hoisted_array_base)(struct sljit_compiler *)) {
	EmitLoadFusedAggregateExecuteIndex(context.compiler, true);
	if (emit_hoisted_array_base) {
		emit_hoisted_array_base(context.compiler);
	}
	lookup.expression_fast_path = true;
	lookup.expression_all_valid = true;
	lookup.expression_data_hoists = data_hoists;
	EmitSljitPerfectHashRowUpdate(context, lookup, payload_update, false);
}

static sljit_jump *EmitSljitPerfectHashFlatFastLoop(const SljitPerfectHashFusedUpdateEmitContext &context,
                                                    const SljitPerfectHashFusedUpdatePlan &update_plan,
                                                    const vector<SljitTypedExpressionTreeLoopHoist> *fast_data_hoists) {
	auto compiler = context.compiler;
	SljitPerfectHashUpdateLoopOptions loop_options;
	loop_options.direct_logical_index = true;
	loop_options.predicate_fast_path = true;
	loop_options.all_valid = true;
	loop_options.predicate_data_hoists = fast_data_hoists;
	loop_options.load_fast_group_data_array_base = update_plan.hoist_fast_group_data_array_base;
	loop_options.group_lookup =
	    SljitPerfectHashDirectGroupLookupOptions(context, update_plan.hoist_fast_group_data_array_base);
	loop_options.payload_update = SljitPerfectHashPayloadUpdateOptionsForLoop(true, true, false, fast_data_hoists);
	if (update_plan.predicate_simd_plan.supported) {
		loop_options.branching_prelude = [&]() {
			EmitSljitTypedExpressionTreeSimdHybridFilterLoop(
			    compiler, *context.predicate, update_plan.predicate_simd_plan, update_plan.predicate_simd_mask_offset,
			    [&]() {
				    EmitSljitPerfectHashSimdLaneRowUpdate(
				        context, loop_options.group_lookup, loop_options.payload_update, fast_data_hoists,
				        update_plan.hoist_fast_group_data_array_base ? EmitSljitPerfectHashFastGroupDataArrayBase
				                                                     : nullptr);
			    });
		};
	}
	return EmitSljitPerfectHashUpdateLoop(context, loop_options);
}

// Flat rows with valid group keys whose payload sources may be NULL. Group and state flags are set per row: a state
// whose payloads were all NULL keeps its flag unset.
static vector<sljit_jump *>
EmitSljitPerfectHashNullCheckedLoop(const SljitPerfectHashFusedUpdateEmitContext &context,
                                    const vector<SljitTypedExpressionTreeLoopHoist> *data_hoists) {
	auto compiler = context.compiler;
	const auto &registers = GetSljitNativeVectorRegisterLayout();
	if (registers.HasOptionalInvariant()) {
		// the source validity array: the fast loops may keep a source data pointer in this register
		sljit_emit_op1(compiler, SLJIT_MOV_P, registers.optional_invariant, 0, SLJIT_MEM1(SLJIT_S0),
		               offsetof(SljitNativeVectorInput, source_validity_array));
	}
	SljitRowShapeLoops loops(compiler, context.overflows);
	loops.predicate = context.predicate;
	loops.hoists = data_hoists;
	loops.emit_row = [&](SljitRowShape, const SljitTreeRowAccess &) {
		auto lookup = SljitPerfectHashDirectGroupLookupOptions(context, false);
		lookup.group_marking = SljitPerfectHashGroupMarking::PER_ROW;
		auto payload_update = SljitPerfectHashPayloadUpdateOptionsForLoop(true, false, false, data_hoists);
		payload_update.null_rows = true;
		EmitSljitPerfectHashRowUpdate(context, lookup, payload_update, false);
	};
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_S1, 0, SLJIT_IMM, 0);
	return loops.EmitShapeLoop(SljitRowShape::FLAT_NULLABLE,
	                           [&]() { EmitLoadFusedAggregateExecuteIndex(compiler, true); });
}

//! The dictionary loops run only when every group key caches dictionary contributions; other plans omit them
static bool SljitPerfectHashGroupsCacheDictionaryContributions(const vector<SljitPerfectHashGroupPlan> &groups) {
	for (auto &group : groups) {
		if (!SljitPerfectHashGroupKeyCachesDictionaryContributions(group.expression_kind,
		                                                           group.string_compress_target_size)) {
			return false;
		}
	}
	return !groups.empty();
}

static sljit_jump *
EmitSljitPerfectHashFlatPayloadDictionaryGroupLoop(const SljitPerfectHashFusedUpdateEmitContext &context,
                                                   const SljitPerfectHashFusedUpdatePlan &update_plan,
                                                   const vector<SljitTypedExpressionTreeLoopHoist> *data_hoists) {
	auto compiler = context.compiler;
	auto loop_options = SljitPerfectHashDictionaryGroupLoopOptions(context, update_plan, data_hoists, false);
	EmitSljitPerfectHashAllSelectedGroupKeys(compiler, update_plan, true, loop_options.group_lookup);
	loop_options.reset_index = false;
	loop_options.predicate_fast_path = true;
	loop_options.predicate_data_hoists = data_hoists;
	loop_options.payload_update = SljitPerfectHashPayloadUpdateOptionsForLoop(true, true, false, data_hoists);
	if (update_plan.predicate_simd_plan.supported) {
		EmitSljitTypedExpressionTreeSimdHybridFilterLoop(
		    compiler, *context.predicate, update_plan.predicate_simd_plan, update_plan.predicate_simd_mask_offset,
		    [&]() {
			    EmitSljitPerfectHashSimdLaneRowUpdate(context, loop_options.group_lookup, loop_options.payload_update,
			                                          data_hoists,
			                                          loop_options.load_fast_group_dictionary_runtime_array_base
			                                              ? EmitSljitPerfectHashFastGroupDictionaryRuntimeArrayBase
			                                              : nullptr);
		    });
	}
	return EmitSljitPerfectHashUpdateLoop(context, loop_options);
}

static sljit_jump *EmitSljitPerfectHashFlatPayloadSelectedGroupLoop(
    const SljitPerfectHashFusedUpdateEmitContext &context, const SljitPerfectHashFusedUpdatePlan &update_plan,
    const vector<SljitTypedExpressionTreeLoopHoist> *data_hoists, bool use_group_data_array_base_reg) {
	auto compiler = context.compiler;
	SljitPerfectHashUpdateLoopOptions loop_options;
	loop_options.direct_logical_index = true;
	loop_options.predicate_fast_path = true;
	loop_options.all_valid = true;
	loop_options.predicate_data_hoists = data_hoists;
	loop_options.load_fast_group_data_array_base = use_group_data_array_base_reg;
	loop_options.group_lookup = SljitPerfectHashSelectedGroupLookupOptions(context);
	EmitSljitPerfectHashAllSelectedGroupKeys(compiler, update_plan, false, loop_options.group_lookup);
	loop_options.group_lookup.group_selection_all_present = true;
	loop_options.group_lookup.group_sel_array_base_reg = SljitPerfectHashGroupSelectionArrayBaseReg();
	loop_options.group_lookup.group_data_array_base_reg_override =
	    use_group_data_array_base_reg ? GetSljitPerfectHashRegisterLayout().state : 0;
	loop_options.payload_update = SljitPerfectHashPayloadUpdateOptionsForLoop(true, true, false, data_hoists);
	if (update_plan.predicate_simd_plan.supported) {
		EmitSljitTypedExpressionTreeSimdHybridFilterLoop(
		    compiler, *context.predicate, update_plan.predicate_simd_plan, update_plan.predicate_simd_mask_offset,
		    [&]() {
			    EmitSljitPerfectHashSimdLaneRowUpdate(
			        context, loop_options.group_lookup, loop_options.payload_update, data_hoists,
			        loop_options.load_fast_group_data_array_base ? EmitSljitPerfectHashFastGroupDataArrayBase
			                                                     : nullptr);
		    });
	}
	return EmitSljitPerfectHashUpdateLoop(context, loop_options);
}

void EmitSljitPerfectHashFusedUpdateLoops(const SljitPerfectHashFusedUpdateEmitContext &context,
                                          const SljitPerfectHashFusedUpdatePlan &update_plan) {
	auto compiler = context.compiler;
	const auto data_hoists = update_plan.hoist_source_data_pointers ? &update_plan.source_data_hoists : nullptr;
	const auto fast_data_hoists =
	    update_plan.hoist_fast_source_data_pointers ? &update_plan.fast_source_data_hoists : data_hoists;
	const bool can_use_common_selected_group_data_base_reg =
	    update_plan.dedicated_state_register || update_plan.dedicated_reduction_state_register;

	struct sljit_jump *fast_done = nullptr;
	const bool dictionary_groups = SljitPerfectHashGroupsCacheDictionaryContributions(context.group_plans);
	struct sljit_jump *flat_payload_dictionary_group_done = nullptr;
	struct sljit_jump *flat_payload_selected_group_done = nullptr;
	struct sljit_jump *logical_fast_done = nullptr;
	struct sljit_jump *common_source_dictionary_group_fast_done = nullptr;
	struct sljit_jump *selected_source_dictionary_group_fast_done = nullptr;
	struct sljit_jump *common_selected_group_present_fast_done = nullptr;
	struct sljit_jump *common_selected_fast_done = nullptr;
	struct sljit_jump *selected_fast_done = nullptr;
	vector<sljit_jump *> null_checked_exits;
	struct sljit_jump *flat_nullable_done = nullptr;
	struct sljit_jump *use_nullable_group_loop = nullptr;
	struct sljit_jump *use_partially_selected_group_loop = nullptr;

	if (update_plan.codegen_plan.fast_path_supported) {
		sljit_emit_op1(compiler, SLJIT_MOV_U8, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
		               offsetof(SljitNativeVectorInput, expression_tree_flat_all_valid));
		auto use_generic_loop = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0);
		sljit_emit_op1(compiler, SLJIT_MOV_U8, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
		               offsetof(SljitNativeVectorInput, perfect_hash_group_flat_all_valid));
		auto use_selected_group_loop = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0);
		EmitSljitPerfectHashFastSourceDataHoists(compiler, update_plan);
		fast_done = EmitSljitPerfectHashFlatFastLoop(context, update_plan, fast_data_hoists);

		sljit_set_label(use_selected_group_loop, sljit_emit_label(compiler));
		sljit_emit_op1(compiler, SLJIT_MOV_U8, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
		               offsetof(SljitNativeVectorInput, perfect_hash_group_all_valid));
		use_nullable_group_loop = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0);
		if (dictionary_groups) {
			sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
			               offsetof(SljitNativeVectorInput, perfect_hash_dictionary_groups));
			auto use_uncached_selected_group_loop = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0);
			flat_payload_dictionary_group_done =
			    EmitSljitPerfectHashFlatPayloadDictionaryGroupLoop(context, update_plan, data_hoists);
			sljit_set_label(use_uncached_selected_group_loop, sljit_emit_label(compiler));
		}
		sljit_emit_op1(compiler, SLJIT_MOV_U8, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
		               offsetof(SljitNativeVectorInput, group_selection_all_present));
		use_partially_selected_group_loop = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0);
		flat_payload_selected_group_done = EmitSljitPerfectHashFlatPayloadSelectedGroupLoop(
		    context, update_plan, data_hoists, can_use_common_selected_group_data_base_reg);

		auto generic_loop_label = sljit_emit_label(compiler);
		sljit_set_label(use_generic_loop, generic_loop_label);
		sljit_emit_op1(compiler, SLJIT_MOV_U8, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
		               offsetof(SljitNativeVectorInput, perfect_hash_inputs_all_valid));
		auto use_generic_selected_loop = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0);
		EmitSljitPerfectHashFastSourceDataHoists(compiler, update_plan);
		sljit_emit_op1(compiler, SLJIT_MOV_U8, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
		               offsetof(SljitNativeVectorInput, perfect_hash_inputs_flat_no_selection));
		auto use_source_selected_loop = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0);

		SljitPerfectHashUpdateLoopOptions loop_options;
		loop_options.reset_index = true;
		loop_options.all_valid = true;
		loop_options.no_source_selection = true;
		loop_options.predicate_data_hoists = fast_data_hoists;
		loop_options.group_lookup = SljitPerfectHashDirectGroupLookupOptions(context, false);
		loop_options.payload_update = SljitPerfectHashPayloadUpdateOptionsForLoop(false, true, true, fast_data_hoists);
		logical_fast_done = EmitSljitPerfectHashUpdateLoop(context, loop_options);

		sljit_set_label(use_source_selected_loop, sljit_emit_label(compiler));
		sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
		               offsetof(SljitNativeVectorInput, source_common_sel));
		auto use_per_source_selected_loop = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0);
		if (dictionary_groups) {
			sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R1, 0, SLJIT_MEM1(SLJIT_S0),
			               offsetof(SljitNativeVectorInput, perfect_hash_dictionary_groups));
			auto use_decoded_common_group_loop = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R1, 0, SLJIT_IMM, 0);
			loop_options = SljitPerfectHashDictionaryGroupLoopOptions(context, update_plan, data_hoists, true);
			EmitSljitPerfectHashAllSelectedGroupKeys(compiler, update_plan, true, loop_options.group_lookup);
			common_source_dictionary_group_fast_done = EmitSljitPerfectHashUpdateLoop(context, loop_options);
			sljit_set_label(use_decoded_common_group_loop, sljit_emit_label(compiler));
		}
		sljit_emit_op1(compiler, SLJIT_MOV_U8, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
		               offsetof(SljitNativeVectorInput, group_selection_all_present));
		auto use_nullable_common_selected_loop = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0);

		loop_options = SljitPerfectHashUpdateLoopOptions();
		loop_options.reset_index = true;
		loop_options.direct_logical_index = true;
		loop_options.all_valid = true;
		loop_options.predicate_data_hoists = data_hoists;
		loop_options.load_fast_group_data_array_base = can_use_common_selected_group_data_base_reg;
		loop_options.group_lookup = SljitPerfectHashSelectedGroupLookupOptions(context);
		EmitSljitPerfectHashAllSelectedGroupKeys(compiler, update_plan, false, loop_options.group_lookup);
		loop_options.group_lookup.group_selection_all_present = true;
		loop_options.group_lookup.group_sel_array_base_reg = SljitPerfectHashGroupSelectionArrayBaseReg();
		loop_options.group_lookup.group_data_array_base_reg_override =
		    can_use_common_selected_group_data_base_reg ? GetSljitPerfectHashRegisterLayout().state : 0;
		loop_options.load_common_selected_source_index = true;
		loop_options.payload_update = SljitPerfectHashPayloadUpdateOptionsForLoop(false, true, true, data_hoists);
		common_selected_group_present_fast_done = EmitSljitPerfectHashUpdateLoop(context, loop_options);

		sljit_set_label(use_nullable_common_selected_loop, sljit_emit_label(compiler));
		loop_options = SljitPerfectHashUpdateLoopOptions();
		loop_options.reset_index = true;
		loop_options.direct_logical_index = true;
		loop_options.all_valid = true;
		loop_options.predicate_data_hoists = fast_data_hoists;
		loop_options.group_lookup = SljitPerfectHashSelectedGroupLookupOptions(context);
		loop_options.load_common_selected_source_index = true;
		loop_options.payload_update = SljitPerfectHashPayloadUpdateOptionsForLoop(false, true, true, fast_data_hoists);
		common_selected_fast_done = EmitSljitPerfectHashUpdateLoop(context, loop_options);

		sljit_set_label(use_per_source_selected_loop, sljit_emit_label(compiler));
		if (dictionary_groups) {
			sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
			               offsetof(SljitNativeVectorInput, perfect_hash_dictionary_groups));
			auto use_decoded_per_source_group_loop = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0);
			loop_options = SljitPerfectHashDictionaryGroupLoopOptions(context, update_plan, data_hoists, false);
			EmitSljitPerfectHashAllSelectedGroupKeys(compiler, update_plan, true, loop_options.group_lookup);
			selected_source_dictionary_group_fast_done = EmitSljitPerfectHashUpdateLoop(context, loop_options);
			sljit_set_label(use_decoded_per_source_group_loop, sljit_emit_label(compiler));
		}
		loop_options = SljitPerfectHashUpdateLoopOptions();
		loop_options.reset_index = true;
		loop_options.all_valid = true;
		loop_options.predicate_data_hoists = fast_data_hoists;
		loop_options.group_lookup = SljitPerfectHashSelectedGroupLookupOptions(context);
		loop_options.payload_update = SljitPerfectHashPayloadUpdateOptionsForLoop(false, true, false, fast_data_hoists);
		selected_fast_done = EmitSljitPerfectHashUpdateLoop(context, loop_options);

		auto generic_selected_loop_label = sljit_emit_label(compiler);
		sljit_set_label(use_generic_selected_loop, generic_selected_loop_label);
		sljit_set_label(use_nullable_group_loop, generic_selected_loop_label);
		sljit_set_label(use_partially_selected_group_loop, generic_selected_loop_label);

		// Flat inputs with nullable group keys or payloads: every input is read at the row's position, and validity
		// is checked as in the generic loop. Group flags are set per row: a group whose payloads were all NULL keeps
		// its states unset.
		sljit_emit_op1(compiler, SLJIT_MOV_U8, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
		               offsetof(SljitNativeVectorInput, perfect_hash_inputs_flat_no_selection));
		auto inputs_selected = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0);
		if (update_plan.null_checked_loop) {
			sljit_emit_op1(compiler, SLJIT_MOV_U8, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
			               offsetof(SljitNativeVectorInput, perfect_hash_group_all_valid));
			auto groups_nullable = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0);
			null_checked_exits = EmitSljitPerfectHashNullCheckedLoop(context, data_hoists);
			sljit_set_label(groups_nullable, sljit_emit_label(compiler));
		}
		loop_options = SljitPerfectHashUpdateLoopOptions();
		loop_options.reset_index = true;
		loop_options.direct_logical_index = true;
		loop_options.no_source_selection = true;
		loop_options.predicate_data_hoists = data_hoists;
		loop_options.group_lookup.check_group_validity = true;
		loop_options.group_lookup.materialize_state_pointer = !update_plan.dense_reduction_plan.Ready();
		loop_options.group_lookup.direct_group_index = true;
		loop_options.payload_update = SljitPerfectHashPayloadUpdateOptionsForLoop(false, false, true, data_hoists);
		flat_nullable_done = EmitSljitPerfectHashUpdateLoop(context, loop_options);
		auto generic_label = sljit_emit_label(compiler);
		sljit_set_label(inputs_selected, generic_label);
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_S1, 0, SLJIT_IMM, 0);
	}

	SljitPerfectHashUpdateLoopOptions loop_options;
	loop_options.group_lookup.check_group_validity = true;
	loop_options.group_lookup.materialize_state_pointer = !update_plan.dense_reduction_plan.Ready();
	loop_options.payload_update = SljitPerfectHashPayloadUpdateOptionsForLoop(false, false, false, data_hoists);
	auto done = EmitSljitPerfectHashUpdateLoop(context, loop_options);

	auto done_label = sljit_emit_label(compiler);
	if (fast_done) {
		sljit_set_label(fast_done, done_label);
	}
	if (flat_payload_dictionary_group_done) {
		sljit_set_label(flat_payload_dictionary_group_done, done_label);
	}
	if (flat_payload_selected_group_done) {
		sljit_set_label(flat_payload_selected_group_done, done_label);
	}
	if (logical_fast_done) {
		sljit_set_label(logical_fast_done, done_label);
	}
	if (common_source_dictionary_group_fast_done) {
		sljit_set_label(common_source_dictionary_group_fast_done, done_label);
	}
	if (selected_source_dictionary_group_fast_done) {
		sljit_set_label(selected_source_dictionary_group_fast_done, done_label);
	}
	if (common_selected_group_present_fast_done) {
		sljit_set_label(common_selected_group_present_fast_done, done_label);
	}
	if (common_selected_fast_done) {
		sljit_set_label(common_selected_fast_done, done_label);
	}
	if (selected_fast_done) {
		sljit_set_label(selected_fast_done, done_label);
	}
	SetSljitJumpLabels(null_checked_exits, done_label);
	if (flat_nullable_done) {
		sljit_set_label(flat_nullable_done, done_label);
	}
	sljit_set_label(done, done_label);
}

} // namespace duckdb
