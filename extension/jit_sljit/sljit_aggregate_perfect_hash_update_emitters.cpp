#include "sljit_aggregate_perfect_hash_update_codegen.hpp"

#include "sljit_aggregate_fused_codegen.hpp"
#include "sljit_aggregate_primitive_codegen.hpp"
#include "sljit_codegen_internal.hpp"
#include "sljit_codegen_util.hpp"

#include "duckdb/common/types/cast_helpers.hpp"
#include "duckdb/common/types/string_type.hpp"

#include "sljitLir.h"

#include <algorithm>

namespace duckdb {

//! How a row reads the expression sources: SELECTED rows hold the source selections in S4, loaded here
static SljitTreeRowAccess
EmitSljitPerfectHashTreeRowAccess(const SljitPerfectHashFusedUpdateEmitContext &context, bool fast_path, bool all_valid,
                                  bool no_source_selection,
                                  const vector<SljitTypedExpressionTreeLoopHoist> *data_hoists) {
	auto compiler = context.compiler;
	SljitTreeRowAccess row;
	row.hoists = data_hoists;
	row.nullable = !(fast_path || all_valid);
	// sources without selections of their own read the row's logical index, NULLs or not
	if (!fast_path) {
		row.index_mode = no_source_selection ? SljitTypedExpressionTreeFastIndexMode::LOGICAL
		                                     : SljitTypedExpressionTreeFastIndexMode::SELECTED;
	}
	if (row.index_mode == SljitTypedExpressionTreeFastIndexMode::SELECTED) {
		sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_S4, 0, SLJIT_MEM1(SLJIT_S0),
		               offsetof(SljitNativeVectorInput, source_sel_array));
	}
	if (row.nullable) {
		// the generic loops read every source through its own selection, and the hoists in stack slots
		row.hoists = context.slot_hoists.empty() ? nullptr : &context.slot_hoists;
	}
	return row;
}

//! Evaluates the expression into R2: a row where it is NULL takes one of null_exits, with S4 still holding the source
//! selections when the evaluation borrowed it. Over rows without NULLs (fast_path, all_valid) only a tree that yields
//! NULL from valid sources (a CASE with a NULL branch) exits
static void EmitSljitPerfectHashExpressionTreeValue(const SljitPerfectHashFusedUpdateEmitContext &context,
                                                    const ExecutionExpressionIR &expression, bool fast_path,
                                                    bool all_valid, bool no_source_selection,
                                                    const vector<SljitTypedExpressionTreeLoopHoist> *data_hoists,
                                                    vector<sljit_jump *> &null_exits) {
	auto row = EmitSljitPerfectHashTreeRowAccess(context, fast_path, all_valid, no_source_selection, data_hoists);
	idx_t spill_index = 0;
	EmitSljitTypedExpressionTreeValueReg(context.compiler, expression, spill_index, context.overflows, row, null_exits);
}

vector<sljit_jump *>
EmitSljitPerfectHashPredicateSkipJumps(const SljitPerfectHashFusedUpdateEmitContext &context, bool fast_path,
                                       bool all_valid, bool no_source_selection,
                                       const vector<SljitTypedExpressionTreeLoopHoist> *predicate_data_hoists) {
	if (!context.predicate) {
		return {};
	}
	// the rows the predicate rejects, NULL included, jump past the update
	auto row =
	    EmitSljitPerfectHashTreeRowAccess(context, fast_path, all_valid, no_source_selection, predicate_data_hoists);
	idx_t spill_index = 0;
	return EmitSljitTypedExpressionTreeJumps(context.compiler, *context.predicate, false, spill_index,
	                                         context.overflows, row);
}

void EmitSljitPerfectHashPredicateValue(const SljitPerfectHashFusedUpdateEmitContext &context, bool fast_path,
                                        bool all_valid, bool no_source_selection,
                                        const vector<SljitTypedExpressionTreeLoopHoist> *predicate_data_hoists) {
	D_ASSERT(context.predicate);
	vector<sljit_jump *> predicate_null;
	EmitSljitPerfectHashExpressionTreeValue(context, *context.predicate, fast_path, all_valid, no_source_selection,
	                                        predicate_data_hoists, predicate_null);
	if (predicate_null.empty()) {
		return;
	}
	// a NULL outcome rejects the row
	auto valued = sljit_emit_jump(context.compiler, SLJIT_JUMP);
	SetSljitJumpLabels(predicate_null, sljit_emit_label(context.compiler));
	sljit_emit_op1(context.compiler, SLJIT_MOV, SLJIT_R2, 0, SLJIT_IMM, 0);
	sljit_set_label(valued, sljit_emit_label(context.compiler));
}

void EmitSljitPerfectHashGuardValue(const SljitPerfectHashFusedUpdateEmitContext &context, bool fast_path,
                                    bool all_valid, bool no_source_selection,
                                    const vector<SljitTypedExpressionTreeLoopHoist> *data_hoists) {
	D_ASSERT(context.shared_guard);
	vector<sljit_jump *> guard_null;
	EmitSljitPerfectHashExpressionTreeValue(context, *context.shared_guard, fast_path, all_valid, no_source_selection,
	                                        data_hoists, guard_null);
	if (guard_null.empty()) {
		return;
	}
	// a NULL guard keeps no row
	auto valued = sljit_emit_jump(context.compiler, SLJIT_JUMP);
	SetSljitJumpLabels(guard_null, sljit_emit_label(context.compiler));
	sljit_emit_op1(context.compiler, SLJIT_MOV, SLJIT_R2, 0, SLJIT_IMM, 0);
	sljit_set_label(valued, sljit_emit_label(context.compiler));
}

static vector<idx_t> SljitPerfectHashPayloadSources(const SljitNativeRegionExpressionPlan &payload) {
	vector<idx_t> sources;
	if (payload.kind == SljitNativeRegionExpressionKind::REFERENCE) {
		sources.push_back(payload.source_index);
	} else {
		D_ASSERT(SljitTypedExpressionTreeIsNullOnNullSource(*payload.expression_tree));
		CollectSljitTypedExpressionTreeReferences(*payload.expression_tree, sources);
	}
	return sources;
}

void EmitSljitPerfectHashSourcesValid(const SljitPerfectHashFusedUpdateEmitContext &context,
                                      const SljitPerfectHashPayloadUpdateOptions &options,
                                      const vector<idx_t> &sources) {
	D_ASSERT(!sources.empty());
	const auto row = EmitSljitPerfectHashTreeRowAccess(context, options.fast_path, options.all_valid,
	                                                   options.no_source_selection, options.payload_data_hoists);
	EmitSljitTypedExpressionTreeFastSourceValidBit(context.compiler, sources[0], row.index_mode, row.hoists);
	for (idx_t idx = 1; idx < sources.size(); idx++) {
		EmitSljitTypedExpressionTreeAndSourceValidBit(context.compiler, sources[idx], row.index_mode, row.hoists);
	}
}

vector<idx_t> SljitPerfectHashNullGuardedSources(const SljitPerfectHashFusedUpdateEmitContext &context) {
	vector<idx_t> sources;
	for (idx_t payload_idx = 0; payload_idx < context.payloads.size(); payload_idx++) {
		if (!context.null_guarded[payload_idx]) {
			continue;
		}
		for (auto source_index : SljitPerfectHashPayloadSources(context.payloads[payload_idx])) {
			AddSljitTypedKnownValidSource(sources, source_index);
		}
	}
	return sources;
}

void EmitSljitPerfectHashPredicateSkipLabel(struct sljit_compiler *compiler,
                                            const vector<sljit_jump *> &predicate_skip_jumps) {
	if (predicate_skip_jumps.empty()) {
		return;
	}
	auto predicate_skip_label = sljit_emit_label(compiler);
	for (auto jump : predicate_skip_jumps) {
		sljit_set_label(jump, predicate_skip_label);
	}
}

static void EmitSljitPerfectHashPayloadStatePointer(const SljitPerfectHashFusedUpdateEmitContext &context) {
	if (context.dedicated_state_register) {
		return;
	}
	sljit_emit_op1(context.compiler, SLJIT_MOV_P, context.state_pointer_reg, 0, SLJIT_MEM1(SLJIT_SP),
	               context.state_pointer_offset);
}

static void EmitSljitPerfectHashPayloadInvalidContinuation(struct sljit_compiler *compiler,
                                                           const vector<sljit_jump *> &payload_invalid) {
	if (payload_invalid.empty()) {
		return;
	}
	auto payload_done = sljit_emit_jump(compiler, SLJIT_JUMP);
	SetSljitJumpLabels(payload_invalid, sljit_emit_label(compiler));
	sljit_set_label(payload_done, sljit_emit_label(compiler));
}

void EmitSljitPerfectHashNormalizeGroupContribution(struct sljit_compiler *compiler,
                                                    const SljitPerfectHashGroupPlan &group,
                                                    bool fuse_nonempty_string_compress_bias) {
	const auto group_offset = (fuse_nonempty_string_compress_bias ? 2 : 1) - group.minimum;
	if (group_offset != 0) {
		sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R2, 0, SLJIT_R2, 0, SLJIT_IMM, NumericCast<sljit_sw>(group_offset));
	}
	if (group.shift != 0) {
		sljit_emit_op2(compiler, SLJIT_SHL, SLJIT_R2, 0, SLJIT_R2, 0, SLJIT_IMM, NumericCast<sljit_sw>(group.shift));
	}
}

//! The register holding the key's dictionary contribution map: its key register, else R0 loaded with it
static sljit_s32 EmitSljitPerfectHashDictionaryContributionMap(struct sljit_compiler *compiler, idx_t group_idx,
                                                               sljit_s32 dictionary_runtime_array_base_reg,
                                                               sljit_s32 contributions_reg) {
	if (contributions_reg) {
		return contributions_reg;
	}
	const auto runtime_offset = NumericCast<sljit_sw>(group_idx * sizeof(SljitPerfectHashDictionaryGroupRuntime));
	if (dictionary_runtime_array_base_reg != 0) {
		sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_MEM1(dictionary_runtime_array_base_reg),
		               runtime_offset + offsetof(SljitPerfectHashDictionaryGroupRuntime, contributions));
		return SLJIT_R0;
	}
	sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
	               offsetof(SljitNativeVectorInput, perfect_hash_dictionary_groups));
	sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_R0),
	               runtime_offset + offsetof(SljitPerfectHashDictionaryGroupRuntime, contributions));
	return SLJIT_R0;
}

static void EmitSljitPerfectHashRecordDictionaryContribution(struct sljit_compiler *compiler, idx_t group_idx,
                                                             sljit_s32 dictionary_runtime_array_base_reg,
                                                             sljit_s32 contributions_reg) {
	auto map = EmitSljitPerfectHashDictionaryContributionMap(compiler, group_idx, dictionary_runtime_array_base_reg,
	                                                         contributions_reg);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM2(map, SLJIT_R1), 3, SLJIT_R2, 0);

	const auto runtime_offset = NumericCast<sljit_sw>(group_idx * sizeof(SljitPerfectHashDictionaryGroupRuntime));
	sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
	               offsetof(SljitNativeVectorInput, perfect_hash_dictionary_groups));
	sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_R0),
	               runtime_offset + offsetof(SljitPerfectHashDictionaryGroupRuntime, active_count));
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R3, 0, SLJIT_MEM1(SLJIT_R0), 0);
	sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R4, 0, SLJIT_MEM1(SLJIT_S0),
	               offsetof(SljitNativeVectorInput, perfect_hash_dictionary_groups));
	sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R4, 0, SLJIT_MEM1(SLJIT_R4),
	               runtime_offset + offsetof(SljitPerfectHashDictionaryGroupRuntime, active_indices));
	sljit_emit_op1(compiler, SLJIT_MOV_U32, SLJIT_MEM2(SLJIT_R4, SLJIT_R3), 2, SLJIT_R1, 0);
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R3, 0, SLJIT_R3, 0, SLJIT_IMM, 1);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_R0), 0, SLJIT_R3, 0);
}

void EmitSljitPerfectHashGroupLookup(const SljitPerfectHashFusedUpdateEmitContext &context,
                                     const SljitPerfectHashGroupLookupOptions &options) {
	auto compiler = context.compiler;
	auto &group_plans = context.group_plans;
	auto &dense_reduction_plan = context.dense_reduction_plan;
	// the flag array the table registers hold is the one the valid rows' marking reads
	auto table = context.table_registers;
	if (options.group_marking != context.valid_row_group_marking) {
		table.group_flags = 0;
	}
	bool group_index_initialized = false;
	const auto group_index_mode =
	    options.direct_group_index
	        ? SljitFusedAggregateGroupIndexMode::LOGICAL
	        : (options.group_selection_all_present ? SljitFusedAggregateGroupIndexMode::SELECTED_PRESENT
	                                               : SljitFusedAggregateGroupIndexMode::SELECTED_NULLABLE);
	const bool use_precomputed_string_offset = options.direct_group_index && !options.check_group_validity &&
	                                           SljitCanPrecomputePerfectHashStringGroupOffset(group_plans);
	if (use_precomputed_string_offset) {
		sljit_emit_op2(compiler, SLJIT_SHL, SLJIT_R4, 0, SLJIT_S3, 0, SLJIT_IMM, SLJIT_STRING_T_SHIFT);
	}
	// a group tree whose evaluation exits on NULL leaves the index unchanged on a NULL key
	const auto group_exits_null = [&](const SljitPerfectHashGroupPlan &group) {
		return group.expression_kind == SljitNativeRegionExpressionKind::TYPED_EXPRESSION_TREE &&
		       (!(options.expression_fast_path || options.expression_all_valid) ||
		        !SljitTypedExpressionTreeFastPathSupported(*group.expression_tree));
	};
	if (options.check_group_validity || std::any_of(group_plans.begin(), group_plans.end(), group_exits_null)) {
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_S4, 0, SLJIT_IMM, 0);
		group_index_initialized = true;
	}
	for (idx_t group_idx = 0; group_idx < group_plans.size(); group_idx++) {
		auto &group = group_plans[group_idx];
		// A nonempty one-byte string compresses to `prefix + 1`. Combine that
		// unit bias with the later perfect-hash minimum adjustment.
		const bool fuse_nonempty_string_compress_bias =
		    group.expression_kind == SljitNativeRegionExpressionKind::STRING_COMPRESS && group.minimum != 0;
		vector<sljit_jump *> group_null_exits;
		bool group_index_saved = false;
		const auto &key = context.group_key_registers[group_idx];
		const auto selection_reg = options.group_key_selections_loaded ? key.selection : 0;
		if (options.use_dictionary_group_contributions) {
			D_ASSERT(options.group_selection_all_present);
			D_ASSERT(group.expression_kind == SljitNativeRegionExpressionKind::STRING_COMPRESS);
			// the contribution map took the data register: a new dictionary entry reads the data from the input
			const auto contributions_reg = options.group_key_selections_loaded ? key.contributions : 0;
			EmitLoadFusedAggregateGroupSourceIndex(compiler, group_idx, SLJIT_R1, group_index_mode,
			                                       options.group_sel_array_base_reg, selection_reg);
			auto map = EmitSljitPerfectHashDictionaryContributionMap(
			    compiler, group_idx, options.group_dictionary_runtime_array_base_reg, contributions_reg);
			sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R2, 0, SLJIT_MEM2(map, SLJIT_R1), 3);
			auto contribution_ready = sljit_emit_cmp(compiler, SLJIT_NOT_EQUAL, SLJIT_R2, 0, SLJIT_IMM, -1);
			EmitLoadFusedAggregateGroupData(compiler, group_idx, group, SLJIT_R1, SLJIT_R2, 0, false,
			                                fuse_nonempty_string_compress_bias);
			EmitSljitPerfectHashNormalizeGroupContribution(compiler, group, fuse_nonempty_string_compress_bias);
			EmitSljitPerfectHashRecordDictionaryContribution(
			    compiler, group_idx, options.group_dictionary_runtime_array_base_reg, contributions_reg);
			sljit_set_label(contribution_ready, sljit_emit_label(compiler));
		} else if (group.expression_kind == SljitNativeRegionExpressionKind::TYPED_EXPRESSION_TREE) {
			if (!group.expression_tree) {
				throw InternalException("SLJIT perfect-hash typed group expression is missing IR");
			}
			if (group_index_initialized) {
				sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_SP), context.group_index_offset, SLJIT_S4, 0);
				group_index_saved = true;
			}
			EmitSljitPerfectHashExpressionTreeValue(
			    context, *group.expression_tree, options.expression_fast_path, options.expression_all_valid,
			    options.expression_no_source_selection, options.expression_data_hoists, group_null_exits);
			if (group_index_initialized) {
				sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_S4, 0, SLJIT_MEM1(SLJIT_SP), context.group_index_offset);
			}
		} else {
			EmitLoadFusedAggregateGroupSourceIndex(compiler, group_idx, SLJIT_R1, group_index_mode,
			                                       options.group_sel_array_base_reg, selection_reg);
			EmitLoadFusedAggregateGroupData(compiler, group_idx, group, SLJIT_R1, SLJIT_R2, key.data,
			                                use_precomputed_string_offset, fuse_nonempty_string_compress_bias);
		}
		if (!options.use_dictionary_group_contributions) {
			EmitSljitPerfectHashNormalizeGroupContribution(compiler, group, fuse_nonempty_string_compress_bias);
		}
		if (options.check_group_validity &&
		    group.expression_kind != SljitNativeRegionExpressionKind::TYPED_EXPRESSION_TREE) {
			EmitSljitPerfectHashMaskNullGroup(compiler, group_idx, SLJIT_R1, SLJIT_R2);
		}
		if (group_index_initialized) {
			sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_S4, 0, SLJIT_S4, 0, SLJIT_R2, 0);
		} else {
			sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_S4, 0, SLJIT_R2, 0);
			group_index_initialized = true;
		}
		if (!group_null_exits.empty()) {
			auto group_done = sljit_emit_jump(compiler, SLJIT_JUMP);
			SetSljitJumpLabels(group_null_exits, sljit_emit_label(compiler));
			if (group_index_saved) {
				sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_S4, 0, SLJIT_MEM1(SLJIT_SP), context.group_index_offset);
			}
			sljit_set_label(group_done, sljit_emit_label(compiler));
		}
	}
	context.group_out_of_range.push_back(sljit_emit_cmp(compiler, SLJIT_GREATER_EQUAL, SLJIT_S4, 0, SLJIT_IMM,
	                                                    NumericCast<sljit_sw>(context.perfect_hash_group_count)));
	if (!options.materialize_state_pointer) {
		EmitMarkSljitDensePerfectHashGroupSeen(compiler, dense_reduction_plan, SLJIT_S4);
		EmitSljitPerfectHashReductionStatePointer(compiler, dense_reduction_plan, SLJIT_S4,
		                                          context.reduction_state_reg);
		if (context.reduction_state_reg == SLJIT_S4) {
			sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_MEM1(SLJIT_SP), context.state_pointer_offset,
			               context.reduction_state_reg, 0);
		}
		return;
	}
	switch (options.group_marking) {
	case SljitPerfectHashGroupMarking::PER_ROW:
		EmitSljitPerfectHashSetOutputGroup(compiler, SLJIT_S4, table);
		break;
	case SljitPerfectHashGroupMarking::FIRST_TOUCH:
		EmitSljitPerfectHashJumpIfFirstTouch(compiler, SLJIT_S4, table, context.first_touch_sites);
		break;
	case SljitPerfectHashGroupMarking::DEFERRED:
		break;
	}
	// without payloads marking the group is the whole update
	if (context.payloads.empty()) {
		return;
	}
	const auto computed_state_reg = context.dedicated_state_register ? context.state_pointer_reg : SLJIT_S4;
	EmitSljitPerfectHashStatePointer(compiler, SLJIT_S4, computed_state_reg, table);
	if (!context.dedicated_state_register) {
		sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_MEM1(SLJIT_SP), context.state_pointer_offset, SLJIT_S4, 0);
	}
}

void EmitSljitPerfectHashPayloadUpdates(const SljitPerfectHashFusedUpdateEmitContext &context,
                                        const SljitPerfectHashPayloadUpdateOptions &options) {
	auto compiler = context.compiler;
	auto &payloads = context.payloads;
	auto &contract = context.contract;
	auto &codegen_plan = context.codegen_plan;
	auto &descriptors = codegen_plan.payload_descriptors;
	auto &dense_reduction_plan = context.dense_reduction_plan;
	const bool use_reduction = dense_reduction_plan.Ready();
	// Direct perfect-hash lookup leaves S4 dead after producing the state in S7.
	// Flat and logical typed expressions never use saved registers, so keep the
	// shared binary intermediate in S4 for those paths. Selected expressions own
	// S4 for their selection array and retain the stack spill.
	const bool use_binary_shared_value_register = codegen_plan.shared_binary.Enabled() && options.all_valid &&
	                                              context.dedicated_state_register &&
	                                              (options.fast_path || options.no_source_selection);
	const auto binary_shared_value_reg = use_binary_shared_value_register ? SLJIT_S4 : 0;
	const auto shared_index_mode = options.fast_path
	                                   ? SljitAggregateExpressionIndexMode::FLAT
	                                   : (options.no_source_selection ? SljitAggregateExpressionIndexMode::LOGICAL
	                                                                  : SljitAggregateExpressionIndexMode::SELECTED);
	const bool selected_shared_payload = shared_index_mode == SljitAggregateExpressionIndexMode::SELECTED;
	const bool state_clobbers_selected_source_array =
	    use_reduction ? context.reduction_state_reg == SLJIT_S4 : !context.dedicated_state_register;
	if (codegen_plan.shared_binary.Enabled() && options.all_valid) {
		EmitSljitSharedBinaryPayloadBase(compiler, codegen_plan.shared_binary, binary_shared_value_reg,
		                                 context.binary_shared_value_offset, shared_index_mode, context.overflows,
		                                 options.payload_data_hoists, selected_shared_payload);
	}
	// Fast rows update the payloads that may skip them without a branch
	// (SljitPerfectHashFusedUpdatePlan::guard_offset), past the NULL test of a row with NULLs
	const bool guard_rows =
	    context.guard_offset >= 0 && !options.branch_guards && (options.fast_path || options.all_valid);
	const auto guard_index_mode = options.fast_path
	                                  ? SljitTypedExpressionTreeFastIndexMode::FLAT
	                                  : (options.no_source_selection ? SljitTypedExpressionTreeFastIndexMode::LOGICAL
	                                                                 : SljitTypedExpressionTreeFastIndexMode::SELECTED);
	auto emit_guard_operand = [&](const ExecutionExpressionIR &tree, bool guarded_value) {
		if (guard_index_mode == SljitTypedExpressionTreeFastIndexMode::SELECTED) {
			sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_S4, 0, SLJIT_MEM1(SLJIT_S0),
			               offsetof(SljitNativeVectorInput, source_sel_array));
		}
		idx_t spill_index = 0;
		if (guarded_value) {
			EmitSljitTypedExpressionTreeFastGuardedValueReg(compiler, tree, spill_index, context.overflows,
			                                                guard_index_mode, options.payload_data_hoists);
		} else {
			EmitSljitTypedExpressionTreeFastGuardReg(compiler, tree, spill_index, context.overflows, guard_index_mode,
			                                         options.payload_data_hoists);
		}
	};
	auto emit_load_state_pointer = [&]() {
		if (!use_reduction) {
			EmitSljitPerfectHashPayloadStatePointer(context);
		} else if (context.reduction_state_reg == SLJIT_S4) {
			sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_S4, 0, SLJIT_MEM1(SLJIT_SP), context.state_pointer_offset);
		}
	};
	// The guard c, 0 or 1, is in R2, and for a payload that reads a value -c in the stack slot at mask_offset. COUNT
	// adds c; a sum ORs c into its set flag and adds v & -c; an extremum keeps v or its value by c
	auto emit_guarded_update = [&](idx_t payload_idx, sljit_sw mask_offset, const std::function<void()> &emit_value) {
		auto &descriptor = descriptors[payload_idx];
		const auto state_offset = contract.grouped_state_offsets[descriptor.aggregate_index];
		const bool is_sum = descriptor.primitive_kind == AggregatePrimitiveUpdateKind::SUM_INT64;
		if (AggregatePrimitiveFacts(descriptor.primitive_kind).IsExtremum()) {
			D_ASSERT(!use_reduction && !options.states_marked_on_first_touch);
			emit_value();
			emit_load_state_pointer();
			EmitSljitGroupedAggregateGuardedExtremumImmediate(compiler, descriptor, context.state_pointer_reg,
			                                                  state_offset, SLJIT_R2, mask_offset);
			return;
		}
		D_ASSERT(is_sum || descriptor.primitive_kind == AggregatePrimitiveUpdateKind::COUNT);
		if (is_sum) {
			emit_load_state_pointer();
			if (use_reduction) {
				auto &lane = dense_reduction_plan.lanes[payload_idx];
				D_ASSERT(lane.saw_offset >= 0);
				sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R3, 0, SLJIT_MEM1(context.reduction_state_reg),
				               lane.saw_offset);
				sljit_emit_op2(compiler, SLJIT_OR, SLJIT_R3, 0, SLJIT_R3, 0, SLJIT_R2, 0);
				sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(context.reduction_state_reg), lane.saw_offset, SLJIT_R3,
				               0);
			} else {
				D_ASSERT(!options.states_marked_on_first_touch);
				const auto is_set_offset = NumericCast<sljit_sw>(state_offset + descriptor.state_is_set_offset);
				sljit_emit_op1(compiler, SLJIT_MOV_U8, SLJIT_R3, 0, SLJIT_MEM1(context.state_pointer_reg),
				               is_set_offset);
				sljit_emit_op2(compiler, SLJIT_OR, SLJIT_R3, 0, SLJIT_R3, 0, SLJIT_R2, 0);
				sljit_emit_op1(compiler, SLJIT_MOV_U8, SLJIT_MEM1(context.state_pointer_reg), is_set_offset, SLJIT_R3,
				               0);
			}
			emit_value();
			sljit_emit_op2(compiler, SLJIT_AND, SLJIT_R2, 0, SLJIT_R2, 0, SLJIT_MEM1(SLJIT_SP), mask_offset);
		}
		emit_load_state_pointer();
		if (use_reduction) {
			auto &lane = dense_reduction_plan.lanes[payload_idx];
			const auto offset = is_sum ? lane.lower_offset : lane.count_offset;
			sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R3, 0, SLJIT_MEM1(context.reduction_state_reg), offset);
			sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R3, 0, SLJIT_R3, 0, SLJIT_R2, 0);
			sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(context.reduction_state_reg), offset, SLJIT_R3, 0);
		} else {
			EmitSljitGroupedAggregateAccumulateInt64ImmediateNoStateSet(
			    compiler, context.state_pointer_reg, state_offset, descriptor.state_value_offset, SLJIT_R2);
		}
	};
	auto emit_case_guarded_update = [&](idx_t payload_idx) {
		auto &tree = *payloads[payload_idx].expression_tree;
		emit_guard_operand(tree, false);
		if (descriptors[payload_idx].ReadsValue()) {
			sljit_emit_op2(compiler, SLJIT_SUB, SLJIT_MEM1(SLJIT_SP), context.guard_offset, SLJIT_IMM, 0, SLJIT_R2, 0);
		}
		emit_guarded_update(payload_idx, context.guard_offset, [&]() { emit_guard_operand(tree, true); });
	};
	// Rows that may be NULL: consecutive payloads that read the same sources share one mask of their validity
	const auto null_mask_offset = context.null_sample_offset + NumericCast<sljit_sw>(3 * sizeof(sljit_sw));
	vector<idx_t> null_mask_sources;
	auto emit_null_guarded_update = [&](idx_t payload_idx) {
		auto &payload = payloads[payload_idx];
		auto sources = SljitPerfectHashPayloadSources(payload);
		if (sources == null_mask_sources) {
			sljit_emit_op2(compiler, SLJIT_SUB, SLJIT_R2, 0, SLJIT_IMM, 0, SLJIT_MEM1(SLJIT_SP), null_mask_offset);
		} else {
			EmitSljitPerfectHashSourcesValid(context, options, sources);
			sljit_emit_op2(compiler, SLJIT_SUB, SLJIT_MEM1(SLJIT_SP), null_mask_offset, SLJIT_IMM, 0, SLJIT_R2, 0);
			null_mask_sources = std::move(sources);
		}
		emit_guarded_update(payload_idx, null_mask_offset, [&]() {
			if (payload.kind == SljitNativeRegionExpressionKind::REFERENCE) {
				EmitLoadFusedAggregateReferenceValue(compiler, descriptors[payload_idx], payload,
				                                     !options.fast_path && !options.no_source_selection, false,
				                                     SLJIT_S3, options.payload_data_hoists);
				return;
			}
			auto row = EmitSljitPerfectHashTreeRowAccess(context, options.fast_path, options.all_valid,
			                                             options.no_source_selection, options.payload_data_hoists);
			row.nullable = false;
			idx_t spill_index = 0;
			vector<sljit_jump *> null_exits;
			EmitSljitTypedExpressionTreeValueReg(compiler, *payload.expression_tree, spill_index, context.overflows,
			                                     row, null_exits);
			D_ASSERT(null_exits.empty());
		});
	};
	// Rows with NULLs: consecutive payloads that read the same sources skip their updates on one test of them
	vector<idx_t> null_checked_sources;
	vector<sljit_jump *> source_null_jumps;
	auto end_null_checked_run = [&]() {
		SetSljitJumpLabels(source_null_jumps, sljit_emit_label(compiler));
		source_null_jumps.clear();
		null_checked_sources.clear();
	};
	for (idx_t payload_idx = 0; payload_idx < payloads.size(); payload_idx++) {
		auto &descriptor = descriptors[payload_idx];
		const auto state_offset = contract.grouped_state_offsets[descriptor.aggregate_index];
		if (options.guard_nulls && context.null_guarded[payload_idx]) {
			end_null_checked_run();
			emit_null_guarded_update(payload_idx);
			continue;
		}
		if (options.null_rows) {
			vector<idx_t> sources;
			if (descriptor.has_payload) {
				sources = SljitPerfectHashPayloadSources(payloads[payload_idx]);
			}
			if (sources != null_checked_sources || sources.empty()) {
				end_null_checked_run();
				for (auto source_index : sources) {
					source_null_jumps.push_back(EmitJumpIfSljitTypedExpressionTreeFastSourceNull(
					    compiler, source_index, SljitTypedExpressionTreeFastIndexMode::FLAT,
					    options.payload_data_hoists));
				}
				null_checked_sources = std::move(sources);
			}
		}
		if (guard_rows && descriptor.primitive_kind != AggregatePrimitiveUpdateKind::COUNT_STAR &&
		    !codegen_plan.payloads[payload_idx].fast_path.fast_path_supported) {
			emit_case_guarded_update(payload_idx);
			continue;
		}
		// the payload's value in value_reg (COUNT drops it), or a jump to skip this aggregate's update on a NULL row
		vector<sljit_jump *> payload_invalid;
		sljit_s32 value_reg = SLJIT_R2;
		if (!descriptor.has_payload) {
			// COUNT(*)
		} else if (codegen_plan.shared_binary.Enabled() && options.all_valid &&
		           codegen_plan.shared_binary.lanes[payload_idx].matched) {
			value_reg = EmitSljitSharedBinaryPayloadLane(
			    compiler, codegen_plan.shared_binary.lanes[payload_idx], binary_shared_value_reg,
			    context.binary_shared_value_offset, shared_index_mode, context.overflows, options.payload_data_hoists,
			    selected_shared_payload && state_clobbers_selected_source_array);
		} else if (payloads[payload_idx].kind == SljitNativeRegionExpressionKind::REFERENCE) {
			const bool selected = !options.fast_path && !options.no_source_selection;
			const bool check_validity = !options.all_valid && !options.null_rows;
			if (descriptor.ReadsValue()) {
				auto reference_invalid =
				    EmitLoadFusedAggregateReferenceValue(compiler, descriptor, payloads[payload_idx], selected,
				                                         check_validity, SLJIT_S3, options.payload_data_hoists);
				if (reference_invalid) {
					payload_invalid.push_back(reference_invalid);
				}
			} else if (check_validity) {
				payload_invalid.push_back(
				    EmitJumpIfFusedAggregateReferenceNull(compiler, payloads[payload_idx], selected, SLJIT_S3));
			}
		} else {
			EmitSljitPerfectHashExpressionTreeValue(context, *payloads[payload_idx].expression_tree, options.fast_path,
			                                        options.all_valid, options.no_source_selection,
			                                        options.payload_data_hoists, payload_invalid);
		}
		if (use_reduction) {
			if (context.reduction_state_reg == SLJIT_S4) {
				sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_S4, 0, SLJIT_MEM1(SLJIT_SP), context.state_pointer_offset);
			}
			if (descriptor.ReadsValue()) {
				EmitSljitDensePerfectHashAccumulate(compiler, dense_reduction_plan.lanes[payload_idx],
				                                    descriptor.primitive_kind, context.reduction_state_reg, value_reg);
			} else {
				EmitSljitDensePerfectHashIncrementCount(compiler, dense_reduction_plan.lanes[payload_idx],
				                                        context.reduction_state_reg);
			}
		} else {
			EmitSljitPerfectHashPayloadStatePointer(context);
			if (descriptor.ReadsValue()) {
				const auto set_flag = options.states_marked_on_first_touch
				                          ? 0
				                          : (context.table_registers.one ? context.table_registers.one : SLJIT_IMM);
				EmitSljitGroupedAggregateUpdateValueImmediate(compiler, descriptor, context.state_pointer_reg,
				                                              state_offset, value_reg, set_flag);
			} else {
				EmitSljitGroupedAggregateIncrementInt64Immediate(compiler, context.state_pointer_reg, state_offset,
				                                                 descriptor.state_value_offset);
			}
		}
		EmitSljitPerfectHashPayloadInvalidContinuation(compiler, payload_invalid);
	}
	end_null_checked_run();
}

void EmitLoadSljitCommonSelectedSourceIndex(struct sljit_compiler *compiler) {
	sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
	               offsetof(SljitNativeVectorInput, source_common_sel));
	sljit_emit_op1(compiler, SLJIT_MOV_U32, SLJIT_S3, 0, SLJIT_MEM2(SLJIT_R0, SLJIT_S3), 2);
}

} // namespace duckdb
