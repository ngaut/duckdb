//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_predicate_codegen.cpp
//
//
//===----------------------------------------------------------------------===//

#include "sljit_native_codegen.hpp"

#include "sljit_codegen_internal.hpp"
#include "sljit_kernel_frame.hpp"
#include "sljit_native_predicate_simd_plan.hpp"
#include "sljit_predicate_codegen_helpers.hpp"

#include <cstddef>

namespace duckdb {

static void EmitResetPredicateLoopState(struct sljit_compiler *compiler, bool materialize_result) {
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_S1, 0, SLJIT_IMM, 0);
	if (!materialize_result) {
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_SP), SLJIT_SELECT_TRUE_COUNT_OFFSET, SLJIT_IMM, 0);
	}
}

static vector<sljit_jump *> EmitSljitPartialSimdFallbackChecks(struct sljit_compiler *compiler,
                                                               const SljitNativePredicatePartialSimdPlan &partial,
                                                               const vector<bool> &source_not_null) {
	vector<sljit_jump *> fallback_jumps;
	sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
	               offsetof(SljitNativePredicateInput, execute_sel));
	fallback_jumps.push_back(sljit_emit_cmp(compiler, SLJIT_NOT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0));
	// Four complete groups amortize constants, mask classification, and residual
	// dispatch. Smaller batches retain the existing scalar kernel.
	fallback_jumps.push_back(
	    sljit_emit_cmp(compiler, SLJIT_LESS, SLJIT_S2, 0, SLJIT_IMM, NumericCast<sljit_sw>(partial.simd.lanes * 4)));

	sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
	               offsetof(SljitNativePredicateInput, source_sel));
	fallback_jumps.push_back(sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0));
	for (auto source_ref : partial.simd.source_refs) {
		sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R1, 0, SLJIT_MEM1(SLJIT_R0), SljitPointerArrayOffset(source_ref));
		fallback_jumps.push_back(sljit_emit_cmp(compiler, SLJIT_NOT_EQUAL, SLJIT_R1, 0, SLJIT_IMM, 0));
	}

	bool check_validity = false;
	for (auto source_ref : partial.simd.source_refs) {
		if (source_ref >= source_not_null.size() || !source_not_null[source_ref]) {
			check_validity = true;
			break;
		}
	}
	if (check_validity) {
		sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
		               offsetof(SljitNativePredicateInput, source_validity));
		fallback_jumps.push_back(sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0));
		for (auto source_ref : partial.simd.source_refs) {
			if (source_ref < source_not_null.size() && source_not_null[source_ref]) {
				continue;
			}
			sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R1, 0, SLJIT_MEM1(SLJIT_R0),
			               SljitPointerArrayOffset(source_ref));
			fallback_jumps.push_back(sljit_emit_cmp(compiler, SLJIT_NOT_EQUAL, SLJIT_R1, 0, SLJIT_IMM, 0));
		}
	}

	sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_S5, 0, SLJIT_MEM1(SLJIT_S0),
	               offsetof(SljitNativePredicateInput, source_data));
	fallback_jumps.push_back(sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_S5, 0, SLJIT_IMM, 0));
	return fallback_jumps;
}

static void EmitStoreSljitPartialSimdMatch(struct sljit_compiler *compiler) {
	const auto output_selection = GetSljitNativeVectorRegisterLayout().optional_invariant;
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R2, 0, SLJIT_MEM1(SLJIT_SP), SLJIT_SELECT_TRUE_COUNT_OFFSET);
	sljit_emit_op1(compiler, SLJIT_MOV_U32, SLJIT_MEM2(output_selection, SLJIT_R2), 2, SLJIT_S1, 0);
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R2, 0, SLJIT_R2, 0, SLJIT_IMM, 1);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_SP), SLJIT_SELECT_TRUE_COUNT_OFFSET, SLJIT_R2, 0);
}

static void EmitSljitPartialSimdResidualRow(struct sljit_compiler *compiler, const SljitNativePredicate &residual,
                                            vector<shared_ptr<void>> &owned_data) {
	// The partial path admits only a flat execute selection, so the packed row
	// index is also the logical result index. Residual sources may still carry
	// their own selections and validity, which the ordinary predicate emitter
	// resolves from S3 without any TPCH-specific assumptions.
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_S3, 0, SLJIT_S1, 0);
	auto branches =
	    EmitSljitPredicateBranches(compiler, residual, owned_data, residual.source_not_null, SljitPredicateRowShape());

	auto matched = sljit_emit_label(compiler);
	SetPredicateJumpLabels(branches.true_jumps, matched);
	EmitStoreSljitPartialSimdMatch(compiler);
	auto match_done = sljit_emit_jump(compiler, SLJIT_JUMP);

	auto rejected = sljit_emit_label(compiler);
	SetPredicateJumpLabels(branches.false_jumps, rejected);
	SetPredicateJumpLabels(branches.null_jumps, rejected);
	sljit_set_label(match_done, sljit_emit_label(compiler));
}

bool TryPlanSljitPredicatePartialSimdRegisters(bool dictionary_residual, SljitPredicatePartialSimdRegisters &registers,
                                               sljit_s32 &saved_register_count) {
	const auto &native_registers = GetSljitNativeVectorRegisterLayout();
	const auto fixed_saved_count = MaxValue(SLJIT_PREDICATE_SAVED_REGISTERS, native_registers.saved_register_count);
	// the scratch registers up to SLJIT_PREDICATE_COMPACT_TABLES
	const sljit_s32 scratch_count = 6;
	if (!native_registers.HasOptionalInvariant() ||
	    !GetSljitTargetCapabilities().registers.SupportsLayout(scratch_count, fixed_saved_count)) {
		return false;
	}
	SljitKernelFrame frame(scratch_count, fixed_saved_count, true);
	registers = SljitPredicatePartialSimdRegisters();
	registers.match_count = frame.AllocateRegister();
	if (dictionary_residual) {
		registers.pass_table = frame.AllocateRegister();
		registers.dictionary_selection = frame.AllocateRegister();
	}
	saved_register_count = frame.SavedCount();
	return registers.match_count != 0 && (!dictionary_residual || registers.dictionary_selection != 0);
}

//! The predicate kernel's stack words for its packed prefix (after SLJIT_SELECT_LOCAL_SIZE's): the hybrid loop's mask
//! block, then words the passes keep across residual rows that may call helpers
struct SljitPartialSimdStack {
	explicit SljitPartialSimdStack(sljit_sw base)
	    : mask(AlignValue<sljit_sw, 16>(base)), next_row(mask + 32), match_end(next_row + 8), changes(match_end + 8),
	      start(changes + 8), end(start + 8) {
	}
	sljit_sw mask;
	sljit_sw next_row;
	sljit_sw match_end;
	sljit_sw changes;
	sljit_sw start;
	sljit_sw end;
};

//! A residual that reads one dictionary source looks its row's dictionary entry up in the pass table: the row is
//! appended and counted only when its entry passes, with no per-row compare and no branch
static void EmitSljitPartialSimdDictionaryResidualRow(struct sljit_compiler *compiler,
                                                      const SljitPredicatePartialSimdRegisters &registers) {
	const auto output_selection = GetSljitNativeVectorRegisterLayout().optional_invariant;
	sljit_emit_op1(compiler, SLJIT_MOV_U32, SLJIT_R0, 0, SLJIT_MEM2(registers.dictionary_selection, SLJIT_S1), 2);
	sljit_emit_op1(compiler, SLJIT_MOV_U8, SLJIT_R1, 0, SLJIT_MEM2(registers.pass_table, SLJIT_R0), 0);
	sljit_emit_op1(compiler, SLJIT_MOV_U32, SLJIT_MEM2(output_selection, registers.match_count), 2, SLJIT_S1, 0);
	sljit_emit_op2(compiler, SLJIT_ADD, registers.match_count, 0, registers.match_count, 0, SLJIT_R1, 0);
}

//! Narrows the packed prefix's matches, the output selection's rows from the stack's start up to match_count, to those
//! whose dictionary entry passes the residual, in place and in order, with no branch that depends on the rows
static void EmitSljitPartialSimdDictionaryResidualPass(struct sljit_compiler *compiler,
                                                       const SljitPredicatePartialSimdRegisters &registers,
                                                       const SljitPartialSimdStack &stack) {
	const auto output_selection = GetSljitNativeVectorRegisterLayout().optional_invariant;
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R2, 0, registers.match_count, 0);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R4, 0, SLJIT_MEM1(SLJIT_SP), stack.start);
	sljit_emit_op1(compiler, SLJIT_MOV, registers.match_count, 0, SLJIT_R4, 0);
	auto skip = sljit_emit_cmp(compiler, SLJIT_GREATER_EQUAL, SLJIT_R4, 0, SLJIT_R2, 0);
	auto loop = EmitSljitLoopHeadLabel(compiler);
	sljit_emit_op1(compiler, SLJIT_MOV_U32, SLJIT_R0, 0, SLJIT_MEM2(output_selection, SLJIT_R4), 2);
	sljit_emit_op1(compiler, SLJIT_MOV_U32, SLJIT_R1, 0, SLJIT_MEM2(registers.dictionary_selection, SLJIT_R0), 2);
	sljit_emit_op1(compiler, SLJIT_MOV_U8, SLJIT_R1, 0, SLJIT_MEM2(registers.pass_table, SLJIT_R1), 0);
	sljit_emit_op1(compiler, SLJIT_MOV_U32, SLJIT_MEM2(output_selection, registers.match_count), 2, SLJIT_R0, 0);
	sljit_emit_op2(compiler, SLJIT_ADD, registers.match_count, 0, registers.match_count, 0, SLJIT_R1, 0);
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R4, 0, SLJIT_R4, 0, SLJIT_IMM, 1);
	sljit_set_label(sljit_emit_cmp(compiler, SLJIT_LESS, SLJIT_R4, 0, SLJIT_R2, 0), loop);
	sljit_set_label(skip, sljit_emit_label(compiler));
}

//! Narrows the packed prefix's matches, the output selection's rows from the stack's start up to match_count, to those
//! the residual keeps, in place and in order. Residual rows append where the stack count says and may call helpers.
//! S1 ends where the packed loop left it
static void EmitSljitPartialSimdResidualPass(struct sljit_compiler *compiler, const SljitNativePredicate &residual,
                                             const SljitPredicatePartialSimdRegisters &registers,
                                             const SljitPartialSimdStack &stack, vector<shared_ptr<void>> &owned_data) {
	const auto output_selection = GetSljitNativeVectorRegisterLayout().optional_invariant;
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_SP), stack.next_row, SLJIT_S1, 0);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_SP), stack.match_end, registers.match_count, 0);
	sljit_emit_op1(compiler, SLJIT_MOV, registers.match_count, 0, SLJIT_MEM1(SLJIT_SP), stack.start);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_SP), SLJIT_SELECT_TRUE_COUNT_OFFSET, registers.match_count, 0);
	// the match count names the next match to test from here on
	auto loop = EmitSljitLoopHeadLabel(compiler);
	auto done =
	    sljit_emit_cmp(compiler, SLJIT_GREATER_EQUAL, registers.match_count, 0, SLJIT_MEM1(SLJIT_SP), stack.match_end);
	sljit_emit_op1(compiler, SLJIT_MOV_U32, SLJIT_S1, 0, SLJIT_MEM2(output_selection, registers.match_count), 2);
	EmitSljitPartialSimdResidualRow(compiler, residual, owned_data);
	sljit_emit_op2(compiler, SLJIT_ADD, registers.match_count, 0, registers.match_count, 0, SLJIT_IMM, 1);
	sljit_set_label(sljit_emit_jump(compiler, SLJIT_JUMP), loop);
	sljit_set_label(done, sljit_emit_label(compiler));
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_S1, 0, SLJIT_MEM1(SLJIT_SP), stack.next_row);
	sljit_emit_op1(compiler, SLJIT_MOV, registers.match_count, 0, SLJIT_MEM1(SLJIT_SP), SLJIT_SELECT_TRUE_COUNT_OFFSET);
}

//! The packed prefix and its residual over the rows from S1 on, leaving the matches in the output selection's first
//! match_count rows. The chunk's first groups are compacted and their residual run while they count the changes the
//! rows show (SLJIT_SIMD_COMPACT_CLUSTERED_CHANGES); then rows in runs of uniform groups run the hybrid loop, whose
//! branches predict them, and others keep compacting and run the residual over the new matches: a mixed group's lanes
//! pass at random, and so would the hybrid loop's branch on each
static void EmitSljitPartialSimdPrefix(struct sljit_compiler *compiler, const SljitNativePredicatePartialSimdPlan &plan,
                                       const SljitPredicatePartialSimdRegisters &registers,
                                       const SljitPartialSimdStack &stack, bool dictionary,
                                       vector<shared_ptr<void>> &owned_data) {
	const auto output_selection = GetSljitNativeVectorRegisterLayout().optional_invariant;
	auto emit_compaction = [&](sljit_sw sample_end_offset) {
		sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_PREDICATE_COMPACT_TABLES, 0, SLJIT_IMM,
		               reinterpret_cast<sljit_sw>(&GetSljitSimdCompactTables()));
		EmitSljitTypedExpressionTreeSimdCompactLoop(
		    compiler, *plan.packed_prefix, plan.simd, output_selection, registers.match_count,
		    SljitOperand::Register(SLJIT_PREDICATE_COMPACT_TABLES), sample_end_offset);
	};
	auto emit_residual_pass = [&]() {
		if (dictionary) {
			EmitSljitPartialSimdDictionaryResidualPass(compiler, registers, stack);
		} else {
			EmitSljitPartialSimdResidualPass(compiler, *plan.residual, registers, stack, owned_data);
		}
	};
	sljit_emit_op1(compiler, SLJIT_MOV, registers.match_count, 0, SLJIT_IMM, 0);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_SP), stack.start, SLJIT_IMM, 0);
	emit_compaction(stack.end);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_SP), stack.changes, SLJIT_R4, 0);
	emit_residual_pass();
	auto random_rows = sljit_emit_cmp(compiler, SLJIT_GREATER, SLJIT_MEM1(SLJIT_SP), stack.changes, SLJIT_IMM,
	                                  SLJIT_SIMD_COMPACT_CLUSTERED_CHANGES);
	if (dictionary) {
		EmitSljitTypedExpressionTreeSimdHybridFilterLoop(compiler, *plan.packed_prefix, plan.simd, stack.mask, [&]() {
			EmitSljitPartialSimdDictionaryResidualRow(compiler, registers);
		});
	} else {
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_SP), SLJIT_SELECT_TRUE_COUNT_OFFSET, registers.match_count,
		               0);
		EmitSljitTypedExpressionTreeSimdHybridFilterLoop(compiler, *plan.packed_prefix, plan.simd, stack.mask, [&]() {
			EmitSljitPartialSimdResidualRow(compiler, *plan.residual, owned_data);
		});
		sljit_emit_op1(compiler, SLJIT_MOV, registers.match_count, 0, SLJIT_MEM1(SLJIT_SP),
		               SLJIT_SELECT_TRUE_COUNT_OFFSET);
	}
	auto clustered_done = sljit_emit_jump(compiler, SLJIT_JUMP);
	sljit_set_label(random_rows, sljit_emit_label(compiler));
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_SP), stack.start, registers.match_count, 0);
	emit_compaction(-1);
	emit_residual_pass();
	sljit_set_label(clustered_done, sljit_emit_label(compiler));
}

static sljit_jump *EmitSljitNativePredicateLoop(struct sljit_compiler *compiler, const SljitNativePredicate &predicate,
                                                bool materialize_result, vector<shared_ptr<void>> &owned_data,
                                                const SljitPredicateRowShape &row) {
	if (!materialize_result) {
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_PREDICATE_SELECTED_COUNT, 0, SLJIT_MEM1(SLJIT_SP),
		               SLJIT_SELECT_TRUE_COUNT_OFFSET);
	}
	auto loop = EmitSljitLoopHeadLabel(compiler);
	auto rows_done = sljit_emit_cmp(compiler, SLJIT_GREATER_EQUAL, SLJIT_S1, 0, SLJIT_S2, 0);
	EmitLoadPredicateLogicalIndex(compiler, SLJIT_S3, row);

	auto branches = EmitSljitPredicateBranches(compiler, predicate, owned_data, predicate.source_not_null, row);
	vector<sljit_jump *> next_row;
	if (materialize_result) {
		SetPredicateJumpLabels(branches.false_jumps, sljit_emit_label(compiler));
		sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
		               offsetof(SljitNativePredicateInput, result_data));
		sljit_emit_op1(compiler, SLJIT_MOV_U8, SLJIT_MEM2(SLJIT_R0, SLJIT_S1), 0, SLJIT_IMM, 0);
		next_row.push_back(sljit_emit_jump(compiler, SLJIT_JUMP));

		SetPredicateJumpLabels(branches.true_jumps, sljit_emit_label(compiler));
		sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
		               offsetof(SljitNativePredicateInput, result_data));
		sljit_emit_op1(compiler, SLJIT_MOV_U8, SLJIT_MEM2(SLJIT_R0, SLJIT_S1), 0, SLJIT_IMM, 1);
		next_row.push_back(sljit_emit_jump(compiler, SLJIT_JUMP));

		SetPredicateJumpLabels(branches.null_jumps, sljit_emit_label(compiler));
		EmitStorePredicateResultInvalid(compiler);
		sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
		               offsetof(SljitNativePredicateInput, result_data));
		sljit_emit_op1(compiler, SLJIT_MOV_U8, SLJIT_MEM2(SLJIT_R0, SLJIT_S1), 0, SLJIT_IMM, 0);
	} else {
		// a rejected row, false or NULL, appends nothing; a match appends and falls into the next row
		next_row = std::move(branches.false_jumps);
		next_row.insert(next_row.end(), branches.null_jumps.begin(), branches.null_jumps.end());
		SetPredicateJumpLabels(branches.true_jumps, sljit_emit_label(compiler));
		EmitPredicateStoreTrueSelection(compiler);
	}
	SetPredicateJumpLabels(next_row, sljit_emit_label(compiler));
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_S1, 0, SLJIT_S1, 0, SLJIT_IMM, 1);
	auto repeat = sljit_emit_jump(compiler, SLJIT_JUMP);
	sljit_set_label(repeat, loop);
	sljit_set_label(rows_done, sljit_emit_label(compiler));
	if (!materialize_result) {
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_SP), SLJIT_SELECT_TRUE_COUNT_OFFSET,
		               SLJIT_PREDICATE_SELECTED_COUNT, 0);
	}
	return sljit_emit_jump(compiler, SLJIT_JUMP);
}

//! Emits the row loop once per row shape a chunk can have, most specific first; a chunk enters the first loop whose
//! shape it has
static void EmitSljitNativePredicateRowLoops(struct sljit_compiler *compiler, const SljitNativePredicate &predicate,
                                             bool materialize_result, vector<shared_ptr<void>> &owned_data,
                                             vector<sljit_jump *> &done_jumps) {
	const bool validity_shapes = SljitPredicateUsesSourceValidity(predicate, predicate.source_not_null);
	for (const bool flat : {true, false}) {
		for (const bool sources_all_valid : {true, false}) {
			if (sources_all_valid && !validity_shapes) {
				continue;
			}
			SljitPredicateRowShape row;
			row.flat = flat;
			row.sources_all_valid = sources_all_valid;
			vector<sljit_jump *> other_shape;
			if (row.flat) {
				sljit_emit_op1(compiler, SLJIT_MOV_U8, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
				               offsetof(SljitNativePredicateInput, rows_flat));
				other_shape.push_back(sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0));
			}
			if (row.sources_all_valid) {
				sljit_emit_op1(compiler, SLJIT_MOV_U8, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
				               offsetof(SljitNativePredicateInput, sources_all_valid));
				other_shape.push_back(sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0));
			}
			EmitResetPredicateLoopState(compiler, materialize_result);
			done_jumps.push_back(
			    EmitSljitNativePredicateLoop(compiler, predicate, materialize_result, owned_data, row));
			SetPredicateJumpLabels(other_shape, sljit_emit_label(compiler));
		}
	}
}

unique_ptr<ExecutionRegionCodeHandle> BuildSljitNativePredicate(const SljitNativePredicate &predicate,
                                                                bool materialize_result,
                                                                SljitNativePredicateFunction &function, string &error,
                                                                const ExecutionExpressionIR *typed_root,
                                                                bool *used_partial_simd) {
	auto compiler = sljit_create_compiler(nullptr);
	if (!compiler) {
		error = "failed to create SLJIT compiler";
		return nullptr;
	}

	auto partial_simd = !materialize_result && typed_root
	                        ? TryPlanSljitNativePredicatePartialSimd(*typed_root, predicate.source_not_null)
	                        : SljitNativePredicatePartialSimdPlan();
	const auto &native_registers = GetSljitNativeVectorRegisterLayout();
	if (partial_simd.supported && !native_registers.HasOptionalInvariant()) {
		partial_simd = SljitNativePredicatePartialSimdPlan();
	}
	if (used_partial_simd) {
		*used_partial_simd = partial_simd.supported;
	}
	auto local_size = NumericCast<sljit_sw>(materialize_result ? 0 : SLJIT_SELECT_LOCAL_SIZE);
	if (SljitPredicateDoubleCompareUsesHelper(predicate)) {
		local_size = SLJIT_SELECT_LOCAL_SIZE + sizeof(double) * 2;
	}
	sljit_sw partial_stack_base = 0;
	sljit_s32 scratches = 5 | SLJIT_ENTER_FLOAT(3);
	sljit_s32 saved_registers = SLJIT_PREDICATE_SAVED_REGISTERS;
	SljitPredicatePartialSimdRegisters partial_registers;
	if (partial_simd.supported) {
		scratches = 6 | SLJIT_ENTER_FLOAT(3);
		partial_stack_base = local_size;
		local_size = SljitPartialSimdStack(partial_stack_base).end + NumericCast<sljit_sw>(sizeof(sljit_sw));
		// the compaction's two registers, or the hybrid loop's horizontal mask classifier on ARM64
		auto vector_register_count = partial_simd.simd.constant_count + partial_simd.simd.max_live_temps +
		                             (partial_simd.simd.needs_all_ones ? idx_t(1) : idx_t(0)) +
		                             SLJIT_SIMD_COMPACT_VECTOR_REGISTERS;
		scratches |= SLJIT_ENTER_VECTOR(NumericCast<sljit_s32>(vector_register_count));
		saved_registers = MaxValue(SLJIT_PREDICATE_SAVED_REGISTERS, native_registers.saved_register_count);
		if (!TryPlanSljitPredicatePartialSimdRegisters(partial_simd.HasResidualDictionary(), partial_registers,
		                                               saved_registers)) {
			throw InternalException("SLJIT packed predicate prefix planned without its registers");
		}
	}
	sljit_emit_enter(compiler, 0, SLJIT_ARGS1V(P), scratches, saved_registers, local_size);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_S2, 0, SLJIT_MEM1(SLJIT_S0), offsetof(SljitNativePredicateInput, count));

	vector<shared_ptr<void>> owned_data;
	vector<sljit_jump *> done_jumps;
	if (partial_simd.supported) {
		auto fallback_jumps = EmitSljitPartialSimdFallbackChecks(compiler, partial_simd, predicate.source_not_null);
		// Keep the append target live through packed prefix classification and the
		// scalar residual. This removes two ABI pointer loads and one null branch
		// from every matching row.
		sljit_emit_op1(compiler, SLJIT_MOV_P, native_registers.optional_invariant, 0, SLJIT_MEM1(SLJIT_S0),
		               offsetof(SljitNativePredicateInput, true_sel));
		EmitResetPredicateLoopState(compiler, false);
		const SljitPartialSimdStack stack(partial_stack_base);
		sljit_jump *dictionary_residual_done = nullptr;
		if (partial_simd.HasResidualDictionary()) {
			sljit_emit_op1(compiler, SLJIT_MOV_P, partial_registers.pass_table, 0, SLJIT_MEM1(SLJIT_S0),
			               offsetof(SljitNativePredicateInput, residual_dictionary));
			auto row_residual = sljit_emit_cmp(compiler, SLJIT_EQUAL, partial_registers.pass_table, 0, SLJIT_IMM, 0);
			sljit_emit_op1(compiler, SLJIT_MOV_P, partial_registers.dictionary_selection, 0, SLJIT_MEM1(SLJIT_S0),
			               offsetof(SljitNativePredicateInput, source_sel));
			sljit_emit_op1(compiler, SLJIT_MOV_P, partial_registers.dictionary_selection, 0,
			               SLJIT_MEM1(partial_registers.dictionary_selection),
			               SljitPointerArrayOffset(partial_simd.residual_dictionary_source));
			EmitSljitPartialSimdPrefix(compiler, partial_simd, partial_registers, stack, true, owned_data);
			dictionary_residual_done = sljit_emit_jump(compiler, SLJIT_JUMP);
			sljit_set_label(row_residual, sljit_emit_label(compiler));
		}
		EmitSljitPartialSimdPrefix(compiler, partial_simd, partial_registers, stack, false, owned_data);
		if (dictionary_residual_done) {
			sljit_set_label(dictionary_residual_done, sljit_emit_label(compiler));
		}
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_SP), SLJIT_SELECT_TRUE_COUNT_OFFSET,
		               partial_registers.match_count, 0);
		// Fewer than one packed group remains. Preserve the running append count and
		// evaluate the complete predicate for this bounded tail.
		done_jumps.push_back(
		    EmitSljitNativePredicateLoop(compiler, predicate, false, owned_data, SljitPredicateRowShape()));
		SetPredicateJumpLabels(fallback_jumps, sljit_emit_label(compiler));
	}
	EmitSljitNativePredicateRowLoops(compiler, predicate, materialize_result, owned_data, done_jumps);

	auto done_label = sljit_emit_label(compiler);
	SetPredicateJumpLabels(done_jumps, done_label);
	if (!materialize_result) {
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_SP), SLJIT_SELECT_TRUE_COUNT_OFFSET);
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_S0), offsetof(SljitNativePredicateInput, selected_count),
		               SLJIT_R0, 0);
	}
	sljit_emit_return_void(compiler);

	return FinishSljitCode(compiler, function, error, std::move(owned_data));
}

unique_ptr<ExecutionRegionCodeHandle>
BuildSljitNativePredicateDictionaryResidual(const ExecutionExpressionIR &typed_root,
                                            const vector<bool> &source_not_null, idx_t &source_index,
                                            SljitNativePredicateFunction &function, string &error) {
	auto partial_simd = TryPlanSljitNativePredicatePartialSimd(typed_root, source_not_null);
	if (!partial_simd.supported || !partial_simd.HasResidualDictionary()) {
		return nullptr;
	}
	source_index = partial_simd.residual_dictionary_source;
	return BuildSljitNativePredicate(*partial_simd.residual, true, function, error);
}

} // namespace duckdb
