#include "sljit_native_codegen.hpp"

#include "sljit_codegen_internal.hpp"
#include "sljit_codegen_util.hpp"

#include "duckdb/common/exception.hpp"

#include "sljitLir.h"

#include <cstddef>
#include <exception>

namespace duckdb {

void SLJIT_FUNC SljitNativeRuntimeError(SljitNativeVectorInput *input) {
	try {
		throw InvalidInputException("%s", input->error_message ? input->error_message : "");
	} catch (...) {
		input->has_error = true;
		input->error = std::current_exception();
	}
}

void SLJIT_FUNC SljitNativePerfectHashGroupOutOfRange(SljitNativeVectorInput *input, sljit_uw group,
                                                      sljit_uw total_groups) {
	try {
		throw DataCorruptionException("Perfect hash aggregate: aggregate group %llu exceeded total groups %llu.",
		                              static_cast<uint64_t>(group), static_cast<uint64_t>(total_groups));
	} catch (...) {
		input->has_error = true;
		input->error = std::current_exception();
	}
}

void EmitLoadLogicalIndex(struct sljit_compiler *compiler, sljit_s32 target) {
	sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
	               offsetof(SljitNativeVectorInput, execute_sel));
	auto no_execute_sel = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0);
	sljit_emit_op1(compiler, SLJIT_MOV_U32, target, 0, SLJIT_MEM2(SLJIT_R0, SLJIT_S1), 2);
	auto have_logical_index = sljit_emit_jump(compiler, SLJIT_JUMP);
	sljit_set_label(no_execute_sel, sljit_emit_label(compiler));
	sljit_emit_op1(compiler, SLJIT_MOV, target, 0, SLJIT_S1, 0);
	sljit_set_label(have_logical_index, sljit_emit_label(compiler));
}

struct SljitNativeVectorLoopContext {
	sljit_s32 row_index_reg = SLJIT_S1;
	sljit_s32 count_reg = SLJIT_S2;
	sljit_s32 source_sel_array_reg = SLJIT_S4;
	sljit_s32 source_data_array_reg = SLJIT_S5;
};

static constexpr SljitNativeVectorLoopContext SLJIT_NATIVE_VECTOR_LOOP;

static void EmitInitSljitNativeVectorLoop(struct sljit_compiler *compiler, const SljitNativeVectorLoopContext &loop) {
	sljit_emit_op1(compiler, SLJIT_MOV, loop.row_index_reg, 0, SLJIT_IMM, 0);
	sljit_emit_op1(compiler, SLJIT_MOV, loop.count_reg, 0, SLJIT_MEM1(SLJIT_S0),
	               offsetof(SljitNativeVectorInput, count));
}

static void EmitInitSljitNativeVectorSourceArrays(struct sljit_compiler *compiler,
                                                  const SljitNativeVectorLoopContext &loop) {
	sljit_emit_op1(compiler, SLJIT_MOV_P, loop.source_sel_array_reg, 0, SLJIT_MEM1(SLJIT_S0),
	               offsetof(SljitNativeVectorInput, source_sel_array));
	sljit_emit_op1(compiler, SLJIT_MOV_P, loop.source_data_array_reg, 0, SLJIT_MEM1(SLJIT_S0),
	               offsetof(SljitNativeVectorInput, source_data_array));
	const auto &registers = GetSljitNativeVectorRegisterLayout();
	if (registers.HasOptionalInvariant()) {
		sljit_emit_op1(compiler, SLJIT_MOV_P, registers.optional_invariant, 0, SLJIT_MEM1(SLJIT_S0),
		               offsetof(SljitNativeVectorInput, source_validity_array));
	}
}

void EmitInitSljitNativeVectorLoop(struct sljit_compiler *compiler) {
	EmitInitSljitNativeVectorLoop(compiler, SLJIT_NATIVE_VECTOR_LOOP);
}

void EmitInitSljitNativeVectorSourceArrays(struct sljit_compiler *compiler) {
	EmitInitSljitNativeVectorSourceArrays(compiler, SLJIT_NATIVE_VECTOR_LOOP);
}

void EmitInitSljitNativeExpressionVectorLoop(struct sljit_compiler *compiler) {
	EmitInitSljitNativeVectorLoop(compiler);
	EmitInitSljitNativeVectorSourceArrays(compiler);
}

void EmitLoadSljitNativeSourceValidity(struct sljit_compiler *compiler, idx_t source_index, sljit_s32 target) {
	const auto &registers = GetSljitNativeVectorRegisterLayout();
	if (registers.HasOptionalInvariant()) {
		sljit_emit_op1(compiler, SLJIT_MOV_P, target, 0, SLJIT_MEM1(registers.optional_invariant),
		               NumericCast<sljit_sw>(source_index * sizeof(const validity_t *)));
		return;
	}
	sljit_emit_op1(compiler, SLJIT_MOV_P, target, 0, SLJIT_MEM1(SLJIT_S0),
	               offsetof(SljitNativeVectorInput, source_validity_array));
	sljit_emit_op1(compiler, SLJIT_MOV_P, target, 0, SLJIT_MEM1(target),
	               NumericCast<sljit_sw>(source_index * sizeof(const validity_t *)));
}

vector<sljit_jump *> EmitSljitSourceNullsJumps(struct sljit_compiler *compiler, const vector<idx_t> &source_refs) {
	vector<sljit_jump *> result;
	for (auto source_index : source_refs) {
		EmitLoadSljitNativeSourceValidity(compiler, source_index, SLJIT_R0);
		result.push_back(sljit_emit_cmp(compiler, SLJIT_NOT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0));
	}
	return result;
}

void EmitLoadSourceIndex(struct sljit_compiler *compiler, sljit_sw sel_offset, sljit_s32 logical_index,
                         sljit_s32 target) {
	sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0), sel_offset);
	auto no_source_sel = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0);
	sljit_emit_op1(compiler, SLJIT_MOV_U32, target, 0, SLJIT_MEM2(SLJIT_R0, logical_index), 2);
	auto have_source_index = sljit_emit_jump(compiler, SLJIT_JUMP);
	sljit_set_label(no_source_sel, sljit_emit_label(compiler));
	sljit_emit_op1(compiler, SLJIT_MOV, target, 0, logical_index, 0);
	sljit_set_label(have_source_index, sljit_emit_label(compiler));
}

sljit_jump *EmitJumpIfValidityNull(struct sljit_compiler *compiler, sljit_sw validity_offset, sljit_s32 index_reg) {
	sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0), validity_offset);
	auto source_all_valid = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0);
	auto source_is_null = EmitJumpIfSljitValidityBitClear(compiler, SLJIT_R0, index_reg, SLJIT_R2);
	sljit_set_label(source_all_valid, sljit_emit_label(compiler));
	return source_is_null;
}

void EmitLoadSelectedIndex(struct sljit_compiler *compiler) {
	EmitLoadLogicalIndex(compiler, SLJIT_R1);
	sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
	               offsetof(SljitNativeVectorInput, source_sel));
	auto no_source_sel = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0);
	sljit_emit_op1(compiler, SLJIT_MOV_U32, SLJIT_R1, 0, SLJIT_MEM2(SLJIT_R0, SLJIT_R1), 2);
	sljit_set_label(no_source_sel, sljit_emit_label(compiler));
}

sljit_jump *EmitSkipInvalidSourceRow(struct sljit_compiler *compiler) {
	return EmitJumpIfValidityNull(compiler, offsetof(SljitNativeVectorInput, source_validity), SLJIT_R1);
}

void EmitSetResultRowInvalid(struct sljit_compiler *compiler) {
	sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
	               offsetof(SljitNativeVectorInput, result_validity));
	sljit_emit_op2(compiler, SLJIT_LSHR, SLJIT_R2, 0, SLJIT_S1, 0, SLJIT_IMM, 6);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R3, 0, SLJIT_MEM2(SLJIT_R0, SLJIT_R2), 3);
	sljit_emit_op2(compiler, SLJIT_AND, SLJIT_R4, 0, SLJIT_S1, 0, SLJIT_IMM, 63);
	sljit_emit_op2(compiler, SLJIT_SHL, SLJIT_R4, 0, SLJIT_IMM, 1, SLJIT_R4, 0);
	sljit_emit_op2(compiler, SLJIT_XOR, SLJIT_R4, 0, SLJIT_R4, 0, SLJIT_IMM, -1);
	sljit_emit_op2(compiler, SLJIT_AND, SLJIT_R3, 0, SLJIT_R3, 0, SLJIT_R4, 0);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM2(SLJIT_R0, SLJIT_R2), 3, SLJIT_R3, 0);
}

sljit_label *EmitSljitRowLoopHead(struct sljit_compiler *compiler, vector<sljit_jump *> &exits) {
	exits.push_back(sljit_emit_cmp(compiler, SLJIT_GREATER_EQUAL, SLJIT_S1, 0, SLJIT_S2, 0));
	return EmitSljitLoopHeadLabel(compiler);
}

sljit_label *EmitSljitLoopHeadLabel(struct sljit_compiler *compiler) {
	return sljit_emit_aligned_label(compiler, SLJIT_LABEL_ALIGN_16, nullptr);
}

vector<sljit_jump *> EmitSljitPredicateSampleBranchJumps(struct sljit_compiler *compiler, sljit_s32 kept,
                                                         sljit_sw kept_w, sljit_s32 sampled, sljit_sw rare_shift) {
	D_ASSERT(sampled != SLJIT_R1 && sampled != SLJIT_R2);
	sljit_emit_op2(compiler, SLJIT_SHL, SLJIT_R1, 0, kept, kept_w, SLJIT_IMM, rare_shift);
	sljit_emit_op2(compiler, SLJIT_SHL, SLJIT_R2, 0, sampled, 0, SLJIT_IMM, rare_shift);
	sljit_emit_op2(compiler, SLJIT_SUB, SLJIT_R2, 0, SLJIT_R2, 0, sampled, 0);
	return {sljit_emit_cmp(compiler, SLJIT_LESS, SLJIT_R1, 0, sampled, 0),
	        sljit_emit_cmp(compiler, SLJIT_GREATER, SLJIT_R1, 0, SLJIT_R2, 0)};
}

void EmitSljitRowLoopLatch(struct sljit_compiler *compiler, sljit_label *loop, vector<sljit_jump *> &exits) {
	exits.push_back(EmitSljitNativeVectorLatch(compiler, loop));
}

sljit_jump *EmitSljitRowLoopLatchExit(struct sljit_compiler *compiler, sljit_label *loop,
                                      const vector<sljit_jump *> &exits) {
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_S1, 0, SLJIT_S1, 0, SLJIT_IMM, 1);
	sljit_set_label(sljit_emit_cmp(compiler, SLJIT_LESS, SLJIT_S1, 0, SLJIT_S2, 0), loop);
	SetSljitJumpLabels(exits, sljit_emit_label(compiler));
	return sljit_emit_jump(compiler, SLJIT_JUMP);
}

sljit_jump *EmitSljitNativeVectorLatch(struct sljit_compiler *compiler, sljit_label *loop) {
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_S1, 0, SLJIT_S1, 0, SLJIT_IMM, 1);
	sljit_set_label(sljit_emit_cmp(compiler, SLJIT_LESS, SLJIT_S1, 0, SLJIT_S2, 0), loop);
	return sljit_emit_jump(compiler, SLJIT_JUMP);
}

} // namespace duckdb
