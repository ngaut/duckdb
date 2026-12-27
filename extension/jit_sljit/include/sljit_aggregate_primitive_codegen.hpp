//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_aggregate_primitive_codegen.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_codegen_internal.hpp"

namespace duckdb {

//! Where the batch's keys repeat (SljitNativeVectorInput::keys_repeat), the rows from S1 to the count run
//! SLJIT_ROW_STREAMS streams a share of them apart, one row of each stream
//! an iteration, emit_row running for each row; the rows past the last whole share are left to the loop that follows,
//! S1 at the first of them. Batches of few rows, or without runs (where the streams cost more than in-order rows), run
//! in order. offset is two stack words of scratch
static constexpr sljit_sw SLJIT_ROW_STREAMS = 4;
static constexpr sljit_sw SLJIT_MIN_STREAM_ROWS = 16;
static constexpr sljit_sw SLJIT_STREAM_SKEW = 7;
template <class EMIT_ROW>
static inline void EmitSljitRowStreams(struct sljit_compiler *compiler, sljit_sw offset, EMIT_ROW &&emit_row) {
	static_assert(SLJIT_ROW_STREAMS == 4, "a stream's share is a quarter of the rows");
	const auto stride_offset = offset;
	const auto end_offset = offset + NumericCast<sljit_sw>(sizeof(sljit_sw));
	sljit_emit_op1(compiler, SLJIT_MOV_U8, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
	               offsetof(SljitNativeVectorInput, keys_repeat));
	auto in_order = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0);
	sljit_emit_op2(compiler, SLJIT_SUB, SLJIT_R0, 0, SLJIT_S2, 0, SLJIT_S1, 0);
	sljit_emit_op2(compiler, SLJIT_LSHR, SLJIT_R0, 0, SLJIT_R0, 0, SLJIT_IMM, 2);
	auto few_rows = sljit_emit_cmp(compiler, SLJIT_LESS, SLJIT_R0, 0, SLJIT_IMM, SLJIT_MIN_STREAM_ROWS);
	// a share less a few rows, so the streams' rows do not lie whole pages apart
	sljit_emit_op2(compiler, SLJIT_SUB, SLJIT_R0, 0, SLJIT_R0, 0, SLJIT_IMM, SLJIT_STREAM_SKEW);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_SP), stride_offset, SLJIT_R0, 0);
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R0, 0, SLJIT_R0, 0, SLJIT_S1, 0);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_SP), end_offset, SLJIT_R0, 0);
	auto loop = EmitSljitLoopHeadLabel(compiler);
	for (sljit_sw stream = 0; stream < SLJIT_ROW_STREAMS; stream++) {
		if (stream != 0) {
			sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_S1, 0, SLJIT_S1, 0, SLJIT_MEM1(SLJIT_SP), stride_offset);
		}
		emit_row();
	}
	// back to the first stream's next row
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_SP), stride_offset);
	sljit_emit_op2(compiler, SLJIT_SHL, SLJIT_R1, 0, SLJIT_R0, 0, SLJIT_IMM, 1);
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R0, 0, SLJIT_R0, 0, SLJIT_R1, 0);
	sljit_emit_op2(compiler, SLJIT_SUB, SLJIT_S1, 0, SLJIT_S1, 0, SLJIT_R0, 0);
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_S1, 0, SLJIT_S1, 0, SLJIT_IMM, 1);
	sljit_set_label(sljit_emit_cmp(compiler, SLJIT_LESS, SLJIT_S1, 0, SLJIT_MEM1(SLJIT_SP), end_offset), loop);
	// past the last stream's share
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_SP), stride_offset);
	sljit_emit_op2(compiler, SLJIT_SHL, SLJIT_R1, 0, SLJIT_R0, 0, SLJIT_IMM, 1);
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R0, 0, SLJIT_R0, 0, SLJIT_R1, 0);
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_S1, 0, SLJIT_S1, 0, SLJIT_R0, 0);
	SetSljitJumpLabels({in_order, few_rows}, sljit_emit_label(compiler));
}

//! The stack a grouped update whose rows run in streams reserves, at offset 0, for EmitSljitRowStreams. Integer
//! accumulations, extremums and integer averages leave no trace of the order their rows arrive in; a DOUBLE sum rounds
//! by it, and runs its rows in order
static constexpr sljit_s32 SLJIT_GROUPED_STREAM_LOCALS = 2 * sizeof(sljit_sw);

void EmitSljitAggregateIncrementLocalCount(struct sljit_compiler *compiler, sljit_sw local_count_offset);

void EmitLoadGroupedAggregateStateAddress(struct sljit_compiler *compiler, sljit_s32 target_reg,
                                          sljit_s32 logical_index_reg);
void EmitSljitGroupedAggregateValuePointerImmediate(struct sljit_compiler *compiler, sljit_s32 base_reg,
                                                    idx_t state_offset, idx_t value_offset);
//! Stores 1 into the state's set flag, from one: SLJIT_IMM, or a register holding 1
void EmitSljitGroupedAggregateSetStateIsSetImmediate(struct sljit_compiler *compiler, sljit_s32 base_reg,
                                                     idx_t state_offset, idx_t state_is_set_offset,
                                                     sljit_s32 one = SLJIT_IMM);
void EmitSljitGroupedAggregateAccumulateInt64Immediate(struct sljit_compiler *compiler, sljit_s32 base_reg,
                                                       idx_t state_offset, idx_t value_offset,
                                                       idx_t state_is_set_offset, sljit_s32 value_reg);
void EmitSljitGroupedAggregateAccumulateInt64ImmediateNoStateSet(struct sljit_compiler *compiler, sljit_s32 base_reg,
                                                                 idx_t state_offset, idx_t value_offset,
                                                                 sljit_s32 value_reg);
void EmitSljitGroupedAggregateIncrementInt64Immediate(struct sljit_compiler *compiler, sljit_s32 base_reg,
                                                      idx_t state_offset, idx_t value_offset);
void EmitSljitAccumulateHugeintUpperIfNeeded(struct sljit_compiler *compiler, sljit_s32 base_reg, sljit_sw upper_offset,
                                             sljit_s32 upper_value_reg, sljit_s32 carry_reg);
void EmitSljitGroupedAggregateAccumulateHugeintImmediate(struct sljit_compiler *compiler, sljit_s32 base_reg,
                                                         idx_t state_offset, idx_t value_offset,
                                                         idx_t state_is_set_offset, sljit_s32 value_reg);
void EmitSljitGroupedAggregateAccumulateHugeintValueImmediate(struct sljit_compiler *compiler, sljit_s32 base_reg,
                                                              idx_t state_offset, idx_t value_offset,
                                                              idx_t state_is_set_offset, sljit_s32 lower_value_reg,
                                                              sljit_s32 upper_value_reg);
void EmitSljitGroupedAggregateAccumulateHugeintImmediateNoStateSet(struct sljit_compiler *compiler, sljit_s32 base_reg,
                                                                   idx_t state_offset, idx_t value_offset,
                                                                   sljit_s32 value_reg);
void EmitSljitGroupedAggregateAccumulateDoubleImmediate(struct sljit_compiler *compiler, sljit_s32 base_reg,
                                                        idx_t state_offset, idx_t value_offset,
                                                        idx_t state_is_set_offset, sljit_s32 value_freg,
                                                        sljit_s32 one = SLJIT_IMM);
struct SljitAggregatePayloadDescriptor;
//! Updates the descriptor's state at base_reg + state_offset with the payload value in value_reg (a DOUBLE's bits,
//! an integer sign-extended to a word): a SUM adds it, a MIN or MAX keeps it when the state holds none or a larger or
//! smaller one, an AVG counts it and adds it. Stores 1 into a SUM or extremum's set flag from set_flag (SLJIT_IMM, or a
//! register holding 1). A set_flag of 0 leaves the flag to the group's first touch, which marks every state set (DOUBLE
//! sums and extremums never leave it)
void EmitSljitGroupedAggregateUpdateValueImmediate(struct sljit_compiler *compiler,
                                                   const SljitAggregatePayloadDescriptor &descriptor,
                                                   sljit_s32 base_reg, idx_t state_offset, sljit_s32 value_reg,
                                                   sljit_s32 set_flag = SLJIT_IMM);
//! Updates the state of a COUNT, a 64-bit SUM, or a MIN or MAX of an INTEGER or BIGINT by the row's guard c, 0 or 1,
//! without a branch: a row the guard rejects leaves the state as it is. c is in R2, and for an aggregate that reads a
//! value -c is in the stack slot at mask_offset. A COUNT adds c, a SUM ORs c into its set flag and adds v & -c, an
//! extremum keeps v or its value by c. emit_value evaluates v into R2 whatever the guard, and may clobber base_reg,
//! which emit_load_base loads before each use of it
void EmitSljitGroupedAggregateGuardedUpdateImmediate(struct sljit_compiler *compiler,
                                                     const SljitAggregatePayloadDescriptor &descriptor,
                                                     sljit_s32 base_reg, idx_t state_offset, sljit_sw mask_offset,
                                                     const std::function<void()> &emit_load_base,
                                                     const std::function<void()> &emit_value);

void EmitSljitAccumulateHugeintWords(struct sljit_compiler *compiler, sljit_s32 base_reg, sljit_sw lower_offset,
                                     sljit_sw upper_offset, sljit_s32 lower_value_reg, sljit_s32 upper_value_reg);
void EmitSljitAggregateAccumulateDouble(struct sljit_compiler *compiler, sljit_sw local_sum_offset,
                                        sljit_sw saw_value_offset, sljit_s32 value_freg);

} // namespace duckdb
