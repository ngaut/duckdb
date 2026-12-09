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

void EmitSljitGroupedAggregateStatePointer(struct sljit_compiler *compiler, sljit_s32 logical_index, sljit_s32 target);

//! Scratch registers the all-valid selected-source loop keeps its selections and source data in; a kernel using it
//! enters with SLJIT_ALL_VALID_SOURCE_LOOP_SCRATCHES scratch registers.
static constexpr sljit_s32 SLJIT_ALL_VALID_SOURCE_LOOP_SCRATCHES = 8;

//! The selected-source loop for a source without a validity mask: no row is skipped, and the execute and source
//! selections the input has are chosen once, before the rows, so the loop body is straight-line code with one branch
//! per row. emit_row receives the source row index in R1 and the data pointer in R7; it is emitted once for each
//! combination of selections. A source with a validity mask jumps to the returned jump instead; the loops fall through
//! when they are done.
template <class EMIT_ROW>
static inline sljit_jump *EmitSljitAggregateAllValidSelectedSourceLoop(struct sljit_compiler *compiler,
                                                                       EMIT_ROW &&emit_row) {
	sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
	               offsetof(SljitNativeVectorInput, source_validity));
	auto generic = sljit_emit_cmp(compiler, SLJIT_NOT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0);
	sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R5, 0, SLJIT_MEM1(SLJIT_S0),
	               offsetof(SljitNativeVectorInput, execute_sel));
	sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R6, 0, SLJIT_MEM1(SLJIT_S0),
	               offsetof(SljitNativeVectorInput, source_sel));
	sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R7, 0, SLJIT_MEM1(SLJIT_S0),
	               offsetof(SljitNativeVectorInput, source_data));

	vector<sljit_jump *> done_jumps;
	auto emit_loop = [&](bool execute_sel, bool source_sel) {
		done_jumps.push_back(sljit_emit_cmp(compiler, SLJIT_GREATER_EQUAL, SLJIT_S1, 0, SLJIT_S2, 0));
		auto loop = sljit_emit_label(compiler);
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R1, 0, SLJIT_S1, 0);
		if (execute_sel) {
			sljit_emit_op1(compiler, SLJIT_MOV_U32, SLJIT_R1, 0, SLJIT_MEM2(SLJIT_R5, SLJIT_R1), 2);
		}
		if (source_sel) {
			sljit_emit_op1(compiler, SLJIT_MOV_U32, SLJIT_R1, 0, SLJIT_MEM2(SLJIT_R6, SLJIT_R1), 2);
		}
		emit_row();
		sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_S1, 0, SLJIT_S1, 0, SLJIT_IMM, 1);
		sljit_set_label(sljit_emit_cmp(compiler, SLJIT_LESS, SLJIT_S1, 0, SLJIT_S2, 0), loop);
		done_jumps.push_back(sljit_emit_jump(compiler, SLJIT_JUMP));
	};
	auto no_execute_sel = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R5, 0, SLJIT_IMM, 0);
	auto execute_sel_only = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R6, 0, SLJIT_IMM, 0);
	emit_loop(true, true);
	sljit_set_label(execute_sel_only, sljit_emit_label(compiler));
	emit_loop(true, false);
	sljit_set_label(no_execute_sel, sljit_emit_label(compiler));
	auto no_selection = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R6, 0, SLJIT_IMM, 0);
	emit_loop(false, true);
	sljit_set_label(no_selection, sljit_emit_label(compiler));
	emit_loop(false, false);
	auto done = sljit_emit_label(compiler);
	for (auto jump : done_jumps) {
		sljit_set_label(jump, done);
	}
	return generic;
}

template <class EMIT_ROW>
static inline sljit_jump *EmitSljitAggregateSelectedSourceLoop(struct sljit_compiler *compiler, EMIT_ROW &&emit_row) {
	vector<sljit_jump *> done;
	auto loop = EmitSljitRowLoopHead(compiler, done);

	EmitLoadSelectedIndex(compiler);
	auto source_is_null = EmitSkipInvalidSourceRow(compiler);
	emit_row();
	auto next = sljit_emit_jump(compiler, SLJIT_JUMP);

	auto invalid_label = sljit_emit_label(compiler);
	sljit_set_label(source_is_null, invalid_label);

	auto next_label = sljit_emit_label(compiler);
	sljit_set_label(next, next_label);
	return EmitSljitRowLoopLatchExit(compiler, loop, done);
}

template <class EMIT_ROW>
static inline sljit_jump *EmitSljitAggregateTwoSourceLoop(struct sljit_compiler *compiler, EMIT_ROW &&emit_row) {
	vector<sljit_jump *> done;
	auto loop = EmitSljitRowLoopHead(compiler, done);

	EmitLoadLogicalIndex(compiler, SLJIT_R1);
	EmitLoadSourceIndex(compiler, offsetof(SljitNativeVectorInput, source_sel), SLJIT_R1, SLJIT_S3);
	EmitLoadSourceIndex(compiler, offsetof(SljitNativeVectorInput, right_source_sel), SLJIT_R1, SLJIT_S4);
	auto left_is_null = EmitJumpIfValidityNull(compiler, offsetof(SljitNativeVectorInput, source_validity), SLJIT_S3);
	auto right_is_null =
	    EmitJumpIfValidityNull(compiler, offsetof(SljitNativeVectorInput, right_source_validity), SLJIT_S4);

	emit_row();
	auto next = sljit_emit_jump(compiler, SLJIT_JUMP);

	auto invalid_label = sljit_emit_label(compiler);
	sljit_set_label(left_is_null, invalid_label);
	sljit_set_label(right_is_null, invalid_label);

	auto next_label = sljit_emit_label(compiler);
	sljit_set_label(next, next_label);
	return EmitSljitRowLoopLatchExit(compiler, loop, done);
}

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

//! The rows' loop with their states in S4; stream_offset as EmitSljitGroupedAggregateSelectedSourceLoop's
template <class EMIT_ROW>
static inline sljit_jump *EmitSljitGroupedAggregateLoop(struct sljit_compiler *compiler, EMIT_ROW &&emit_row,
                                                        sljit_sw stream_offset = -1) {
	auto emit_state_row = [&]() {
		EmitLoadLogicalIndex(compiler, SLJIT_R1);
		EmitSljitGroupedAggregateStatePointer(compiler, SLJIT_R1, SLJIT_S4);
		emit_row();
	};
	if (stream_offset >= 0) {
		EmitSljitRowStreams(compiler, stream_offset, emit_state_row);
	}
	vector<sljit_jump *> done;
	auto loop = EmitSljitRowLoopHead(compiler, done);
	emit_state_row();
	return EmitSljitRowLoopLatchExit(compiler, loop, done);
}

//! The row at S1: its state in S4 and source row in S3, emit_row running where the source value is valid
template <class EMIT_ROW>
static inline void EmitSljitGroupedAggregateSelectedSourceRow(struct sljit_compiler *compiler, EMIT_ROW &&emit_row) {
	EmitLoadLogicalIndex(compiler, SLJIT_R1);
	EmitSljitGroupedAggregateStatePointer(compiler, SLJIT_R1, SLJIT_S4);
	EmitLoadSourceIndex(compiler, offsetof(SljitNativeVectorInput, source_sel), SLJIT_R1, SLJIT_S3);
	auto source_is_null = EmitJumpIfValidityNull(compiler, offsetof(SljitNativeVectorInput, source_validity), SLJIT_S3);
	emit_row();
	sljit_set_label(source_is_null, sljit_emit_label(compiler));
}

//! stream_offset, when not negative, is the stack scratch of EmitSljitRowStreams: the rows of a batch whose keys repeat
//! run in streams, which only an update whose row order is invisible may
template <class EMIT_ROW>
static inline sljit_jump *EmitSljitGroupedAggregateSelectedSourceLoop(struct sljit_compiler *compiler,
                                                                      EMIT_ROW &&emit_row,
                                                                      sljit_sw stream_offset = -1) {
	if (stream_offset >= 0) {
		EmitSljitRowStreams(compiler, stream_offset,
		                    [&]() { EmitSljitGroupedAggregateSelectedSourceRow(compiler, emit_row); });
	}
	vector<sljit_jump *> done;
	auto loop = EmitSljitRowLoopHead(compiler, done);
	EmitSljitGroupedAggregateSelectedSourceRow(compiler, emit_row);
	return EmitSljitRowLoopLatchExit(compiler, loop, done);
}

void EmitSljitAggregateAddRowCount(struct sljit_compiler *compiler, sljit_s32 count_reg);
void EmitSljitAggregateIncrementLocalCount(struct sljit_compiler *compiler, sljit_sw local_count_offset);

void EmitSljitGroupedAggregateSetStateIsSet(struct sljit_compiler *compiler, sljit_s32 state_reg);
void EmitSljitGroupedAggregateAccumulateInt64(struct sljit_compiler *compiler, sljit_s32 state_reg,
                                              sljit_s32 value_reg);
void EmitSljitGroupedAggregateIncrementInt64(struct sljit_compiler *compiler, sljit_s32 state_reg);
void EmitSljitGroupedAggregateAccumulateHugeintInt64(struct sljit_compiler *compiler, sljit_s32 state_reg,
                                                     sljit_s32 value_reg);
void EmitSljitGroupedAggregateAccumulateHugeint(struct sljit_compiler *compiler, sljit_s32 state_reg,
                                                sljit_s32 lower_value_reg, sljit_s32 upper_value_reg);
void EmitSljitGroupedAggregateAccumulateDouble(struct sljit_compiler *compiler, sljit_s32 state_reg,
                                               sljit_s32 value_freg);
void EmitLoadGroupedAggregateStateAddress(struct sljit_compiler *compiler, sljit_s32 target_reg,
                                          sljit_s32 logical_index_reg);
void EmitLoadGroupedAggregateStateAddressByLoopIndex(struct sljit_compiler *compiler, sljit_s32 target_reg);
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
//! A grouped MIN, MAX or AVG of an INTEGER or BIGINT column: each valid row updates its group's state in place
unique_ptr<ExecutionRegionCodeHandle>
BuildSljitNativeGroupedPrimitiveReference(const SljitAggregatePayloadDescriptor &descriptor,
                                          SljitNativeIntegerKind kind, SljitNativeAggregateUpdateFunction &function,
                                          string &error);
//! A MIN or MAX of an INTEGER or BIGINT updated by the guard whose mask (-c, c 0 or 1) is at the stack slot, without a
//! branch: a row the guard rejects leaves the state's value and set flag; clobbers R0, R1, R3 and R4
void EmitSljitGroupedAggregateGuardedExtremumImmediate(struct sljit_compiler *compiler,
                                                       const SljitAggregatePayloadDescriptor &descriptor,
                                                       sljit_s32 base_reg, idx_t state_offset, sljit_s32 value_reg,
                                                       sljit_sw guard_offset);

void EmitSljitLoadDoubleStateLocal(struct sljit_compiler *compiler, sljit_sw local_sum_offset);
void EmitLoadSljitHugeintReference(struct sljit_compiler *compiler, sljit_sw source_data_offset,
                                   sljit_s32 source_index_reg, sljit_s32 lower_target_reg, sljit_s32 upper_target_reg);
void EmitSljitAccumulateHugeintWords(struct sljit_compiler *compiler, sljit_s32 base_reg, sljit_sw lower_offset,
                                     sljit_sw upper_offset, sljit_s32 lower_value_reg, sljit_s32 upper_value_reg);
void EmitSljitAggregateAccumulateDouble(struct sljit_compiler *compiler, sljit_sw local_sum_offset,
                                        sljit_sw saw_value_offset, sljit_s32 value_freg);
void EmitSljitAggregateCommitDouble(struct sljit_compiler *compiler, sljit_sw local_sum_offset,
                                    sljit_sw saw_value_offset);

} // namespace duckdb
