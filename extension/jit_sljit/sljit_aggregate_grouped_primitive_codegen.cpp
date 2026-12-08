#include "sljit_aggregate_primitive_codegen.hpp"

#include "sljit_aggregate_payload_descriptor.hpp"

#include "duckdb/common/types/hugeint.hpp"

#include "sljitLir.h"

namespace duckdb {

void EmitSljitGroupedAggregateStatePointer(struct sljit_compiler *compiler, sljit_s32 logical_index, sljit_s32 target) {
	sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
	               offsetof(SljitNativeVectorInput, aggregate_state_addresses));
	sljit_emit_op1(compiler, SLJIT_MOV_P, target, 0, SLJIT_MEM2(SLJIT_R0, logical_index), 3);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
	               offsetof(SljitNativeVectorInput, aggregate_state_offset));
	sljit_emit_op2(compiler, SLJIT_ADD, target, 0, target, 0, SLJIT_R0, 0);
}

void EmitSljitGroupedAggregateSetStateIsSet(struct sljit_compiler *compiler, sljit_s32 state_reg) {
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
	               offsetof(SljitNativeVectorInput, aggregate_state_is_set_offset));
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R0, 0, state_reg, 0, SLJIT_R0, 0);
	sljit_emit_op1(compiler, SLJIT_MOV_U8, SLJIT_MEM1(SLJIT_R0), 0, SLJIT_IMM, 1);
}

void EmitSljitGroupedAggregateAccumulateInt64(struct sljit_compiler *compiler, sljit_s32 state_reg,
                                              sljit_s32 value_reg) {
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
	               offsetof(SljitNativeVectorInput, aggregate_state_value_offset));
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R0, 0, state_reg, 0, SLJIT_R0, 0);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R3, 0, SLJIT_MEM1(SLJIT_R0), 0);
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R3, 0, SLJIT_R3, 0, value_reg, 0);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_R0), 0, SLJIT_R3, 0);
	EmitSljitGroupedAggregateSetStateIsSet(compiler, state_reg);
}

void EmitSljitGroupedAggregateIncrementInt64(struct sljit_compiler *compiler, sljit_s32 state_reg) {
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
	               offsetof(SljitNativeVectorInput, aggregate_state_value_offset));
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R0, 0, state_reg, 0, SLJIT_R0, 0);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R3, 0, SLJIT_MEM1(SLJIT_R0), 0);
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R3, 0, SLJIT_R3, 0, SLJIT_IMM, 1);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_R0), 0, SLJIT_R3, 0);
}

void EmitSljitGroupedAggregateAccumulateHugeintInt64(struct sljit_compiler *compiler, sljit_s32 state_reg,
                                                     sljit_s32 value_reg) {
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
	               offsetof(SljitNativeVectorInput, aggregate_state_value_offset));
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R0, 0, state_reg, 0, SLJIT_R0, 0);
	sljit_emit_op2(compiler, SLJIT_ASHR, SLJIT_R4, 0, value_reg, 0, SLJIT_IMM, 63);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R3, 0, SLJIT_MEM1(SLJIT_R0), offsetof(hugeint_t, lower));
	sljit_emit_op2(compiler, SLJIT_ADD | SLJIT_SET_CARRY, SLJIT_R3, 0, SLJIT_R3, 0, value_reg, 0);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_R0), offsetof(hugeint_t, lower), SLJIT_R3, 0);
	sljit_emit_op_flags(compiler, SLJIT_MOV, SLJIT_R1, 0, SLJIT_CARRY);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R3, 0, SLJIT_MEM1(SLJIT_R0), offsetof(hugeint_t, upper));
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R3, 0, SLJIT_R3, 0, SLJIT_R4, 0);
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R3, 0, SLJIT_R3, 0, SLJIT_R1, 0);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_R0), offsetof(hugeint_t, upper), SLJIT_R3, 0);
	EmitSljitGroupedAggregateSetStateIsSet(compiler, state_reg);
}

void EmitSljitGroupedAggregateAccumulateHugeint(struct sljit_compiler *compiler, sljit_s32 state_reg,
                                                sljit_s32 lower_value_reg, sljit_s32 upper_value_reg) {
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
	               offsetof(SljitNativeVectorInput, aggregate_state_value_offset));
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R0, 0, state_reg, 0, SLJIT_R0, 0);
	EmitSljitAccumulateHugeintWords(compiler, SLJIT_R0, offsetof(hugeint_t, lower), offsetof(hugeint_t, upper),
	                                lower_value_reg, upper_value_reg);
	EmitSljitGroupedAggregateSetStateIsSet(compiler, state_reg);
}

void EmitSljitGroupedAggregateAccumulateDouble(struct sljit_compiler *compiler, sljit_s32 state_reg,
                                               sljit_s32 value_freg) {
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
	               offsetof(SljitNativeVectorInput, aggregate_state_value_offset));
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R0, 0, state_reg, 0, SLJIT_R0, 0);
	sljit_emit_fmem(compiler, SLJIT_MOV_F64 | SLJIT_MEM_ALIGNED_32, SLJIT_FR1, SLJIT_MEM1(SLJIT_R0), 0);
	sljit_emit_fop2(compiler, SLJIT_ADD_F64, SLJIT_FR1, 0, SLJIT_FR1, 0, value_freg, 0);
	sljit_emit_fmem(compiler, SLJIT_MOV_F64 | SLJIT_MEM_STORE | SLJIT_MEM_ALIGNED_32, SLJIT_FR1, SLJIT_MEM1(SLJIT_R0),
	                0);
	EmitSljitGroupedAggregateSetStateIsSet(compiler, state_reg);
}

void EmitLoadGroupedAggregateStateAddress(struct sljit_compiler *compiler, sljit_s32 target_reg,
                                          sljit_s32 logical_index_reg) {
	sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
	               offsetof(SljitNativeVectorInput, aggregate_state_addresses));
	sljit_emit_op1(compiler, SLJIT_MOV_U8, SLJIT_R1, 0, SLJIT_MEM1(SLJIT_S0),
	               offsetof(SljitNativeVectorInput, aggregate_state_addresses_by_loop_index));
	auto use_logical_index = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R1, 0, SLJIT_IMM, 0);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R1, 0, SLJIT_S1, 0);
	auto have_address_index_input = sljit_emit_jump(compiler, SLJIT_JUMP);
	sljit_set_label(use_logical_index, sljit_emit_label(compiler));
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R1, 0, logical_index_reg, 0);
	sljit_set_label(have_address_index_input, sljit_emit_label(compiler));

	sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R2, 0, SLJIT_MEM1(SLJIT_S0),
	               offsetof(SljitNativeVectorInput, aggregate_state_address_sel));
	auto no_address_sel = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R2, 0, SLJIT_IMM, 0);
	sljit_emit_op1(compiler, SLJIT_MOV_U32, SLJIT_R1, 0, SLJIT_MEM2(SLJIT_R2, SLJIT_R1), 2);
	auto have_address_index = sljit_emit_jump(compiler, SLJIT_JUMP);
	sljit_set_label(no_address_sel, sljit_emit_label(compiler));
	sljit_set_label(have_address_index, sljit_emit_label(compiler));
	sljit_emit_op1(compiler, SLJIT_MOV_P, target_reg, 0, SLJIT_MEM2(SLJIT_R0, SLJIT_R1), 3);
}

void EmitLoadGroupedAggregateStateAddressByLoopIndex(struct sljit_compiler *compiler, sljit_s32 target_reg) {
	sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
	               offsetof(SljitNativeVectorInput, aggregate_state_addresses));
	sljit_emit_op1(compiler, SLJIT_MOV_P, target_reg, 0, SLJIT_MEM2(SLJIT_R0, SLJIT_S1), 3);
}

void EmitSljitGroupedAggregateValuePointerImmediate(struct sljit_compiler *compiler, sljit_s32 base_reg,
                                                    idx_t state_offset, idx_t value_offset) {
	sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, base_reg, 0);
	const auto offset = NumericCast<sljit_sw>(state_offset + value_offset);
	if (offset != 0) {
		sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R0, 0, SLJIT_R0, 0, SLJIT_IMM, offset);
	}
}

void EmitSljitGroupedAggregateSetStateIsSetImmediate(struct sljit_compiler *compiler, sljit_s32 base_reg,
                                                     idx_t state_offset, idx_t state_is_set_offset, sljit_s32 one) {
	sljit_emit_op1(compiler, SLJIT_MOV_U8, SLJIT_MEM1(base_reg),
	               NumericCast<sljit_sw>(state_offset + state_is_set_offset), one, one == SLJIT_IMM ? 1 : 0);
}

void EmitSljitGroupedAggregateAccumulateInt64Immediate(struct sljit_compiler *compiler, sljit_s32 base_reg,
                                                       idx_t state_offset, idx_t value_offset,
                                                       idx_t state_is_set_offset, sljit_s32 value_reg) {
	EmitSljitGroupedAggregateAccumulateInt64ImmediateNoStateSet(compiler, base_reg, state_offset, value_offset,
	                                                            value_reg);
	EmitSljitGroupedAggregateSetStateIsSetImmediate(compiler, base_reg, state_offset, state_is_set_offset);
}

void EmitSljitGroupedAggregateAccumulateInt64ImmediateNoStateSet(struct sljit_compiler *compiler, sljit_s32 base_reg,
                                                                 idx_t state_offset, idx_t value_offset,
                                                                 sljit_s32 value_reg) {
	const auto offset = NumericCast<sljit_sw>(state_offset + value_offset);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R3, 0, SLJIT_MEM1(base_reg), offset);
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R3, 0, SLJIT_R3, 0, value_reg, 0);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(base_reg), offset, SLJIT_R3, 0);
}

void EmitSljitGroupedAggregateIncrementInt64Immediate(struct sljit_compiler *compiler, sljit_s32 base_reg,
                                                      idx_t state_offset, idx_t value_offset) {
	const auto offset = NumericCast<sljit_sw>(state_offset + value_offset);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R3, 0, SLJIT_MEM1(base_reg), offset);
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R3, 0, SLJIT_R3, 0, SLJIT_IMM, 1);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(base_reg), offset, SLJIT_R3, 0);
}

void EmitSljitAccumulateHugeintUpperIfNeeded(struct sljit_compiler *compiler, sljit_s32 base_reg, sljit_sw upper_offset,
                                             sljit_s32 upper_value_reg, sljit_s32 carry_reg) {
	sljit_emit_op2(compiler, SLJIT_OR, SLJIT_R2, 0, upper_value_reg, 0, carry_reg, 0);
	auto no_upper_update = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R2, 0, SLJIT_IMM, 0);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R3, 0, SLJIT_MEM1(base_reg), upper_offset);
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R3, 0, SLJIT_R3, 0, upper_value_reg, 0);
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R3, 0, SLJIT_R3, 0, carry_reg, 0);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(base_reg), upper_offset, SLJIT_R3, 0);
	sljit_set_label(no_upper_update, sljit_emit_label(compiler));
}

void EmitSljitGroupedAggregateAccumulateHugeintImmediate(struct sljit_compiler *compiler, sljit_s32 base_reg,
                                                         idx_t state_offset, idx_t value_offset,
                                                         idx_t state_is_set_offset, sljit_s32 value_reg) {
	EmitSljitGroupedAggregateAccumulateHugeintImmediateNoStateSet(compiler, base_reg, state_offset, value_offset,
	                                                              value_reg);
	EmitSljitGroupedAggregateSetStateIsSetImmediate(compiler, base_reg, state_offset, state_is_set_offset);
}

void EmitSljitGroupedAggregateAccumulateHugeintValueImmediate(struct sljit_compiler *compiler, sljit_s32 base_reg,
                                                              idx_t state_offset, idx_t value_offset,
                                                              idx_t state_is_set_offset, sljit_s32 lower_value_reg,
                                                              sljit_s32 upper_value_reg) {
	const auto offset = NumericCast<sljit_sw>(state_offset + value_offset);
	EmitSljitAccumulateHugeintWords(compiler, base_reg, offset + NumericCast<sljit_sw>(offsetof(hugeint_t, lower)),
	                                offset + NumericCast<sljit_sw>(offsetof(hugeint_t, upper)), lower_value_reg,
	                                upper_value_reg);
	EmitSljitGroupedAggregateSetStateIsSetImmediate(compiler, base_reg, state_offset, state_is_set_offset);
}

void EmitSljitGroupedAggregateAccumulateHugeintImmediateNoStateSet(struct sljit_compiler *compiler, sljit_s32 base_reg,
                                                                   idx_t state_offset, idx_t value_offset,
                                                                   sljit_s32 value_reg) {
	const auto lower_offset = NumericCast<sljit_sw>(state_offset + value_offset + offsetof(hugeint_t, lower));
	const auto upper_offset = NumericCast<sljit_sw>(state_offset + value_offset + offsetof(hugeint_t, upper));
	sljit_emit_op2(compiler, SLJIT_ASHR, SLJIT_R4, 0, value_reg, 0, SLJIT_IMM, 63);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R3, 0, SLJIT_MEM1(base_reg), lower_offset);
	sljit_emit_op2(compiler, SLJIT_ADD | SLJIT_SET_CARRY, SLJIT_R3, 0, SLJIT_R3, 0, value_reg, 0);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(base_reg), lower_offset, SLJIT_R3, 0);
	sljit_emit_op_flags(compiler, SLJIT_MOV, SLJIT_R1, 0, SLJIT_CARRY);
	EmitSljitAccumulateHugeintUpperIfNeeded(compiler, base_reg, upper_offset, SLJIT_R4, SLJIT_R1);
}

void EmitSljitGroupedAggregateAccumulateDoubleImmediate(struct sljit_compiler *compiler, sljit_s32 base_reg,
                                                        idx_t state_offset, idx_t value_offset,
                                                        idx_t state_is_set_offset, sljit_s32 value_freg,
                                                        sljit_s32 one) {
	EmitSljitGroupedAggregateValuePointerImmediate(compiler, base_reg, state_offset, value_offset);
	sljit_emit_fmem(compiler, SLJIT_MOV_F64 | SLJIT_MEM_ALIGNED_32, SLJIT_FR1, SLJIT_MEM1(SLJIT_R0), 0);
	sljit_emit_fop2(compiler, SLJIT_ADD_F64, SLJIT_FR1, 0, SLJIT_FR1, 0, value_freg, 0);
	sljit_emit_fmem(compiler, SLJIT_MOV_F64 | SLJIT_MEM_STORE | SLJIT_MEM_ALIGNED_32, SLJIT_FR1, SLJIT_MEM1(SLJIT_R0),
	                0);
	EmitSljitGroupedAggregateSetStateIsSetImmediate(compiler, base_reg, state_offset, state_is_set_offset, one);
}

//! DuckDB orders a NaN above every other DOUBLE and lets a row replace a state it ties: a MIN takes the row when the
//! state holds none or a NaN, or the row is at most the state's value; a MAX when the state holds none, the row is a
//! NaN, or the row is at least the state's value
static void EmitSljitGroupedAggregateDoubleExtremumImmediate(struct sljit_compiler *compiler, bool keep_smaller,
                                                             sljit_s32 base_reg, sljit_sw value_offset,
                                                             sljit_sw state_is_set_offset, sljit_s32 value_reg) {
	D_ASSERT(base_reg != SLJIT_R3);
	sljit_emit_fcopy(compiler, SLJIT_COPY_TO_F64, SLJIT_FR0, value_reg);
	sljit_emit_fop1(compiler, SLJIT_MOV_F64, SLJIT_FR1, 0, SLJIT_MEM1(base_reg), value_offset);
	sljit_emit_op1(compiler, SLJIT_MOV_U8, SLJIT_R3, 0, SLJIT_MEM1(base_reg), state_is_set_offset);
	sljit_emit_op2u(compiler, SLJIT_SUB | SLJIT_SET_Z, SLJIT_R3, 0, SLJIT_IMM, 0);
	sljit_emit_op_flags(compiler, SLJIT_MOV, SLJIT_R3, 0, SLJIT_ZERO);
	const auto nan_reg = keep_smaller ? SLJIT_FR1 : SLJIT_FR0;
	sljit_emit_fop1(compiler, SLJIT_CMP_F64 | SLJIT_SET_UNORDERED, nan_reg, 0, nan_reg, 0);
	sljit_emit_op_flags(compiler, SLJIT_OR, SLJIT_R3, 0, SLJIT_UNORDERED);
	if (keep_smaller) {
		sljit_emit_fop1(compiler, SLJIT_CMP_F64 | SLJIT_SET_ORDERED_LESS_EQUAL, SLJIT_FR0, 0, SLJIT_FR1, 0);
		sljit_emit_op_flags(compiler, SLJIT_OR, SLJIT_R3, 0, SLJIT_ORDERED_LESS_EQUAL);
	} else {
		sljit_emit_fop1(compiler, SLJIT_CMP_F64 | SLJIT_SET_ORDERED_GREATER_EQUAL, SLJIT_FR0, 0, SLJIT_FR1, 0);
		sljit_emit_op_flags(compiler, SLJIT_OR, SLJIT_R3, 0, SLJIT_ORDERED_GREATER_EQUAL);
	}
	sljit_emit_op2u(compiler, SLJIT_SUB | SLJIT_SET_Z, SLJIT_R3, 0, SLJIT_IMM, 0);
	sljit_emit_fselect(compiler, SLJIT_NOT_ZERO, SLJIT_FR1, SLJIT_FR0, 0, SLJIT_FR1);
	sljit_emit_fop1(compiler, SLJIT_MOV_F64, SLJIT_MEM1(base_reg), value_offset, SLJIT_FR1, 0);
}

//! A state without a value takes the row's: its current value reads as the row's, which either comparison keeps
static void EmitSljitGroupedAggregateExtremumImmediate(struct sljit_compiler *compiler, bool keep_smaller,
                                                       PhysicalType input_type, sljit_s32 base_reg,
                                                       sljit_sw value_offset, sljit_sw state_is_set_offset,
                                                       sljit_s32 value_reg) {
	if (input_type == PhysicalType::DOUBLE) {
		EmitSljitGroupedAggregateDoubleExtremumImmediate(compiler, keep_smaller, base_reg, value_offset,
		                                                 state_is_set_offset, value_reg);
		return;
	}
	D_ASSERT(input_type == PhysicalType::INT32 || input_type == PhysicalType::INT64);
	D_ASSERT(value_reg != SLJIT_R3 && value_reg != SLJIT_R4 && base_reg != SLJIT_R3 && base_reg != SLJIT_R4);
	const bool narrow = input_type == PhysicalType::INT32;
	sljit_emit_op1(compiler, narrow ? SLJIT_MOV_S32 : SLJIT_MOV, SLJIT_R3, 0, SLJIT_MEM1(base_reg), value_offset);
	sljit_emit_op1(compiler, SLJIT_MOV_U8, SLJIT_R4, 0, SLJIT_MEM1(base_reg), state_is_set_offset);
	sljit_emit_op2u(compiler, SLJIT_SUB | SLJIT_SET_Z, SLJIT_R4, 0, SLJIT_IMM, 0);
	sljit_emit_select(compiler, SLJIT_ZERO, SLJIT_R3, value_reg, 0, SLJIT_R3);
	sljit_emit_select(compiler, (keep_smaller ? SLJIT_SIG_LESS : SLJIT_SIG_GREATER) | SLJIT_COMPARE_SELECT, SLJIT_R3,
	                  value_reg, 0, SLJIT_R3);
	sljit_emit_op1(compiler, narrow ? SLJIT_MOV32 : SLJIT_MOV, SLJIT_MEM1(base_reg), value_offset, SLJIT_R3, 0);
}

void EmitSljitGroupedAggregateGuardedExtremumImmediate(struct sljit_compiler *compiler,
                                                       const SljitAggregatePayloadDescriptor &descriptor,
                                                       sljit_s32 base_reg, idx_t state_offset, sljit_s32 value_reg,
                                                       sljit_sw guard_offset) {
	D_ASSERT(descriptor.input_type == PhysicalType::INT32 || descriptor.input_type == PhysicalType::INT64);
	D_ASSERT(value_reg != SLJIT_R0 && value_reg != SLJIT_R1 && value_reg != SLJIT_R3 && value_reg != SLJIT_R4);
	const bool narrow = descriptor.input_type == PhysicalType::INT32;
	const bool keep_smaller = descriptor.primitive_kind == AggregatePrimitiveUpdateKind::MIN;
	const auto value_offset = NumericCast<sljit_sw>(state_offset + descriptor.state_value_offset);
	const auto is_set_offset = NumericCast<sljit_sw>(state_offset + descriptor.state_is_set_offset);
	// the state's value, or the row's where the state holds none, then the kept one of it and the row's
	sljit_emit_op1(compiler, narrow ? SLJIT_MOV_S32 : SLJIT_MOV, SLJIT_R3, 0, SLJIT_MEM1(base_reg), value_offset);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R1, 0, SLJIT_R3, 0);
	sljit_emit_op1(compiler, SLJIT_MOV_U8, SLJIT_R4, 0, SLJIT_MEM1(base_reg), is_set_offset);
	sljit_emit_op2u(compiler, SLJIT_SUB | SLJIT_SET_Z, SLJIT_R4, 0, SLJIT_IMM, 0);
	sljit_emit_select(compiler, SLJIT_ZERO, SLJIT_R3, value_reg, 0, SLJIT_R3);
	sljit_emit_select(compiler, (keep_smaller ? SLJIT_SIG_LESS : SLJIT_SIG_GREATER) | SLJIT_COMPARE_SELECT, SLJIT_R3,
	                  value_reg, 0, SLJIT_R3);
	// a row the guard rejects (its mask -c is zero) keeps the state's value and set flag
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_SP), guard_offset);
	sljit_emit_op2u(compiler, SLJIT_SUB | SLJIT_SET_Z, SLJIT_R0, 0, SLJIT_IMM, 0);
	sljit_emit_select(compiler, SLJIT_ZERO, SLJIT_R3, SLJIT_R1, 0, SLJIT_R3);
	sljit_emit_op1(compiler, narrow ? SLJIT_MOV32 : SLJIT_MOV, SLJIT_MEM1(base_reg), value_offset, SLJIT_R3, 0);
	sljit_emit_op2(compiler, SLJIT_SUB, SLJIT_R0, 0, SLJIT_IMM, 0, SLJIT_R0, 0);
	sljit_emit_op2(compiler, SLJIT_OR, SLJIT_R4, 0, SLJIT_R4, 0, SLJIT_R0, 0);
	sljit_emit_op1(compiler, SLJIT_MOV_U8, SLJIT_MEM1(base_reg), is_set_offset, SLJIT_R4, 0);
}

void EmitSljitGroupedAggregateUpdateValueImmediate(struct sljit_compiler *compiler,
                                                   const SljitAggregatePayloadDescriptor &descriptor,
                                                   sljit_s32 base_reg, idx_t state_offset, sljit_s32 value_reg,
                                                   sljit_s32 set_flag) {
	const auto kind = descriptor.primitive_kind;
	const auto value_offset = descriptor.state_value_offset;
	const auto state_is_set_offset = descriptor.state_is_set_offset;
	switch (kind) {
	case AggregatePrimitiveUpdateKind::MIN:
	case AggregatePrimitiveUpdateKind::MAX:
		D_ASSERT(set_flag);
		EmitSljitGroupedAggregateExtremumImmediate(
		    compiler, kind == AggregatePrimitiveUpdateKind::MIN, descriptor.input_type, base_reg,
		    NumericCast<sljit_sw>(state_offset + value_offset),
		    NumericCast<sljit_sw>(state_offset + state_is_set_offset), value_reg);
		break;
	case AggregatePrimitiveUpdateKind::AVG_HUGEINT:
		EmitSljitGroupedAggregateAccumulateHugeintImmediateNoStateSet(compiler, base_reg, state_offset, value_offset,
		                                                              value_reg);
		EmitSljitGroupedAggregateIncrementInt64Immediate(compiler, base_reg, state_offset,
		                                                 descriptor.state_count_offset);
		return;
	case AggregatePrimitiveUpdateKind::AVG_DOUBLE:
		sljit_emit_fcopy(compiler, SLJIT_COPY_TO_F64, SLJIT_FR0, value_reg);
		EmitSljitGroupedAggregateValuePointerImmediate(compiler, base_reg, state_offset, value_offset);
		sljit_emit_fmem(compiler, SLJIT_MOV_F64 | SLJIT_MEM_ALIGNED_32, SLJIT_FR1, SLJIT_MEM1(SLJIT_R0), 0);
		sljit_emit_fop2(compiler, SLJIT_ADD_F64, SLJIT_FR1, 0, SLJIT_FR1, 0, SLJIT_FR0, 0);
		sljit_emit_fmem(compiler, SLJIT_MOV_F64 | SLJIT_MEM_STORE | SLJIT_MEM_ALIGNED_32, SLJIT_FR1,
		                SLJIT_MEM1(SLJIT_R0), 0);
		EmitSljitGroupedAggregateIncrementInt64Immediate(compiler, base_reg, state_offset,
		                                                 descriptor.state_count_offset);
		return;
	case AggregatePrimitiveUpdateKind::SUM_INT64:
		EmitSljitGroupedAggregateAccumulateInt64ImmediateNoStateSet(compiler, base_reg, state_offset, value_offset,
		                                                            value_reg);
		break;
	case AggregatePrimitiveUpdateKind::SUM_HUGEINT:
		EmitSljitGroupedAggregateAccumulateHugeintImmediateNoStateSet(compiler, base_reg, state_offset, value_offset,
		                                                              value_reg);
		break;
	case AggregatePrimitiveUpdateKind::SUM_DOUBLE:
		D_ASSERT(set_flag);
		sljit_emit_fcopy(compiler, SLJIT_COPY_TO_F64, SLJIT_FR0, value_reg);
		EmitSljitGroupedAggregateAccumulateDoubleImmediate(compiler, base_reg, state_offset, value_offset,
		                                                   state_is_set_offset, SLJIT_FR0, set_flag);
		return;
	default:
		throw InternalException("SLJIT grouped aggregate update for an unsupported primitive kind");
	}
	if (set_flag) {
		EmitSljitGroupedAggregateSetStateIsSetImmediate(compiler, base_reg, state_offset, state_is_set_offset,
		                                                set_flag);
	}
}

} // namespace duckdb
