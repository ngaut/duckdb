//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_hash_join_probe_key_codegen.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_join_probe_codegen.hpp"

#include "duckdb/common/exception.hpp"

#include "sljitLir.h"

#include <exception>

namespace duckdb {

static inline void SLJIT_FUNC SljitNativeHashJoinInt64ToInt32CastError(std::exception_ptr *error,
                                                                       const SljitBoundIntegerCastChain *cast,
                                                                       int64_t value) {
	try {
		cast->ThrowCastError(value);
	} catch (...) {
		*error = std::current_exception();
	}
}

//! Calls the error helper for a key value that its elided INTEGER cast rejects; the input struct (S0) holds the error
//! and the cast at the given offsets.
static inline void EmitCallHashJoinInt64ToInt32CastError(struct sljit_compiler *compiler, sljit_sw error_offset,
                                                         sljit_sw cast_offset, sljit_s32 value_reg) {
	// the value moves first: it may sit in R0 or R1
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R2, 0, value_reg, 0);
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R1, 0, SLJIT_S0, 0, SLJIT_IMM, cast_offset);
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R0, 0, SLJIT_S0, 0, SLJIT_IMM, error_offset);
	sljit_emit_icall(compiler, SLJIT_CALL, SLJIT_ARGS3V(P, P, W), SLJIT_IMM,
	                 SLJIT_FUNC_ADDR(SljitNativeHashJoinInt64ToInt32CastError));
}

static inline sljit_s32 SljitHashJoinKeyLoadOp(SljitNativeHashJoinKeyKind kind) {
	switch (kind) {
	case SljitNativeHashJoinKeyKind::INT8:
		return SLJIT_MOV_S8;
	case SljitNativeHashJoinKeyKind::INT16:
		return SLJIT_MOV_S16;
	case SljitNativeHashJoinKeyKind::INT32:
		return SLJIT_MOV_S32;
	case SljitNativeHashJoinKeyKind::INT64:
	case SljitNativeHashJoinKeyKind::UINT64:
		return SLJIT_MOV;
	case SljitNativeHashJoinKeyKind::INT128:
	case SljitNativeHashJoinKeyKind::UINT128:
		throw InternalException("128-bit SLJIT native hash join keys are loaded by word");
	case SljitNativeHashJoinKeyKind::UINT8:
		return SLJIT_MOV_U8;
	case SljitNativeHashJoinKeyKind::UINT16:
		return SLJIT_MOV_U16;
	case SljitNativeHashJoinKeyKind::UINT32:
		return SLJIT_MOV_U32;
	default:
		throw InternalException("Unknown SLJIT native hash join key kind");
	}
}

static inline sljit_sw SljitHashJoinKeyScale(SljitNativeHashJoinKeyKind kind) {
	switch (kind) {
	case SljitNativeHashJoinKeyKind::INT8:
	case SljitNativeHashJoinKeyKind::UINT8:
		return 0;
	case SljitNativeHashJoinKeyKind::INT16:
	case SljitNativeHashJoinKeyKind::UINT16:
		return 1;
	case SljitNativeHashJoinKeyKind::INT32:
	case SljitNativeHashJoinKeyKind::UINT32:
	case SljitNativeHashJoinKeyKind::FLOAT:
		return 2;
	case SljitNativeHashJoinKeyKind::INT64:
	case SljitNativeHashJoinKeyKind::UINT64:
	case SljitNativeHashJoinKeyKind::DOUBLE:
		return 3;
	case SljitNativeHashJoinKeyKind::INT128:
	case SljitNativeHashJoinKeyKind::UINT128:
		throw InternalException("128-bit SLJIT native hash join keys are indexed by generated address arithmetic");
	default:
		throw InternalException("Unknown SLJIT native hash join key kind");
	}
}

static inline void EmitLoadHashJoinKey(struct sljit_compiler *compiler, SljitNativeHashJoinKeyKind kind,
                                       sljit_s32 target, sljit_s32 base, sljit_s32 index, sljit_sw offset) {
	if (SljitHashJoinKeyKindIs128(kind)) {
		throw InternalException("128-bit SLJIT native hash join keys are loaded by word");
	}
	auto load_op = SljitHashJoinKeyLoadOp(kind);
	if (index == SLJIT_IMM) {
		sljit_emit_op1(compiler, load_op, target, 0, SLJIT_MEM1(base), offset);
		return;
	}
	if (offset == 0) {
		sljit_emit_op1(compiler, load_op, target, 0, SLJIT_MEM2(base, index), SljitHashJoinKeyScale(kind));
		return;
	}
	sljit_emit_op2(compiler, SLJIT_SHL, SLJIT_R4, 0, index, 0, SLJIT_IMM, SljitHashJoinKeyScale(kind));
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R4, 0, SLJIT_R4, 0, SLJIT_IMM, offset);
	sljit_emit_op1(compiler, load_op, target, 0, SLJIT_MEM2(base, SLJIT_R4), 0);
}

static inline void EmitLoadHashJoinKeyWord(struct sljit_compiler *compiler, sljit_s32 target, sljit_s32 base,
                                           sljit_s32 index, sljit_sw offset, sljit_s32 scratch) {
	if (index == SLJIT_IMM) {
		sljit_emit_op1(compiler, SLJIT_MOV, target, 0, SLJIT_MEM1(base), offset);
		return;
	}
	sljit_emit_op2(compiler, SLJIT_SHL, scratch, 0, index, 0, SLJIT_IMM, 4);
	if (offset != 0) {
		sljit_emit_op2(compiler, SLJIT_ADD, scratch, 0, scratch, 0, SLJIT_IMM, offset);
	}
	sljit_emit_op1(compiler, SLJIT_MOV, target, 0, SLJIT_MEM2(base, scratch), 0);
}

} // namespace duckdb
