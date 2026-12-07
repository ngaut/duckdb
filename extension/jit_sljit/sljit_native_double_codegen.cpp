#include "sljit_native_codegen.hpp"

#include "sljit_codegen_internal.hpp"
#include "sljit_codegen_util.hpp"
#include "sljit_native_fixed_width_codegen.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/helper.hpp"
#include "duckdb/common/operator/decimal_cast_operators.hpp"
#include "duckdb/function/cast/default_casts.hpp"
#include "duckdb/common/types/cast_helpers.hpp"
#include "duckdb/common/types/hugeint.hpp"

#include "sljitLir.h"

#include <cstddef>

namespace duckdb {

double SLJIT_FUNC SljitNativeHugeintToDouble(uint64_t lower, int64_t upper) {
	hugeint_t value;
	value.lower = lower;
	value.upper = upper;
	return Hugeint::Cast<double>(value);
}

SljitNativeDecimalSourceScale SljitNativeDecimalSourceScaleFor(uint32_t scale) {
	SljitNativeDecimalSourceScale result;
	result.scale = scale;
	result.factor = NumericHelper::DOUBLE_POWERS_OF_TEN[scale];
	return result;
}

template <class T>
static double SljitNativeDecimalToDoubleTemplated(T value, uint32_t scale) {
	double result;
	CastParameters parameters;
	TryCastFromDecimal::Operation(value, result, parameters, DecimalWidth<T>::max, scale);
	return result;
}

static double SljitNativeDecimalToDouble(int64_t value, uint32_t scale) {
	return SljitNativeDecimalToDoubleTemplated(value, scale);
}

static double SljitNativeDecimalToDouble(hugeint_t value, uint32_t scale) {
	return SljitNativeDecimalToDoubleTemplated(value, scale);
}

double SLJIT_FUNC SljitNativeDecimal64ToDoubleCall(int64_t value, uint64_t scale) {
	return SljitNativeDecimalToDouble(value, NumericCast<uint32_t>(scale));
}

double SLJIT_FUNC SljitNativeDecimal128ToDoubleCall(uint64_t lower, int64_t upper, uint64_t scale) {
	hugeint_t value;
	value.lower = lower;
	value.upper = upper;
	return SljitNativeDecimalToDouble(value, NumericCast<uint32_t>(scale));
}

bool NativeDoubleSourceUsesHelper(SljitNativeDoubleSourceKind kind) {
	// a DECIMAL64 value beyond 2^53 takes the exact decimal conversion
	return kind == SljitNativeDoubleSourceKind::INT128_TO_DOUBLE || NativeDoubleSourceHasDecimalScale(kind);
}

bool NativeDoubleSourceHasDecimalScale(SljitNativeDoubleSourceKind kind) {
	return kind == SljitNativeDoubleSourceKind::DECIMAL64_TO_DOUBLE ||
	       kind == SljitNativeDoubleSourceKind::DECIMAL128_TO_DOUBLE;
}

void EmitSljitDecimal64ToDouble(struct sljit_compiler *compiler, sljit_s32 value_reg, const SljitOperand &factor,
                                const SljitOperand &scale, sljit_s32 target) {
	// DuckDB's fast path: |value| <= 2^53 is exact as a double, and so is 10^scale for every DECIMAL64 scale
	const sljit_sw exact_limit = sljit_sw(1) << 53;
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R0, 0, value_reg, 0, SLJIT_IMM, exact_limit);
	auto exact = sljit_emit_cmp(compiler, SLJIT_LESS_EQUAL, SLJIT_R0, 0, SLJIT_IMM, exact_limit * 2);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R0, 0, value_reg, 0);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R1, 0, scale.operand, scale.operand_w);
	sljit_emit_icall(compiler, SLJIT_CALL, SLJIT_ARGS2(F64, W, W), SLJIT_IMM,
	                 SLJIT_FUNC_ADDR(SljitNativeDecimal64ToDoubleCall));
	sljit_emit_fop1(compiler, SLJIT_MOV_F64, target, 0, SLJIT_RETURN_FREG, 0);
	auto done = sljit_emit_jump(compiler, SLJIT_JUMP);
	sljit_set_label(exact, sljit_emit_label(compiler));
	sljit_emit_fop1(compiler, SLJIT_CONV_F64_FROM_SW, target, 0, value_reg, 0);
	sljit_emit_fop2(compiler, SLJIT_DIV_F64, target, 0, target, 0, factor.operand, factor.operand_w);
	sljit_set_label(done, sljit_emit_label(compiler));
}

void EmitSljitDecimal128ToDouble(struct sljit_compiler *compiler, const SljitOperand &scale, sljit_s32 target) {
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R2, 0, scale.operand, scale.operand_w);
	sljit_emit_icall(compiler, SLJIT_CALL, SLJIT_ARGS3(F64, W, W, W), SLJIT_IMM,
	                 SLJIT_FUNC_ADDR(SljitNativeDecimal128ToDoubleCall));
	sljit_emit_fop1(compiler, SLJIT_MOV_F64, target, 0, SLJIT_RETURN_FREG, 0);
}

} // namespace duckdb
