//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_typed_expression_codegen.cpp
//
//
//===----------------------------------------------------------------------===//

#include "sljit_codegen_internal.hpp"
#include "sljit_typed_expression_plan.hpp"

#include "duckdb/common/bit_utils.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/helper.hpp"
#include "duckdb/common/types/date.hpp"

namespace duckdb {

struct SljitSignedDivisionMagic {
	int64_t multiplier;
	int shift;
};

// Signed magic numbers for 64-bit division by a constant d >= 2 (Hacker's Delight). Together with a signed high
// multiply, an arithmetic shift, and a sign-bit correction this reproduces the exact truncated-toward-zero quotient
// that `n / d` yields for every 64-bit dividend, without emitting a hardware divide.
static SljitSignedDivisionMagic ComputeSljitSignedDivisionMagic(int64_t d) {
	const uint64_t two63 = 0x8000000000000000ULL;
	const uint64_t ad = static_cast<uint64_t>(d);
	const uint64_t t = two63;
	const uint64_t abs_nc = t - 1 - t % ad;
	int p = 63;
	uint64_t q1 = two63 / abs_nc;
	uint64_t r1 = two63 - q1 * abs_nc;
	uint64_t q2 = two63 / ad;
	uint64_t r2 = two63 - q2 * ad;
	uint64_t delta;
	do {
		p++;
		q1 *= 2;
		r1 *= 2;
		if (r1 >= abs_nc) {
			q1++;
			r1 -= abs_nc;
		}
		q2 *= 2;
		r2 *= 2;
		if (r2 >= ad) {
			q2++;
			r2 -= ad;
		}
		delta = ad - r2;
	} while (q1 < delta || (q1 == delta && r1 == 0));
	SljitSignedDivisionMagic magic;
	magic.multiplier = static_cast<int64_t>(q2 + 1);
	magic.shift = p - 64;
	return magic;
}

int64_t SljitSignedDivisionMultiplier(int64_t divisor) {
	return ComputeSljitSignedDivisionMagic(divisor).multiplier;
}

SljitRemainderTestConstants ComputeSljitRemainderTestConstants(int64_t divisor) {
	D_ASSERT(divisor >= 2);
	const auto divisor_bits = static_cast<uint64_t>(divisor);
	SljitRemainderTestConstants result;
	result.shift = CountZeros<uint64_t>::Trailing(divisor_bits);
	// Newton's iteration doubles the correct low bits of an odd number's inverse modulo 2^64; an odd number is its own
	// inverse modulo 8, so five steps reach 64 bits
	const uint64_t odd = divisor_bits >> result.shift;
	uint64_t inverse = odd;
	for (idx_t step = 0; step < 5; step++) {
		inverse *= 2 - odd * inverse;
	}
	result.inverse = static_cast<int64_t>(inverse);
	result.limit = static_cast<int64_t>(NumericLimits<uint64_t>::Maximum() / divisor_bits);
	return result;
}

// ARM64 SMULH: target = the high 64 bits of the signed 128-bit product left * right
static void EmitSljitArm64SignedMultiplyHigh(struct sljit_compiler *compiler, sljit_s32 target, sljit_s32 left,
                                             sljit_s32 right) {
	auto rd = sljit_get_register_index(SLJIT_GP_REGISTER, target);
	auto rn = sljit_get_register_index(SLJIT_GP_REGISTER, left);
	auto rm = sljit_get_register_index(SLJIT_GP_REGISTER, right);
	uint32_t instruction = 0x9b407c00u | (UnsafeNumericCast<uint32_t>(rm) << 16) |
	                       (UnsafeNumericCast<uint32_t>(rn) << 5) | UnsafeNumericCast<uint32_t>(rd);
	sljit_emit_op_custom(compiler, &instruction, sizeof(instruction));
}

// Computes the truncated-toward-zero quotient n_reg / divisor (a compile-time constant >= 2) into SLJIT_R1 with signed
// magic-multiply strength reduction. R0/R1 are op0 scratch and must be dead here; n_reg must not be R0/R1 and is only
// read.
static void EmitSljitSignedConstantDivideQuotient(struct sljit_compiler *compiler, int64_t divisor, sljit_s32 n_reg,
                                                  const vector<SljitTypedExpressionTreeLoopHoist> *hoists) {
	auto magic = ComputeSljitSignedDivisionMagic(divisor);
	auto multiplier = SljitTypedExpressionTreeConstantOperand(hoists, magic.multiplier);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R1, 0, multiplier.operand, multiplier.operand_w);
	if (GetSljitTargetCapabilities().IsArm64()) {
		// only the high half is needed; sljit's double-width multiply would also compute the low half and discard it
		EmitSljitArm64SignedMultiplyHigh(compiler, SLJIT_R1, n_reg, SLJIT_R1);
	} else {
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R0, 0, n_reg, 0);
		sljit_emit_op0(compiler, SLJIT_LMUL_SW); // R1:R0 = signed 128-bit product; R1 = high(n * multiplier)
	}
	if (magic.multiplier < 0) {
		sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R1, 0, SLJIT_R1, 0, n_reg, 0);
	}
	if (magic.shift > 0) {
		sljit_emit_op2(compiler, SLJIT_ASHR, SLJIT_R1, 0, SLJIT_R1, 0, SLJIT_IMM, magic.shift);
	}
	// q += (unsigned)q >> 63 rounds the quotient toward zero for negative dividends. R1 now holds the quotient.
	sljit_emit_op2(compiler, SLJIT_LSHR, SLJIT_R0, 0, SLJIT_R1, 0, SLJIT_IMM, 63);
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R1, 0, SLJIT_R1, 0, SLJIT_R0, 0);
}

// Emits result_reg = n_reg % divisor. n_reg is only read until the final store, so result_reg may alias n_reg.
void EmitSljitTypedExpressionTreeModulo(struct sljit_compiler *compiler, int64_t divisor,
                                        SljitNativeIntegerKind binary_kind, sljit_s32 n_reg, sljit_s32 result_reg,
                                        const vector<SljitTypedExpressionTreeLoopHoist> *hoists) {
	EmitSljitSignedConstantDivideQuotient(compiler, divisor, n_reg, hoists);
	// R0 = quotient * divisor (it cannot overflow: its magnitude is at most n's); a divisor one off a power of two
	// shifts and adds instead of occupying a multiplier
	const auto divisor_bits = static_cast<uint64_t>(divisor);
	if (IsPowerOfTwo(divisor_bits + 1) || IsPowerOfTwo(divisor_bits - 1)) {
		const auto shift = NumericCast<sljit_sw>(
		    CountZeros<uint64_t>::Trailing(IsPowerOfTwo(divisor_bits + 1) ? divisor_bits + 1 : divisor_bits - 1));
		sljit_emit_op2(compiler, SLJIT_SHL, SLJIT_R0, 0, SLJIT_R1, 0, SLJIT_IMM, shift);
		sljit_emit_op2(compiler, IsPowerOfTwo(divisor_bits + 1) ? SLJIT_SUB : SLJIT_ADD, SLJIT_R0, 0, SLJIT_R0, 0,
		               SLJIT_R1, 0);
	} else {
		sljit_emit_op2(compiler, SLJIT_MUL, SLJIT_R0, 0, SLJIT_R1, 0, SLJIT_IMM, NumericCast<sljit_sw>(divisor));
	}
	sljit_emit_op2(compiler, SLJIT_SUB, result_reg, 0, n_reg, 0, SLJIT_R0, 0);
	if (binary_kind == SljitNativeIntegerKind::INT32) {
		sljit_emit_op1(compiler, SLJIT_MOV_S32, result_reg, 0, result_reg, 0);
	}
}

// Emits result_reg = n_reg / divisor (truncating), matching DuckDB integer division ("//") semantics.
void EmitSljitTypedExpressionTreeIntegerDivide(struct sljit_compiler *compiler, int64_t divisor,
                                               SljitNativeIntegerKind binary_kind, sljit_s32 n_reg,
                                               sljit_s32 result_reg,
                                               const vector<SljitTypedExpressionTreeLoopHoist> *hoists) {
	EmitSljitSignedConstantDivideQuotient(compiler, divisor, n_reg, hoists);
	sljit_emit_op1(compiler, SLJIT_MOV, result_reg, 0, SLJIT_R1, 0);
	if (binary_kind == SljitNativeIntegerKind::INT32) {
		sljit_emit_op1(compiler, SLJIT_MOV_S32, result_reg, 0, result_reg, 0);
	}
}

void GetSljitTypedExpressionTreeNarrowSourceLoad(const ExecutionExpressionIR &reference, sljit_s32 &load_op,
                                                 sljit_sw &scale) {
	D_ASSERT(SljitTypedExpressionTreeIsNarrowSignedReference(reference));
	switch (reference.physical_type) {
	case PhysicalType::INT8:
		load_op = SLJIT_MOV_S8;
		scale = 0;
		break;
	case PhysicalType::INT16:
		load_op = SLJIT_MOV_S16;
		scale = 1;
		break;
	default:
		D_ASSERT(reference.physical_type == PhysicalType::INT32);
		load_op = SLJIT_MOV_S32;
		scale = 2;
		break;
	}
}

} // namespace duckdb
