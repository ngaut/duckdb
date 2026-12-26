//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_typed_expression_fast_codegen.cpp
//
//
//===----------------------------------------------------------------------===//

#include "sljit_codegen_internal.hpp"
#include "sljit_typed_expression_plan.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/helper.hpp"
#include "duckdb/common/types/date.hpp"

namespace duckdb {

//! A value one instruction produces: a constant, or a column's load (a narrow signed column's sign-extending load is
//! its widening cast too)
static bool SljitTypedExpressionTreeFastIsLeaf(const ExecutionExpressionIR &node) {
	return node.kind == ExecutionExpressionIRKind::CONSTANT || node.kind == ExecutionExpressionIRKind::REFERENCE ||
	       SljitTypedExpressionTreeIsNarrowSourceWideningCast(node);
}

static void
EmitSljitTypedExpressionTreeFastValueRegInternal(struct sljit_compiler *compiler, const ExecutionExpressionIR &node,
                                                 idx_t &spill_index, vector<SljitArithmeticOverflowSite> &overflows,
                                                 SljitTypedExpressionTreeFastIndexMode index_mode,
                                                 const vector<SljitTypedExpressionTreeLoopHoist> *data_hoists);

void EmitSljitTypedExpressionTreeFastSourceRow(struct sljit_compiler *compiler, idx_t source_index,
                                               SljitTypedExpressionTreeFastIndexMode index_mode,
                                               const vector<SljitTypedExpressionTreeLoopHoist> *data_hoists,
                                               sljit_s32 &data_reg, sljit_s32 &index_reg) {
	index_reg = SLJIT_R1;
	switch (index_mode) {
	case SljitTypedExpressionTreeFastIndexMode::FLAT:
		index_reg = SLJIT_S1;
		break;
	case SljitTypedExpressionTreeFastIndexMode::LOGICAL:
		index_reg = SLJIT_S3;
		break;
	case SljitTypedExpressionTreeFastIndexMode::SELECTED:
		EmitLoadSljitTypedExpressionTreeFastSourceIndex(compiler, source_index, SLJIT_R1, index_mode, data_hoists);
		break;
	}
	if (!TryGetSljitTypedExpressionTreeSourceDataHoist(data_hoists, source_index, data_reg)) {
		data_reg = SLJIT_R0;
		sljit_emit_op1(compiler, SLJIT_MOV_P, data_reg, 0, SLJIT_MEM1(SLJIT_S5),
		               NumericCast<sljit_sw>(source_index * sizeof(const_data_ptr_t)));
	}
}

static void EmitSljitTypedExpressionTreeFastLeafReg(struct sljit_compiler *compiler, const ExecutionExpressionIR &leaf,
                                                    sljit_s32 target, SljitTypedExpressionTreeFastIndexMode index_mode,
                                                    const vector<SljitTypedExpressionTreeLoopHoist> *data_hoists) {
	const auto &node = leaf.kind == ExecutionExpressionIRKind::CAST ? *leaf.left : leaf;
	if (node.kind == ExecutionExpressionIRKind::CONSTANT) {
		sljit_emit_op1(compiler, SLJIT_MOV, target, 0, SLJIT_IMM,
		               NumericCast<sljit_sw>(SljitTypedExpressionTreeConstantValue(node)));
		return;
	}
	D_ASSERT(node.kind == ExecutionExpressionIRKind::REFERENCE);
	sljit_s32 data_reg;
	sljit_s32 index_reg;
	EmitSljitTypedExpressionTreeFastSourceRow(compiler, node.ref_index, index_mode, data_hoists, data_reg, index_reg);
	sljit_s32 load_op;
	sljit_sw scale;
	if (SljitTypedExpressionTreeIsNarrowSignedReference(node)) {
		GetSljitTypedExpressionTreeNarrowSourceLoad(node, load_op, scale);
	} else {
		auto source_kind = SljitTypedExpressionTreeIntegerKind(node);
		load_op = NativeIntegerLoadOp(source_kind);
		scale = NativeIntegerDataScale(source_kind);
	}
	sljit_emit_op1(compiler, load_op, target, 0, SLJIT_MEM2(data_reg, index_reg), scale);
}

//! An integer sum or difference that cannot overflow adds a small constant operand as an immediate: a sum's constant
//! may be either operand, a difference's only the right one. Sets the other operand and the constant
static bool TryGetSljitTypedExpressionTreeFastImmediateOperand(const ExecutionExpressionIR &node,
                                                               const ExecutionExpressionIR *&other, int64_t &constant) {
	if (node.kind != ExecutionExpressionIRKind::BINARY || !node.left || !node.right ||
	    SljitTypedExpressionTreeIs(node, SljitTypedValueClass::DOUBLE) ||
	    (node.binary_op != ExecutionExpressionBinaryOp::ADD &&
	     node.binary_op != ExecutionExpressionBinaryOp::SUBTRACT)) {
		return false;
	}
	const auto checks = SljitTypedExpressionTreeOverflowChecks(node);
	if (checks.overflow || checks.range) {
		return false;
	}
	const ExecutionExpressionIR *constant_node;
	if (node.right->kind == ExecutionExpressionIRKind::CONSTANT) {
		constant_node = node.right.get();
		other = node.left.get();
	} else if (node.left->kind == ExecutionExpressionIRKind::CONSTANT &&
	           node.binary_op == ExecutionExpressionBinaryOp::ADD) {
		constant_node = node.left.get();
		other = node.right.get();
	} else {
		return false;
	}
	if (other->kind == ExecutionExpressionIRKind::CONSTANT) {
		return false;
	}
	constant = SljitTypedExpressionTreeConstantValue(*constant_node);
	// an arm64 sum's 12-bit immediate; x86 takes any 32-bit one
	return constant > -4096 && constant < 4096;
}

//! Adds or subtracts the constant of TryGetSljitTypedExpressionTreeFastImmediateOperand to target_reg in place
static void EmitSljitTypedExpressionTreeFastImmediateOp(struct sljit_compiler *compiler,
                                                        const ExecutionExpressionIR &node, int64_t constant,
                                                        sljit_s32 target_reg) {
	SljitNativeIntegerBinaryOp native_op;
	if (!TryGetSljitExpressionTreeBinaryOp(node.binary_op, native_op)) {
		throw InternalException("Unsupported SLJIT typed expression-tree binary operator");
	}
	const auto binary_op = NativeIntegerBinaryOp(SljitTypedExpressionTreeIntegerKind(node), native_op);
	sljit_emit_op2(compiler, binary_op, target_reg, 0, target_reg, 0, SLJIT_IMM, NumericCast<sljit_sw>(constant));
	// a 32-bit operation leaves the register's upper half undefined
	if ((binary_op & SLJIT_32) != 0) {
		sljit_emit_op1(compiler, SLJIT_MOV_S32, target_reg, 0, target_reg, 0);
	}
}

//! A comparison of two DOUBLEs, which the float registers decide
static bool SljitTypedExpressionTreeFastIsDoubleCompare(const ExecutionExpressionIR &node) {
	return node.kind == ExecutionExpressionIRKind::BINARY && node.left &&
	       SljitTypedExpressionTreeComparisonSupported(node.binary_op) &&
	       SljitTypedExpressionTreeIs(*node.left, SljitTypedValueClass::DOUBLE);
}

//! The value of a comparison whose flags are set: 1 where the condition holds
static void EmitSljitConditionReg(struct sljit_compiler *compiler, sljit_s32 condition, sljit_s32 target_reg) {
	sljit_emit_op_flags(compiler, SLJIT_MOV, target_reg, 0, condition);
}

//! The jump taken where a comparison whose flags are set is `when`: a condition pairs with its inverse in the lowest
//! bit
static sljit_jump *EmitSljitConditionJump(struct sljit_compiler *compiler, sljit_s32 condition, bool when) {
	return sljit_emit_jump(compiler, when ? condition : condition ^ 1);
}

//! Compares the DOUBLEs whose bits left_reg and right_reg hold, in DuckDB's order, and returns the condition its flags
//! satisfy where the comparison is true. Clobbers scratch_reg, which may be either operand, FR0 and FR1
static sljit_s32 EmitSljitTypedExpressionTreeFastDoubleCompareFlags(struct sljit_compiler *compiler,
                                                                    const ExecutionExpressionIR &node,
                                                                    sljit_s32 left_reg, sljit_s32 right_reg,
                                                                    sljit_s32 scratch_reg) {
	sljit_emit_fcopy(compiler, SLJIT_COPY_TO_F64, SLJIT_FR0, left_reg);
	sljit_emit_fcopy(compiler, SLJIT_COPY_TO_F64, SLJIT_FR1, right_reg);
	const bool right_is_number = node.right->kind == ExecutionExpressionIRKind::CONSTANT &&
	                             !node.right->constant.IsNull() &&
	                             !Value::IsNan(node.right->constant.GetValueUnsafe<double>());
	return EmitSljitDuckDBDoubleCompareFlags(compiler, SljitTypedExpressionTreeCompareOp(node.binary_op),
	                                         right_is_number, scratch_reg);
}

//! An integer comparison, modulo or division reads a constant right operand as an immediate, so it never takes a
//! register; a DOUBLE comparison's constant moves into a float register through one
static bool SljitTypedExpressionTreeFastRightIsImmediate(const ExecutionExpressionIR &node) {
	return node.right->kind == ExecutionExpressionIRKind::CONSTANT &&
	       !SljitTypedExpressionTreeFastIsDoubleCompare(node) &&
	       (SljitTypedExpressionTreeComparisonSupported(node.binary_op) ||
	        node.binary_op == ExecutionExpressionBinaryOp::MODULO ||
	        node.binary_op == ExecutionExpressionBinaryOp::INTEGER_DIVIDE);
}

//! Emits the subtraction whose flags hold a comparison's result and returns the condition those flags satisfy when
//! the comparison is true
static sljit_s32 EmitSljitTypedExpressionTreeFastCompareFlags(struct sljit_compiler *compiler,
                                                              const ExecutionExpressionIR &node, sljit_s32 left_reg,
                                                              sljit_s32 right_reg) {
	auto compare_type = NativeIntegerCompareJumpType(SljitTypedExpressionTreeIntegerKind(*node.left),
	                                                 SljitTypedExpressionTreeCompareOp(node.binary_op));
	const auto condition = compare_type & ~SLJIT_32;
	const auto compare_op = SLJIT_SUB | (compare_type & SLJIT_32) | SljitCompareConditionSetFlags(condition);
	if (SljitTypedExpressionTreeFastRightIsImmediate(node)) {
		sljit_emit_op2u(compiler, compare_op, left_reg, 0, SLJIT_IMM,
		                NumericCast<sljit_sw>(SljitTypedExpressionTreeConstantValue(*node.right)));
	} else {
		sljit_emit_op2u(compiler, compare_op, left_reg, 0, right_reg, 0);
	}
	return condition;
}

//! A DATE shifted by days into target_reg: an infinite date stays itself, a result DuckDB's operator rejects leaves
//! through the overflow stub, which raises its error
static void EmitSljitTypedExpressionTreeDateShift(struct sljit_compiler *compiler, const ExecutionExpressionIR &node,
                                                  sljit_s32 left_reg, sljit_s32 right_reg, sljit_s32 target_reg,
                                                  vector<SljitArithmeticOverflowSite> &overflows) {
	const bool date_on_left = node.left->return_type.id() == LogicalTypeId::DATE;
	const auto date_reg = date_on_left ? left_reg : right_reg;
	const auto days_reg = date_on_left ? right_reg : left_reg;
	const auto op = node.binary_op == ExecutionExpressionBinaryOp::ADD ? SljitNativeIntegerBinaryOp::ADD
	                                                                   : SljitNativeIntegerBinaryOp::SUBTRACT;
	if (!node.arithmetic_overflow_check) {
		// the statistics proved the date finite and the result in range (SljitElideStatsProvenChecks): the shift is a
		// sum, as the packed loops compute it
		EmitSljitCheckedIntegerBinaryOp(compiler, SljitNativeIntegerKind::DATE, op, target_reg, date_reg, days_reg,
		                                SljitIntegerOverflowChecks(), overflows);
		return;
	}
	auto negative_infinity = sljit_emit_cmp(compiler, SLJIT_EQUAL | SLJIT_32, date_reg, 0, SLJIT_IMM,
	                                        NumericCast<sljit_sw>(date_t::ninfinity().days));
	auto positive_infinity = sljit_emit_cmp(compiler, SLJIT_EQUAL | SLJIT_32, date_reg, 0, SLJIT_IMM,
	                                        NumericCast<sljit_sw>(date_t::infinity().days));
	// the overflow stub reads the date as its left operand
	EmitSljitCheckedIntegerBinaryOp(compiler, SljitNativeIntegerKind::DATE, op, target_reg, date_reg, days_reg,
	                                SljitTypedExpressionTreeOverflowChecks(node), overflows);
	auto done = sljit_emit_jump(compiler, SLJIT_JUMP);
	auto infinite = sljit_emit_label(compiler);
	sljit_set_label(negative_infinity, infinite);
	sljit_set_label(positive_infinity, infinite);
	if (target_reg != date_reg) {
		sljit_emit_op1(compiler, SLJIT_MOV, target_reg, 0, date_reg, 0);
	}
	sljit_set_label(done, sljit_emit_label(compiler));
}

static void EmitSljitTypedExpressionTreeFastBinaryOpReg(struct sljit_compiler *compiler,
                                                        const ExecutionExpressionIR &node, sljit_s32 left_reg,
                                                        sljit_s32 right_reg, sljit_s32 target_reg,
                                                        vector<SljitArithmeticOverflowSite> &overflows,
                                                        const vector<SljitTypedExpressionTreeLoopHoist> *data_hoists) {
	if (SljitTypedExpressionTreeFastIsDoubleCompare(node)) {
		const auto condition =
		    EmitSljitTypedExpressionTreeFastDoubleCompareFlags(compiler, node, left_reg, right_reg, target_reg);
		EmitSljitConditionReg(compiler, condition, target_reg);
		return;
	}
	if (SljitTypedExpressionTreeComparisonSupported(node.binary_op)) {
		// the flags of the subtraction set the result: a comparison takes no branch
		const auto condition = EmitSljitTypedExpressionTreeFastCompareFlags(compiler, node, left_reg, right_reg);
		EmitSljitConditionReg(compiler, condition, target_reg);
		return;
	}
	if (SljitTypedExpressionTreeIs(node, SljitTypedValueClass::DOUBLE)) {
		EmitSljitTypedExpressionTreeDoubleBinary(compiler, node.binary_op, target_reg, left_reg, right_reg);
		return;
	}
	if (SljitTypedExpressionTreeIsDateShift(node)) {
		EmitSljitTypedExpressionTreeDateShift(compiler, node, left_reg, right_reg, target_reg, overflows);
		return;
	}
	if (node.binary_op == ExecutionExpressionBinaryOp::MODULO ||
	    node.binary_op == ExecutionExpressionBinaryOp::INTEGER_DIVIDE) {
		// left_reg holds the dividend and is never R0/R1 here (the fast path only parks live values in R2-R4 and on
		// the stack), so the op0 magic-multiply reduction can borrow R0/R1 freely.
		const int64_t divisor = SljitTypedExpressionTreeConstantValue(*node.right);
		auto binary_kind = SljitTypedExpressionTreeIntegerKind(node);
		if (node.binary_op == ExecutionExpressionBinaryOp::MODULO) {
			EmitSljitTypedExpressionTreeModulo(compiler, divisor, binary_kind, left_reg, target_reg, data_hoists);
		} else {
			EmitSljitTypedExpressionTreeIntegerDivide(compiler, divisor, binary_kind, left_reg, target_reg,
			                                          data_hoists);
		}
		return;
	}
	SljitNativeIntegerBinaryOp native_op;
	if (!TryGetSljitExpressionTreeBinaryOp(node.binary_op, native_op)) {
		throw InternalException("Unsupported SLJIT typed expression-tree binary operator");
	}
	// The target may alias an operand: a sum or difference overwrites it in place (the overflow stub recovers it), a
	// checked product lands in the dead scratch R1 so both operands survive for the stub.
	auto binary_kind = SljitTypedExpressionTreeIntegerKind(node);
	const auto checks = SljitTypedExpressionTreeOverflowChecks(node);
	const bool checked = checks.overflow || checks.range;
	const auto result_reg = native_op == SljitNativeIntegerBinaryOp::MULTIPLY && checked ? SLJIT_R1 : target_reg;
	EmitSljitCheckedIntegerBinaryOp(compiler, binary_kind, native_op, result_reg, left_reg, right_reg, checks,
	                                overflows);
	if (result_reg != target_reg) {
		sljit_emit_op1(compiler, SLJIT_MOV, target_reg, 0, result_reg, 0);
	}
}

static bool SljitTypedExpressionTreeFastIsStringMatch(const ExecutionExpressionIR &node);

//! An operation on two leaves; a string compared with a constant is a string match instead
static bool SljitTypedExpressionTreeFastIsLeafBinary(const ExecutionExpressionIR &node) {
	return node.kind == ExecutionExpressionIRKind::BINARY && node.left && node.right &&
	       SljitTypedExpressionTreeFastIsLeaf(*node.left) && SljitTypedExpressionTreeFastIsLeaf(*node.right) &&
	       !SljitTypedExpressionTreeFastIsStringMatch(node);
}

static void
EmitSljitTypedExpressionTreeFastLeafBinaryReg(struct sljit_compiler *compiler, const ExecutionExpressionIR &node,
                                              sljit_s32 target, SljitTypedExpressionTreeFastIndexMode index_mode,
                                              vector<SljitArithmeticOverflowSite> &overflows,
                                              const vector<SljitTypedExpressionTreeLoopHoist> *data_hoists) {
	D_ASSERT(SljitTypedExpressionTreeFastIsLeafBinary(node));
	const ExecutionExpressionIR *other;
	int64_t constant;
	if (TryGetSljitTypedExpressionTreeFastImmediateOperand(node, other, constant)) {
		EmitSljitTypedExpressionTreeFastLeafReg(compiler, *other, target, index_mode, data_hoists);
		EmitSljitTypedExpressionTreeFastImmediateOp(compiler, node, constant, target);
		return;
	}
	EmitSljitTypedExpressionTreeFastLeafReg(compiler, *node.left, target, index_mode, data_hoists);
	if (!SljitTypedExpressionTreeFastRightIsImmediate(node)) {
		EmitSljitTypedExpressionTreeFastLeafReg(compiler, *node.right, SLJIT_R3, index_mode, data_hoists);
	}
	EmitSljitTypedExpressionTreeFastBinaryOpReg(compiler, node, target, SLJIT_R3, target, overflows, data_hoists);
}

static bool SljitTypedExpressionTreeFastIsStringMatch(const ExecutionExpressionIR &node) {
	SljitStringMatch match;
	return TryReadSljitStringMatchShape(node, match);
}

//! The jumps where a string match at a row whose string is valid is `when`; the other outcome runs on. Its list holds
//! no NULL. A match whose dictionary results the kernel reads loads its outcome and branches once on it
static vector<sljit_jump *>
EmitSljitTypedExpressionTreeFastStringMatchJumps(struct sljit_compiler *compiler, const ExecutionExpressionIR &node,
                                                 bool when, SljitTypedExpressionTreeFastIndexMode index_mode,
                                                 const vector<SljitTypedExpressionTreeLoopHoist> *data_hoists) {
	if (SljitTypedExpressionTreeReadsStringMatchResults(node, data_hoists)) {
		EmitSljitTypedExpressionTreeStringMatchReg(compiler, node, {index_mode, data_hoists, false});
		return {sljit_emit_cmp(compiler, when ? SLJIT_NOT_EQUAL : SLJIT_EQUAL, SLJIT_R2, 0, SLJIT_IMM, 0)};
	}
	return EmitSljitTypedExpressionTreeStringMatchRowJumps(compiler, node, when, index_mode, data_hoists);
}

//! Compares a DOUBLE/FLOAT source with a constant, or two FLOAT columns, at the row and returns the condition its flags
//! satisfy where the comparison is true. Clobbers R0-R2, FR0 and FR1.
static sljit_s32 EmitSljitTypedExpressionTreeFastFloatCompareFlags(
    struct sljit_compiler *compiler, const SljitTypedExpressionTreeFloatCompare &compare,
    SljitTypedExpressionTreeFastIndexMode index_mode, const vector<SljitTypedExpressionTreeLoopHoist> *data_hoists) {
	sljit_s32 data_reg;
	sljit_s32 index_reg;
	EmitSljitTypedExpressionTreeFastSourceRow(compiler, compare.source_index, index_mode, data_hoists, data_reg,
	                                          index_reg);
	EmitLoadSljitTypedExpressionTreeFloatValue(compiler, compare, data_reg, index_reg);
	if (compare.right_source_index == DConstants::INVALID_INDEX) {
		return EmitSljitTypedExpressionTreeFloatCompareFlags(compiler, compare, data_hoists);
	}
	// both columns widen to DOUBLE exactly; either may be NaN
	EmitSljitTypedExpressionTreeFastSourceRow(compiler, compare.right_source_index, index_mode, data_hoists, data_reg,
	                                          index_reg);
	sljit_emit_fop1(compiler, SLJIT_MOV_F32, SLJIT_FR1, 0, SLJIT_MEM2(data_reg, index_reg), 2);
	sljit_emit_fop1(compiler, SLJIT_CONV_F64_FROM_F32, SLJIT_FR1, 0, SLJIT_FR1, 0);
	return EmitSljitDuckDBDoubleCompareFlags(compiler, compare.op, false, SLJIT_R2);
}

//! The upper and lower words of a 128-bit source's value at the row into the two registers, which are neither R1 nor,
//! for the upper word, R0. Without a register for the upper word the lower one alone is loaded. Clobbers R0 and R1
static void EmitLoadSljitTypedExpressionTreeFastInt128(struct sljit_compiler *compiler, idx_t source_index,
                                                       SljitTypedExpressionTreeFastIndexMode index_mode,
                                                       const vector<SljitTypedExpressionTreeLoopHoist> *data_hoists,
                                                       sljit_s32 upper, sljit_s32 lower) {
	sljit_s32 data_reg;
	sljit_s32 index_reg;
	EmitSljitTypedExpressionTreeFastSourceRow(compiler, source_index, index_mode, data_hoists, data_reg, index_reg);
	sljit_emit_op2_shift(compiler, SLJIT_ADD | SLJIT_SHL_IMM, SLJIT_R1, 0, data_reg, 0, index_reg, 0, 4);
	static_assert(offsetof(hugeint_t, lower) == 0 && offsetof(hugeint_t, upper) == sizeof(sljit_sw),
	              "SLJIT loads a hugeint_t's words as a pair");
	if (!upper) {
		sljit_emit_op1(compiler, SLJIT_MOV, lower, 0, SLJIT_MEM1(SLJIT_R1), 0);
		return;
	}
	sljit_emit_mem(compiler, SLJIT_MOV, SLJIT_REG_PAIR(lower, upper), SLJIT_MEM1(SLJIT_R1), 0);
}

//! Compares 128-bit integers at the row and returns the condition its flags satisfy where the comparison is true: an
//! ordering subtracts the double words, whose borrow orders them as unsigned integers, so both sign bits are flipped.
//! Clobbers R0-R4.
static sljit_s32 EmitSljitTypedExpressionTreeFastInt128CompareFlags(
    struct sljit_compiler *compiler, const SljitTypedExpressionTreeInt128Compare &compare,
    SljitTypedExpressionTreeFastIndexMode index_mode, const vector<SljitTypedExpressionTreeLoopHoist> *data_hoists) {
	if (compare.lower_words_decide) {
		EmitLoadSljitTypedExpressionTreeFastInt128(compiler, compare.source_index, index_mode, data_hoists, 0,
		                                           SLJIT_R3);
		auto right = SljitOperand::Register(SLJIT_R0);
		if (compare.right_source_index != DConstants::INVALID_INDEX) {
			EmitLoadSljitTypedExpressionTreeFastInt128(compiler, compare.right_source_index, index_mode, data_hoists, 0,
			                                           SLJIT_R0);
		} else {
			right = SljitTypedExpressionTreeConstantOperand(data_hoists, compare.ConstantLower());
		}
		const auto condition = NativeIntegerCompareJumpType(SljitNativeIntegerKind::INT64, compare.op);
		sljit_emit_op2u(compiler, SLJIT_SUB | SljitCompareConditionSetFlags(condition), SLJIT_R3, 0, right.operand,
		                right.operand_w);
		return condition;
	}
	const bool equality = compare.IsEquality();
	const auto sign_bit = NumericLimits<int64_t>::Minimum();
	auto left_upper = SljitOperand::Register(SLJIT_R4);
	auto left_lower = SljitOperand::Register(SLJIT_R3);
	auto right_upper = SljitOperand::Register(SLJIT_R2);
	auto right_lower = SljitOperand::Register(SLJIT_R0);
	EmitLoadSljitTypedExpressionTreeFastInt128(compiler, compare.source_index, index_mode, data_hoists, SLJIT_R4,
	                                           SLJIT_R3);
	if (compare.right_source_index != DConstants::INVALID_INDEX) {
		EmitLoadSljitTypedExpressionTreeFastInt128(compiler, compare.right_source_index, index_mode, data_hoists,
		                                           SLJIT_R2, SLJIT_R0);
		if (!equality) {
			sljit_emit_op2(compiler, SLJIT_XOR, SLJIT_R2, 0, SLJIT_R2, 0, SLJIT_IMM, sign_bit);
		}
	} else {
		right_upper = SljitTypedExpressionTreeConstantOperand(data_hoists, compare.ConstantUpper());
		right_lower = SljitTypedExpressionTreeConstantOperand(data_hoists, compare.ConstantLower());
	}
	if (equality) {
		sljit_emit_op2(compiler, SLJIT_XOR, SLJIT_R4, 0, SLJIT_R4, 0, right_upper.operand, right_upper.operand_w);
		sljit_emit_op2(compiler, SLJIT_XOR, SLJIT_R3, 0, SLJIT_R3, 0, right_lower.operand, right_lower.operand_w);
		sljit_emit_op2u(compiler, SLJIT_OR | SLJIT_SET_Z, SLJIT_R4, 0, SLJIT_R3, 0);
		return compare.op == SljitNativeIntegerCompareOp::EQUAL ? SLJIT_ZERO : SLJIT_NOT_ZERO;
	}
	sljit_emit_op2(compiler, SLJIT_XOR, SLJIT_R4, 0, SLJIT_R4, 0, SLJIT_IMM, sign_bit);
	// left < right borrows from left - right, and left > right from right - left
	const bool left_first = compare.op == SljitNativeIntegerCompareOp::LESS_THAN ||
	                        compare.op == SljitNativeIntegerCompareOp::GREATER_THAN_OR_EQUAL;
	if (!left_first) {
		std::swap(left_upper, right_upper);
		std::swap(left_lower, right_lower);
	}
	sljit_emit_op2(compiler, SLJIT_SUB | SLJIT_SET_CARRY, SLJIT_R1, 0, left_lower.operand, left_lower.operand_w,
	               right_lower.operand, right_lower.operand_w);
	sljit_emit_op2(compiler, SLJIT_SUBC | SLJIT_SET_CARRY, SLJIT_R1, 0, left_upper.operand, left_upper.operand_w,
	               right_upper.operand, right_upper.operand_w);
	return compare.op == SljitNativeIntegerCompareOp::LESS_THAN ||
	               compare.op == SljitNativeIntegerCompareOp::GREATER_THAN
	           ? SLJIT_CARRY
	           : SLJIT_NOT_CARRY;
}

//! Compares sources the fast emitters read in place, no value of theirs: a DOUBLE/FLOAT or a 128-bit integer. Returns
//! whether the node is such a comparison, with the condition its flags satisfy where it is true. Clobbers R0-R4, FR0
//! and FR1
static bool TryEmitSljitTypedExpressionTreeFastInPlaceCompareFlags(
    struct sljit_compiler *compiler, const ExecutionExpressionIR &node,
    SljitTypedExpressionTreeFastIndexMode index_mode, const vector<SljitTypedExpressionTreeLoopHoist> *data_hoists,
    sljit_s32 &condition) {
	SljitTypedExpressionTreeFloatCompare float_compare;
	if (TryReadSljitTypedExpressionTreeFloatCompareConstant(node, float_compare)) {
		condition = EmitSljitTypedExpressionTreeFastFloatCompareFlags(compiler, float_compare, index_mode, data_hoists);
		return true;
	}
	SljitTypedExpressionTreeInt128Compare int128_compare;
	if (TryReadSljitTypedExpressionTreeInt128Compare(node, int128_compare)) {
		condition =
		    EmitSljitTypedExpressionTreeFastInt128CompareFlags(compiler, int128_compare, index_mode, data_hoists);
		return true;
	}
	return false;
}

struct SljitTypedExpressionTreeFastOperands {
	sljit_s32 left;
	//! unused when the right operand is an immediate
	sljit_s32 right;
};

static SljitTypedExpressionTreeFastOperands
EmitSljitTypedExpressionTreeFastBinaryOperands(struct sljit_compiler *compiler, const ExecutionExpressionIR &node,
                                               idx_t &spill_index, vector<SljitArithmeticOverflowSite> &overflows,
                                               SljitTypedExpressionTreeFastIndexMode index_mode,
                                               const vector<SljitTypedExpressionTreeLoopHoist> *data_hoists) {
	D_ASSERT(node.left);
	D_ASSERT(node.right);
	EmitSljitTypedExpressionTreeFastValueRegInternal(compiler, *node.left, spill_index, overflows, index_mode,
	                                                 data_hoists);
	if (SljitTypedExpressionTreeFastIsLeafBinary(*node.right)) {
		EmitSljitTypedExpressionTreeFastLeafBinaryReg(compiler, *node.right, SLJIT_R4, index_mode, overflows,
		                                              data_hoists);
		return {SLJIT_R2, SLJIT_R4};
	}
	if (SljitTypedExpressionTreeFastIsLeaf(*node.right)) {
		if (!SljitTypedExpressionTreeFastRightIsImmediate(node)) {
			EmitSljitTypedExpressionTreeFastLeafReg(compiler, *node.right, SLJIT_R4, index_mode, data_hoists);
		}
		return {SLJIT_R2, SLJIT_R4};
	}

	auto left_offset = NumericCast<sljit_sw>(spill_index++ * sizeof(sljit_sw));
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_SP), left_offset, SLJIT_R2, 0);
	EmitSljitTypedExpressionTreeFastValueRegInternal(compiler, *node.right, spill_index, overflows, index_mode,
	                                                 data_hoists);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R4, 0, SLJIT_MEM1(SLJIT_SP), left_offset);
	return {SLJIT_R4, SLJIT_R2};
}

static void EmitSljitTypedExpressionTreeFastBinaryReg(struct sljit_compiler *compiler,
                                                      const ExecutionExpressionIR &node, idx_t &spill_index,
                                                      vector<SljitArithmeticOverflowSite> &overflows,
                                                      SljitTypedExpressionTreeFastIndexMode index_mode,
                                                      const vector<SljitTypedExpressionTreeLoopHoist> *data_hoists) {
	sljit_s32 condition;
	if (TryEmitSljitTypedExpressionTreeFastInPlaceCompareFlags(compiler, node, index_mode, data_hoists, condition)) {
		EmitSljitConditionReg(compiler, condition, SLJIT_R2);
		return;
	}
	const ExecutionExpressionIR *other;
	int64_t constant;
	if (TryGetSljitTypedExpressionTreeFastImmediateOperand(node, other, constant)) {
		EmitSljitTypedExpressionTreeFastValueRegInternal(compiler, *other, spill_index, overflows, index_mode,
		                                                 data_hoists);
		EmitSljitTypedExpressionTreeFastImmediateOp(compiler, node, constant, SLJIT_R2);
		return;
	}
	auto operands =
	    EmitSljitTypedExpressionTreeFastBinaryOperands(compiler, node, spill_index, overflows, index_mode, data_hoists);
	EmitSljitTypedExpressionTreeFastBinaryOpReg(compiler, node, operands.left, operands.right, SLJIT_R2, overflows,
	                                            data_hoists);
}

static void EmitSljitTypedExpressionTreeFastUnaryReg(struct sljit_compiler *compiler, const ExecutionExpressionIR &node,
                                                     idx_t &spill_index, vector<SljitArithmeticOverflowSite> &overflows,
                                                     SljitTypedExpressionTreeFastIndexMode index_mode,
                                                     const vector<SljitTypedExpressionTreeLoopHoist> *data_hoists) {
	D_ASSERT(node.left);
	switch (node.unary_op) {
	case ExecutionExpressionUnaryOp::IS_NULL:
	case ExecutionExpressionUnaryOp::IS_NOT_NULL: {
		const bool is_null = node.unary_op == ExecutionExpressionUnaryOp::IS_NULL;
		if (node.left->kind == ExecutionExpressionIRKind::REFERENCE) {
			// a source's validity bit, which a source read only here keeps on rows the loop otherwise takes as valid
			// (CollectSljitTypedExpressionTreeValidityOnlySources)
			EmitSljitTypedExpressionTreeFastSourceValidBit(compiler, node.left->ref_index, index_mode, data_hoists);
			if (is_null) {
				sljit_emit_op2(compiler, SLJIT_XOR, SLJIT_R2, 0, SLJIT_R2, 0, SLJIT_IMM, 1);
			}
			return;
		}
		EmitSljitTypedExpressionTreeFastValueRegInternal(compiler, *node.left, spill_index, overflows, index_mode,
		                                                 data_hoists);
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R2, 0, SLJIT_IMM, is_null ? 0 : 1);
		return;
	}
	case ExecutionExpressionUnaryOp::NOT:
		EmitSljitTypedExpressionTreeFastValueRegInternal(compiler, *node.left, spill_index, overflows, index_mode,
		                                                 data_hoists);
		// a boolean's value is 0 or 1
		sljit_emit_op2(compiler, SLJIT_XOR, SLJIT_R2, 0, SLJIT_R2, 0, SLJIT_IMM, 1);
		return;
	case ExecutionExpressionUnaryOp::NEGATE:
		EmitSljitTypedExpressionTreeFastValueRegInternal(compiler, *node.left, spill_index, overflows, index_mode,
		                                                 data_hoists);
		EmitSljitTypedExpressionTreeNegate(compiler, node, SLJIT_R2, overflows);
		return;
	default:
		throw InternalException("Unsupported SLJIT typed expression-tree fast unary operator");
	}
}

static void EmitSljitTypedExpressionTreeFastCastReg(struct sljit_compiler *compiler, const ExecutionExpressionIR &node,
                                                    idx_t &spill_index, vector<SljitArithmeticOverflowSite> &overflows,
                                                    SljitTypedExpressionTreeFastIndexMode index_mode,
                                                    const vector<SljitTypedExpressionTreeLoopHoist> *data_hoists) {
	D_ASSERT(node.left);
	D_ASSERT(SljitTypedExpressionTreeValueCastSupported(node));
	EmitSljitTypedExpressionTreeFastValueRegInternal(compiler, *node.left, spill_index, overflows, index_mode,
	                                                 data_hoists);
	if (SljitTypedExpressionTreeValue(*node.left).kind == SljitNativeIntegerKind::INT32) {
		sljit_emit_op1(compiler, SLJIT_MOV_S32, SLJIT_R2, 0, SLJIT_R2, 0);
	}
	EmitSljitTypedExpressionTreeCastValue(compiler, node, SLJIT_R2, overflows);
	if (SljitTypedExpressionTreeIs(node, SljitTypedValueClass::DOUBLE)) {
		EmitSljitTypedExpressionTreeConvertToDouble(compiler, *node.left, SLJIT_R2);
	}
}

//! Children after the first that cannot throw are evaluated whatever the ones before decided and fold in without a
//! branch, which mispredicts on outcomes that vary at random; one that may throw runs only where it decides
static bool SljitTypedExpressionTreeConjunctionFolds(const ExecutionExpressionIR &node) {
	for (idx_t child_idx = 1; child_idx < node.children.size(); child_idx++) {
		if (!SljitExpressionIRCannotThrow(*node.children[child_idx])) {
			return false;
		}
	}
	return true;
}

//! R2 = the outcome of the children from begin to end under the conjunction, without a branch between them. Two bounds
//! of one string are compared together
static void EmitSljitTypedExpressionTreeFoldedChildrenReg(
    struct sljit_compiler *compiler, const ExecutionExpressionIR &node, idx_t begin, idx_t end, idx_t &spill_index,
    vector<SljitArithmeticOverflowSite> &overflows, SljitTypedExpressionTreeFastIndexMode index_mode,
    const vector<SljitTypedExpressionTreeLoopHoist> *data_hoists) {
	const bool is_and = node.conjunction_op == ExecutionExpressionConjunctionOp::AND;
	const auto outcome_offset = NumericCast<sljit_sw>(spill_index++ * sizeof(sljit_sw));
	for (idx_t child_idx = begin; child_idx < end;) {
		const bool first = child_idx == begin;
		if (!first) {
			sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_SP), outcome_offset, SLJIT_R2, 0);
		}
		auto &child = *node.children[child_idx++];
		if (is_and && child_idx < end && SljitTypedExpressionTreeIsStringRange(child, *node.children[child_idx])) {
			EmitSljitTypedExpressionTreeStringRangeReg(compiler, child, *node.children[child_idx++],
			                                           {index_mode, data_hoists, false});
		} else {
			EmitSljitTypedExpressionTreeFastValueRegInternal(compiler, child, spill_index, overflows, index_mode,
			                                                 data_hoists);
		}
		if (!first) {
			sljit_emit_op2(compiler, is_and ? SLJIT_AND : SLJIT_OR, SLJIT_R2, 0, SLJIT_R2, 0, SLJIT_MEM1(SLJIT_SP),
			               outcome_offset);
		}
	}
}

static void
EmitSljitTypedExpressionTreeFastConjunctionReg(struct sljit_compiler *compiler, const ExecutionExpressionIR &node,
                                               idx_t &spill_index, vector<SljitArithmeticOverflowSite> &overflows,
                                               SljitTypedExpressionTreeFastIndexMode index_mode,
                                               const vector<SljitTypedExpressionTreeLoopHoist> *data_hoists) {
	const bool is_and = node.conjunction_op == ExecutionExpressionConjunctionOp::AND;
	if (SljitTypedExpressionTreeConjunctionFolds(node)) {
		EmitSljitTypedExpressionTreeFoldedChildrenReg(compiler, node, 0, node.children.size(), spill_index, overflows,
		                                              index_mode, data_hoists);
		return;
	}
	vector<sljit_jump *> decisive_jumps;
	for (auto &child : node.children) {
		EmitSljitTypedExpressionTreeFastValueRegInternal(compiler, *child, spill_index, overflows, index_mode,
		                                                 data_hoists);
		if (is_and) {
			decisive_jumps.push_back(sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R2, 0, SLJIT_IMM, 0));
		} else {
			decisive_jumps.push_back(sljit_emit_cmp(compiler, SLJIT_NOT_EQUAL, SLJIT_R2, 0, SLJIT_IMM, 0));
		}
	}
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R2, 0, SLJIT_IMM, is_and ? 1 : 0);
	auto done_from_default = sljit_emit_jump(compiler, SLJIT_JUMP);
	auto decisive_label = sljit_emit_label(compiler);
	for (auto jump : decisive_jumps) {
		sljit_set_label(jump, decisive_label);
	}
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R2, 0, SLJIT_IMM, is_and ? 0 : 1);
	sljit_set_label(done_from_default, sljit_emit_label(compiler));
}

static void EmitSljitTypedExpressionTreeFastCoalesceReg(struct sljit_compiler *compiler,
                                                        const ExecutionExpressionIR &node, idx_t &spill_index,
                                                        vector<SljitArithmeticOverflowSite> &overflows,
                                                        SljitTypedExpressionTreeFastIndexMode index_mode,
                                                        const vector<SljitTypedExpressionTreeLoopHoist> *data_hoists) {
	D_ASSERT(!node.children.empty());
	EmitSljitTypedExpressionTreeFastValueRegInternal(compiler, *node.children[0], spill_index, overflows, index_mode,
	                                                 data_hoists);
}

//! How a CASE condition selects without a jump on it. Its results load at every row, which costs about the branch it
//! replaces only where a row's index is a register: a selected row's load resolves the source's selection (and tests
//! it, which breaks a comparison's flags), so CASEs there branch
enum class SljitTypedExpressionTreeFastCaseSelect : uint8_t {
	//! a jump on the condition
	NONE,
	//! an integer comparison sets the flags and the leaves load without touching them: the conditional move replaces
	//! the comparison's boolean and the jump on it
	COMPARISON_FLAGS,
	//! the condition's value, a BOOLEAN column's or that of a comparison whose flags the leaves' loads would break, is
	//! kept in R2 while the leaves load, and selects through a test of it
	CONDITION_VALUE
};

//! How one condition selects. Only the condition the chain evaluates first (the last WHEN) may compute its operands:
//! the others compare leaves, which load through R0 and R1 into R2 and R4, so R3 keeps the result chosen so far
static SljitTypedExpressionTreeFastCaseSelect
GetSljitTypedExpressionTreeFastCaseConditionSelect(const ExecutionExpressionIR &condition, bool leaf_operands) {
	using Select = SljitTypedExpressionTreeFastCaseSelect;
	if (condition.kind == ExecutionExpressionIRKind::REFERENCE) {
		return SljitTypedExpressionTreeIs(condition, SljitTypedValueClass::BOOLEAN) ? Select::CONDITION_VALUE
		                                                                            : Select::NONE;
	}
	SljitTypedExpressionTreeFloatCompare float_compare;
	SljitTypedExpressionTreeInt128Compare int128_compare;
	if (condition.kind != ExecutionExpressionIRKind::BINARY || !condition.left || !condition.right ||
	    !SljitTypedExpressionTreeComparisonSupported(condition.binary_op) ||
	    SljitTypedExpressionTreeFastIsStringMatch(condition)) {
		return Select::NONE;
	}
	if (TryReadSljitTypedExpressionTreeFloatCompareConstant(condition, float_compare)) {
		return Select::CONDITION_VALUE;
	}
	if (SljitTypedExpressionTreeFastIsDoubleCompare(condition) ||
	    TryReadSljitTypedExpressionTreeInt128Compare(condition, int128_compare)) {
		// computed in R0-R4
		return leaf_operands ? Select::NONE : Select::CONDITION_VALUE;
	}
	if (leaf_operands && (!SljitTypedExpressionTreeFastIsLeaf(*condition.left) ||
	                      !SljitTypedExpressionTreeFastIsLeaf(*condition.right))) {
		return Select::NONE;
	}
	return Select::COMPARISON_FLAGS;
}

//! Whether a CASE between leaf results selects without a jump: as a chain from its last WHEN to its first, each
//! condition choosing its result over the one chosen so far (the ELSE to begin with)
static bool SljitTypedExpressionTreeFastCaseSelects(const ExecutionExpressionIR &node,
                                                    SljitTypedExpressionTreeFastIndexMode index_mode) {
	auto is_value_leaf = [](const ExecutionExpressionIR &leaf) {
		return SljitTypedExpressionTreeFastIsLeaf(leaf) &&
		       !(leaf.kind == ExecutionExpressionIRKind::CONSTANT && leaf.constant.IsNull());
	};
	if (index_mode == SljitTypedExpressionTreeFastIndexMode::SELECTED || node.children.empty() ||
	    node.children.size() % 2 != 0 || !node.else_node || !is_value_leaf(*node.else_node)) {
		return false;
	}
	for (idx_t child_idx = 0; child_idx < node.children.size(); child_idx += 2) {
		const bool first_evaluated = child_idx + 2 == node.children.size();
		if (!is_value_leaf(*node.children[child_idx + 1]) ||
		    GetSljitTypedExpressionTreeFastCaseConditionSelect(*node.children[child_idx], !first_evaluated) ==
		        SljitTypedExpressionTreeFastCaseSelect::NONE) {
			return false;
		}
	}
	return true;
}

//! The chain: R3 holds the result chosen so far, each WHEN's result loads into R4, and the first WHEN selects into R2
static void
EmitSljitTypedExpressionTreeFastCaseSelectReg(struct sljit_compiler *compiler, const ExecutionExpressionIR &node,
                                              idx_t &spill_index, vector<SljitArithmeticOverflowSite> &overflows,
                                              SljitTypedExpressionTreeFastIndexMode index_mode,
                                              const vector<SljitTypedExpressionTreeLoopHoist> *data_hoists) {
	for (idx_t child_idx = node.children.size(); child_idx > 0; child_idx -= 2) {
		auto &condition = *node.children[child_idx - 2];
		const bool first_evaluated = child_idx == node.children.size();
		const auto select = GetSljitTypedExpressionTreeFastCaseConditionSelect(condition, !first_evaluated);
		sljit_s32 holds;
		if (select == SljitTypedExpressionTreeFastCaseSelect::COMPARISON_FLAGS) {
			auto operands = EmitSljitTypedExpressionTreeFastBinaryOperands(compiler, condition, spill_index, overflows,
			                                                               index_mode, data_hoists);
			holds = EmitSljitTypedExpressionTreeFastCompareFlags(compiler, condition, operands.left, operands.right);
		} else {
			EmitSljitTypedExpressionTreeFastValueRegInternal(compiler, condition, spill_index, overflows, index_mode,
			                                                 data_hoists);
			holds = SLJIT_NOT_ZERO;
		}
		if (first_evaluated) {
			EmitSljitTypedExpressionTreeFastLeafReg(compiler, *node.else_node, SLJIT_R3, index_mode, data_hoists);
		}
		EmitSljitTypedExpressionTreeFastLeafReg(compiler, *node.children[child_idx - 1], SLJIT_R4, index_mode,
		                                        data_hoists);
		if (select == SljitTypedExpressionTreeFastCaseSelect::CONDITION_VALUE) {
			sljit_emit_op2u(compiler, SLJIT_AND | SLJIT_SET_Z, SLJIT_R2, 0, SLJIT_IMM, 1);
		}
		sljit_emit_select(compiler, holds, child_idx == 2 ? SLJIT_R2 : SLJIT_R3, SLJIT_R4, 0, SLJIT_R3);
	}
}

static void EmitSljitTypedExpressionTreeFastCaseReg(struct sljit_compiler *compiler, const ExecutionExpressionIR &node,
                                                    idx_t &spill_index, vector<SljitArithmeticOverflowSite> &overflows,
                                                    SljitTypedExpressionTreeFastIndexMode index_mode,
                                                    const vector<SljitTypedExpressionTreeLoopHoist> *data_hoists) {
	D_ASSERT(node.else_node);
	D_ASSERT(node.children.size() % 2 == 0);
	if (SljitTypedExpressionTreeFastCaseSelects(node, index_mode)) {
		EmitSljitTypedExpressionTreeFastCaseSelectReg(compiler, node, spill_index, overflows, index_mode, data_hoists);
		return;
	}
	vector<sljit_jump *> done_jumps;
	for (idx_t child_idx = 0; child_idx < node.children.size(); child_idx += 2) {
		auto &condition = node.children[child_idx];
		auto &value = node.children[child_idx + 1];
		EmitSljitTypedExpressionTreeFastValueRegInternal(compiler, *condition, spill_index, overflows, index_mode,
		                                                 data_hoists);
		auto condition_false = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R2, 0, SLJIT_IMM, 0);
		EmitSljitTypedExpressionTreeFastValueRegInternal(compiler, *value, spill_index, overflows, index_mode,
		                                                 data_hoists);
		done_jumps.push_back(sljit_emit_jump(compiler, SLJIT_JUMP));
		sljit_set_label(condition_false, sljit_emit_label(compiler));
	}
	EmitSljitTypedExpressionTreeFastValueRegInternal(compiler, *node.else_node, spill_index, overflows, index_mode,
	                                                 data_hoists);
	auto done_label = sljit_emit_label(compiler);
	for (auto jump : done_jumps) {
		sljit_set_label(jump, done_label);
	}
}

static void
EmitSljitTypedExpressionTreeFastIntegralCompressReg(struct sljit_compiler *compiler, const ExecutionExpressionIR &node,
                                                    idx_t &spill_index, vector<SljitArithmeticOverflowSite> &overflows,
                                                    SljitTypedExpressionTreeFastIndexMode index_mode,
                                                    const vector<SljitTypedExpressionTreeLoopHoist> *data_hoists) {
	D_ASSERT(node.children.size() == 2);
	EmitSljitTypedExpressionTreeFastValueRegInternal(compiler, *node.children[0], spill_index, overflows, index_mode,
	                                                 data_hoists);
	EmitSljitTypedExpressionTreeIntegralCompression(compiler, node, SLJIT_R2);
}

static void
EmitSljitTypedExpressionTreeFastValueRegInternal(struct sljit_compiler *compiler, const ExecutionExpressionIR &node,
                                                 idx_t &spill_index, vector<SljitArithmeticOverflowSite> &overflows,
                                                 SljitTypedExpressionTreeFastIndexMode index_mode,
                                                 const vector<SljitTypedExpressionTreeLoopHoist> *data_hoists) {
	if (SljitTypedExpressionTreeFastIsStringMatch(node)) {
		EmitSljitTypedExpressionTreeStringMatchReg(compiler, node, {index_mode, data_hoists, false});
		return;
	}
	switch (node.kind) {
	case ExecutionExpressionIRKind::CONSTANT:
	case ExecutionExpressionIRKind::REFERENCE:
		EmitSljitTypedExpressionTreeFastLeafReg(compiler, node, SLJIT_R2, index_mode, data_hoists);
		return;
	case ExecutionExpressionIRKind::CAST:
		EmitSljitTypedExpressionTreeFastCastReg(compiler, node, spill_index, overflows, index_mode, data_hoists);
		return;
	case ExecutionExpressionIRKind::UNARY:
		EmitSljitTypedExpressionTreeFastUnaryReg(compiler, node, spill_index, overflows, index_mode, data_hoists);
		return;
	case ExecutionExpressionIRKind::BINARY:
		EmitSljitTypedExpressionTreeFastBinaryReg(compiler, node, spill_index, overflows, index_mode, data_hoists);
		return;
	case ExecutionExpressionIRKind::CONJUNCTION:
		EmitSljitTypedExpressionTreeFastConjunctionReg(compiler, node, spill_index, overflows, index_mode, data_hoists);
		return;
	case ExecutionExpressionIRKind::COALESCE:
		EmitSljitTypedExpressionTreeFastCoalesceReg(compiler, node, spill_index, overflows, index_mode, data_hoists);
		return;
	case ExecutionExpressionIRKind::CASE:
		EmitSljitTypedExpressionTreeFastCaseReg(compiler, node, spill_index, overflows, index_mode, data_hoists);
		return;
	case ExecutionExpressionIRKind::INTRINSIC:
		if (SljitTypedExpressionTreeReadsTable(node)) {
			EmitSljitTypedExpressionTreeFastValueRegInternal(compiler, *node.children[0], spill_index, overflows,
			                                                 index_mode, data_hoists);
			EmitSljitLookupTableValue(compiler, *node.table, SLJIT_R2);
			return;
		}
		if (node.intrinsic == ExecutionExpressionIntrinsicKind::INTEGRAL_COMPRESS ||
		    node.intrinsic == ExecutionExpressionIntrinsicKind::INTEGRAL_DECOMPRESS) {
			EmitSljitTypedExpressionTreeFastIntegralCompressReg(compiler, node, spill_index, overflows, index_mode,
			                                                    data_hoists);
			return;
		}
		throw InternalException("Unsupported SLJIT typed expression-tree fast intrinsic");
	default:
		throw InternalException("Unsupported SLJIT typed expression-tree fast node kind");
	}
}

static vector<sljit_jump *> EmitSljitTypedExpressionTreeFastJumpsInternal(
    struct sljit_compiler *compiler, const ExecutionExpressionIR &node, bool when, idx_t &spill_index,
    vector<SljitArithmeticOverflowSite> &overflows, SljitTypedExpressionTreeFastIndexMode index_mode,
    const vector<SljitTypedExpressionTreeLoopHoist> *data_hoists);

//! year() of a column's date into R2, through the scratch registers R0-R4; an infinite date leaves through a null
//! exit. A compress around it subtracts its constant
static void
EmitSljitTypedExpressionTreeFastNullExitDateYearReg(struct sljit_compiler *compiler, const ExecutionExpressionIR &node,
                                                    SljitTypedExpressionTreeFastIndexMode index_mode,
                                                    const vector<SljitTypedExpressionTreeLoopHoist> *data_hoists,
                                                    vector<sljit_jump *> &null_exits) {
	if (node.intrinsic == ExecutionExpressionIntrinsicKind::INTEGRAL_COMPRESS) {
		EmitSljitTypedExpressionTreeFastNullExitDateYearReg(compiler, *node.children[0], index_mode, data_hoists,
		                                                    null_exits);
		EmitSljitTypedExpressionTreeIntegralCompression(compiler, node, SLJIT_R2);
		return;
	}
	D_ASSERT(node.intrinsic == ExecutionExpressionIntrinsicKind::DATE_YEAR);
	EmitSljitTypedExpressionTreeFastLeafReg(compiler, *node.children[0], SLJIT_R2, index_mode, data_hoists);
	null_exits.push_back(
	    sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R2, 0, SLJIT_IMM, NumericCast<sljit_sw>(date_t::infinity().days)));
	null_exits.push_back(
	    sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R2, 0, SLJIT_IMM, NumericCast<sljit_sw>(date_t::ninfinity().days)));
	EmitSljitDateYearFromDays(compiler, SLJIT_R2, SLJIT_R2);
}

//! A node SljitTypedExpressionTreeFastNullExitSupported admits: a CASE result that is a NULL constant leaves through a
//! null exit, as does year() of an infinite date; every other result is evaluated into R2
static void EmitSljitTypedExpressionTreeFastNullExitValueReg(
    struct sljit_compiler *compiler, const ExecutionExpressionIR &node, idx_t &spill_index,
    vector<SljitArithmeticOverflowSite> &overflows, SljitTypedExpressionTreeFastIndexMode index_mode,
    const vector<SljitTypedExpressionTreeLoopHoist> *data_hoists, vector<sljit_jump *> &null_exits) {
	if (node.kind == ExecutionExpressionIRKind::CONSTANT && node.constant.IsNull()) {
		null_exits.push_back(sljit_emit_jump(compiler, SLJIT_JUMP));
		return;
	}
	if (node.kind == ExecutionExpressionIRKind::INTRINSIC && !SljitTypedExpressionTreeFastPathSupported(node)) {
		EmitSljitTypedExpressionTreeFastNullExitDateYearReg(compiler, node, index_mode, data_hoists, null_exits);
		return;
	}
	if (node.kind != ExecutionExpressionIRKind::CASE || SljitTypedExpressionTreeFastPathSupported(node)) {
		EmitSljitTypedExpressionTreeFastValueRegInternal(compiler, node, spill_index, overflows, index_mode,
		                                                 data_hoists);
		return;
	}
	D_ASSERT(node.else_node);
	D_ASSERT(node.children.size() % 2 == 0);
	auto is_null = [](const ExecutionExpressionIR &value) {
		return value.kind == ExecutionExpressionIRKind::CONSTANT && value.constant.IsNull();
	};
	vector<sljit_jump *> done_jumps;
	for (idx_t child_idx = 0; child_idx < node.children.size(); child_idx += 2) {
		auto &condition = *node.children[child_idx];
		auto &value = *node.children[child_idx + 1];
		const bool last = child_idx + 2 == node.children.size();
		if (is_null(value)) {
			// a true condition leaves for the null exit, a false one falls through to the next branch
			auto condition_true = EmitSljitTypedExpressionTreeFastJumpsInternal(compiler, condition, true, spill_index,
			                                                                    overflows, index_mode, data_hoists);
			null_exits.insert(null_exits.end(), condition_true.begin(), condition_true.end());
			continue;
		}
		auto condition_false = EmitSljitTypedExpressionTreeFastJumpsInternal(compiler, condition, false, spill_index,
		                                                                     overflows, index_mode, data_hoists);
		if (last && is_null(*node.else_node)) {
			// a NULL ELSE: a false last condition leaves for the null exit directly
			null_exits.insert(null_exits.end(), condition_false.begin(), condition_false.end());
			EmitSljitTypedExpressionTreeFastNullExitValueReg(compiler, value, spill_index, overflows, index_mode,
			                                                 data_hoists, null_exits);
			SetSljitJumpLabels(done_jumps, sljit_emit_label(compiler));
			return;
		}
		EmitSljitTypedExpressionTreeFastNullExitValueReg(compiler, value, spill_index, overflows, index_mode,
		                                                 data_hoists, null_exits);
		done_jumps.push_back(sljit_emit_jump(compiler, SLJIT_JUMP));
		SetSljitJumpLabels(condition_false, sljit_emit_label(compiler));
	}
	EmitSljitTypedExpressionTreeFastNullExitValueReg(compiler, *node.else_node, spill_index, overflows, index_mode,
	                                                 data_hoists, null_exits);
	SetSljitJumpLabels(done_jumps, sljit_emit_label(compiler));
}

//! A remainder test of the dividend n against c (see SljitTypedExpressionTreeIsRemainderTest) without computing the
//! remainder: `n % d = c` holds exactly when n >= c and d divides n - c (c > 0), or when d divides |n| (c = 0). Both
//! differences fit an unsigned 64-bit value, which the divisibility test checks.
static vector<sljit_jump *>
EmitSljitTypedExpressionTreeFastRemainderTestJumps(struct sljit_compiler *compiler, const ExecutionExpressionIR &node,
                                                   idx_t &spill_index, vector<SljitArithmeticOverflowSite> &overflows,
                                                   const vector<SljitTypedExpressionTreeLoopHoist> *data_hoists) {
	auto &modulo = *node.left;
	const auto remainder = SljitTypedExpressionTreeConstantValue(*node.right);
	auto constants = ComputeSljitRemainderTestConstants(SljitTypedExpressionTreeConstantValue(*modulo.right));
	EmitSljitTypedExpressionTreeFastValueRegInternal(compiler, *modulo.left, spill_index, overflows,
	                                                 SljitTypedExpressionTreeFastIndexMode::FLAT, data_hoists);
	vector<sljit_jump *> different;
	if (remainder > 0) {
		different.push_back(sljit_emit_cmp(compiler, SLJIT_SIG_LESS, SLJIT_R2, 0, SLJIT_IMM, remainder));
		sljit_emit_op2(compiler, SLJIT_SUB, SLJIT_R2, 0, SLJIT_R2, 0, SLJIT_IMM, remainder);
	} else {
		sljit_emit_op2(compiler, SLJIT_ASHR, SLJIT_R0, 0, SLJIT_R2, 0, SLJIT_IMM, 63);
		sljit_emit_op2(compiler, SLJIT_XOR, SLJIT_R2, 0, SLJIT_R2, 0, SLJIT_R0, 0);
		sljit_emit_op2(compiler, SLJIT_SUB, SLJIT_R2, 0, SLJIT_R2, 0, SLJIT_R0, 0);
	}
	auto inverse = SljitTypedExpressionTreeConstantOperand(data_hoists, constants.inverse);
	sljit_emit_op2(compiler, SLJIT_MUL, SLJIT_R2, 0, SLJIT_R2, 0, inverse.operand, inverse.operand_w);
	if (constants.shift > 0) {
		sljit_emit_op2(compiler, SLJIT_ROTR, SLJIT_R2, 0, SLJIT_R2, 0, SLJIT_IMM,
		               NumericCast<sljit_sw>(constants.shift));
	}
	auto limit = SljitTypedExpressionTreeConstantOperand(data_hoists, constants.limit);
	if (node.binary_op == ExecutionExpressionBinaryOp::COMPARE_EQUAL) {
		auto equal = sljit_emit_cmp(compiler, SLJIT_LESS_EQUAL, SLJIT_R2, 0, limit.operand, limit.operand_w);
		SetSljitJumpLabels(different, sljit_emit_label(compiler));
		return {equal};
	}
	different.push_back(sljit_emit_cmp(compiler, SLJIT_GREATER, SLJIT_R2, 0, limit.operand, limit.operand_w));
	return different;
}

static vector<sljit_jump *>
EmitSljitTypedExpressionTreeFastLeafJumps(struct sljit_compiler *compiler, const ExecutionExpressionIR &node, bool when,
                                          idx_t &spill_index, vector<SljitArithmeticOverflowSite> &overflows,
                                          SljitTypedExpressionTreeFastIndexMode index_mode,
                                          const vector<SljitTypedExpressionTreeLoopHoist> *data_hoists) {
	if (node.kind == ExecutionExpressionIRKind::CONSTANT) {
		// a constant decides every row alike: the jump is unconditional or absent
		if ((SljitTypedExpressionTreeConstantValue(node) != 0) != when) {
			return {};
		}
		return {sljit_emit_jump(compiler, SLJIT_JUMP)};
	}
	if (index_mode == SljitTypedExpressionTreeFastIndexMode::FLAT && SljitTypedExpressionTreeIsRemainderTest(node)) {
		auto true_jumps =
		    EmitSljitTypedExpressionTreeFastRemainderTestJumps(compiler, node, spill_index, overflows, data_hoists);
		if (when) {
			return true_jumps;
		}
		auto false_jump = sljit_emit_jump(compiler, SLJIT_JUMP);
		SetSljitJumpLabels(true_jumps, sljit_emit_label(compiler));
		return {false_jump};
	}
	sljit_s32 condition;
	if (TryEmitSljitTypedExpressionTreeFastInPlaceCompareFlags(compiler, node, index_mode, data_hoists, condition)) {
		return {EmitSljitConditionJump(compiler, condition, when)};
	}
	if (node.kind == ExecutionExpressionIRKind::BINARY && SljitTypedExpressionTreeComparisonSupported(node.binary_op)) {
		auto operands = EmitSljitTypedExpressionTreeFastBinaryOperands(compiler, node, spill_index, overflows,
		                                                               index_mode, data_hoists);
		condition = SljitTypedExpressionTreeFastIsDoubleCompare(node)
		                ? EmitSljitTypedExpressionTreeFastDoubleCompareFlags(compiler, node, operands.left,
		                                                                     operands.right, SLJIT_R2)
		                : EmitSljitTypedExpressionTreeFastCompareFlags(compiler, node, operands.left, operands.right);
		return {EmitSljitConditionJump(compiler, condition, when)};
	}
	EmitSljitTypedExpressionTreeFastValueRegInternal(compiler, node, spill_index, overflows, index_mode, data_hoists);
	return {sljit_emit_cmp(compiler, when ? SLJIT_NOT_EQUAL : SLJIT_EQUAL, SLJIT_R2, 0, SLJIT_IMM, 0)};
}

//! The end of the conjunction's children from begin on that match one string source without a search, such as the
//! bounds a prefix LIKE becomes; begin + 1 where fewer than two do
static idx_t SljitTypedExpressionTreeFoldedStringMatchesEnd(const ExecutionExpressionIR &node, idx_t begin) {
	optional_idx source_index;
	idx_t end = begin;
	for (; end < node.children.size(); end++) {
		SljitStringMatch match;
		if (!TryReadSljitStringMatch(*node.children[end], match) || match.list_has_null || match.constants.empty() ||
		    !match.HasValueWithoutSearch() ||
		    (source_index.IsValid() && source_index.GetIndex() != match.source_index)) {
			break;
		}
		source_index = match.source_index;
	}
	return MaxValue<idx_t>(end, begin + 1);
}

static vector<sljit_jump *> EmitSljitTypedExpressionTreeFastJumpsInternal(
    struct sljit_compiler *compiler, const ExecutionExpressionIR &node, bool when, idx_t &spill_index,
    vector<SljitArithmeticOverflowSite> &overflows, SljitTypedExpressionTreeFastIndexMode index_mode,
    const vector<SljitTypedExpressionTreeLoopHoist> *data_hoists) {
	if (SljitTypedExpressionTreeFastIsStringMatch(node)) {
		return EmitSljitTypedExpressionTreeFastStringMatchJumps(compiler, node, when, index_mode, data_hoists);
	}
	if (node.kind == ExecutionExpressionIRKind::CONJUNCTION && !node.children.empty()) {
		// the outcome one child decides alone: true for OR, false for AND
		const bool decisive = node.conjunction_op == ExecutionExpressionConjunctionOp::OR;
		vector<sljit_jump *> decided;
		const auto last = node.children.size() - 1;
		vector<sljit_jump *> result;
		for (idx_t begin = 0, end; begin <= last; begin = end) {
			end = SljitTypedExpressionTreeFoldedStringMatchesEnd(node, begin);
			// every child before the last left the outcome open: the last child's outcome is the conjunction's
			const bool child_when = end > last ? when : decisive;
			vector<sljit_jump *> child;
			if (end - begin > 1) {
				EmitSljitTypedExpressionTreeFoldedChildrenReg(compiler, node, begin, end, spill_index, overflows,
				                                              index_mode, data_hoists);
				child.push_back(
				    sljit_emit_cmp(compiler, child_when ? SLJIT_NOT_EQUAL : SLJIT_EQUAL, SLJIT_R2, 0, SLJIT_IMM, 0));
			} else {
				child = EmitSljitTypedExpressionTreeFastJumpsInternal(compiler, *node.children[begin], child_when,
				                                                      spill_index, overflows, index_mode, data_hoists);
			}
			auto &target = end > last ? result : decided;
			target.insert(target.end(), child.begin(), child.end());
		}
		if (when == decisive) {
			result.insert(result.end(), decided.begin(), decided.end());
		} else {
			SetSljitJumpLabels(decided, sljit_emit_label(compiler));
		}
		return result;
	}
	return EmitSljitTypedExpressionTreeFastLeafJumps(compiler, node, when, spill_index, overflows, index_mode,
	                                                 data_hoists);
}

//===--------------------------------------------------------------------===//
// Rows whose sources may hold NULLs
//===--------------------------------------------------------------------===//
// A null-strict subtree is NULL exactly when one of its sources is: its sources' validity is tested before it runs,
// while no value is live in a register (the test clobbers R0-R2), and it then runs as on rows without NULLs. The
// nodes that read NULL (COALESCE, CASE, IS [NOT] NULL, AND, OR, NOT) route each outcome with jumps. A binary node whose
// right operand is a leaf keeps its left value in a register while it reads the right one, so a strict leaf right
// operand is tested before the left one runs; any other right operand runs with the left one spilled.

//! The outcomes of a boolean at a row under three-valued logic
struct SljitNullableBoolJumps {
	vector<sljit_jump *> true_jumps;
	vector<sljit_jump *> false_jumps;
	vector<sljit_jump *> null_jumps;
};

static SljitNullableBoolJumps
EmitSljitTypedExpressionTreeNullableBool(struct sljit_compiler *compiler, const ExecutionExpressionIR &node,
                                         idx_t &spill_index, vector<SljitArithmeticOverflowSite> &overflows,
                                         const SljitTreeRowAccess &row, bool null_as_false, bool fallthrough);

static void EmitSljitTypedExpressionTreeNullableSourceChecks(struct sljit_compiler *compiler,
                                                             const ExecutionExpressionIR &node,
                                                             const SljitTreeRowAccess &row,
                                                             vector<sljit_jump *> &null_exits) {
	if (!row.nullable) {
		return;
	}
	vector<idx_t> sources;
	CollectSljitTypedExpressionTreeReferences(node, sources);
	for (auto source_index : sources) {
		null_exits.push_back(
		    EmitJumpIfSljitTypedExpressionTreeFastSourceNull(compiler, source_index, row.index_mode, row.hoists));
	}
}

static bool SljitTypedExpressionTreeNullableIsStrict(const ExecutionExpressionIR &node) {
	return node.kind != ExecutionExpressionIRKind::CONJUNCTION && SljitTypedExpressionTreeIsNullStrict(node);
}

static void EmitSljitTypedExpressionTreeNullableValueRegInternal(struct sljit_compiler *compiler,
                                                                 const ExecutionExpressionIR &node, idx_t &spill_index,
                                                                 vector<SljitArithmeticOverflowSite> &overflows,
                                                                 const SljitTreeRowAccess &row,
                                                                 vector<sljit_jump *> &null_exits);

//! A binary node's operands at a row with NULLs: either operand's NULL leaves through null_exits
static SljitTypedExpressionTreeFastOperands
EmitSljitTypedExpressionTreeNullableBinaryOperands(struct sljit_compiler *compiler, const ExecutionExpressionIR &node,
                                                   idx_t &spill_index, vector<SljitArithmeticOverflowSite> &overflows,
                                                   const SljitTreeRowAccess &row, vector<sljit_jump *> &null_exits) {
	auto &right = *node.right;
	// a strict leaf right operand is read while the left value is live: its sources are tested first
	const bool right_beside_left =
	    SljitTypedExpressionTreeNullableIsStrict(right) &&
	    (SljitTypedExpressionTreeFastIsLeafBinary(right) || SljitTypedExpressionTreeFastIsLeaf(right));
	if (right_beside_left) {
		EmitSljitTypedExpressionTreeNullableSourceChecks(compiler, right, row, null_exits);
	}
	EmitSljitTypedExpressionTreeNullableValueRegInternal(compiler, *node.left, spill_index, overflows, row, null_exits);
	if (right_beside_left && SljitTypedExpressionTreeFastIsLeafBinary(right)) {
		EmitSljitTypedExpressionTreeFastLeafBinaryReg(compiler, right, SLJIT_R4, row.index_mode, overflows, row.hoists);
		return {SLJIT_R2, SLJIT_R4};
	}
	if (right_beside_left) {
		if (!SljitTypedExpressionTreeFastRightIsImmediate(node)) {
			EmitSljitTypedExpressionTreeFastLeafReg(compiler, right, SLJIT_R4, row.index_mode, row.hoists);
		}
		return {SLJIT_R2, SLJIT_R4};
	}
	auto left_offset = NumericCast<sljit_sw>(spill_index++ * sizeof(sljit_sw));
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_SP), left_offset, SLJIT_R2, 0);
	EmitSljitTypedExpressionTreeNullableValueRegInternal(compiler, right, spill_index, overflows, row, null_exits);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R4, 0, SLJIT_MEM1(SLJIT_SP), left_offset);
	return {SLJIT_R4, SLJIT_R2};
}

//! A CASE of one condition the fast emitters select without a jump on it (SljitTypedExpressionTreeFastCaseSelects), at
//! a row that may hold NULLs: the condition is TRUE where its sources are valid and its value holds, which it computes
//! on whatever bits a NULL row holds; a leaf result that is NULL where it is selected makes the CASE NULL. False, with
//! no code, for any other CASE
static bool TryEmitSljitTypedExpressionTreeNullableCaseSelectReg(struct sljit_compiler *compiler,
                                                                 const ExecutionExpressionIR &node, idx_t &spill_index,
                                                                 vector<SljitArithmeticOverflowSite> &overflows,
                                                                 const SljitTreeRowAccess &row,
                                                                 vector<sljit_jump *> &null_exits) {
	if (node.children.size() != 2 || !SljitTypedExpressionTreeFastCaseSelects(node, row.index_mode)) {
		return false;
	}
	auto &condition = *node.children[0];
	if (!SljitTypedExpressionTreeNullableIsStrict(condition) || !SljitTypedExpressionTreeEvaluatesAnyBits(condition)) {
		return false;
	}
	// the condition's TRUE (1) or not (0) is kept in a spill slot while its sources' and the leaves' validity load
	const auto condition_offset = NumericCast<sljit_sw>(spill_index++ * sizeof(sljit_sw));
	vector<idx_t> sources;
	CollectSljitTypedExpressionTreeReferences(condition, sources);
	EmitSljitTypedExpressionTreeFastValueRegInternal(compiler, condition, spill_index, overflows, row.index_mode,
	                                                 row.hoists);
	sljit_emit_op2(compiler, SLJIT_AND, SLJIT_MEM1(SLJIT_SP), condition_offset, SLJIT_R2, 0, SLJIT_IMM, 1);
	for (auto source_index : sources) {
		EmitSljitTypedExpressionTreeFastSourceValidBit(compiler, source_index, row.index_mode, row.hoists);
		sljit_emit_op2(compiler, SLJIT_AND, SLJIT_MEM1(SLJIT_SP), condition_offset, SLJIT_MEM1(SLJIT_SP),
		               condition_offset, SLJIT_R2, 0);
	}
	// a leaf's NULL counts where the condition selects it: then where it is 1, else where it is 0
	for (auto leaf : {node.children[1].get(), node.else_node.get()}) {
		const auto &leaf_node = leaf->kind == ExecutionExpressionIRKind::CAST ? *leaf->left : *leaf;
		if (leaf_node.kind != ExecutionExpressionIRKind::REFERENCE) {
			continue;
		}
		EmitSljitTypedExpressionTreeFastSourceValidBit(compiler, leaf_node.ref_index, row.index_mode, row.hoists);
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R3, 0, SLJIT_MEM1(SLJIT_SP), condition_offset);
		if (leaf == node.children[1].get()) {
			sljit_emit_op2(compiler, SLJIT_XOR, SLJIT_R3, 0, SLJIT_R3, 0, SLJIT_IMM, 1);
		}
		sljit_emit_op2(compiler, SLJIT_OR, SLJIT_R2, 0, SLJIT_R2, 0, SLJIT_R3, 0);
		null_exits.push_back(sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R2, 0, SLJIT_IMM, 0));
	}
	EmitSljitTypedExpressionTreeFastLeafReg(compiler, *node.else_node, SLJIT_R3, row.index_mode, row.hoists);
	EmitSljitTypedExpressionTreeFastLeafReg(compiler, *node.children[1], SLJIT_R4, row.index_mode, row.hoists);
	sljit_emit_op2u(compiler, SLJIT_SUB | SLJIT_SET_Z, SLJIT_MEM1(SLJIT_SP), condition_offset, SLJIT_IMM, 0);
	sljit_emit_select(compiler, SLJIT_NOT_ZERO, SLJIT_R2, SLJIT_R4, 0, SLJIT_R3);
	return true;
}

static void EmitSljitTypedExpressionTreeNullableValueRegInternal(struct sljit_compiler *compiler,
                                                                 const ExecutionExpressionIR &node, idx_t &spill_index,
                                                                 vector<SljitArithmeticOverflowSite> &overflows,
                                                                 const SljitTreeRowAccess &row,
                                                                 vector<sljit_jump *> &null_exits) {
	if (SljitTypedExpressionTreeNullableIsStrict(node)) {
		// a tree that is NULL only where a source is runs on the fast emitters
		D_ASSERT(SljitTypedExpressionTreeFastPathSupported(node));
		EmitSljitTypedExpressionTreeNullableSourceChecks(compiler, node, row, null_exits);
		EmitSljitTypedExpressionTreeFastNullExitValueReg(compiler, node, spill_index, overflows, row.index_mode,
		                                                 row.hoists, null_exits);
		return;
	}
	switch (node.kind) {
	case ExecutionExpressionIRKind::CONSTANT:
		D_ASSERT(node.constant.IsNull());
		null_exits.push_back(sljit_emit_jump(compiler, SLJIT_JUMP));
		return;
	case ExecutionExpressionIRKind::COALESCE: {
		// a NULL argument passes the row to the next one; the last one's NULL is the result's
		vector<sljit_jump *> done;
		const auto last = node.children.size() - 1;
		for (idx_t child_idx = 0; child_idx < last; child_idx++) {
			vector<sljit_jump *> child_null;
			EmitSljitTypedExpressionTreeNullableValueRegInternal(compiler, *node.children[child_idx], spill_index,
			                                                     overflows, row, child_null);
			done.push_back(sljit_emit_jump(compiler, SLJIT_JUMP));
			SetSljitJumpLabels(child_null, sljit_emit_label(compiler));
		}
		EmitSljitTypedExpressionTreeNullableValueRegInternal(compiler, *node.children[last], spill_index, overflows,
		                                                     row, null_exits);
		SetSljitJumpLabels(done, sljit_emit_label(compiler));
		return;
	}
	case ExecutionExpressionIRKind::CASE: {
		if (TryEmitSljitTypedExpressionTreeNullableCaseSelectReg(compiler, node, spill_index, overflows, row,
		                                                         null_exits)) {
			return;
		}
		// a condition that is NULL is not true: the row takes the next branch
		vector<sljit_jump *> done;
		for (idx_t child_idx = 0; child_idx < node.children.size(); child_idx += 2) {
			auto condition = EmitSljitTypedExpressionTreeNullableBool(compiler, *node.children[child_idx], spill_index,
			                                                          overflows, row, true, true);
			EmitSljitTypedExpressionTreeNullableValueRegInternal(compiler, *node.children[child_idx + 1], spill_index,
			                                                     overflows, row, null_exits);
			done.push_back(sljit_emit_jump(compiler, SLJIT_JUMP));
			SetSljitJumpLabels(condition.false_jumps, sljit_emit_label(compiler));
		}
		EmitSljitTypedExpressionTreeNullableValueRegInternal(compiler, *node.else_node, spill_index, overflows, row,
		                                                     null_exits);
		SetSljitJumpLabels(done, sljit_emit_label(compiler));
		return;
	}
	case ExecutionExpressionIRKind::CAST:
		EmitSljitTypedExpressionTreeNullableValueRegInternal(compiler, *node.left, spill_index, overflows, row,
		                                                     null_exits);
		if (SljitTypedExpressionTreeValue(*node.left).kind == SljitNativeIntegerKind::INT32) {
			sljit_emit_op1(compiler, SLJIT_MOV_S32, SLJIT_R2, 0, SLJIT_R2, 0);
		}
		EmitSljitTypedExpressionTreeCastValue(compiler, node, SLJIT_R2, overflows);
		if (SljitTypedExpressionTreeIs(node, SljitTypedValueClass::DOUBLE)) {
			EmitSljitTypedExpressionTreeConvertToDouble(compiler, *node.left, SLJIT_R2);
		}
		return;
	case ExecutionExpressionIRKind::UNARY:
		if (node.unary_op == ExecutionExpressionUnaryOp::NEGATE) {
			EmitSljitTypedExpressionTreeNullableValueRegInternal(compiler, *node.left, spill_index, overflows, row,
			                                                     null_exits);
			EmitSljitTypedExpressionTreeNegate(compiler, node, SLJIT_R2, overflows);
			return;
		}
		break;
	case ExecutionExpressionIRKind::BINARY:
		if (!SljitTypedExpressionTreeComparisonSupported(node.binary_op)) {
			auto operands = EmitSljitTypedExpressionTreeNullableBinaryOperands(compiler, node, spill_index, overflows,
			                                                                   row, null_exits);
			EmitSljitTypedExpressionTreeFastBinaryOpReg(compiler, node, operands.left, operands.right, SLJIT_R2,
			                                            overflows, row.hoists);
			return;
		}
		break;
	case ExecutionExpressionIRKind::INTRINSIC:
		if (SljitTypedExpressionTreeReadsTable(node)) {
			EmitSljitTypedExpressionTreeNullableValueRegInternal(compiler, *node.children[0], spill_index, overflows,
			                                                     row, null_exits);
			EmitSljitLookupTableValue(compiler, *node.table, SLJIT_R2);
			return;
		}
		if (node.intrinsic == ExecutionExpressionIntrinsicKind::DATE_YEAR) {
			// NULL at a NULL date and at an infinite one
			EmitSljitTypedExpressionTreeNullableSourceChecks(compiler, node, row, null_exits);
			EmitSljitTypedExpressionTreeFastNullExitValueReg(compiler, node, spill_index, overflows, row.index_mode,
			                                                 row.hoists, null_exits);
			return;
		}
		EmitSljitTypedExpressionTreeNullableValueRegInternal(compiler, *node.children[0], spill_index, overflows, row,
		                                                     null_exits);
		EmitSljitTypedExpressionTreeIntegralCompression(compiler, node, SLJIT_R2);
		return;
	default:
		break;
	}
	// a boolean: its outcome as 1 or 0
	auto outcome = EmitSljitTypedExpressionTreeNullableBool(compiler, node, spill_index, overflows, row, false, true);
	null_exits.insert(null_exits.end(), outcome.null_jumps.begin(), outcome.null_jumps.end());
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R2, 0, SLJIT_IMM, 1);
	auto done = sljit_emit_jump(compiler, SLJIT_JUMP);
	SetSljitJumpLabels(outcome.false_jumps, sljit_emit_label(compiler));
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R2, 0, SLJIT_IMM, 0);
	sljit_set_label(done, sljit_emit_label(compiler));
}

//! The jumps for each outcome of a boolean, where the outcome `fallthrough` names may also run on past the emitted code
//! (its jumps are left for the caller). null_as_false: the consumer reads NULL as false (a filter, a CASE condition),
//! which AND and OR pass to their children unchanged; NOT does not, so its child keeps NULL apart
static SljitNullableBoolJumps
EmitSljitTypedExpressionTreeNullableBoolOutcomes(struct sljit_compiler *compiler, const ExecutionExpressionIR &node,
                                                 idx_t &spill_index, vector<SljitArithmeticOverflowSite> &overflows,
                                                 const SljitTreeRowAccess &row, bool null_as_false, bool fallthrough) {
	SljitNullableBoolJumps result;
	auto outcome_jumps = [&](bool outcome) -> vector<sljit_jump *> & {
		return outcome ? result.true_jumps : result.false_jumps;
	};
	auto jump_unless_fallthrough = [&](bool outcome) {
		if (outcome != fallthrough) {
			outcome_jumps(outcome).push_back(sljit_emit_jump(compiler, SLJIT_JUMP));
		}
	};
	if (SljitTypedExpressionTreeNullableIsStrict(node)) {
		D_ASSERT(SljitTypedExpressionTreeFastPathSupported(node));
		SljitStringMatch match;
		if (null_as_false && TryReadSljitStringMatch(node, match) &&
		    (SljitTypedExpressionTreeReadsStringMatchResults(node, row.hoists) ||
		     (match.HasValueAtNullRow() && !match.ReadsStringHeaderOnly()))) {
			EmitSljitTypedExpressionTreeStringMatchReg(compiler, node, row, true);
			outcome_jumps(!fallthrough)
			    .push_back(
			        sljit_emit_cmp(compiler, fallthrough ? SLJIT_EQUAL : SLJIT_NOT_EQUAL, SLJIT_R2, 0, SLJIT_IMM, 0));
			return result;
		}
		if (null_as_false && SljitTypedExpressionTreeEvaluatesAnyBits(node)) {
			// a NULL row's leftover value decides FALSE rightly, so only a row the node accepts tests its sources
			result.false_jumps = EmitSljitTypedExpressionTreeFastJumpsInternal(compiler, node, false, spill_index,
			                                                                   overflows, row.index_mode, row.hoists);
			EmitSljitTypedExpressionTreeNullableSourceChecks(compiler, node, row, result.null_jumps);
			jump_unless_fallthrough(true);
			return result;
		}
		EmitSljitTypedExpressionTreeNullableSourceChecks(compiler, node, row, result.null_jumps);
		outcome_jumps(!fallthrough) = EmitSljitTypedExpressionTreeFastJumpsInternal(
		    compiler, node, !fallthrough, spill_index, overflows, row.index_mode, row.hoists);
		return result;
	}
	if (SljitTypedExpressionTreeFastIsStringMatch(node)) {
		// one the strict path above leaves: an OR of matches (a conjunction), or a list with a NULL item, whose miss is
		// NULL
		EmitSljitTypedExpressionTreeNullableSourceChecks(compiler, node, row, result.null_jumps);
		EmitSljitTypedExpressionTreeStringMatchJumps(compiler, node, row.index_mode, row.hoists, result.true_jumps,
		                                             result.false_jumps, result.null_jumps);
		return result;
	}
	switch (node.kind) {
	case ExecutionExpressionIRKind::CONSTANT:
		D_ASSERT(node.constant.IsNull());
		result.null_jumps.push_back(sljit_emit_jump(compiler, SLJIT_JUMP));
		return result;
	case ExecutionExpressionIRKind::CONJUNCTION: {
		// a child's decisive outcome decides the conjunction: false for AND, true for OR. A NULL child leaves it NULL
		// unless a later child decides it, so a consumer that keeps NULL apart notes it in a spill slot
		const bool decisive = node.conjunction_op == ExecutionExpressionConjunctionOp::OR;
		const bool tracks_null = !null_as_false;
		sljit_sw saw_null_offset = 0;
		if (tracks_null) {
			saw_null_offset = NumericCast<sljit_sw>(spill_index++ * sizeof(sljit_sw));
			sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_SP), saw_null_offset, SLJIT_IMM, 0);
		}
		const auto last = node.children.size() - 1;
		for (idx_t child_idx = 0; child_idx <= last; child_idx++) {
			// an undecided child falls through to the next one; the last decides alone unless a NULL was seen
			const bool child_fallthrough = child_idx == last && !tracks_null ? fallthrough : !decisive;
			auto child = EmitSljitTypedExpressionTreeNullableBool(compiler, *node.children[child_idx], spill_index,
			                                                      overflows, row, null_as_false, child_fallthrough);
			result.true_jumps.insert(result.true_jumps.end(), child.true_jumps.begin(), child.true_jumps.end());
			result.false_jumps.insert(result.false_jumps.end(), child.false_jumps.begin(), child.false_jumps.end());
			if (!child.null_jumps.empty()) {
				D_ASSERT(tracks_null);
				auto undecided = sljit_emit_jump(compiler, SLJIT_JUMP);
				SetSljitJumpLabels(child.null_jumps, sljit_emit_label(compiler));
				sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_SP), saw_null_offset, SLJIT_IMM, 1);
				sljit_set_label(undecided, sljit_emit_label(compiler));
			}
		}
		if (tracks_null) {
			result.null_jumps.push_back(
			    sljit_emit_cmp(compiler, SLJIT_NOT_EQUAL, SLJIT_MEM1(SLJIT_SP), saw_null_offset, SLJIT_IMM, 0));
			jump_unless_fallthrough(!decisive);
		}
		return result;
	}
	case ExecutionExpressionIRKind::UNARY:
		if (node.unary_op == ExecutionExpressionUnaryOp::NOT) {
			auto child = EmitSljitTypedExpressionTreeNullableBool(compiler, *node.left, spill_index, overflows, row,
			                                                      false, !fallthrough);
			result.true_jumps = std::move(child.false_jumps);
			result.false_jumps = std::move(child.true_jumps);
			result.null_jumps = std::move(child.null_jumps);
			return result;
		}
		if (node.unary_op == ExecutionExpressionUnaryOp::IS_NULL ||
		    node.unary_op == ExecutionExpressionUnaryOp::IS_NOT_NULL) {
			const bool is_null = node.unary_op == ExecutionExpressionUnaryOp::IS_NULL;
			auto &on_null = outcome_jumps(is_null);
			if (node.left->kind == ExecutionExpressionIRKind::REFERENCE) {
				// a source's validity bit, also on rows a loop takes as valid: a source read only here keeps them
				// (CollectSljitTypedExpressionTreeValidityOnlySources)
				on_null.push_back(EmitJumpIfSljitTypedExpressionTreeFastSourceNull(compiler, node.left->ref_index,
				                                                                   row.index_mode, row.hoists));
			} else {
				EmitSljitTypedExpressionTreeNullableValueRegInternal(compiler, *node.left, spill_index, overflows, row,
				                                                     on_null);
			}
			jump_unless_fallthrough(!is_null);
			return result;
		}
		break;
	case ExecutionExpressionIRKind::BINARY:
		if (SljitTypedExpressionTreeComparisonSupported(node.binary_op)) {
			auto operands = EmitSljitTypedExpressionTreeNullableBinaryOperands(compiler, node, spill_index, overflows,
			                                                                   row, result.null_jumps);
			const auto condition =
			    SljitTypedExpressionTreeFastIsDoubleCompare(node)
			        ? EmitSljitTypedExpressionTreeFastDoubleCompareFlags(compiler, node, operands.left, operands.right,
			                                                             SLJIT_R2)
			        : EmitSljitTypedExpressionTreeFastCompareFlags(compiler, node, operands.left, operands.right);
			outcome_jumps(!fallthrough).push_back(EmitSljitConditionJump(compiler, condition, !fallthrough));
			return result;
		}
		break;
	default:
		break;
	}
	// a boolean value (a CASE, a COALESCE): its NULL leaves through the null jumps
	EmitSljitTypedExpressionTreeNullableValueRegInternal(compiler, node, spill_index, overflows, row,
	                                                     result.null_jumps);
	outcome_jumps(!fallthrough)
	    .push_back(sljit_emit_cmp(compiler, fallthrough ? SLJIT_EQUAL : SLJIT_NOT_EQUAL, SLJIT_R2, 0, SLJIT_IMM, 0));
	return result;
}

static SljitNullableBoolJumps
EmitSljitTypedExpressionTreeNullableBool(struct sljit_compiler *compiler, const ExecutionExpressionIR &node,
                                         idx_t &spill_index, vector<SljitArithmeticOverflowSite> &overflows,
                                         const SljitTreeRowAccess &row, bool null_as_false, bool fallthrough) {
	auto result = EmitSljitTypedExpressionTreeNullableBoolOutcomes(compiler, node, spill_index, overflows, row,
	                                                               null_as_false, fallthrough);
	if (null_as_false) {
		result.false_jumps.insert(result.false_jumps.end(), result.null_jumps.begin(), result.null_jumps.end());
		result.null_jumps.clear();
	}
	auto &continuing = fallthrough ? result.true_jumps : result.false_jumps;
	if (!continuing.empty()) {
		SetSljitJumpLabels(continuing, sljit_emit_label(compiler));
		continuing.clear();
	}
	return result;
}

void EmitSljitTypedExpressionTreeValueReg(struct sljit_compiler *compiler, const ExecutionExpressionIR &node,
                                          idx_t &spill_index, vector<SljitArithmeticOverflowSite> &overflows,
                                          const SljitTreeRowAccess &row, vector<sljit_jump *> &null_exits) {
	if (!row.nullable &&
	    (SljitTypedExpressionTreeFastPathSupported(node) || SljitTypedExpressionTreeFastNullExitSupported(node))) {
		EmitSljitTypedExpressionTreeFastNullExitValueReg(compiler, node, spill_index, overflows, row.index_mode,
		                                                 row.hoists, null_exits);
		return;
	}
	EmitSljitTypedExpressionTreeNullableValueRegInternal(compiler, node, spill_index, overflows, row, null_exits);
}

void EmitSljitTypedExpressionTreeHugeintReferenceRegs(struct sljit_compiler *compiler, idx_t source_index,
                                                      const SljitTreeRowAccess &row, vector<sljit_jump *> &null_exits) {
	if (row.nullable) {
		null_exits.push_back(
		    EmitJumpIfSljitTypedExpressionTreeFastSourceNull(compiler, source_index, row.index_mode, row.hoists));
	}
	sljit_s32 data_reg;
	sljit_s32 index_reg;
	EmitSljitTypedExpressionTreeFastSourceRow(compiler, source_index, row.index_mode, row.hoists, data_reg, index_reg);
	sljit_emit_op2(compiler, SLJIT_SHL, SLJIT_R1, 0, index_reg, 0, SLJIT_IMM, 4);
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R0, 0, data_reg, 0, SLJIT_R1, 0);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R2, 0, SLJIT_MEM1(SLJIT_R0), offsetof(hugeint_t, lower));
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R3, 0, SLJIT_MEM1(SLJIT_R0), offsetof(hugeint_t, upper));
}

vector<sljit_jump *> EmitSljitTypedExpressionTreeJumps(struct sljit_compiler *compiler,
                                                       const ExecutionExpressionIR &node, bool when, idx_t &spill_index,
                                                       vector<SljitArithmeticOverflowSite> &overflows,
                                                       const SljitTreeRowAccess &row) {
	if (!row.nullable && SljitTypedExpressionTreeFastPathSupported(node)) {
		return EmitSljitTypedExpressionTreeFastJumpsInternal(compiler, node, when, spill_index, overflows,
		                                                     row.index_mode, row.hoists);
	}
	auto outcome = EmitSljitTypedExpressionTreeNullableBool(compiler, node, spill_index, overflows, row, true, !when);
	return std::move(when ? outcome.true_jumps : outcome.false_jumps);
}

//! Whether every leaf runs at a NULL row: on the bits it holds or, a string match, on its string as empty
static bool SljitTypedExpressionTreeLeavesTakeNullRows(const ExecutionExpressionIR &predicate) {
	SljitStringMatch match;
	if (TryReadSljitStringMatch(predicate, match)) {
		return !match.list_has_null && match.HasValueAtNullRow();
	}
	if (predicate.kind != ExecutionExpressionIRKind::CONJUNCTION) {
		return SljitTypedExpressionTreeEvaluatesAnyBits(predicate);
	}
	for (auto &child : predicate.children) {
		if (!SljitTypedExpressionTreeLeavesTakeNullRows(*child)) {
			return false;
		}
	}
	return true;
}

bool SljitTypedExpressionTreeAcceptsWithoutBranch(const ExecutionExpressionIR &predicate) {
	return SljitTypedExpressionTreeNullDecidesFalse(predicate) &&
	       SljitTypedExpressionTreeFastPathSupported(predicate) &&
	       SljitTypedExpressionTreeLeavesTakeNullRows(predicate);
}

void EmitSljitTypedExpressionTreeAcceptReg(struct sljit_compiler *compiler,
                                           const vector<reference<const ExecutionExpressionIR>> &conjuncts,
                                           idx_t &spill_index, vector<SljitArithmeticOverflowSite> &overflows,
                                           const SljitTreeRowAccess &row) {
	const auto outcome_offset = NumericCast<sljit_sw>(spill_index++ * sizeof(sljit_sw));
	bool first = true;
	auto fold = [&](sljit_s32 op) {
		if (!first) {
			sljit_emit_op2(compiler, op, SLJIT_R2, 0, SLJIT_R2, 0, SLJIT_MEM1(SLJIT_SP), outcome_offset);
		}
		first = false;
	};
	auto keep = [&]() {
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_SP), outcome_offset, SLJIT_R2, 0);
	};
	// the leaves' sources, each tested once
	vector<idx_t> sources;
	vector<idx_t> matched_sources;
	for (idx_t conjunct_idx = 0; conjunct_idx < conjuncts.size(); conjunct_idx++) {
		auto &conjunct = conjuncts[conjunct_idx].get();
		if (!first) {
			keep();
		}
		SljitStringMatch match;
		if (conjunct_idx + 1 < conjuncts.size() &&
		    SljitTypedExpressionTreeIsStringRange(conjunct, conjuncts[conjunct_idx + 1])) {
			EmitSljitTypedExpressionTreeStringRangeReg(compiler, conjunct, conjuncts[++conjunct_idx], row);
		} else if (TryReadSljitStringMatch(conjunct, match)) {
			// a NULL row's outcome is 0, which its dictionary's results hold already. The first match of a column
			// decides it for the conjuncts: the others that read the string_t alone run on whatever bits it holds
			auto match_row = row;
			const bool matched =
			    std::find(matched_sources.begin(), matched_sources.end(), match.source_index) != matched_sources.end();
			match_row.nullable = row.nullable && !(matched && match.ReadsStringHeaderOnly());
			matched_sources.push_back(match.source_index);
			EmitSljitTypedExpressionTreeStringMatchReg(compiler, conjunct, match_row, true);
		} else if (conjunct.kind != ExecutionExpressionIRKind::CONJUNCTION) {
			EmitSljitTypedExpressionTreeFastValueRegInternal(compiler, conjunct, spill_index, overflows, row.index_mode,
			                                                 row.hoists);
			CollectSljitTypedExpressionTreeReferences(conjunct, sources);
		} else if (conjunct.conjunction_op == ExecutionExpressionConjunctionOp::AND) {
			vector<reference<const ExecutionExpressionIR>> children;
			for (auto &child : conjunct.children) {
				children.push_back(*child);
			}
			EmitSljitTypedExpressionTreeAcceptReg(compiler, children, spill_index, overflows, row);
		} else {
			const auto any_offset = NumericCast<sljit_sw>(spill_index++ * sizeof(sljit_sw));
			for (idx_t child_idx = 0; child_idx < conjunct.children.size(); child_idx++) {
				EmitSljitTypedExpressionTreeAcceptReg(compiler, {*conjunct.children[child_idx]}, spill_index, overflows,
				                                      row);
				if (child_idx > 0) {
					sljit_emit_op2(compiler, SLJIT_OR, SLJIT_R2, 0, SLJIT_R2, 0, SLJIT_MEM1(SLJIT_SP), any_offset);
				}
				if (child_idx + 1 < conjunct.children.size()) {
					sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_SP), any_offset, SLJIT_R2, 0);
				}
			}
		}
		fold(SLJIT_AND);
	}
	if (!row.nullable) {
		return;
	}
	for (auto source_index : sources) {
		EmitSljitTypedExpressionTreeAndSourceValidBit(compiler, source_index, row.index_mode, row.hoists);
	}
}

bool SljitTypedExpressionTreeFoldsConjunction(const ExecutionExpressionIR &node) {
	return node.kind == ExecutionExpressionIRKind::CONJUNCTION && node.children.size() > 1 &&
	       !SljitTypedExpressionTreeFastIsStringMatch(node) && SljitTypedExpressionTreeFastPathSupported(node) &&
	       SljitTypedExpressionTreeConjunctionFolds(node);
}

vector<sljit_jump *> EmitSljitTypedExpressionTreeFoldedJumps(struct sljit_compiler *compiler,
                                                             const ExecutionExpressionIR &node, bool when,
                                                             idx_t &spill_index,
                                                             vector<SljitArithmeticOverflowSite> &overflows,
                                                             const SljitTreeRowAccess &row) {
	if (!SljitTypedExpressionTreeFoldsConjunction(node) ||
	    (row.nullable && !SljitTypedExpressionTreeAcceptsWithoutBranch(node))) {
		return EmitSljitTypedExpressionTreeJumps(compiler, node, when, spill_index, overflows, row);
	}
	if (row.nullable) {
		EmitSljitTypedExpressionTreeAcceptReg(compiler, {node}, spill_index, overflows, row);
	} else {
		EmitSljitTypedExpressionTreeFastConjunctionReg(compiler, node, spill_index, overflows, row.index_mode,
		                                               row.hoists);
	}
	return {sljit_emit_cmp(compiler, when ? SLJIT_NOT_EQUAL : SLJIT_EQUAL, SLJIT_R2, 0, SLJIT_IMM, 0)};
}

void EmitSljitTypedExpressionTreeFastGuardReg(struct sljit_compiler *compiler, const ExecutionExpressionIR &node,
                                              idx_t &spill_index, vector<SljitArithmeticOverflowSite> &overflows,
                                              SljitTypedExpressionTreeFastIndexMode index_mode,
                                              const vector<SljitTypedExpressionTreeLoopHoist> *data_hoists) {
	D_ASSERT(SljitTypedExpressionTreeIsFastGuardedValue(node));
	EmitSljitTypedExpressionTreeFastValueRegInternal(compiler, *node.children[0], spill_index, overflows, index_mode,
	                                                 data_hoists);
}

void EmitSljitTypedExpressionTreeFastGuardedValueReg(struct sljit_compiler *compiler, const ExecutionExpressionIR &node,
                                                     idx_t &spill_index, vector<SljitArithmeticOverflowSite> &overflows,
                                                     SljitTypedExpressionTreeFastIndexMode index_mode,
                                                     const vector<SljitTypedExpressionTreeLoopHoist> *data_hoists) {
	D_ASSERT(SljitTypedExpressionTreeIsFastGuardedValue(node));
	EmitSljitTypedExpressionTreeFastValueRegInternal(compiler, *node.children[1], spill_index, overflows, index_mode,
	                                                 data_hoists);
}

} // namespace duckdb
