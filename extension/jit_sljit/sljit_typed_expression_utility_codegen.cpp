//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_typed_expression_utility_codegen.cpp
//
//
//===----------------------------------------------------------------------===//

#include "sljit_region_runtime_source.hpp"
#include "sljit_codegen_internal.hpp"
#include "sljit_kernel_frame.hpp"
#include "sljit_typed_expression_plan.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/helper.hpp"
#include "duckdb/common/types/cast_helpers.hpp"
#include "duckdb/common/types/date.hpp"
#include "duckdb/common/types/decimal.hpp"
#include "duckdb/common/types/hugeint.hpp"

#include <algorithm>
#include <array>
#include <cstring>

namespace duckdb {

//! A double's bits, as the trees hold a DOUBLE value or a floating-point comparison's constant
static int64_t SljitDoubleBits(double value) {
	int64_t bits;
	memcpy(&bits, &value, sizeof(bits));
	return bits;
}

int64_t SljitTypedExpressionTreeConstantValue(const ExecutionExpressionIR &node) {
	if (node.constant.IsNull()) {
		return 0;
	}
	const auto value = SljitTypedExpressionTreeValue(node);
	switch (value.value_class) {
	case SljitTypedValueClass::BOOLEAN:
		return node.constant.GetValueUnsafe<bool>() ? 1 : 0;
	case SljitTypedValueClass::DOUBLE:
		return SljitDoubleBits(node.constant.GetValueUnsafe<double>());
	default:
		break;
	}
	if (SljitTypedExpressionTreeIsNarrowDecimal128Node(node)) {
		// The narrow-DECIMAL128 plan proved |value| <= INT64_MAX, so the hugeint payload narrows exactly.
		int64_t narrow;
		if (!Hugeint::TryCast<int64_t>(node.constant.GetValueUnsafe<hugeint_t>(), narrow)) {
			throw InternalException("SLJIT narrow DECIMAL128 constant does not fit INT64");
		}
		return narrow;
	}
	switch (value.kind) {
	case SljitNativeIntegerKind::INT8:
		return node.constant.GetValueUnsafe<int8_t>();
	case SljitNativeIntegerKind::UINT8:
		return node.constant.GetValueUnsafe<uint8_t>();
	case SljitNativeIntegerKind::INT16:
		return node.constant.GetValueUnsafe<int16_t>();
	case SljitNativeIntegerKind::UINT16:
		return node.constant.GetValueUnsafe<uint16_t>();
	case SljitNativeIntegerKind::UINT32:
		return node.constant.GetValueUnsafe<uint32_t>();
	case SljitNativeIntegerKind::UINT64:
		// the register holds the value's bits
		return static_cast<int64_t>(node.constant.GetValueUnsafe<uint64_t>());
	case SljitNativeIntegerKind::INT32:
		return node.constant.GetValueUnsafe<int32_t>();
	default:
		return node.constant.GetValueUnsafe<int64_t>();
	}
}

SljitIntegerOverflowChecks SljitTypedExpressionTreeOverflowChecks(const ExecutionExpressionIR &node) {
	SljitIntegerOverflowChecks checks;
	if (node.kind == ExecutionExpressionIRKind::UNARY) {
		D_ASSERT(node.unary_op == ExecutionExpressionUnaryOp::NEGATE);
		// a DECIMAL's range is symmetric, so only an integer's minimum has no negation
		checks.overflow =
		    node.arithmetic_overflow_check && !SljitTypedExpressionTreeIs(node, SljitTypedValueClass::DECIMAL);
		checks.negation = true;
		return checks;
	}
	if (!node.arithmetic_overflow_check) {
		return checks;
	}
	checks.overflow = true;
	if (SljitTypedExpressionTreeValue(node).kind == SljitNativeIntegerKind::DECIMAL64) {
		checks.range = true;
		if (!TryGetSljitTypedExpressionTreeDecimal64Range(node.return_type, checks.result_min, checks.result_max)) {
			throw InternalException("SLJIT typed expression-tree binary node missing decimal64 result range");
		}
	} else if (SljitTypedExpressionTreeIsDateShift(node)) {
		// a shifted date is finite: DuckDB rejects one that reaches either infinity
		checks.range = true;
		checks.result_min = date_t::ninfinity().days + 1;
		checks.result_max = date_t::infinity().days - 1;
	}
	return checks;
}

void EmitSljitTypedExpressionTreeIntegralCompression(struct sljit_compiler *compiler, const ExecutionExpressionIR &node,
                                                     sljit_s32 value_reg) {
	SljitTypedExpressionTreeIntegralCompression compression;
	if (!TryGetSljitTypedExpressionTreeIntegralCompression(node, compression)) {
		throw InternalException("SLJIT typed expression-tree node is no integral compression");
	}
	// a 32-bit value's register is sign-extended first, as a cast's source is
	if (SljitTypedExpressionTreeValue(*node.children[0]).kind == SljitNativeIntegerKind::INT32) {
		sljit_emit_op1(compiler, SLJIT_MOV_S32, value_reg, 0, value_reg, 0);
	}
	sljit_emit_op2(compiler, compression.compress ? SLJIT_SUB : SLJIT_ADD, value_reg, 0, value_reg, 0, SLJIT_IMM,
	               static_cast<sljit_sw>(compression.minimum));
}

void EmitSljitTypedExpressionTreeConvertToDouble(struct sljit_compiler *compiler, const ExecutionExpressionIR &source,
                                                 sljit_s32 value_reg) {
	sljit_emit_fop1(compiler, SLJIT_CONV_F64_FROM_SW, SLJIT_FR0, 0, value_reg, 0);
	if (SljitTypedExpressionTreeValue(source).kind == SljitNativeIntegerKind::DECIMAL64) {
		const auto scale = DecimalType::GetScale(source.return_type);
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R1, 0, SLJIT_IMM,
		               static_cast<sljit_sw>(SljitDoubleBits(NumericHelper::DOUBLE_POWERS_OF_TEN[scale])));
		sljit_emit_fcopy(compiler, SLJIT_COPY_TO_F64, SLJIT_FR1, SLJIT_R1);
		sljit_emit_fop2(compiler, SLJIT_DIV_F64, SLJIT_FR0, 0, SLJIT_FR0, 0, SLJIT_FR1, 0);
	}
	sljit_emit_fcopy(compiler, SLJIT_COPY_FROM_F64, SLJIT_FR0, value_reg);
}

void EmitSljitTypedExpressionTreeDoubleBinary(struct sljit_compiler *compiler, ExecutionExpressionBinaryOp op,
                                              sljit_s32 target_reg, sljit_s32 left_reg, sljit_s32 right_reg) {
	sljit_s32 fop;
	switch (op) {
	case ExecutionExpressionBinaryOp::ADD:
		fop = SLJIT_ADD_F64;
		break;
	case ExecutionExpressionBinaryOp::SUBTRACT:
		fop = SLJIT_SUB_F64;
		break;
	case ExecutionExpressionBinaryOp::MULTIPLY:
		fop = SLJIT_MUL_F64;
		break;
	case ExecutionExpressionBinaryOp::DIVIDE:
		fop = SLJIT_DIV_F64;
		break;
	default:
		throw InternalException("Unsupported SLJIT typed expression-tree DOUBLE operator");
	}
	sljit_emit_fcopy(compiler, SLJIT_COPY_TO_F64, SLJIT_FR0, left_reg);
	sljit_emit_fcopy(compiler, SLJIT_COPY_TO_F64, SLJIT_FR1, right_reg);
	sljit_emit_fop2(compiler, fop, SLJIT_FR0, 0, SLJIT_FR0, 0, SLJIT_FR1, 0);
	sljit_emit_fcopy(compiler, SLJIT_COPY_FROM_F64, SLJIT_FR0, target_reg);
}

void EmitSljitTypedExpressionTreeCastValue(struct sljit_compiler *compiler, const ExecutionExpressionIR &node,
                                           sljit_s32 value_reg, vector<SljitArithmeticOverflowSite> &overflows) {
	SljitTypedExpressionTreeDecimalCast cast;
	if (!TryGetSljitTypedExpressionTreeDecimalCast(node, cast) &&
	    !TryGetSljitTypedExpressionTreeCastCheck(node, cast.check)) {
		return;
	}
	auto &check = cast.check;
	if (check.Checks()) {
		SljitArithmeticOverflowSite site;
		site.cast = true;
		site.cast_error_binding = node.cast_error_binding;
		site.left_reg = value_reg;
		site.right_reg = value_reg;
		if (check.check_min) {
			site.jumps.push_back(
			    sljit_emit_cmp(compiler, SLJIT_SIG_LESS, value_reg, 0, SLJIT_IMM, NumericCast<sljit_sw>(check.min)));
		}
		if (check.check_max) {
			site.jumps.push_back(
			    sljit_emit_cmp(compiler, SLJIT_SIG_GREATER, value_reg, 0, SLJIT_IMM, NumericCast<sljit_sw>(check.max)));
		}
		overflows.push_back(std::move(site));
	}
	// the check bounds the value below 10^18 / factor, so the product cannot overflow
	if (cast.factor != 1) {
		sljit_emit_op2(compiler, SLJIT_MUL, value_reg, 0, value_reg, 0, SLJIT_IMM, NumericCast<sljit_sw>(cast.factor));
	}
}

void EmitSljitTypedExpressionTreeNegate(struct sljit_compiler *compiler, const ExecutionExpressionIR &node,
                                        sljit_s32 value_reg, vector<SljitArithmeticOverflowSite> &overflows) {
	if (SljitTypedExpressionTreeIs(node, SljitTypedValueClass::DOUBLE)) {
		sljit_emit_op2(compiler, SLJIT_XOR, value_reg, 0, value_reg, 0, SLJIT_IMM,
		               static_cast<sljit_sw>(NumericLimits<int64_t>::Minimum()));
		return;
	}
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R1, 0, SLJIT_IMM, 0);
	EmitSljitCheckedIntegerBinaryOp(compiler, SljitTypedExpressionTreeIntegerKind(node),
	                                SljitNativeIntegerBinaryOp::SUBTRACT, value_reg, SLJIT_R1, value_reg,
	                                SljitTypedExpressionTreeOverflowChecks(node), overflows);
}

bool TryGetSljitTypedExpressionTreeSourceDataHoist(const vector<SljitTypedExpressionTreeLoopHoist> *data_hoists,
                                                   idx_t source_index, sljit_s32 &data_reg) {
	if (!data_hoists) {
		return false;
	}
	for (auto &hoist : *data_hoists) {
		if (hoist.source_index == source_index) {
			data_reg = hoist.location.operand;
			return true;
		}
	}
	return false;
}

SljitOperand SljitTypedExpressionTreeConstantOperand(const vector<SljitTypedExpressionTreeLoopHoist> *hoists,
                                                     int64_t value) {
	if (hoists) {
		for (auto &hoist : *hoists) {
			if (hoist.IsConstant() && hoist.constant == value) {
				return hoist.location;
			}
		}
	}
	return SljitOperand::Immediate(value);
}

bool SljitTypedExpressionTreeIsRemainderTest(const ExecutionExpressionIR &node) {
	if (node.kind != ExecutionExpressionIRKind::BINARY ||
	    (node.binary_op != ExecutionExpressionBinaryOp::COMPARE_EQUAL &&
	     node.binary_op != ExecutionExpressionBinaryOp::COMPARE_NOTEQUAL) ||
	    !node.left || !node.right) {
		return false;
	}
	auto &modulo = *node.left;
	if (modulo.binary_op != ExecutionExpressionBinaryOp::MODULO ||
	    !SljitTypedExpressionTreeConstantDivisorReductionSupported(modulo) ||
	    node.right->kind != ExecutionExpressionIRKind::CONSTANT || node.right->constant.IsNull()) {
		return false;
	}
	const auto remainder = SljitTypedExpressionTreeConstantValue(*node.right);
	return remainder >= 0 && remainder < SljitTypedExpressionTreeConstantValue(*modulo.right);
}

static void AddSljitTypedExpressionTreeConstantHoist(int64_t value, vector<SljitTypedExpressionTreeLoopHoist> &hoists,
                                                     sljit_sw &local_size) {
	if (value >= 0 && value <= NumericLimits<uint16_t>::Maximum()) {
		// an immediate costs an instruction, as a load does
		return;
	}
	for (auto &hoist : hoists) {
		if (hoist.IsConstant() && hoist.constant == value) {
			return;
		}
	}
	SljitTypedExpressionTreeLoopHoist hoist;
	hoist.constant = value;
	hoist.location = SljitOperand::Stack(local_size);
	local_size += NumericCast<sljit_sw>(sizeof(sljit_sw));
	hoists.push_back(hoist);
}

static void CollectSljitTypedExpressionTreeConstantHoists(const ExecutionExpressionIR &node,
                                                          vector<SljitTypedExpressionTreeLoopHoist> &hoists,
                                                          sljit_sw &local_size) {
	SljitTypedExpressionTreeFloatCompare float_compare;
	if (TryReadSljitTypedExpressionTreeFloatCompareConstant(node, float_compare)) {
		if (float_compare.right_source_index == DConstants::INVALID_INDEX) {
			AddSljitTypedExpressionTreeConstantHoist(SljitDoubleBits(float_compare.constant), hoists, local_size);
		}
		return;
	}
	SljitTypedExpressionTreeInt128Compare int128_compare;
	if (TryReadSljitTypedExpressionTreeInt128Compare(node, int128_compare)) {
		if (int128_compare.right_source_index == DConstants::INVALID_INDEX) {
			if (!int128_compare.lower_words_decide) {
				AddSljitTypedExpressionTreeConstantHoist(int128_compare.ConstantUpper(), hoists, local_size);
			}
			AddSljitTypedExpressionTreeConstantHoist(int128_compare.ConstantLower(), hoists, local_size);
		}
		return;
	}
	SljitStringMatch match;
	if (TryReadSljitStringMatch(node, match)) {
		for (auto word : match.RowTestWords()) {
			AddSljitTypedExpressionTreeConstantHoist(word, hoists, local_size);
		}
		return;
	}
	if (SljitTypedExpressionTreeIsRemainderTest(node)) {
		auto constants = ComputeSljitRemainderTestConstants(SljitTypedExpressionTreeConstantValue(*node.left->right));
		AddSljitTypedExpressionTreeConstantHoist(constants.inverse, hoists, local_size);
		AddSljitTypedExpressionTreeConstantHoist(constants.limit, hoists, local_size);
	}
	if (SljitTypedExpressionTreeConstantDivisorReductionSupported(node)) {
		AddSljitTypedExpressionTreeConstantHoist(
		    SljitSignedDivisionMultiplier(SljitTypedExpressionTreeConstantValue(*node.right)), hoists, local_size);
	}
	for (auto child : {node.left.get(), node.right.get(), node.else_node.get()}) {
		if (child) {
			CollectSljitTypedExpressionTreeConstantHoists(*child, hoists, local_size);
		}
	}
	for (auto &child : node.children) {
		if (child) {
			CollectSljitTypedExpressionTreeConstantHoists(*child, hoists, local_size);
		}
	}
}

void EmitLoadSljitTypedExpressionTreeFloatValue(struct sljit_compiler *compiler,
                                                const SljitTypedExpressionTreeFloatCompare &compare, sljit_s32 data_reg,
                                                sljit_s32 index_reg) {
	if (compare.single_precision) {
		sljit_emit_fop1(compiler, SLJIT_MOV_F32, SLJIT_FR0, 0, SLJIT_MEM2(data_reg, index_reg), 2);
		sljit_emit_fop1(compiler, SLJIT_CONV_F64_FROM_F32, SLJIT_FR0, 0, SLJIT_FR0, 0);
		return;
	}
	sljit_emit_fop1(compiler, SLJIT_MOV_F64, SLJIT_FR0, 0, SLJIT_MEM2(data_reg, index_reg), 3);
}

sljit_s32 EmitSljitTypedExpressionTreeFloatCompareFlags(struct sljit_compiler *compiler,
                                                        const SljitTypedExpressionTreeFloatCompare &compare,
                                                        const vector<SljitTypedExpressionTreeLoopHoist> *hoists) {
	const auto condition = NativeDoubleCompareAgainstNumberJumpType(compare.op);
	auto constant = SljitTypedExpressionTreeConstantOperand(hoists, SljitDoubleBits(compare.constant));
	if (constant.operand == SLJIT_IMM) {
		sljit_emit_fset64(compiler, SLJIT_FR1, compare.constant);
		constant = SljitOperand::Register(SLJIT_FR1);
	} else if (!(constant.operand & SLJIT_MEM)) {
		// a constant held in a general register
		sljit_emit_fcopy(compiler, SLJIT_COPY_TO_F64, SLJIT_FR1, constant.operand);
		constant = SljitOperand::Register(SLJIT_FR1);
	}
	sljit_emit_fop1(compiler, SLJIT_CMP_F64 | SljitCompareConditionSetFlags(condition), SLJIT_FR0, 0, constant.operand,
	                constant.operand_w);
	return condition;
}

void AppendSljitTypedExpressionTreeConstantHoists(const vector<reference<const ExecutionExpressionIR>> &expressions,
                                                  vector<SljitTypedExpressionTreeLoopHoist> &hoists,
                                                  sljit_sw &local_size) {
	for (auto &expression : expressions) {
		CollectSljitTypedExpressionTreeConstantHoists(expression.get(), hoists, local_size);
	}
}

//! A string match whose result a dictionary entry holds: one without a NULL list item, which a miss would make NULL
static bool SljitTypedExpressionTreeTabulatesStringMatch(const ExecutionExpressionIR &node, SljitStringMatch &match) {
	return TryReadSljitStringMatchShape(node, match) && !match.list_has_null;
}

static void CollectSljitTypedExpressionTreeStringMatches(const ExecutionExpressionIR &node,
                                                         vector<reference<const ExecutionExpressionIR>> &result) {
	SljitStringMatch match;
	if (SljitTypedExpressionTreeTabulatesStringMatch(node, match)) {
		result.push_back(node);
		return;
	}
	for (auto child : {node.left.get(), node.right.get(), node.else_node.get()}) {
		if (child) {
			CollectSljitTypedExpressionTreeStringMatches(*child, result);
		}
	}
	for (auto &child : node.children) {
		if (child) {
			CollectSljitTypedExpressionTreeStringMatches(*child, result);
		}
	}
}

vector<reference<const ExecutionExpressionIR>>
CollectSljitTypedExpressionTreeStringMatches(const vector<reference<const ExecutionExpressionIR>> &expressions) {
	vector<reference<const ExecutionExpressionIR>> result;
	for (auto &expression : expressions) {
		CollectSljitTypedExpressionTreeStringMatches(expression.get(), result);
	}
	return result;
}

//! Splits the sources a node reads into those it reads at a string match its dictionary results decide, whose NULL
//! result decides as FALSE would, and the rest. A filter decides NULL as FALSE, and so does a CASE condition; AND and
//! OR pass that on to their children.
static void CollectSljitTypedExpressionTreeStringMatchReads(const ExecutionExpressionIR &node, bool null_decides_false,
                                                            vector<idx_t> &compared, vector<idx_t> &other) {
	SljitStringMatch match;
	if (null_decides_false && SljitTypedExpressionTreeTabulatesStringMatch(node, match)) {
		compared.push_back(match.source_index);
		return;
	}
	if (node.kind == ExecutionExpressionIRKind::REFERENCE) {
		other.push_back(node.ref_index);
		return;
	}
	const bool children_decide_false = node.kind == ExecutionExpressionIRKind::CONJUNCTION && null_decides_false;
	for (idx_t child_idx = 0; child_idx < node.children.size(); child_idx++) {
		// the even children of a CASE are its conditions
		const bool condition = node.kind == ExecutionExpressionIRKind::CASE && child_idx % 2 == 0;
		CollectSljitTypedExpressionTreeStringMatchReads(*node.children[child_idx], children_decide_false || condition,
		                                                compared, other);
	}
	for (auto child : {node.left.get(), node.right.get(), node.else_node.get()}) {
		if (child) {
			CollectSljitTypedExpressionTreeStringMatchReads(*child, false, compared, other);
		}
	}
}

vector<idx_t>
CollectSljitTypedExpressionTreeStringMatchOnlySources(const ExecutionExpressionIR *predicate,
                                                      const vector<reference<const ExecutionExpressionIR>> &payloads) {
	vector<idx_t> compared;
	vector<idx_t> other;
	if (predicate) {
		CollectSljitTypedExpressionTreeStringMatchReads(*predicate, true, compared, other);
	}
	for (auto &payload : payloads) {
		CollectSljitTypedExpressionTreeStringMatchReads(payload.get(), false, compared, other);
	}
	vector<idx_t> result;
	for (auto source_index : compared) {
		if (std::find(other.begin(), other.end(), source_index) == other.end() &&
		    std::find(result.begin(), result.end(), source_index) == result.end()) {
			result.push_back(source_index);
		}
	}
	return result;
}

// The identity stands for the selection of a source without one. A selected row loop reads it at a logical row, which
// indexes the chunk: logical rows that index past a vector (a dictionary selection the ungrouped runtime hands over as
// the logical rows) come only with sources that have no selections, and those batches run the logical loops
// (SljitRowShape::LOGICAL_VALID, LOGICAL_NULLABLE), which read the logical row itself
void EmitSljitLogicalSelectionHoist(struct sljit_compiler *compiler, const SljitOperand &location) {
	sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
	               offsetof(SljitNativeVectorInput, execute_sel));
	auto has_execute_selection = sljit_emit_cmp(compiler, SLJIT_NOT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0);
	sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_IMM, reinterpret_cast<sljit_sw>(SljitIdentitySelection()));
	sljit_set_label(has_execute_selection, sljit_emit_label(compiler));
	sljit_emit_op1(compiler, SLJIT_MOV_P, location.operand, location.operand_w, SLJIT_R0, 0);
}

void EmitLoadSljitHoistedLogicalIndex(struct sljit_compiler *compiler, const SljitOperand &location) {
	const auto selection = SljitKernelFrameRegister(compiler, location, SLJIT_R0);
	sljit_emit_op1(compiler, SLJIT_MOV_U32, SLJIT_S3, 0, SLJIT_MEM2(selection, SLJIT_S1), 2);
}

void AppendSljitTypedExpressionTreeSelectionHoists(const vector<idx_t> &sources,
                                                   vector<SljitTypedExpressionTreeLoopHoist> &hoists,
                                                   sljit_sw &local_size) {
	for (auto source_index : sources) {
		SljitTypedExpressionTreeLoopHoist hoist;
		hoist.selection_source = source_index;
		hoist.location = SljitOperand::Stack(local_size);
		local_size += NumericCast<sljit_sw>(sizeof(sljit_sw));
		hoists.push_back(hoist);
	}
}

void AppendSljitTypedExpressionTreeStringMatchHoists(const vector<reference<const ExecutionExpressionIR>> &expressions,
                                                     vector<SljitTypedExpressionTreeLoopHoist> &hoists,
                                                     sljit_sw &local_size) {
	auto compares = CollectSljitTypedExpressionTreeStringMatches(expressions);
	for (idx_t compare_idx = 0; compare_idx < compares.size(); compare_idx++) {
		SljitTypedExpressionTreeLoopHoist hoist;
		hoist.string_match = &compares[compare_idx].get();
		hoist.string_match_index = compare_idx;
		hoist.location = SljitOperand::Stack(local_size);
		local_size += NumericCast<sljit_sw>(sizeof(sljit_sw));
		hoists.push_back(hoist);
	}
}

const SljitTypedExpressionTreeLoopHoist *
FindSljitTypedExpressionTreeStringMatchHoist(const vector<SljitTypedExpressionTreeLoopHoist> *hoists,
                                             const ExecutionExpressionIR &node) {
	if (!hoists) {
		return nullptr;
	}
	for (auto &hoist : *hoists) {
		if (hoist.string_match == &node) {
			return &hoist;
		}
	}
	return nullptr;
}

void EmitSljitTypedExpressionTreeConstantHoists(struct sljit_compiler *compiler,
                                                const vector<SljitTypedExpressionTreeLoopHoist> &hoists) {
	vector<reference<const SljitTypedExpressionTreeLoopHoist>> string_matches;
	for (auto &hoist : hoists) {
		if (hoist.selection_source != DConstants::INVALID_INDEX) {
			// as EmitLoadSljitExpressionTreeSourceIndex resolves it: the source's own selection, else the common one,
			// else the identity
			sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R1, 0, SLJIT_IMM,
			               reinterpret_cast<sljit_sw>(SljitIdentitySelection()));
			sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_S4, 0);
			auto no_selection_array = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0);
			sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_R0),
			               SljitPointerArrayOffset(hoist.selection_source));
			auto own_selection = sljit_emit_cmp(compiler, SLJIT_NOT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0);
			sljit_set_label(no_selection_array, sljit_emit_label(compiler));
			sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
			               offsetof(SljitNativeVectorInput, source_common_sel));
			auto no_common_selection = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0);
			sljit_set_label(own_selection, sljit_emit_label(compiler));
			sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R1, 0, SLJIT_R0, 0);
			sljit_set_label(no_common_selection, sljit_emit_label(compiler));
			sljit_emit_op1(compiler, SLJIT_MOV_P, hoist.location.operand, hoist.location.operand_w, SLJIT_R1, 0);
		} else if (hoist.string_match) {
			string_matches.push_back(hoist);
		} else if (hoist.source_index == DConstants::INVALID_INDEX) {
			sljit_emit_op1(compiler, SLJIT_MOV, hoist.location.operand, hoist.location.operand_w, SLJIT_IMM,
			               NumericCast<sljit_sw>(hoist.constant));
		}
	}
	if (string_matches.empty()) {
		return;
	}
	// a batch without results for a match (its source is no small dictionary) matches its rows
	sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
	               offsetof(SljitNativeVectorInput, string_matches));
	for (auto &hoist_ref : string_matches) {
		auto &hoist = hoist_ref.get();
		sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R1, 0, SLJIT_IMM, 0);
		auto no_matches = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0);
		sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R1, 0, SLJIT_MEM1(SLJIT_R0),
		               SljitPointerArrayOffset(hoist.string_match_index));
		sljit_set_label(no_matches, sljit_emit_label(compiler));
		sljit_emit_op1(compiler, SLJIT_MOV_P, hoist.location.operand, hoist.location.operand_w, SLJIT_R1, 0);
	}
}

void EmitLoadSljitTypedExpressionTreeFastSourceIndex(struct sljit_compiler *compiler, idx_t source_index,
                                                     sljit_s32 target, SljitTypedExpressionTreeFastIndexMode index_mode,
                                                     const vector<SljitTypedExpressionTreeLoopHoist> *hoists) {
	if (index_mode == SljitTypedExpressionTreeFastIndexMode::FLAT) {
		sljit_emit_op1(compiler, SLJIT_MOV, target, 0, SLJIT_S1, 0);
		return;
	}
	if (index_mode == SljitTypedExpressionTreeFastIndexMode::LOGICAL) {
		sljit_emit_op1(compiler, SLJIT_MOV, target, 0, SLJIT_S3, 0);
		return;
	}
	if (hoists) {
		for (auto &hoist : *hoists) {
			if (hoist.selection_source == source_index) {
				const auto selection = SljitKernelFrameRegister(compiler, hoist.location, target);
				sljit_emit_op1(compiler, SLJIT_MOV_U32, target, 0, SLJIT_MEM2(selection, SLJIT_S3), 2);
				return;
			}
		}
	}
	EmitLoadSljitExpressionTreeSourceIndex(compiler, source_index, target);
}

sljit_jump *EmitJumpIfSljitTypedExpressionTreeFastSourceNull(struct sljit_compiler *compiler, idx_t source_index,
                                                             SljitTypedExpressionTreeFastIndexMode index_mode,
                                                             const vector<SljitTypedExpressionTreeLoopHoist> *hoists) {
	// the index first: resolving a selection without a hoist clobbers R0
	EmitLoadSljitTypedExpressionTreeFastSourceIndex(compiler, source_index, SLJIT_R1, index_mode, hoists);
	EmitLoadSljitNativeSourceValidity(compiler, source_index, SLJIT_R0);
	auto source_all_valid = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0);
	auto source_is_null = EmitJumpIfSljitValidityBitClear(compiler, SLJIT_R0, SLJIT_R1, SLJIT_R2);
	sljit_set_label(source_all_valid, sljit_emit_label(compiler));
	return source_is_null;
}

void EmitSljitTypedExpressionTreeFastSourceValidBit(struct sljit_compiler *compiler, idx_t source_index,
                                                    SljitTypedExpressionTreeFastIndexMode index_mode,
                                                    const vector<SljitTypedExpressionTreeLoopHoist> *hoists) {
	// the index first: resolving a selection without a hoist clobbers R0. The validity array comes from the input, as a
	// fast loop may hold a source data pointer in the layout's optional invariant register
	EmitLoadSljitTypedExpressionTreeFastSourceIndex(compiler, source_index, SLJIT_R1, index_mode, hoists);
	sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
	               offsetof(SljitNativeVectorInput, source_validity_array));
	sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_R0),
	               NumericCast<sljit_sw>(source_index * sizeof(const validity_t *)));
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R2, 0, SLJIT_IMM, 1);
	auto source_all_valid = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0);
	sljit_emit_op2(compiler, SLJIT_LSHR, SLJIT_R2, 0, SLJIT_R1, 0, SLJIT_IMM, 6);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R2, 0, SLJIT_MEM2(SLJIT_R0, SLJIT_R2), 3);
	sljit_emit_op2(compiler, SLJIT_MLSHR, SLJIT_R2, 0, SLJIT_R2, 0, SLJIT_R1, 0);
	sljit_emit_op2(compiler, SLJIT_AND, SLJIT_R2, 0, SLJIT_R2, 0, SLJIT_IMM, 1);
	sljit_set_label(source_all_valid, sljit_emit_label(compiler));
}

void EmitSljitTypedExpressionTreeAndSourceValidBit(struct sljit_compiler *compiler, idx_t source_index,
                                                   SljitTypedExpressionTreeFastIndexMode index_mode,
                                                   const vector<SljitTypedExpressionTreeLoopHoist> *hoists) {
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R3, 0, SLJIT_R2, 0);
	EmitSljitTypedExpressionTreeFastSourceValidBit(compiler, source_index, index_mode, hoists);
	sljit_emit_op2(compiler, SLJIT_AND, SLJIT_R2, 0, SLJIT_R2, 0, SLJIT_R3, 0);
}

static void CollectSljitTypedExpressionTreeValidityReads(const ExecutionExpressionIR &node, vector<idx_t> &validity,
                                                         vector<idx_t> &values) {
	if (SljitTypedExpressionTreeIsValidityRead(node)) {
		validity.push_back(node.left->ref_index);
		return;
	}
	if (node.kind == ExecutionExpressionIRKind::REFERENCE) {
		values.push_back(node.ref_index);
		return;
	}
	for (auto &child : node.children) {
		CollectSljitTypedExpressionTreeValidityReads(*child, validity, values);
	}
	for (auto child : {node.left.get(), node.right.get(), node.else_node.get()}) {
		if (child) {
			CollectSljitTypedExpressionTreeValidityReads(*child, validity, values);
		}
	}
}

vector<bool>
CollectSljitTypedExpressionTreeValidityOnlySources(const vector<reference<const ExecutionExpressionIR>> &expressions,
                                                   idx_t source_count) {
	vector<idx_t> validity;
	vector<idx_t> values;
	for (auto &expression : expressions) {
		CollectSljitTypedExpressionTreeValidityReads(expression.get(), validity, values);
	}
	vector<bool> result(source_count, false);
	for (auto source_index : validity) {
		D_ASSERT(source_index < source_count);
		result[source_index] = std::find(values.begin(), values.end(), source_index) == values.end();
	}
	return result;
}

void SetSljitJumpLabels(const vector<sljit_jump *> &jumps, sljit_label *label) {
	for (auto jump : jumps) {
		sljit_set_label(jump, label);
	}
}

} // namespace duckdb
