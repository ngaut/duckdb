//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_typed_expression_plan.cpp
//
//
//===----------------------------------------------------------------------===//

#include "sljit_typed_expression_plan.hpp"

#include "duckdb/common/types/decimal.hpp"
#include "duckdb/common/types/string_type.hpp"
#include "duckdb/common/types/value.hpp"

namespace duckdb {

static bool SljitTypedExpressionTreeIsRegisterDecimalNode(const ExecutionExpressionIR &node) {
	return SljitTypedExpressionTreeIsDecimal64Node(node) || SljitTypedExpressionTreeIsNarrowDecimal128Node(node);
}

static bool SljitTypedExpressionTreeIsArithmeticNode(const ExecutionExpressionIR &node) {
	return SljitTypedExpressionTreeIsIntegerNode(node) || SljitTypedExpressionTreeIsRegisterDecimalNode(node);
}

//! A signed INTEGER/BIGINT or a DECIMAL stored in 64 bits, whose negation is the subtraction of its raw value from
//! zero, or a DOUBLE, whose negation flips its sign
static bool SljitTypedExpressionTreeIsNegatableNode(const ExecutionExpressionIR &node) {
	return (SljitTypedExpressionTreeIsIntegerNode(node) && node.return_type.IsIntegral()) ||
	       SljitTypedExpressionTreeIsDecimal64Node(node) || SljitTypedExpressionTreeIsDoubleNode(node);
}

//! DuckDB adds, subtracts and multiplies DOUBLEs with plain IEEE arithmetic that raises no error
static bool SljitTypedExpressionTreeDoubleArithmeticSupported(const ExecutionExpressionIR &node) {
	switch (node.binary_op) {
	case ExecutionExpressionBinaryOp::ADD:
	case ExecutionExpressionBinaryOp::SUBTRACT:
	case ExecutionExpressionBinaryOp::MULTIPLY:
		break;
	default:
		return false;
	}
	return SljitTypedExpressionTreeIsDoubleNode(node) && SljitTypedExpressionTreeIsDoubleNode(*node.left) &&
	       SljitTypedExpressionTreeIsDoubleNode(*node.right);
}

static bool SljitTypedExpressionTreeSameArithmeticKind(const ExecutionExpressionIR &left,
                                                       const ExecutionExpressionIR &right) {
	return SljitTypedExpressionTreeSameIntegerKind(left, right) ||
	       (SljitTypedExpressionTreeIsDecimal64Node(left) && SljitTypedExpressionTreeIsDecimal64Node(right)) ||
	       (SljitTypedExpressionTreeIsNarrowDecimal128Node(left) &&
	        SljitTypedExpressionTreeIsNarrowDecimal128Node(right));
}

static bool SljitTypedExpressionTreeDecimalBinaryHasRawSemantics(const ExecutionExpressionIR &node) {
	if (!node.left || !node.right) {
		return false;
	}
	const auto left_decimal = SljitTypedExpressionTreeIsRegisterDecimalNode(*node.left);
	const auto right_decimal = SljitTypedExpressionTreeIsRegisterDecimalNode(*node.right);
	if (!left_decimal && !right_decimal) {
		return true;
	}
	if (left_decimal != right_decimal) {
		return false;
	}
	switch (node.binary_op) {
	case ExecutionExpressionBinaryOp::ADD:
	case ExecutionExpressionBinaryOp::SUBTRACT: {
		// A narrow DECIMAL128 sum is admitted together with its same-scale magnitude proof.
		if (SljitTypedExpressionTreeIsNarrowDecimal128Node(node)) {
			return true;
		}
		int64_t result_min;
		int64_t result_max;
		return SljitTypedExpressionTreeIsDecimal64Node(node) &&
		       DecimalType::GetScale(node.return_type) == DecimalType::GetScale(node.left->return_type) &&
		       DecimalType::GetScale(node.return_type) == DecimalType::GetScale(node.right->return_type) &&
		       TryGetSljitTypedExpressionTreeDecimal64Range(node.return_type, result_min, result_max);
	}
	case ExecutionExpressionBinaryOp::MULTIPLY: {
		int64_t result_min;
		int64_t result_max;
		return SljitTypedExpressionTreeIsDecimal64Node(node) &&
		       DecimalType::GetScale(node.return_type) ==
		           DecimalType::GetScale(node.left->return_type) + DecimalType::GetScale(node.right->return_type) &&
		       TryGetSljitTypedExpressionTreeDecimal64Range(node.return_type, result_min, result_max);
	}
	case ExecutionExpressionBinaryOp::COMPARE_EQUAL:
	case ExecutionExpressionBinaryOp::COMPARE_NOTEQUAL:
	case ExecutionExpressionBinaryOp::COMPARE_LESSTHAN:
	case ExecutionExpressionBinaryOp::COMPARE_GREATERTHAN:
	case ExecutionExpressionBinaryOp::COMPARE_LESSTHANOREQUALTO:
	case ExecutionExpressionBinaryOp::COMPARE_GREATERTHANOREQUALTO:
		return SljitTypedExpressionTreeIsBoolNode(node) &&
		       DecimalType::GetScale(node.left->return_type) == DecimalType::GetScale(node.right->return_type);
	default:
		return false;
	}
}

bool TryReadSljitTypedExpressionTreeStringPrefixConstant(const ExecutionExpressionIR &node, idx_t &source_index,
                                                         string &prefix) {
	if (node.kind != ExecutionExpressionIRKind::INTRINSIC ||
	    node.intrinsic != ExecutionExpressionIntrinsicKind::STRING_PREFIX ||
	    node.return_type.id() != LogicalTypeId::BOOLEAN || node.children.size() != 2 || !node.children[0] ||
	    !node.children[1] || node.children[0]->kind != ExecutionExpressionIRKind::REFERENCE ||
	    node.children[0]->return_type.id() != LogicalTypeId::VARCHAR ||
	    node.children[1]->kind != ExecutionExpressionIRKind::CONSTANT ||
	    node.children[1]->return_type.id() != LogicalTypeId::VARCHAR || node.children[1]->constant.IsNull()) {
		return false;
	}
	source_index = node.children[0]->ref_index;
	prefix = StringValue::Get(node.children[1]->constant);
	return true;
}

bool TryReadSljitTypedExpressionTreeStringCompareConstant(const ExecutionExpressionIR &node, idx_t &source_index,
                                                          string &constant, bool &compare_equal) {
	if (node.kind != ExecutionExpressionIRKind::BINARY || node.return_type.id() != LogicalTypeId::BOOLEAN ||
	    (node.binary_op != ExecutionExpressionBinaryOp::COMPARE_EQUAL &&
	     node.binary_op != ExecutionExpressionBinaryOp::COMPARE_NOTEQUAL) ||
	    !node.left || !node.right) {
		return false;
	}
	auto try_read = [&](const ExecutionExpressionIR &reference, const ExecutionExpressionIR &constant_node) {
		if (reference.kind != ExecutionExpressionIRKind::REFERENCE ||
		    reference.return_type.id() != LogicalTypeId::VARCHAR ||
		    constant_node.kind != ExecutionExpressionIRKind::CONSTANT ||
		    constant_node.return_type.id() != LogicalTypeId::VARCHAR || constant_node.constant.IsNull()) {
			return false;
		}
		source_index = reference.ref_index;
		constant = StringValue::Get(constant_node.constant);
		compare_equal = node.binary_op == ExecutionExpressionBinaryOp::COMPARE_EQUAL;
		return true;
	};
	return try_read(*node.left, *node.right) || try_read(*node.right, *node.left);
}

bool TryReadSljitTypedExpressionTreeFloatCompareConstant(const ExecutionExpressionIR &node,
                                                         SljitTypedExpressionTreeFloatCompare &compare) {
	if (node.kind != ExecutionExpressionIRKind::BINARY || !SljitTypedExpressionTreeIsBoolNode(node) ||
	    !SljitTypedExpressionTreeComparisonSupported(node.binary_op) || !node.left || !node.right) {
		return false;
	}
	auto try_read = [&](const ExecutionExpressionIR &reference, const ExecutionExpressionIR &constant_node,
	                    bool constant_on_left) {
		const auto type = reference.physical_type;
		if (reference.kind != ExecutionExpressionIRKind::REFERENCE ||
		    (type != PhysicalType::DOUBLE && type != PhysicalType::FLOAT) ||
		    constant_node.kind != ExecutionExpressionIRKind::CONSTANT || constant_node.physical_type != type ||
		    constant_node.constant.IsNull()) {
			return false;
		}
		const double constant = type == PhysicalType::DOUBLE ? constant_node.constant.GetValueUnsafe<double>()
		                                                     : constant_node.constant.GetValueUnsafe<float>();
		if (Value::IsNan(constant)) {
			return false;
		}
		const auto op = SljitTypedExpressionTreeCompareOp(node.binary_op);
		compare.source_index = reference.ref_index;
		compare.single_precision = type == PhysicalType::FLOAT;
		compare.constant = constant;
		compare.op = constant_on_left ? FlipNativeIntegerCompareOp(op) : op;
		return true;
	};
	return try_read(*node.left, *node.right, false) || try_read(*node.right, *node.left, true);
}

static bool SljitTypedExpressionTreeDateYearSupported(const ExecutionExpressionIR &node) {
	return node.kind == ExecutionExpressionIRKind::INTRINSIC &&
	       node.intrinsic == ExecutionExpressionIntrinsicKind::DATE_YEAR &&
	       node.return_type.id() == LogicalTypeId::BIGINT && node.physical_type == PhysicalType::INT64 &&
	       node.children.size() == 1 && node.children[0] && node.children[0]->return_type.id() == LogicalTypeId::DATE &&
	       node.children[0]->physical_type == PhysicalType::INT32 &&
	       SljitTypedExpressionTreeIsSupported(*node.children[0]);
}

bool SljitTypedExpressionTreeReadsTable(const ExecutionExpressionIR &node) {
	if (node.kind != ExecutionExpressionIRKind::INTRINSIC || !node.table ||
	    node.table->value_type != node.physical_type || node.children.size() != 1 || !node.children[0]) {
		return false;
	}
	auto &column = *node.children[0];
	return (SljitTypedExpressionTreeIsInt32Node(node) || SljitTypedExpressionTreeIsInt64Node(node) ||
	        SljitTypedExpressionTreeIsDoubleNode(node) || SljitTypedExpressionTreeIsTemporalInt64Node(node)) &&
	       column.kind == ExecutionExpressionIRKind::REFERENCE &&
	       (SljitTypedExpressionTreeIsInt32Node(column) || SljitTypedExpressionTreeIsInt64Node(column)) &&
	       SljitTypedExpressionTreeIsSupported(column);
}

static bool SljitTypedExpressionTreeIntegralCompressSupported(const ExecutionExpressionIR &node) {
	if (node.kind != ExecutionExpressionIRKind::INTRINSIC ||
	    node.intrinsic != ExecutionExpressionIntrinsicKind::INTEGRAL_COMPRESS ||
	    node.return_type.id() != LogicalTypeId::UTINYINT || node.physical_type != PhysicalType::UINT8 ||
	    node.children.size() != 2 || !node.children[0] || !node.children[1]) {
		return false;
	}
	auto &source = *node.children[0];
	auto &minimum = *node.children[1];
	return source.return_type.IsIntegral() && SljitTypedExpressionTreeIsIntegerNode(source) &&
	       SljitTypedExpressionTreeIsSupported(source) && minimum.kind == ExecutionExpressionIRKind::CONSTANT &&
	       !minimum.constant.IsNull() && SljitTypedExpressionTreeSameIntegerKind(source, minimum);
}

static bool SljitTypedExpressionTreeInt64CastLogic(const ExecutionExpressionIR &node) {
	return node.kind == ExecutionExpressionIRKind::CAST && SljitTypedExpressionTreeCastExceptionBehaviorIsSafe(node) &&
	       SljitTypedExpressionTreeIsInt64Node(node) && node.left &&
	       SljitTypedExpressionTreeIsIntegerNode(*node.left) && SljitTypedExpressionTreeIsSupported(*node.left);
}

//! An INTEGER/BIGINT, or a DECIMAL64 of at most 15 digits, to DOUBLE: DuckDB converts an integer exactly or to the
//! nearest double, and a decimal as `raw / 10^scale` whenever |raw| <= 2^53, which 15 digits always are
static bool SljitTypedExpressionTreeDoubleCastLogic(const ExecutionExpressionIR &node) {
	if (node.kind != ExecutionExpressionIRKind::CAST || !SljitTypedExpressionTreeCastExceptionBehaviorIsSafe(node) ||
	    !SljitTypedExpressionTreeIsDoubleNode(node) || !node.left) {
		return false;
	}
	auto &source = *node.left;
	const bool integer_source = SljitTypedExpressionTreeIsIntegerNode(source) && source.return_type.IsIntegral();
	const bool decimal_source = SljitTypedExpressionTreeIsDecimal64Node(source) &&
	                            DecimalType::GetWidth(source.return_type) <= SLJIT_EXACT_DOUBLE_DECIMAL_WIDTH;
	return (integer_source || decimal_source) && SljitTypedExpressionTreeIsSupported(source);
}

bool SljitTypedExpressionTreeIsNarrowSignedReference(const ExecutionExpressionIR &node) {
	if (node.kind != ExecutionExpressionIRKind::REFERENCE) {
		return false;
	}
	if (node.return_type.id() == LogicalTypeId::DECIMAL) {
		return node.physical_type == PhysicalType::INT16 || node.physical_type == PhysicalType::INT32;
	}
	return node.return_type.IsIntegral() &&
	       (node.physical_type == PhysicalType::INT8 || node.physical_type == PhysicalType::INT16);
}

//! A narrow signed column's sign-extending load: TINYINT/SMALLINT to an integer, or a DECIMAL stored in 16 or 32 bits
//! to the same-scale DECIMAL64, whose raw value is the same integer
bool SljitTypedExpressionTreeIsNarrowSourceWideningCast(const ExecutionExpressionIR &node) {
	if (node.kind != ExecutionExpressionIRKind::CAST || !SljitTypedExpressionTreeCastExceptionBehaviorIsSafe(node) ||
	    !node.left || !SljitTypedExpressionTreeIsNarrowSignedReference(*node.left)) {
		return false;
	}
	auto &source = *node.left;
	if (source.return_type.id() == LogicalTypeId::DECIMAL) {
		return SljitTypedExpressionTreeIsDecimal64Node(node) &&
		       DecimalType::GetScale(node.return_type) == DecimalType::GetScale(source.return_type);
	}
	return SljitTypedExpressionTreeIsIntegerNode(node);
}

static bool SljitTypedExpressionTreeDecimal64WideningCastLogic(const ExecutionExpressionIR &node) {
	if (node.kind != ExecutionExpressionIRKind::CAST || !SljitTypedExpressionTreeCastExceptionBehaviorIsSafe(node) ||
	    !node.left) {
		return false;
	}
	if (!SljitTypedExpressionTreeIsDecimal64Node(node) || !SljitTypedExpressionTreeIsDecimal64Node(*node.left)) {
		return false;
	}
	// A same-scale, non-narrowing DECIMAL64 -> DECIMAL64 cast keeps the physical INT64 payload identical, so the cast
	// is a value passthrough that cannot round, rescale, or overflow.
	return DecimalType::GetScale(node.return_type) == DecimalType::GetScale(node.left->return_type) &&
	       DecimalType::GetWidth(node.return_type) >= DecimalType::GetWidth(node.left->return_type) &&
	       SljitTypedExpressionTreeIsSupported(*node.left);
}

static bool SljitTypedExpressionTreeInt32ToDecimal64ScaleZeroCastLogic(const ExecutionExpressionIR &node) {
	if (node.kind != ExecutionExpressionIRKind::CAST || !SljitTypedExpressionTreeCastExceptionBehaviorIsSafe(node) ||
	    !node.left) {
		return false;
	}
	// INT32 -> DECIMAL64 with scale 0 stores the sign-extended integer as the payload (no fractional digits), so it
	// reuses the integer widening cast codegen. A width >= 10 covers the whole INT32 range, so it cannot overflow. This
	// is what the binder emits to align `int_col * decimal_col` (e.g. quantity * price) before a decimal multiply.
	return SljitTypedExpressionTreeIsDecimal64Node(node) && DecimalType::GetScale(node.return_type) == 0 &&
	       DecimalType::GetWidth(node.return_type) >= 10 && SljitTypedExpressionTreeIsInt32Node(*node.left) &&
	       SljitTypedExpressionTreeIsSupported(*node.left);
}

static bool SljitTypedExpressionTreeNarrowDecimal128CastLogic(const ExecutionExpressionIR &node) {
	// A same-scale cast into a narrow DECIMAL128 (the binder's DECIMAL64 -> DECIMAL128 widening for +/-) keeps the
	// exact value, proven to fit INT64, in its 64-bit register, so it is a passthrough that cannot round or overflow.
	return node.kind == ExecutionExpressionIRKind::CAST && node.left &&
	       SljitTypedExpressionTreeIsNarrowDecimal128Node(node) && SljitTypedExpressionTreeIsSupported(*node.left);
}

//! A cast between integral types the planner proved keeps every value: the source's register already holds the value
//! the target type stores, so the cast is a passthrough that cannot fail
static bool SljitTypedExpressionTreeValuePreservingIntegralCastLogic(const ExecutionExpressionIR &node) {
	return node.kind == ExecutionExpressionIRKind::CAST && !node.try_cast && node.value_preserving_cast && node.left &&
	       SljitTypedExpressionTreeIsIntegralValueNode(node) &&
	       SljitTypedExpressionTreeIsIntegralValueNode(*node.left) && SljitTypedExpressionTreeIsSupported(*node.left);
}

bool SljitTypedExpressionTreeValueCastSupported(const ExecutionExpressionIR &node) {
	return SljitTypedExpressionTreeInt64CastLogic(node) ||
	       SljitTypedExpressionTreeValuePreservingIntegralCastLogic(node) ||
	       SljitTypedExpressionTreeDoubleCastLogic(node) || SljitTypedExpressionTreeIsNarrowSourceWideningCast(node) ||
	       SljitTypedExpressionTreeDecimal64WideningCastLogic(node) ||
	       SljitTypedExpressionTreeInt32ToDecimal64ScaleZeroCastLogic(node) ||
	       SljitTypedExpressionTreeNarrowDecimal128CastLogic(node);
}

bool SljitTypedExpressionTreeConstantDivisorReductionSupported(const ExecutionExpressionIR &node) {
	if (node.kind != ExecutionExpressionIRKind::BINARY ||
	    (node.binary_op != ExecutionExpressionBinaryOp::MODULO &&
	     node.binary_op != ExecutionExpressionBinaryOp::INTEGER_DIVIDE) ||
	    !node.left || !node.right) {
		return false;
	}
	if (!SljitTypedExpressionTreeIsIntegerNode(node) || !SljitTypedExpressionTreeSameIntegerKind(node, *node.left) ||
	    !SljitTypedExpressionTreeSameIntegerKind(node, *node.right)) {
		return false;
	}
	auto &divisor = *node.right;
	if (divisor.kind != ExecutionExpressionIRKind::CONSTANT || divisor.constant.IsNull()) {
		return false;
	}
	// Require a constant divisor >= 2. That is the range where the signed magic-multiply strength reduction (shared by
	// modulo and truncating integer division) is well-defined, and it rules out both undefined division inputs (zero
	// divisor, and -1 with INT_MIN dividend).
	const int64_t divisor_value = SljitTypedExpressionTreeIsInt32Node(divisor)
	                                  ? static_cast<int64_t>(divisor.constant.GetValueUnsafe<int32_t>())
	                                  : divisor.constant.GetValueUnsafe<int64_t>();
	if (divisor_value < 2) {
		return false;
	}
	return SljitTypedExpressionTreeIsSupported(*node.left);
}

bool SljitTypedExpressionTreeIsSupported(const ExecutionExpressionIR &node) {
	switch (node.kind) {
	case ExecutionExpressionIRKind::REFERENCE:
	case ExecutionExpressionIRKind::CONSTANT:
		return SljitTypedExpressionTreeIsValueNode(node);
	case ExecutionExpressionIRKind::CAST:
		return SljitTypedExpressionTreeValueCastSupported(node);
	case ExecutionExpressionIRKind::UNARY:
		if (!node.left) {
			return false;
		}
		switch (node.unary_op) {
		case ExecutionExpressionUnaryOp::NOT:
			return SljitTypedExpressionTreeIsBoolNode(node) && SljitTypedExpressionTreeIsBoolNode(*node.left) &&
			       SljitTypedExpressionTreeIsSupported(*node.left);
		case ExecutionExpressionUnaryOp::IS_NULL:
		case ExecutionExpressionUnaryOp::IS_NOT_NULL:
			return SljitTypedExpressionTreeIsBoolNode(node) && SljitTypedExpressionTreeIsValueNode(*node.left) &&
			       SljitTypedExpressionTreeIsSupported(*node.left);
		case ExecutionExpressionUnaryOp::NEGATE:
			return SljitTypedExpressionTreeIsNegatableNode(node) && node.left->return_type == node.return_type &&
			       SljitTypedExpressionTreeIsSupported(*node.left);
		default:
			return false;
		}
	case ExecutionExpressionIRKind::BINARY:
		if (!node.left || !node.right) {
			return false;
		}
		{
			idx_t source_index;
			string string_constant;
			bool compare_equal;
			SljitTypedExpressionTreeFloatCompare float_compare;
			if (TryReadSljitTypedExpressionTreeStringCompareConstant(node, source_index, string_constant,
			                                                         compare_equal) ||
			    TryReadSljitTypedExpressionTreeFloatCompareConstant(node, float_compare)) {
				return true;
			}
		}
		if (SljitTypedExpressionTreeComparisonSupported(node.binary_op)) {
			return SljitTypedExpressionTreeIsBoolNode(node) &&
			       (SljitTypedExpressionTreeSameArithmeticKind(*node.left, *node.right) ||
			        SljitTypedExpressionTreeSameTemporalKind(*node.left, *node.right)) &&
			       SljitTypedExpressionTreeDecimalBinaryHasRawSemantics(node) &&
			       SljitTypedExpressionTreeIsSupported(*node.left) && SljitTypedExpressionTreeIsSupported(*node.right);
		}
		if (SljitTypedExpressionTreeConstantDivisorReductionSupported(node)) {
			return true;
		}
		if (SljitTypedExpressionTreeDoubleArithmeticSupported(node)) {
			return SljitTypedExpressionTreeIsSupported(*node.left) && SljitTypedExpressionTreeIsSupported(*node.right);
		}
		return SljitTypedExpressionTreeIsArithmeticNode(node) &&
		       SljitTypedExpressionTreeSameArithmeticKind(node, *node.left) &&
		       SljitTypedExpressionTreeSameArithmeticKind(node, *node.right) &&
		       SljitExpressionTreeBinaryOpSupported(node.binary_op) &&
		       SljitTypedExpressionTreeDecimalBinaryHasRawSemantics(node) &&
		       SljitTypedExpressionTreeIsSupported(*node.left) && SljitTypedExpressionTreeIsSupported(*node.right);
	case ExecutionExpressionIRKind::CONJUNCTION:
		if (!SljitTypedExpressionTreeIsBoolNode(node) || node.children.empty()) {
			return false;
		}
		for (auto &child : node.children) {
			if (!child || !SljitTypedExpressionTreeIsBoolNode(*child) || !SljitTypedExpressionTreeIsSupported(*child)) {
				return false;
			}
		}
		return true;
	case ExecutionExpressionIRKind::COALESCE:
		if (!SljitTypedExpressionTreeIsValueNode(node) || node.children.empty()) {
			return false;
		}
		for (auto &child : node.children) {
			if (!child || !SljitTypedExpressionTreeSameValueKind(node, *child) ||
			    !SljitTypedExpressionTreeIsSupported(*child)) {
				return false;
			}
		}
		return true;
	case ExecutionExpressionIRKind::CASE:
		if (!SljitTypedExpressionTreeIsValueNode(node) || !node.else_node || node.children.empty() ||
		    node.children.size() % 2 != 0 || !SljitTypedExpressionTreeSameValueKind(node, *node.else_node) ||
		    !SljitTypedExpressionTreeIsSupported(*node.else_node)) {
			return false;
		}
		for (idx_t child_idx = 0; child_idx < node.children.size(); child_idx += 2) {
			auto &condition = node.children[child_idx];
			auto &value = node.children[child_idx + 1];
			if (!condition || !value || !SljitTypedExpressionTreeIsBoolNode(*condition) ||
			    !SljitTypedExpressionTreeSameValueKind(node, *value) ||
			    !SljitTypedExpressionTreeIsSupported(*condition) || !SljitTypedExpressionTreeIsSupported(*value)) {
				return false;
			}
		}
		return true;
	case ExecutionExpressionIRKind::INTRINSIC: {
		idx_t source_index;
		string prefix;
		return TryReadSljitTypedExpressionTreeStringPrefixConstant(node, source_index, prefix) ||
		       SljitTypedExpressionTreeDateYearSupported(node) ||
		       SljitTypedExpressionTreeIntegralCompressSupported(node) || SljitTypedExpressionTreeReadsTable(node);
	}
	default:
		return false;
	}
}

bool SljitTypedExpressionTreeInt64CastSupported(const ExecutionExpressionIR &node) {
	return SljitTypedExpressionTreeInt64CastLogic(node);
}

bool SljitTypedExpressionTreeFastPathSupported(const ExecutionExpressionIR &node) {
	if (node.kind == ExecutionExpressionIRKind::INTRINSIC) {
		if (SljitTypedExpressionTreeReadsTable(node)) {
			return SljitTypedExpressionTreeFastPathSupported(*node.children[0]);
		}
		idx_t source_index;
		string prefix;
		if (TryReadSljitTypedExpressionTreeStringPrefixConstant(node, source_index, prefix)) {
			return true;
		}
		if (node.intrinsic == ExecutionExpressionIntrinsicKind::INTEGRAL_COMPRESS) {
			return node.children.size() == 2 && node.children[0] && node.children[1] &&
			       node.children[1]->kind == ExecutionExpressionIRKind::CONSTANT &&
			       !node.children[1]->constant.IsNull() && SljitTypedExpressionTreeFastPathSupported(*node.children[0]);
		}
		return false;
	}
	if (node.kind == ExecutionExpressionIRKind::CONSTANT && node.constant.IsNull()) {
		return false;
	}
	if (SljitTypedExpressionTreeIsNarrowSourceWideningCast(node)) {
		return true;
	}
	{
		// the fast emitters compare a string or floating-point source with a constant in place; the source itself is
		// no fast value
		idx_t source_index;
		string constant;
		bool compare_equal;
		SljitTypedExpressionTreeFloatCompare float_compare;
		if (TryReadSljitTypedExpressionTreeStringCompareConstant(node, source_index, constant, compare_equal) ||
		    TryReadSljitTypedExpressionTreeFloatCompareConstant(node, float_compare)) {
			return true;
		}
	}
	if (node.left && !SljitTypedExpressionTreeFastPathSupported(*node.left)) {
		return false;
	}
	if (node.right && !SljitTypedExpressionTreeFastPathSupported(*node.right)) {
		return false;
	}
	if (node.else_node && !SljitTypedExpressionTreeFastPathSupported(*node.else_node)) {
		return false;
	}
	for (auto &child : node.children) {
		if (!child || !SljitTypedExpressionTreeFastPathSupported(*child)) {
			return false;
		}
	}
	return SljitTypedExpressionTreeIsSupported(node);
}

static bool SljitTypedExpressionTreeFastNullExitResult(const ExecutionExpressionIR &node) {
	return (node.kind == ExecutionExpressionIRKind::CONSTANT && node.constant.IsNull()) ||
	       SljitTypedExpressionTreeFastNullExitSupported(node);
}

bool SljitExpressionIRCannotThrow(const ExecutionExpressionIR &node) {
	if (node.exception_behavior != ExecutionExpressionExceptionKind::NONE &&
	    node.exception_behavior != ExecutionExpressionExceptionKind::NULL_ON_CAST_ERROR) {
		return false;
	}
	for (auto child : {node.left.get(), node.right.get(), node.else_node.get()}) {
		if (child && !SljitExpressionIRCannotThrow(*child)) {
			return false;
		}
	}
	for (auto &child : node.children) {
		if (!SljitExpressionIRCannotThrow(*child)) {
			return false;
		}
	}
	return true;
}

bool SljitTypedExpressionTreeIsFastGuardedValue(const ExecutionExpressionIR &node) {
	return node.kind == ExecutionExpressionIRKind::CASE && node.children.size() == 2 && node.else_node &&
	       node.else_node->kind == ExecutionExpressionIRKind::CONSTANT && node.else_node->constant.IsNull() &&
	       SljitTypedExpressionTreeFastPathSupported(*node.children[0]) &&
	       SljitTypedExpressionTreeFastPathSupported(*node.children[1]) &&
	       SljitExpressionIRCannotThrow(*node.children[1]);
}

//! year() of a column's date, or its value compressed by a constant: an infinite date has no year, so the value leaves
//! through a null exit
static bool SljitTypedExpressionTreeFastNullExitDateYear(const ExecutionExpressionIR &node) {
	if (node.kind != ExecutionExpressionIRKind::INTRINSIC) {
		return false;
	}
	if (node.intrinsic == ExecutionExpressionIntrinsicKind::INTEGRAL_COMPRESS) {
		return node.children.size() == 2 && node.children[0] && node.children[1] &&
		       node.children[1]->kind == ExecutionExpressionIRKind::CONSTANT && !node.children[1]->constant.IsNull() &&
		       SljitTypedExpressionTreeFastNullExitDateYear(*node.children[0]) &&
		       SljitTypedExpressionTreeIsSupported(node);
	}
	return SljitTypedExpressionTreeDateYearSupported(node) &&
	       node.children[0]->kind == ExecutionExpressionIRKind::REFERENCE &&
	       SljitTypedExpressionTreeFastPathSupported(*node.children[0]);
}

bool SljitTypedExpressionTreeFastNullExitSupported(const ExecutionExpressionIR &node) {
	if (node.kind != ExecutionExpressionIRKind::CASE) {
		return SljitTypedExpressionTreeFastPathSupported(node) || SljitTypedExpressionTreeFastNullExitDateYear(node);
	}
	if (!node.else_node || node.children.size() % 2 != 0) {
		return false;
	}
	for (idx_t child_idx = 0; child_idx < node.children.size(); child_idx += 2) {
		auto &condition = node.children[child_idx];
		auto &value = node.children[child_idx + 1];
		if (!condition || !value || !SljitTypedExpressionTreeFastPathSupported(*condition) ||
		    !SljitTypedExpressionTreeFastNullExitResult(*value)) {
			return false;
		}
	}
	return SljitTypedExpressionTreeFastNullExitResult(*node.else_node) && SljitTypedExpressionTreeIsSupported(node);
}

bool SljitTypedExpressionTreeIsNullStrict(const ExecutionExpressionIR &node) {
	switch (node.kind) {
	case ExecutionExpressionIRKind::CONSTANT:
		return !node.constant.IsNull();
	case ExecutionExpressionIRKind::REFERENCE:
		return true;
	case ExecutionExpressionIRKind::CAST:
		break;
	case ExecutionExpressionIRKind::UNARY:
		if (node.unary_op == ExecutionExpressionUnaryOp::IS_NULL ||
		    node.unary_op == ExecutionExpressionUnaryOp::IS_NOT_NULL) {
			return false;
		}
		break;
	case ExecutionExpressionIRKind::BINARY:
		if (node.binary_op == ExecutionExpressionBinaryOp::COMPARE_DISTINCT_FROM ||
		    node.binary_op == ExecutionExpressionBinaryOp::COMPARE_NOT_DISTINCT_FROM) {
			return false;
		}
		break;
	case ExecutionExpressionIRKind::INTRINSIC:
		// year() of an infinite date is NULL, its source valid; a table holds no NULL
		if (node.intrinsic == ExecutionExpressionIntrinsicKind::ERROR ||
		    (node.intrinsic == ExecutionExpressionIntrinsicKind::DATE_YEAR && !node.table)) {
			return false;
		}
		break;
	default:
		return false;
	}
	for (auto child : {node.left.get(), node.right.get(), node.else_node.get()}) {
		if (child && !SljitTypedExpressionTreeIsNullStrict(*child)) {
			return false;
		}
	}
	for (auto &child : node.children) {
		if (!SljitTypedExpressionTreeIsNullStrict(*child)) {
			return false;
		}
	}
	return true;
}

bool SljitTypedExpressionTreeEvaluatesAnyBits(const ExecutionExpressionIR &node) {
	switch (node.kind) {
	case ExecutionExpressionIRKind::CONSTANT:
		return true;
	case ExecutionExpressionIRKind::REFERENCE:
		return node.return_type.InternalType() != PhysicalType::VARCHAR;
	case ExecutionExpressionIRKind::CONJUNCTION:
		break;
	case ExecutionExpressionIRKind::INTRINSIC:
		// a table lookup reads some entry for any bits
		if (!SljitTypedExpressionTreeReadsTable(node)) {
			return false;
		}
		break;
	case ExecutionExpressionIRKind::UNARY:
		if (node.unary_op == ExecutionExpressionUnaryOp::NEGATE && node.arithmetic_overflow_check) {
			return false;
		}
		break;
	case ExecutionExpressionIRKind::BINARY:
		switch (node.binary_op) {
		case ExecutionExpressionBinaryOp::DIVIDE:
		case ExecutionExpressionBinaryOp::INTEGER_DIVIDE:
		case ExecutionExpressionBinaryOp::MODULO:
			return false;
		case ExecutionExpressionBinaryOp::ADD:
		case ExecutionExpressionBinaryOp::SUBTRACT:
		case ExecutionExpressionBinaryOp::MULTIPLY:
			if (node.arithmetic_overflow_check) {
				return false;
			}
			break;
		default:
			break;
		}
		break;
	default:
		return false;
	}
	for (auto child : {node.left.get(), node.right.get(), node.else_node.get()}) {
		if (child && !SljitTypedExpressionTreeEvaluatesAnyBits(*child)) {
			return false;
		}
	}
	for (auto &child : node.children) {
		if (!SljitTypedExpressionTreeEvaluatesAnyBits(*child)) {
			return false;
		}
	}
	return true;
}

bool SljitTypedExpressionTreeNullDecidesFalse(const ExecutionExpressionIR &predicate) {
	if (predicate.kind != ExecutionExpressionIRKind::CONJUNCTION) {
		return SljitTypedExpressionTreeIsNullStrict(predicate);
	}
	for (auto &child : predicate.children) {
		if (!SljitTypedExpressionTreeNullDecidesFalse(*child)) {
			return false;
		}
	}
	return !predicate.children.empty();
}

SljitTypedExpressionTreePlan BuildSljitTypedExpressionTreePlan(const ExecutionExpressionIR &root) {
	SljitTypedExpressionTreePlan result;
	result.supported =
	    SljitTypedExpressionTreeIsSupported(root) && TryGetSljitTypedExpressionTreeResultKind(root, result.result_kind);
	if (!result.supported) {
		return result;
	}
	result.result_is_bool = SljitTypedExpressionTreeIsBoolNode(root);
	result.result_is_int64 =
	    SljitTypedExpressionTreeIsInt64Node(root) || SljitTypedExpressionTreeIsRegisterDecimalNode(root);
	result.result_is_double = SljitTypedExpressionTreeIsDoubleNode(root);
	result.node_count = CountSljitTypedExpressionTreeNodes(root);
	result.fast_path = BuildSljitTypedExpressionTreeFastPathPlan(root);
	return result;
}

} // namespace duckdb
