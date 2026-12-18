//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_typed_expression_type_plan.cpp
//
//
//===----------------------------------------------------------------------===//

#include "sljit_typed_expression_plan.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/types/cast_helpers.hpp"
#include "duckdb/common/types/decimal.hpp"
#include "duckdb/common/types/hugeint.hpp"

namespace duckdb {

bool SljitExpressionTreeBinaryOpSupported(ExecutionExpressionBinaryOp op) {
	switch (op) {
	case ExecutionExpressionBinaryOp::ADD:
	case ExecutionExpressionBinaryOp::SUBTRACT:
	case ExecutionExpressionBinaryOp::MULTIPLY:
		return true;
	default:
		return false;
	}
}

bool SljitTypedExpressionTreeComparisonSupported(ExecutionExpressionBinaryOp op) {
	switch (op) {
	case ExecutionExpressionBinaryOp::COMPARE_EQUAL:
	case ExecutionExpressionBinaryOp::COMPARE_NOTEQUAL:
	case ExecutionExpressionBinaryOp::COMPARE_LESSTHAN:
	case ExecutionExpressionBinaryOp::COMPARE_GREATERTHAN:
	case ExecutionExpressionBinaryOp::COMPARE_LESSTHANOREQUALTO:
	case ExecutionExpressionBinaryOp::COMPARE_GREATERTHANOREQUALTO:
		return true;
	default:
		return false;
	}
}

bool TryGetSljitTypedExpressionTreeDecimal64Range(const LogicalType &type, int64_t &result_min, int64_t &result_max) {
	if (type.id() != LogicalTypeId::DECIMAL || type.InternalType() != PhysicalType::INT64) {
		return false;
	}
	auto width = DecimalType::GetWidth(type);
	if (width == 0 || width >= NumericHelper::CACHED_POWERS_OF_TEN) {
		return false;
	}
	result_max = NumericHelper::POWERS_OF_TEN[width] - 1;
	result_min = -result_max;
	return true;
}

bool SljitTypedExpressionTreeCastExceptionBehaviorIsSafe(const ExecutionExpressionIR &node) {
	return !node.try_cast && node.exception_behavior != ExecutionExpressionExceptionKind::NULL_ON_CAST_ERROR &&
	       node.exception_behavior != ExecutionExpressionExceptionKind::ERROR;
}

static bool SljitTypedExpressionTreeIsDecimal128Node(const ExecutionExpressionIR &node) {
	return node.return_type.id() == LogicalTypeId::DECIMAL && node.physical_type == PhysicalType::INT128;
}

//! The largest magnitude of an integer kind's values, which a register holds as a signed 64-bit integer
static bool TryGetSljitIntegerKindBound(SljitNativeIntegerKind kind, uint64_t &bound) {
	switch (kind) {
	case SljitNativeIntegerKind::INT8:
		bound = 128;
		return true;
	case SljitNativeIntegerKind::INT16:
		bound = 32768;
		return true;
	case SljitNativeIntegerKind::INT32:
		bound = 2147483648ULL;
		return true;
	case SljitNativeIntegerKind::UINT8:
		bound = NumericLimits<uint8_t>::Maximum();
		return true;
	case SljitNativeIntegerKind::UINT16:
		bound = NumericLimits<uint16_t>::Maximum();
		return true;
	case SljitNativeIntegerKind::UINT32:
		bound = NumericLimits<uint32_t>::Maximum();
		return true;
	case SljitNativeIntegerKind::INT64:
		bound = 9223372036854775808ULL;
		return true;
	default:
		return false;
	}
}

bool TryGetSljitTypedExpressionTreeRawBound(const ExecutionExpressionIR &node, uint64_t &bound, uint8_t &scale) {
	scale = 0;
	const auto value = SljitTypedExpressionTreeValue(node);
	if (value.kind == SljitNativeIntegerKind::DECIMAL64) {
		int64_t min;
		int64_t max;
		if (!TryGetSljitTypedExpressionTreeDecimal64Range(node.return_type, min, max)) {
			return false;
		}
		bound = static_cast<uint64_t>(max);
		scale = DecimalType::GetScale(node.return_type);
		return true;
	}
	if (SljitTypedExpressionTreeIsDecimal128Node(node)) {
		scale = DecimalType::GetScale(node.return_type);
		return TryGetSljitTypedExpressionTreeNarrowDecimal128Bound(node, bound);
	}
	if (value.value_class != SljitTypedValueClass::INTEGER &&
	    value.value_class != SljitTypedValueClass::MOVED_INTEGER) {
		return false;
	}
	return TryGetSljitIntegerKindBound(value.kind, bound);
}

bool TryGetSljitTypedExpressionTreeNarrowDecimal128Bound(const ExecutionExpressionIR &node, uint64_t &bound) {
	static constexpr uint64_t MAX_BOUND = static_cast<uint64_t>(NumericLimits<int64_t>::Maximum());
	if (!SljitTypedExpressionTreeIsDecimal128Node(node)) {
		return false;
	}
	const auto scale = DecimalType::GetScale(node.return_type);
	switch (node.kind) {
	case ExecutionExpressionIRKind::CONSTANT: {
		if (node.constant.IsNull()) {
			bound = 0;
			return true;
		}
		int64_t value;
		if (!Hugeint::TryCast<int64_t>(node.constant.GetValueUnsafe<hugeint_t>(), value) ||
		    value == NumericLimits<int64_t>::Minimum()) {
			return false;
		}
		bound = static_cast<uint64_t>(value < 0 ? -value : value);
		return true;
	}
	case ExecutionExpressionIRKind::CAST: {
		if (!node.left || !SljitTypedExpressionTreeCastExceptionBehaviorIsSafe(node)) {
			return false;
		}
		// the cast multiplies the source's raw value by 10^(scale difference), which must stay a 64-bit integer
		uint64_t source_bound;
		uint8_t source_scale;
		if (!TryGetSljitTypedExpressionTreeRawBound(*node.left, source_bound, source_scale) || source_scale > scale ||
		    scale - source_scale >= NumericHelper::CACHED_POWERS_OF_TEN) {
			return false;
		}
		const auto factor = static_cast<uint64_t>(NumericHelper::POWERS_OF_TEN[scale - source_scale]);
		if (source_bound > MAX_BOUND / factor) {
			return false;
		}
		bound = source_bound * factor;
		return true;
	}
	case ExecutionExpressionIRKind::BINARY: {
		if ((node.binary_op != ExecutionExpressionBinaryOp::ADD &&
		     node.binary_op != ExecutionExpressionBinaryOp::SUBTRACT) ||
		    !node.left || !node.right) {
			return false;
		}
		uint64_t left_bound;
		uint64_t right_bound;
		if (!TryGetSljitTypedExpressionTreeNarrowDecimal128Bound(*node.left, left_bound) ||
		    !TryGetSljitTypedExpressionTreeNarrowDecimal128Bound(*node.right, right_bound) ||
		    DecimalType::GetScale(node.left->return_type) != scale ||
		    DecimalType::GetScale(node.right->return_type) != scale) {
			return false;
		}
		// |left +/- right| <= left_bound + right_bound <= INT64_MAX, so the 64-bit register result can never overflow
		// and the node's arithmetic_overflow_check flag needs no runtime check.
		if (left_bound > MAX_BOUND - right_bound) {
			return false;
		}
		bound = left_bound + right_bound;
		return true;
	}
	default:
		return false;
	}
}

bool SljitTypedExpressionTreeIsNarrowDecimal128Node(const ExecutionExpressionIR &node) {
	uint64_t bound;
	return TryGetSljitTypedExpressionTreeNarrowDecimal128Bound(node, bound);
}

static SljitTypedValue SljitTypedValueOf(SljitTypedValueClass value_class, SljitNativeIntegerKind kind) {
	SljitTypedValue value;
	value.value_class = value_class;
	value.kind = kind;
	return value;
}

SljitTypedValue SljitTypedExpressionTreeValue(const ExecutionExpressionIR &node) {
	if (node.physical_type != node.return_type.InternalType()) {
		return SljitTypedValue();
	}
	switch (node.return_type.id()) {
	case LogicalTypeId::BOOLEAN:
		return SljitTypedValueOf(SljitTypedValueClass::BOOLEAN, SljitNativeIntegerKind::UINT8);
	case LogicalTypeId::INTEGER:
		return SljitTypedValueOf(SljitTypedValueClass::INTEGER, SljitNativeIntegerKind::INT32);
	case LogicalTypeId::BIGINT:
		return SljitTypedValueOf(SljitTypedValueClass::INTEGER, SljitNativeIntegerKind::INT64);
	case LogicalTypeId::TINYINT:
		return SljitTypedValueOf(SljitTypedValueClass::MOVED_INTEGER, SljitNativeIntegerKind::INT8);
	case LogicalTypeId::SMALLINT:
		return SljitTypedValueOf(SljitTypedValueClass::MOVED_INTEGER, SljitNativeIntegerKind::INT16);
	case LogicalTypeId::UTINYINT:
		return SljitTypedValueOf(SljitTypedValueClass::MOVED_INTEGER, SljitNativeIntegerKind::UINT8);
	case LogicalTypeId::USMALLINT:
		return SljitTypedValueOf(SljitTypedValueClass::MOVED_INTEGER, SljitNativeIntegerKind::UINT16);
	case LogicalTypeId::UINTEGER:
		return SljitTypedValueOf(SljitTypedValueClass::MOVED_INTEGER, SljitNativeIntegerKind::UINT32);
	case LogicalTypeId::UBIGINT:
		return SljitTypedValueOf(SljitTypedValueClass::MOVED_INTEGER, SljitNativeIntegerKind::UINT64);
	case LogicalTypeId::DECIMAL:
		if (node.physical_type == PhysicalType::INT64) {
			return SljitTypedValueOf(SljitTypedValueClass::DECIMAL, SljitNativeIntegerKind::DECIMAL64);
		}
		if (SljitTypedExpressionTreeIsNarrowDecimal128Node(node)) {
			return SljitTypedValueOf(SljitTypedValueClass::DECIMAL, SljitNativeIntegerKind::INT64);
		}
		return SljitTypedValue();
	case LogicalTypeId::DOUBLE:
		return SljitTypedValueOf(SljitTypedValueClass::DOUBLE, SljitNativeIntegerKind::INT64);
	case LogicalTypeId::DATE:
		return SljitTypedValueOf(SljitTypedValueClass::ORDERED, SljitNativeIntegerKind::INT32);
	case LogicalTypeId::TIMESTAMP:
	case LogicalTypeId::TIMESTAMP_SEC:
	case LogicalTypeId::TIMESTAMP_MS:
	case LogicalTypeId::TIMESTAMP_NS:
	case LogicalTypeId::TIMESTAMP_TZ:
	case LogicalTypeId::TIME:
	case LogicalTypeId::TIME_NS:
		return SljitTypedValueOf(SljitTypedValueClass::ORDERED, SljitNativeIntegerKind::INT64);
	default:
		return SljitTypedValue();
	}
}

SljitTypedValueClass SljitTypedExpressionTreeValueClass(const ExecutionExpressionIR &node) {
	return SljitTypedExpressionTreeValue(node).value_class;
}

bool SljitTypedExpressionTreeIs(const ExecutionExpressionIR &node, SljitTypedValueClass value_class) {
	return SljitTypedExpressionTreeValueClass(node) == value_class;
}

bool SljitTypedExpressionTreeSameValue(const ExecutionExpressionIR &left, const ExecutionExpressionIR &right) {
	const auto left_value = SljitTypedExpressionTreeValue(left);
	const auto right_value = SljitTypedExpressionTreeValue(right);
	return left_value.value_class != SljitTypedValueClass::NONE && left_value.value_class == right_value.value_class &&
	       left_value.kind == right_value.kind &&
	       (left_value.value_class != SljitTypedValueClass::ORDERED || left.return_type == right.return_type);
}

SljitNativeIntegerKind SljitTypedExpressionTreeIntegerKind(const ExecutionExpressionIR &node) {
	const auto value = SljitTypedExpressionTreeValue(node);
	if (value.value_class == SljitTypedValueClass::NONE) {
		throw InternalException("Unsupported SLJIT typed expression-tree node type");
	}
	return value.kind;
}

SljitNativeIntegerCompareOp SljitTypedExpressionTreeCompareOp(ExecutionExpressionBinaryOp op) {
	switch (op) {
	case ExecutionExpressionBinaryOp::COMPARE_EQUAL:
		return SljitNativeIntegerCompareOp::EQUAL;
	case ExecutionExpressionBinaryOp::COMPARE_NOTEQUAL:
		return SljitNativeIntegerCompareOp::NOT_EQUAL;
	case ExecutionExpressionBinaryOp::COMPARE_LESSTHAN:
		return SljitNativeIntegerCompareOp::LESS_THAN;
	case ExecutionExpressionBinaryOp::COMPARE_GREATERTHAN:
		return SljitNativeIntegerCompareOp::GREATER_THAN;
	case ExecutionExpressionBinaryOp::COMPARE_LESSTHANOREQUALTO:
		return SljitNativeIntegerCompareOp::LESS_THAN_OR_EQUAL;
	case ExecutionExpressionBinaryOp::COMPARE_GREATERTHANOREQUALTO:
		return SljitNativeIntegerCompareOp::GREATER_THAN_OR_EQUAL;
	default:
		throw InternalException("Unsupported SLJIT typed expression-tree comparison operator");
	}
}

} // namespace duckdb
