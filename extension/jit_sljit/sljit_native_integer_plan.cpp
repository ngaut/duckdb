//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_native_integer_plan.cpp
//
//
//===----------------------------------------------------------------------===//

#include "sljit_native_integer_plan.hpp"

#include "sljit_native_integer_plan_helpers.hpp"
#include "sljit_native_util.hpp"

#include "duckdb/common/exception.hpp"

#include <algorithm>

namespace duckdb {

bool TryGetNativeSignedIntegerWidth(const ExecutionExpressionIR &node, SljitNativeSignedIntegerWidth &width) {
	return TryGetNativeSignedIntegerWidth(node.return_type.id(), node.physical_type, width);
}

bool TryGetNativeIntegerCompareOp(ExecutionExpressionBinaryOp op, SljitNativeIntegerCompareOp &compare_op) {
	switch (op) {
	case ExecutionExpressionBinaryOp::COMPARE_EQUAL:
		compare_op = SljitNativeIntegerCompareOp::EQUAL;
		return true;
	case ExecutionExpressionBinaryOp::COMPARE_NOTEQUAL:
		compare_op = SljitNativeIntegerCompareOp::NOT_EQUAL;
		return true;
	case ExecutionExpressionBinaryOp::COMPARE_LESSTHAN:
		compare_op = SljitNativeIntegerCompareOp::LESS_THAN;
		return true;
	case ExecutionExpressionBinaryOp::COMPARE_GREATERTHAN:
		compare_op = SljitNativeIntegerCompareOp::GREATER_THAN;
		return true;
	case ExecutionExpressionBinaryOp::COMPARE_LESSTHANOREQUALTO:
		compare_op = SljitNativeIntegerCompareOp::LESS_THAN_OR_EQUAL;
		return true;
	case ExecutionExpressionBinaryOp::COMPARE_GREATERTHANOREQUALTO:
		compare_op = SljitNativeIntegerCompareOp::GREATER_THAN_OR_EQUAL;
		return true;
	default:
		return false;
	}
}

bool TryReadNativeIntegerCompareConstant(const ExecutionExpressionIR &root, SljitNativeIntegerCompareOp &compare_op,
                                         SljitNativeIntegerKind &kind, idx_t &source_index, int64_t &constant_value,
                                         bool &constant_on_left) {
	if (root.kind != ExecutionExpressionIRKind::BINARY || root.return_type.id() != LogicalTypeId::BOOLEAN ||
	    !root.left || !root.right || !TryGetNativeIntegerCompareOp(root.binary_op, compare_op)) {
		return false;
	}
	SljitNativeIntegerKind candidate_kind;
	if (TryReadNativeComparableReferenceConstant(*root.left, *root.right, candidate_kind, source_index,
	                                             constant_value)) {
		kind = candidate_kind;
		constant_on_left = false;
		return true;
	}
	if (!TryReadNativeComparableReferenceConstant(*root.right, *root.left, candidate_kind, source_index,
	                                              constant_value)) {
		return false;
	}
	kind = candidate_kind;
	constant_on_left = true;
	return true;
}

SljitIntegerCastChain ReadNativeIntegerCastChain(const ExecutionExpressionIR &root) {
	SljitIntegerCastChain chain;
	reference<const ExecutionExpressionIR> node(root);
	while (node.get().kind == ExecutionExpressionIRKind::CAST) {
		auto &cast = node.get();
		D_ASSERT(cast.left);
		chain.steps.push_back({cast.return_type, cast.query_location, cast.cast_source_alias, cast.cast_error_binding,
		                       cast.value_preserving_cast});
		node = *cast.left;
	}
	chain.source_type = node.get().return_type;
	std::reverse(chain.steps.begin(), chain.steps.end());
	return chain;
}

static bool TryGetNativeSignedIntegerConstant(const ExecutionExpressionIR &node, SljitNativeSignedIntegerWidth width,
                                              int64_t &constant_value, bool &constant_is_null) {
	if (node.kind != ExecutionExpressionIRKind::CONSTANT) {
		return false;
	}
	constant_is_null = node.constant.IsNull();
	if (constant_is_null) {
		constant_value = 0;
		return true;
	}
	switch (width) {
	case SljitNativeSignedIntegerWidth::INT8:
		constant_value = node.constant.GetValue<int8_t>();
		return true;
	case SljitNativeSignedIntegerWidth::INT16:
		constant_value = node.constant.GetValue<int16_t>();
		return true;
	case SljitNativeSignedIntegerWidth::INT32:
		constant_value = node.constant.GetValue<int32_t>();
		return true;
	case SljitNativeSignedIntegerWidth::INT64:
		constant_value = node.constant.GetValue<int64_t>();
		return true;
	default:
		throw InternalException("Unknown SLJIT native signed integer width");
	}
}

} // namespace duckdb
