//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_native_string_plan.cpp
//
//
//===----------------------------------------------------------------------===//

#include "sljit_native_string_plan.hpp"

#include "duckdb/common/types/value.hpp"

namespace duckdb {

bool TryReadNativeStringMatchConstant(const ExecutionExpressionIR &root, ExecutionExpressionIntrinsicKind intrinsic,
                                      idx_t &source_index, string &constant) {
	if (root.kind != ExecutionExpressionIRKind::INTRINSIC || root.intrinsic != intrinsic ||
	    root.return_type.id() != LogicalTypeId::BOOLEAN || root.children.size() != 2 || !root.children[0] ||
	    !root.children[1] || root.children[0]->kind != ExecutionExpressionIRKind::REFERENCE ||
	    root.children[0]->return_type.id() != LogicalTypeId::VARCHAR ||
	    root.children[1]->kind != ExecutionExpressionIRKind::CONSTANT ||
	    root.children[1]->return_type.id() != LogicalTypeId::VARCHAR || root.children[1]->constant.IsNull()) {
		return false;
	}
	source_index = root.children[0]->ref_index;
	constant = StringValue::Get(root.children[1]->constant);
	return true;
}

bool SljitNativeLikePatternIsPercentOnly(const string &pattern) {
	for (auto character : pattern) {
		if (character == '_') {
			return false;
		}
	}
	return true;
}

static bool IsNativeAsciiString(const string &value);

static bool TryReadNativeStringReferenceMaybeNullConstant(const ExecutionExpressionIR &reference,
                                                          const ExecutionExpressionIR &constant_node,
                                                          idx_t &source_index, string &constant,
                                                          bool &constant_is_null) {
	if (reference.kind != ExecutionExpressionIRKind::REFERENCE ||
	    reference.return_type.id() != LogicalTypeId::VARCHAR ||
	    constant_node.kind != ExecutionExpressionIRKind::CONSTANT ||
	    constant_node.return_type.id() != LogicalTypeId::VARCHAR) {
		return false;
	}
	source_index = reference.ref_index;
	constant.clear();
	constant_is_null = constant_node.constant.IsNull();
	if (constant_is_null) {
		return true;
	}
	constant = StringValue::Get(constant_node.constant);
	return IsNativeAsciiString(constant);
}

bool TryReadNativeStringCompareConstant(const ExecutionExpressionIR &root, SljitNativeIntegerCompareOp &compare_op,
                                        idx_t &source_index, string &constant) {
	if (root.kind != ExecutionExpressionIRKind::BINARY || root.return_type.id() != LogicalTypeId::BOOLEAN ||
	    !root.left || !root.right || !TryGetNativeIntegerCompareOp(root.binary_op, compare_op)) {
		return false;
	}
	bool constant_is_null;
	if (TryReadNativeStringReferenceMaybeNullConstant(*root.left, *root.right, source_index, constant,
	                                                  constant_is_null)) {
		return !constant_is_null;
	}
	if (TryReadNativeStringReferenceMaybeNullConstant(*root.right, *root.left, source_index, constant,
	                                                  constant_is_null)) {
		compare_op = FlipNativeIntegerCompareOp(compare_op);
		return !constant_is_null;
	}
	return false;
}

static bool TryReadNativeInt64Constant(const ExecutionExpressionIR &node, int64_t &value) {
	if (node.kind != ExecutionExpressionIRKind::CONSTANT || node.constant.IsNull() || !node.return_type.IsIntegral()) {
		return false;
	}
	auto cast_value = node.constant.DefaultTryCastAs(LogicalType::BIGINT);
	if (!cast_value || cast_value->IsNull()) {
		return false;
	}
	value = cast_value->GetValue<int64_t>();
	return true;
}

static bool IsNativeAsciiString(const string &value) {
	for (auto character : value) {
		if (static_cast<unsigned char>(character) >= 0x80) {
			return false;
		}
	}
	return true;
}

bool TryReadNativeStringSubstringReference(const ExecutionExpressionIR &substring, idx_t &source_index,
                                           idx_t &substring_length) {
	if (substring.kind != ExecutionExpressionIRKind::INTRINSIC ||
	    substring.intrinsic != ExecutionExpressionIntrinsicKind::STRING_SUBSTRING ||
	    substring.return_type.id() != LogicalTypeId::VARCHAR || substring.children.size() != 3 ||
	    !substring.children[0] || !substring.children[1] || !substring.children[2] ||
	    substring.children[0]->kind != ExecutionExpressionIRKind::REFERENCE ||
	    substring.children[0]->return_type.id() != LogicalTypeId::VARCHAR) {
		return false;
	}

	int64_t start;
	int64_t length;
	if (!TryReadNativeInt64Constant(*substring.children[1], start) ||
	    !TryReadNativeInt64Constant(*substring.children[2], length) || start != 1 || length < 0 ||
	    static_cast<uint64_t>(length) > NumericLimits<idx_t>::Maximum()) {
		return false;
	}

	source_index = substring.children[0]->ref_index;
	substring_length = UnsafeNumericCast<idx_t>(length);
	return true;
}

static bool TryReadNativeSubstringConstant(const ExecutionExpressionIR &substring,
                                           const ExecutionExpressionIR &constant, idx_t &source_index,
                                           idx_t &substring_length, string &value) {
	if (!TryReadNativeStringSubstringReference(substring, source_index, substring_length) ||
	    constant.kind != ExecutionExpressionIRKind::CONSTANT || constant.return_type.id() != LogicalTypeId::VARCHAR ||
	    constant.constant.IsNull()) {
		return false;
	}
	value = StringValue::Get(constant.constant);
	return value.size() == substring_length && IsNativeAsciiString(value);
}

static bool TryReadNativeSubstringEqualConstant(const ExecutionExpressionIR &root, idx_t &source_index,
                                                idx_t &substring_length, string &constant) {
	if (root.kind != ExecutionExpressionIRKind::BINARY ||
	    root.binary_op != ExecutionExpressionBinaryOp::COMPARE_EQUAL || !root.left || !root.right) {
		return false;
	}
	return TryReadNativeSubstringConstant(*root.left, *root.right, source_index, substring_length, constant) ||
	       TryReadNativeSubstringConstant(*root.right, *root.left, source_index, substring_length, constant);
}

} // namespace duckdb
