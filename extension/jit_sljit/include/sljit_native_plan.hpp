//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_native_plan.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_native_types.hpp"

namespace duckdb {

bool TryGetNativeSignedIntegerWidth(const ExecutionExpressionIR &node, SljitNativeSignedIntegerWidth &width);

bool TryGetNativeIntegerCompareOp(ExecutionExpressionBinaryOp op, SljitNativeIntegerCompareOp &compare_op);
bool TryReadNativeIntegerCompareConstant(const ExecutionExpressionIR &root, SljitNativeIntegerCompareOp &compare_op,
                                         SljitNativeIntegerKind &kind, idx_t &source_index, int64_t &constant_value,
                                         bool &constant_on_left);
//! The chain of bound casts rooted at root, innermost first
SljitIntegerCastChain ReadNativeIntegerCastChain(const ExecutionExpressionIR &root);
bool TryReadNativeStringSubstringReference(const ExecutionExpressionIR &root, idx_t &source_index,
                                           idx_t &substring_length);

} // namespace duckdb
