//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_native_runtime.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_function_types.hpp"
#include "sljit_native_function_runtime.hpp"
#include "sljit_native_types.hpp"

#include "duckdb/common/types/data_chunk.hpp"

namespace duckdb {

const_data_ptr_t NativeIntegerSourceData(UnifiedVectorFormat &format, SljitNativeIntegerKind kind);
data_ptr_t NativeIntegerResultData(Vector &result, SljitNativeIntegerKind kind);
const_data_ptr_t NativeSignedIntegerSourceData(UnifiedVectorFormat &format, SljitNativeSignedIntegerWidth width);

} // namespace duckdb
