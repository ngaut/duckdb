//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_native_function_runtime.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_loop_version.hpp"
#include "sljit_native_types.hpp"

#include <exception>

namespace duckdb {

template <class INPUT>
static void SljitTakeLoopVersions(INPUT &) {
}

static void SljitTakeLoopVersions(SljitNativeVectorInput &native_input) {
	if (sljit_loop_version_scopes.load(std::memory_order_relaxed)) {
		SljitNoteLoopVersions(native_input.loop_versions);
	}
}

template <class FUNCTION, class INPUT>
static void SljitExecuteNativeFunction(FUNCTION function, INPUT &native_input) {
	function(&native_input);
	SljitTakeLoopVersions(native_input);
	if (native_input.error) {
		std::rethrow_exception(native_input.error);
	}
}

} // namespace duckdb
