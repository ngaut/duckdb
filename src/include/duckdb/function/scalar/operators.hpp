//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/function/scalar/operators.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/function/function_set.hpp"
#include "duckdb/function/scalar_function.hpp"
#include "duckdb/function/built_in_functions.hpp"

namespace duckdb {

struct AddFunction {
	static ScalarFunction GetFunction(const LogicalType &type);
	static ScalarFunction GetFunction(const LogicalType &left_type, const LogicalType &right_type);
};

struct SubtractFunction {
	static ScalarFunction GetFunction(const LogicalType &type);
	static ScalarFunction GetFunction(const LogicalType &left_type, const LogicalType &right_type);
};

struct FloatDivideFunction {
	//! Whether the bound FLOAT or DOUBLE division is IEEE 754's, where a zero divisor makes infinity or NaN: with
	//! ieee_floating_point_ops off it checks the divisor and raises an error or makes NULL instead
	static bool IsIEEE(const BoundScalarFunction &function);
};

} // namespace duckdb
