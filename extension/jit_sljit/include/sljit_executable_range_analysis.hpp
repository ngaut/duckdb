#pragma once

#include "sljit_region_plan.hpp"

#include "duckdb/common/types/hugeint.hpp"

namespace duckdb {

struct SljitExecutableInt128Range {
	hugeint_t min;
	hugeint_t max;
	LogicalType type;
};

bool SljitExecutableValueToHugeint(const Value &value, const LogicalType &expected_type, hugeint_t &result);
bool SljitExecutableExpressionTreeRange(const ExecutionExpressionIR &node, const vector<Value> &input_min_values,
                                        const vector<Value> &input_max_values, SljitExecutableInt128Range &result);
//! The value of `type` that stores `input`: false when it does not fit, or `type` is no integer, DATE or DECIMAL (a
//! TIMESTAMP's range is a range of its stored integers, but no statistic of that type is built from one)
bool SljitExecutableRangeValue(const LogicalType &type, const hugeint_t &input, Value &result);

} // namespace duckdb
