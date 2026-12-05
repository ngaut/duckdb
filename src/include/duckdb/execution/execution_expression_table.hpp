//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/execution_expression_table.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/types.hpp"

namespace duckdb {

class ClientContext;
class Expression;

//! The values of an expression of one integer column over a range of the column's values: entry i holds the value at
//! minimum + i, in the expression's physical layout
struct ExecutionExpressionTable {
	int64_t minimum = 0;
	idx_t count = 0;
	PhysicalType value_type = PhysicalType::INVALID;
	vector<data_t> values;

	bool Equals(const ExecutionExpressionTable &other) const;
	hash_t Hash() const;
};

//! A deterministic expression of one integer column whose values DuckDB computes once over the range the column's
//! statistics give, so that a backend reads them from a table instead of computing them per row
class ExecutionExpressionTabulation {
public:
	//! expression reads its one column as reference 0, of input_type
	ExecutionExpressionTabulation(unique_ptr<Expression> expression, LogicalType input_type);
	~ExecutionExpressionTabulation();

	//! The most values a table holds
	static constexpr idx_t MAX_ENTRIES = idx_t(1) << 16;

	//! The table over [minimum, maximum]: nullptr when the range holds more than MAX_ENTRIES values, or the expression
	//! raises an error or yields NULL for one of them, or yields a value for NULL (a table entry is never NULL, so the
	//! table expression is NULL exactly where its column is)
	shared_ptr<const ExecutionExpressionTable> Tabulate(ClientContext &context, int64_t minimum, int64_t maximum) const;

	const LogicalType &InputType() const {
		return input_type;
	}
	bool Equals(const ExecutionExpressionTabulation &other) const;
	string ToString() const;

private:
	unique_ptr<Expression> expression;
	LogicalType input_type;
	//! The last table: the planner asks once per region for the same range
	mutable mutex lock;
	mutable shared_ptr<const ExecutionExpressionTable> last_table;
};

} // namespace duckdb
