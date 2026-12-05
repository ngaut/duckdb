#include "duckdb/execution/execution_expression_table.hpp"

#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/common/types/hash.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector/unified_vector_format.hpp"
#include "duckdb/common/vector/vector_writer.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/planner/expression.hpp"

#include <cstring>

namespace duckdb {

bool ExecutionExpressionTable::Equals(const ExecutionExpressionTable &other) const {
	return minimum == other.minimum && count == other.count && value_type == other.value_type && values == other.values;
}

hash_t ExecutionExpressionTable::Hash() const {
	auto result = duckdb::Hash(minimum);
	result = CombineHash(result, duckdb::Hash(count));
	result = CombineHash(result, duckdb::Hash(static_cast<uint8_t>(value_type)));
	if (!values.empty()) {
		result = CombineHash(result, duckdb::Hash(const_char_ptr_cast(values.data()), values.size()));
	}
	return result;
}

ExecutionExpressionTabulation::ExecutionExpressionTabulation(unique_ptr<Expression> expression_p,
                                                             LogicalType input_type_p)
    : expression(std::move(expression_p)), input_type(std::move(input_type_p)) {
}

ExecutionExpressionTabulation::~ExecutionExpressionTabulation() {
}

bool ExecutionExpressionTabulation::Equals(const ExecutionExpressionTabulation &other) const {
	return input_type == other.input_type && expression->Equals(*other.expression);
}

string ExecutionExpressionTabulation::ToString() const {
	return expression->ToString();
}

template <class T>
static void WriteExecutionExpressionTableInputs(Vector &input, int64_t first, idx_t count) {
	auto data = FlatVector::ScatterWriter<T>(input);
	for (idx_t row = 0; row < count; row++) {
		data[row] = static_cast<T>(first + static_cast<int64_t>(row));
	}
}

static bool TryWriteExecutionExpressionTableInputs(Vector &input, int64_t first, idx_t count) {
	switch (input.GetType().InternalType()) {
	case PhysicalType::INT8:
		WriteExecutionExpressionTableInputs<int8_t>(input, first, count);
		return true;
	case PhysicalType::INT16:
		WriteExecutionExpressionTableInputs<int16_t>(input, first, count);
		return true;
	case PhysicalType::INT32:
		WriteExecutionExpressionTableInputs<int32_t>(input, first, count);
		return true;
	case PhysicalType::INT64:
		WriteExecutionExpressionTableInputs<int64_t>(input, first, count);
		return true;
	default:
		return false;
	}
}

shared_ptr<const ExecutionExpressionTable>
ExecutionExpressionTabulation::Tabulate(ClientContext &context, int64_t minimum, int64_t maximum) const {
	if (maximum < minimum ||
	    static_cast<uint64_t>(maximum) - static_cast<uint64_t>(minimum) >= static_cast<uint64_t>(MAX_ENTRIES)) {
		return nullptr;
	}
	const auto count = static_cast<idx_t>(static_cast<uint64_t>(maximum) - static_cast<uint64_t>(minimum)) + 1;
	lock_guard<mutex> guard(lock);
	if (last_table && last_table->minimum == minimum && last_table->count == count) {
		return last_table;
	}
	auto &result_type = expression->GetReturnType();
	const auto value_type = result_type.InternalType();
	if (!TypeIsConstantSize(value_type)) {
		return nullptr;
	}
	const auto width = GetTypeIdSize(value_type);
	auto table = make_shared_ptr<ExecutionExpressionTable>();
	table->minimum = minimum;
	table->count = count;
	table->value_type = value_type;
	table->values.resize(count * width);
	try {
		ExpressionExecutor executor(context, *expression);
		DataChunk input;
		input.Initialize(Allocator::Get(context), {input_type});
		for (idx_t offset = 0; offset < count; offset += STANDARD_VECTOR_SIZE) {
			const auto batch = MinValue<idx_t>(STANDARD_VECTOR_SIZE, count - offset);
			input.Reset();
			if (!TryWriteExecutionExpressionTableInputs(input.data[0], minimum + static_cast<int64_t>(offset), batch)) {
				return nullptr;
			}
			input.SetChildCardinality(batch);
			Vector result(result_type);
			executor.ExecuteExpression(input, result);
			UnifiedVectorFormat result_format;
			result.ToUnifiedFormat(result_format);
			for (idx_t row = 0; row < batch; row++) {
				const auto index = result_format.sel->get_index(row);
				if (!result_format.validity.RowIsValid(index)) {
					return nullptr;
				}
				memcpy(table->values.data() + (offset + row) * width, result_format.data + index * width, width);
			}
		}
		// the table expression of a NULL is the column's NULL
		input.Reset();
		input.data[0].SetValue(0, Value(input_type));
		input.SetChildCardinality(1);
		Vector result(result_type);
		executor.ExecuteExpression(input, result);
		if (!result.GetValue(0).IsNull()) {
			return nullptr;
		}
	} catch (std::exception &) {
		return nullptr;
	}
	last_table = std::move(table);
	return last_table;
}

} // namespace duckdb
