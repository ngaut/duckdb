#include "duckdb/execution/execution_region_manager.hpp"
#include "duckdb/function/table/system_functions.hpp"
#include "duckdb/main/client_context.hpp"

namespace duckdb {

struct DuckDBJitClearData : public GlobalTableFunctionState {
	bool returned = false;
};

static unique_ptr<FunctionData> DuckDBJitClearBind(ClientContext &context, TableFunctionBindInput &input,
                                                   vector<LogicalType> &return_types, vector<Identifier> &names) {
	names.emplace_back("Success");
	return_types.emplace_back(LogicalType::BOOLEAN);
	return nullptr;
}

template <void (ExecutionRegionManager::*CLEAR)()>
static unique_ptr<GlobalTableFunctionState> DuckDBJitClearInit(ClientContext &context, TableFunctionInitInput &input) {
	ExecutionRegionSuppressionGuard guard(context);
	(ExecutionRegionManager::Get(context).*CLEAR)();
	return make_uniq<DuckDBJitClearData>();
}

static void DuckDBJitClearFunction(ClientContext &context, TableFunctionInput &data_p, DataChunk &output) {
	auto &data = data_p.global_state->Cast<DuckDBJitClearData>();
	if (data.returned) {
		return;
	}
	output.data[0].Append(Value::BOOLEAN(true));
	data.returned = true;
}

template <void (ExecutionRegionManager::*CLEAR)()>
static void RegisterJitClearFunction(BuiltinFunctions &set, const char *name) {
	auto function = TableFunction(name, {}, DuckDBJitClearFunction, DuckDBJitClearBind, DuckDBJitClearInit<CLEAR>);
	function.suppress_compiled_execution = true;
	set.AddFunction(function);
}

void DuckDBJitClearFun::RegisterFunction(BuiltinFunctions &set) {
	RegisterJitClearFunction<&ExecutionRegionManager::ClearArtifacts>(set, "duckdb_jit_clear_artifacts");
	RegisterJitClearFunction<&ExecutionRegionManager::ClearCounters>(set, "duckdb_jit_clear_counters");
	RegisterJitClearFunction<&ExecutionRegionManager::ClearEvents>(set, "duckdb_jit_clear_events");
}

} // namespace duckdb
