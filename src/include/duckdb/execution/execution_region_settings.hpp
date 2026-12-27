//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/execution_region_settings.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/execution/execution_region_common.hpp"
#include "duckdb/planner/cost_model.hpp"

namespace duckdb {

class ClientContext;
class DatabaseInstance;

class ExecutionRegionSettings {
public:
	static bool Enabled(ClientContext &context);
	static bool DumpIR(ClientContext &context);
	static bool DebugForceEntryDefer(ClientContext &context);
	static bool TraceDecisions(ClientContext &context);
	static bool TraceRuntime(ClientContext &context);
	static bool MeasureNativeLegs(ClientContext &context);
	static bool TraceVectorizedBaseline(ClientContext &context);
	static bool ShouldRecordDetailedTelemetry(ClientContext &context);
	static bool ShouldRecordDecisionTelemetry(ClientContext &context);
	static idx_t EventLogSize(DatabaseInstance &db);
	static string RequestedBackend(ClientContext &context);
	static ExecutionRegionPolicyMode Policy(ClientContext &context);
	static ExecutionRegionFilterPlacement FilterPlacement(ClientContext &context);
};

//! The execution-region settings one query plans its pipelines with. Settings do not change while a query executes,
//! so its executor reads them once.
struct ExecutionRegionQuerySettings {
	bool enabled = false;
	ExecutionRegionPolicyMode policy = ExecutionRegionPolicyMode::OFF;
	bool dump_ir = false;
	bool trace_vectorized_baseline = false;
	bool record_detailed_telemetry = false;
	bool record_decision_telemetry = false;
	string requested_backend;
	bool requested_backend_is_auto = true;
	//! Read only for a query that plans (enabled, policy not off)
	PhysicalRunnerCostParameters cost_parameters;

	static ExecutionRegionQuerySettings Read(ClientContext &context);
};

} // namespace duckdb
