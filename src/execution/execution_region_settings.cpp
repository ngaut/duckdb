#include "duckdb/execution/execution_region_settings.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/settings.hpp"
#include "execution_region_decision.hpp"

namespace duckdb {

bool ExecutionRegionSettings::Enabled(ClientContext &context) {
	return Settings::Get<EnableJitSetting>(context);
}

bool ExecutionRegionSettings::DumpIR(ClientContext &context) {
	return Settings::Get<JitDumpIrSetting>(context);
}

bool ExecutionRegionSettings::DebugForceEntryDefer(ClientContext &context) {
	return Settings::Get<JitDebugForceEntryDeferSetting>(context);
}

bool ExecutionRegionSettings::TraceDecisions(ClientContext &context) {
	return Settings::Get<JitTraceDecisionsSetting>(context);
}

bool ExecutionRegionSettings::TraceRuntime(ClientContext &context) {
	return Settings::Get<JitTraceRuntimeSetting>(context) || context.QueryProfilerIsExplainAnalyze();
}

bool ExecutionRegionSettings::MeasureNativeLegs(ClientContext &context) {
	return Policy(context) != ExecutionRegionPolicyMode::GENERATED &&
	       Settings::Get<JitMeasureNativeLegsSetting>(context);
}

bool ExecutionRegionSettings::TraceVectorizedBaseline(ClientContext &context) {
	return Settings::Get<JitTraceVectorizedBaselineSetting>(context);
}

bool ExecutionRegionSettings::ShouldRecordDetailedTelemetry(ClientContext &context) {
	return TraceDecisions(context) || DumpIR(context);
}

bool ExecutionRegionSettings::ShouldRecordDecisionTelemetry(ClientContext &context) {
	if (ShouldRecordDetailedTelemetry(context)) {
		return true;
	}
	if (context.QueryProfilerAcceptsExecutionRegionEvents() && context.QueryProfilerIsExplainAnalyze()) {
		return true;
	}
	return EventLogSize(*context.db) > 0;
}

idx_t ExecutionRegionSettings::EventLogSize(DatabaseInstance &db) {
	return Settings::Get<JitEventLogSizeSetting>(db);
}

string ExecutionRegionSettings::RequestedBackend(ClientContext &context) {
	return Settings::Get<JitBackendSetting>(context);
}

ExecutionRegionPolicyMode ExecutionRegionSettings::Policy(ClientContext &context) {
	auto policy = Settings::Get<JitPolicySetting>(context);
	if (StringUtil::CIEquals(policy, "auto")) {
		return ExecutionRegionPolicyMode::AUTO;
	}
	if (StringUtil::CIEquals(policy, "generated")) {
		return ExecutionRegionPolicyMode::GENERATED;
	}
	if (StringUtil::CIEquals(policy, "off")) {
		return ExecutionRegionPolicyMode::OFF;
	}
	throw InvalidInputException("Invalid execution region policy \"%s\"", policy);
}

ExecutionRegionFilterPlacement ExecutionRegionSettings::FilterPlacement(ClientContext &context) {
	auto placement = Settings::Get<JitFilterPlacementSetting>(context);
	if (StringUtil::CIEquals(placement, "auto")) {
		return ExecutionRegionFilterPlacement::AUTO;
	}
	if (StringUtil::CIEquals(placement, "generated")) {
		return ExecutionRegionFilterPlacement::GENERATED;
	}
	if (StringUtil::CIEquals(placement, "storage")) {
		return ExecutionRegionFilterPlacement::STORAGE;
	}
	throw InvalidInputException("Invalid execution region filter placement \"%s\"", placement);
}

ExecutionRegionQuerySettings ExecutionRegionQuerySettings::Read(ClientContext &context) {
	ExecutionRegionQuerySettings result;
	result.enabled = ExecutionRegionSettings::Enabled(context);
	if (!result.enabled) {
		return result;
	}
	result.policy = ExecutionRegionSettings::Policy(context);
	result.dump_ir = ExecutionRegionSettings::DumpIR(context);
	result.trace_vectorized_baseline = ExecutionRegionSettings::TraceVectorizedBaseline(context);
	result.record_detailed_telemetry = ExecutionRegionSettings::ShouldRecordDetailedTelemetry(context);
	result.record_decision_telemetry = ExecutionRegionSettings::ShouldRecordDecisionTelemetry(context);
	result.requested_backend = ExecutionRegionSettings::RequestedBackend(context);
	result.requested_backend_is_auto = StringUtil::CIEquals(result.requested_backend, "auto");
	if (result.policy != ExecutionRegionPolicyMode::OFF) {
		result.cost_parameters = BuildPhysicalRunnerCostParameters(context);
	}
	return result;
}

} // namespace duckdb
