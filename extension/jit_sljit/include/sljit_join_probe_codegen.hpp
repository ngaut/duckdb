//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_join_probe_codegen.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_function_types.hpp"
#include "sljit_hash_join_runtime.hpp"
#include "sljit_region_plan.hpp"

#include "duckdb/execution/execution_region_telemetry.hpp"

namespace duckdb {

unique_ptr<ExecutionRegionCodeHandle> BuildSljitPerfectHashJoinProbe(const SljitNativeHashJoinProbePlan &plan,
                                                                     SljitNativePerfectHashJoinProbeFunction &function,
                                                                     string &error);

} // namespace duckdb
