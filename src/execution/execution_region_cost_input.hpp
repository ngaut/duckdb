//===----------------------------------------------------------------------===//
//                         DuckDB
//
// execution_region_cost_input.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/planner/cost_model.hpp"

namespace duckdb {

class Pipeline;
struct ExecutionRegionCandidate;
struct ExecutionRegionLoweringPlan;

PhysicalRunnerCostInput BuildExecutionRegionCandidateCostInput(const ExecutionRegionCandidate &candidate);
PhysicalRunnerCostInput BuildExecutionRegionCandidateCostInput(const ExecutionRegionCandidate &candidate,
                                                               const ExecutionRegionLoweringPlan &lowering_plan);
PhysicalRunnerCostInput
BuildExecutionRegionPipelineCandidateUpperBoundCostInput(const PhysicalRunnerCostInput &pipeline_input);
enum class ExecutionRegionPipelineCostInputStatus : uint8_t { UNSUPPORTED, SMALL_SOURCE, COMPLETE };

//! The cost input of a whole pipeline. Given cost parameters, the walk stops after the source when the cost model
//! rejects that source alone (SMALL_SOURCE): the operators behind it are never costed.
ExecutionRegionPipelineCostInputStatus
BuildExecutionRegionPipelineCostInput(Pipeline &pipeline, PhysicalRunnerCostInput &cost_input,
                                      optional_ptr<const PhysicalRunnerCostParameters> small_source_parameters);
bool ExecutionRegionPipelineHasNonProducingSource(Pipeline &pipeline);

} // namespace duckdb
