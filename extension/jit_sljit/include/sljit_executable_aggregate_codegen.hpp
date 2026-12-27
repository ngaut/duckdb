//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_executable_aggregate_codegen.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_preaggregated_primitive_update_codegen.hpp"
#include "sljit_region_executable.hpp"

namespace duckdb {

//! Whether the kernel of an ungrouped aggregate that takes the filter updates every aggregate in packed lanes
//! (SljitUngroupedUpdateRunsPacked), read from the plan before anything is compiled
bool SljitUngroupedRegionRunsPacked(const SljitNativeRegionExpressionPlan &filter,
                                    const SljitNativeAggregateUpdatePlan &aggregate);
//! The string matches of an update's predicate, if any, and payloads, numbered as its kernel numbers them, and the
//! sources they alone read
void SljitCollectStringMatchFacts(optional_ptr<const ExecutionExpressionIR> predicate,
                                  const vector<SljitNativeRegionExpressionPlan> &payloads, idx_t source_count,
                                  SljitCombinedSourceFacts &facts);
//! Takes the guard every payload shares, CASE WHEN g THEN v END (an aggregate FILTER), leaving v as the payload, or
//! returns nullptr: a row g does not keep adds to no aggregate, so g filters the rows of the whole update. A COUNT(*),
//! which counts every row, keeps the guard where it is
unique_ptr<ExecutionExpressionIR>
SljitTakeSharedAggregateGuard(vector<SljitNativeRegionExpressionPlan> &payloads,
                              const vector<ExecutionRegionAggregateInput> &aggregates);
bool SljitTryBuildFilteredAggregateUpdate(SljitExecutableRegionOp &filter_op, SljitExecutableRegionOp &aggregate_op,
                                          string &error, const vector<bool> &input_not_null,
                                          const vector<Value> &input_min_values, const vector<Value> &input_max_values);
//! An ungrouped aggregate's own kernel: the filtered aggregate kernel over every row
bool SljitTryBuildUngroupedAggregateKernel(SljitExecutableAggregateUpdate &aggregate_update, string &error,
                                           const vector<bool> &input_not_null);
void SljitBuildExecutableAggregateUpdateMetadata(const SljitNativeAggregateUpdatePlan &op,
                                                 SljitExecutableAggregateUpdate &executable,
                                                 const vector<bool> &input_not_null);
bool SljitBuildExecutableAggregateUpdatePayloadCode(const SljitNativeAggregateUpdatePlan &op,
                                                    SljitExecutableAggregateUpdate &executable, string &error,
                                                    const vector<bool> &input_not_null,
                                                    const vector<Value> &input_min_values,
                                                    const vector<Value> &input_max_values);
void SljitPlanExecutablePrimitiveRunUpdate(const SljitNativeAggregateUpdatePlan &op,
                                           SljitExecutableAggregateUpdate &executable);
//! Plans the payload stage of an aggregate whose payloads are not all input columns, for the reductions that read lane
//! vectors
void SljitPlanExecutableAggregatePayloadStage(const SljitNativeAggregateUpdatePlan &op,
                                              SljitExecutableAggregateUpdate &executable);
SljitNativePrimitiveRunFunction
SljitEnsureExecutablePrimitiveRunUpdate(ExecutionRegionRuntime &runtime, SljitExecutablePrimitiveRunUpdate &run_update,
                                        PhysicalType group_source_type, PhysicalType group_output_type,
                                        ExecutionRowPointerGroupKeyCastKind group_cast_kind, bool payload_nullable,
                                        bool shared_payload_validity);
SljitNativePrimitiveRunFunction SljitEnsureExecutableFusedAffineRunUpdate(
    ExecutionRegionRuntime &runtime, SljitExecutablePrimitiveRunUpdate &primitive_run_update,
    const SljitExecutableFusedAffineRunUpdate &affine_run_update, PhysicalType group_source_type,
    PhysicalType group_output_type, ExecutionRowPointerGroupKeyCastKind group_cast_kind, bool payload_nullable);

} // namespace duckdb
