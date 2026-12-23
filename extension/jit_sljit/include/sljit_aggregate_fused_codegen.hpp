//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_aggregate_fused_codegen.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_aggregate_payload_descriptor.hpp"
#include "sljit_codegen_internal.hpp"
#include "sljit_region_plan.hpp"
#include "sljit_typed_expression_plan.hpp"

namespace duckdb {

void EmitLoadFusedAggregateExecuteIndex(struct sljit_compiler *compiler, bool direct_logical_index = false);
void EmitLoadFusedAggregateSourceIndex(struct sljit_compiler *compiler, sljit_sw source_sel_array_offset,
                                       idx_t lane_idx, sljit_s32 target_reg, bool use_common_source_selection = false);
struct sljit_jump *EmitFusedAggregateJumpIfValidityNull(struct sljit_compiler *compiler, sljit_sw validity_array_offset,
                                                        idx_t lane_idx, sljit_s32 index_reg);
void EmitLoadFusedAggregateIntegerData(struct sljit_compiler *compiler, sljit_sw source_data_array_offset,
                                       idx_t lane_idx, SljitNativeIntegerKind kind, sljit_s32 index_reg,
                                       sljit_s32 target_reg);
void EmitLoadFusedAggregateHugeintData(struct sljit_compiler *compiler, sljit_sw source_data_array_offset,
                                       idx_t lane_idx, sljit_s32 index_reg, sljit_s32 lower_target_reg,
                                       sljit_s32 upper_target_reg);
void EmitLoadFusedAggregateDoubleData(struct sljit_compiler *compiler, sljit_sw source_data_array_offset,
                                      idx_t lane_idx, sljit_s32 index_reg, sljit_s32 target_freg);
//! Resolves the row's index into the payload's source in R1 and jumps when the source is NULL there
sljit_jump *EmitJumpIfFusedAggregateReferenceNull(struct sljit_compiler *compiler,
                                                  const SljitNativeRegionExpressionPlan &payload,
                                                  bool use_source_selection, sljit_s32 direct_index_reg);
//! The row's value in R2 (a 128-bit value's words in R2 and R3), or the jump it takes when check_validity finds it NULL
sljit_jump *
EmitLoadFusedAggregateReferenceValue(struct sljit_compiler *compiler, const SljitAggregatePayloadDescriptor &descriptor,
                                     const SljitNativeRegionExpressionPlan &payload, bool use_source_selection,
                                     bool check_validity, sljit_s32 direct_index_reg,
                                     const vector<SljitTypedExpressionTreeLoopHoist> *data_hoists = nullptr);

bool SljitAggregateTypedPayloadPlanSupported(const SljitTypedExpressionTreePlan &payload_plan,
                                             const SljitAggregatePayloadDescriptor &descriptor);
//! A valid payload value of the row at index_reg updates its aggregate's state at S4, for every primitive kind the
//! fused grouped updates accept (SljitFusedGroupedPrimitiveAggregatePayloadSupported)
void EmitSljitGroupedFusedValidPayloadUpdate(struct sljit_compiler *compiler,
                                             const SljitAggregatePayloadDescriptor &descriptor,
                                             const SljitNativeRegionExpressionPlan &payload, idx_t payload_idx,
                                             idx_t state_offset, sljit_s32 index_reg);
bool SljitFusedGroupedPrimitiveAggregatePayloadSupported(const SljitNativeRegionExpressionPlan &payload,
                                                         const ExecutionRegionAggregateInput &aggregate,
                                                         const ExecutionRegionAggregateContract &contract);
bool SljitFusedGroupedAggregatePayloadSupported(const SljitNativeRegionExpressionPlan &payload,
                                                const ExecutionRegionAggregateInput &aggregate,
                                                const ExecutionRegionAggregateContract &contract,
                                                SljitAggregatePayloadDescriptor *descriptor = nullptr);
//! SljitFusedGroupedAggregatePayloadSupported, a DOUBLE or 128-bit column's sum, and COUNT of a column or a typed tree
bool SljitPerfectHashAggregatePayloadSupported(const SljitNativeRegionExpressionPlan &payload,
                                               const ExecutionRegionAggregateInput &aggregate,
                                               const ExecutionRegionAggregateContract &contract);

} // namespace duckdb
