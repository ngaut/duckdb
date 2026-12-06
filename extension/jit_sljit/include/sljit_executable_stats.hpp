//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_executable_stats.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_executable_range_analysis.hpp"
#include "sljit_region_plan.hpp"

namespace duckdb {

//! Whether the statistics of an integer cast's source prove every value fits the target type: the cast then never fails
//! and keeps distinct values distinct
bool SljitIntegerCastStatsFitTarget(const SljitNativeRegionExpressionPlan &expr, const vector<Value> &input_min_values,
                                    const vector<Value> &input_max_values);

void SljitUpdateExecutableCurrentNotNull(const SljitNativeRegionOpPlan &op, vector<bool> &current_not_null);
vector<bool> SljitBuildExecutableOutputNotNull(const SljitNativeRegionOpPlan &op, const vector<bool> &input_not_null);
void SljitUpdateExecutableCurrentDistinctCounts(const SljitNativeRegionOpPlan &op,
                                                vector<idx_t> &current_distinct_counts,
                                                const vector<Value> &current_min_values,
                                                const vector<Value> &current_max_values);
void SljitUpdateExecutableCurrentDistinctReserveCounts(const SljitNativeRegionOpPlan &op,
                                                       vector<idx_t> &current_distinct_reserve_counts,
                                                       const vector<idx_t> &current_distinct_counts,
                                                       const vector<Value> &current_min_values,
                                                       const vector<Value> &current_max_values);
bool SljitTryGetHashJoinRHSOutputConditionIndex(const ExecutionRegionHashJoinContract &contract, idx_t rhs_output_idx,
                                                idx_t &condition_idx);
bool SljitTryGetHashJoinProbeKeyInputIndex(const SljitNativeRegionOpPlan &op, idx_t condition_idx, idx_t &input_idx);
void SljitUpdateExecutableCurrentRanges(const SljitNativeRegionOpPlan &op, vector<Value> &current_min_values,
                                        vector<Value> &current_max_values);
//! The ranges of a plan's tree sources: the tree's i-th reference reads input column expression_tree_source_indices[i]
void SljitExpressionPlanSourceRanges(const SljitNativeRegionExpressionPlan &expr, const vector<Value> &input_min_values,
                                     const vector<Value> &input_max_values, vector<Value> &min_values,
                                     vector<Value> &max_values);
//! The range of a node of a plan's tree over the plan's input ranges
bool SljitExecutableExpressionPlanRange(const SljitNativeRegionExpressionPlan &expr, const ExecutionExpressionIR &node,
                                        const vector<Value> &input_min_values, const vector<Value> &input_max_values,
                                        SljitExecutableInt128Range &result);
//! A checked sum, difference or product of the plan's tree whose result the inputs' statistics bound inside the range
//! its check guards cannot fail: it runs unchecked
void SljitElideStatsProvenChecks(SljitNativeRegionExpressionPlan &expr, const vector<Value> &input_min_values,
                                 const vector<Value> &input_max_values);

} // namespace duckdb
