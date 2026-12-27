//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_aggregate_typed_payload_codegen.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_aggregate_payload_descriptor.hpp"
#include "sljit_codegen_internal.hpp"
#include "sljit_region_plan.hpp"
#include "sljit_typed_expression_plan.hpp"

namespace duckdb {

enum class SljitAggregateExpressionIndexMode : uint8_t { FLAT, LOGICAL, SELECTED };

struct SljitSharedBinaryPayloadLane {
	bool matched = false;
	bool use_base_directly = false;
	bool base_on_left = true;
	const ExecutionExpressionIR *root = nullptr;
	const ExecutionExpressionIR *other_value = nullptr;
};

struct SljitSharedBinaryPayloadPlan {
	const ExecutionExpressionIR *base = nullptr;
	vector<SljitSharedBinaryPayloadLane> lanes;
	idx_t saved_node_count = 0;

	bool Enabled() const {
		return base != nullptr;
	}
};

struct SljitFusedAggregateCodegenPlan {
	vector<SljitTypedExpressionTreePlan> payloads;
	vector<SljitAggregatePayloadDescriptor> payload_descriptors;
	idx_t tree_node_count = 0;
	bool fast_path_supported = false;
	//! a sum's payload yields NULL for some rows without NULLs (a CASE result), which then leave its state alone
	bool payloads_exit_null = false;
	bool conditional_shared_payload = false;
	idx_t conditional_lane = 0;
	idx_t shared_lane = 0;
	const ExecutionExpressionIR *shared_value = nullptr;
	SljitSharedBinaryPayloadPlan shared_binary;
};

void TryBuildSljitSharedBinaryPayloadPlan(const vector<SljitNativeRegionExpressionPlan> &payloads,
                                          const vector<SljitAggregatePayloadDescriptor> &descriptors,
                                          SljitSharedBinaryPayloadPlan &result);
//! Whether, and how, a kernel updates the aggregate with the payload: the one rule of the planner and the kernels. A
//! COUNT updates its state from whether its value is NULL alone. Every kernel takes the accumulations; only grouped
//! states have an update for an extremum or an average
bool TryPlanSljitAggregatePayload(const SljitNativeRegionExpressionPlan &payload,
                                  const ExecutionRegionAggregateInput &aggregate,
                                  SljitTypedExpressionTreePlan &payload_plan,
                                  SljitAggregatePayloadDescriptor &descriptor);
//! The payloads one kernel updates grouped states with, false when it cannot take one of them
bool BuildSljitFusedAggregateCodegenPlan(const vector<SljitNativeRegionExpressionPlan> &payloads,
                                         const vector<ExecutionRegionAggregateInput> &aggregates,
                                         const ExecutionRegionAggregateContract &contract,
                                         SljitFusedAggregateCodegenPlan &codegen_plan);
//! The trees a kernel evaluates at a row: the predicate, if any, then the payloads'
vector<reference<const ExecutionExpressionIR>>
SljitUpdateRowExpressions(optional_ptr<const ExecutionExpressionIR> predicate,
                          const vector<SljitNativeRegionExpressionPlan> &payloads);
//! Per source, whether an update reads it only through string matches whose NULL decides FALSE: neither another part of
//! the predicate or the value expressions nor a payload that is a plain column does
vector<bool> SljitStringMatchOnlySources(optional_ptr<const ExecutionExpressionIR> predicate,
                                         const vector<reference<const ExecutionExpressionIR>> &value_expressions,
                                         const vector<SljitNativeRegionExpressionPlan> &payloads, idx_t source_count);
//! The value a payload updates its aggregate with, and the condition a CASE WHEN c THEN v END
//! (SljitTypedExpressionTreeIsFastGuardedValue) updates it on
struct SljitAggregatePayloadParts {
	explicit SljitAggregatePayloadParts(const ExecutionExpressionIR &tree)
	    : condition(SljitTypedExpressionTreeIsFastGuardedValue(tree) ? tree.children[0].get() : nullptr),
	      value(condition ? *tree.children[1] : tree) {
	}

	optional_ptr<const ExecutionExpressionIR> condition;
	const ExecutionExpressionIR &value;
};
//! R2 = whether a payload updates its aggregate at the row, 1 or 0, without a branch: where the outcome (no operand:
//! at every row), the payload's condition, if any, and at a row that may be NULL the validity of each of its value's
//! sources all hold. decided holds the terms before the last. Clobbers R0-R4
void EmitSljitAggregatePayloadOutcomeReg(struct sljit_compiler *compiler, const SljitOperand &outcome,
                                         optional_ptr<const ExecutionExpressionIR> condition,
                                         const vector<idx_t> &value_sources, const SljitOperand &decided,
                                         vector<SljitArithmeticOverflowSite> &overflows, const SljitTreeRowAccess &row);
void EmitSljitSharedBinaryPayloadBase(struct sljit_compiler *compiler, const SljitSharedBinaryPayloadPlan &plan,
                                      sljit_s32 shared_value_reg, sljit_sw shared_value_offset,
                                      SljitAggregateExpressionIndexMode index_mode,
                                      vector<SljitArithmeticOverflowSite> &overflows,
                                      const vector<SljitTypedExpressionTreeLoopHoist> *data_hoists = nullptr,
                                      bool restore_selected_source_array = false);
//! Evaluates the lane's value and returns the register holding it: shared_value_reg for a lane that is the base, R2
//! otherwise
sljit_s32 EmitSljitSharedBinaryPayloadLane(struct sljit_compiler *compiler, const SljitSharedBinaryPayloadLane &lane,
                                           sljit_s32 shared_value_reg, sljit_sw shared_value_offset,
                                           SljitAggregateExpressionIndexMode index_mode,
                                           vector<SljitArithmeticOverflowSite> &overflows,
                                           const vector<SljitTypedExpressionTreeLoopHoist> *data_hoists = nullptr,
                                           bool restore_selected_source_array = false);

} // namespace duckdb
