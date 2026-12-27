//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_region_aggregate_payload_fusion.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_aggregate_payload_descriptor.hpp"
#include "sljit_aggregate_fused_codegen.hpp"
#include "sljit_aggregate_perfect_hash_codegen.hpp"
#include "sljit_aggregate_typed_payload_codegen.hpp"
#include "sljit_native_plan.hpp"
#include "sljit_projection_composition.hpp"
#include "sljit_region_plan_internal.hpp"
#include "sljit_typed_expression_plan.hpp"

#include "duckdb/common/types/cast_helpers.hpp"

namespace duckdb {

//! Whether a kernel updates the aggregate with the payload (TryPlanSljitAggregatePayload), and gives the payload the
//! integer kind that update reads
static bool SljitPrimitiveAggregatePayloadSupported(SljitNativeRegionExpressionPlan &payload,
                                                    const ExecutionRegionAggregateInput &aggregate,
                                                    bool grouped_state = false) {
	SljitAggregatePayloadDescriptor descriptor;
	if (!SljitTryBindAggregatePayloadDescriptor(payload, aggregate, descriptor) ||
	    (!grouped_state && !AggregatePrimitiveFacts(descriptor.primitive_kind).IsAccumulation())) {
		return false;
	}
	if (descriptor.ReadsValue()) {
		if (payload.kind != SljitNativeRegionExpressionKind::REFERENCE && payload.expression_tree) {
			payload.kind = SljitNativeRegionExpressionKind::TYPED_EXPRESSION_TREE;
		}
		if (!descriptor.TryGetTypedIntegerKind(payload.integer_kind)) {
			// a DOUBLE column's reference loads the value's bits as a machine word
			payload.integer_kind = SljitNativeIntegerKind::INT64;
		}
	}
	SljitTypedExpressionTreePlan payload_plan;
	return TryPlanSljitAggregatePayload(payload, aggregate, payload_plan, descriptor);
}

static bool SljitAggregateUpdateUsesGeneratedPerfectHashLookup(const ExecutionRegionAggregateSinkInfo &sink) {
	return sink.Kind() == ExecutionRegionSinkKind::PERFECT_HASH_AGGREGATE_UPDATE &&
	       sink.contract.native_grouped_state_contract.status == ExecutionRegionStateContractStatus::READY;
}

//! Whether one kernel updates the states DuckDB's hash table resolves with all payloads
static bool SljitGroupedStateAddressPayloadsSupported(const ExecutionRegionAggregateSinkInfo &sink,
                                                      const vector<SljitNativeRegionExpressionPlan> &payloads) {
	SljitFusedAggregateCodegenPlan codegen_plan;
	return sink.Kind() == ExecutionRegionSinkKind::HASH_AGGREGATE_UPDATE &&
	       sink.contract.native_grouped_state_contract.status == ExecutionRegionStateContractStatus::READY &&
	       !payloads.empty() &&
	       BuildSljitFusedAggregateCodegenPlan(payloads, sink.aggregates, sink.contract, codegen_plan);
}

static bool SljitPrimitiveAggregatePayloadsContainNonReference(const vector<SljitNativeRegionExpressionPlan> &payloads,
                                                               const ExecutionRegionAggregateSinkInfo &sink) {
	if (payloads.size() != sink.aggregates.size()) {
		return false;
	}
	for (idx_t payload_idx = 0; payload_idx < payloads.size(); payload_idx++) {
		if (sink.aggregates[payload_idx].primitive_update_kind == AggregatePrimitiveUpdateKind::COUNT_STAR) {
			continue;
		}
		if (payloads[payload_idx].kind != SljitNativeRegionExpressionKind::REFERENCE) {
			return true;
		}
	}
	return false;
}

static void AppendSljitAggregateUpdateDiagnostic(SljitNativeAggregateUpdatePlan &aggregate_update,
                                                 const string &diagnostic) {
	if (!aggregate_update.ir.empty()) {
		aggregate_update.ir += ";";
	}
	aggregate_update.ir += diagnostic;
}

static bool TryGetSljitExpressionTreePassthroughReference(const ExecutionExpressionIR &node, idx_t &ref_index) {
	if (node.kind == ExecutionExpressionIRKind::REFERENCE) {
		ref_index = node.ref_index;
		return true;
	}
	if (node.kind == ExecutionExpressionIRKind::CAST && !node.try_cast && node.left &&
	    node.return_type == node.left->return_type) {
		return TryGetSljitExpressionTreePassthroughReference(*node.left, ref_index);
	}
	return false;
}

static bool TrySimplifySljitExpressionTreeReferencePayload(SljitNativeRegionExpressionPlan &payload) {
	if (!payload.expression_tree) {
		return false;
	}
	idx_t ref_index;
	if (!TryGetSljitExpressionTreePassthroughReference(*payload.expression_tree, ref_index)) {
		return false;
	}
	auto source_index = ref_index < payload.expression_tree_source_indices.size()
	                        ? payload.expression_tree_source_indices[ref_index]
	                        : ref_index;
	payload.kind = SljitNativeRegionExpressionKind::REFERENCE;
	payload.source_index = source_index;
	payload.return_type = payload.expression_tree->return_type;
	payload.expression_tree.reset();
	payload.expression_tree_source_indices.clear();
	return true;
}

static bool TryNormalizeGroupedAggregatePayloads(vector<SljitNativeRegionExpressionPlan> &payloads,
                                                 const ExecutionRegionAggregateSinkInfo &sink, bool render_diagnostics,
                                                 const char *reference_reason, const char *typed_reason) {
	if (!SljitPrimitiveAggregatePayloadsContainNonReference(payloads, sink)) {
		return true;
	}

	vector<SljitNativeRegionExpressionPlan> normalized_payloads;
	normalized_payloads.reserve(payloads.size());
	for (idx_t payload_idx = 0; payload_idx < payloads.size(); payload_idx++) {
		auto &aggregate = sink.aggregates[payload_idx];
		if (aggregate.primitive_update_kind == AggregatePrimitiveUpdateKind::COUNT_STAR) {
			normalized_payloads.push_back(payloads[payload_idx].Copy());
			continue;
		}
		if (TrySimplifySljitExpressionTreeReferencePayload(payloads[payload_idx])) {
			normalized_payloads.push_back(payloads[payload_idx].Copy());
			continue;
		}
		if (payloads[payload_idx].kind == SljitNativeRegionExpressionKind::REFERENCE) {
			normalized_payloads.push_back(payloads[payload_idx].Copy());
			continue;
		}

		auto tree = CopySljitExpressionPlanAsInputTree(payloads[payload_idx]);
		if (!tree) {
			return false;
		}
		SljitNativeRegionExpressionPlan typed_payload;
		if (!TryBuildSljitNativeTypedExpressionTreePlan(*tree, typed_payload)) {
			return false;
		}
		const bool simplified_reference_payload = TrySimplifySljitExpressionTreeReferencePayload(typed_payload);
		if (!SljitPrimitiveAggregatePayloadSupported(typed_payload, aggregate, true)) {
			return false;
		}
		if (render_diagnostics) {
			typed_payload.ir = string(simplified_reference_payload ? reference_reason : typed_reason) + "(" +
			                   payloads[payload_idx].ir + ")";
		}
		normalized_payloads.push_back(std::move(typed_payload));
	}
	payloads = std::move(normalized_payloads);
	return true;
}

static bool TryNormalizePerfectHashAggregatePayloads(vector<SljitNativeRegionExpressionPlan> &payloads,
                                                     const ExecutionRegionAggregateSinkInfo &sink,
                                                     bool render_diagnostics) {
	if (!SljitAggregateUpdateUsesGeneratedPerfectHashLookup(sink)) {
		return true;
	}
	return TryNormalizeGroupedAggregatePayloads(payloads, sink, render_diagnostics, "perfect-hash-reference-payload",
	                                            "perfect-hash-typed-payload");
}

static bool TryNormalizeGroupedTypedAggregatePayloads(vector<SljitNativeRegionExpressionPlan> &payloads,
                                                      const ExecutionRegionAggregateSinkInfo &sink,
                                                      bool render_diagnostics) {
	return TryNormalizeGroupedAggregatePayloads(payloads, sink, render_diagnostics, "grouped-reference-payload",
	                                            "grouped-typed-payload");
}

//! A filtered aggregate's payload over the sink input: its CASE WHEN filter THEN child END
static bool TryLowerSljitFilteredAggregatePayload(const ExecutionRegionAggregateInput &aggregate,
                                                  SljitNativeRegionExpressionPlan &payload, bool render_diagnostics) {
	D_ASSERT(aggregate.has_filter);
	string error;
	return aggregate.child_expressions.size() == 1 &&
	       TryLowerNativeRegionExpression(aggregate.child_expressions[0], false, payload, error, render_diagnostics);
}

//! The payload of an aggregate reading one value per row, computed from the input of the projection that feeds the
//! aggregate: the projection's output it reads, or a filtered aggregate's payload composed through the projection
static bool TryBuildSljitAggregatePayloadThroughProjection(const vector<SljitNativeRegionExpressionPlan> &projections,
                                                           const ExecutionRegionAggregateInput &aggregate,
                                                           SljitNativeRegionExpressionPlan &payload,
                                                           bool render_diagnostics) {
	if (aggregate.has_filter) {
		SljitNativeRegionExpressionPlan input_payload;
		return TryLowerSljitFilteredAggregatePayload(aggregate, input_payload, render_diagnostics) &&
		       TryComposeNativeSemanticProjection(projections, input_payload, payload, render_diagnostics);
	}
	if (aggregate.child_count != 1 || aggregate.payload_index >= projections.size()) {
		return false;
	}
	payload = projections[aggregate.payload_index].Copy();
	return true;
}

static bool TryBuildSljitPrimitiveReferencePayload(const vector<LogicalType> &input_types,
                                                   const ExecutionRegionAggregateInput &aggregate,
                                                   SljitNativeRegionExpressionPlan &payload, bool grouped_state,
                                                   bool render_diagnostics) {
	if (aggregate.primitive_update_kind == AggregatePrimitiveUpdateKind::COUNT_STAR) {
		if (aggregate.child_count != 0) {
			return false;
		}
		payload.kind = SljitNativeRegionExpressionKind::CONSTANT;
		payload.return_type = LogicalType::BIGINT;
		if (render_diagnostics) {
			payload.ir = "primitive-count-star";
		}
		return SljitPrimitiveAggregatePayloadSupported(payload, aggregate, grouped_state);
	}
	if (aggregate.has_filter) {
		return TryLowerSljitFilteredAggregatePayload(aggregate, payload, render_diagnostics) &&
		       SljitPrimitiveAggregatePayloadSupported(payload, aggregate, grouped_state);
	}
	if (aggregate.child_count != 1 || aggregate.payload_index >= input_types.size()) {
		return false;
	}
	payload.kind = SljitNativeRegionExpressionKind::REFERENCE;
	payload.source_index = aggregate.payload_index;
	payload.return_type = input_types[aggregate.payload_index];
	if (render_diagnostics) {
		payload.ir = "primitive-reference";
	}
	return SljitPrimitiveAggregatePayloadSupported(payload, aggregate, grouped_state);
}

static bool SljitPerfectHashGroupLookupSupported(
    const ExecutionRegionAggregateSinkInfo &sink, const vector<SljitNativeRegionExpressionPlan> &payloads,
    optional_ptr<const vector<SljitNativeRegionExpressionPlan>> group_expressions = nullptr) {
	auto &contract = sink.contract;
	if (sink.Kind() != ExecutionRegionSinkKind::PERFECT_HASH_AGGREGATE_UPDATE ||
	    contract.kind != ExecutionRegionAggregateOperatorKind::PERFECT_HASH || !contract.grouped_state_layout_ready ||
	    payloads.size() != sink.aggregates.size() || contract.perfect_required_bits_total >= 8 * sizeof(idx_t)) {
		return false;
	}
	static const vector<SljitNativeRegionExpressionPlan> empty_group_expressions;
	auto &resolved_group_expressions = group_expressions ? *group_expressions : empty_group_expressions;
	vector<SljitPerfectHashGroupPlan> group_plans;
	if (!TryBuildSljitPerfectHashGroupPlans(sink.groups, resolved_group_expressions, contract, group_plans) ||
	    group_plans.empty()) {
		return false;
	}

	SljitFusedAggregateCodegenPlan codegen_plan;
	return BuildSljitFusedAggregateCodegenPlan(payloads, sink.aggregates, contract, codegen_plan);
}
} // namespace duckdb
