//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_region_plan_facts.cpp
//
//
//===----------------------------------------------------------------------===//

#include "sljit_region_plan_internal.hpp"

#include "sljit_hash_join_probe_codegen_validation.hpp"

namespace duckdb {

static bool SljitNativeRegionExpressionGeneratesCode(const SljitNativeRegionExpressionPlan &expr) {
	switch (expr.kind) {
	case SljitNativeRegionExpressionKind::REFERENCE:
	case SljitNativeRegionExpressionKind::CONSTANT:
	case SljitNativeRegionExpressionKind::STRING_SUBSTRING:
		return false;
	default:
		return true;
	}
}

static bool SljitNativeRegionExpressionsGenerateCode(const vector<SljitNativeRegionExpressionPlan> &expressions) {
	for (auto &expr : expressions) {
		if (SljitNativeRegionExpressionGeneratesCode(expr)) {
			return true;
		}
	}
	return false;
}

static bool SljitNativeHashJoinProbeGeneratesDeferredCode(const SljitNativeHashJoinProbePlan &plan) {
	string unused_error;
	return SljitValidateHashJoinProbePlan(plan, unused_error);
}

static bool SljitNativeRegionOpGeneratesMachineCode(const SljitNativeRegionOpPlan &op) {
	switch (op.Kind()) {
	case SljitNativeRegionOpKind::FILTER:
		return SljitNativeRegionExpressionGeneratesCode(op.Filter());
	case SljitNativeRegionOpKind::PROJECTION:
		return SljitNativeRegionExpressionsGenerateCode(op.Projections());
	case SljitNativeRegionOpKind::HASH_JOIN_PROBE:
		return SljitNativeHashJoinProbeGeneratesDeferredCode(op.HashJoinProbe()) ||
		       (op.HashJoinProbe().residual_predicate &&
		        SljitNativeRegionExpressionGeneratesCode(op.HashJoinProbe().residual_filter));
	case SljitNativeRegionOpKind::HASH_JOIN_BUILD:
		return false;
	case SljitNativeRegionOpKind::AGGREGATE_UPDATE:
		return op.AggregateUpdate().generated_update;
	default:
		return false;
	}
}

static bool SljitNativeRegionOpIsNativeSink(const SljitNativeRegionOpPlan &op) {
	switch (op.Kind()) {
	case SljitNativeRegionOpKind::HASH_JOIN_BUILD:
		return op.HashJoinBuild().sink_info.contract.native_build_contract.status ==
		       ExecutionRegionStateContractStatus::READY;
	case SljitNativeRegionOpKind::APPEND_SINK:
		return (op.AppendSink().sink_info.Kind() == ExecutionRegionSinkKind::RESULT_COLLECTOR_SINK ||
		        op.AppendSink().sink_info.Kind() == ExecutionRegionSinkKind::MATERIALIZATION) &&
		       op.AppendSink().sink_info.Native().status == ExecutionRegionStateContractStatus::READY;
	case SljitNativeRegionOpKind::ORDER_SINK:
		return op.OrderSink().sink_info.native_contract.status == ExecutionRegionStateContractStatus::READY;
	case SljitNativeRegionOpKind::AGGREGATE_UPDATE: {
		auto &sink = op.AggregateUpdate().sink_info;
		return (sink.Kind() == ExecutionRegionSinkKind::HASH_AGGREGATE_UPDATE ||
		        sink.Kind() == ExecutionRegionSinkKind::PERFECT_HASH_AGGREGATE_UPDATE ||
		        sink.Kind() == ExecutionRegionSinkKind::UNGROUPED_AGGREGATE_UPDATE) &&
		       sink.contract.native_state_update_contract.status == ExecutionRegionStateContractStatus::READY;
	}
	default:
		return false;
	}
}

static string SljitNativeRegionOpBoundaryBlocker(const SljitNativeRegionOpPlan &op) {
	if (op.Kind() == SljitNativeRegionOpKind::FILTER || op.Kind() == SljitNativeRegionOpKind::PROJECTION) {
		return string();
	}
	if (op.Kind() == SljitNativeRegionOpKind::HASH_JOIN_PROBE) {
		return string();
	}
	if (op.Kind() == SljitNativeRegionOpKind::AGGREGATE_UPDATE) {
		if (op.AggregateUpdate().generated_update) {
			return string();
		}
		if (SljitNativeRegionOpIsNativeSink(op)) {
			return string();
		}
		return "operator-contract-blocker:aggregate-update-generated-payload-missing";
	}
	if (SljitNativeRegionOpIsNativeSink(op)) {
		return string();
	}
	return "operator-contract-blocker:unsupported-operator-boundary;stage=" +
	       string(SljitNativeRegionOpKindName(op.Kind()));
}

static bool SljitRegionPlanBooleanType(const LogicalType &type) {
	return type.id() == LogicalTypeId::BOOLEAN && type.InternalType() == PhysicalType::BOOL;
}

static bool SljitRegionPlanLocalSourceReferencesColumn(const vector<idx_t> &input_source_indices,
                                                       idx_t local_source_index, idx_t column_index) {
	if (input_source_indices.empty()) {
		return local_source_index == column_index;
	}
	return local_source_index < input_source_indices.size() && input_source_indices[local_source_index] == column_index;
}

static bool SljitRegionPlanExpressionTreeReferencesMarker(const ExecutionExpressionIR &node,
                                                          const vector<idx_t> &input_source_indices,
                                                          idx_t marker_index) {
	if (!SljitRegionPlanBooleanType(node.return_type)) {
		return false;
	}
	if (node.kind == ExecutionExpressionIRKind::REFERENCE) {
		return SljitRegionPlanLocalSourceReferencesColumn(input_source_indices, node.ref_index, marker_index);
	}
	if (node.left && SljitRegionPlanExpressionTreeReferencesMarker(*node.left, input_source_indices, marker_index)) {
		return true;
	}
	if (node.right && SljitRegionPlanExpressionTreeReferencesMarker(*node.right, input_source_indices, marker_index)) {
		return true;
	}
	for (auto &child : node.children) {
		if (SljitRegionPlanExpressionTreeReferencesMarker(*child, input_source_indices, marker_index)) {
			return true;
		}
	}
	return false;
}

static bool SljitRegionPlanFilterReferencesMarkProbeMarker(const SljitNativeRegionOpPlan &hash_join_op,
                                                           const SljitNativeRegionOpPlan &filter_op) {
	if (hash_join_op.output_types.empty() || filter_op.Kind() != SljitNativeRegionOpKind::FILTER) {
		return false;
	}
	const auto marker_index = hash_join_op.output_types.size() - 1;
	if (!SljitRegionPlanBooleanType(hash_join_op.output_types[marker_index]) ||
	    !SljitRegionPlanBooleanType(filter_op.Filter().return_type)) {
		return false;
	}
	auto &filter = filter_op.Filter();
	switch (filter.kind) {
	case SljitNativeRegionExpressionKind::REFERENCE:
		return filter.source_index == marker_index;
	case SljitNativeRegionExpressionKind::TYPED_EXPRESSION_TREE:
		return filter.expression_tree &&
		       SljitRegionPlanExpressionTreeReferencesMarker(*filter.expression_tree,
		                                                     filter.expression_tree_source_indices, marker_index);
	default:
		return false;
	}
}

static bool SljitRegionPlanHasWeakMarkFilterProbe(const vector<SljitNativeRegionOpPlan> &ops, idx_t op_idx) {
	if (op_idx + 1 >= ops.size() || ops[op_idx].Kind() != SljitNativeRegionOpKind::HASH_JOIN_PROBE) {
		return false;
	}
	auto &hash_join_op = ops[op_idx];
	auto &plan = hash_join_op.HashJoinProbe();
	if (plan.output_mode != ExecutionHashJoinProbeOutputMode::MARK_PROBE || plan.perfect_hash_probe ||
	    plan.residual_predicate || plan.equality_key_count <= 1) {
		return false;
	}
	return SljitRegionPlanFilterReferencesMarkProbeMarker(hash_join_op, ops[op_idx + 1]);
}

static bool SljitRegionPlanHasDirectSourceHashBuild(const vector<SljitNativeRegionOpPlan> &ops) {
	if (ops.empty() || ops.back().Kind() != SljitNativeRegionOpKind::HASH_JOIN_BUILD) {
		return false;
	}
	for (idx_t op_idx = 0; op_idx + 1 < ops.size(); op_idx++) {
		if (ops[op_idx].Kind() != SljitNativeRegionOpKind::FILTER &&
		    ops[op_idx].Kind() != SljitNativeRegionOpKind::PROJECTION) {
			return false;
		}
	}
	return true;
}

void DisableSljitRegionFlatNullableFastPath(SljitNativeRegionPlan &region) {
	auto set_expression = [&](SljitNativeRegionExpressionPlan &expr) {
		expr.emit_flat_nullable_fast_path = false;
	};
	auto set_expressions = [&](vector<SljitNativeRegionExpressionPlan> &expressions) {
		for (auto &expr : expressions) {
			set_expression(expr);
		}
	};
	for (auto &op : region.ops) {
		switch (op.Kind()) {
		case SljitNativeRegionOpKind::FILTER:
			set_expression(op.Filter());
			break;
		case SljitNativeRegionOpKind::HASH_JOIN_PROBE:
			set_expression(op.HashJoinProbe().residual_filter);
			break;
		case SljitNativeRegionOpKind::AGGREGATE_UPDATE:
			set_expressions(op.AggregateUpdate().payloads);
			set_expressions(op.AggregateUpdate().group_expressions);
			break;
		case SljitNativeRegionOpKind::PROJECTION:
			set_expressions(op.Projections());
			break;
		default:
			break;
		}
	}
}

bool SljitNativeRegionHasExecutableBodyGap(const SljitNativeRegionPlan &region, string &blocker) {
	bool generates_machine_code = false;
	for (auto &op : region.ops) {
		auto op_blocker = SljitNativeRegionOpBoundaryBlocker(op);
		if (!op_blocker.empty()) {
			blocker = std::move(op_blocker);
			return true;
		}
		generates_machine_code = generates_machine_code || SljitNativeRegionOpGeneratesMachineCode(op);
	}
	if (!generates_machine_code && region.scan_filters.empty()) {
		blocker = "SLJIT native region emits no generated machine code";
		return true;
	}
	return false;
}

void AddSljitNativeRegionCapabilityFacts(ExecutionRegionLoweringPlan &lowering_plan,
                                         const SljitNativeRegionPlan &native_region) {
	const bool direct_source_hash_build = SljitRegionPlanHasDirectSourceHashBuild(native_region.ops);
	for (auto &scan_filter : native_region.scan_filters) {
		if (scan_filter.matches_compressed_rows || scan_filter.matches_pattern) {
			lowering_plan.AddBackendStringFilterCapability();
		}
	}
	for (auto not_null : native_region.source_not_null) {
		lowering_plan.AddBackendSourceValidityCapability(not_null);
	}
	for (idx_t op_idx = 0; op_idx < native_region.ops.size(); op_idx++) {
		auto &op = native_region.ops[op_idx];
		if (SljitRegionPlanHasWeakMarkFilterProbe(native_region.ops, op_idx)) {
			lowering_plan.AddBackendWeakAcceleratedWorkCapability();
		}
		switch (op.Kind()) {
		case SljitNativeRegionOpKind::HASH_JOIN_PROBE:
			lowering_plan.AddBackendHashJoinProbeCapability(
			    op.HashJoinProbe().perfect_hash_probe, op.HashJoinProbe().residual_predicate,
			    op.HashJoinProbe().equality_key_count, op.HashJoinProbe().keys.size());
			for (auto &key : op.HashJoinProbe().keys) {
				lowering_plan.AddBackendJoinKeyTypeCapability(key.key_type);
			}
			break;
		case SljitNativeRegionOpKind::HASH_JOIN_BUILD:
			for (auto &key : op.HashJoinBuild().sink_info.keys) {
				lowering_plan.AddBackendJoinKeyTypeCapability(key.type);
			}
			lowering_plan.AddBackendHashJoinBuildCapability();
			if (direct_source_hash_build) {
				lowering_plan.AddBackendDirectHashJoinBuildCapability();
			}
			break;
		case SljitNativeRegionOpKind::AGGREGATE_UPDATE: {
			auto &aggregate_update = op.AggregateUpdate();
			for (auto &group : aggregate_update.sink_info.groups) {
				lowering_plan.AddBackendGroupKeyTypeCapability(group.type);
			}
			for (auto &payload : aggregate_update.payloads) {
				lowering_plan.AddBackendPayloadTypeCapability(payload.return_type);
			}
			lowering_plan.AddBackendAggregateUpdateCapability(aggregate_update.sink_info.contract.kind,
			                                                  aggregate_update.generated_update);
			break;
		}
		default:
			break;
		}
	}
}

} // namespace duckdb
