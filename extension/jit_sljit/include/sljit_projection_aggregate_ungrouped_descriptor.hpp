//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_projection_aggregate_ungrouped_descriptor.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_grouped_aggregate_descriptor.hpp"

namespace duckdb {

static bool SljitTryMarkProjectionAggregateRequiredOutput(const SljitExecutableRegionOp &projection_op,
                                                          idx_t projection_idx,
                                                          vector<uint8_t> &required_projection_outputs) {
	if (projection_idx >= projection_op.Projections().size() || projection_idx >= required_projection_outputs.size()) {
		return false;
	}
	required_projection_outputs[projection_idx] = 1;
	return true;
}

static bool SljitTryBuildUngroupedAggregateRequiredProjectionOutputs(const SljitExecutableRegionOp &projection_op,
                                                                     const SljitExecutableRegionOp &aggregate_op,
                                                                     vector<uint8_t> &required_projection_outputs) {
	if (projection_op.Kind() != SljitNativeRegionOpKind::PROJECTION ||
	    aggregate_op.Kind() != SljitNativeRegionOpKind::AGGREGATE_UPDATE ||
	    projection_op.Projections().size() != projection_op.output_types.size()) {
		return false;
	}
	auto &aggregate_update = aggregate_op.AggregateUpdate();
	auto &sink_info = aggregate_update.plan.sink_info;
	if (sink_info.Kind() != ExecutionRegionSinkKind::UNGROUPED_AGGREGATE_UPDATE || !sink_info.groups.empty() ||
	    !aggregate_update.plan.UsesPrimitivePayloads() || aggregate_update.plan.use_grouped_state_addresses ||
	    aggregate_update.plan.use_perfect_hash_group_lookup ||
	    aggregate_update.payloads.size() != sink_info.aggregates.size()) {
		return false;
	}
	if (!aggregate_update.ungrouped_kernel.IsExecutable()) {
		return false;
	}

	required_projection_outputs.assign(projection_op.Projections().size(), 0);
	// the kernel reads its own sources, which need not be the payloads' (it may read a hoisted FILTER's)
	for (auto source_idx : aggregate_update.ungrouped_kernel.source_indices) {
		if (!SljitTryMarkProjectionAggregateRequiredOutput(projection_op, source_idx, required_projection_outputs)) {
			return false;
		}
	}
	return true;
}

static bool SljitTryAddJoinProjectionAggregateRequiredInput(
    const ExecutionHashJoinProbeBinding &binding, SljitJoinProjectionAggregateDescriptor &descriptor,
    vector<idx_t> &projection_to_input, idx_t projection_idx,
    optional_ptr<SljitExecutableRegionOp> producer_projection_op = nullptr) {
	auto &projection_op = descriptor.Projection();
	if (projection_idx >= projection_to_input.size()) {
		return false;
	}
	if (projection_to_input[projection_idx] != DConstants::INVALID_INDEX) {
		return true;
	}
	idx_t input_idx;
	if (!SljitTryAddJoinLHSInputAggregateInputFromProjection(binding, descriptor, projection_op, projection_idx,
	                                                         input_idx, producer_projection_op) &&
	    !SljitTryAddJoinProjectionAggregateInput(descriptor, projection_to_input, projection_idx, input_idx)) {
		return false;
	}
	projection_to_input[projection_idx] = input_idx;
	return true;
}

static void SljitBindHashJoinDirectUngroupedAggregateDescriptor(const ExecutionHashJoinProbeBinding &binding,
                                                                SljitExecutableRegionOp &aggregate_op,
                                                                const vector<idx_t> &projection_to_input,
                                                                SljitJoinProjectionAggregateDescriptor &descriptor) {
	auto &direct = descriptor.direct_ungrouped_aggregate;
	direct = SljitHashJoinDirectUngroupedAggregateDescriptor();
	auto &aggregate_update = aggregate_op.AggregateUpdate();
	auto &sink_info = aggregate_update.plan.sink_info;
	if (binding.output_mode != ExecutionHashJoinProbeOutputMode::MATCHED_PROBE_AND_BUILD ||
	    sink_info.Kind() != ExecutionRegionSinkKind::UNGROUPED_AGGREGATE_UPDATE || !sink_info.groups.empty() ||
	    !aggregate_update.plan.UsesPrimitivePayloads() || aggregate_update.plan.use_grouped_state_addresses ||
	    sink_info.aggregates.size() != 1 || aggregate_update.payload_descriptors.size() != 1 ||
	    aggregate_update.payloads.size() != 1) {
		return;
	}
	auto &payload_descriptor = aggregate_update.payload_descriptors[0];
	if (payload_descriptor.primitive_kind == AggregatePrimitiveUpdateKind::COUNT_STAR) {
		if (!payload_descriptor.has_payload) {
			direct.primitive_kind = AggregatePrimitiveUpdateKind::COUNT_STAR;
		}
		return;
	}
	if (payload_descriptor.primitive_kind != AggregatePrimitiveUpdateKind::COUNT &&
	    payload_descriptor.primitive_kind != AggregatePrimitiveUpdateKind::SUM_HUGEINT) {
		return;
	}
	idx_t payload_projection_idx;
	if (!SljitTryGetAggregatePayloadReferenceInputIndex(aggregate_update.payloads[0], payload_projection_idx) ||
	    payload_projection_idx >= projection_to_input.size()) {
		return;
	}
	const auto aggregate_input_idx = projection_to_input[payload_projection_idx];
	if (aggregate_input_idx >= descriptor.input_sources.size()) {
		return;
	}
	auto &input_source = descriptor.input_sources[aggregate_input_idx];
	if (input_source.kind != SljitJoinProjectionAggregateInputKind::PROJECTION_OUTPUT ||
	    input_source.projection_idx >= descriptor.Projection().Projections().size()) {
		return;
	}
	idx_t join_output_idx;
	if (!SljitTryGetSingleSourceReferenceProjectionIndex(
	        descriptor.Projection().Projections()[input_source.projection_idx], join_output_idx)) {
		return;
	}
	const auto lhs_column_count = binding.lhs_output_column_indices.size();
	if (join_output_idx < lhs_column_count || join_output_idx >= binding.output_types.size()) {
		return;
	}
	const auto rhs_output_idx = join_output_idx - lhs_column_count;
	if (rhs_output_idx >= binding.rhs_output_column_count) {
		return;
	}
	auto &rhs_type = binding.output_types[join_output_idx];
	const auto rhs_physical_type = rhs_type.InternalType();
	if (input_source.type != rhs_type || payload_descriptor.input_type != rhs_physical_type ||
	    !ExecutionHashJoinRHSFixedColumnTypeSupported(rhs_type) ||
	    (payload_descriptor.primitive_kind == AggregatePrimitiveUpdateKind::SUM_HUGEINT &&
	     rhs_physical_type != PhysicalType::INT64)) {
		return;
	}
	direct.primitive_kind = payload_descriptor.primitive_kind;
	direct.rhs_output_idx = rhs_output_idx;
	direct.rhs_type = rhs_type;
	direct.rhs_physical_type = rhs_physical_type;
}

static bool SljitTryBuildProjectionUngroupedAggregateDescriptor(
    const ExecutionHashJoinProbeBinding &binding, SljitExecutableRegionOp &aggregate_op,
    SljitJoinProjectionAggregateDescriptor &descriptor, optional_ptr<SljitExecutableRegionOp> producer_projection_op) {
	auto &projection_op = descriptor.Projection();
	vector<uint8_t> required_projection_outputs;
	if (!SljitTryBuildUngroupedAggregateRequiredProjectionOutputs(projection_op, aggregate_op,
	                                                              required_projection_outputs)) {
		return descriptor.Block("ungrouped_payload_sources");
	}
	vector<idx_t> projection_to_input(projection_op.Projections().size(), DConstants::INVALID_INDEX);
	for (idx_t projection_idx = 0; projection_idx < required_projection_outputs.size(); projection_idx++) {
		if (!required_projection_outputs[projection_idx]) {
			continue;
		}
		if (!SljitTryAddJoinProjectionAggregateRequiredInput(binding, descriptor, projection_to_input, projection_idx,
		                                                     producer_projection_op)) {
			return descriptor.Block("ungrouped_input_source");
		}
	}
	descriptor.payload_source_layout = SljitAggregatePayloadSourceLayout::DIRECT_PER_LANE;
	auto &kernel = aggregate_op.AggregateUpdate().ungrouped_kernel;
	descriptor.payload_source_indices = kernel.source_indices;
	descriptor.payload_source_not_null = kernel.source_not_null;
	if (!SljitTryRemapSourceIndices(projection_to_input, descriptor.payload_source_indices)) {
		return descriptor.Block("ungrouped_kernel_sources");
	}
	SljitBindHashJoinDirectUngroupedAggregateDescriptor(binding, aggregate_op, projection_to_input, descriptor);
	return true;
}

} // namespace duckdb
