#include "sljit_native_codegen.hpp"

#include "sljit_aggregate_fused_codegen.hpp"
#include "sljit_aggregate_primitive_codegen.hpp"
#include "sljit_aggregate_typed_payload_codegen.hpp"
#include "sljit_codegen_internal.hpp"
#include "sljit_codegen_util.hpp"
#include "sljit_row_shape_loops.hpp"
#include "sljit_typed_expression_plan.hpp"

#include "sljitLir.h"

namespace duckdb {

struct SljitGroupedFusedTypedAggregateCodegenPlan {
	vector<SljitTypedExpressionTreePlan> payloads;
	vector<SljitAggregatePayloadDescriptor> payload_descriptors;
	SljitSharedBinaryPayloadPlan shared_binary;
	idx_t tree_node_count = 0;
	bool has_typed_payload = false;
	bool fast_path_supported = false;
};

static bool BuildSljitGroupedFusedTypedAggregateCodegenPlan(const vector<SljitNativeRegionExpressionPlan> &payloads,
                                                            const vector<ExecutionRegionAggregateInput> &aggregates,
                                                            const ExecutionRegionAggregateContract &contract,
                                                            SljitGroupedFusedTypedAggregateCodegenPlan &codegen_plan) {
	if (!contract.grouped_state_layout_ready || payloads.size() != aggregates.size() || payloads.empty()) {
		return false;
	}
	codegen_plan = SljitGroupedFusedTypedAggregateCodegenPlan();
	codegen_plan.payloads.resize(payloads.size());
	codegen_plan.payload_descriptors.resize(payloads.size());
	for (idx_t payload_idx = 0; payload_idx < payloads.size(); payload_idx++) {
		auto &aggregate = aggregates[payload_idx];
		auto &payload = payloads[payload_idx];
		auto &descriptor = codegen_plan.payload_descriptors[payload_idx];
		if (!SljitFusedGroupedAggregatePayloadSupported(payload, aggregate, contract, &descriptor)) {
			return false;
		}
		if (descriptor.primitive_kind == AggregatePrimitiveUpdateKind::COUNT_STAR) {
			continue;
		}
		auto &payload_plan = codegen_plan.payloads[payload_idx];
		if (payload.kind == SljitNativeRegionExpressionKind::REFERENCE) {
			payload_plan.supported = true;
			payload_plan.fast_path.fast_path_supported = true;
			continue;
		}
		payload_plan = BuildSljitTypedExpressionTreePlan(*payload.expression_tree);
		if (!SljitAggregateTypedPayloadPlanSupported(payload_plan, descriptor)) {
			return false;
		}
		codegen_plan.has_typed_payload = true;
		codegen_plan.tree_node_count += payload_plan.node_count;
	}
	codegen_plan.fast_path_supported = true;
	for (idx_t payload_idx = 0; payload_idx < payloads.size(); payload_idx++) {
		if (codegen_plan.payload_descriptors[payload_idx].primitive_kind == AggregatePrimitiveUpdateKind::COUNT_STAR) {
			continue;
		}
		codegen_plan.fast_path_supported =
		    codegen_plan.fast_path_supported && codegen_plan.payloads[payload_idx].fast_path.fast_path_supported;
	}
	if (codegen_plan.fast_path_supported) {
		TryBuildSljitSharedBinaryPayloadPlan(payloads, codegen_plan.payload_descriptors, codegen_plan.shared_binary);
	}
	return codegen_plan.has_typed_payload;
}

unique_ptr<ExecutionRegionCodeHandle> BuildSljitNativeGroupedFusedTypedExpressionAggregateUpdate(
    const vector<SljitNativeRegionExpressionPlan> &payloads, const vector<ExecutionRegionAggregateInput> &aggregates,
    const ExecutionRegionAggregateContract &contract, SljitNativeAggregateUpdateFunction &function, string &error) {
	SljitGroupedFusedTypedAggregateCodegenPlan codegen_plan;
	if (!BuildSljitGroupedFusedTypedAggregateCodegenPlan(payloads, aggregates, contract, codegen_plan)) {
		error = "unsupported fused grouped typed aggregate payload shape";
		return nullptr;
	}

	auto compiler = sljit_create_compiler(nullptr);
	if (!compiler) {
		error = "failed to create SLJIT compiler";
		return nullptr;
	}

	const auto state_ptr_offset = SljitTypedExpressionTreeSpillSize(codegen_plan.tree_node_count);
	const auto logical_index_offset = state_ptr_offset + NumericCast<sljit_sw>(sizeof(sljit_sw));
	const auto shared_value_offset = logical_index_offset + NumericCast<sljit_sw>(sizeof(sljit_sw));
	const auto local_size =
	    shared_value_offset + (codegen_plan.shared_binary.Enabled() ? NumericCast<sljit_sw>(sizeof(sljit_sw)) : 0);
	vector<SljitArithmeticOverflowSite> overflows;
	sljit_emit_enter(compiler, 0, SLJIT_ARGS1V(P), SljitTypedExpressionTreeEnterScratches(5),
	                 GetSljitNativeVectorRegisterLayout().saved_register_count, local_size);
	EmitInitSljitNativeVectorLoop(compiler);
	EmitInitSljitNativeVectorSourceArrays(compiler);

	// A flat row's state pointer lives in S4. A selected row keeps its logical row and state pointer in stack slots:
	// the update borrows S3 for the state pointer and restores the logical row after each payload
	SljitRowShapeLoops loops(compiler, overflows, SljitLoopKernel::GROUPED_AGGREGATE);
	loops.row_start = [&](SljitRowShape shape) {
		if (shape == SljitRowShape::FLAT_VALID || shape == SljitRowShape::FLAT_NULLABLE) {
			EmitLoadGroupedAggregateStateAddress(compiler, SLJIT_S4, SLJIT_S1);
			return;
		}
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_SP), logical_index_offset, SLJIT_S3, 0);
		EmitLoadGroupedAggregateStateAddress(compiler, SLJIT_R0, SLJIT_S3);
		sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_MEM1(SLJIT_SP), state_ptr_offset, SLJIT_R0, 0);
	};
	loops.emit_row = [&](SljitRowShape, const SljitTreeRowAccess &row) {
		const bool flat = row.index_mode == SljitTypedExpressionTreeFastIndexMode::FLAT;
		const auto index_mode =
		    flat ? SljitAggregateExpressionIndexMode::FLAT : SljitAggregateExpressionIndexMode::SELECTED;
		const bool shared = codegen_plan.shared_binary.Enabled() && !row.nullable;
		if (shared) {
			EmitSljitSharedBinaryPayloadBase(compiler, codegen_plan.shared_binary, 0, shared_value_offset, index_mode,
			                                 overflows);
		}
		for (idx_t payload_idx = 0; payload_idx < payloads.size(); payload_idx++) {
			auto &descriptor = codegen_plan.payload_descriptors[payload_idx];
			const auto state_offset = contract.grouped_state_offsets[descriptor.aggregate_index];
			if (descriptor.primitive_kind == AggregatePrimitiveUpdateKind::COUNT_STAR) {
				if (!flat) {
					sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_SP), state_ptr_offset);
				}
				EmitSljitGroupedAggregateIncrementInt64Immediate(compiler, flat ? SLJIT_S4 : SLJIT_R0, state_offset,
				                                                 descriptor.state_value_offset);
				continue;
			}
			auto &payload = payloads[payload_idx];
			const bool counts = descriptor.primitive_kind == AggregatePrimitiveUpdateKind::COUNT;
			vector<sljit_jump *> payload_null;
			if (counts && payload.kind == SljitNativeRegionExpressionKind::REFERENCE) {
				if (row.nullable) {
					payload_null.push_back(
					    EmitJumpIfFusedAggregateReferenceNull(compiler, payload, !flat, flat ? SLJIT_S1 : SLJIT_S3));
				}
			} else if (shared && codegen_plan.shared_binary.lanes[payload_idx].matched) {
				EmitSljitSharedBinaryPayloadLane(compiler, codegen_plan.shared_binary.lanes[payload_idx], 0,
				                                 shared_value_offset, index_mode, overflows);
			} else if (payload.kind == SljitNativeRegionExpressionKind::REFERENCE) {
				auto source_is_null = EmitLoadFusedAggregateReferenceValue(compiler, descriptor, payload, !flat,
				                                                           row.nullable, flat ? SLJIT_S1 : SLJIT_S3);
				if (source_is_null) {
					payload_null.push_back(source_is_null);
				}
			} else {
				idx_t spill_index = 0;
				EmitSljitTypedExpressionTreeValueReg(compiler, *payload.expression_tree, spill_index, overflows, row,
				                                     payload_null);
			}
			if (!flat) {
				sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_S3, 0, SLJIT_MEM1(SLJIT_SP), state_ptr_offset);
			}
			if (counts) {
				EmitSljitGroupedAggregateIncrementInt64Immediate(compiler, flat ? SLJIT_S4 : SLJIT_S3, state_offset,
				                                                 descriptor.state_value_offset);
			} else {
				EmitSljitGroupedAggregateUpdateValueImmediate(compiler, descriptor, flat ? SLJIT_S4 : SLJIT_S3,
				                                              state_offset, SLJIT_R2);
			}
			SetSljitJumpLabels(payload_null, sljit_emit_label(compiler));
			if (!flat) {
				sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_S3, 0, SLJIT_MEM1(SLJIT_SP), logical_index_offset);
			}
		}
	};
	// rows whose state addresses the runtime lists by loop row skip the address selection
	loops.emit_shape = [&](SljitRowShape shape, vector<sljit_jump *> &exits) {
		if (shape != SljitRowShape::FLAT_VALID && shape != SljitRowShape::SELECTED_VALID) {
			return false;
		}
		vector<sljit_jump *> use_address_selection;
		if (shape == SljitRowShape::SELECTED_VALID) {
			sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_S1, 0, SLJIT_IMM, 0);
			sljit_emit_op1(compiler, SLJIT_MOV_U8, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
			               offsetof(SljitNativeVectorInput, aggregate_state_addresses_by_loop_index));
			use_address_selection.push_back(sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0));
		}
		sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
		               offsetof(SljitNativeVectorInput, aggregate_state_address_sel));
		use_address_selection.push_back(sljit_emit_cmp(compiler, SLJIT_NOT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0));
		auto by_loop_index = loops.EmitShapeLoop(shape, [&]() {
			if (shape == SljitRowShape::FLAT_VALID) {
				EmitLoadGroupedAggregateStateAddressByLoopIndex(compiler, SLJIT_S4);
				return;
			}
			sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_SP), logical_index_offset, SLJIT_S3, 0);
			EmitLoadGroupedAggregateStateAddressByLoopIndex(compiler, SLJIT_R0);
			sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_MEM1(SLJIT_SP), state_ptr_offset, SLJIT_R0, 0);
		});
		SetSljitJumpLabels(use_address_selection, sljit_emit_label(compiler));
		exits = loops.EmitShapeLoop(shape);
		exits.insert(exits.end(), by_loop_index.begin(), by_loop_index.end());
		return true;
	};
	auto loop_exits = loops.Emit();

	auto helper_done = EmitSljitArithmeticOverflowStubs(compiler, overflows);

	SetSljitJumpLabels(loop_exits, sljit_emit_label(compiler));
	for (auto jump : helper_done) {
		sljit_set_label(jump, sljit_emit_label(compiler));
	}
	sljit_emit_return_void(compiler);

	return FinishSljitCode(compiler, function, error);
}

} // namespace duckdb
