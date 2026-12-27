#include "sljit_native_codegen.hpp"

#include "sljit_aggregate_fused_codegen.hpp"
#include "sljit_aggregate_primitive_codegen.hpp"
#include "sljit_aggregate_source_hoist_codegen.hpp"
#include "sljit_aggregate_typed_payload_codegen.hpp"
#include "sljit_codegen_internal.hpp"
#include "sljit_codegen_util.hpp"
#include "sljit_kernel_frame.hpp"
#include "sljit_row_shape_loops.hpp"
#include "sljit_typed_expression_plan.hpp"

#include "sljitLir.h"

#include <algorithm>
#include <functional>

namespace duckdb {

//! What a payload's update by an outcome reads: its condition, if any, and its value, a column or the tree
struct SljitGroupedPayloadParts {
	optional_ptr<const ExecutionExpressionIR> condition;
	optional_ptr<const ExecutionExpressionIR> value_tree;
	vector<idx_t> value_sources;
	//! whether a row without NULLs, and one that may hold some, can update by its outcome
	bool valid_by_outcome = false;
	bool nullable_by_outcome = false;
};

struct SljitGroupedFusedTypedAggregateCodegenPlan {
	vector<SljitTypedExpressionTreePlan> payloads;
	vector<SljitGroupedPayloadParts> payload_parts;
	vector<SljitAggregatePayloadDescriptor> payload_descriptors;
	SljitSharedBinaryPayloadPlan shared_binary;
	idx_t tree_node_count = 0;
	bool has_typed_payload = false;
	bool fast_path_supported = false;
	//! whether the loops over rows without NULLs, and over ones that may hold some, can run without the branches that
	//! mispredict (SljitRowShapeLoops::guards_valid_rows, guards_nullable_rows)
	bool guards_valid_rows = false;
	bool guards_nullable_rows = false;
	//! what the sample of a batch's rows counts besides the predicate: the values' sources and the conditions
	vector<idx_t> value_sources;
	vector<reference<const ExecutionExpressionIR>> conditions;
};

//! A COUNT or a 64-bit sum updates by an outcome (a value behind a condition of its own, and one that evaluates any
//! bits, cannot throw): a HUGEINT or DOUBLE sum costs more on every row than the misprediction it saves. The rows a
//! predicate keeps are collected first, so each payload chooses for itself; without one, every payload that may skip a
//! row must update by its outcome, for one that keeps its branch predicts its condition from the others' branch history
static void PlanSljitGroupedGuardedRows(optional_ptr<const ExecutionExpressionIR> predicate,
                                        const vector<SljitNativeRegionExpressionPlan> &payloads,
                                        SljitGroupedFusedTypedAggregateCodegenPlan &codegen_plan) {
	bool valid_rows = true;
	bool nullable_rows = true;
	for (idx_t payload_idx = 0; payload_idx < payloads.size(); payload_idx++) {
		auto &payload = payloads[payload_idx];
		auto &parts = codegen_plan.payload_parts[payload_idx];
		const auto kind = codegen_plan.payload_descriptors[payload_idx].primitive_kind;
		if (kind == AggregatePrimitiveUpdateKind::COUNT_STAR) {
			continue;
		}
		if (payload.kind == SljitNativeRegionExpressionKind::REFERENCE) {
			parts.value_sources.push_back(payload.source_index);
		} else {
			const SljitAggregatePayloadParts tree_parts(*payload.expression_tree);
			parts.condition = tree_parts.condition;
			parts.value_tree = tree_parts.value;
			CollectSljitTypedExpressionTreeReferences(tree_parts.value, parts.value_sources);
		}
		parts.valid_by_outcome =
		    (kind == AggregatePrimitiveUpdateKind::COUNT || kind == AggregatePrimitiveUpdateKind::SUM_INT64) &&
		    (!parts.value_tree || SljitTypedExpressionTreeFastPathSupported(*parts.value_tree));
		parts.nullable_by_outcome =
		    parts.valid_by_outcome &&
		    (!parts.condition || SljitTypedExpressionTreeAcceptsWithoutBranch(*parts.condition)) &&
		    (!parts.value_tree || (SljitTypedExpressionTreeIsNullStrict(*parts.value_tree) &&
		                           SljitTypedExpressionTreeEvaluatesAnyBits(*parts.value_tree)));
		const bool skips_valid_rows = !codegen_plan.payloads[payload_idx].fast_path.fast_path_supported;
		valid_rows = valid_rows && (parts.valid_by_outcome || !skips_valid_rows);
		nullable_rows = nullable_rows && parts.nullable_by_outcome;
		for (auto source_index : parts.value_sources) {
			if (parts.nullable_by_outcome &&
			    std::find(codegen_plan.value_sources.begin(), codegen_plan.value_sources.end(), source_index) ==
			        codegen_plan.value_sources.end()) {
				codegen_plan.value_sources.push_back(source_index);
			}
		}
		if (parts.condition && parts.valid_by_outcome &&
		    std::none_of(codegen_plan.conditions.begin(), codegen_plan.conditions.end(),
		                 [&](const ExecutionExpressionIR &condition) {
			                 return ExecutionExpressionIREquals(condition, *parts.condition);
		                 })) {
			codegen_plan.conditions.push_back(*parts.condition);
		}
	}
	if (predicate) {
		codegen_plan.guards_valid_rows = SljitTypedExpressionTreeFastPathSupported(*predicate);
		codegen_plan.guards_nullable_rows =
		    codegen_plan.guards_valid_rows && SljitTypedExpressionTreeAcceptsWithoutBranch(*predicate);
		return;
	}
	codegen_plan.guards_valid_rows = valid_rows && !codegen_plan.conditions.empty();
	codegen_plan.guards_nullable_rows = nullable_rows;
}

static bool BuildSljitGroupedFusedTypedAggregateCodegenPlan(optional_ptr<const ExecutionExpressionIR> predicate,
                                                            const vector<SljitNativeRegionExpressionPlan> &payloads,
                                                            const vector<ExecutionRegionAggregateInput> &aggregates,
                                                            const ExecutionRegionAggregateContract &contract,
                                                            SljitGroupedFusedTypedAggregateCodegenPlan &codegen_plan) {
	if (!contract.grouped_state_layout_ready || payloads.size() != aggregates.size() || payloads.empty()) {
		return false;
	}
	codegen_plan = SljitGroupedFusedTypedAggregateCodegenPlan();
	codegen_plan.payloads.resize(payloads.size());
	codegen_plan.payload_parts.resize(payloads.size());
	codegen_plan.payload_descriptors.resize(payloads.size());
	if (predicate) {
		auto predicate_plan = BuildSljitTypedExpressionTreePlan(*predicate);
		if (!predicate_plan.supported) {
			return false;
		}
		codegen_plan.tree_node_count += predicate_plan.node_count;
	}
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
	PlanSljitGroupedGuardedRows(predicate, payloads, codegen_plan);
	return codegen_plan.has_typed_payload;
}

unique_ptr<ExecutionRegionCodeHandle> BuildSljitNativeGroupedFusedTypedExpressionAggregateUpdate(
    optional_ptr<const ExecutionExpressionIR> predicate, const vector<SljitNativeRegionExpressionPlan> &payloads,
    const vector<ExecutionRegionAggregateInput> &aggregates, const ExecutionRegionAggregateContract &contract,
    SljitNativeAggregateUpdateFunction &function, string &error) {
	SljitGroupedFusedTypedAggregateCodegenPlan codegen_plan;
	if (!BuildSljitGroupedFusedTypedAggregateCodegenPlan(predicate, payloads, aggregates, contract, codegen_plan)) {
		error = "unsupported fused grouped typed aggregate payload shape";
		return nullptr;
	}

	// the row's state stays in a register; the arrays its address comes from and the sources' data pointers, most used
	// first, take the registers left. No loop resumes after a helper call
	SljitKernelFrame frame(5, GetSljitNativeVectorRegisterLayout().saved_register_count);
	const auto state_reg = frame.AllocateRegister();
	const auto kept_rows_cursor = predicate ? frame.AllocateRegister() : 0;
	if (!state_reg || (predicate && !kept_rows_cursor)) {
		error = "unsupported fused grouped typed aggregate register frame";
		return nullptr;
	}
	const auto addresses = frame.AllocateInvariant(
	    {SLJIT_MEM1(SLJIT_S0), NumericCast<sljit_sw>(offsetof(SljitNativeVectorInput, aggregate_state_addresses))});
	const auto address_sel = frame.AllocateInvariant(
	    {SLJIT_MEM1(SLJIT_S0), NumericCast<sljit_sw>(offsetof(SljitNativeVectorInput, aggregate_state_address_sel))});
	vector<reference<const ExecutionExpressionIR>> predicates;
	if (predicate) {
		predicates.push_back(*predicate);
	}
	auto hoists = BuildSljitAggregateSourceDataPointerHoists(payloads, predicates, frame);
	const auto source_data_hoists = hoists;

	auto compiler = sljit_create_compiler(nullptr);
	if (!compiler) {
		error = "failed to create SLJIT compiler";
		return nullptr;
	}

	const auto shared_value_offset = SljitTypedExpressionTreeSpillSize(codegen_plan.tree_node_count);
	const auto guard_mask_offset =
	    shared_value_offset + (codegen_plan.shared_binary.Enabled() ? NumericCast<sljit_sw>(sizeof(sljit_sw)) : 0);
	const auto guard_probe_offset = guard_mask_offset + NumericCast<sljit_sw>(sizeof(sljit_sw));
	const bool guards_rows = codegen_plan.guards_valid_rows || codegen_plan.guards_nullable_rows;
	auto local_size = guards_rows
	                      ? guard_probe_offset + SljitRowShapeLoops::GuardProbeSize(codegen_plan.value_sources.size() +
	                                                                                codegen_plan.conditions.size())
	                      : guard_mask_offset;
	const auto expressions = SljitUpdateRowExpressions(predicate, payloads);
	AppendSljitTypedExpressionTreeConstantHoists(expressions, hoists, local_size);
	AppendSljitTypedExpressionTreeStringMatchHoists(expressions, hoists, local_size);
	vector<idx_t> tree_sources;
	for (auto &expression : expressions) {
		CollectSljitTypedExpressionTreeReferences(expression.get(), tree_sources);
	}
	AppendSljitTypedExpressionTreeSelectionHoists(tree_sources, hoists, local_size);
	const auto logical_selection = SljitOperand::Stack(local_size);
	local_size += NumericCast<sljit_sw>(sizeof(sljit_sw));
	const auto kept_rows_offset = AlignValue<sljit_sw, 16>(local_size);
	if (predicate && guards_rows) {
		local_size = kept_rows_offset + NumericCast<sljit_sw>(STANDARD_VECTOR_SIZE * sizeof(sel_t));
	}
	vector<SljitArithmeticOverflowSite> overflows;
	sljit_emit_enter(compiler, 0, SLJIT_ARGS1V(P), SljitTypedExpressionTreeEnterScratches(frame.ScratchCount()),
	                 frame.SavedCount(), local_size);
	EmitInitSljitNativeVectorLoop(compiler);
	EmitInitSljitNativeVectorSourceArrays(compiler);
	frame.EmitLoadInvariants(compiler);
	for (auto &hoist : source_data_hoists) {
		sljit_emit_op1(compiler, SLJIT_MOV_P, hoist.location.operand, 0, SLJIT_MEM1(SLJIT_S5),
		               SljitPointerArrayOffset(hoist.source_index));
	}
	EmitSljitTypedExpressionTreeConstantHoists(compiler, hoists);
	EmitSljitLogicalSelectionHoist(compiler, logical_selection);

	SljitRowShapeLoops loops(compiler, overflows, SljitLoopKernel::GROUPED_AGGREGATE);
	loops.hoists = &hoists;
	loops.logical_selection = logical_selection;
	loops.predicate = predicate;
	// loads the row's state, as the loop being emitted reaches it
	std::function<void()> emit_load_state;
	auto row_index_reg = [](const SljitTreeRowAccess &row) {
		return row.index_mode == SljitTypedExpressionTreeFastIndexMode::FLAT ? SLJIT_S1 : SLJIT_S3;
	};
	// a payload's update at a row that branches on what may skip it
	auto emit_payload = [&](idx_t payload_idx, const SljitTreeRowAccess &row, bool shared) {
		auto &descriptor = codegen_plan.payload_descriptors[payload_idx];
		const auto state_offset = contract.grouped_state_offsets[descriptor.aggregate_index];
		if (descriptor.primitive_kind == AggregatePrimitiveUpdateKind::COUNT_STAR) {
			EmitSljitGroupedAggregateIncrementInt64Immediate(compiler, state_reg, state_offset,
			                                                 descriptor.state_value_offset);
			return;
		}
		const auto index_reg = row_index_reg(row);
		const bool flat = index_reg == SLJIT_S1;
		auto &payload = payloads[payload_idx];
		const bool counts = descriptor.primitive_kind == AggregatePrimitiveUpdateKind::COUNT;
		vector<sljit_jump *> payload_null;
		if (counts && payload.kind == SljitNativeRegionExpressionKind::REFERENCE) {
			if (row.nullable) {
				payload_null.push_back(EmitJumpIfFusedAggregateReferenceNull(compiler, payload, !flat, index_reg));
			}
		} else if (shared && codegen_plan.shared_binary.lanes[payload_idx].matched) {
			EmitSljitSharedBinaryPayloadLane(
			    compiler, codegen_plan.shared_binary.lanes[payload_idx], 0, shared_value_offset,
			    flat ? SljitAggregateExpressionIndexMode::FLAT : SljitAggregateExpressionIndexMode::SELECTED, overflows,
			    row.hoists);
		} else if (payload.kind == SljitNativeRegionExpressionKind::REFERENCE) {
			auto source_is_null = EmitLoadFusedAggregateReferenceValue(compiler, descriptor, payload, !flat,
			                                                           row.nullable, index_reg, row.hoists);
			if (source_is_null) {
				payload_null.push_back(source_is_null);
			}
		} else {
			idx_t spill_index = 0;
			EmitSljitTypedExpressionTreeValueReg(compiler, *payload.expression_tree, spill_index, overflows, row,
			                                     payload_null);
		}
		if (counts) {
			EmitSljitGroupedAggregateIncrementInt64Immediate(compiler, state_reg, state_offset,
			                                                 descriptor.state_value_offset);
		} else {
			EmitSljitGroupedAggregateUpdateValueImmediate(compiler, descriptor, state_reg, state_offset, SLJIT_R2);
		}
		SetSljitJumpLabels(payload_null, sljit_emit_label(compiler));
	};
	loops.emit_row = [&](SljitRowShape, const SljitTreeRowAccess &row) {
		emit_load_state();
		const bool shared = codegen_plan.shared_binary.Enabled() && !row.nullable;
		if (shared) {
			const bool flat = row.index_mode == SljitTypedExpressionTreeFastIndexMode::FLAT;
			EmitSljitSharedBinaryPayloadBase(compiler, codegen_plan.shared_binary, 0, shared_value_offset,
			                                 flat ? SljitAggregateExpressionIndexMode::FLAT
			                                      : SljitAggregateExpressionIndexMode::SELECTED,
			                                 overflows, row.hoists);
		}
		for (idx_t payload_idx = 0; payload_idx < payloads.size(); payload_idx++) {
			emit_payload(payload_idx, row, shared);
		}
	};
	loops.guards_valid_rows = codegen_plan.guards_valid_rows;
	loops.guards_nullable_rows = codegen_plan.guards_nullable_rows;
	if (guards_rows) {
		loops.guarded_null_sources = codegen_plan.value_sources;
		loops.guarded_conditions = codegen_plan.conditions;
		loops.guard_probe_offset = guard_probe_offset;
		loops.kept_rows_cursor = kept_rows_cursor;
		loops.kept_rows_offset = kept_rows_offset;
		if (predicate) {
			// a row costs the collecting loop little: an outcome rarer than 1 in 16 predicts better than that
			loops.guard_rare_shift = 4;
		}
		// a row the predicate, if any, keeps
		loops.emit_guarded_row = [&](SljitRowShape shape, const SljitTreeRowAccess &row) {
			if (!row.nullable && codegen_plan.conditions.empty()) {
				loops.emit_row(shape, row);
				return;
			}
			emit_load_state();
			for (idx_t payload_idx = 0; payload_idx < payloads.size(); payload_idx++) {
				auto &parts = codegen_plan.payload_parts[payload_idx];
				const bool may_skip = parts.condition || (row.nullable && !parts.value_sources.empty());
				if (!may_skip || !(row.nullable ? parts.nullable_by_outcome : parts.valid_by_outcome)) {
					emit_payload(payload_idx, row, false);
					continue;
				}
				auto &descriptor = codegen_plan.payload_descriptors[payload_idx];
				EmitSljitAggregatePayloadOutcomeReg(compiler, SljitOperand {}, parts.condition, parts.value_sources,
				                                    SljitOperand::Stack(guard_mask_offset), overflows, row);
				if (descriptor.ReadsValue()) {
					sljit_emit_op2(compiler, SLJIT_SUB, SLJIT_MEM1(SLJIT_SP), guard_mask_offset, SLJIT_IMM, 0, SLJIT_R2,
					               0);
				}
				EmitSljitGroupedAggregateGuardedUpdateImmediate(
				    compiler, descriptor, state_reg, contract.grouped_state_offsets[descriptor.aggregate_index],
				    guard_mask_offset, []() {},
				    [&]() {
					    // the value the row's bits hold, NULL or not
					    auto value_row = row;
					    value_row.nullable = false;
					    if (!parts.value_tree) {
						    const auto index_reg = row_index_reg(row);
						    EmitLoadFusedAggregateReferenceValue(compiler, descriptor, payloads[payload_idx],
						                                         index_reg != SLJIT_S1, false, index_reg, row.hoists);
						    return;
					    }
					    idx_t spill_index = 0;
					    vector<sljit_jump *> null_exits;
					    EmitSljitTypedExpressionTreeValueReg(compiler, *parts.value_tree, spill_index, overflows,
					                                         value_row, null_exits);
					    D_ASSERT(null_exits.empty());
				    });
			}
		};
	}
	// a batch reaches its states through a selection of their addresses or by loop row: each shape has a loop for
	// either
	auto emit_load_address = [&](sljit_s32 address_index_reg) {
		const auto addresses_reg = SljitKernelFrameRegister(compiler, addresses, SLJIT_R0);
		sljit_emit_op1(compiler, SLJIT_MOV_P, state_reg, 0, SLJIT_MEM2(addresses_reg, address_index_reg), 3);
	};
	loops.emit_shape = [&](SljitRowShape shape, vector<sljit_jump *> &exits) {
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_S1, 0, SLJIT_IMM, 0);
		const auto address_sel_reg = SljitKernelFrameRegister(compiler, address_sel, SLJIT_R0);
		auto no_address_sel = sljit_emit_cmp(compiler, SLJIT_EQUAL, address_sel_reg, 0, SLJIT_IMM, 0);
		emit_load_state = [&]() {
			const auto row_sel_reg = SljitKernelFrameRegister(compiler, address_sel, SLJIT_R1);
			sljit_emit_op1(compiler, SLJIT_MOV_U32, SLJIT_R1, 0, SLJIT_MEM2(row_sel_reg, SLJIT_S1), 2);
			emit_load_address(SLJIT_R1);
		};
		exits = loops.EmitShapeLoop(shape);
		sljit_set_label(no_address_sel, sljit_emit_label(compiler));
		emit_load_state = [&]() {
			emit_load_address(SLJIT_S1);
		};
		auto by_loop_row = loops.EmitShapeLoop(shape);
		exits.insert(exits.end(), by_loop_row.begin(), by_loop_row.end());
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
