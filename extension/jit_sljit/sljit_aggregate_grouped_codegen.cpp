#include "sljit_native_codegen.hpp"

#include "sljit_aggregate_fused_codegen.hpp"
#include "sljit_aggregate_primitive_codegen.hpp"
#include "sljit_aggregate_run_carried_codegen.hpp"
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
	//! whether the outcome and the value the row's bits give are known without a branch, whatever the aggregate
	bool computes_without_branch = false;
};

struct SljitGroupedAggregateCodegenPlan : SljitFusedAggregateCodegenPlan {
	vector<SljitGroupedPayloadParts> payload_parts;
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
                                        SljitGroupedAggregateCodegenPlan &codegen_plan) {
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
		parts.computes_without_branch =
		    (!parts.condition || SljitTypedExpressionTreeAcceptsWithoutBranch(*parts.condition)) &&
		    (!parts.value_tree || (SljitTypedExpressionTreeIsNullStrict(*parts.value_tree) &&
		                           SljitTypedExpressionTreeEvaluatesAnyBits(*parts.value_tree)));
		parts.nullable_by_outcome = parts.valid_by_outcome && parts.computes_without_branch;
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

static bool BuildSljitGroupedAggregateCodegenPlan(optional_ptr<const ExecutionExpressionIR> predicate,
                                                  const vector<SljitNativeRegionExpressionPlan> &payloads,
                                                  const vector<ExecutionRegionAggregateInput> &aggregates,
                                                  const ExecutionRegionAggregateContract &contract,
                                                  SljitGroupedAggregateCodegenPlan &codegen_plan) {
	if (payloads.empty() || !BuildSljitFusedAggregateCodegenPlan(payloads, aggregates, contract, codegen_plan)) {
		return false;
	}
	if (predicate) {
		auto predicate_plan = BuildSljitTypedExpressionTreePlan(*predicate);
		if (!predicate_plan.supported) {
			return false;
		}
		codegen_plan.tree_node_count += predicate_plan.node_count;
	}
	// the shared value is computed before the first payload updates: every row without NULLs must need it
	for (idx_t payload_idx = 0; payload_idx < payloads.size(); payload_idx++) {
		if (codegen_plan.payload_descriptors[payload_idx].has_payload &&
		    !codegen_plan.payloads[payload_idx].fast_path.fast_path_supported) {
			codegen_plan.shared_binary = SljitSharedBinaryPayloadPlan();
		}
	}
	codegen_plan.payload_parts.resize(payloads.size());
	PlanSljitGroupedGuardedRows(predicate, payloads, codegen_plan);
	return true;
}

static sljit_s32 SljitGroupedRowIndexRegister(const SljitTreeRowAccess &row) {
	return row.index_mode == SljitTypedExpressionTreeFastIndexMode::FLAT ? SLJIT_S1 : SLJIT_S3;
}

//! A payload's update of the state at state_reg, at a row that branches on what may skip it. shared: the payload may
//! take the value the row's payloads share, at shared_value_offset
static void EmitSljitGroupedPayloadUpdate(struct sljit_compiler *compiler,
                                          const vector<SljitNativeRegionExpressionPlan> &payloads,
                                          const ExecutionRegionAggregateContract &contract,
                                          const SljitGroupedAggregateCodegenPlan &codegen_plan, idx_t payload_idx,
                                          sljit_s32 state_reg, const SljitTreeRowAccess &row, bool shared,
                                          sljit_sw shared_value_offset,
                                          vector<SljitArithmeticOverflowSite> &overflows) {
	auto &descriptor = codegen_plan.payload_descriptors[payload_idx];
	const auto state_offset = contract.grouped_state_offsets[descriptor.aggregate_index];
	if (descriptor.primitive_kind == AggregatePrimitiveUpdateKind::COUNT_STAR) {
		EmitSljitGroupedAggregateIncrementInt64Immediate(compiler, state_reg, state_offset,
		                                                 descriptor.state_value_offset);
		return;
	}
	const auto index_reg = SljitGroupedRowIndexRegister(row);
	const bool selected = row.index_mode == SljitTypedExpressionTreeFastIndexMode::SELECTED;
	auto &payload = payloads[payload_idx];
	const bool counts = descriptor.primitive_kind == AggregatePrimitiveUpdateKind::COUNT;
	vector<sljit_jump *> payload_null;
	if (counts && payload.kind == SljitNativeRegionExpressionKind::REFERENCE) {
		if (row.nullable) {
			payload_null.push_back(EmitJumpIfFusedAggregateReferenceNull(compiler, payload, selected, index_reg));
		}
	} else if (shared && codegen_plan.shared_binary.lanes[payload_idx].matched) {
		EmitSljitSharedBinaryPayloadLane(
		    compiler, codegen_plan.shared_binary.lanes[payload_idx], 0, shared_value_offset,
		    selected ? SljitAggregateExpressionIndexMode::SELECTED : SljitAggregateExpressionIndexMode::FLAT, overflows,
		    row.hoists);
	} else if (payload.kind == SljitNativeRegionExpressionKind::REFERENCE) {
		auto source_is_null = EmitLoadFusedAggregateReferenceValue(compiler, descriptor, payload, selected,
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
}

//! What the loops over a batch in runs of one state each hold in registers
struct SljitGroupedRunCarriedPlan {
	vector<SljitRunCarriedLane> lanes;
	//! what the computed payloads read: their sources' data in registers past the lanes', the rest in stack slots
	vector<SljitTypedExpressionTreeLoopHoist> hoists;
	sljit_s32 scratch_count = 0;
	sljit_s32 float_count = 0;
};

//! The run loops hold a batch's validity array in the seventh saved register
static constexpr sljit_s32 SLJIT_GROUPED_RUN_SAVED_REGISTERS = 7;

static SljitGroupedRunCarriedPlan
PlanSljitGroupedRunCarriedLoops(const vector<SljitNativeRegionExpressionPlan> &payloads,
                                const ExecutionRegionAggregateContract &contract,
                                const SljitGroupedAggregateCodegenPlan &codegen_plan,
                                const vector<SljitTypedExpressionTreeLoopHoist> &stack_hoists) {
	SljitGroupedRunCarriedPlan result;
	auto &descriptors = codegen_plan.payload_descriptors;
	auto &lanes = result.lanes;
	PlanSljitRunCarriedLanes(payloads, descriptors, contract, SLJIT_GROUPED_RUN_SAVED_REGISTERS, lanes,
	                         result.scratch_count, result.float_count);
	for (idx_t lane_idx = 0; lane_idx < lanes.size(); lane_idx++) {
		auto &parts = codegen_plan.payload_parts[lane_idx];
		auto &lane = lanes[lane_idx];
		if (!lane.carried || !descriptors[lane_idx].has_payload) {
			continue;
		}
		// a DOUBLE extremum branches on its order
		lane.nulls_by_outcome =
		    parts.computes_without_branch &&
		    !(lane.double_value && AggregatePrimitiveFacts(descriptors[lane_idx].primitive_kind).IsExtremum());
		lane.by_outcome = parts.condition && lane.nulls_by_outcome;
		lane.skips_valid_rows =
		    payloads[lane_idx].ComputesTree() && !codegen_plan.payloads[lane_idx].fast_path.fast_path_supported;
	}
	PlanSljitRunCarriedData(payloads, descriptors, SLJIT_GROUPED_RUN_SAVED_REGISTERS, lanes, result.scratch_count);
	auto add_data_hoist = [&](idx_t source_index, sljit_s32 data) {
		SljitTypedExpressionTreeLoopHoist hoist;
		hoist.source_index = source_index;
		hoist.location = SljitOperand::Register(data);
		result.hoists.push_back(hoist);
	};
	for (idx_t lane_idx = 0; lane_idx < lanes.size(); lane_idx++) {
		if (lanes[lane_idx].data) {
			add_data_hoist(payloads[lane_idx].source_index, lanes[lane_idx].data);
		}
	}
	vector<idx_t> tree_sources;
	for (auto &expression : SljitUpdateRowExpressions(nullptr, payloads)) {
		CollectSljitTypedExpressionTreeReferences(expression.get(), tree_sources);
	}
	for (auto source_index : tree_sources) {
		sljit_s32 data;
		if (!TryGetSljitTypedExpressionTreeSourceDataHoist(&result.hoists, source_index, data) &&
		    GetSljitTargetCapabilities().registers.CanEnter(result.scratch_count + 1,
		                                                    SLJIT_GROUPED_RUN_SAVED_REGISTERS)) {
			add_data_hoist(source_index, SLJIT_R(result.scratch_count++));
		}
	}
	result.hoists.insert(result.hoists.end(), stack_hoists.begin(), stack_hoists.end());
	return result;
}

//! A batch whose rows reach their states in runs, one run per state, carries each run's states in registers: its rows
//! update no memory, and the states are stored once, when the next run starts
static void EmitSljitGroupedRunCarriedLoops(struct sljit_compiler *compiler,
                                            const vector<SljitNativeRegionExpressionPlan> &payloads,
                                            const ExecutionRegionAggregateContract &contract,
                                            const SljitGroupedAggregateCodegenPlan &codegen_plan,
                                            const SljitGroupedRunCarriedPlan &run_plan, sljit_sw mask_offset,
                                            sljit_sw run_offset, vector<SljitArithmeticOverflowSite> &overflows) {
	sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
	               offsetof(SljitNativeVectorInput, aggregate_run_starts));
	auto not_in_runs = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0);
	for (auto &hoist : run_plan.hoists) {
		if (hoist.source_index != DConstants::INVALID_INDEX) {
			sljit_emit_op1(compiler, SLJIT_MOV_P, hoist.location.operand, 0, SLJIT_MEM1(SLJIT_S5),
			               SljitPointerArrayOffset(hoist.source_index));
		}
	}
	vector<idx_t> lane_sources;
	for (auto &payload : payloads) {
		lane_sources.push_back(payload.source_index);
	}
	auto row_access = [&](SljitRunCarriedRowShape shape) {
		SljitTreeRowAccess row;
		if (shape == SljitRunCarriedRowShape::COMMON_SELECTED) {
			row.index_mode = SljitTypedExpressionTreeFastIndexMode::LOGICAL;
		} else if (shape == SljitRunCarriedRowShape::SELECTED) {
			row.index_mode = SljitTypedExpressionTreeFastIndexMode::SELECTED;
		}
		row.hoists = &run_plan.hoists;
		row.nullable = shape != SljitRunCarriedRowShape::FLAT;
		return row;
	};
	SljitRunCarriedLaneEmitters emitters;
	emitters.mask_offset = mask_offset;
	emitters.emit_state_update = [&](idx_t lane_idx, SljitRunCarriedRowShape shape) {
		EmitSljitGroupedPayloadUpdate(compiler, payloads, contract, codegen_plan, lane_idx, SLJIT_S4, row_access(shape),
		                              false, 0, overflows);
	};
	emitters.emit_outcome = [&](idx_t lane_idx, SljitRunCarriedRowShape shape) {
		auto &parts = codegen_plan.payload_parts[lane_idx];
		EmitSljitAggregatePayloadOutcomeReg(compiler, SljitOperand {}, parts.condition, parts.value_sources,
		                                    SljitOperand::Stack(mask_offset), overflows, row_access(shape));
	};
	emitters.emit_value = [&](idx_t lane_idx, SljitRunCarriedRowShape shape, bool by_outcome,
	                          vector<sljit_jump *> &skips) {
		auto row = row_access(shape);
		if (!payloads[lane_idx].ComputesTree()) {
			if (codegen_plan.payload_descriptors[lane_idx].ReadsValue()) {
				EmitLoadFusedAggregateReferenceValue(compiler, codegen_plan.payload_descriptors[lane_idx],
				                                     payloads[lane_idx], shape == SljitRunCarriedRowShape::SELECTED,
				                                     false, SljitGroupedRowIndexRegister(row), row.hoists);
			}
			return;
		}
		row.nullable = row.nullable && !by_outcome;
		idx_t spill_index = 0;
		EmitSljitTypedExpressionTreeValueReg(compiler,
		                                     by_outcome ? *codegen_plan.payload_parts[lane_idx].value_tree
		                                                : *payloads[lane_idx].expression_tree,
		                                     spill_index, overflows, row, skips);
	};
	auto emit_rows = [&](SljitRunCarriedRowShape shape, bool nulls_by_outcome) {
		EmitSljitRunCarriedRuns(compiler, payloads, codegen_plan.payload_descriptors, run_plan.lanes, lane_sources,
		                        shape, emitters, nulls_by_outcome, run_offset);
		sljit_emit_return_void(compiler);
	};
	const bool nulls_by_outcome =
	    std::any_of(run_plan.lanes.begin(), run_plan.lanes.end(),
	                [](const SljitRunCarriedLane &lane) { return lane.nulls_by_outcome && !lane.by_outcome; });
	auto emit_loop = [&](SljitRunCarriedRowShape shape) {
		if (nulls_by_outcome && shape != SljitRunCarriedRowShape::FLAT) {
			auto branches = EmitSljitSkipShapeUnless(
			    compiler, NumericCast<sljit_sw>(offsetof(SljitNativeVectorInput, sources_often_null)));
			emit_rows(shape, true);
			sljit_set_label(branches, sljit_emit_label(compiler));
		}
		emit_rows(shape, false);
	};
	for (auto &entry : {std::make_pair(offsetof(SljitNativeVectorInput, expression_tree_flat_all_valid),
	                                   SljitRunCarriedRowShape::FLAT),
	                    std::make_pair(offsetof(SljitNativeVectorInput, expression_tree_flat_no_selection),
	                                   SljitRunCarriedRowShape::FLAT_NULLABLE)}) {
		auto skip = EmitSljitSkipShapeUnless(compiler, NumericCast<sljit_sw>(entry.first));
		emit_loop(entry.second);
		sljit_set_label(skip, sljit_emit_label(compiler));
	}
	sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
	               offsetof(SljitNativeVectorInput, source_common_sel));
	auto own_selections = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0);
	emit_loop(SljitRunCarriedRowShape::COMMON_SELECTED);
	sljit_set_label(own_selections, sljit_emit_label(compiler));
	emit_loop(SljitRunCarriedRowShape::SELECTED);
	sljit_set_label(not_in_runs, sljit_emit_label(compiler));
}

unique_ptr<ExecutionRegionCodeHandle> BuildSljitNativeGroupedAggregateUpdate(
    optional_ptr<const ExecutionExpressionIR> predicate, const vector<SljitNativeRegionExpressionPlan> &payloads,
    const vector<ExecutionRegionAggregateInput> &aggregates, const ExecutionRegionAggregateContract &contract,
    SljitNativeAggregateUpdateFunction &function, bool &walks_runs, string &error) {
	SljitGroupedAggregateCodegenPlan codegen_plan;
	if (!BuildSljitGroupedAggregateCodegenPlan(predicate, payloads, aggregates, contract, codegen_plan)) {
		error = "unsupported grouped aggregate payload shape";
		return nullptr;
	}

	// the row's state stays in a register; the arrays its address comes from and the sources' data pointers, most used
	// first, take the registers left. No loop resumes after a helper call
	SljitKernelFrame frame(5, GetSljitNativeVectorRegisterLayout().saved_register_count);
	const auto state_reg = frame.AllocateRegister();
	const auto kept_rows_cursor = predicate ? frame.AllocateRegister() : 0;
	if (!state_reg || (predicate && !kept_rows_cursor)) {
		error = "unsupported grouped aggregate register frame";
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
	                      : guard_probe_offset;
	const auto expressions = SljitUpdateRowExpressions(predicate, payloads);
	AppendSljitTypedExpressionTreeConstantHoists(expressions, hoists, local_size);
	AppendSljitTypedExpressionTreeStringMatchHoists(expressions, hoists, local_size);
	vector<idx_t> selected_sources;
	for (auto &expression : expressions) {
		CollectSljitTypedExpressionTreeReferences(expression.get(), selected_sources);
	}
	// the run loops hold the state where an evaluator finds the selection of a source without a hoist
	for (auto &parts : codegen_plan.payload_parts) {
		for (auto source_index : parts.value_sources) {
			if (!predicate && parts.computes_without_branch &&
			    std::find(selected_sources.begin(), selected_sources.end(), source_index) == selected_sources.end()) {
				selected_sources.push_back(source_index);
			}
		}
	}
	AppendSljitTypedExpressionTreeSelectionHoists(selected_sources, hoists, local_size);
	const auto logical_selection = SljitOperand::Stack(local_size);
	local_size += NumericCast<sljit_sw>(sizeof(sljit_sw));
	const auto kept_rows_offset = AlignValue<sljit_sw, 16>(local_size);
	if (predicate && guards_rows) {
		local_size = kept_rows_offset + NumericCast<sljit_sw>(STANDARD_VECTOR_SIZE * sizeof(sel_t));
	}
	vector<SljitArithmeticOverflowSite> overflows;
	auto scratch_count = frame.ScratchCount();
	auto saved_count = frame.SavedCount();
	sljit_s32 float_count = 2;
	SljitGroupedRunCarriedPlan run_plan;
	const auto run_offset = local_size;
	if (!predicate) {
		// what follows the frame's data pointers lies on the stack
		run_plan = PlanSljitGroupedRunCarriedLoops(
		    payloads, contract, codegen_plan,
		    vector<SljitTypedExpressionTreeLoopHoist>(hoists.begin() + NumericCast<int64_t>(source_data_hoists.size()),
		                                              hoists.end()));
	}
	walks_runs = std::any_of(run_plan.lanes.begin(), run_plan.lanes.end(),
	                         [](const SljitRunCarriedLane &lane) { return lane.carried; });
	if (walks_runs) {
		local_size += NumericCast<sljit_sw>(sizeof(sljit_sw));
		scratch_count = MaxValue(scratch_count, run_plan.scratch_count);
		saved_count = MaxValue(saved_count, SLJIT_GROUPED_RUN_SAVED_REGISTERS);
		float_count = MaxValue(float_count, run_plan.float_count);
	}
	sljit_emit_enter(compiler, 0, SLJIT_ARGS1V(P), scratch_count | SLJIT_ENTER_FLOAT(float_count), saved_count,
	                 local_size);
	EmitInitSljitNativeVectorLoop(compiler);
	EmitInitSljitNativeVectorSourceArrays(compiler);
	EmitSljitTypedExpressionTreeConstantHoists(compiler, hoists);
	EmitSljitLogicalSelectionHoist(compiler, logical_selection);
	if (walks_runs) {
		EmitSljitGroupedRunCarriedLoops(compiler, payloads, contract, codegen_plan, run_plan, guard_mask_offset,
		                                run_offset, overflows);
	}
	frame.EmitLoadInvariants(compiler);
	for (auto &hoist : source_data_hoists) {
		sljit_emit_op1(compiler, SLJIT_MOV_P, hoist.location.operand, 0, SLJIT_MEM1(SLJIT_S5),
		               SljitPointerArrayOffset(hoist.source_index));
	}

	SljitRowShapeLoops loops(compiler, overflows, SljitLoopKernel::GROUPED_AGGREGATE);
	loops.hoists = &hoists;
	loops.logical_selection = logical_selection;
	loops.predicate = predicate;
	// loads the row's state, as the loop being emitted reaches it
	std::function<void()> emit_load_state;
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
			EmitSljitGroupedPayloadUpdate(compiler, payloads, contract, codegen_plan, payload_idx, state_reg, row,
			                              shared, shared_value_offset, overflows);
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
					EmitSljitGroupedPayloadUpdate(compiler, payloads, contract, codegen_plan, payload_idx, state_reg,
					                              row, false, shared_value_offset, overflows);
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
						    const auto index_reg = SljitGroupedRowIndexRegister(row);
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
