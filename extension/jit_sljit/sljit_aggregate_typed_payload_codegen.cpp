#include "sljit_aggregate_typed_payload_codegen.hpp"

#include "sljit_aggregate_payload_descriptor.hpp"
#include "sljit_aggregate_fused_codegen.hpp"
#include "sljit_codegen_util.hpp"

#include "duckdb/common/exception.hpp"

namespace duckdb {

bool TryPlanSljitAggregatePayload(const SljitNativeRegionExpressionPlan &payload,
                                  const ExecutionRegionAggregateInput &aggregate,
                                  SljitTypedExpressionTreePlan &payload_plan,
                                  SljitAggregatePayloadDescriptor &descriptor) {
	if (!SljitTryBindAggregatePayloadDescriptor(payload, aggregate, descriptor)) {
		return false;
	}
	if (!descriptor.has_payload) {
		return true;
	}
	// COUNT reads only whether the payload is NULL: a tree's value is evaluated and dropped, a NULL result skips it
	if (descriptor.primitive_kind == AggregatePrimitiveUpdateKind::COUNT) {
		if (payload.kind == SljitNativeRegionExpressionKind::REFERENCE) {
			payload_plan.supported = true;
			payload_plan.fast_path.fast_path_supported = true;
			return true;
		}
		if (payload.kind != SljitNativeRegionExpressionKind::TYPED_EXPRESSION_TREE || !payload.expression_tree) {
			return false;
		}
		payload_plan = BuildSljitTypedExpressionTreePlan(*payload.expression_tree);
		return payload_plan.supported;
	}
	// A grouped DOUBLE sum adds each row to its group's state in source order, as DuckDB's does; a DOUBLE column's
	// reference loads the value's bits as a machine word
	if (descriptor.primitive_kind == AggregatePrimitiveUpdateKind::SUM_DOUBLE) {
		if (payload.kind == SljitNativeRegionExpressionKind::REFERENCE) {
			payload_plan.supported = payload.integer_kind == SljitNativeIntegerKind::INT64;
			payload_plan.fast_path.fast_path_supported = true;
			return payload_plan.supported;
		}
		if (payload.kind != SljitNativeRegionExpressionKind::TYPED_EXPRESSION_TREE || !payload.expression_tree) {
			return false;
		}
		payload_plan = BuildSljitTypedExpressionTreePlan(*payload.expression_tree);
		return SljitAggregateTypedPayloadPlanSupported(payload_plan, descriptor);
	}
	// An extremum or an average reads a column's value as its type (a DOUBLE's bits as a machine word), or an integer
	// typed tree's value, FILTER's CASE included
	if (!AggregatePrimitiveFacts(descriptor.primitive_kind).IsAccumulation()) {
		if (payload.kind == SljitNativeRegionExpressionKind::TYPED_EXPRESSION_TREE) {
			if (!payload.expression_tree || descriptor.value_abi == SljitAggregatePayloadValueABI::DOUBLE) {
				return false;
			}
			payload_plan = BuildSljitTypedExpressionTreePlan(*payload.expression_tree);
			return SljitAggregateTypedPayloadPlanSupported(payload_plan, descriptor);
		}
		if (payload.kind != SljitNativeRegionExpressionKind::REFERENCE) {
			return false;
		}
		if (descriptor.value_abi == SljitAggregatePayloadValueABI::DOUBLE) {
			payload_plan.supported = payload.integer_kind == SljitNativeIntegerKind::INT64;
		} else {
			SljitNativeIntegerKind state_kind;
			payload_plan.supported =
			    descriptor.TryGetTypedIntegerKind(state_kind) && payload.integer_kind == state_kind;
		}
		payload_plan.fast_path.fast_path_supported = true;
		return payload_plan.supported;
	}
	if (!AggregatePrimitiveFacts(descriptor.primitive_kind).IsIntegerSum()) {
		return false;
	}
	// a tree yields one signed machine word; a column loads at its own width
	if (payload.kind == SljitNativeRegionExpressionKind::REFERENCE) {
		payload_plan.supported = true;
		payload_plan.fast_path.fast_path_supported = true;
		return true;
	}
	if (payload.kind != SljitNativeRegionExpressionKind::TYPED_EXPRESSION_TREE || !payload.expression_tree) {
		return false;
	}
	payload_plan = BuildSljitTypedExpressionTreePlan(*payload.expression_tree);
	return descriptor.IsMachineWord() && SljitAggregateTypedPayloadPlanSupported(payload_plan, descriptor);
}

vector<reference<const ExecutionExpressionIR>>
SljitUpdateRowExpressions(optional_ptr<const ExecutionExpressionIR> predicate,
                          const vector<SljitNativeRegionExpressionPlan> &payloads) {
	vector<reference<const ExecutionExpressionIR>> result;
	if (predicate) {
		result.push_back(*predicate);
	}
	for (auto &payload : payloads) {
		if (payload.expression_tree) {
			result.push_back(*payload.expression_tree);
		}
	}
	return result;
}

vector<bool> SljitStringMatchOnlySources(optional_ptr<const ExecutionExpressionIR> predicate,
                                         const vector<reference<const ExecutionExpressionIR>> &value_expressions,
                                         const vector<SljitNativeRegionExpressionPlan> &payloads, idx_t source_count) {
	vector<bool> result(source_count, false);
	for (auto source_index :
	     CollectSljitTypedExpressionTreeStringMatchOnlySources(predicate.get(), value_expressions)) {
		result[source_index] = true;
	}
	// an aggregate of a column reads it, if only its validity
	for (auto &payload : payloads) {
		if (payload.kind == SljitNativeRegionExpressionKind::REFERENCE && payload.source_index < source_count) {
			result[payload.source_index] = false;
		}
	}
	return result;
}

void EmitSljitAggregatePayloadOutcomeReg(struct sljit_compiler *compiler, const SljitOperand &outcome,
                                         optional_ptr<const ExecutionExpressionIR> condition,
                                         const vector<idx_t> &value_sources, const SljitOperand &decided,
                                         vector<SljitArithmeticOverflowSite> &overflows,
                                         const SljitTreeRowAccess &row) {
	// what the terms so far decide: the last one in R2, those before it in terms
	auto terms = outcome;
	bool term_loaded = false;
	auto begin_term = [&]() {
		if (term_loaded) {
			if (terms.operand) {
				sljit_emit_op2(compiler, SLJIT_AND, decided.operand, decided.operand_w, terms.operand, terms.operand_w,
				               SLJIT_R2, 0);
			} else {
				sljit_emit_op1(compiler, SLJIT_MOV, decided.operand, decided.operand_w, SLJIT_R2, 0);
			}
			terms = decided;
		}
		term_loaded = true;
	};
	if (condition) {
		begin_term();
		idx_t spill_index = 0;
		if (row.nullable) {
			EmitSljitTypedExpressionTreeAcceptReg(compiler, {*condition}, spill_index, overflows, row);
		} else {
			vector<sljit_jump *> null_exits;
			EmitSljitTypedExpressionTreeValueReg(compiler, *condition, spill_index, overflows, row, null_exits);
			D_ASSERT(null_exits.empty());
		}
	}
	if (row.nullable) {
		for (auto source_index : value_sources) {
			begin_term();
			EmitSljitTypedExpressionTreeFastSourceValidBit(compiler, source_index, row.index_mode, row.hoists);
		}
	}
	if (!term_loaded) {
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R2, 0, terms.operand ? terms.operand : SLJIT_IMM,
		               terms.operand ? terms.operand_w : 1);
	} else if (terms.operand) {
		sljit_emit_op2(compiler, SLJIT_AND, SLJIT_R2, 0, SLJIT_R2, 0, terms.operand, terms.operand_w);
	}
}

static bool SljitExpressionIRIsNonNullZero(const ExecutionExpressionIR &node) {
	return node.kind == ExecutionExpressionIRKind::CONSTANT && !node.constant.IsNull() && node.constant == int64_t(0);
}

static bool TryBuildSljitConditionalSharedAggregatePlan(const vector<SljitNativeRegionExpressionPlan> &payloads,
                                                        SljitFusedAggregateCodegenPlan &codegen_plan) {
	if (payloads.size() != 2 || codegen_plan.payload_descriptors.size() != 2) {
		return false;
	}
	auto kind = codegen_plan.payload_descriptors[0].primitive_kind;
	if (kind != codegen_plan.payload_descriptors[1].primitive_kind || !AggregatePrimitiveFacts(kind).IsIntegerSum()) {
		return false;
	}
	if (!payloads[0].expression_tree || !payloads[1].expression_tree ||
	    payloads[0].return_type != payloads[1].return_type) {
		return false;
	}
	for (idx_t conditional_lane = 0; conditional_lane < 2; conditional_lane++) {
		auto shared_lane = 1 - conditional_lane;
		auto &conditional = *payloads[conditional_lane].expression_tree;
		auto &shared = *payloads[shared_lane].expression_tree;
		if (conditional.kind != ExecutionExpressionIRKind::CASE || conditional.children.size() != 2 ||
		    !conditional.children[0] || !conditional.children[1] || !conditional.else_node ||
		    !SljitExpressionIRIsNonNullZero(*conditional.else_node) ||
		    !ExecutionExpressionIREquals(*conditional.children[1], shared)) {
			continue;
		}
		auto predicate_plan = BuildSljitTypedExpressionTreePlan(*conditional.children[0]);
		auto value_plan = BuildSljitTypedExpressionTreePlan(shared);
		if (!predicate_plan.supported || predicate_plan.result.value_class != SljitTypedValueClass::BOOLEAN ||
		    !value_plan.supported || !value_plan.ResultIsInt64()) {
			return false;
		}
		codegen_plan.conditional_shared_payload = true;
		codegen_plan.conditional_lane = conditional_lane;
		codegen_plan.shared_lane = shared_lane;
		codegen_plan.shared_value = &shared;
		codegen_plan.tree_node_count = predicate_plan.node_count + value_plan.node_count;
		codegen_plan.fast_path_supported =
		    predicate_plan.fast_path.fast_path_supported && value_plan.fast_path.fast_path_supported;
		return true;
	}
	return false;
}

static bool SljitPayloadReferenceMatchesSharedBase(const SljitNativeRegionExpressionPlan &payload,
                                                   const ExecutionExpressionIR &base) {
	return payload.kind == SljitNativeRegionExpressionKind::REFERENCE &&
	       base.kind == ExecutionExpressionIRKind::REFERENCE && payload.source_index == base.ref_index &&
	       payload.return_type == base.return_type;
}

static void TryBuildSljitSharedBinaryPayloadPlanForBase(const vector<SljitNativeRegionExpressionPlan> &payloads,
                                                        const vector<SljitAggregatePayloadDescriptor> &descriptors,
                                                        const ExecutionExpressionIR &base,
                                                        SljitSharedBinaryPayloadPlan &result) {
	// the shared lanes combine the base with integer operations
	auto base_plan = BuildSljitTypedExpressionTreePlan(base);
	if (!base_plan.supported || !base_plan.fast_path.fast_path_supported ||
	    base_plan.result.value_class == SljitTypedValueClass::DOUBLE) {
		return;
	}
	SljitSharedBinaryPayloadPlan candidate;
	candidate.base = &base;
	candidate.lanes.resize(payloads.size());
	idx_t matched_count = 0;
	for (idx_t payload_idx = 0; payload_idx < payloads.size(); payload_idx++) {
		if (!descriptors[payload_idx].ReadsValue()) {
			continue;
		}
		auto &payload = payloads[payload_idx];
		auto &lane = candidate.lanes[payload_idx];
		if (SljitPayloadReferenceMatchesSharedBase(payload, base)) {
			lane.matched = true;
			lane.use_base_directly = true;
			matched_count++;
			continue;
		}
		if (payload.kind != SljitNativeRegionExpressionKind::TYPED_EXPRESSION_TREE || !payload.expression_tree) {
			continue;
		}
		auto &root = *payload.expression_tree;
		if (ExecutionExpressionIREquals(root, base)) {
			lane.matched = true;
			lane.use_base_directly = true;
			matched_count++;
			continue;
		}
		if (root.kind != ExecutionExpressionIRKind::BINARY || root.arithmetic_overflow_check || !root.left ||
		    !root.right || SljitTypedExpressionTreeComparisonSupported(root.binary_op)) {
			continue;
		}
		SljitNativeIntegerBinaryOp native_op;
		if (!TryGetSljitExpressionTreeBinaryOp(root.binary_op, native_op)) {
			continue;
		}
		if (ExecutionExpressionIREquals(base, *root.left)) {
			lane.base_on_left = true;
			lane.other_value = root.right.get();
		} else if (ExecutionExpressionIREquals(base, *root.right)) {
			lane.base_on_left = false;
			lane.other_value = root.left.get();
		} else {
			continue;
		}
		auto other_plan = BuildSljitTypedExpressionTreePlan(*lane.other_value);
		auto binary_kind = SljitTypedExpressionTreeIntegerKind(root);
		if (!other_plan.supported || !other_plan.fast_path.fast_path_supported ||
		    base_plan.result.kind != binary_kind || other_plan.result.kind != binary_kind) {
			lane.other_value = nullptr;
			continue;
		}
		lane.matched = true;
		lane.root = &root;
		matched_count++;
	}
	if (matched_count < 2) {
		return;
	}
	candidate.saved_node_count = base_plan.node_count * (matched_count - 1);
	if (!result.Enabled() || candidate.saved_node_count > result.saved_node_count) {
		result = std::move(candidate);
	}
}

void TryBuildSljitSharedBinaryPayloadPlan(const vector<SljitNativeRegionExpressionPlan> &payloads,
                                          const vector<SljitAggregatePayloadDescriptor> &descriptors,
                                          SljitSharedBinaryPayloadPlan &result) {
	result = SljitSharedBinaryPayloadPlan();
	if (payloads.size() != descriptors.size() || payloads.size() < 2) {
		return;
	}
	for (idx_t payload_idx = 0; payload_idx < payloads.size(); payload_idx++) {
		if (!descriptors[payload_idx].ReadsValue()) {
			continue;
		}
		auto &payload = payloads[payload_idx];
		if (payload.kind != SljitNativeRegionExpressionKind::TYPED_EXPRESSION_TREE || !payload.expression_tree) {
			continue;
		}
		auto &root = *payload.expression_tree;
		TryBuildSljitSharedBinaryPayloadPlanForBase(payloads, descriptors, root, result);
		if (root.kind == ExecutionExpressionIRKind::BINARY && root.left && root.right) {
			TryBuildSljitSharedBinaryPayloadPlanForBase(payloads, descriptors, *root.left, result);
			TryBuildSljitSharedBinaryPayloadPlanForBase(payloads, descriptors, *root.right, result);
		}
	}
}

bool BuildSljitFusedAggregateCodegenPlan(const vector<SljitNativeRegionExpressionPlan> &payloads,
                                         const vector<ExecutionRegionAggregateInput> &aggregates,
                                         const ExecutionRegionAggregateContract &contract,
                                         SljitFusedAggregateCodegenPlan &codegen_plan) {
	if (!contract.grouped_state_layout_ready || payloads.size() != aggregates.size()) {
		return false;
	}
	codegen_plan = SljitFusedAggregateCodegenPlan();
	codegen_plan.payloads.resize(payloads.size());
	codegen_plan.payload_descriptors.resize(payloads.size());
	codegen_plan.fast_path_supported = true;
	bool has_typed_payload = false;
	for (idx_t payload_idx = 0; payload_idx < payloads.size(); payload_idx++) {
		if (aggregates[payload_idx].aggregate_index >= contract.grouped_state_offsets.size() ||
		    !TryPlanSljitAggregatePayload(payloads[payload_idx], aggregates[payload_idx],
		                                  codegen_plan.payloads[payload_idx],
		                                  codegen_plan.payload_descriptors[payload_idx])) {
			return false;
		}
		if (codegen_plan.payload_descriptors[payload_idx].primitive_kind == AggregatePrimitiveUpdateKind::COUNT_STAR) {
			continue;
		}
		has_typed_payload =
		    has_typed_payload || payloads[payload_idx].kind == SljitNativeRegionExpressionKind::TYPED_EXPRESSION_TREE;
		auto &fast_path = codegen_plan.payloads[payload_idx].fast_path;
		codegen_plan.tree_node_count += codegen_plan.payloads[payload_idx].node_count;
		codegen_plan.fast_path_supported =
		    codegen_plan.fast_path_supported && fast_path.FastPathSupportedWithNullExits();
		codegen_plan.payloads_exit_null =
		    codegen_plan.payloads_exit_null ||
		    (codegen_plan.payload_descriptors[payload_idx].ReadsValue() && !fast_path.fast_path_supported);
	}
	if (has_typed_payload) {
		TryBuildSljitConditionalSharedAggregatePlan(payloads, codegen_plan);
		if (!codegen_plan.conditional_shared_payload) {
			TryBuildSljitSharedBinaryPayloadPlan(payloads, codegen_plan.payload_descriptors,
			                                     codegen_plan.shared_binary);
		}
	}
	return true;
}

static void EmitSljitSharedPayloadExpression(struct sljit_compiler *compiler, const ExecutionExpressionIR &expression,
                                             SljitAggregateExpressionIndexMode index_mode,
                                             vector<SljitArithmeticOverflowSite> &overflows,
                                             const vector<SljitTypedExpressionTreeLoopHoist> *data_hoists,
                                             bool restore_selected_source_array) {
	SljitTreeRowAccess row;
	row.hoists = data_hoists;
	switch (index_mode) {
	case SljitAggregateExpressionIndexMode::FLAT:
		break;
	case SljitAggregateExpressionIndexMode::LOGICAL:
		row.index_mode = SljitTypedExpressionTreeFastIndexMode::LOGICAL;
		break;
	case SljitAggregateExpressionIndexMode::SELECTED:
		if (restore_selected_source_array) {
			// Some aggregate layouts borrow S4 for state between shared lanes.
			// Restore the selected-expression invariant only for those layouts;
			// dedicated-state targets keep the source base live across updates.
			sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_S4, 0, SLJIT_MEM1(SLJIT_S0),
			               offsetof(SljitNativeVectorInput, source_sel_array));
		}
		row.index_mode = SljitTypedExpressionTreeFastIndexMode::SELECTED;
		break;
	}
	// a shared binary's operands are trees without NULLs
	idx_t spill_index = 0;
	vector<sljit_jump *> null_exits;
	EmitSljitTypedExpressionTreeValueReg(compiler, expression, spill_index, overflows, row, null_exits);
	D_ASSERT(null_exits.empty());
}

void EmitSljitSharedBinaryPayloadBase(struct sljit_compiler *compiler, const SljitSharedBinaryPayloadPlan &plan,
                                      sljit_s32 shared_value_reg, sljit_sw shared_value_offset,
                                      SljitAggregateExpressionIndexMode index_mode,
                                      vector<SljitArithmeticOverflowSite> &overflows,
                                      const vector<SljitTypedExpressionTreeLoopHoist> *data_hoists,
                                      bool restore_selected_source_array) {
	D_ASSERT(plan.Enabled());
	EmitSljitSharedPayloadExpression(compiler, *plan.base, index_mode, overflows, data_hoists,
	                                 restore_selected_source_array);
	if (shared_value_reg != 0) {
		sljit_emit_op1(compiler, SLJIT_MOV, shared_value_reg, 0, SLJIT_R2, 0);
		return;
	}
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_SP), shared_value_offset, SLJIT_R2, 0);
}

sljit_s32 EmitSljitSharedBinaryPayloadLane(struct sljit_compiler *compiler, const SljitSharedBinaryPayloadLane &lane,
                                           sljit_s32 shared_value_reg, sljit_sw shared_value_offset,
                                           SljitAggregateExpressionIndexMode index_mode,
                                           vector<SljitArithmeticOverflowSite> &overflows,
                                           const vector<SljitTypedExpressionTreeLoopHoist> *data_hoists,
                                           bool restore_selected_source_array) {
	D_ASSERT(lane.matched);
	if (lane.use_base_directly) {
		if (shared_value_reg != 0) {
			return shared_value_reg;
		}
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R2, 0, SLJIT_MEM1(SLJIT_SP), shared_value_offset);
		return SLJIT_R2;
	}
	D_ASSERT(lane.root);
	D_ASSERT(lane.other_value);
	EmitSljitSharedPayloadExpression(compiler, *lane.other_value, index_mode, overflows, data_hoists,
	                                 restore_selected_source_array);
	auto base = shared_value_reg;
	if (base == 0) {
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R4, 0, SLJIT_MEM1(SLJIT_SP), shared_value_offset);
		base = SLJIT_R4;
	}
	SljitNativeIntegerBinaryOp native_op;
	if (!TryGetSljitExpressionTreeBinaryOp(lane.root->binary_op, native_op)) {
		throw InternalException("Unsupported SLJIT shared aggregate binary operator");
	}
	auto binary_kind = SljitTypedExpressionTreeIntegerKind(*lane.root);
	auto binary_op = NativeIntegerBinaryOp(binary_kind, native_op);
	if (lane.base_on_left) {
		sljit_emit_op2(compiler, binary_op, SLJIT_R2, 0, base, 0, SLJIT_R2, 0);
	} else {
		sljit_emit_op2(compiler, binary_op, SLJIT_R2, 0, SLJIT_R2, 0, base, 0);
	}
	if (binary_kind == SljitNativeIntegerKind::INT32) {
		sljit_emit_op1(compiler, SLJIT_MOV_S32, SLJIT_R2, 0, SLJIT_R2, 0);
	}
	return SLJIT_R2;
}

} // namespace duckdb
