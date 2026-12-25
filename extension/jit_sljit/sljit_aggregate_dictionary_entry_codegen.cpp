//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_aggregate_dictionary_entry_codegen.cpp
//
//
//===----------------------------------------------------------------------===//

#include "sljit_aggregate_dictionary_entry_codegen.hpp"

#include "sljit_aggregate_primitive_codegen.hpp"
#include "sljit_codegen_internal.hpp"
#include "sljit_codegen_util.hpp"
#include "sljit_executable_aggregate_payload_sources.hpp"
#include "sljit_executable_expression_codegen.hpp"
#include "sljit_aggregate_source_hoist_codegen.hpp"
#include "sljit_kernel_frame.hpp"
#include "sljit_region_plan_internal.hpp"
#include "sljit_row_shape_loops.hpp"
#include "sljit_typed_expression_plan.hpp"

#include "duckdb/common/bit_utils.hpp"

#include "sljitLir.h"

namespace duckdb {

static bool SljitTreeReadsSource(const ExecutionExpressionIR &node, idx_t source) {
	vector<idx_t> references;
	CollectSljitTypedExpressionTreeReferences(node, references);
	return std::find(references.begin(), references.end(), source) != references.end();
}

static bool SljitTreeReadsOnlySource(const ExecutionExpressionIR &node, idx_t source) {
	vector<idx_t> references;
	CollectSljitTypedExpressionTreeReferences(node, references);
	return !references.empty() &&
	       std::all_of(references.begin(), references.end(), [&](idx_t reference) { return reference == source; });
}

static void SljitReadSourceZero(ExecutionExpressionIR &node) {
	if (node.kind == ExecutionExpressionIRKind::REFERENCE) {
		node.ref_index = 0;
	}
	for (auto child : {node.left.get(), node.right.get(), node.else_node.get()}) {
		if (child) {
			SljitReadSourceZero(*child);
		}
	}
	for (auto &child : node.children) {
		SljitReadSourceZero(*child);
	}
}

static unique_ptr<ExecutionExpressionIR> MakeSljitLeafOrdinal(idx_t ordinal) {
	auto node = make_uniq<ExecutionExpressionIR>();
	node->kind = ExecutionExpressionIRKind::CONSTANT;
	node->return_type = LogicalType::INTEGER;
	node->physical_type = PhysicalType::INT32;
	node->validity = ExecutionExpressionValidityKind::CONSTANT_VALID;
	node->source = ExecutionExpressionSourceKind::CONSTANT;
	node->exception_behavior = ExecutionExpressionExceptionKind::NONE;
	node->constant = Value::INTEGER(NumericCast<int32_t>(ordinal));
	return node;
}

//! A leaf's place among the leaves, which it joins unless an equal one is there
static idx_t SljitDictionaryEntryLeafOrdinal(const ExecutionExpressionIR &node,
                                             vector<unique_ptr<ExecutionExpressionIR>> &leaves) {
	for (idx_t leaf_idx = 0; leaf_idx < leaves.size(); leaf_idx++) {
		if (ExecutionExpressionIREquals(*leaves[leaf_idx], node)) {
			return leaf_idx;
		}
	}
	leaves.push_back(node.Copy());
	return leaves.size() - 1;
}

//! The payload's CASEs over the entry source with each result that does not read the source (a leaf) replaced by its
//! ordinal, or nothing when the payload reads the source elsewhere. A leaf raises no error: every row evaluates it
static unique_ptr<ExecutionExpressionIR>
SljitBuildDictionaryEntryChooser(const ExecutionExpressionIR &node, idx_t entry_source,
                                 vector<unique_ptr<ExecutionExpressionIR>> &leaves) {
	if (!SljitTreeReadsSource(node, entry_source)) {
		if (!SljitExpressionIRCannotThrow(node)) {
			return nullptr;
		}
		return MakeSljitLeafOrdinal(SljitDictionaryEntryLeafOrdinal(node, leaves));
	}
	if (node.kind != ExecutionExpressionIRKind::CASE || !node.else_node || node.children.size() % 2 != 0) {
		return nullptr;
	}
	auto chooser = make_uniq<ExecutionExpressionIR>();
	chooser->kind = ExecutionExpressionIRKind::CASE;
	chooser->return_type = LogicalType::INTEGER;
	chooser->physical_type = PhysicalType::INT32;
	chooser->validity = node.validity;
	chooser->source = ExecutionExpressionSourceKind::DERIVED;
	chooser->exception_behavior = ExecutionExpressionExceptionKind::NONE;
	for (idx_t child_idx = 0; child_idx < node.children.size(); child_idx += 2) {
		auto &condition = *node.children[child_idx];
		if (!SljitTreeReadsOnlySource(condition, entry_source)) {
			return nullptr;
		}
		auto result = SljitBuildDictionaryEntryChooser(*node.children[child_idx + 1], entry_source, leaves);
		if (!result) {
			return nullptr;
		}
		chooser->children.push_back(condition.Copy());
		chooser->children.push_back(std::move(result));
	}
	chooser->else_node = SljitBuildDictionaryEntryChooser(*node.else_node, entry_source, leaves);
	if (!chooser->else_node) {
		return nullptr;
	}
	return chooser;
}

static void CollectSljitChooserLeaves(const ExecutionExpressionIR &chooser, bool is_result, vector<idx_t> &leaves) {
	if (is_result && chooser.kind == ExecutionExpressionIRKind::CONSTANT) {
		leaves.push_back(NumericCast<idx_t>(chooser.constant.GetValue<int32_t>()));
		return;
	}
	if (chooser.kind != ExecutionExpressionIRKind::CASE) {
		return;
	}
	for (idx_t child_idx = 1; child_idx < chooser.children.size(); child_idx += 2) {
		CollectSljitChooserLeaves(*chooser.children[child_idx], true, leaves);
	}
	CollectSljitChooserLeaves(*chooser.else_node, true, leaves);
}

static bool SljitConstantIsZero(const Value &constant) {
	switch (constant.type().InternalType()) {
	case PhysicalType::INT8:
		return constant.GetValueUnsafe<int8_t>() == 0;
	case PhysicalType::INT16:
		return constant.GetValueUnsafe<int16_t>() == 0;
	case PhysicalType::INT32:
		return constant.GetValueUnsafe<int32_t>() == 0;
	case PhysicalType::INT64:
		return constant.GetValueUnsafe<int64_t>() == 0;
	default:
		return false;
	}
}

//! A SUM adds integers of up to 64 bits; a COUNT reads only whether its payload is NULL
static bool SljitDictionaryEntryValueSupported(AggregatePrimitiveUpdateKind kind, PhysicalType type) {
	switch (type) {
	case PhysicalType::BOOL:
		return kind == AggregatePrimitiveUpdateKind::COUNT;
	case PhysicalType::INT8:
	case PhysicalType::INT16:
	case PhysicalType::INT32:
	case PhysicalType::INT64:
		return true;
	default:
		return false;
	}
}

//! The lane's state: a SUM keeps its value and whether it saw one, a COUNT its count
static SljitAggregatePayloadDescriptor SljitDictionaryEntryLaneDescriptor(AggregatePrimitiveUpdateKind kind,
                                                                          PhysicalType input_type) {
	SljitAggregatePayloadDescriptor descriptor;
	descriptor.primitive_kind = kind;
	descriptor.input_type = input_type;
	descriptor.value_abi = SljitAggregatePayloadValueABI::SIGNED_MACHINE_WORD;
	descriptor.has_payload = true;
	descriptor.state_value_offset = 0;
	switch (kind) {
	case AggregatePrimitiveUpdateKind::SUM_INT64:
		descriptor.state_is_set_offset = sizeof(int64_t);
		descriptor.state_size = 2 * sizeof(int64_t);
		break;
	case AggregatePrimitiveUpdateKind::SUM_HUGEINT:
		descriptor.state_is_set_offset = sizeof(hugeint_t);
		descriptor.state_size = 2 * sizeof(hugeint_t);
		break;
	default:
		D_ASSERT(kind == AggregatePrimitiveUpdateKind::COUNT);
		descriptor.state_size = sizeof(int64_t);
		break;
	}
	return descriptor;
}

//! The aggregates by dictionary entry of `entry_source`, or nothing where a payload reads it other than through CASE
//! conditions that read nothing else, or no payload does
static shared_ptr<SljitDictionaryEntryAggregate> SljitTryPlanDictionaryEntryAggregate(
    const ExecutionExpressionIR *predicate, const vector<SljitNativeRegionExpressionPlan> &payloads,
    const vector<ExecutionRegionAggregateInput> &aggregates, const vector<bool> &source_not_null, idx_t entry_source) {
	if (predicate && SljitTreeReadsSource(*predicate, entry_source)) {
		return nullptr;
	}
	auto result = make_shared_ptr<SljitDictionaryEntryAggregate>();
	result->entry_source = entry_source;
	vector<unique_ptr<ExecutionExpressionIR>> choosers(aggregates.size());
	bool reads_entry_source = false;
	for (idx_t aggregate_idx = 0; aggregate_idx < aggregates.size(); aggregate_idx++) {
		const auto kind = aggregates[aggregate_idx].primitive_update_kind;
		if (!AggregatePrimitiveFacts(kind).AccumulatesInAnyOrder()) {
			return nullptr;
		}
		if (kind == AggregatePrimitiveUpdateKind::COUNT_STAR) {
			continue;
		}
		auto &payload = payloads[aggregate_idx];
		if (!payload.expression_tree || !SljitDictionaryEntryValueSupported(kind, payload.return_type.InternalType())) {
			return nullptr;
		}
		reads_entry_source = reads_entry_source || SljitTreeReadsSource(*payload.expression_tree, entry_source);
		choosers[aggregate_idx] =
		    SljitBuildDictionaryEntryChooser(*payload.expression_tree, entry_source, result->leaves);
		if (!choosers[aggregate_idx]) {
			return nullptr;
		}
	}
	if (!reads_entry_source) {
		return nullptr;
	}

	// the leaves and the predicate read the entry kernel's sources, numbered in order
	vector<idx_t> local_sources;
	for (idx_t source_idx = 0; source_idx < source_not_null.size(); source_idx++) {
		local_sources.push_back(source_idx);
	}
	// a leaf is NULL where it is a NULL constant, or a tree that is not null-strict, or a null-strict tree one of whose
	// sources a batch brings with NULLs
	vector<bool> entry_not_null;
	for (auto &leaf : result->leaves) {
		auto &valid_batch = result->batch_rows[0].leaf_may_be_null;
		auto &nullable_batch = result->batch_rows[1].leaf_may_be_null;
		if (leaf->kind == ExecutionExpressionIRKind::CONSTANT) {
			valid_batch.push_back(leaf->constant.IsNull());
			nullable_batch.push_back(leaf->constant.IsNull());
			continue;
		}
		if (!BuildSljitTypedExpressionTreePlan(*leaf).supported ||
		    !CollectSljitTypedExpressionTreeStringMatches({*leaf}).empty()) {
			return nullptr;
		}
		vector<idx_t> references;
		CollectSljitTypedExpressionTreeReferences(*leaf, references);
		const bool null_strict = SljitTypedExpressionTreeIsNullStrict(*leaf);
		bool may_be_null = !null_strict;
		for (auto reference : references) {
			may_be_null = may_be_null || !source_not_null[reference];
		}
		valid_batch.push_back(!null_strict);
		nullable_batch.push_back(may_be_null);
		RemapSljitExpressionTreeToCombinedInputs(*leaf, local_sources, result->sources, &entry_not_null,
		                                         &source_not_null);
	}
	result->sources_not_null = std::move(entry_not_null);

	// an entry's states: each lane's, then its row count
	result->aggregate_leaf_lanes.assign(aggregates.size(),
	                                    vector<idx_t>(result->leaves.size(), DConstants::INVALID_INDEX));
	idx_t offset = 0;
	for (idx_t aggregate_idx = 0; aggregate_idx < aggregates.size(); aggregate_idx++) {
		if (!choosers[aggregate_idx]) {
			continue;
		}
		const auto kind = aggregates[aggregate_idx].primitive_update_kind;
		vector<idx_t> leaves;
		CollectSljitChooserLeaves(*choosers[aggregate_idx], true, leaves);
		for (auto leaf_idx : leaves) {
			auto &leaf = *result->leaves[leaf_idx];
			if (leaf.kind == ExecutionExpressionIRKind::CONSTANT) {
				continue;
			}
			idx_t lane_idx = 0;
			while (lane_idx < result->lanes.size() && (result->lanes[lane_idx].leaf != leaf_idx ||
			                                           result->lanes[lane_idx].descriptor.primitive_kind != kind)) {
				lane_idx++;
			}
			if (lane_idx == result->lanes.size()) {
				SljitDictionaryEntryLane lane;
				lane.leaf = leaf_idx;
				lane.descriptor = SljitDictionaryEntryLaneDescriptor(kind, leaf.physical_type);
				const auto alignment = MinValue<idx_t>(lane.descriptor.state_size, sizeof(hugeint_t));
				offset = (offset + alignment - 1) & ~(alignment - 1);
				lane.state_offset = offset;
				offset += lane.descriptor.state_size;
				result->lanes.push_back(lane);
			}
			result->aggregate_leaf_lanes[aggregate_idx][leaf_idx] = lane_idx;
		}
	}
	// an entry counts its rows where a constant under a COUNT or a SUM (other than 0) counts them, or a COUNT(*) those
	// the predicate keeps: without a predicate the batch's rows are its count. It marks itself seen where the predicate
	// may reject rows, or where an aggregate that takes a leaf never NULL also takes one that may be: it saw a value
	// only on the rows of some entries
	result->takes_every_row = !predicate;
	bool keeps_rows = false;
	for (auto &batch : result->batch_rows) {
		bool marks_entries = predicate != nullptr;
		for (idx_t aggregate_idx = 0; aggregate_idx < aggregates.size(); aggregate_idx++) {
			const auto kind = aggregates[aggregate_idx].primitive_update_kind;
			if (kind == AggregatePrimitiveUpdateKind::COUNT_STAR) {
				if (predicate) {
					batch.rows = SljitDictionaryEntryAggregate::Rows::COUNT;
				}
				continue;
			}
			vector<idx_t> leaves;
			CollectSljitChooserLeaves(*choosers[aggregate_idx], true, leaves);
			bool takes_valid_leaf = false;
			bool takes_null_leaf = false;
			for (auto leaf_idx : leaves) {
				auto &leaf = *result->leaves[leaf_idx];
				if (batch.leaf_may_be_null[leaf_idx]) {
					takes_null_leaf = true;
					continue;
				}
				takes_valid_leaf = true;
				if (leaf.kind == ExecutionExpressionIRKind::CONSTANT &&
				    (kind == AggregatePrimitiveUpdateKind::COUNT || !SljitConstantIsZero(leaf.constant))) {
					batch.rows = SljitDictionaryEntryAggregate::Rows::COUNT;
				}
			}
			marks_entries = marks_entries || (takes_valid_leaf && takes_null_leaf);
		}
		if (marks_entries && batch.rows == SljitDictionaryEntryAggregate::Rows::NONE) {
			batch.rows = SljitDictionaryEntryAggregate::Rows::PRESENCE;
		}
		keeps_rows = keeps_rows || batch.rows != SljitDictionaryEntryAggregate::Rows::NONE;
	}
	result->rows_offset = offset;
	const auto rows_size = keeps_rows ? sizeof(int64_t) : 0;
	result->entry_size = NextPowerOfTwo(MaxValue<idx_t>(result->rows_offset + rows_size, sizeof(int64_t)));
	if (result->entry_size > 256) {
		return nullptr;
	}

	result->choosers.resize(aggregates.size());
	vector<bool> chooser_not_null {false};
	for (idx_t aggregate_idx = 0; aggregate_idx < aggregates.size(); aggregate_idx++) {
		if (!choosers[aggregate_idx]) {
			continue;
		}
		auto &chooser = *choosers[aggregate_idx];
		SljitReadSourceZero(chooser);
		SljitNativeRegionExpressionPlan plan;
		if (!TryReadNativeRegionExpression(chooser, false, plan) || !plan.cannot_throw) {
			return nullptr;
		}
		plan.expression_tree_source_indices = {0};
		auto &expr = result->choosers[aggregate_idx];
		string error;
		if (!SljitPrepareAndCompileExecutableRegionExpression(plan, false, expr, error, &chooser_not_null)) {
			return nullptr;
		}
		expr.input_source_indices = {0};
		expr.input_source_not_null = chooser_not_null;
	}
	return result;
}

//! Rows add their leaves' values into the states of their dictionary entry, in the copy their loop row picks: an
//! entry's states lie at perfect_hash_state_base + entry * EntryStride() + (loop row % BANKS) * entry_size, the entry
//! being the row's index in aggregate_state_address_sel. A flat batch without NULLs runs BANKS rows per iteration,
//! each its own copy
static unique_ptr<ExecutionRegionCodeHandle>
BuildSljitNativeDictionaryEntryAggregateUpdate(const ExecutionExpressionIR *predicate,
                                               const SljitDictionaryEntryAggregate &entry,
                                               SljitNativeAggregateUpdateFunction &function, string &error) {
	idx_t node_count = predicate ? CountSljitTypedExpressionTreeNodes(*predicate) : 0;
	for (auto &leaf : entry.leaves) {
		node_count = MaxValue<idx_t>(node_count, CountSljitTypedExpressionTreeNodes(*leaf));
	}
	// the states base, the entry selection and a row's entry states stay in registers
	SljitKernelFrame frame(5, GetSljitNativeVectorRegisterLayout().saved_register_count, true);
	const auto states_reg = frame.AllocateRegister();
	const auto entry_sel_reg = frame.AllocateRegister();
	const auto row_states_reg = frame.AllocateRegister();
	if (!states_reg || !entry_sel_reg || !row_states_reg) {
		error = "unsupported dictionary entry aggregate register frame";
		return nullptr;
	}
	vector<reference<const ExecutionExpressionIR>> expressions;
	if (predicate) {
		expressions.push_back(*predicate);
	}
	for (auto &leaf : entry.leaves) {
		expressions.push_back(*leaf);
	}
	// the flat loop leaves the logical index and selection registers (S3, S4) of the other loops unused
	const auto flat_hoists = BuildSljitExpressionSourceDataPointerHoists(expressions, {SLJIT_S3, SLJIT_S4}, 1);
	auto compiler = sljit_create_compiler(nullptr);
	if (!compiler) {
		error = "failed to create SLJIT compiler";
		return nullptr;
	}
	const auto local_size = SljitTypedExpressionTreeSpillSize(node_count);
	const auto entry_shift = NumericCast<sljit_sw>(CountZeros<uint64_t>::Trailing(entry.EntryStride()));
	const auto bank_shift = NumericCast<sljit_sw>(CountZeros<uint64_t>::Trailing(entry.entry_size));
	vector<SljitArithmeticOverflowSite> overflows;
	sljit_emit_enter(compiler, 0, SLJIT_ARGS1V(P), SljitTypedExpressionTreeEnterScratches(5), frame.SavedCount(),
	                 local_size);
	EmitInitSljitNativeVectorLoop(compiler);
	EmitInitSljitNativeVectorSourceArrays(compiler);
	sljit_emit_op1(compiler, SLJIT_MOV_P, states_reg, 0, SLJIT_MEM1(SLJIT_S0),
	               offsetof(SljitNativeVectorInput, perfect_hash_state_base));
	sljit_emit_op1(compiler, SLJIT_MOV_P, entry_sel_reg, 0, SLJIT_MEM1(SLJIT_S0),
	               offsetof(SljitNativeVectorInput, aggregate_state_address_sel));

	// row_states_reg = the states of the entry at `row_reg`, in the copy `bank` adds its offset for
	auto emit_row_states = [&](sljit_s32 row_reg) {
		sljit_emit_op1(compiler, SLJIT_MOV_U32, row_states_reg, 0, SLJIT_MEM2(entry_sel_reg, row_reg), 2);
		sljit_emit_op2(compiler, SLJIT_SHL, row_states_reg, 0, row_states_reg, 0, SLJIT_IMM, entry_shift);
		sljit_emit_op2(compiler, SLJIT_ADD, row_states_reg, 0, row_states_reg, 0, states_reg, 0);
	};
	auto emit_updates = [&](const SljitTreeRowAccess &row, idx_t bank_offset) {
		auto &batch = entry.batch_rows[row.nullable ? 1 : 0];
		switch (batch.rows) {
		case SljitDictionaryEntryAggregate::Rows::COUNT:
			EmitSljitGroupedAggregateIncrementInt64Immediate(compiler, row_states_reg, bank_offset + entry.rows_offset,
			                                                 0);
			break;
		case SljitDictionaryEntryAggregate::Rows::PRESENCE:
			sljit_emit_op1(compiler, SLJIT_MOV_U8, SLJIT_MEM1(row_states_reg),
			               NumericCast<sljit_sw>(bank_offset + entry.rows_offset), SLJIT_IMM, 1);
			break;
		case SljitDictionaryEntryAggregate::Rows::NONE:
			break;
		}
		for (auto &lane : entry.lanes) {
			vector<sljit_jump *> null_exits;
			idx_t spill_index = 0;
			EmitSljitTypedExpressionTreeValueReg(compiler, *entry.leaves[lane.leaf], spill_index, overflows, row,
			                                     null_exits);
			const auto state_offset = bank_offset + lane.state_offset;
			if (lane.descriptor.primitive_kind == AggregatePrimitiveUpdateKind::COUNT) {
				EmitSljitGroupedAggregateIncrementInt64Immediate(compiler, row_states_reg, state_offset, 0);
			} else {
				// a leaf that is never NULL saw a value wherever its entry counted a row
				EmitSljitGroupedAggregateUpdateValueImmediate(compiler, lane.descriptor, row_states_reg, state_offset,
				                                              SLJIT_R2,
				                                              batch.leaf_may_be_null[lane.leaf] ? SLJIT_IMM : 0);
			}
			SetSljitJumpLabels(null_exits, sljit_emit_label(compiler));
		}
	};

	SljitRowShapeLoops loops(compiler, overflows, SljitLoopKernel::DICTIONARY_ENTRY_AGGREGATE);
	loops.predicate = predicate;
	loops.flat_valid_hoists = flat_hoists.empty() ? nullptr : &flat_hoists;
	loops.row_start = [&](SljitRowShape shape) {
		const bool flat = shape == SljitRowShape::FLAT_VALID || shape == SljitRowShape::FLAT_NULLABLE;
		emit_row_states(flat ? SLJIT_S1 : SLJIT_S3);
		sljit_emit_op2(compiler, SLJIT_AND, SLJIT_R0, 0, SLJIT_S1, 0, SLJIT_IMM,
		               NumericCast<sljit_sw>(SljitDictionaryEntryAggregate::BANKS - 1));
		sljit_emit_op2(compiler, SLJIT_SHL, SLJIT_R0, 0, SLJIT_R0, 0, SLJIT_IMM, bank_shift);
		sljit_emit_op2(compiler, SLJIT_ADD, row_states_reg, 0, row_states_reg, 0, SLJIT_R0, 0);
	};
	loops.emit_row = [&](SljitRowShape, const SljitTreeRowAccess &row) {
		emit_updates(row, 0);
	};
	loops.emit_shape = [&](SljitRowShape shape, vector<sljit_jump *> &exits) {
		if (shape != SljitRowShape::FLAT_VALID) {
			return false;
		}
		const auto row = loops.Access(shape);
		for (auto &hoist : flat_hoists) {
			sljit_emit_op1(compiler, SLJIT_MOV_P, hoist.location.operand, 0, SLJIT_MEM1(SLJIT_S5),
			               SljitPointerArrayOffset(hoist.source_index));
		}
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_S1, 0, SLJIT_IMM, 0);
		auto head = EmitSljitLoopHeadLabel(compiler);
		sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R0, 0, SLJIT_S1, 0, SLJIT_IMM,
		               NumericCast<sljit_sw>(SljitDictionaryEntryAggregate::BANKS));
		auto tail = sljit_emit_cmp(compiler, SLJIT_GREATER, SLJIT_R0, 0, SLJIT_S2, 0);
		for (idx_t bank = 0; bank < SljitDictionaryEntryAggregate::BANKS; bank++) {
			vector<sljit_jump *> rejected;
			if (predicate) {
				idx_t spill_index = 0;
				rejected = EmitSljitTypedExpressionTreeJumps(compiler, *predicate, false, spill_index, overflows, row);
			}
			emit_row_states(SLJIT_S1);
			emit_updates(row, bank * entry.entry_size);
			SetSljitJumpLabels(rejected, sljit_emit_label(compiler));
			sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_S1, 0, SLJIT_S1, 0, SLJIT_IMM, 1);
		}
		sljit_set_label(sljit_emit_jump(compiler, SLJIT_JUMP), head);
		sljit_set_label(tail, sljit_emit_label(compiler));
		exits = loops.EmitShapeLoop(shape);
		return true;
	};
	auto loop_exits = loops.Emit();
	auto helper_done = EmitSljitArithmeticOverflowStubs(compiler, overflows);
	SetSljitJumpLabels(loop_exits, sljit_emit_label(compiler));
	SetSljitJumpLabels(helper_done, sljit_emit_label(compiler));
	sljit_emit_return_void(compiler);
	return FinishSljitCode(compiler, function, error);
}

bool SljitTryBuildDictionaryEntryAggregate(const ExecutionExpressionIR &predicate,
                                           const vector<SljitNativeRegionExpressionPlan> &payloads,
                                           const vector<ExecutionRegionAggregateInput> &aggregates,
                                           const vector<bool> &source_not_null,
                                           shared_ptr<SljitDictionaryEntryAggregate> &result, string &error) {
	result = nullptr;
	if (payloads.size() != aggregates.size()) {
		return true;
	}
	const bool every_row = predicate.kind == ExecutionExpressionIRKind::CONSTANT && !predicate.constant.IsNull() &&
	                       predicate.constant.GetValue<bool>();
	const auto kernel_predicate = every_row ? nullptr : &predicate;
	if (kernel_predicate && (!BuildSljitTypedExpressionTreePlan(predicate).supported ||
	                         !CollectSljitTypedExpressionTreeStringMatches({predicate}).empty())) {
		return true;
	}
	// the candidates: a string or boolean source a CASE condition reads, which a batch may bring as a dictionary
	for (idx_t source_idx = 0; source_idx < source_not_null.size(); source_idx++) {
		LogicalType entry_type;
		for (auto &payload : payloads) {
			if (!payload.expression_tree) {
				continue;
			}
			vector<reference<const ExecutionExpressionIR>> pending {*payload.expression_tree};
			while (!pending.empty() && entry_type.id() == LogicalTypeId::INVALID) {
				auto &node = pending.back().get();
				pending.pop_back();
				if (node.kind == ExecutionExpressionIRKind::REFERENCE && node.ref_index == source_idx) {
					entry_type = node.return_type;
				}
				for (auto child : {node.left.get(), node.right.get(), node.else_node.get()}) {
					if (child) {
						pending.push_back(*child);
					}
				}
				for (auto &child : node.children) {
					pending.push_back(*child);
				}
			}
		}
		if (entry_type.id() != LogicalTypeId::VARCHAR && entry_type.id() != LogicalTypeId::BOOLEAN) {
			continue;
		}
		auto entry =
		    SljitTryPlanDictionaryEntryAggregate(kernel_predicate, payloads, aggregates, source_not_null, source_idx);
		if (!entry) {
			continue;
		}
		// the predicate reads the entry kernel's sources too
		unique_ptr<ExecutionExpressionIR> entry_predicate;
		if (kernel_predicate) {
			entry_predicate = kernel_predicate->Copy();
			vector<idx_t> local_sources;
			for (idx_t local_idx = 0; local_idx < source_not_null.size(); local_idx++) {
				local_sources.push_back(local_idx);
			}
			RemapSljitExpressionTreeToCombinedInputs(*entry_predicate, local_sources, entry->sources,
			                                         &entry->sources_not_null, &source_not_null);
		}
		SljitNativeAggregateUpdateFunction function = nullptr;
		string entry_error;
		auto code =
		    BuildSljitNativeDictionaryEntryAggregateUpdate(entry_predicate.get(), *entry, function, entry_error);
		entry->compiled =
		    SljitCompiledFunction<SljitNativeAggregateUpdateFunction>::TryCreate(std::move(code), function);
		if (!entry->compiled.IsExecutable()) {
			if (!entry_error.empty() && entry_error.rfind("unsupported", 0) != 0) {
				error = entry_error;
				return false;
			}
			return true;
		}
		result = std::move(entry);
		return true;
	}
	return true;
}

} // namespace duckdb
