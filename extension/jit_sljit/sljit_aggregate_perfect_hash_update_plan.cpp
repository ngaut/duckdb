//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_aggregate_perfect_hash_update_plan.cpp
//
//
//===----------------------------------------------------------------------===//

#include "sljit_aggregate_perfect_hash_update_codegen.hpp"

#include "sljit_aggregate_fused_codegen.hpp"
#include "sljit_aggregate_source_hoist_codegen.hpp"
#include "sljit_kernel_frame.hpp"
#include "sljit_typed_expression_plan.hpp"

#include "duckdb/common/types/cast_helpers.hpp"

#include <algorithm>

namespace duckdb {

//! Fast rows take no branch on the payloads that may skip them only when every such payload is a COUNT, a 64-bit sum,
//! or a MIN or MAX of an INTEGER or BIGINT, of a guarded value: a payload that keeps its branch predicts its condition
//! from the others' branch history, and a HUGEINT or DOUBLE sum costs more on every row than the misprediction it saves
static bool SljitPerfectHashFastRowsGuardPayloads(const vector<SljitNativeRegionExpressionPlan> &payloads,
                                                  const SljitFusedAggregateCodegenPlan &codegen_plan) {
	bool any_payload_skips = false;
	for (idx_t payload_idx = 0; payload_idx < payloads.size(); payload_idx++) {
		auto kind = codegen_plan.payload_descriptors[payload_idx].primitive_kind;
		if (kind == AggregatePrimitiveUpdateKind::COUNT_STAR ||
		    codegen_plan.payloads[payload_idx].fast_path.fast_path_supported) {
			continue;
		}
		any_payload_skips = true;
		auto &tree = payloads[payload_idx].expression_tree;
		const bool shared_binary_lane =
		    codegen_plan.shared_binary.Enabled() && codegen_plan.shared_binary.lanes[payload_idx].matched;
		const bool extremum = AggregatePrimitiveFacts(kind).IsExtremum() &&
		                      (codegen_plan.payload_descriptors[payload_idx].input_type == PhysicalType::INT32 ||
		                       codegen_plan.payload_descriptors[payload_idx].input_type == PhysicalType::INT64);
		if ((kind != AggregatePrimitiveUpdateKind::COUNT && kind != AggregatePrimitiveUpdateKind::SUM_INT64 &&
		     !extremum) ||
		    shared_binary_lane ||
		    payloads[payload_idx].kind != SljitNativeRegionExpressionKind::TYPED_EXPRESSION_TREE || !tree ||
		    !SljitTypedExpressionTreeIsFastGuardedValue(*tree)) {
			return false;
		}
	}
	return any_payload_skips;
}

//! SljitPerfectHashFusedUpdatePlan::shared_guard: the condition of every payload the fast rows guard, when one of
//! them is an extremum (a guarded COUNT or sum costs less than any branch it would replace), or nullptr
static const ExecutionExpressionIR *SljitPerfectHashSharedGuard(const vector<SljitNativeRegionExpressionPlan> &payloads,
                                                                const SljitFusedAggregateCodegenPlan &codegen_plan) {
	const ExecutionExpressionIR *guard = nullptr;
	bool guards_extremum = false;
	for (idx_t payload_idx = 0; payload_idx < payloads.size(); payload_idx++) {
		if (codegen_plan.payload_descriptors[payload_idx].primitive_kind == AggregatePrimitiveUpdateKind::COUNT_STAR ||
		    codegen_plan.payloads[payload_idx].fast_path.fast_path_supported) {
			continue;
		}
		auto &tree = payloads[payload_idx].expression_tree;
		D_ASSERT(tree && tree->kind == ExecutionExpressionIRKind::CASE && tree->children.size() == 2);
		if (guard && !ExecutionExpressionIREquals(*guard, *tree->children[0])) {
			return nullptr;
		}
		guard = tree->children[0].get();
		const auto kind = codegen_plan.payload_descriptors[payload_idx].primitive_kind;
		guards_extremum = guards_extremum || AggregatePrimitiveFacts(kind).IsExtremum();
	}
	return guard && guards_extremum && SljitTypedExpressionTreeFastPathSupported(*guard) ? guard : nullptr;
}

//! SljitPerfectHashFusedUpdatePlan::null_guarded: empty when a payload that may skip a row for a NULL cannot be guarded
static vector<bool> SljitPerfectHashNullGuardedPayloads(const vector<SljitNativeRegionExpressionPlan> &payloads,
                                                        const vector<bool> &payloads_not_null,
                                                        const SljitFusedAggregateCodegenPlan &codegen_plan) {
	vector<bool> result(payloads.size(), false);
	for (idx_t payload_idx = 0; payload_idx < payloads.size(); payload_idx++) {
		if (payloads_not_null[payload_idx]) {
			continue;
		}
		auto &descriptor = codegen_plan.payload_descriptors[payload_idx];
		const auto facts = AggregatePrimitiveFacts(descriptor.primitive_kind);
		const bool extremum = facts.IsExtremum() && (descriptor.input_type == PhysicalType::INT32 ||
		                                             descriptor.input_type == PhysicalType::INT64);
		if (!facts.IsCount() && descriptor.primitive_kind != AggregatePrimitiveUpdateKind::SUM_INT64 && !extremum) {
			return {};
		}
		auto &payload = payloads[payload_idx];
		if (payload.kind != SljitNativeRegionExpressionKind::REFERENCE &&
		    (payload.kind != SljitNativeRegionExpressionKind::TYPED_EXPRESSION_TREE || !payload.expression_tree ||
		     !codegen_plan.payloads[payload_idx].fast_path.fast_path_supported ||
		     !SljitTypedExpressionTreeIsNullOnNullSource(*payload.expression_tree) ||
		     !SljitTypedExpressionTreeEvaluatesAnyBits(*payload.expression_tree))) {
			return {};
		}
		result[payload_idx] = true;
	}
	return result;
}

//! SljitPerfectHashFusedUpdatePlan::predicate_sample_offset: the rows compute the predicate's outcome as a value
static bool SljitPerfectHashCompactsRows(const ExecutionExpressionIR *predicate,
                                         const SljitPerfectHashFusedUpdatePlan &plan) {
	return predicate && predicate->kind != ExecutionExpressionIRKind::CONSTANT &&
	       SljitTypedExpressionTreeFastPathSupported(*predicate) && plan.codegen_plan.fast_path_supported;
}

static bool SljitPerfectHashNullCheckedLoopSupported(const ExecutionExpressionIR *predicate,
                                                     const vector<SljitNativeRegionExpressionPlan> &payloads,
                                                     const SljitPerfectHashFusedUpdatePlan &plan) {
	if (!plan.codegen_plan.fast_path_supported ||
	    (predicate && !SljitTypedExpressionTreeNullDecidesFalse(*predicate))) {
		return false;
	}
	for (auto &payload : payloads) {
		if (payload.kind == SljitNativeRegionExpressionKind::TYPED_EXPRESSION_TREE &&
		    !SljitTypedExpressionTreeIsNullOnNullSource(*payload.expression_tree)) {
			return false;
		}
	}
	return true;
}

//! The first aggregate every valid row updates: COUNT(*), or a COUNT or sum whose payload never skips a row (a FILTER
//! guards its payload). Its count, or its sum's set flag, is nonzero exactly for the groups such rows touched
static SljitPerfectHashGroupWitness
SljitPerfectHashValidRowGroupWitness(const SljitFusedAggregateCodegenPlan &plan,
                                     const ExecutionRegionAggregateContract &contract) {
	SljitPerfectHashGroupWitness result;
	for (idx_t payload_idx = 0; payload_idx < plan.payload_descriptors.size(); payload_idx++) {
		auto &descriptor = plan.payload_descriptors[payload_idx];
		const bool counts_every_row = descriptor.primitive_kind == AggregatePrimitiveUpdateKind::COUNT_STAR;
		if (!counts_every_row && !plan.payloads[payload_idx].fast_path.fast_path_supported) {
			continue;
		}
		const auto state_offset = contract.grouped_state_offsets[descriptor.aggregate_index];
		switch (descriptor.primitive_kind) {
		case AggregatePrimitiveUpdateKind::COUNT_STAR:
		case AggregatePrimitiveUpdateKind::COUNT:
			result.offset = state_offset + descriptor.state_value_offset;
			result.width = sizeof(int64_t);
			break;
		case AggregatePrimitiveUpdateKind::SUM_INT64:
		case AggregatePrimitiveUpdateKind::SUM_HUGEINT:
			result.offset = state_offset + descriptor.state_is_set_offset;
			result.width = sizeof(bool);
			break;
		default:
			continue;
		}
		result.deferred = true;
		return result;
	}
	return result;
}

//! SljitPerfectHashFusedUpdatePlan::table_registers, group_key_registers and source_data_hoists, hottest first: the
//! table's invariants and the 1 every row reads, then two registers per group key, then the sources the rows read
static void PlanSljitPerfectHashLoopRegisters(const vector<SljitNativeRegionExpressionPlan> &payloads,
                                              const vector<reference<const ExecutionExpressionIR>> &row_expressions,
                                              SljitPerfectHashFusedUpdatePlan &plan) {
	SljitKernelFrame frame(plan.scratch_register_count & 0xff, plan.saved_register_count);
	auto &table = plan.table_registers;
	if (plan.predicate_sample_offset >= 0) {
		plan.compact_cursor = frame.AllocateRegister();
		if (!plan.compact_cursor) {
			plan.predicate_sample_offset = -1;
			plan.compact_selection_offset = -1;
		}
	}
	// a dense reduction keeps its states on the stack: its loops never read the table
	if (!plan.dense_reduction_plan.Ready()) {
		table.state_base = frame.AllocateRegister();
		table.tuple_size = frame.AllocateRegister();
		if (plan.valid_row_group_marking != SljitPerfectHashGroupMarking::DEFERRED) {
			table.group_flags = frame.AllocateRegister();
		}
		table.one = frame.AllocateRegister();
	}
	// a typed group key reads its sources as the payloads do
	plan.group_key_registers.resize(plan.group_plans.size());
	for (idx_t group_idx = 0; group_idx < plan.group_plans.size(); group_idx++) {
		if (plan.group_plans[group_idx].expression_kind == SljitNativeRegionExpressionKind::TYPED_EXPRESSION_TREE) {
			continue;
		}
		auto &key = plan.group_key_registers[group_idx];
		key.data = frame.AllocateRegister();
		key.contributions = key.data;
		key.selection = frame.AllocateRegister();
	}
	plan.source_data_hoists = BuildSljitAggregateSourceDataPointerHoists(payloads, row_expressions, frame);
	plan.scratch_register_count = (plan.scratch_register_count & ~sljit_s32(0xff)) | frame.ScratchCount();
	plan.saved_register_count = frame.SavedCount();
}

//! Whether the expression raises an error that names the operands of the row it fails on: an arithmetic overflow or
//! a cast the statistics did not rule out, or an error call
//! An integer division or modulo by a constant other than 0 and -1: it raises no error and overflows no integer
static bool SljitDividesBySafeConstant(const ExecutionExpressionIR &node) {
	if (node.kind != ExecutionExpressionIRKind::BINARY || !node.right ||
	    node.right->kind != ExecutionExpressionIRKind::CONSTANT || node.right->constant.IsNull() ||
	    !node.right->constant.type().IsIntegral()) {
		return false;
	}
	switch (node.binary_op) {
	case ExecutionExpressionBinaryOp::MODULO:
	case ExecutionExpressionBinaryOp::INTEGER_DIVIDE: {
		auto divisor = node.right->constant.DefaultTryCastAs(LogicalType::HUGEINT);
		return divisor && !divisor->IsNull() && divisor->GetValue<hugeint_t>() != hugeint_t(0) &&
		       divisor->GetValue<hugeint_t>() != hugeint_t(-1);
	}
	default:
		return false;
	}
}

static bool SljitExpressionRaisesRowError(const ExecutionExpressionIR &node) {
	switch (node.exception_behavior) {
	case ExecutionExpressionExceptionKind::ARITHMETIC:
		if (node.arithmetic_overflow_check && !SljitDividesBySafeConstant(node)) {
			return true;
		}
		break;
	case ExecutionExpressionExceptionKind::CAST: {
		SljitTypedExpressionTreeCastCheck check;
		if (!TryGetSljitTypedExpressionTreeCastRangeCheck(node, check) || check.Checks()) {
			return true;
		}
		break;
	}
	case ExecutionExpressionExceptionKind::ERROR:
		return true;
	default:
		break;
	}
	for (auto child : {node.left.get(), node.right.get(), node.else_node.get()}) {
		if (child && SljitExpressionRaisesRowError(*child)) {
			return true;
		}
	}
	for (auto &child : node.children) {
		if (child && SljitExpressionRaisesRowError(*child)) {
			return true;
		}
	}
	return false;
}

//! SljitPerfectHashFusedUpdatePlan::interleave_offset: whether the order the rows update their states in is invisible
static bool SljitPerfectHashRowOrderInvisible(const ExecutionExpressionIR *predicate,
                                              const vector<SljitNativeRegionExpressionPlan> &payloads,
                                              const SljitPerfectHashFusedUpdatePlan &plan) {
	for (auto &descriptor : plan.codegen_plan.payload_descriptors) {
		// a 128-bit sum that overflows names the values it adds
		if (descriptor.IsDoubleWord()) {
			return false;
		}
		switch (descriptor.primitive_kind) {
		case AggregatePrimitiveUpdateKind::COUNT_STAR:
		case AggregatePrimitiveUpdateKind::COUNT:
		case AggregatePrimitiveUpdateKind::SUM_INT64:
		case AggregatePrimitiveUpdateKind::SUM_HUGEINT:
		case AggregatePrimitiveUpdateKind::AVG_HUGEINT:
			break;
		case AggregatePrimitiveUpdateKind::MIN:
		case AggregatePrimitiveUpdateKind::MAX:
			// a floating-point extremum keeps the first of -0.0 and 0.0
			if (descriptor.input_type == PhysicalType::FLOAT || descriptor.input_type == PhysicalType::DOUBLE) {
				return false;
			}
			break;
		default:
			return false;
		}
	}
	if (predicate && SljitExpressionRaisesRowError(*predicate)) {
		return false;
	}
	for (auto &payload : payloads) {
		if (payload.expression_tree && SljitExpressionRaisesRowError(*payload.expression_tree)) {
			return false;
		}
	}
	for (auto &group_plan : plan.group_plans) {
		if (group_plan.expression_tree && SljitExpressionRaisesRowError(*group_plan.expression_tree)) {
			return false;
		}
	}
	return true;
}

bool TryBuildSljitPerfectHashFusedUpdatePlan(
    const ExecutionExpressionIR *predicate, const vector<SljitNativeRegionExpressionPlan> &payloads,
    const vector<ExecutionRegionAggregateInput> &aggregates, const vector<ExecutionRegionGroupInput> &groups,
    const vector<SljitNativeRegionExpressionPlan> &group_expressions, const ExecutionRegionAggregateContract &contract,
    const vector<bool> &source_not_null, const vector<Value> &source_min_values, const vector<Value> &source_max_values,
    SljitPerfectHashFusedUpdatePlan &result, string &error) {
	result = SljitPerfectHashFusedUpdatePlan();
	const auto &registers = GetSljitPerfectHashRegisterLayout();
	if (!TryBuildSljitPerfectHashGroupPlans(groups, group_expressions, contract, result.group_plans) ||
	    result.group_plans.empty() || !contract.grouped_state_layout_ready ||
	    !BuildSljitFusedAggregateCodegenPlan(payloads, aggregates, result.codegen_plan)) {
		error = "unsupported fused perfect-hash aggregate payload shape";
		return false;
	}
	for (auto &group_plan : result.group_plans) {
		if (group_plan.expression_kind != SljitNativeRegionExpressionKind::TYPED_EXPRESSION_TREE) {
			continue;
		}
		if (!group_plan.expression_tree) {
			error = "unsupported fused perfect-hash typed aggregate group shape";
			return false;
		}
		auto tree_plan = BuildSljitTypedExpressionTreePlan(*group_plan.expression_tree);
		if (!tree_plan.supported) {
			error = "unsupported fused perfect-hash typed aggregate group shape";
			return false;
		}
		result.codegen_plan.tree_node_count += tree_plan.node_count;
		// a NULL group key adds no contribution: the fast loops route the rows a group tree's null exits take there
		result.codegen_plan.fast_path_supported =
		    result.codegen_plan.fast_path_supported && tree_plan.fast_path.FastPathSupportedWithNullExits();
	}
	if (predicate) {
		auto predicate_plan = BuildSljitTypedExpressionTreePlan(*predicate);
		if (!predicate_plan.supported || predicate_plan.result.value_class != SljitTypedValueClass::BOOLEAN) {
			error = "unsupported filtered fused perfect-hash aggregate predicate shape";
			return false;
		}
		result.codegen_plan.tree_node_count += predicate_plan.node_count;
		result.codegen_plan.fast_path_supported =
		    result.codegen_plan.fast_path_supported && predicate_plan.fast_path.fast_path_supported;
	}
	if (contract.perfect_required_bits_total >= 8 * sizeof(idx_t)) {
		error = "unsupported fused perfect-hash aggregate domain size";
		return false;
	}
	result.perfect_hash_group_count = idx_t(1) << contract.perfect_required_bits_total;
	for (idx_t payload_idx = 0; payload_idx < payloads.size(); payload_idx++) {
		if (!SljitPerfectHashAggregatePayloadSupported(payloads[payload_idx], aggregates[payload_idx], contract)) {
			error = "unsupported fused perfect-hash aggregate payload shape";
			return false;
		}
	}

	const auto tree_local_size = SljitTypedExpressionTreeSpillSize(result.codegen_plan.tree_node_count);
	result.state_pointer_offset = tree_local_size;
	result.group_index_offset = result.state_pointer_offset + NumericCast<sljit_sw>(sizeof(uintptr_t));
	result.binary_shared_value_offset = result.group_index_offset + NumericCast<sljit_sw>(sizeof(sljit_sw));
	result.local_size = result.binary_shared_value_offset;
	if (result.codegen_plan.shared_binary.Enabled()) {
		result.local_size += NumericCast<sljit_sw>(sizeof(sljit_sw));
	}
	if (SljitPerfectHashFastRowsGuardPayloads(payloads, result.codegen_plan)) {
		result.guard_offset = result.local_size;
		result.local_size += NumericCast<sljit_sw>(sizeof(sljit_sw));
		result.shared_guard = predicate ? nullptr : SljitPerfectHashSharedGuard(payloads, result.codegen_plan);
		if (result.shared_guard) {
			result.guard_sample_offset = result.local_size;
			result.local_size += NumericCast<sljit_sw>(3 * sizeof(sljit_sw));
		}
	}
	result.null_checked_loop = SljitPerfectHashNullCheckedLoopSupported(predicate, payloads, result);
	if (predicate && result.codegen_plan.fast_path_supported) {
		auto predicate_simd_plan = TryPlanSljitTypedExpressionTreeSimd(*predicate);
		// The shared hybrid cost contract compares scalar predicate work with mask
		// dispatch overhead. Terminals consume that decision instead of embedding
		// their own expression-shape threshold.
		if (SljitTypedExpressionTreeSimdHybridFilterProfitable(predicate_simd_plan)) {
			result.predicate_simd_plan = std::move(predicate_simd_plan);
			result.predicate_simd_mask_offset = result.local_size;
			result.local_size += NumericCast<sljit_sw>(sizeof(sljit_sw));
			auto vector_register_count = SljitTypedExpressionTreeSimdMaskRegisterCount(result.predicate_simd_plan);
			// ARM64 keeps one horizontal mask-reduction destination live so uniform
			// groups avoid materializing a full scalar movemask.
			if (GetSljitTargetCapabilities().IsArm64()) {
				vector_register_count++;
			}
			// the lane bits and expanded validity of a batch with NULLs
			vector_register_count += result.null_checked_loop ? 2 : 0;
			result.scratch_register_count = 5 | SLJIT_ENTER_VECTOR(NumericCast<sljit_s32>(vector_register_count));
		}
	}
	auto payloads_not_null = BuildSljitAggregatePayloadNotNull(payloads, aggregates, source_not_null);
	result.null_guarded = SljitPerfectHashNullGuardedPayloads(payloads, payloads_not_null, result.codegen_plan);
	if (std::find(result.null_guarded.begin(), result.null_guarded.end(), true) != result.null_guarded.end()) {
		result.null_sample_offset = result.local_size;
		result.local_size += NumericCast<sljit_sw>(4 * sizeof(sljit_sw));
	}
	auto batch_lower_never_overflows =
	    BuildSljitDensePerfectHashLowerNeverOverflows(payloads, aggregates, source_min_values, source_max_values);
	TryBuildSljitDensePerfectHashAggregateReductionPlan(result.codegen_plan.payload_descriptors, contract,
	                                                    payloads_not_null, batch_lower_never_overflows,
	                                                    result.local_size, result.dense_reduction_plan);
	// a group's first row marks its sums as set only when every row it holds updates every sum
	if (!result.dense_reduction_plan.Ready() && !result.codegen_plan.payloads_exit_null &&
	    SljitPerfectHashStatesMarkableOnFirstTouch(aggregates)) {
		result.group_witness = SljitPerfectHashValidRowGroupWitness(result.codegen_plan, contract);
		result.valid_row_group_marking = result.group_witness.deferred ? SljitPerfectHashGroupMarking::DEFERRED
		                                                               : SljitPerfectHashGroupMarking::FIRST_TOUCH;
	}
	if (SljitPerfectHashRowOrderInvisible(predicate, payloads, result)) {
		result.interleave_offset = result.local_size;
		result.local_size += NumericCast<sljit_sw>(2 * sizeof(sljit_sw));
	}
	if (SljitPerfectHashCompactsRows(predicate, result)) {
		result.predicate_sample_offset = result.local_size;
		result.compact_selection_offset = AlignValue<sljit_sw, 16>(result.local_size + 5 * sizeof(sljit_sw));
		result.local_size =
		    result.compact_selection_offset + NumericCast<sljit_sw>(STANDARD_VECTOR_SIZE * sizeof(sel_t));
		// four lanes a group: a group of two 64-bit lanes compacts at about the cost of the rows' branches, so 64-bit
		// comparisons narrow their masks
		auto compact_simd_plan = TryPlanSljitTypedExpressionTreeSimd(*predicate, 2, false, true);
		if (compact_simd_plan.supported && compact_simd_plan.lanes == 4) {
			const auto vector_register_count = NumericCast<sljit_s32>(
			    SljitTypedExpressionTreeSimdMaskRegisterCount(compact_simd_plan) + SLJIT_SIMD_COMPACT_VECTOR_REGISTERS);
			const auto planned_vectors = result.scratch_register_count >> 16;
			result.scratch_register_count = (result.scratch_register_count & 0xffff) |
			                                SLJIT_ENTER_VECTOR(MaxValue(planned_vectors, vector_register_count));
			result.compact_simd_plan = std::move(compact_simd_plan);
		}
	}
	result.dedicated_state_register = registers.has_dedicated_state && !result.dense_reduction_plan.Ready();
	result.dedicated_reduction_state_register = registers.has_dedicated_state && result.dense_reduction_plan.Ready();
	result.state_pointer_reg = result.dedicated_state_register ? registers.state : SLJIT_S4;
	result.reduction_state_reg = result.dedicated_reduction_state_register ? registers.reduction_state : SLJIT_S4;
	result.saved_register_count = result.dedicated_state_register
	                                  ? registers.saved_register_count
	                                  : GetSljitNativeVectorRegisterLayout().saved_register_count;
	if (result.dedicated_reduction_state_register) {
		result.saved_register_count = registers.saved_register_count;
	}
	auto row_expressions = SljitPerfectHashRowExpressions(result.group_plans, predicate);
	PlanSljitPerfectHashLoopRegisters(payloads, row_expressions, result);
	// a source read only through string matches whose NULL decides FALSE: the group keys' trees read it as values
	vector<reference<const ExecutionExpressionIR>> value_expressions;
	for (auto &expression : row_expressions) {
		if (&expression.get() != predicate) {
			value_expressions.push_back(expression);
		}
	}
	for (auto &payload : payloads) {
		if (payload.expression_tree) {
			value_expressions.push_back(*payload.expression_tree);
		}
	}
	result.string_match_only_sources.assign(source_not_null.size(), false);
	for (auto source_index : CollectSljitTypedExpressionTreeStringMatchOnlySources(predicate, value_expressions)) {
		if (source_index < result.string_match_only_sources.size()) {
			result.string_match_only_sources[source_index] = true;
		}
	}
	// a string match reads its batch's dictionary results from a stack slot past the other locals
	for (auto &payload : payloads) {
		if (payload.expression_tree) {
			row_expressions.push_back(*payload.expression_tree);
		}
	}
	AppendSljitTypedExpressionTreeStringMatchHoists(row_expressions, result.slot_hoists, result.local_size);
	result.source_data_hoists.insert(result.source_data_hoists.end(), result.slot_hoists.begin(),
	                                 result.slot_hoists.end());
	for (auto &node : CollectSljitTypedExpressionTreeStringMatches(row_expressions)) {
		SljitStringMatch match;
		TryReadSljitStringMatch(node.get(), match);
		result.string_matches.push_back(std::move(match));
	}
	return true;
}

} // namespace duckdb
