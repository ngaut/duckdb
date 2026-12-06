#include "sljit_native_codegen.hpp"

#include "sljit_aggregate_primitive_codegen.hpp"
#include "sljit_codegen_internal.hpp"
#include "sljit_row_shape_loops.hpp"
#include "sljit_typed_expression_plan.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/helper.hpp"

#include "sljitLir.h"

namespace duckdb {

static unique_ptr<ExecutionRegionCodeHandle> BuildSljitNativeUngroupedSumTypedExpressionTree(
    const ExecutionExpressionIR &root, SljitNativeAggregateUpdateFunction &function, string &error,
    SljitNativeAggregateSumStateKind state_kind, bool emit_flat_nullable_fast_path) {
	// Every integer result kind evaluates to a sign- or zero-extended machine word, which is what the sum state
	// accumulates; the planner admits a tree whose kind matches the aggregate input, narrow kinds included. A DOUBLE
	// tree evaluates to the DOUBLE's bits.
	const auto tree_plan = BuildSljitTypedExpressionTreePlan(root);
	const bool double_state = state_kind == SljitNativeAggregateSumStateKind::DOUBLE;
	const auto result_class = tree_plan.result.value_class;
	if (!tree_plan.supported || result_class == SljitTypedValueClass::BOOLEAN ||
	    (result_class == SljitTypedValueClass::DOUBLE) != double_state) {
		error = "SLJIT aggregate typed expression-tree reducer requires a tree of the sum's type";
		return nullptr;
	}

	auto compiler = sljit_create_compiler(nullptr);
	if (!compiler) {
		error = "failed to create SLJIT compiler";
		return nullptr;
	}

	const auto tree_local_size = SljitTypedExpressionTreeSpillSize(tree_plan.node_count);
	const bool hugeint_state = state_kind == SljitNativeAggregateSumStateKind::HUGEINT;
	const auto local_sum_offset = tree_local_size;
	const auto local_sum_upper_offset = local_sum_offset + NumericCast<sljit_sw>(sizeof(sljit_sw));
	const auto saw_value_offset = hugeint_state ? local_sum_upper_offset + NumericCast<sljit_sw>(sizeof(sljit_sw))
	                                            : local_sum_offset + NumericCast<sljit_sw>(sizeof(sljit_sw));
	const auto local_size = saw_value_offset + NumericCast<sljit_sw>(sizeof(sljit_sw));

	sljit_emit_enter(compiler, 0, SLJIT_ARGS1V(P), SljitTypedExpressionTreeEnterScratches(5),
	                 GetSljitNativeVectorRegisterLayout().saved_register_count, local_size);
	EmitInitSljitNativeExpressionVectorLoop(compiler);
	if (double_state) {
		EmitSljitLoadDoubleStateLocal(compiler, local_sum_offset);
	} else {
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_SP), local_sum_offset, SLJIT_IMM, 0);
	}
	if (hugeint_state) {
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_SP), local_sum_upper_offset, SLJIT_IMM, 0);
	}
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_SP), saw_value_offset, SLJIT_IMM, 0);

	vector<SljitArithmeticOverflowSite> overflows;
	SljitRowShapeLoops loops(compiler, overflows);
	loops.flat_nullable_shape = emit_flat_nullable_fast_path;
	// a row whose value is NULL adds nothing
	loops.emit_row = [&](SljitRowShape, const SljitTreeRowAccess &row) {
		idx_t spill_index = 0;
		vector<sljit_jump *> null_exits;
		EmitSljitTypedExpressionTreeValueReg(compiler, root, spill_index, overflows, row, null_exits);
		EmitSljitAggregateAccumulateSumState(compiler, state_kind, local_sum_offset, local_sum_upper_offset,
		                                     saw_value_offset, SLJIT_R2);
		SetSljitJumpLabels(null_exits, sljit_emit_label(compiler));
	};
	auto loop_exits = loops.Emit();

	auto helper_done = EmitSljitArithmeticOverflowStubs(compiler, overflows);

	SetSljitJumpLabels(loop_exits, sljit_emit_label(compiler));
	EmitSljitAggregateCommitSumState(compiler, state_kind, local_sum_offset, local_sum_upper_offset, saw_value_offset);
	for (auto jump : helper_done) {
		sljit_set_label(jump, sljit_emit_label(compiler));
	}
	sljit_emit_return_void(compiler);

	return FinishSljitCode(compiler, function, error);
}

unique_ptr<ExecutionRegionCodeHandle>
BuildSljitNativeUngroupedSumInt64TypedExpressionTree(const ExecutionExpressionIR &root,
                                                     SljitNativeAggregateUpdateFunction &function, string &error,
                                                     bool emit_flat_nullable_fast_path) {
	return BuildSljitNativeUngroupedSumTypedExpressionTree(
	    root, function, error, SljitNativeAggregateSumStateKind::INT64, emit_flat_nullable_fast_path);
}

unique_ptr<ExecutionRegionCodeHandle>
BuildSljitNativeUngroupedSumDoubleTypedExpressionTree(const ExecutionExpressionIR &root,
                                                      SljitNativeAggregateUpdateFunction &function, string &error,
                                                      bool emit_flat_nullable_fast_path) {
	return BuildSljitNativeUngroupedSumTypedExpressionTree(
	    root, function, error, SljitNativeAggregateSumStateKind::DOUBLE, emit_flat_nullable_fast_path);
}

unique_ptr<ExecutionRegionCodeHandle>
BuildSljitNativeUngroupedSumHugeintTypedExpressionTree(const ExecutionExpressionIR &root,
                                                       SljitNativeAggregateUpdateFunction &function, string &error,
                                                       bool emit_flat_nullable_fast_path) {
	return BuildSljitNativeUngroupedSumTypedExpressionTree(
	    root, function, error, SljitNativeAggregateSumStateKind::HUGEINT, emit_flat_nullable_fast_path);
}

} // namespace duckdb
