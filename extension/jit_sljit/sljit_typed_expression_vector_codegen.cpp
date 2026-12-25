//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_typed_expression_vector_codegen.cpp
//
//
//===----------------------------------------------------------------------===//

#include "sljit_native_codegen.hpp"

#include "sljit_aggregate_source_hoist_codegen.hpp"
#include "sljit_codegen_internal.hpp"
#include "sljit_kernel_frame.hpp"
#include "sljit_register_layout.hpp"
#include "sljit_row_shape_loops.hpp"
#include "sljit_typed_expression_plan.hpp"
#include "sljit_typed_expression_simd_codegen.hpp"

#include "duckdb/common/types/hugeint.hpp"

namespace duckdb {

// Stores the root value held in R2 into result_data[S1], whose pointer result_data_reg holds when it is not 0. The
// element layout follows the root's physical type: a narrow DECIMAL128 root is exact in its 64-bit register and is
// sign-extended into the 16-byte hugeint element. Clobbers R0, R1 and R3.
static void EmitStoreSljitTypedExpressionTreeVectorResult(struct sljit_compiler *compiler,
                                                          const ExecutionExpressionIR &root,
                                                          SljitNativeIntegerKind result_kind,
                                                          sljit_s32 result_data_reg = 0) {
	if (result_data_reg) {
		sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, result_data_reg, 0);
	} else {
		sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
		               offsetof(SljitNativeVectorInput, result_data));
	}
	if (SljitTypedExpressionTreeIsNarrowDecimal128Node(root)) {
		sljit_emit_op2(compiler, SLJIT_SHL, SLJIT_R1, 0, SLJIT_S1, 0, SLJIT_IMM, 4);
		sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R0, 0, SLJIT_R0, 0, SLJIT_R1, 0);
		sljit_emit_op2(compiler, SLJIT_ASHR, SLJIT_R3, 0, SLJIT_R2, 0, SLJIT_IMM, 63);
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_R0), offsetof(hugeint_t, lower), SLJIT_R2, 0);
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_R0), offsetof(hugeint_t, upper), SLJIT_R3, 0);
		return;
	}
	sljit_emit_op1(compiler, NativeIntegerStoreOp(result_kind), SLJIT_MEM2(SLJIT_R0, SLJIT_S1),
	               NativeIntegerDataScale(result_kind), SLJIT_R2, 0);
}

//! Stores the collected word as the result's validity word at the word index of row S1 - row_bias
static void EmitStoreSljitTypedExpressionTreeValidityWord(struct sljit_compiler *compiler, const SljitOperand &word,
                                                          sljit_sw row_bias) {
	sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
	               offsetof(SljitNativeVectorInput, result_validity));
	sljit_emit_op2(compiler, SLJIT_SUB, SLJIT_R1, 0, SLJIT_S1, 0, SLJIT_IMM, row_bias);
	sljit_emit_op2(compiler, SLJIT_LSHR, SLJIT_R1, 0, SLJIT_R1, 0, SLJIT_IMM, 6);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM2(SLJIT_R0, SLJIT_R1), 3, word.operand, word.operand_w);
}

//! CASE WHEN c THEN v END over flat valid rows from row 0 (SljitTypedExpressionTreeIsFastGuardedValue): every row
//! stores v and takes c as its validity bit without a branch. The word operand collects the bits of the current
//! validity word, stored whole after the word's last row.
static void EmitSljitTypedExpressionTreeGuardedVectorLoop(struct sljit_compiler *compiler,
                                                          const ExecutionExpressionIR &root,
                                                          SljitNativeIntegerKind result_kind, sljit_s32 result_data_reg,
                                                          const vector<SljitTypedExpressionTreeLoopHoist> *hoists,
                                                          vector<SljitArithmeticOverflowSite> &overflows,
                                                          const SljitOperand &word, vector<sljit_jump *> &exits) {
	sljit_emit_op1(compiler, SLJIT_MOV, word.operand, word.operand_w, SLJIT_IMM, 0);
	auto loop = EmitSljitLoopHeadLabel(compiler);
	idx_t spill_index = 0;
	EmitSljitTypedExpressionTreeFastGuardReg(compiler, root, spill_index, overflows,
	                                         SljitTypedExpressionTreeFastIndexMode::FLAT, hoists);
	sljit_emit_op2(compiler, SLJIT_MSHL, SLJIT_R2, 0, SLJIT_R2, 0, SLJIT_S1, 0);
	sljit_emit_op2(compiler, SLJIT_OR, word.operand, word.operand_w, word.operand, word.operand_w, SLJIT_R2, 0);
	EmitSljitTypedExpressionTreeFastGuardedValueReg(compiler, root, spill_index, overflows,
	                                                SljitTypedExpressionTreeFastIndexMode::FLAT, hoists);
	EmitStoreSljitTypedExpressionTreeVectorResult(compiler, root, result_kind, result_data_reg);
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_S1, 0, SLJIT_S1, 0, SLJIT_IMM, 1);
	sljit_emit_op2u(compiler, SLJIT_AND | SLJIT_SET_Z, SLJIT_S1, 0, SLJIT_IMM, 63);
	auto word_open = sljit_emit_jump(compiler, SLJIT_NOT_ZERO);
	EmitStoreSljitTypedExpressionTreeValidityWord(compiler, word, 1);
	sljit_emit_op1(compiler, SLJIT_MOV, word.operand, word.operand_w, SLJIT_IMM, 0);
	sljit_set_label(word_open, sljit_emit_label(compiler));
	sljit_set_label(sljit_emit_cmp(compiler, SLJIT_LESS, SLJIT_S1, 0, SLJIT_S2, 0), loop);
	// the rows ended inside a word: store its bits so far
	sljit_emit_op2u(compiler, SLJIT_AND | SLJIT_SET_Z, SLJIT_S1, 0, SLJIT_IMM, 63);
	exits.push_back(sljit_emit_jump(compiler, SLJIT_ZERO));
	EmitStoreSljitTypedExpressionTreeValidityWord(compiler, word, 0);
	exits.push_back(sljit_emit_jump(compiler, SLJIT_JUMP));
}

unique_ptr<ExecutionRegionCodeHandle> BuildSljitNativeTypedExpressionTree(const ExecutionExpressionIR &root,
                                                                          SljitNativeIntegerKind result_kind,
                                                                          SljitNativeVectorFunction &function,
                                                                          string &error,
                                                                          bool emit_flat_nullable_fast_path) {
	const auto tree_plan = BuildSljitTypedExpressionTreePlan(root);
	if (!tree_plan.supported) {
		error =
		    "SLJIT typed expression-tree codegen only supports INT64/BOOLEAN arithmetic, comparisons, conjunctions, "
		    "null checks, coalesce, and case";
		return nullptr;
	}

	auto compiler = sljit_create_compiler(nullptr);
	if (!compiler) {
		error = "failed to create SLJIT compiler";
		return nullptr;
	}

	const auto &fast_path = tree_plan.fast_path;
	// Rows whose sources are flat and valid run the fast loop; a row whose value is NULL (a NULL CASE result) clears
	// its validity bit
	const auto fast_loop_supported = fast_path.FastPathSupportedWithNullExits();
	auto local_size = SljitTypedExpressionTreeSpillSize(tree_plan.node_count);
	// A boolean root over flat valid rows computes whole lane groups as packed masks, an unchecked value of 32 or 64
	// bits whole lane groups of values
	SljitTypedExpressionTreeSimdPlan simd_plan;
	SljitTypedExpressionTreeSimdPlan value_simd_plan;
	if (fast_path.fast_path_supported && root.return_type.id() == LogicalTypeId::BOOLEAN) {
		simd_plan = TryPlanSljitTypedExpressionTreeSimd(root);
	} else if (fast_path.fast_path_supported && !SljitTypedExpressionTreeIsNarrowDecimal128Node(root)) {
		const auto data_scale = NativeIntegerDataScale(result_kind);
		if (data_scale == 2 || data_scale == 3) {
			value_simd_plan = TryPlanSljitTypedExpressionTreeSimdValue(root, NumericCast<sljit_s32>(data_scale));
		}
	}
	sljit_s32 scratches = 5;
	if (simd_plan.supported) {
		scratches |=
		    SLJIT_ENTER_VECTOR(NumericCast<sljit_s32>(SljitTypedExpressionTreeSimdMaskRegisterCount(simd_plan)));
	} else if (value_simd_plan.supported) {
		scratches |=
		    SLJIT_ENTER_VECTOR(NumericCast<sljit_s32>(SljitTypedExpressionTreeSimdMaskRegisterCount(value_simd_plan)));
	}
	// The fast loop keeps its loop invariants out of the row: the result pointer, then the source data pointers most
	// used first, in the registers the frame has (saved ones: a conversion may call a helper), wide constants in stack
	// slots. Every frame value lives in the flat fast loop, which leaves the logical index and selection registers
	// (S3, S4) of the other loops unused. A guarded root's validity word, written every row, comes before the sources
	SljitKernelFrame frame(5, GetSljitNativeVectorRegisterLayout().saved_register_count, true);
	frame.Donate(SLJIT_S3);
	frame.Donate(SLJIT_S4);
	vector<SljitTypedExpressionTreeLoopHoist> fast_hoists;
	sljit_s32 result_data_reg = 0;
	const bool guarded_root = fast_loop_supported && SljitTypedExpressionTreeIsFastGuardedValue(root);
	sljit_s32 validity_word_reg = 0;
	if (fast_loop_supported) {
		vector<reference<const ExecutionExpressionIR>> expressions {root};
		result_data_reg = frame.AllocateRegister();
		if (guarded_root) {
			validity_word_reg = frame.AllocateRegister();
		}
		vector<idx_t> sources;
		CollectSljitTypedExpressionTreeReferences(root, sources);
		vector<sljit_s32> data_regs;
		for (idx_t source_idx = 0; source_idx < sources.size() && result_data_reg; source_idx++) {
			const auto data_reg = frame.AllocateRegister();
			if (!data_reg) {
				break;
			}
			data_regs.push_back(data_reg);
		}
		fast_hoists = BuildSljitExpressionSourceDataPointerHoists(expressions, data_regs, 1);
		AppendSljitTypedExpressionTreeConstantHoists(expressions, fast_hoists, local_size);
	}
	frame.ReserveLocal(local_size);
	SljitOperand validity_word {0, 0};
	if (guarded_root) {
		validity_word = validity_word_reg ? SljitOperand::Register(validity_word_reg) : frame.AllocateCarried();
	}
	sljit_emit_enter(compiler, 0, SLJIT_ARGS1V(P), SljitTypedExpressionTreeEnterScratches(scratches),
	                 frame.SavedCount(), frame.LocalSize());
	EmitInitSljitNativeExpressionVectorLoop(compiler);

	vector<SljitArithmeticOverflowSite> overflows;
	SljitRowShapeLoops loops(compiler, overflows, SljitLoopKernel::VECTOR);
	loops.flat_valid_hoists = fast_hoists.empty() ? nullptr : &fast_hoists;
	loops.flat_nullable_shape = emit_flat_nullable_fast_path;
	loops.logical_shape = true;
	loops.prelude = [&](SljitRowShape) {
		if (simd_plan.supported) {
			EmitSljitTypedExpressionTreeSimdBooleanLoop(compiler, root, simd_plan);
		}
		if (value_simd_plan.supported) {
			EmitSljitTypedExpressionTreeSimdValueLoop(compiler, root, value_simd_plan);
		}
		if (result_data_reg) {
			sljit_emit_op1(compiler, SLJIT_MOV_P, result_data_reg, 0, SLJIT_MEM1(SLJIT_S0),
			               offsetof(SljitNativeVectorInput, result_data));
		}
		for (auto &hoist : fast_hoists) {
			if (hoist.source_index != DConstants::INVALID_INDEX) {
				sljit_emit_op1(compiler, SLJIT_MOV_P, hoist.location.operand, 0, SLJIT_MEM1(SLJIT_S5),
				               SljitPointerArrayOffset(hoist.source_index));
			}
		}
		EmitSljitTypedExpressionTreeConstantHoists(compiler, fast_hoists);
	};
	loops.emit_shape = [&](SljitRowShape shape, vector<sljit_jump *> &exits) {
		if (shape != SljitRowShape::FLAT_VALID || !guarded_root) {
			return false;
		}
		loops.prelude(shape);
		exits.push_back(sljit_emit_cmp(compiler, SLJIT_GREATER_EQUAL, SLJIT_S1, 0, SLJIT_S2, 0));
		EmitSljitTypedExpressionTreeGuardedVectorLoop(compiler, root, result_kind, result_data_reg,
		                                              loops.flat_valid_hoists, overflows, validity_word, exits);
		return true;
	};
	// a row whose value is NULL clears its validity bit
	loops.emit_row = [&](SljitRowShape shape, const SljitTreeRowAccess &row) {
		idx_t spill_index = 0;
		vector<sljit_jump *> null_exits;
		EmitSljitTypedExpressionTreeValueReg(compiler, root, spill_index, overflows, row, null_exits);
		EmitStoreSljitTypedExpressionTreeVectorResult(compiler, root, result_kind,
		                                              shape == SljitRowShape::FLAT_VALID ? result_data_reg : 0);
		if (null_exits.empty()) {
			return;
		}
		auto row_done = sljit_emit_jump(compiler, SLJIT_JUMP);
		SetSljitJumpLabels(null_exits, sljit_emit_label(compiler));
		EmitSetResultRowInvalid(compiler);
		sljit_set_label(row_done, sljit_emit_label(compiler));
	};
	auto loop_exits = loops.Emit();

	auto helper_done = EmitSljitArithmeticOverflowStubs(compiler, overflows);

	auto done_label = sljit_emit_label(compiler);
	SetSljitJumpLabels(loop_exits, done_label);
	for (auto jump : helper_done) {
		sljit_set_label(jump, done_label);
	}
	sljit_emit_return_void(compiler);

	return FinishSljitCode(compiler, function, error);
}

} // namespace duckdb
