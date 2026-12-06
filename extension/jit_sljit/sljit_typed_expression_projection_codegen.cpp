//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_typed_expression_projection_codegen.cpp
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

//! Stores R2, the root's value, at row S1 of the result whose data pointer `result` holds. Clobbers R0, R1 and R3
static void EmitStoreSljitTypedExpressionTreeProjectionRow(struct sljit_compiler *compiler,
                                                           const ExecutionExpressionIR &root,
                                                           const SljitOperand &result) {
	const auto result_reg = SljitKernelFrameRegister(compiler, result, SLJIT_R0);
	if (SljitTypedExpressionTreeIsNarrowDecimal128Node(root)) {
		// the value is exact in its register and sign-extends into the hugeint element
		sljit_emit_op2(compiler, SLJIT_SHL, SLJIT_R1, 0, SLJIT_S1, 0, SLJIT_IMM, 4);
		sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R0, 0, result_reg, 0, SLJIT_R1, 0);
		sljit_emit_op2(compiler, SLJIT_ASHR, SLJIT_R3, 0, SLJIT_R2, 0, SLJIT_IMM, 63);
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_R0), offsetof(hugeint_t, lower), SLJIT_R2, 0);
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_R0), offsetof(hugeint_t, upper), SLJIT_R3, 0);
		return;
	}
	const auto kind = SljitTypedExpressionTreeIntegerKind(root);
	sljit_emit_op1(compiler, NativeIntegerStoreOp(kind), SLJIT_MEM2(result_reg, SLJIT_S1), NativeIntegerDataScale(kind),
	               SLJIT_R2, 0);
}

unique_ptr<ExecutionRegionCodeHandle>
BuildSljitNativeTypedExpressionTreeProjection(const vector<reference<const ExecutionExpressionIR>> &roots,
                                              SljitNativeVectorFunction &function, string &error) {
	idx_t node_count = 0;
	for (auto &root : roots) {
		if (!SljitTypedExpressionTreeProjectionFuses(root.get())) {
			error = "SLJIT fused projection takes null-strict typed trees that raise no error";
			return nullptr;
		}
		node_count = MaxValue(node_count, CountSljitTypedExpressionTreeNodes(root.get()));
	}

	// The values of 32 or 64 bits that only add, subtract and multiply run whole lane groups of rows: four rows when
	// any is 32 bits wide (a 64-bit value takes two lane groups), else two
	vector<SljitTypedExpressionTreeSimdProjection> simd_values;
	vector<bool> packed(roots.size(), false);
	sljit_s32 simd_rows = 0;
	idx_t simd_constants = 0;
	idx_t simd_temps = 0;
	for (idx_t root_idx = 0; root_idx < roots.size(); root_idx++) {
		auto &root = roots[root_idx].get();
		if (SljitTypedExpressionTreeIsNarrowDecimal128Node(root)) {
			continue;
		}
		const auto scale = NativeIntegerDataScale(SljitTypedExpressionTreeIntegerKind(root));
		if (scale != 2 && scale != 3) {
			continue;
		}
		auto plan = TryPlanSljitTypedExpressionTreeSimdValue(root, NumericCast<sljit_s32>(scale));
		if (!plan.supported || simd_constants + plan.constant_count + MaxValue(simd_temps, plan.max_live_temps) >
		                           idx_t(SLJIT_NUMBER_OF_VECTOR_REGISTERS)) {
			continue;
		}
		simd_constants += plan.constant_count;
		simd_temps = MaxValue(simd_temps, plan.max_live_temps);
		simd_rows = MaxValue<sljit_s32>(simd_rows, plan.lanes);
		packed[root_idx] = true;
		SljitTypedExpressionTreeSimdProjection value;
		value.root = &root;
		value.scale = NumericCast<sljit_s32>(scale);
		simd_values.push_back(value);
	}
	const bool unpacked_roots = simd_values.size() < roots.size();

	auto compiler = sljit_create_compiler(nullptr);
	if (!compiler) {
		error = "failed to create SLJIT compiler";
		return nullptr;
	}
	sljit_s32 scratches = 5;
	if (!simd_values.empty()) {
		scratches |= SLJIT_ENTER_VECTOR(NumericCast<sljit_s32>(simd_constants + simd_temps));
	}
	// The loop keeps each result's data pointer, then the sources' data pointers most used first, in the registers
	// the frame has; it is the flat valid loop, which leaves the logical index and selection registers unused
	auto local_size = SljitTypedExpressionTreeSpillSize(node_count);
	SljitKernelFrame frame(5, GetSljitNativeVectorRegisterLayout().saved_register_count, true);
	frame.Donate(SLJIT_S3);
	frame.Donate(SLJIT_S4);
	vector<sljit_s32> result_regs;
	for (idx_t root_idx = 0; root_idx < roots.size(); root_idx++) {
		result_regs.push_back(frame.AllocateRegister());
	}
	vector<idx_t> sources;
	for (auto &root : roots) {
		CollectSljitTypedExpressionTreeReferences(root.get(), sources);
	}
	vector<sljit_s32> data_regs;
	for (idx_t source_idx = 0; source_idx < sources.size(); source_idx++) {
		const auto data_reg = frame.AllocateRegister();
		if (!data_reg) {
			break;
		}
		data_regs.push_back(data_reg);
	}
	auto hoists = BuildSljitExpressionSourceDataPointerHoists(roots, data_regs, 1);
	AppendSljitTypedExpressionTreeConstantHoists(roots, hoists, local_size);
	// the batch's row count while the packed loop bounds S2 at its last whole lane group
	const auto count_offset = local_size;
	local_size += NumericCast<sljit_sw>(sizeof(sljit_sw));
	frame.ReserveLocal(local_size);
	// a result without a register keeps its data pointer in a stack slot
	vector<SljitOperand> results;
	for (auto result_reg : result_regs) {
		results.push_back(result_reg ? SljitOperand::Register(result_reg) : frame.AllocateCarried());
	}
	for (idx_t value_idx = 0, root_idx = 0; root_idx < roots.size(); root_idx++) {
		if (packed[root_idx]) {
			simd_values[value_idx].result_operand = results[root_idx].operand;
			simd_values[value_idx++].result_operand_w = results[root_idx].operand_w;
		}
	}

	sljit_emit_enter(compiler, 0, SLJIT_ARGS1V(P), SljitTypedExpressionTreeEnterScratches(scratches),
	                 frame.SavedCount(), frame.LocalSize());
	EmitInitSljitNativeExpressionVectorLoop(compiler);
	sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
	               offsetof(SljitNativeVectorInput, result_data_array));
	for (idx_t root_idx = 0; root_idx < roots.size(); root_idx++) {
		sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R1, 0, SLJIT_MEM1(SLJIT_R0), SljitPointerArrayOffset(root_idx));
		sljit_emit_op1(compiler, SLJIT_MOV_P, results[root_idx].operand, results[root_idx].operand_w, SLJIT_R1, 0);
	}
	for (auto &hoist : hoists) {
		if (hoist.source_index != DConstants::INVALID_INDEX) {
			sljit_emit_op1(compiler, SLJIT_MOV_P, hoist.location.operand, 0, SLJIT_MEM1(SLJIT_S5),
			               SljitPointerArrayOffset(hoist.source_index));
		}
	}
	EmitSljitTypedExpressionTreeConstantHoists(compiler, hoists);

	vector<SljitArithmeticOverflowSite> overflows;
	const auto row = SljitRowShapeAccess(SljitRowShape::FLAT_VALID, &hoists);
	auto emit_rows = [&](bool packed_roots, bool unpacked) {
		return EmitSljitRowLoop(compiler, [&]() {
			for (idx_t root_idx = 0; root_idx < roots.size(); root_idx++) {
				if (packed[root_idx] ? !packed_roots : !unpacked) {
					continue;
				}
				auto &root = roots[root_idx].get();
				idx_t spill_index = 0;
				vector<sljit_jump *> null_exits;
				EmitSljitTypedExpressionTreeValueReg(compiler, root, spill_index, overflows, row, null_exits);
				D_ASSERT(null_exits.empty());
				EmitStoreSljitTypedExpressionTreeProjectionRow(compiler, root, results[root_idx]);
			}
		});
	};
	vector<sljit_jump *> exits;
	if (!simd_values.empty()) {
		// rows [0, end) of whole lane groups run packed, the rows past them one at a time
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_SP), count_offset, SLJIT_S2, 0);
		sljit_emit_op2(compiler, SLJIT_AND, SLJIT_S2, 0, SLJIT_S2, 0, SLJIT_IMM, -sljit_sw(simd_rows));
		EmitSljitTypedExpressionTreeSimdProjectionLoop(compiler, simd_values, simd_rows, &hoists);
		if (unpacked_roots) {
			sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_S1, 0, SLJIT_IMM, 0);
			auto head_exits = emit_rows(false, true);
			SetSljitJumpLabels(head_exits, sljit_emit_label(compiler));
		}
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_S1, 0, SLJIT_S2, 0);
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_S2, 0, SLJIT_MEM1(SLJIT_SP), count_offset);
	}
	exits = emit_rows(true, true);
	D_ASSERT(overflows.empty());
	SetSljitJumpLabels(exits, sljit_emit_label(compiler));
	sljit_emit_return_void(compiler);
	return FinishSljitCode(compiler, function, error);
}

} // namespace duckdb
