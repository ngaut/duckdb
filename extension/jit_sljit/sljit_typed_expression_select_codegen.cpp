#include "sljit_native_codegen.hpp"

#include "sljit_codegen_internal.hpp"
#include "sljit_kernel_frame.hpp"
#include "sljit_row_shape_loops.hpp"
#include "sljit_typed_expression_plan.hpp"
#include "sljit_typed_expression_simd_codegen.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/helper.hpp"

#include "sljitLir.h"

namespace duckdb {

//! An integer operand of a comparison the branchless select evaluates: a constant, a column, or a column's remainder by
//! a constant divisor
struct SljitCompareSelectOperand {
	//! the column's source slot, INVALID_INDEX for a constant
	idx_t source = DConstants::INVALID_INDEX;
	int64_t constant = 0;
	//! the constant the column's value is reduced modulo, 0 for none
	int64_t divisor = 0;
};

//! A comparison the branchless select evaluates: two integer operands of one kind, or a DOUBLE/FLOAT column against a
//! constant that is no NaN
struct SljitCompareSelectLeaf {
	bool is_float = false;
	SljitCompareSelectOperand left;
	SljitCompareSelectOperand right;
	//! a float leaf reads `left.source op constant`
	double float_constant = 0;
	//! the jump type of the comparison, SLJIT_32 included for a 32-bit integer comparison
	sljit_s32 compare_type = 0;
	SljitNativeIntegerKind integer_kind = SljitNativeIntegerKind::INT64;
};

//! A column the select reads once per row
struct SljitCompareSelectSource {
	idx_t ref_index = 0;
	bool is_float = false;
	bool single_precision = false;
	SljitNativeIntegerKind integer_kind = SljitNativeIntegerKind::INT64;

	sljit_sw Scale() const {
		if (is_float) {
			return single_precision ? 2 : 3;
		}
		return NativeIntegerDataScale(integer_kind);
	}
	sljit_sw Width() const {
		return sljit_sw(1) << Scale();
	}
};

//! A predicate whose rows the select decides without a branch: one comparison, or an AND of comparisons
struct SljitCompareSelectPlan {
	static constexpr idx_t MAX_SOURCES = 8;
	static constexpr idx_t MAX_LEAVES = 8;

	vector<SljitCompareSelectSource> sources;
	vector<SljitCompareSelectLeaf> leaves;

	idx_t FloatLeafCount() const {
		idx_t count = 0;
		for (auto &leaf : leaves) {
			count += leaf.is_float;
		}
		return count;
	}
	//! the float register of a float column's value; the float constants follow the columns
	idx_t FloatSourceCount() const {
		idx_t count = 0;
		for (auto &source : sources) {
			count += source.is_float;
		}
		return count;
	}
};

static bool TryAddSljitCompareSelectSource(SljitCompareSelectPlan &plan, const SljitCompareSelectSource &source,
                                           idx_t &slot) {
	for (slot = 0; slot < plan.sources.size(); slot++) {
		auto &existing = plan.sources[slot];
		if (existing.ref_index == source.ref_index) {
			return existing.is_float == source.is_float && existing.single_precision == source.single_precision &&
			       existing.integer_kind == source.integer_kind;
		}
	}
	if (plan.sources.size() == SljitCompareSelectPlan::MAX_SOURCES) {
		return false;
	}
	plan.sources.push_back(source);
	return true;
}

static bool TryPlanSljitCompareSelectOperand(const ExecutionExpressionIR &node, SljitNativeIntegerKind integer_kind,
                                             SljitCompareSelectPlan &plan, SljitCompareSelectOperand &operand) {
	if (node.kind == ExecutionExpressionIRKind::CONSTANT) {
		operand.constant = SljitTypedExpressionTreeConstantValue(node);
		return true;
	}
	auto column = &node;
	if (node.kind == ExecutionExpressionIRKind::BINARY && node.binary_op == ExecutionExpressionBinaryOp::MODULO &&
	    node.left && node.left->kind == ExecutionExpressionIRKind::REFERENCE &&
	    SljitTypedExpressionTreeConstantDivisorReductionSupported(node) &&
	    (integer_kind == SljitNativeIntegerKind::INT32 || integer_kind == SljitNativeIntegerKind::INT64)) {
		operand.divisor = SljitTypedExpressionTreeConstantValue(*node.right);
		column = node.left.get();
	}
	if (column->kind != ExecutionExpressionIRKind::REFERENCE) {
		return false;
	}
	SljitCompareSelectSource source;
	source.ref_index = column->ref_index;
	source.integer_kind = integer_kind;
	return TryAddSljitCompareSelectSource(plan, source, operand.source);
}

static bool TryPlanSljitCompareSelectLeaf(const ExecutionExpressionIR &node, SljitCompareSelectPlan &plan) {
	SljitCompareSelectLeaf leaf;
	SljitTypedExpressionTreeFloatCompare float_compare;
	if (TryReadSljitTypedExpressionTreeFloatCompareConstant(node, float_compare)) {
		// two columns may both be NaN, which one branchless comparison does not decide
		if (float_compare.right_source_index != DConstants::INVALID_INDEX) {
			return false;
		}
		SljitCompareSelectSource source;
		source.ref_index = float_compare.source_index;
		source.is_float = true;
		source.single_precision = float_compare.single_precision;
		leaf.is_float = true;
		leaf.float_constant = float_compare.constant;
		leaf.compare_type = NativeDoubleCompareAgainstNumberJumpType(float_compare.op);
		if (!TryAddSljitCompareSelectSource(plan, source, leaf.left.source)) {
			return false;
		}
		plan.leaves.push_back(leaf);
		return true;
	}
	if (node.kind != ExecutionExpressionIRKind::BINARY || node.return_type.id() != LogicalTypeId::BOOLEAN ||
	    !node.left || !node.right || !SljitTypedExpressionTreeComparisonSupported(node.binary_op) ||
	    !SljitTypedExpressionTreeSameValue(*node.left, *node.right)) {
		return false;
	}
	// a DECIMAL compares only under its scale rule
	const auto compared = SljitTypedExpressionTreeValueClass(*node.left);
	if (compared != SljitTypedValueClass::INTEGER && compared != SljitTypedValueClass::ORDERED) {
		return false;
	}
	leaf.integer_kind = SljitTypedExpressionTreeIntegerKind(*node.left);
	if (!TryPlanSljitCompareSelectOperand(*node.left, leaf.integer_kind, plan, leaf.left) ||
	    !TryPlanSljitCompareSelectOperand(*node.right, leaf.integer_kind, plan, leaf.right) ||
	    (leaf.left.source == DConstants::INVALID_INDEX && leaf.right.source == DConstants::INVALID_INDEX)) {
		return false;
	}
	leaf.compare_type =
	    NativeIntegerCompareJumpType(leaf.integer_kind, SljitTypedExpressionTreeCompareOp(node.binary_op));
	plan.leaves.push_back(leaf);
	return true;
}

//! The comparisons an AND of comparisons decides, each a leaf of the plan
static bool TryPlanSljitCompareSelect(const ExecutionExpressionIR &root, SljitCompareSelectPlan &plan) {
	vector<reference<const ExecutionExpressionIR>> leaves;
	if (root.kind == ExecutionExpressionIRKind::CONJUNCTION &&
	    root.conjunction_op == ExecutionExpressionConjunctionOp::AND) {
		for (auto &child : root.children) {
			if (!child) {
				return false;
			}
			leaves.push_back(*child);
		}
	} else {
		leaves.push_back(root);
	}
	if (leaves.empty() || leaves.size() > SljitCompareSelectPlan::MAX_LEAVES) {
		return false;
	}
	for (auto &leaf : leaves) {
		if (!TryPlanSljitCompareSelectLeaf(leaf.get(), plan)) {
			return false;
		}
	}
	return true;
}

static bool SljitCompareSelectTakesRemainder(const SljitCompareSelectPlan &plan) {
	for (auto &leaf : plan.leaves) {
		if (leaf.left.divisor || leaf.right.divisor) {
			return true;
		}
	}
	return false;
}

//! ARM64 has no cheap integer movemask, so its packed compare + mask reduction loses to a branchless scalar loop for
//! a single comparison, and floating point comparisons have no packed form here at all. An AND of integer comparisons
//! keeps the packed loop. A remainder has no packed form either; the flat loop decides it on every target. Rows an
//! execute selection names have no packed loop, so the scalar loop decides them on every target
static bool SljitCompareSelectDecidesFlatRows(const SljitCompareSelectPlan &plan) {
	return SljitCompareSelectTakesRemainder(plan) ||
	       (GetSljitTargetCapabilities().IsArm64() && (plan.leaves.size() == 1 || plan.FloatLeafCount() > 0));
}

//! The registers the compare select keeps: the AND of a row's comparisons, the execute selection, then each column's
//! data pointer and each integer column's value
struct SljitCompareSelectRegisters {
	sljit_s32 flags = 0;
	sljit_s32 execute_sel = 0;
	vector<sljit_s32> data;
	vector<sljit_s32> values;
};

static bool TryPlanSljitCompareSelectRegisters(SljitKernelFrame &frame, const SljitCompareSelectPlan &plan,
                                               SljitCompareSelectRegisters &registers) {
	registers.flags = frame.AllocateRegister();
	registers.execute_sel = frame.AllocateRegister();
	if (!registers.flags || !registers.execute_sel) {
		return false;
	}
	for (auto &source : plan.sources) {
		registers.data.push_back(frame.AllocateRegister());
		registers.values.push_back(source.is_float ? sljit_s32(0) : frame.AllocateRegister());
		if (!registers.data.back() || (!source.is_float && !registers.values.back())) {
			return false;
		}
	}
	return true;
}

//! Selects rows: each row loads its columns once and decides its comparisons. Without a branch per row it ANDs them
//! into flags, stores its index into the next selection slot and advances the count by the flags; a flat batch whose
//! predicate takes a remainder, whose rows a period of the divisor decides, branches over the store instead, which
//! the predictor learns and which leaves the rejected rows' stores out. A flat batch's rows run eight to an iteration
//! with the column pointers bumped at the group's end; the rows an execute selection names run one at a time, R4
//! holding the row. S3 counts the selected rows, S4 holds the output selection
static void EmitSljitCompareSelect(struct sljit_compiler *compiler, const SljitCompareSelectPlan &plan,
                                   const SljitCompareSelectRegisters &registers, bool execute_selection) {
	const auto branch_per_row = !execute_selection && SljitCompareSelectTakesRemainder(plan);
	const auto first_float_constant = NumericCast<sljit_s32>(plan.FloatSourceCount());
	// each float column's value register, in column order
	vector<sljit_s32> float_values;
	sljit_s32 next_float = 0;
	for (auto &source : plan.sources) {
		float_values.push_back(source.is_float ? SLJIT_FR(next_float++) : 0);
	}
	for (idx_t slot = 0; slot < plan.sources.size(); slot++) {
		sljit_emit_op1(compiler, SLJIT_MOV_P, registers.data[slot], 0, SLJIT_MEM1(SLJIT_S5),
		               SljitPointerArrayOffset(plan.sources[slot].ref_index));
	}
	if (execute_selection) {
		sljit_emit_op1(compiler, SLJIT_MOV_P, registers.execute_sel, 0, SLJIT_MEM1(SLJIT_S0),
		               offsetof(SljitNativeVectorInput, execute_sel));
	}
	sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_S4, 0, SLJIT_MEM1(SLJIT_S0),
	               offsetof(SljitNativeVectorInput, true_sel));
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_S3, 0, SLJIT_IMM, 0);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_S1, 0, SLJIT_IMM, 0);
	{
		sljit_s32 float_constant = first_float_constant;
		for (auto &leaf : plan.leaves) {
			if (leaf.is_float) {
				sljit_emit_fset64(compiler, SLJIT_FR(float_constant++), leaf.float_constant);
			}
		}
	}

	// an operand into a register or an immediate; a remainder lands in target (the reduction uses R0 and R1)
	auto emit_operand = [&](const SljitCompareSelectLeaf &leaf, const SljitCompareSelectOperand &operand,
	                        sljit_s32 target, sljit_s32 &reg, sljit_sw &value) {
		if (operand.source == DConstants::INVALID_INDEX) {
			reg = SLJIT_IMM;
			value = NumericCast<sljit_sw>(operand.constant);
			return;
		}
		reg = registers.values[operand.source];
		value = 0;
		if (operand.divisor) {
			EmitSljitTypedExpressionTreeModulo(compiler, operand.divisor, leaf.integer_kind, reg, target);
			reg = target;
		}
	};
	// the row R4 names under an execute selection, else the flat batch's row lane rows past S1
	auto emit_row = [&](sljit_sw lane) {
		for (idx_t slot = 0; slot < plan.sources.size(); slot++) {
			auto &source = plan.sources[slot];
			const auto memory = execute_selection
			                        ? SljitOperand {SLJIT_MEM2(registers.data[slot], SLJIT_R4), source.Scale()}
			                        : SljitOperand {SLJIT_MEM1(registers.data[slot]), lane * source.Width()};
			if (!source.is_float) {
				sljit_emit_op1(compiler, NativeIntegerLoadOp(source.integer_kind), registers.values[slot], 0,
				               memory.operand, memory.operand_w);
			} else if (source.single_precision) {
				sljit_emit_fop1(compiler, SLJIT_MOV_F32, float_values[slot], 0, memory.operand, memory.operand_w);
				sljit_emit_fop1(compiler, SLJIT_CONV_F64_FROM_F32, float_values[slot], 0, float_values[slot], 0);
			} else {
				sljit_emit_fop1(compiler, SLJIT_MOV_F64, float_values[slot], 0, memory.operand, memory.operand_w);
			}
		}
		sljit_s32 float_constant = first_float_constant;
		vector<sljit_jump *> rejected;
		for (idx_t leaf_idx = 0; leaf_idx < plan.leaves.size(); leaf_idx++) {
			auto &leaf = plan.leaves[leaf_idx];
			const auto condition = leaf.compare_type & ~SLJIT_32;
			if (leaf.is_float) {
				sljit_emit_fop1(compiler, SLJIT_CMP_F64 | SljitCompareConditionSetFlags(condition),
				                float_values[leaf.left.source], 0, SLJIT_FR(float_constant++), 0);
			} else {
				sljit_s32 left, right;
				sljit_sw left_value, right_value;
				emit_operand(leaf, leaf.left, SLJIT_R2, left, left_value);
				emit_operand(leaf, leaf.right, SLJIT_R3, right, right_value);
				sljit_emit_op2u(compiler,
				                SLJIT_SUB | (leaf.compare_type & SLJIT_32) | SljitCompareConditionSetFlags(condition),
				                left, left_value, right, right_value);
			}
			if (branch_per_row) {
				rejected.push_back(sljit_emit_jump(compiler, condition ^ 1));
			} else {
				sljit_emit_op_flags(compiler, leaf_idx == 0 ? SLJIT_MOV : SLJIT_AND, registers.flags, 0, condition);
			}
		}
		auto row_index = execute_selection ? SLJIT_R4 : SLJIT_S1;
		if (lane != 0) {
			sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R4, 0, SLJIT_S1, 0, SLJIT_IMM, lane);
			row_index = SLJIT_R4;
		}
		sljit_emit_op1(compiler, SLJIT_MOV_U32, SLJIT_MEM2(SLJIT_S4, SLJIT_S3), 2, row_index, 0);
		if (branch_per_row) {
			sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_S3, 0, SLJIT_S3, 0, SLJIT_IMM, 1);
			SetSljitJumpLabels(rejected, sljit_emit_label(compiler));
		} else {
			sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_S3, 0, SLJIT_S3, 0, registers.flags, 0);
		}
	};

	if (execute_selection) {
		auto loop = EmitSljitLoopHeadLabel(compiler);
		auto done = sljit_emit_cmp(compiler, SLJIT_GREATER_EQUAL, SLJIT_S1, 0, SLJIT_S2, 0);
		sljit_emit_op1(compiler, SLJIT_MOV_U32, SLJIT_R4, 0, SLJIT_MEM2(registers.execute_sel, SLJIT_S1), 2);
		emit_row(0);
		sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_S1, 0, SLJIT_S1, 0, SLJIT_IMM, 1);
		sljit_set_label(sljit_emit_jump(compiler, SLJIT_JUMP), loop);
		sljit_set_label(done, sljit_emit_label(compiler));
	} else {
		auto advance_sources = [&](sljit_sw rows) {
			sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_S1, 0, SLJIT_S1, 0, SLJIT_IMM, rows);
			for (idx_t slot = 0; slot < plan.sources.size(); slot++) {
				sljit_emit_op2(compiler, SLJIT_ADD, registers.data[slot], 0, registers.data[slot], 0, SLJIT_IMM,
				               rows * plan.sources[slot].Width());
			}
		};
		// Match the optimized native loop shape: independent scalar compares per iteration, one loop branch, and
		// pointer bumps only at the group edge
		static constexpr sljit_sw UNROLL = 8;
		auto unrolled_loop = EmitSljitLoopHeadLabel(compiler);
		sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R0, 0, SLJIT_S1, 0, SLJIT_IMM, UNROLL);
		auto scalar_tail = sljit_emit_cmp(compiler, SLJIT_GREATER, SLJIT_R0, 0, SLJIT_S2, 0);
		for (sljit_sw lane = 0; lane < UNROLL; lane++) {
			emit_row(lane);
		}
		advance_sources(UNROLL);
		sljit_set_label(sljit_emit_jump(compiler, SLJIT_JUMP), unrolled_loop);

		sljit_set_label(scalar_tail, sljit_emit_label(compiler));
		auto tail_loop = EmitSljitLoopHeadLabel(compiler);
		auto done = sljit_emit_cmp(compiler, SLJIT_GREATER_EQUAL, SLJIT_S1, 0, SLJIT_S2, 0);
		emit_row(0);
		advance_sources(1);
		sljit_set_label(sljit_emit_jump(compiler, SLJIT_JUMP), tail_loop);
		sljit_set_label(done, sljit_emit_label(compiler));
	}
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_S0), offsetof(SljitNativeVectorInput, selected_count),
	               SLJIT_S3, 0);
}

//! Where the row loops keep the output selection and the count of rows in it: registers they load from the input and
//! store the count back from, or the input itself
struct SljitSelectOutput {
	sljit_s32 selection_reg = 0;
	sljit_s32 count_reg = 0;

	static SljitOperand SelectionHome() {
		return {SLJIT_MEM1(SLJIT_S0), NumericCast<sljit_sw>(offsetof(SljitNativeVectorInput, true_sel))};
	}
	static SljitOperand CountHome() {
		return {SLJIT_MEM1(SLJIT_S0), NumericCast<sljit_sw>(offsetof(SljitNativeVectorInput, selected_count))};
	}

	void EmitLoad(struct sljit_compiler *compiler) const {
		if (selection_reg) {
			const auto home = SelectionHome();
			sljit_emit_op1(compiler, SLJIT_MOV_P, selection_reg, 0, home.operand, home.operand_w);
		}
		if (count_reg) {
			const auto home = CountHome();
			sljit_emit_op1(compiler, SLJIT_MOV, count_reg, 0, home.operand, home.operand_w);
		}
	}
	void EmitStoreCount(struct sljit_compiler *compiler) const {
		if (count_reg) {
			const auto home = CountHome();
			sljit_emit_op1(compiler, SLJIT_MOV, home.operand, home.operand_w, count_reg, 0);
		}
	}
	//! Appends the row in index_reg where the outcome, 1 or 0, is 1: its index is stored in the next slot, which a
	//! rejected row leaves to the row after it. Clobbers R0 and R1
	void EmitAppend(struct sljit_compiler *compiler, sljit_s32 index_reg, SljitOperand outcome) const {
		const auto selection_home = SelectionHome();
		const auto count_home = CountHome();
		if (!selection_reg) {
			sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, selection_home.operand, selection_home.operand_w);
		}
		if (!count_reg) {
			sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R1, 0, count_home.operand, count_home.operand_w);
		}
		const auto selection = selection_reg ? selection_reg : SLJIT_R0;
		const auto count = count_reg ? count_reg : SLJIT_R1;
		sljit_emit_op1(compiler, SLJIT_MOV_U32, SLJIT_MEM2(selection, count), 2, index_reg, 0);
		sljit_emit_op2(compiler, SLJIT_ADD, count, 0, count, 0, outcome.operand, outcome.operand_w);
		if (!count_reg) {
			sljit_emit_op1(compiler, SLJIT_MOV, count_home.operand, count_home.operand_w, SLJIT_R1, 0);
		}
	}
};

//! The select's packed prefix (SljitTypedExpressionTreePackedPrefixPlan) over a batch whose rows are its sources' rows
//! and hold no NULL in them: no execute selection, and the prefix sources without selections or NULLs of their own
//! (the residual's sources may have both, as a dictionary string does). Each lane group's kept rows are appended to the
//! output selection with no branch that depends on the rows, and the residual then narrows them in place. A batch's
//! first groups sample how the prefix keeps rows: runs of uniform groups take the hybrid loop, whose branches predict
//! them, and the residual row by row; others keep compacting. The rows past the last whole group run the whole
//! predicate
struct SljitSelectPackedPrefix {
	SljitTypedExpressionTreePackedPrefixPlan plan;
	vector<idx_t> prefix_sources;
	//! the output selection, the count of rows in it, and the next row a residual pass tests
	sljit_s32 output_selection = 0;
	sljit_s32 match_count = 0;
	sljit_s32 cursor = 0;
	//! the compaction tables (GetSljitSimdCompactTables): a register, else the stack word `tables`
	SljitOperand compact_tables;
	//! A residual of string matches on one column (SljitStringMatchFormula) reads its outcome per dictionary entry
	//! where the batch brings it (SljitNativeVectorInput::string_matches[pass_slot]): a row's dictionary entry looks
	//! it up in that pass table, through the source's selection
	SljitStringMatchFormula residual;
	idx_t pass_slot = DConstants::INVALID_INDEX;
	sljit_s32 pass_table = 0;
	sljit_s32 dictionary_selection = 0;
	//! stack words: the hybrid loop's mask block, the sample's scratch word, the sampled changes, the next row the
	//! packed loops take, a residual pass's rows [start, end), the compaction tables and the residual's running AND
	sljit_sw mask = 0;
	sljit_sw sample = 0;
	sljit_sw changes = 0;
	sljit_sw next_row = 0;
	sljit_sw start = 0;
	sljit_sw end = 0;
	sljit_sw tables = 0;
	sljit_sw residual_value = 0;
};

static bool TryPlanSljitSelectPackedPrefix(const ExecutionExpressionIR &root, SljitKernelFrame &frame,
                                           sljit_sw &local_size, SljitSelectPackedPrefix &prefix) {
	prefix.plan = TryPlanSljitTypedExpressionTreePackedPrefix(root);
	if (!prefix.plan.supported) {
		return false;
	}
	prefix.output_selection = frame.AllocateRegister();
	prefix.match_count = frame.AllocateRegister();
	prefix.cursor = frame.AllocateRegister();
	if (!prefix.output_selection || !prefix.match_count || !prefix.cursor) {
		prefix.plan = SljitTypedExpressionTreePackedPrefixPlan();
		return false;
	}
	const auto tables_register = frame.AllocateRegister();
	CollectSljitTypedExpressionTreeReferences(*prefix.plan.packed_prefix, prefix.prefix_sources);
	if (TryReadSljitStringMatchFormula(root, prefix.plan.residual_begin, root.children.size(), prefix.residual)) {
		prefix.pass_table = frame.AllocateRegister();
		prefix.dictionary_selection = frame.AllocateRegister();
		if (prefix.pass_table && prefix.dictionary_selection) {
			prefix.pass_slot = CollectSljitTypedExpressionTreeStringMatches({root}).size();
		} else {
			prefix.residual = SljitStringMatchFormula();
		}
	}
	const auto word = NumericCast<sljit_sw>(sizeof(sljit_sw));
	prefix.mask = AlignValue<sljit_sw, 16>(local_size);
	prefix.sample = prefix.mask + 32;
	prefix.changes = prefix.sample + word;
	prefix.next_row = prefix.changes + word;
	prefix.start = prefix.next_row + word;
	prefix.end = prefix.start + word;
	prefix.tables = prefix.end + word;
	prefix.residual_value = prefix.tables + word;
	local_size = prefix.residual_value + word;
	prefix.compact_tables =
	    tables_register ? SljitOperand::Register(tables_register) : SljitOperand::Stack(prefix.tables);
	return true;
}

//! Appends row S1 to the output selection when the residual keeps it. A residual whose children cannot throw, and run
//! on a NULL row's bits where the row may be NULL, counts its outcome without a branch on it; others branch on each
//! child in order
static void EmitSljitSelectPackedPrefixResidualRow(struct sljit_compiler *compiler, const ExecutionExpressionIR &root,
                                                   const SljitSelectPackedPrefix &prefix,
                                                   vector<SljitArithmeticOverflowSite> &overflows,
                                                   const SljitTreeRowAccess &access) {
	if (access.index_mode != SljitTypedExpressionTreeFastIndexMode::FLAT) {
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_S3, 0, SLJIT_S1, 0);
	}
	const auto begin = prefix.plan.residual_begin;
	vector<reference<const ExecutionExpressionIR>> residual;
	bool accepts_without_branch = access.nullable;
	bool counts_outcome = !access.nullable;
	for (idx_t child_idx = begin; child_idx < root.children.size(); child_idx++) {
		auto &child = *root.children[child_idx];
		residual.push_back(child);
		accepts_without_branch = accepts_without_branch && SljitTypedExpressionTreeAcceptsWithoutBranch(child);
		counts_outcome = counts_outcome && (child_idx == begin || SljitExpressionIRCannotThrow(child));
	}
	auto append_outcome = [&]() {
		sljit_emit_op1(compiler, SLJIT_MOV_U32, SLJIT_MEM2(prefix.output_selection, prefix.match_count), 2, SLJIT_S1,
		               0);
		sljit_emit_op2(compiler, SLJIT_ADD, prefix.match_count, 0, prefix.match_count, 0, SLJIT_R2, 0);
	};
	if (accepts_without_branch) {
		idx_t spill_index = 0;
		EmitSljitTypedExpressionTreeAcceptReg(compiler, residual, spill_index, overflows, access);
		append_outcome();
		return;
	}
	if (counts_outcome) {
		vector<sljit_jump *> null_exits;
		for (idx_t child_idx = 0; child_idx < residual.size();) {
			const bool first = child_idx == 0;
			auto &child = residual[child_idx++].get();
			if (child_idx < residual.size() && SljitTypedExpressionTreeIsStringRange(child, residual[child_idx])) {
				EmitSljitTypedExpressionTreeStringRangeReg(compiler, child, residual[child_idx++], access.index_mode,
				                                           access.hoists);
			} else {
				idx_t spill_index = 0;
				EmitSljitTypedExpressionTreeValueReg(compiler, child, spill_index, overflows, access, null_exits);
			}
			if (!first) {
				sljit_emit_op2(compiler, SLJIT_AND, SLJIT_R2, 0, SLJIT_R2, 0, SLJIT_MEM1(SLJIT_SP),
				               prefix.residual_value);
			}
			if (child_idx < residual.size()) {
				sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_SP), prefix.residual_value, SLJIT_R2, 0);
			}
		}
		append_outcome();
		// a NULL outcome keeps no row
		SetSljitJumpLabels(null_exits, sljit_emit_label(compiler));
		return;
	}
	vector<sljit_jump *> rejected;
	for (auto &child : residual) {
		idx_t spill_index = 0;
		auto child_rejected =
		    EmitSljitTypedExpressionTreeJumps(compiler, child.get(), false, spill_index, overflows, access);
		rejected.insert(rejected.end(), child_rejected.begin(), child_rejected.end());
	}
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R2, 0, SLJIT_IMM, 1);
	append_outcome();
	SetSljitJumpLabels(rejected, sljit_emit_label(compiler));
}

//! Narrows the output selection's rows [start, match_count) in place, in order, to those the residual keeps; S1 is
//! kept
static void EmitSljitSelectPackedPrefixResidualPass(struct sljit_compiler *compiler, const ExecutionExpressionIR &root,
                                                    const SljitSelectPackedPrefix &prefix,
                                                    vector<SljitArithmeticOverflowSite> &overflows,
                                                    const SljitTreeRowAccess &access) {
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_SP), prefix.next_row, SLJIT_S1, 0);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_SP), prefix.end, prefix.match_count, 0);
	sljit_emit_op1(compiler, SLJIT_MOV, prefix.cursor, 0, SLJIT_MEM1(SLJIT_SP), prefix.start);
	sljit_emit_op1(compiler, SLJIT_MOV, prefix.match_count, 0, prefix.cursor, 0);
	auto no_rows = sljit_emit_cmp(compiler, SLJIT_GREATER_EQUAL, prefix.cursor, 0, SLJIT_MEM1(SLJIT_SP), prefix.end);
	auto loop = EmitSljitLoopHeadLabel(compiler);
	sljit_emit_op1(compiler, SLJIT_MOV_U32, SLJIT_S1, 0, SLJIT_MEM2(prefix.output_selection, prefix.cursor), 2);
	EmitSljitSelectPackedPrefixResidualRow(compiler, root, prefix, overflows, access);
	sljit_emit_op2(compiler, SLJIT_ADD, prefix.cursor, 0, prefix.cursor, 0, SLJIT_IMM, 1);
	sljit_set_label(sljit_emit_cmp(compiler, SLJIT_LESS, prefix.cursor, 0, SLJIT_MEM1(SLJIT_SP), prefix.end), loop);
	sljit_set_label(no_rows, sljit_emit_label(compiler));
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_S1, 0, SLJIT_MEM1(SLJIT_SP), prefix.next_row);
}

//! Appends row S1 to the output selection when its dictionary entry passes: no compare and no branch
static void EmitSljitSelectDictionaryResidualRow(struct sljit_compiler *compiler,
                                                 const SljitSelectPackedPrefix &prefix) {
	sljit_emit_op1(compiler, SLJIT_MOV_U32, SLJIT_R0, 0, SLJIT_MEM2(prefix.dictionary_selection, SLJIT_S1), 2);
	sljit_emit_op1(compiler, SLJIT_MOV_U8, SLJIT_R1, 0, SLJIT_MEM2(prefix.pass_table, SLJIT_R0), 0);
	sljit_emit_op1(compiler, SLJIT_MOV_U32, SLJIT_MEM2(prefix.output_selection, prefix.match_count), 2, SLJIT_S1, 0);
	sljit_emit_op2(compiler, SLJIT_ADD, prefix.match_count, 0, prefix.match_count, 0, SLJIT_R1, 0);
}

//! Narrows the output selection's rows [start, match_count) in place, in order, to those whose dictionary entry
//! passes, with no branch that depends on the rows
static void EmitSljitSelectDictionaryResidualPass(struct sljit_compiler *compiler,
                                                  const SljitSelectPackedPrefix &prefix) {
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R2, 0, prefix.match_count, 0);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R4, 0, SLJIT_MEM1(SLJIT_SP), prefix.start);
	sljit_emit_op1(compiler, SLJIT_MOV, prefix.match_count, 0, SLJIT_R4, 0);
	auto no_rows = sljit_emit_cmp(compiler, SLJIT_GREATER_EQUAL, SLJIT_R4, 0, SLJIT_R2, 0);
	auto loop = EmitSljitLoopHeadLabel(compiler);
	sljit_emit_op1(compiler, SLJIT_MOV_U32, SLJIT_R0, 0, SLJIT_MEM2(prefix.output_selection, SLJIT_R4), 2);
	sljit_emit_op1(compiler, SLJIT_MOV_U32, SLJIT_R1, 0, SLJIT_MEM2(prefix.dictionary_selection, SLJIT_R0), 2);
	sljit_emit_op1(compiler, SLJIT_MOV_U8, SLJIT_R1, 0, SLJIT_MEM2(prefix.pass_table, SLJIT_R1), 0);
	sljit_emit_op1(compiler, SLJIT_MOV_U32, SLJIT_MEM2(prefix.output_selection, prefix.match_count), 2, SLJIT_R0, 0);
	sljit_emit_op2(compiler, SLJIT_ADD, prefix.match_count, 0, prefix.match_count, 0, SLJIT_R1, 0);
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R4, 0, SLJIT_R4, 0, SLJIT_IMM, 1);
	sljit_set_label(sljit_emit_cmp(compiler, SLJIT_LESS, SLJIT_R4, 0, SLJIT_R2, 0), loop);
	sljit_set_label(no_rows, sljit_emit_label(compiler));
}

//! The packed prefix and its residual over a batch of the shape, from S1 = 0; a batch the prefix cannot run jumps to
//! the returned jumps with S1 = 0 and nothing selected. Leaves the matches counted in selected_count and S1 at the
//! first row the packed loops did not take
static vector<sljit_jump *> EmitSljitSelectPackedPrefix(struct sljit_compiler *compiler,
                                                        const ExecutionExpressionIR &root,
                                                        const SljitSelectPackedPrefix &prefix, SljitRowShape shape,
                                                        vector<SljitArithmeticOverflowSite> &overflows,
                                                        const SljitTreeRowAccess &access) {
	const auto &plan = prefix.plan;
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_S1, 0, SLJIT_IMM, 0);
	vector<sljit_jump *> row_by_row;
	row_by_row.push_back(
	    sljit_emit_cmp(compiler, SLJIT_LESS, SLJIT_S2, 0, SLJIT_IMM, NumericCast<sljit_sw>(4 * plan.simd.lanes)));
	sljit_emit_op1(compiler, SLJIT_MOV_P, prefix.output_selection, 0, SLJIT_MEM1(SLJIT_S0),
	               offsetof(SljitNativeVectorInput, true_sel));
	row_by_row.push_back(sljit_emit_cmp(compiler, SLJIT_EQUAL, prefix.output_selection, 0, SLJIT_IMM, 0));
	if (shape == SljitRowShape::SELECTED_VALID || shape == SljitRowShape::SELECTED_NULLABLE) {
		sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
		               offsetof(SljitNativeVectorInput, execute_sel));
		row_by_row.push_back(sljit_emit_cmp(compiler, SLJIT_NOT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0));
		auto no_selections = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_S4, 0, SLJIT_IMM, 0);
		for (auto source_index : prefix.prefix_sources) {
			sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S4),
			               SljitPointerArrayOffset(source_index));
			row_by_row.push_back(sljit_emit_cmp(compiler, SLJIT_NOT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0));
		}
		sljit_set_label(no_selections, sljit_emit_label(compiler));
	}
	if (access.nullable) {
		for (auto source_index : prefix.prefix_sources) {
			EmitLoadSljitNativeSourceValidity(compiler, source_index, SLJIT_R0);
			row_by_row.push_back(sljit_emit_cmp(compiler, SLJIT_NOT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0));
		}
	}
	sljit_emit_op1(compiler, SLJIT_MOV_P, prefix.compact_tables.operand, prefix.compact_tables.operand_w, SLJIT_IMM,
	               reinterpret_cast<sljit_sw>(&GetSljitSimdCompactTables()));
	auto emit_compaction = [&](sljit_sw sample_end_offset) {
		EmitSljitTypedExpressionTreeSimdCompactLoop(compiler, SljitLoopKernel::SELECT, *plan.packed_prefix, plan.simd,
		                                            prefix.output_selection, prefix.match_count, prefix.compact_tables,
		                                            sample_end_offset);
	};
	auto emit_passes = [&](bool dictionary) {
		auto emit_residual_row = [&]() {
			if (dictionary) {
				EmitSljitSelectDictionaryResidualRow(compiler, prefix);
			} else {
				EmitSljitSelectPackedPrefixResidualRow(compiler, root, prefix, overflows, access);
			}
		};
		auto emit_residual_pass = [&]() {
			if (dictionary) {
				EmitSljitSelectDictionaryResidualPass(compiler, prefix);
			} else {
				EmitSljitSelectPackedPrefixResidualPass(compiler, root, prefix, overflows, access);
			}
		};
		sljit_emit_op1(compiler, SLJIT_MOV, prefix.match_count, 0, SLJIT_IMM, 0);
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_SP), prefix.start, SLJIT_IMM, 0);
		emit_compaction(prefix.sample);
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_SP), prefix.changes, SLJIT_R4, 0);
		emit_residual_pass();
		auto random_rows = sljit_emit_cmp(compiler, SLJIT_GREATER, SLJIT_MEM1(SLJIT_SP), prefix.changes, SLJIT_IMM,
		                                  SLJIT_SIMD_COMPACT_CLUSTERED_CHANGES);
		EmitSljitTypedExpressionTreeSimdHybridFilterLoop(compiler, SljitLoopKernel::SELECT, *plan.packed_prefix,
		                                                 plan.simd, prefix.mask, emit_residual_row);
		auto clustered_done = sljit_emit_jump(compiler, SLJIT_JUMP);
		sljit_set_label(random_rows, sljit_emit_label(compiler));
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_SP), prefix.start, prefix.match_count, 0);
		emit_compaction(-1);
		emit_residual_pass();
		sljit_set_label(clustered_done, sljit_emit_label(compiler));
	};
	if (prefix.pass_slot != DConstants::INVALID_INDEX &&
	    (shape == SljitRowShape::SELECTED_VALID || shape == SljitRowShape::SELECTED_NULLABLE)) {
		// a batch with the residual's pass table whose source reads it through a selection looks rows up
		vector<sljit_jump *> compare_rows;
		sljit_emit_op1(compiler, SLJIT_MOV_P, prefix.pass_table, 0, SLJIT_MEM1(SLJIT_S0),
		               offsetof(SljitNativeVectorInput, string_matches));
		compare_rows.push_back(sljit_emit_cmp(compiler, SLJIT_EQUAL, prefix.pass_table, 0, SLJIT_IMM, 0));
		sljit_emit_op1(compiler, SLJIT_MOV_P, prefix.pass_table, 0, SLJIT_MEM1(prefix.pass_table),
		               SljitPointerArrayOffset(prefix.pass_slot));
		compare_rows.push_back(sljit_emit_cmp(compiler, SLJIT_EQUAL, prefix.pass_table, 0, SLJIT_IMM, 0));
		compare_rows.push_back(sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_S4, 0, SLJIT_IMM, 0));
		sljit_emit_op1(compiler, SLJIT_MOV_P, prefix.dictionary_selection, 0, SLJIT_MEM1(SLJIT_S4),
		               SljitPointerArrayOffset(prefix.residual.source_index));
		compare_rows.push_back(sljit_emit_cmp(compiler, SLJIT_EQUAL, prefix.dictionary_selection, 0, SLJIT_IMM, 0));
		emit_passes(true);
		auto looked_up = sljit_emit_jump(compiler, SLJIT_JUMP);
		SetSljitJumpLabels(compare_rows, sljit_emit_label(compiler));
		emit_passes(false);
		sljit_set_label(looked_up, sljit_emit_label(compiler));
	} else {
		emit_passes(false);
	}
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_S0), offsetof(SljitNativeVectorInput, selected_count),
	               prefix.match_count, 0);
	return row_by_row;
}

//! How the select decides a batch's rows beyond its row loops: an AND of comparisons decides rows without a branch
//! (those an execute selection names on every target, and a flat batch's where no packed loop beats it); a tree that
//! packs whole runs a packed loop over a flat batch without NULLs; an AND whose leading children pack runs them as a
//! packed prefix
struct SljitTreeSelectStrategy {
	SljitCompareSelectPlan compare_plan;
	SljitCompareSelectRegisters compare_registers;
	bool compare = false;
	bool flat_compare = false;
	SljitTypedExpressionTreeSimdPlan simd_plan;
	SljitSelectPackedPrefix prefix;
};

static SljitTreeSelectStrategy PlanSljitTreeSelectStrategy(const ExecutionExpressionIR &root, bool fast_path_supported,
                                                           SljitKernelFrame &frame, sljit_sw &local_size) {
	SljitTreeSelectStrategy result;
	if (!fast_path_supported) {
		return result;
	}
	result.compare = TryPlanSljitCompareSelect(root, result.compare_plan) &&
	                 TryPlanSljitCompareSelectRegisters(frame, result.compare_plan, result.compare_registers);
	result.flat_compare = result.compare && SljitCompareSelectDecidesFlatRows(result.compare_plan);
	if (result.flat_compare) {
		return result;
	}
	result.simd_plan = TryPlanSljitTypedExpressionTreeSimd(root);
	if (!result.simd_plan.supported && GetSljitNativeVectorRegisterLayout().HasOptionalInvariant()) {
		TryPlanSljitSelectPackedPrefix(root, frame, local_size, result.prefix);
	}
	return result;
}

SljitTypedExpressionTreeSelectFacts GetSljitTypedExpressionTreeSelectFacts(const ExecutionExpressionIR &root) {
	SljitTypedExpressionTreeSelectFacts result;
	const auto tree_plan = BuildSljitTypedExpressionTreePlan(root);
	if (!tree_plan.supported) {
		return result;
	}
	SljitKernelFrame frame(5, GetSljitNativeVectorRegisterLayout().saved_register_count);
	sljit_sw local_size = 0;
	auto strategy = PlanSljitTreeSelectStrategy(root, tree_plan.fast_path.fast_path_supported, frame, local_size);
	result.packed_prefix = strategy.prefix.plan.supported;
	if (strategy.prefix.pass_slot != DConstants::INVALID_INDEX) {
		result.residual = std::move(strategy.prefix.residual);
	}
	return result;
}

unique_ptr<ExecutionRegionCodeHandle> BuildSljitNativeTypedExpressionTreeSelect(const ExecutionExpressionIR &root,
                                                                                SljitNativeVectorFunction &function,
                                                                                string &error,
                                                                                bool emit_flat_nullable_fast_path) {
	const auto tree_plan = BuildSljitTypedExpressionTreePlan(root);
	if (!tree_plan.supported || tree_plan.result.value_class != SljitTypedValueClass::BOOLEAN) {
		error = "SLJIT typed expression-tree select codegen only supports BOOLEAN typed expression-tree predicates";
		return nullptr;
	}

	auto compiler = sljit_create_compiler(nullptr);
	if (!compiler) {
		error = "failed to create SLJIT compiler";
		return nullptr;
	}

	const auto &fast_path = tree_plan.fast_path;
	auto local_size = SljitTypedExpressionTreeSpillSize(tree_plan.node_count);

	// string matches read their dictionary's results where the batch brings them
	vector<SljitTypedExpressionTreeLoopHoist> hoists;
	AppendSljitTypedExpressionTreeConstantHoists({root}, hoists, local_size);
	AppendSljitTypedExpressionTreeStringMatchHoists({root}, hoists, local_size);
	SljitKernelFrame frame(5, GetSljitNativeVectorRegisterLayout().saved_register_count);
	auto strategy = PlanSljitTreeSelectStrategy(root, fast_path.fast_path_supported, frame, local_size);
	const auto &compare_plan = strategy.compare_plan;
	const auto &compare_registers = strategy.compare_registers;
	const auto compare = strategy.compare;
	const auto flat_compare = strategy.flat_compare;
	const auto &simd_plan = strategy.simd_plan;
	const auto &prefix = strategy.prefix;
	SljitSelectOutput output;
	output.count_reg = frame.AllocateRegister();
	output.selection_reg = frame.AllocateRegister();
	sljit_sw simd_mask_offset = 0;
	sljit_s32 simd_scratches = 5;
	if (prefix.plan.supported) {
		const auto &prefix_simd = prefix.plan.simd;
		const auto vector_regs =
		    SljitTypedExpressionTreeSimdMaskRegisterCount(prefix_simd) + SLJIT_SIMD_COMPACT_VECTOR_REGISTERS;
		simd_scratches = 5 | SLJIT_ENTER_VECTOR(NumericCast<sljit_s32>(vector_regs));
	}
	if (simd_plan.supported) {
		simd_mask_offset = (local_size + 15) & ~sljit_sw(15);
		local_size = simd_mask_offset + 16;
		// Vector registers used: constants + all-ones + lane bits + validity nibble
		// + peak live temporaries.
		auto vector_regs = SljitTypedExpressionTreeSimdMaskRegisterCount(simd_plan) +
		                   (simd_plan.nullable_capable ? idx_t(2) : idx_t(0)) +
		                   SLJIT_SIMD_UNIFORM_BLOCK_VECTOR_REGISTERS;
		// ARM64 selection keeps one horizontal-mask reduction destination live
		// alongside the predicate temporaries.
		if (GetSljitTargetCapabilities().IsArm64()) {
			vector_regs++;
		}
		simd_scratches = 5 | SLJIT_ENTER_VECTOR(NumericCast<sljit_s32>(vector_regs));
	}
	// a row whose predicate cannot throw is appended by its outcome where the sample says a branch would mispredict
	const bool guards_rows = fast_path.fast_path_supported && root.kind != ExecutionExpressionIRKind::CONSTANT &&
	                         SljitTypedExpressionTreeFastPathSupported(root) && SljitExpressionIRCannotThrow(root);
	const auto guard_probe_offset = local_size;
	if (guards_rows) {
		local_size += NumericCast<sljit_sw>(4 * sizeof(sljit_sw));
	}
	// the row's float values and the float constants
	const auto float_registers = compare ? compare_plan.FloatSourceCount() + compare_plan.FloatLeafCount() : 0;
	simd_scratches = (simd_scratches & ~sljit_s32(0xff)) | frame.ScratchCount();
	simd_scratches |= NumericCast<sljit_s32>(float_registers) << 8;
	sljit_emit_enter(compiler, 0, SLJIT_ARGS1V(P), SljitTypedExpressionTreeEnterScratches(simd_scratches),
	                 frame.SavedCount(), local_size);
	EmitInitSljitNativeExpressionVectorLoop(compiler);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_S0), offsetof(SljitNativeVectorInput, selected_count),
	               SLJIT_IMM, 0);
	EmitSljitTypedExpressionTreeConstantHoists(compiler, hoists);

	vector<SljitArithmeticOverflowSite> overflows;
	SljitRowShapeLoops loops(compiler, overflows, SljitLoopKernel::SELECT);
	loops.predicate = &root;
	loops.flat_nullable_shape = emit_flat_nullable_fast_path;
	loops.logical_shape = true;
	loops.hoists = hoists.empty() ? nullptr : &hoists;
	// a row loop from S1 on, whose rows append to the output
	auto run_rows = [&](const std::function<vector<sljit_jump *>()> &emit_rows) {
		output.EmitLoad(compiler);
		SetSljitJumpLabels(emit_rows(), sljit_emit_label(compiler));
		output.EmitStoreCount(compiler);
		return vector<sljit_jump *> {sljit_emit_jump(compiler, SLJIT_JUMP)};
	};
	loops.emit_shape = [&](SljitRowShape shape, vector<sljit_jump *> &exits) {
		if (prefix.plan.supported &&
		    (shape == SljitRowShape::FLAT_VALID || shape == SljitRowShape::FLAT_NULLABLE ||
		     shape == SljitRowShape::SELECTED_VALID || shape == SljitRowShape::SELECTED_NULLABLE)) {
			auto row_by_row =
			    EmitSljitSelectPackedPrefix(compiler, root, prefix, shape, overflows, loops.Access(shape));
			SetSljitJumpLabels(row_by_row, sljit_emit_label(compiler));
			exits = run_rows([&]() { return loops.EmitShapeLoop(shape); });
			return true;
		}
		if (shape == SljitRowShape::FLAT_VALID ? flat_compare : compare && shape == SljitRowShape::LOGICAL_VALID) {
			// a flat batch, or the rows an execute selection names, over sources without NULLs or selections of
			// their own
			EmitSljitCompareSelect(compiler, compare_plan, compare_registers, shape == SljitRowShape::LOGICAL_VALID);
			exits.push_back(sljit_emit_jump(compiler, SLJIT_JUMP));
			return true;
		}
		if (shape != SljitRowShape::FLAT_VALID) {
			sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_S1, 0, SLJIT_IMM, 0);
		}
		if (shape == SljitRowShape::FLAT_NULLABLE && simd_plan.supported && simd_plan.nullable_capable) {
			// the packed loop ANDs a lane-expanded validity mask in: an AND of comparisons rejects a row with a NULL
			EmitSljitTypedExpressionTreeSimdSelectLoop(compiler, SljitLoopKernel::SELECT, root, simd_plan,
			                                           simd_mask_offset, &simd_plan.source_refs);
			exits = run_rows([&]() { return loops.EmitSourcesCheckedLoop(simd_plan.source_refs); });
			return true;
		}
		if (shape == SljitRowShape::FLAT_VALID && simd_plan.supported) {
			// full lane groups packed, S1 left at the first row of the scalar remainder
			EmitSljitTypedExpressionTreeSimdSelectLoop(compiler, SljitLoopKernel::SELECT, root, simd_plan,
			                                           simd_mask_offset);
		}
		exits = run_rows([&]() { return loops.EmitShapeLoop(shape); });
		return true;
	};
	auto row_index = [](SljitRowShape shape) {
		return shape == SljitRowShape::FLAT_VALID || shape == SljitRowShape::FLAT_NULLABLE ? SLJIT_S1 : SLJIT_S3;
	};
	loops.emit_row = [&](SljitRowShape shape, const SljitTreeRowAccess &) {
		output.EmitAppend(compiler, row_index(shape), SljitOperand::Immediate(1));
	};
	if (guards_rows) {
		loops.emit_guarded_row = [&](SljitRowShape shape, const SljitTreeRowAccess &) {
			output.EmitAppend(compiler, row_index(shape), SljitOperand::Register(SLJIT_R2));
		};
		loops.guards_valid_rows = true;
		loops.guards_nullable_rows = SljitTypedExpressionTreeAcceptsWithoutBranch(root);
		loops.guard_probe_offset = guard_probe_offset;
		loops.guard_rare_shift = 4;
	}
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
