#include "sljit_row_shape_loops.hpp"

#include "sljit_codegen_util.hpp"

#include "sljitLir.h"

namespace duckdb {

void EmitSljitAppendKeptRows(struct sljit_compiler *compiler, sljit_s32 cursor, sljit_sw end_offset,
                             const std::function<void()> &emit_outcome) {
	auto emit_row = [&]() {
		emit_outcome();
		sljit_emit_op1(compiler, SLJIT_MOV32, SLJIT_MEM1(cursor), 0, SLJIT_S1, 0);
		sljit_emit_op2(compiler, SLJIT_SHL, SLJIT_R2, 0, SLJIT_R2, 0, SLJIT_IMM, 2);
		sljit_emit_op2(compiler, SLJIT_ADD, cursor, 0, cursor, 0, SLJIT_R2, 0);
	};
	// four rows an iteration: the end slot holds the last position a whole iteration starts at, plus one
	static constexpr sljit_sw UNROLL = 4;
	sljit_emit_op2(compiler, SLJIT_SUB, SLJIT_R0, 0, SLJIT_S2, 0, SLJIT_IMM, UNROLL - 1);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_SP), end_offset, SLJIT_R0, 0);
	auto no_whole_iteration = sljit_emit_cmp(compiler, SLJIT_SIG_GREATER_EQUAL, SLJIT_S1, 0, SLJIT_R0, 0);
	auto unrolled_loop = EmitSljitLoopHeadLabel(compiler);
	for (sljit_sw row = 0; row < UNROLL; row++) {
		emit_row();
		sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_S1, 0, SLJIT_S1, 0, SLJIT_IMM, 1);
	}
	sljit_set_label(sljit_emit_cmp(compiler, SLJIT_SIG_LESS, SLJIT_S1, 0, SLJIT_MEM1(SLJIT_SP), end_offset),
	                unrolled_loop);
	sljit_set_label(no_whole_iteration, sljit_emit_label(compiler));
	vector<sljit_jump *> done;
	auto loop = EmitSljitRowLoopHead(compiler, done);
	emit_row();
	sljit_set_label(EmitSljitRowLoopLatchExit(compiler, loop, done), sljit_emit_label(compiler));
}

sljit_jump *EmitSljitWalkKeptRows(struct sljit_compiler *compiler, sljit_s32 cursor, sljit_sw selection_offset,
                                  sljit_sw end_offset, const std::function<void()> &emit_mark,
                                  const std::function<void()> &emit_row) {
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_SP), end_offset, cursor, 0);
	sljit_get_local_base(compiler, cursor, 0, selection_offset);
	auto no_rows = sljit_emit_cmp(compiler, SLJIT_GREATER_EQUAL, cursor, 0, SLJIT_MEM1(SLJIT_SP), end_offset);
	emit_mark();
	auto loop = EmitSljitLoopHeadLabel(compiler);
	sljit_emit_op1(compiler, SLJIT_MOV_U32, SLJIT_S1, 0, SLJIT_MEM1(cursor), 0);
	emit_row();
	sljit_emit_op2(compiler, SLJIT_ADD, cursor, 0, cursor, 0, SLJIT_IMM, sizeof(sel_t));
	sljit_set_label(sljit_emit_cmp(compiler, SLJIT_LESS, cursor, 0, SLJIT_MEM1(SLJIT_SP), end_offset), loop);
	sljit_set_label(no_rows, sljit_emit_label(compiler));
	return sljit_emit_jump(compiler, SLJIT_JUMP);
}

SljitTreeRowAccess SljitRowShapeAccess(SljitRowShape shape, const vector<SljitTypedExpressionTreeLoopHoist> *hoists) {
	SljitTreeRowAccess row;
	row.hoists = hoists;
	switch (shape) {
	case SljitRowShape::FLAT_VALID:
		break;
	case SljitRowShape::FLAT_NULLABLE:
		row.nullable = true;
		break;
	case SljitRowShape::LOGICAL_VALID:
		row.index_mode = SljitTypedExpressionTreeFastIndexMode::LOGICAL;
		break;
	case SljitRowShape::LOGICAL_NULLABLE:
		row.index_mode = SljitTypedExpressionTreeFastIndexMode::LOGICAL;
		row.nullable = true;
		break;
	case SljitRowShape::SELECTED_VALID:
		row.index_mode = SljitTypedExpressionTreeFastIndexMode::SELECTED;
		break;
	case SljitRowShape::SELECTED_NULLABLE:
		row.index_mode = SljitTypedExpressionTreeFastIndexMode::SELECTED;
		row.nullable = true;
		break;
	}
	return row;
}

vector<sljit_jump *> SljitRowShapeLoops::EmitPredicateJumps(bool when, idx_t &spill_index,
                                                            const SljitTreeRowAccess &row) {
	if (folding) {
		return EmitSljitTypedExpressionTreeFoldedJumps(compiler, *predicate, when, spill_index, overflows, row);
	}
	return EmitSljitTypedExpressionTreeJumps(compiler, *predicate, when, spill_index, overflows, row);
}

vector<sljit_jump *> SljitRowShapeLoops::EmitRejectJumps(const SljitTreeRowAccess &row) {
	if (!predicate) {
		return {};
	}
	idx_t spill_index = 0;
	return EmitPredicateJumps(false, spill_index, row);
}

bool SljitRowShapeLoops::CanGuard(const SljitTreeRowAccess &row) const {
	return row.nullable ? guards_nullable_rows : guards_valid_rows;
}

bool SljitRowShapeLoops::GuardsRow(const SljitTreeRowAccess &row) const {
	return guarding && CanGuard(row);
}

void SljitRowShapeLoops::EmitOutcomeReg(const ExecutionExpressionIR &tree, const SljitTreeRowAccess &row) {
	idx_t spill_index = 0;
	if (row.nullable) {
		EmitSljitTypedExpressionTreeAcceptReg(compiler, {tree}, spill_index, overflows, row);
		return;
	}
	vector<sljit_jump *> null_exits;
	EmitSljitTypedExpressionTreeValueReg(compiler, tree, spill_index, overflows, row, null_exits);
	D_ASSERT(null_exits.empty());
}

vector<sljit_jump *> SljitRowShapeLoops::EmitPredicatedRow(SljitRowShape shape, const SljitTreeRowAccess &row) {
	if (sampling) {
		if (SamplesFirstConjunct(shape)) {
			EmitOutcomeReg(*predicate->children[0], row);
			const auto first_kept_offset = guard_probe_offset + NumericCast<sljit_sw>(3 * sizeof(sljit_sw));
			sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_MEM1(SLJIT_SP), first_kept_offset, SLJIT_MEM1(SLJIT_SP),
			               first_kept_offset, SLJIT_R2, 0);
		}
		// short-circuited: a sample of rows the predicate's first terms reject costs little more than those terms
		auto rejected = EmitRejectJumps(row);
		sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_MEM1(SLJIT_SP), guard_probe_offset, SLJIT_MEM1(SLJIT_SP),
		               guard_probe_offset, SLJIT_IMM, 1);
		if (SamplesNulls(shape)) {
			for (idx_t source_idx = 0; source_idx < guarded_null_sources.size(); source_idx++) {
				EmitSljitTypedExpressionTreeFastSourceValidBit(compiler, guarded_null_sources[source_idx],
				                                               row.index_mode, row.hoists);
				const auto valid_offset = SampledValidOffset(source_idx);
				sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_MEM1(SLJIT_SP), valid_offset, SLJIT_MEM1(SLJIT_SP),
				               valid_offset, SLJIT_R2, 0);
			}
		}
		for (idx_t condition_idx = 0; condition_idx < guarded_conditions.size(); condition_idx++) {
			EmitOutcomeReg(guarded_conditions[condition_idx], row);
			const auto true_offset = SampledConditionOffset(condition_idx);
			sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_MEM1(SLJIT_SP), true_offset, SLJIT_MEM1(SLJIT_SP), true_offset,
			               SLJIT_R2, 0);
		}
		return rejected;
	}
	if (!GuardsRow(row)) {
		auto rejected = EmitRejectJumps(row);
		emit_row(shape, row);
		return rejected;
	}
	if (predicate) {
		EmitOutcomeReg(*predicate, row);
	} else {
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R2, 0, SLJIT_IMM, 1);
	}
	emit_guarded_row(shape, row);
	return {};
}

void SljitRowShapeLoops::EmitRow(SljitRowShape shape, const SljitTreeRowAccess &row,
                                 const std::function<void()> &row_start_override) {
	if (row_start_override) {
		row_start_override();
	} else if (row_start) {
		row_start(shape);
	}
	auto rejected = EmitPredicatedRow(shape, row);
	if (!rejected.empty()) {
		SetSljitJumpLabels(rejected, sljit_emit_label(compiler));
	}
}

void SljitRowShapeLoops::EmitLoopMark(uint8_t version) {
	if (!sampling) {
		EmitSljitLoopMark(compiler, {kernel, version});
	}
}

void SljitRowShapeLoops::EmitShapeLoopMark(SljitRowShape shape) {
	const auto mode = guarding  ? SljitRowLoopMode::GUARDED
	                  : folding ? SljitRowLoopMode::FOLDED
	                            : SljitRowLoopMode::BRANCHING;
	EmitLoopMark(SljitRowLoopVersion(static_cast<idx_t>(shape), mode));
}

//! A row the predicate rejects takes only the back-edge; a row it keeps jumps to the row and a back-edge of its own
vector<sljit_jump *> SljitRowShapeLoops::EmitFlatValidLoop(const std::function<void()> &row_start_override) {
	const auto row = Access(SljitRowShape::FLAT_VALID);
	if (!predicate || sampling || GuardsRow(row)) {
		return EmitSljitRowLoop(
		    compiler, [&]() { EmitRow(SljitRowShape::FLAT_VALID, row, row_start_override); },
		    [&]() { EmitShapeLoopMark(SljitRowShape::FLAT_VALID); });
	}
	vector<sljit_jump *> exits {sljit_emit_cmp(compiler, SLJIT_GREATER_EQUAL, SLJIT_S1, 0, SLJIT_S2, 0)};
	EmitShapeLoopMark(SljitRowShape::FLAT_VALID);
	auto loop = EmitSljitLoopHeadLabel(compiler);
	if (row_start_override) {
		row_start_override();
	} else if (row_start) {
		row_start(SljitRowShape::FLAT_VALID);
	}
	idx_t spill_index = 0;
	auto kept = EmitPredicateJumps(true, spill_index, row);
	exits.push_back(EmitSljitNativeVectorLatch(compiler, loop));
	SetSljitJumpLabels(kept, sljit_emit_label(compiler));
	emit_row(SljitRowShape::FLAT_VALID, row);
	exits.push_back(EmitSljitNativeVectorLatch(compiler, loop));
	return exits;
}

//! A predicate whose NULLs decide FALSE through AND and OR alone tests its raw values first: a row it rejects on the
//! leftover values of its NULLs is rejected rightly and falls straight to the back-edge, and only a row it accepts is
//! evaluated with its NULLs
vector<sljit_jump *> SljitRowShapeLoops::EmitFlatNullAwareLoop(const std::function<void()> &row_start_override) {
	const auto row = Access(SljitRowShape::FLAT_NULLABLE);
	if (!predicate || sampling || GuardsRow(row)) {
		return EmitSljitRowLoop(
		    compiler, [&]() { EmitRow(SljitRowShape::FLAT_NULLABLE, row, row_start_override); },
		    [&]() { EmitShapeLoopMark(SljitRowShape::FLAT_NULLABLE); });
	}
	vector<sljit_jump *> exits {sljit_emit_cmp(compiler, SLJIT_GREATER_EQUAL, SLJIT_S1, 0, SLJIT_S2, 0)};
	EmitShapeLoopMark(SljitRowShape::FLAT_NULLABLE);
	auto loop = EmitSljitLoopHeadLabel(compiler);
	if (row_start_override) {
		row_start_override();
	} else if (row_start) {
		row_start(SljitRowShape::FLAT_NULLABLE);
	}
	// The raw values reject most rows without a look at their validity. An OR that folds keeps nearly every row: its
	// first child varies, and the outcome does not
	const bool raw_values_first = SljitTypedExpressionTreeAcceptsWithoutBranch(*predicate) &&
	                              SljitTypedExpressionTreeEvaluatesAnyBits(*predicate) &&
	                              !(folding && predicate->conjunction_op == ExecutionExpressionConjunctionOp::OR);
	if (raw_values_first) {
		auto raw_row = row;
		raw_row.nullable = false;
		idx_t raw_spill_index = 0;
		auto raw_true = EmitPredicateJumps(true, raw_spill_index, raw_row);
		exits.push_back(EmitSljitNativeVectorLatch(compiler, loop));
		SetSljitJumpLabels(raw_true, sljit_emit_label(compiler));
	}
	// which of the rows it leaves are NULL is hard to predict: they take one branch, on the predicate's outcome
	idx_t spill_index = 0;
	auto rejected = EmitSljitTypedExpressionTreeFoldedJumps(compiler, *predicate, false, spill_index, overflows, row);
	emit_row(SljitRowShape::FLAT_NULLABLE, row);
	SetSljitJumpLabels(rejected, sljit_emit_label(compiler));
	exits.push_back(EmitSljitNativeVectorLatch(compiler, loop));
	return exits;
}

vector<sljit_jump *> SljitRowShapeLoops::EmitCombinedMaskLoop() {
	D_ASSERT(combined_validity_offset >= 0);
	// combined[word] = the AND of every source's validity word; a source without a mask is all valid
	sljit_get_local_base(compiler, SLJIT_R3, 0, combined_validity_offset);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R1, 0, SLJIT_IMM, 0);
	auto combine_loop = sljit_emit_label(compiler);
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R4, 0, SLJIT_S2, 0, SLJIT_IMM, ValidityMask::BITS_PER_VALUE - 1);
	sljit_emit_op2(compiler, SLJIT_LSHR, SLJIT_R4, 0, SLJIT_R4, 0, SLJIT_IMM, 6);
	auto combine_done = sljit_emit_cmp(compiler, SLJIT_GREATER_EQUAL, SLJIT_R1, 0, SLJIT_R4, 0);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R2, 0, SLJIT_IMM, -1);
	for (auto source_index : row_sources) {
		EmitLoadSljitNativeSourceValidity(compiler, source_index, SLJIT_R0);
		auto source_all_valid = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0);
		sljit_emit_op2(compiler, SLJIT_AND, SLJIT_R2, 0, SLJIT_R2, 0, SLJIT_MEM2(SLJIT_R0, SLJIT_R1), 3);
		sljit_set_label(source_all_valid, sljit_emit_label(compiler));
	}
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM2(SLJIT_R3, SLJIT_R1), 3, SLJIT_R2, 0);
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R1, 0, SLJIT_R1, 0, SLJIT_IMM, 1);
	sljit_set_label(sljit_emit_jump(compiler, SLJIT_JUMP), combine_loop);
	sljit_set_label(combine_done, sljit_emit_label(compiler));

	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_S1, 0, SLJIT_IMM, 0);
	// rows without NULLs run as in a valid batch, through the hoists this loop loaded (not the FLAT_VALID loop's own)
	const auto valid_row = SljitRowShapeAccess(SljitRowShape::FLAT_VALID, hoists);
	const auto null_row = Access(SljitRowShape::FLAT_NULLABLE);
	return EmitSljitRowLoop(
	    compiler,
	    [&]() {
		    if (row_start) {
			    row_start(SljitRowShape::FLAT_NULLABLE);
		    }
		    sljit_get_local_base(compiler, SLJIT_R3, 0, combined_validity_offset);
		    auto has_null = EmitJumpIfSljitValidityBitClear(compiler, SLJIT_R3, SLJIT_S1, SLJIT_R0);
		    auto rejected = EmitPredicatedRow(SljitRowShape::FLAT_VALID, valid_row);
		    rejected.push_back(sljit_emit_jump(compiler, SLJIT_JUMP));
		    sljit_set_label(has_null, sljit_emit_label(compiler));
		    auto null_rejected = EmitRejectJumps(null_row);
		    emit_row(SljitRowShape::FLAT_NULLABLE, null_row);
		    rejected.insert(rejected.end(), null_rejected.begin(), null_rejected.end());
		    SetSljitJumpLabels(rejected, sljit_emit_label(compiler));
	    },
	    [&]() { EmitLoopMark(SljitCombinedMaskLoopVersion()); });
}

vector<sljit_jump *> SljitRowShapeLoops::EmitKeptRowsLoop(SljitRowShape shape) {
	const auto row = Access(shape);
	auto emit_row_index = [&]() {
		if (row.index_mode != SljitTypedExpressionTreeFastIndexMode::FLAT) {
			EmitLogicalRowIndex();
		}
	};
	// the sample is decided: its first word holds where the collected rows end
	sljit_get_local_base(compiler, kept_rows_cursor, 0, kept_rows_offset);
	EmitSljitAppendKeptRows(compiler, kept_rows_cursor, guard_probe_offset, [&]() {
		emit_row_index();
		EmitOutcomeReg(*predicate, row);
	});
	return {EmitSljitWalkKeptRows(
	    compiler, kept_rows_cursor, kept_rows_offset, guard_probe_offset,
	    [&]() { EmitLoopMark(SljitRowLoopVersion(static_cast<idx_t>(shape), SljitRowLoopMode::COMPACT)); },
	    [&]() {
		    emit_row_index();
		    emit_guarded_row(shape, row);
	    })};
}

void SljitRowShapeLoops::EmitLogicalRowIndex() {
	if (logical_selection.operand) {
		EmitLoadSljitHoistedLogicalIndex(compiler, logical_selection);
	} else {
		EmitLoadSljitExpressionTreeLogicalIndex(compiler);
	}
}

vector<sljit_jump *> SljitRowShapeLoops::EmitLogicalRowLoop(SljitRowShape shape,
                                                            const std::function<void()> &row_start_override) {
	const auto row = Access(shape);
	return EmitSljitRowLoop(
	    compiler,
	    [&]() {
		    EmitLogicalRowIndex();
		    EmitRow(shape, row, row_start_override);
	    },
	    [&]() { EmitShapeLoopMark(shape); });
}

vector<sljit_jump *> SljitRowShapeLoops::EmitSampledGuardLoop(SljitRowShape shape,
                                                              const std::function<void()> &row_start_override) {
	D_ASSERT(guard_probe_offset >= 0);
	const auto kept_offset = guard_probe_offset;
	const auto count_offset = guard_probe_offset + NumericCast<sljit_sw>(sizeof(sljit_sw));
	const auto start_offset = guard_probe_offset + NumericCast<sljit_sw>(2 * sizeof(sljit_sw));
	const auto first_kept_offset = guard_probe_offset + NumericCast<sljit_sw>(3 * sizeof(sljit_sw));
	const auto update_offsets = SampledUpdateOffsets(shape);
	// the sample's rows end the loop: the count is min(count, S1 + SLJIT_PREDICATE_SAMPLE_ROWS) until it is done
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_SP), kept_offset, SLJIT_IMM, 0);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_SP), first_kept_offset, SLJIT_IMM, 0);
	for (auto update_offset : update_offsets) {
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_SP), update_offset, SLJIT_IMM, 0);
	}
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_SP), count_offset, SLJIT_S2, 0);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_SP), start_offset, SLJIT_S1, 0);
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R0, 0, SLJIT_S1, 0, SLJIT_IMM, SLJIT_PREDICATE_SAMPLE_ROWS);
	auto whole_batch = sljit_emit_cmp(compiler, SLJIT_GREATER_EQUAL, SLJIT_R0, 0, SLJIT_S2, 0);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_S2, 0, SLJIT_R0, 0);
	sljit_set_label(whole_batch, sljit_emit_label(compiler));
	sampling = true;
	auto sample_done = EmitShapeRowLoop(shape, row_start_override);
	sampling = false;
	SetSljitJumpLabels(sample_done, sljit_emit_label(compiler));
	// the batch runs from its first row again, guarded or branching on the predicate
	sljit_emit_op2(compiler, SLJIT_SUB, SLJIT_R0, 0, SLJIT_S1, 0, SLJIT_MEM1(SLJIT_SP), start_offset);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_S1, 0, SLJIT_MEM1(SLJIT_SP), start_offset);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_S2, 0, SLJIT_MEM1(SLJIT_SP), count_offset);
	auto branching =
	    EmitSljitPredicateSampleBranchJumps(compiler, SLJIT_MEM1(SLJIT_SP), kept_offset, SLJIT_R0, guard_rare_shift);
	// the predicate varies, or a source's NULLs or a condition do among the rows: each has a branch of its own
	vector<sljit_jump *> varies;
	for (auto update_offset : update_offsets) {
		varies.push_back(sljit_emit_jump(compiler, SLJIT_JUMP));
		SetSljitJumpLabels(branching, sljit_emit_label(compiler));
		branching = EmitSljitPredicateSampleBranchJumps(compiler, SLJIT_MEM1(SLJIT_SP), update_offset, SLJIT_R0,
		                                                guard_rare_shift);
	}
	SetSljitJumpLabels(varies, sljit_emit_label(compiler));
	vector<sljit_jump *> exits;
	if (predicate && kept_rows_cursor) {
		exits = EmitKeptRowsLoop(shape);
	} else {
		guarding = true;
		exits = EmitShapeRowLoop(shape, row_start_override);
		guarding = false;
	}
	SetSljitJumpLabels(branching, sljit_emit_label(compiler));
	if (SamplesFirstConjunct(shape)) {
		// a first conjunct true at random would mispredict its short-circuit branch: the rows fold the conjunction
		auto short_circuit =
		    EmitSljitPredicateSampleBranchJumps(compiler, SLJIT_MEM1(SLJIT_SP), first_kept_offset, SLJIT_R0, 4);
		folding = true;
		auto folded_exits = EmitShapeRowLoop(shape, row_start_override);
		folding = false;
		exits.insert(exits.end(), folded_exits.begin(), folded_exits.end());
		SetSljitJumpLabels(short_circuit, sljit_emit_label(compiler));
	}
	if (SamplesPrelude(shape)) {
		prelude(shape);
	}
	auto branching_exits = EmitShapeRowLoop(shape, row_start_override);
	exits.insert(exits.end(), branching_exits.begin(), branching_exits.end());
	return exits;
}

bool SljitRowShapeLoops::SamplesGuard(SljitRowShape shape) const {
	return CanGuard(Access(shape));
}

bool SljitRowShapeLoops::SamplesNulls(SljitRowShape shape) const {
	return SamplesGuard(shape) && Access(shape).nullable && !guarded_null_sources.empty();
}

sljit_sw SljitRowShapeLoops::SampledValidOffset(idx_t source_idx) const {
	return guard_probe_offset + NumericCast<sljit_sw>((GUARD_PROBE_FIXED_WORDS + source_idx) * sizeof(sljit_sw));
}

sljit_sw SljitRowShapeLoops::SampledConditionOffset(idx_t condition_idx) const {
	return SampledValidOffset(guarded_null_sources.size() + condition_idx);
}

vector<sljit_sw> SljitRowShapeLoops::SampledUpdateOffsets(SljitRowShape shape) const {
	vector<sljit_sw> result;
	for (idx_t source_idx = 0; SamplesNulls(shape) && source_idx < guarded_null_sources.size(); source_idx++) {
		result.push_back(SampledValidOffset(source_idx));
	}
	for (idx_t condition_idx = 0; condition_idx < guarded_conditions.size(); condition_idx++) {
		result.push_back(SampledConditionOffset(condition_idx));
	}
	return result;
}

bool SljitRowShapeLoops::SamplesFirstConjunct(SljitRowShape shape) const {
	return predicate && SamplesGuard(shape) && !SamplesPrelude(shape) &&
	       SljitTypedExpressionTreeFoldsConjunction(*predicate);
}

bool SljitRowShapeLoops::SamplesPrelude(SljitRowShape shape) const {
	return (shape == SljitRowShape::FLAT_VALID || (shape == SljitRowShape::FLAT_NULLABLE && prelude_masks_nulls)) &&
	       prelude && prelude_branches && SamplesGuard(shape);
}

vector<sljit_jump *> SljitRowShapeLoops::EmitShapeLoop(SljitRowShape shape,
                                                       const std::function<void()> &row_start_override) {
	if (SamplesGuard(shape) && guards_every_batch && !Access(shape).nullable) {
		guarding = true;
		auto exits = EmitShapeRowLoop(shape, row_start_override);
		guarding = false;
		return exits;
	}
	if (SamplesGuard(shape)) {
		return EmitSampledGuardLoop(shape, row_start_override);
	}
	return EmitShapeRowLoop(shape, row_start_override);
}

vector<sljit_jump *> SljitRowShapeLoops::EmitShapeRowLoop(SljitRowShape shape,
                                                          const std::function<void()> &row_start_override) {
	switch (shape) {
	case SljitRowShape::FLAT_VALID:
		return EmitFlatValidLoop(row_start_override);
	case SljitRowShape::FLAT_NULLABLE:
		return EmitFlatNullAwareLoop(row_start_override);
	default:
		return EmitLogicalRowLoop(shape, row_start_override);
	}
}

vector<sljit_jump *> SljitRowShapeLoops::EmitFlatNullableLoop() {
	return flat_null_strategy == SljitFlatNullStrategy::COMBINED_MASK ? EmitCombinedMaskLoop()
	                                                                  : EmitShapeLoop(SljitRowShape::FLAT_NULLABLE);
}

vector<sljit_jump *> SljitRowShapeLoops::EmitSourcesCheckedLoop(const vector<idx_t> &source_refs,
                                                                bool nullable_updates) {
	const auto update_shape = nullable_updates ? SljitRowShape::FLAT_NULLABLE : SljitRowShape::FLAT_VALID;
	vector<idx_t> predicate_sources;
	if (predicate) {
		CollectSljitTypedExpressionTreeReferences(*predicate, predicate_sources);
	}
	const bool all_checked = std::all_of(predicate_sources.begin(), predicate_sources.end(), [&](idx_t source_index) {
		return std::find(source_refs.begin(), source_refs.end(), source_index) != source_refs.end();
	});
	const auto predicate_row =
	    SljitRowShapeAccess(all_checked ? SljitRowShape::FLAT_VALID : SljitRowShape::FLAT_NULLABLE, hoists);
	return EmitSljitRowLoop(
	    compiler,
	    [&]() {
		    if (row_start) {
			    row_start(SljitRowShape::FLAT_NULLABLE);
		    }
		    vector<sljit_jump *> rejected;
		    for (auto source_index : source_refs) {
			    rejected.push_back(EmitJumpIfSljitExpressionTreeFlatSourceNull(compiler, source_index));
		    }
		    auto predicate_false = EmitRejectJumps(predicate_row);
		    rejected.insert(rejected.end(), predicate_false.begin(), predicate_false.end());
		    emit_row(update_shape, SljitRowShapeAccess(update_shape, hoists));
		    SetSljitJumpLabels(rejected, sljit_emit_label(compiler));
	    },
	    [&]() { EmitLoopMark(SljitSourcesCheckedLoopVersion()); });
}

vector<sljit_jump *> SljitRowShapeLoops::EmitShape(SljitRowShape shape) {
	if (begin_shape) {
		begin_shape(shape);
	}
	vector<sljit_jump *> exits;
	if (!emit_shape || !emit_shape(shape, exits)) {
		if (shape == SljitRowShape::FLAT_VALID) {
			if (prelude && !SamplesPrelude(shape)) {
				prelude(shape);
			}
		} else {
			sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_S1, 0, SLJIT_IMM, 0);
		}
		exits = shape == SljitRowShape::FLAT_NULLABLE ? EmitFlatNullableLoop() : EmitShapeLoop(shape);
	}
	return end_shape ? end_shape(shape, std::move(exits)) : exits;
}

static sljit_jump *EmitSljitSkipShapeUnless(struct sljit_compiler *compiler, sljit_sw flag_offset) {
	sljit_emit_op1(compiler, SLJIT_MOV_U8, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0), flag_offset);
	return sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0);
}

vector<sljit_jump *> SljitRowShapeLoops::Emit() {
	vector<sljit_jump *> exits;
	auto append = [&](vector<sljit_jump *> shape_exits) {
		exits.insert(exits.end(), shape_exits.begin(), shape_exits.end());
	};
	auto skip = EmitSljitSkipShapeUnless(compiler, offsetof(SljitNativeVectorInput, expression_tree_flat_all_valid));
	append(EmitShape(SljitRowShape::FLAT_VALID));
	sljit_set_label(skip, sljit_emit_label(compiler));

	if (flat_nullable_shape) {
		vector<sljit_jump *> skips {
		    EmitSljitSkipShapeUnless(compiler, offsetof(SljitNativeVectorInput, expression_tree_flat_no_selection))};
		if (flat_null_strategy == SljitFlatNullStrategy::COMBINED_MASK) {
			skips.push_back(sljit_emit_cmp(compiler, SLJIT_GREATER, SLJIT_S2, 0, SLJIT_IMM,
			                               NumericCast<sljit_sw>(STANDARD_VECTOR_SIZE)));
		}
		append(EmitShape(SljitRowShape::FLAT_NULLABLE));
		SetSljitJumpLabels(skips, sljit_emit_label(compiler));
	}

	if (logical_selection.operand) {
		EmitSljitLogicalSelectionHoist(compiler, logical_selection);
	}
	if (logical_shape) {
		skip = EmitSljitSkipShapeUnless(compiler, offsetof(SljitNativeVectorInput, expression_tree_logical_all_valid));
		append(EmitShape(SljitRowShape::LOGICAL_VALID));
		sljit_set_label(skip, sljit_emit_label(compiler));
		skip =
		    EmitSljitSkipShapeUnless(compiler, offsetof(SljitNativeVectorInput, expression_tree_logical_no_selection));
		append(EmitShape(SljitRowShape::LOGICAL_NULLABLE));
		sljit_set_label(skip, sljit_emit_label(compiler));
	}
	skip = EmitSljitSkipShapeUnless(compiler, offsetof(SljitNativeVectorInput, expression_tree_all_valid));
	append(EmitShape(SljitRowShape::SELECTED_VALID));
	sljit_set_label(skip, sljit_emit_label(compiler));

	append(EmitShape(SljitRowShape::SELECTED_NULLABLE));
	return exits;
}

} // namespace duckdb
