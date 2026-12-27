//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_row_shape_loops.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_codegen_internal.hpp"
#include "sljit_loop_version.hpp"
#include "sljit_typed_expression_plan.hpp"

#include <functional>

namespace duckdb {

//! The batch shapes a kernel's rows run in, each with a loop of its own: how a row finds its sources' rows and whether
//! a source may be NULL there. The runtime picks the first shape the batch fits
enum class SljitRowShape : uint8_t {
	//! loop row S1 is every source's row, and no source has a NULL
	FLAT_VALID,
	//! loop row S1 is every source's row, and a source may hold NULLs
	FLAT_NULLABLE,
	//! the logical row S3 is every source's row, and no source has a NULL
	LOGICAL_VALID,
	//! the logical row S3 is every source's row, and a source may hold NULLs
	LOGICAL_NULLABLE,
	//! each source reads the logical row S3 through its own selection, and no source has a NULL
	SELECTED_VALID,
	//! each source reads the logical row S3 through its own selection, and a source may hold NULLs
	SELECTED_NULLABLE,
};

//! Appends the positions S1 to S2 of the rows emit_outcome keeps (R2 = 1, else 0) at the cursor, a register, without a
//! branch on the outcome, and leaves the cursor past the last one. end_offset is a stack word; clobbers R0 and R2
void EmitSljitAppendKeptRows(struct sljit_compiler *compiler, sljit_s32 cursor, sljit_sw end_offset,
                             const std::function<void()> &emit_outcome);
//! Runs emit_row with S1 at each position appended to the stack selection at selection_offset, up to the cursor;
//! returns the jump taken after the last
sljit_jump *EmitSljitWalkKeptRows(struct sljit_compiler *compiler, sljit_s32 cursor, sljit_sw selection_offset,
                                  sljit_sw end_offset, const std::function<void()> &emit_mark,
                                  const std::function<void()> &emit_row);

//! How the rows of a flat batch with NULLs run
enum class SljitFlatNullStrategy : uint8_t {
	//! every row through the NULL-aware evaluator; a predicate whose NULLs decide FALSE tests its raw values first
	NULL_AWARE,
	//! one mask ANDs the validity of every source the rows read: a row without NULLs runs as in a valid batch, a row
	//! with one runs NULL-aware. A batch longer than a vector runs as SELECTED_NULLABLE
	COMBINED_MASK,
};

SljitTreeRowAccess SljitRowShapeAccess(SljitRowShape shape, const vector<SljitTypedExpressionTreeLoopHoist> *hoists);

//! The jump a batch takes past a shape's loop where its flag, a SljitNativeVectorInput field, is unset
sljit_jump *EmitSljitSkipShapeUnless(struct sljit_compiler *compiler, sljit_sw flag_offset);

//! A kernel's rows across the batch shapes: a predicate (or none) decides each row, and emit_row runs for each row it
//! keeps. Every shape evaluates the predicate and the row with the one evaluator; the kernel hooks in what is its own:
//! a row's prologue, the loop entry and exits (accumulator registers), packed preludes, or a whole loop of its own
struct SljitRowShapeLoops {
	SljitRowShapeLoops(struct sljit_compiler *compiler, vector<SljitArithmeticOverflowSite> &overflows,
	                   SljitLoopKernel kernel)
	    : compiler(compiler), overflows(overflows), kernel(kernel) {
	}

	struct sljit_compiler *compiler;
	vector<SljitArithmeticOverflowSite> &overflows;
	//! the kernel whose loops these are, for their marks
	SljitLoopKernel kernel;
	optional_ptr<const ExecutionExpressionIR> predicate;
	//! the hoisted data pointers, constants and selections every shape reads its sources through
	const vector<SljitTypedExpressionTreeLoopHoist> *hoists = nullptr;
	//! the FLAT_VALID loop's own hoists, when it keeps more in registers than the other loops can
	const vector<SljitTypedExpressionTreeLoopHoist> *flat_valid_hoists = nullptr;
	//! whether flat batches with NULLs get a loop of their own (else they run as SELECTED_NULLABLE)
	bool flat_nullable_shape = true;
	//! whether the runtime sets expression_tree_logical_all_valid and expression_tree_logical_no_selection
	bool logical_shape = false;
	//! where the logical selection is hoisted to, or no operand: each row reads it from the input
	SljitOperand logical_selection {};
	SljitFlatNullStrategy flat_null_strategy = SljitFlatNullStrategy::NULL_AWARE;
	//! COMBINED_MASK: every source a row reads, and the stack area the mask is built in
	vector<idx_t> row_sources;
	sljit_sw combined_validity_offset = -1;

	//! a row the predicate keeps, read as the access says
	std::function<void(SljitRowShape, const SljitTreeRowAccess &)> emit_row;
	//! A row that runs whatever the predicate decides, with the predicate's outcome in R2 as 0 or 1 (NULL is 0), or
	//! none: the row branches on the predicate. A kernel whose row updates cost less than a mispredicted branch sets
	//! it, with guard_probe_offset; its predicate must take the fast path. The loops of the shapes guards_valid_rows
	//! and guards_nullable_rows name run a batch's rows guarded or branching as its sample decides
	//! (SLJIT_PREDICATE_SAMPLE_ROWS)
	std::function<void(SljitRowShape, const SljitTreeRowAccess &)> emit_guarded_row;
	//! whether emit_guarded_row takes the rows without NULLs: needs a predicate or guarded_conditions
	bool guards_valid_rows = false;
	//! whether emit_guarded_row takes the rows that may be NULL: the predicate, if any, must accept without a branch
	//! (SljitTypedExpressionTreeAcceptsWithoutBranch)
	bool guards_nullable_rows = false;
	//! the sources whose NULLs make emit_row branch past an update: the sample counts the values of each too
	vector<idx_t> guarded_null_sources;
	//! the conditions of its own updates emit_row branches on: the sample counts the outcomes of each too. As the
	//! predicate, each takes the fast path, and accepts without a branch where rows that may be NULL are guarded
	vector<reference<const ExecutionExpressionIR>> guarded_conditions;
	//! the stack words the guarded loops sample a batch's first rows in: GuardProbeSize of the guarded
	//! null sources and conditions
	sljit_sw guard_probe_offset = -1;
	//! whether a guarded row costs no more than the branch it replaces (it reads no value, only counts the outcome):
	//! every batch without NULLs then runs guarded, unsampled
	bool guards_every_batch = false;
	//! The register and the stack selection of a vector of rows through which the rows the predicate keeps update, none
	//! for a kernel that updates every row by the predicate's outcome: where the sample chooses against branching, the
	//! kept rows' positions are collected without a branch, and each then runs emit_guarded_row, whose outcome is its
	//! payloads' alone
	sljit_s32 kept_rows_cursor = 0;
	sljit_sw kept_rows_offset = -1;
	//! the sample's rare outcome, 1 in 2^guard_rare_shift (EmitSljitPredicateSampleBranchJumps): a cheaper guarded row
	//! pays against rarer mispredictions
	sljit_sw guard_rare_shift = 2;
	//! a row's first code, after its row index is loaded and before the predicate
	std::function<void(SljitRowShape)> row_start;
	//! before a shape's loop; after its loop, the loop's exits become what end_shape returns
	std::function<void(SljitRowShape)> begin_shape;
	std::function<vector<sljit_jump *>(SljitRowShape, vector<sljit_jump *>)> end_shape;
	//! The packed loop a flat shape runs before its scalar loop, leaving S1 at the first row it did not take. A flat
	//! batch with NULLs runs it only where prelude_masks_nulls and the sample chooses it
	std::function<void(SljitRowShape)> prelude;
	//! whether the prelude branches for each lane its predicate keeps: with emit_guarded_row it runs where the sample
	//! chose branching
	bool prelude_branches = false;
	bool prelude_masks_nulls = false;
	//! the kernel's own loop for a shape: returns true with its exits, or false for the standard loop
	std::function<bool(SljitRowShape, vector<sljit_jump *> &)> emit_shape;

	static sljit_sw GuardProbeSize(idx_t sampled_updates) {
		return NumericCast<sljit_sw>((GUARD_PROBE_FIXED_WORDS + sampled_updates) * sizeof(sljit_sw));
	}

	//! Every shape's loop behind its batch test; returns the exits of all loops
	vector<sljit_jump *> Emit();

	//! The standard loop of a shape from the current S1, row_start overridden when given
	vector<sljit_jump *> EmitShapeLoop(SljitRowShape shape, const std::function<void()> &row_start_override = nullptr);
	//! The rows of a flat batch with NULLs, as flat_null_strategy runs them
	vector<sljit_jump *> EmitFlatNullableLoop();
	//! The rows of a flat batch from S1: a row with a NULL in one of source_refs is rejected before the predicate,
	//! which must reject it anyway; the predicate reads its other sources' validity, and a kept row updates as in a
	//! valid batch unless nullable_updates
	vector<sljit_jump *> EmitSourcesCheckedLoop(const vector<idx_t> &source_refs, bool nullable_updates = false);

	const vector<SljitTypedExpressionTreeLoopHoist> *ShapeHoists(SljitRowShape shape) const {
		return shape == SljitRowShape::FLAT_VALID && flat_valid_hoists ? flat_valid_hoists : hoists;
	}
	SljitTreeRowAccess Access(SljitRowShape shape) const {
		return SljitRowShapeAccess(shape, ShapeHoists(shape));
	}

private:
	//! the jumps taken where the predicate rejects the row (none without a predicate)
	vector<sljit_jump *> EmitRejectJumps(const SljitTreeRowAccess &row);
	//! the jumps taken where the predicate's outcome is `when`, folding the conjunction when folding
	vector<sljit_jump *> EmitPredicateJumps(bool when, idx_t &spill_index, const SljitTreeRowAccess &row);
	//! whether the sample also counts the outcomes of the predicate's first conjunct, which decide whether branching
	//! rows fold the conjunction
	bool SamplesFirstConjunct(SljitRowShape shape) const;
	//! R2 = whether the tree, the predicate or a conjunct of it, is TRUE at a row guarded rows may be, without a branch
	void EmitOutcomeReg(const ExecutionExpressionIR &tree, const SljitTreeRowAccess &row);
	bool CanGuard(const SljitTreeRowAccess &row) const;
	bool GuardsRow(const SljitTreeRowAccess &row) const;
	bool SamplesGuard(SljitRowShape shape) const;
	bool SamplesPrelude(SljitRowShape shape) const;
	//! the kept rows, the batch's count and first row, and the rows the first conjunct keeps
	static constexpr idx_t GUARD_PROBE_FIXED_WORDS = 4;
	//! whether the sample also counts the kept rows each guarded source holds a value at
	bool SamplesNulls(SljitRowShape shape) const;
	//! the stack word of the count of guarded_null_sources[source_idx]
	sljit_sw SampledValidOffset(idx_t source_idx) const;
	//! the stack word of the count of guarded_conditions[condition_idx]
	sljit_sw SampledConditionOffset(idx_t condition_idx) const;
	//! the stack words of the counts the sample takes besides the predicate's: each decides a branch of its own
	vector<sljit_sw> SampledUpdateOffsets(SljitRowShape shape) const;
	//! the loop of a shape whose rows emit_guarded_row takes: the predicate's outcomes over its first rows, then its
	//! rows guarded or branching on the predicate
	vector<sljit_jump *> EmitSampledGuardLoop(SljitRowShape shape, const std::function<void()> &row_start_override);
	vector<sljit_jump *> EmitShapeRowLoop(SljitRowShape shape, const std::function<void()> &row_start_override);
	//! the row's predicate and updates; returns the jumps taken where the predicate rejects it
	vector<sljit_jump *> EmitPredicatedRow(SljitRowShape shape, const SljitTreeRowAccess &row);
	//! the rows the predicate keeps, collected through kept_rows_cursor
	vector<sljit_jump *> EmitKeptRowsLoop(SljitRowShape shape);
	//! SLJIT_S3 = the logical row of loop row S1
	void EmitLogicalRowIndex();
	void EmitRow(SljitRowShape shape, const SljitTreeRowAccess &row, const std::function<void()> &row_start_override);
	vector<sljit_jump *> EmitFlatValidLoop(const std::function<void()> &row_start_override);
	vector<sljit_jump *> EmitFlatNullAwareLoop(const std::function<void()> &row_start_override);
	vector<sljit_jump *> EmitCombinedMaskLoop();
	vector<sljit_jump *> EmitLogicalRowLoop(SljitRowShape shape, const std::function<void()> &row_start_override);
	vector<sljit_jump *> EmitShape(SljitRowShape shape);

	//! whether the rows being emitted that emit_guarded_row takes run guarded, or only count the predicate's outcomes
	bool guarding = false;
	//! whether the branching rows being emitted fold the predicate's conjunction
	//! (EmitSljitTypedExpressionTreeFoldedJumps)
	bool folding = false;
	bool sampling = false;

	//! marks the shape's row loop in the mode being emitted; a sample's rows are no loop of their own
	void EmitShapeLoopMark(SljitRowShape shape);
	void EmitLoopMark(uint8_t version);
};

} // namespace duckdb
