//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_codegen_internal.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_codegen_util.hpp"
#include "sljit_function_types.hpp"
#include "sljit_register_layout.hpp"

#include "duckdb/execution/execution_expression_ir.hpp"
#include "duckdb/execution/execution_region_kernel.hpp"

namespace duckdb {

struct SljitTypedExpressionTreeFloatCompare;

//! One checked integer operation or cast. Its jumps reach an error stub that hands the operands to DuckDB's own
//! operator, or the value to DuckDB's cast, so the error raised is exactly the one native execution raises.
struct SljitArithmeticOverflowSite {
	SljitNativeIntegerKind kind = SljitNativeIntegerKind::INT64;
	SljitNativeIntegerBinaryOp op = SljitNativeIntegerBinaryOp::ADD;
	sljit_s32 left_reg = 0;
	sljit_s32 right_reg = 0;
	//! the register the operation's result overwrote, none (0) for a cast, whose check leaves its value in place
	sljit_s32 result_reg = 0;
	bool negation = false;
	//! a cast of the value in left_reg, whose error identity cast_error_binding holds its types
	bool cast = false;
	idx_t cast_error_binding = DConstants::INVALID_INDEX;
	vector<sljit_jump *> jumps;
};

//! An sljit operand pair: a register, a stack slot, or an immediate. A chunk-local value a kernel loop carries from
//! row to row lives in a register, or a stack slot when the kernel has none free: a register never waits on the
//! store-to-load round trip a stack slot adds to every row.
struct SljitOperand {
	sljit_s32 operand;
	sljit_sw operand_w;

	static SljitOperand Register(sljit_s32 reg) {
		return {reg, 0};
	}
	static SljitOperand Stack(sljit_sw offset) {
		return {SLJIT_MEM1(SLJIT_SP), offset};
	}
	static SljitOperand Immediate(int64_t value) {
		return {SLJIT_IMM, NumericCast<sljit_sw>(value)};
	}
};

//! A loop-invariant operand a fast loop reads instead of rebuilding it for every row: a source's data pointer held in a
//! register, or a wide constant, a selection or a string match's results held in a register the kernel has left, else
//! in a stack slot (an arm64 64-bit immediate takes up to four instructions; the slot is one load)
struct SljitTypedExpressionTreeLoopHoist {
	//! the source whose data pointer this holds; INVALID_INDEX for a constant or a string match's results
	idx_t source_index = DConstants::INVALID_INDEX;
	int64_t constant = 0;
	//! a string match (SljitStringMatch, without a NULL list item) whose result for each dictionary entry this holds
	//! (the batch's SljitNativeVectorInput::string_matches[string_match_index]: FALSE for a NULL entry), or nullptr
	const ExecutionExpressionIR *string_match = nullptr;
	idx_t string_match_index = 0;
	//! a source whose selection this holds for the batch: its own, the common one, or the identity
	idx_t selection_source = DConstants::INVALID_INDEX;
	SljitOperand location = SljitOperand::Register(0);

	bool IsConstant() const {
		return source_index == DConstants::INVALID_INDEX && !string_match &&
		       selection_source == DConstants::INVALID_INDEX;
	}
};

bool TryGetSljitTypedExpressionTreeSourceDataHoist(const vector<SljitTypedExpressionTreeLoopHoist> *data_hoists,
                                                   idx_t source_index, sljit_s32 &data_reg);
//! The hoisted slot of a constant, or the constant as an immediate
SljitOperand SljitTypedExpressionTreeConstantOperand(const vector<SljitTypedExpressionTreeLoopHoist> *hoists,
                                                     int64_t value);
//! Gives each wide constant the fast emitters of these expressions use a stack slot past local_size
void AppendSljitTypedExpressionTreeConstantHoists(const vector<reference<const ExecutionExpressionIR>> &expressions,
                                                  vector<SljitTypedExpressionTreeLoopHoist> &hoists,
                                                  sljit_sw &local_size);
//! The string matches without a NULL list item in these expressions, in the order their results are numbered
vector<reference<const ExecutionExpressionIR>>
CollectSljitTypedExpressionTreeStringMatches(const vector<reference<const ExecutionExpressionIR>> &expressions);
//! The sources the predicate (if any) and payloads read only through string matches without a NULL list item whose NULL
//! result decides as FALSE would: under AND and OR in the predicate, or in a CASE condition
vector<idx_t>
CollectSljitTypedExpressionTreeStringMatchOnlySources(const ExecutionExpressionIR *predicate,
                                                      const vector<reference<const ExecutionExpressionIR>> &payloads);
//! Gives each string match without a NULL list item a stack slot past local_size for its dictionary's results
void AppendSljitTypedExpressionTreeStringMatchHoists(const vector<reference<const ExecutionExpressionIR>> &expressions,
                                                     vector<SljitTypedExpressionTreeLoopHoist> &hoists,
                                                     sljit_sw &local_size);
//! Gives each source a stack slot past local_size for the selection a selected row reads it through
void AppendSljitTypedExpressionTreeSelectionHoists(const vector<idx_t> &sources,
                                                   vector<SljitTypedExpressionTreeLoopHoist> &hoists,
                                                   sljit_sw &local_size);
//! The hoist of a string match's dictionary results, or nullptr
const SljitTypedExpressionTreeLoopHoist *
FindSljitTypedExpressionTreeStringMatchHoist(const vector<SljitTypedExpressionTreeLoopHoist> *hoists,
                                             const ExecutionExpressionIR &node);
//! Stores the hoisted constants and string matches into their slots; data pointers are loaded by the kernel that
//! owns their sources
//! The sign-extending load of a narrow signed integer column, and its element scale
void GetSljitTypedExpressionTreeNarrowSourceLoad(const ExecutionExpressionIR &reference, sljit_s32 &load_op,
                                                 sljit_sw &scale);

void EmitSljitTypedExpressionTreeConstantHoists(struct sljit_compiler *compiler,
                                                const vector<SljitTypedExpressionTreeLoopHoist> &hoists);
//! Sets the location to the selection a batch's logical rows are read through: its execute selection, else the identity
void EmitSljitLogicalSelectionHoist(struct sljit_compiler *compiler, const SljitOperand &location);
//! SLJIT_S3 = the logical row of loop row SLJIT_S1, through the selection EmitSljitLogicalSelectionHoist stored
void EmitLoadSljitHoistedLogicalIndex(struct sljit_compiler *compiler, const SljitOperand &location);
enum class SljitTypedExpressionTreeFastIndexMode : uint8_t { FLAT, LOGICAL, SELECTED };
//! How a row reads a tree's sources: at which row (index_mode), through which hoisted pointers, and whether a source
//! may be NULL there
struct SljitTreeRowAccess {
	SljitTypedExpressionTreeFastIndexMode index_mode = SljitTypedExpressionTreeFastIndexMode::FLAT;
	const vector<SljitTypedExpressionTreeLoopHoist> *hoists = nullptr;
	bool nullable = false;
};
//! The stack bytes from SP that evaluating trees of node_count nodes in all spills: a node spills at most one word
inline sljit_sw SljitTypedExpressionTreeSpillSize(idx_t node_count) {
	return NumericCast<sljit_sw>(node_count * sizeof(sljit_sw));
}

//! The multiplier of the signed magic-number reduction of division by a constant divisor >= 2
int64_t SljitSignedDivisionMultiplier(int64_t divisor);
//! The unsigned divisibility test by a constant divisor >= 2 [Granlund and Montgomery]: u is a multiple of the divisor
//! exactly when rotate_right(u * inverse, shift) <= limit, where inverse is the inverse of the divisor's odd part
//! modulo 2^64, shift its count of trailing zero bits, and limit floor((2^64 - 1) / divisor)
struct SljitRemainderTestConstants {
	int64_t inverse;
	idx_t shift;
	int64_t limit;
};
SljitRemainderTestConstants ComputeSljitRemainderTestConstants(int64_t divisor);
//! `n % d = c` or `n % d <> c` for a constant divisor d >= 2 and a constant 0 <= c < d, which a predicate jump tests
//! by divisibility instead of computing the remainder
bool SljitTypedExpressionTreeIsRemainderTest(const ExecutionExpressionIR &node);
void EmitSljitTypedExpressionTreeModulo(struct sljit_compiler *compiler, int64_t divisor,
                                        SljitNativeIntegerKind binary_kind, sljit_s32 n_reg, sljit_s32 result_reg,
                                        const vector<SljitTypedExpressionTreeLoopHoist> *hoists = nullptr);
void EmitSljitTypedExpressionTreeIntegerDivide(struct sljit_compiler *compiler, int64_t divisor,
                                               SljitNativeIntegerKind binary_kind, sljit_s32 n_reg,
                                               sljit_s32 result_reg,
                                               const vector<SljitTypedExpressionTreeLoopHoist> *hoists = nullptr);
SljitIntegerOverflowChecks SljitTypedExpressionTreeOverflowChecks(const ExecutionExpressionIR &node);
//! Converts the INTEGER/BIGINT or DECIMAL64 `source` value in value_reg (sign-extended) to DOUBLE bits in place,
//! through FR0 and FR1; clobbers R1
//! Compresses or decompresses the value in value_reg (TryGetSljitTypedExpressionTreeIntegralCompression) in place
void EmitSljitTypedExpressionTreeIntegralCompression(struct sljit_compiler *compiler, const ExecutionExpressionIR &node,
                                                     sljit_s32 value_reg);
void EmitSljitTypedExpressionTreeConvertToDouble(struct sljit_compiler *compiler, const ExecutionExpressionIR &source,
                                                 sljit_s32 value_reg);
//! Combines the DOUBLE bits in left_reg and right_reg into target_reg through FR0 and FR1
void EmitSljitTypedExpressionTreeDoubleBinary(struct sljit_compiler *compiler, ExecutionExpressionBinaryOp op,
                                              sljit_s32 target_reg, sljit_s32 left_reg, sljit_s32 right_reg);
//! Negates the value in value_reg in place: flips a DOUBLE's sign, or subtracts an integer from zero, held in R1
void EmitSljitTypedExpressionTreeNegate(struct sljit_compiler *compiler, const ExecutionExpressionIR &node,
                                        sljit_s32 value_reg, vector<SljitArithmeticOverflowSite> &overflows);
//! An integral or decimal cast of the source value in value_reg: a value outside the check's range raises DuckDB's cast
//! error (SljitTypedExpressionTreeCastCheck), a decimal cast then multiplies the value by its factor
void EmitSljitTypedExpressionTreeCastValue(struct sljit_compiler *compiler, const ExecutionExpressionIR &node,
                                           sljit_s32 value_reg, vector<SljitArithmeticOverflowSite> &overflows);
void SetSljitJumpLabels(const vector<sljit_jump *> &jumps, sljit_label *label);
void EmitLoadSljitTypedExpressionTreeFastSourceIndex(struct sljit_compiler *compiler, idx_t source_index,
                                                     sljit_s32 target, SljitTypedExpressionTreeFastIndexMode index_mode,
                                                     const vector<SljitTypedExpressionTreeLoopHoist> *hoists);
//! The registers a fast loop reads a source's row with: the source's data pointer (its hoisted register, else loaded
//! into R0) and the row's index (a flat or logical row's loop index register, else the selected row resolved into R1)
void EmitSljitTypedExpressionTreeFastSourceRow(struct sljit_compiler *compiler, idx_t source_index,
                                               SljitTypedExpressionTreeFastIndexMode index_mode,
                                               const vector<SljitTypedExpressionTreeLoopHoist> *data_hoists,
                                               sljit_s32 &data_reg, sljit_s32 &index_reg);
//! The source's validity bit at the row into R2: 1 where it holds a value, through R0 and R1
void EmitSljitTypedExpressionTreeFastSourceValidBit(struct sljit_compiler *compiler, idx_t source_index,
                                                    SljitTypedExpressionTreeFastIndexMode index_mode,
                                                    const vector<SljitTypedExpressionTreeLoopHoist> *hoists);
//! Clears R2 (0 or 1) where the source's row holds no value. Clobbers R0, R1 and R3
void EmitSljitTypedExpressionTreeAndSourceValidBit(struct sljit_compiler *compiler, idx_t source_index,
                                                   SljitTypedExpressionTreeFastIndexMode index_mode,
                                                   const vector<SljitTypedExpressionTreeLoopHoist> *hoists);
//! Per source, whether the expressions read it only as the operand of IS [NOT] NULL: its rows' validity, never their
//! values. Such a source's NULLs need not send a row to a loop for rows with NULLs: IS [NOT] NULL reads its validity
//! bit on every row
vector<bool>
CollectSljitTypedExpressionTreeValidityOnlySources(const vector<reference<const ExecutionExpressionIR>> &expressions,
                                                   idx_t source_count);
//! Jumps when the source's row, read as index_mode reads it, is NULL. Clobbers R0-R2.
sljit_jump *EmitJumpIfSljitTypedExpressionTreeFastSourceNull(struct sljit_compiler *compiler, idx_t source_index,
                                                             SljitTypedExpressionTreeFastIndexMode index_mode,
                                                             const vector<SljitTypedExpressionTreeLoopHoist> *hoists);
//! The jumps for each outcome of a string match at a row whose string is valid: TRUE, FALSE, and NULL where its list
//! holds a NULL. A match without a NULL list item reads its dictionary's results where the batch has them. Clobbers
//! R0-R4
void EmitSljitTypedExpressionTreeStringMatchJumps(struct sljit_compiler *compiler, const ExecutionExpressionIR &node,
                                                  SljitTypedExpressionTreeFastIndexMode index_mode,
                                                  const vector<SljitTypedExpressionTreeLoopHoist> *hoists,
                                                  vector<sljit_jump *> &true_jumps, vector<sljit_jump *> &false_jumps,
                                                  vector<sljit_jump *> &null_jumps);
//! The jumps where a string match without a NULL list item is `when` at a row whose string is valid, comparing the
//! row's string (no dictionary results); the other outcome runs on. Clobbers R0-R4
vector<sljit_jump *>
EmitSljitTypedExpressionTreeStringMatchRowJumps(struct sljit_compiler *compiler, const ExecutionExpressionIR &node,
                                                bool when, SljitTypedExpressionTreeFastIndexMode index_mode,
                                                const vector<SljitTypedExpressionTreeLoopHoist> *hoists);
//! Whether the kernel reads the batch's dictionary results for this string match
bool SljitTypedExpressionTreeReadsStringMatchResults(const ExecutionExpressionIR &node,
                                                     const vector<SljitTypedExpressionTreeLoopHoist> *hoists);
//! R2 = whether a string match is TRUE, 1 or 0, at a row read as `row` says; its list holds no NULL. A dictionary
//! result the batch computed loads without a jump on it, nor a look at the row's validity: a NULL entry's result is
//! FALSE. Without results, a NULL row is FALSE by a jump on its validity, which a caller that branches on the outcome
//! predicts with it, or with null_without_branch by its validity bit where SljitStringMatch::HasValueAtNullRow.
//! Clobbers R0-R4
void EmitSljitTypedExpressionTreeStringMatchReg(struct sljit_compiler *compiler, const ExecutionExpressionIR &node,
                                                const SljitTreeRowAccess &row, bool null_without_branch = false);
//! Whether the two are a lower and an upper bound of one string source that EmitSljitTypedExpressionTreeStringRangeReg
//! tests together
bool SljitTypedExpressionTreeIsStringRange(const ExecutionExpressionIR &left, const ExecutionExpressionIR &right);
//! R2 = whether both comparisons of such a range are TRUE, 1 or 0. Clobbers R0-R4
void EmitSljitTypedExpressionTreeStringRangeReg(struct sljit_compiler *compiler, const ExecutionExpressionIR &left,
                                                const ExecutionExpressionIR &right, const SljitTreeRowAccess &row);
//! Whether EmitSljitTypedExpressionTreeAcceptReg computes the predicate: NULL decides its leaves FALSE, and they run on
//! whatever bits a NULL row holds or, a string match, on a NULL row's string as empty
bool SljitTypedExpressionTreeAcceptsWithoutBranch(const ExecutionExpressionIR &predicate);
//! Whether a row that may be NULL evaluates the node, a CASE of one condition between leaf results, without a branch on
//! the condition or its NULLs
bool SljitTypedExpressionTreeNullableCaseSelects(const ExecutionExpressionIR &node,
                                                 SljitTypedExpressionTreeFastIndexMode index_mode);
//! R2 = whether every conjunct is TRUE at the row, 1 or 0, NULL counting as FALSE, without a branch on a value or its
//! validity: rows that pass, or are NULL, at random would mispredict one. Clobbers R0-R4
void EmitSljitTypedExpressionTreeAcceptReg(struct sljit_compiler *compiler,
                                           const vector<reference<const ExecutionExpressionIR>> &conjuncts,
                                           idx_t &spill_index, vector<SljitArithmeticOverflowSite> &overflows,
                                           const SljitTreeRowAccess &row);
//! Loads a DOUBLE/FLOAT comparison's column value at the row (a FLOAT widened) into FR0
void EmitLoadSljitTypedExpressionTreeFloatValue(struct sljit_compiler *compiler,
                                                const SljitTypedExpressionTreeFloatCompare &compare, sljit_s32 data_reg,
                                                sljit_s32 index_reg);
//! Compares the value in FR0 with the constant, which is no NaN, and returns the condition the flags satisfy where the
//! comparison is true. Reads the constant from its hoisted slot, else materializes it in FR1.
sljit_s32 EmitSljitTypedExpressionTreeFloatCompareFlags(struct sljit_compiler *compiler,
                                                        const SljitTypedExpressionTreeFloatCompare &compare,
                                                        const vector<SljitTypedExpressionTreeLoopHoist> *hoists);

//! DOUBLE adds each row to the state's running value in source order

//! The scratch register argument of sljit_emit_enter for a kernel that evaluates typed expression trees: a comparison
//! of a DOUBLE/FLOAT column with a constant takes the floating-point scratch registers FR0 and FR1
inline sljit_s32 SljitTypedExpressionTreeEnterScratches(sljit_s32 scratches) {
	const auto float_registers = MaxValue<sljit_s32>((scratches >> 8) & 0xff, 2);
	return (scratches & ~sljit_s32(0xff00)) | SLJIT_ENTER_FLOAT(float_registers);
}

inline sljit_sw SljitPointerArrayOffset(idx_t index) {
	return NumericCast<sljit_sw>(index * sizeof(data_ptr_t));
}

void EmitInitSljitNativeVectorLoop(struct sljit_compiler *compiler);
void EmitInitSljitNativeVectorSourceArrays(struct sljit_compiler *compiler);
void EmitInitSljitNativeExpressionVectorLoop(struct sljit_compiler *compiler);
void EmitLoadSljitNativeSourceValidity(struct sljit_compiler *compiler, idx_t source_index, sljit_s32 target);
//! The jumps taken by a batch in which one of the sources may hold a NULL. Clobbers R0
vector<sljit_jump *> EmitSljitSourceNullsJumps(struct sljit_compiler *compiler, const vector<idx_t> &source_refs);
//! A bottom-tested latch: steps the row and repeats the loop while rows remain, so each row takes one branch; returns
//! the exit jump
struct sljit_jump *EmitSljitNativeVectorLatch(struct sljit_compiler *compiler, struct sljit_label *loop);
//! The head of a loop over the rows from S1 to the count: adds the exit taken when no row remains and returns the label
//! the latch repeats
struct sljit_label *EmitSljitRowLoopHead(struct sljit_compiler *compiler, vector<struct sljit_jump *> &exits);
//! A loop's head label at a 16-byte boundary, so where the loop lands in the code does not decide how fast its rows
//! fetch; the padding before it runs once, on the loop's entry
struct sljit_label *EmitSljitLoopHeadLabel(struct sljit_compiler *compiler);
//! A predicate's rows take no branch on its outcome where the outcome varies: a batch counts what the predicate keeps
//! of its first SLJIT_PREDICATE_SAMPLE_ROWS rows, and branches on the outcome where the sample shows it predictable
//! (EmitSljitPredicateSampleBranchJumps; a grouped kernel compacts the kept rows instead, see
//! SljitPerfectHashFusedUpdatePlan::predicate_sample_offset)
static constexpr sljit_sw SLJIT_PREDICATE_SAMPLE_ROWS = 32;
//! The jumps taken where the predicate kept `kept` of the `sampled` rows (a register other than R1 and R2) rarely or
//! almost always, so its rows branch on it: under 1 in 2^rare_shift, or over all but 1 in 2^rare_shift; through R1
//! and R2. A row whose guarded update costs about what a mispredicted branch does takes rare_shift 2 (a quarter)
vector<struct sljit_jump *> EmitSljitPredicateSampleBranchJumps(struct sljit_compiler *compiler, sljit_s32 kept,
                                                                sljit_sw kept_w, sljit_s32 sampled,
                                                                sljit_sw rare_shift = 2);
//! The latch of a loop EmitSljitRowLoopHead began: steps the row and repeats from the head's label while rows remain,
//! so each row takes one branch, and adds its exit
void EmitSljitRowLoopLatch(struct sljit_compiler *compiler, struct sljit_label *loop,
                           vector<struct sljit_jump *> &exits);
//! EmitSljitRowLoopLatch for a loop with one exit: the head's exit lands on the latch's, which it returns
struct sljit_jump *EmitSljitRowLoopLatchExit(struct sljit_compiler *compiler, struct sljit_label *loop,
                                             const vector<struct sljit_jump *> &exits);
//! The rows from S1 to the count, emit_row running for each row and falling through when it is done. Returns the loop's
//! exits
template <class EMIT_ROW>
vector<struct sljit_jump *> EmitSljitRowLoop(struct sljit_compiler *compiler, EMIT_ROW emit_row) {
	vector<struct sljit_jump *> exits;
	auto loop = EmitSljitRowLoopHead(compiler, exits);
	emit_row();
	EmitSljitRowLoopLatch(compiler, loop, exits);
	return exits;
}
//! The same loop, with on_entry emitted once for a batch that has a row
template <class EMIT_ROW, class ON_ENTRY>
vector<struct sljit_jump *> EmitSljitRowLoop(struct sljit_compiler *compiler, EMIT_ROW emit_row, ON_ENTRY on_entry) {
	vector<struct sljit_jump *> exits {sljit_emit_cmp(compiler, SLJIT_GREATER_EQUAL, SLJIT_S1, 0, SLJIT_S2, 0)};
	on_entry();
	auto loop = EmitSljitLoopHeadLabel(compiler);
	emit_row();
	EmitSljitRowLoopLatch(compiler, loop, exits);
	return exits;
}
void EmitLoadLogicalIndex(struct sljit_compiler *compiler, sljit_s32 target);
void EmitLoadSourceIndex(struct sljit_compiler *compiler, sljit_sw sel_offset, sljit_s32 logical_index,
                         sljit_s32 target);
sljit_jump *EmitJumpIfValidityNull(struct sljit_compiler *compiler, sljit_sw validity_offset, sljit_s32 index_reg);
void EmitLoadSelectedIndex(struct sljit_compiler *compiler);
sljit_jump *EmitSkipInvalidSourceRow(struct sljit_compiler *compiler);
void EmitSetResultRowInvalid(struct sljit_compiler *compiler);
void EmitSljitDateYearFromDays(struct sljit_compiler *compiler, sljit_s32 days_reg, sljit_s32 target_reg);

bool TryGetSljitExpressionTreeBinaryOp(ExecutionExpressionBinaryOp op, SljitNativeIntegerBinaryOp &native_op);
//! Emits result = left <op> right with the given checks; the result is always a sign-extended machine word. The error
//! stub reads both operands back from their registers: a checked sum or difference may overwrite one of them, which
//! the stub recovers by inverting the operation, but a checked product must not.
void EmitSljitCheckedIntegerBinaryOp(struct sljit_compiler *compiler, SljitNativeIntegerKind kind,
                                     SljitNativeIntegerBinaryOp op, sljit_s32 result_reg, sljit_s32 left_reg,
                                     sljit_s32 right_reg, const SljitIntegerOverflowChecks &checks,
                                     vector<SljitArithmeticOverflowSite> &overflows);
void EmitLoadSljitExpressionTreeLogicalIndex(struct sljit_compiler *compiler);
void EmitLoadSljitExpressionTreeSourceIndex(struct sljit_compiler *compiler, idx_t source_index, sljit_s32 target);
sljit_jump *EmitJumpIfSljitExpressionTreeSourceNull(struct sljit_compiler *compiler, idx_t source_index);
sljit_jump *EmitJumpIfSljitExpressionTreeFlatSourceNull(struct sljit_compiler *compiler, idx_t source_index);
//! Replaces the column value in value_reg (sign-extended) with the table's value for it, sign-extended (a DOUBLE's
//! bits). The statistics the table covers bound every value of the column: any other bits (a NULL row's, an unread
//! row's) read some entry, so the lookup is safe wherever a fixed-width value is. Uses one of R0 and R1.
void EmitSljitLookupTableValue(struct sljit_compiler *compiler, const ExecutionExpressionTable &table,
                               sljit_s32 value_reg);
//! Emits one error stub per site, which records the error in the input; returns the stubs' exit jumps.
vector<sljit_jump *> EmitSljitArithmeticOverflowStubs(struct sljit_compiler *compiler,
                                                      const vector<SljitArithmeticOverflowSite> &overflows);

void EmitSljitAggregateAccumulateInt64(struct sljit_compiler *compiler, const SljitOperand &sum,
                                       const SljitOperand &saw_value, sljit_s32 value_reg);
void EmitSljitAggregateAccumulateHugeintInt64(struct sljit_compiler *compiler, sljit_sw local_lower_offset,
                                              sljit_sw local_upper_offset, sljit_sw saw_value_offset,
                                              sljit_s32 value_reg);

void SLJIT_FUNC SljitNativeAggregateHugeintCommit(SljitNativeVectorInput *input);
void SLJIT_FUNC SljitNativeRuntimeError(SljitNativeVectorInput *input);
//! Raises DuckDB's error for a perfect-hash group id at or beyond the table's group count
void SLJIT_FUNC SljitNativePerfectHashGroupOutOfRange(SljitNativeVectorInput *input, sljit_uw group,
                                                      sljit_uw total_groups);
//! The tree's value into R2 at a row read as `row` says: a row where the value is NULL (a NULL source, or a CASE
//! branch or COALESCE that yields NULL) takes a jump added to null_exits. Over rows without NULLs a tree the fast
//! emitters admit runs as they emit it. Clobbers R0-R4 and the spill slots from spill_index
void EmitSljitTypedExpressionTreeValueReg(struct sljit_compiler *compiler, const ExecutionExpressionIR &node,
                                          idx_t &spill_index, vector<SljitArithmeticOverflowSite> &overflows,
                                          const SljitTreeRowAccess &row, vector<sljit_jump *> &null_exits);
//! A 128-bit column's value at a row read as `row` says: its lower word into R2, its upper into R3. A NULL takes a jump
//! added to null_exits. Clobbers R0 and R1
void EmitSljitTypedExpressionTreeHugeintReferenceRegs(struct sljit_compiler *compiler, idx_t source_index,
                                                      const SljitTreeRowAccess &row, vector<sljit_jump *> &null_exits);
//! Jumps taken where the boolean tree's outcome is `when` at a row read as `row` says, NULL counting as FALSE; the
//! other outcome falls through. A comparison jumps on its own flags and a conjunction short-circuits on the child that
//! decides it, so no boolean is materialized. Clobbers R0-R4 and the spill slots from spill_index
vector<sljit_jump *> EmitSljitTypedExpressionTreeJumps(struct sljit_compiler *compiler,
                                                       const ExecutionExpressionIR &node, bool when, idx_t &spill_index,
                                                       vector<SljitArithmeticOverflowSite> &overflows,
                                                       const SljitTreeRowAccess &row);
//! Whether the tree is a conjunction whose children after the first cannot throw: its children may all run at every
//! row and fold into one outcome
bool SljitTypedExpressionTreeFoldsConjunction(const ExecutionExpressionIR &node);
//! As EmitSljitTypedExpressionTreeJumps, but a conjunction that folds (on a row that may be NULL, one that also
//! SljitTypedExpressionTreeAcceptsWithoutBranch) evaluates every child
//! and jumps once on the outcome: a child true at random mispredicts its short-circuit branch, the folded outcome
//! only as often as the conjunction's own outcome varies
vector<sljit_jump *> EmitSljitTypedExpressionTreeFoldedJumps(struct sljit_compiler *compiler,
                                                             const ExecutionExpressionIR &node, bool when,
                                                             idx_t &spill_index,
                                                             vector<SljitArithmeticOverflowSite> &overflows,
                                                             const SljitTreeRowAccess &row);
//! The guard c of a SljitTypedExpressionTreeIsFastGuardedValue node into R2 as 0 or 1
void EmitSljitTypedExpressionTreeFastGuardReg(struct sljit_compiler *compiler, const ExecutionExpressionIR &node,
                                              idx_t &spill_index, vector<SljitArithmeticOverflowSite> &overflows,
                                              SljitTypedExpressionTreeFastIndexMode index_mode,
                                              const vector<SljitTypedExpressionTreeLoopHoist> *data_hoists);
//! The value v of a SljitTypedExpressionTreeIsFastGuardedValue node into R2, whatever its guard
void EmitSljitTypedExpressionTreeFastGuardedValueReg(struct sljit_compiler *compiler, const ExecutionExpressionIR &node,
                                                     idx_t &spill_index, vector<SljitArithmeticOverflowSite> &overflows,
                                                     SljitTypedExpressionTreeFastIndexMode index_mode,
                                                     const vector<SljitTypedExpressionTreeLoopHoist> *data_hoists);

} // namespace duckdb
