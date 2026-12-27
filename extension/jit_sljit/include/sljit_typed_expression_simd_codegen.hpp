//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_typed_expression_simd_codegen.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_loop_version.hpp"
#include "sljit_codegen_internal.hpp"
#include "sljit_native_types.hpp"

#include "duckdb/execution/execution_expression_ir.hpp"

#include "sljitLir.h"

#include <functional>

namespace duckdb {

struct SljitTypedExpressionTreeLoopHoist;

struct SljitTypedExpressionTreeSimdPlan {
	bool supported = false;
	sljit_s32 simd_type = 0;  // SLJIT_SIMD_REG_128 | SLJIT_SIMD_ELEM_32/64
	sljit_s32 elem_scale = 0; // 2 (32-bit) or 3 (64-bit)
	sljit_s32 lanes = 0;      // 4 or 2
	idx_t constant_count = 0;
	idx_t node_count = 0;
	idx_t scalar_operation_count = 0; // comparisons, arithmetic, and conjunction combines
	idx_t max_live_temps = 0;         // peak simultaneous vector temporaries (register pressure)
	bool needs_all_ones = false;
	//! a test reads a column's validity (IS [NOT] NULL)
	bool reads_validity = false;
	bool root_is_conjunction = false;
	bool has_or = false;
	// The predicate compares 64-bit values and the loop runs 4 lanes at 32-bit width, for its
	// 32-bit comparisons or the caller's values: 64-bit comparison masks are evaluated per half
	// and narrowed.
	bool mixed_width = false;
	// The predicate reads a column, so the packed loops have a form for flat rows with NULLs: a filter takes a NULL
	// test as FALSE, which AND and OR never turn into TRUE, so lane-expanded validity masks AND into the masks.
	bool nullable_capable = false;
	// Distinct source indices whose NULL makes a test of the predicate NULL: not the columns IS [NOT] NULL reads.
	vector<idx_t> source_refs;
	// Those of them whose NULL rejects the row whatever the others hold: the validity the whole mask ANDs. A child of
	// an OR masks its others.
	vector<idx_t> rejecting_refs;
};

// Exact backend capability for one 128-bit packed binary operation. This uses
// SLJIT_SIMD_TEST, so the SLJIT backend remains the single authority for CPU,
// operation, and element-width support.
bool SljitSimd128Op2Supported(sljit_s32 elem_type, sljit_s32 operation);

// Returns a supported plan iff the boolean predicate can be evaluated with
// packed SIMD ops profitably on the current architecture (single element width,
// no overflow-trapping arithmetic, packed ops available for every op).
//! unanchored_scale: the lane width of a mask that compares no value, such as a BOOLEAN column alone
//! string_headers: whether the caller's packed loops take string matches that a string_t alone decides. They read the
//! strings of a flat batch, which brings no dictionary results for them (SljitNativeVectorInput::string_matches)
//! narrow_masks: whether a predicate of 64-bit comparisons alone runs in 32-bit lanes too where the target narrows
//! masks: the lanes of the caller's values, or of the row numbers a loop compacts, four to a group instead of two
SljitTypedExpressionTreeSimdPlan TryPlanSljitTypedExpressionTreeSimd(const ExecutionExpressionIR &root,
                                                                     sljit_s32 unanchored_scale = 2,
                                                                     bool string_headers = false,
                                                                     bool narrow_masks = false);

// Hybrid loops vectorize only the predicate and retain scalar terminal work. This
// cost contract rejects predicates whose saved scalar operations cannot amortize
// mask classification and lane dispatch. AND hybrids evaluate the complete mask
// branchlessly and classify it once; OR hybrids stay scalar.
// Fully packed select/count/sum loops do not use this gate because their
// terminals vectorize too.
bool SljitTypedExpressionTreeSimdHybridFilterProfitable(const SljitTypedExpressionTreeSimdPlan &plan);

//! An AND whose leading children run packed and whose other children, the residual, decide the rows the packed ones
//! keep, one at a time. The prefix keeps the AND's order: children are taken from its start while they pack
struct SljitTypedExpressionTreePackedPrefixPlan {
	bool supported = false;
	//! the AND of the packed children (the child alone when there is one)
	unique_ptr<ExecutionExpressionIR> packed_prefix;
	SljitTypedExpressionTreeSimdPlan simd;
	//! the residual's first child in the AND
	idx_t residual_begin = 0;
};
//! The packed prefix of an AND whose prefix pays for its lane dispatch
//! (SljitTypedExpressionTreeSimdHybridFilterProfitable) and whose residual is not empty
SljitTypedExpressionTreePackedPrefixPlan TryPlanSljitTypedExpressionTreePackedPrefix(const ExecutionExpressionIR &root);
//! The AND of the children [begin, end) of an AND (the child alone when there is one)
unique_ptr<ExecutionExpressionIR> CopySljitConjunctionRange(const ExecutionExpressionIR &root, idx_t begin, idx_t end);

// Emits the packed-lane predicate loop for a boolean select. Assumes the flat
// all-valid fast path context (S1 = flat row base = 0 on entry, S2 = count,
// S5 = source_data_array). Uses S3/S4 as a packed-loop-local output cursor,
// advances S1 to the last full lane group, and writes selected_count back before
// the caller's scalar fast loop handles the < lanes tail.
void EmitSljitTypedExpressionTreeSimdSelectLoop(struct sljit_compiler *compiler, SljitLoopKernel kernel,
                                                const ExecutionExpressionIR &root,
                                                const SljitTypedExpressionTreeSimdPlan &plan,
                                                const vector<idx_t> *validity_refs = nullptr);

// Emits the packed-lane loop of a boolean projection: each lane group's mask becomes 0/1 result bytes. Assumes the
// flat all-valid fast path context (S1 = flat row base = 0 on entry, S2 = count, S5 = source_data_array, which the
// loop keeps). Advances S1 to the last full lane group; the caller's scalar fast loop handles the < lanes tail.
void EmitSljitTypedExpressionTreeSimdBooleanLoop(struct sljit_compiler *compiler, const ExecutionExpressionIR &root,
                                                 const SljitTypedExpressionTreeSimdPlan &plan);

// Emits the packed-lane loop of a value projection: each lane group's values land in result_data. Assumes the flat
// all-valid fast path context (S1 = flat row base = 0 on entry, S2 = count, S5 = source_data_array, which the loop
// keeps), and a value plan (TryPlanSljitTypedExpressionTreeSimdValue) at the result's element width. Advances S1 to
// the last full lane group; the caller's scalar fast loop handles the < lanes tail.
void EmitSljitTypedExpressionTreeSimdValueLoop(struct sljit_compiler *compiler, const ExecutionExpressionIR &root,
                                               const SljitTypedExpressionTreeSimdPlan &plan);

//! A value of a fused projection's packed loop: its tree, element scale (2 or 3), and where its result's data pointer
//! is
struct SljitTypedExpressionTreeSimdProjection {
	const ExecutionExpressionIR *root = nullptr;
	sljit_s32 scale = 0;
	sljit_s32 result_operand = 0;
	sljit_sw result_operand_w = 0;
};

// Emits the packed loop of a fused projection: every group of `rows` rows (4, or 2 when every value is 64 bits wide)
// stores each value's lanes at row S1 of its result. Each value has a value plan
// (TryPlanSljitTypedExpressionTreeSimdValue) at its scale. Assumes the flat all-valid fast path context (S1 = first
// row, S2 = the rows' end, S5 = source_data_array) and reads a source through its hoisted data pointer register when it
// has one. Advances S1 past the last whole group.
void EmitSljitTypedExpressionTreeSimdProjectionLoop(struct sljit_compiler *compiler,
                                                    const vector<SljitTypedExpressionTreeSimdProjection> &values,
                                                    sljit_s32 rows,
                                                    const vector<SljitTypedExpressionTreeLoopHoist> *hoists);

// The vector registers the packed loops of `plan` hold at once: broadcast constants, the all-ones mask and the
// predicate's peak temporaries
idx_t SljitTypedExpressionTreeSimdMaskRegisterCount(const SljitTypedExpressionTreeSimdPlan &plan);

// Plan for a pure integer value expression (references, constants, add/sub/mul) at a
// required element width; used to gate SUM payloads (which must be values, not masks).
SljitTypedExpressionTreeSimdPlan TryPlanSljitTypedExpressionTreeSimdValue(const ExecutionExpressionIR &root,
                                                                          sljit_s32 want_scale);

//! An aggregate the packed aggregate loop updates for the rows the predicate keeps: a count, or a SUM of its payload at
//! its value width (the mask's, or 64 bits under a 32-bit mask on ARM64). A guard keeps only the rows it holds on too
//! (an aggregate FILTER, a CASE without an ELSE), and a NULL in one of null_refs skips a row the predicate keeps. The
//! frame slots hold the update's row count, its running sum and the sum's seen-a-value flag
struct SljitSimdPackedUpdate {
	optional_ptr<const ExecutionExpressionIR> guard;
	optional_ptr<const ExecutionExpressionIR> payload;
	vector<idx_t> null_refs;
	sljit_s32 scale = 0;
	sljit_sw count_offset = -1;
	sljit_sw sum_offset = -1;
	sljit_sw saw_value_offset = -1;
};

//! The masks the packed aggregate loop updates under: the predicate's, and the predicate's ANDed with a guard and the
//! validity of null_refs, one mask for all updates without a guard that skip the same NULLs. Each has its own count
struct SljitSimdUpdateMasks {
	struct UpdateMask {
		optional_ptr<const ExecutionExpressionIR> guard;
		vector<idx_t> null_refs;
	};
	vector<UpdateMask> masks;
	//! each update's mask, or INVALID_INDEX for the predicate's
	vector<idx_t> update_masks;
	bool counts_predicate = false;

	//! the vector registers the counts take, in two sets that alternate groups
	idx_t CountRegisters() const {
		return 2 * (masks.size() + (counts_predicate ? 1 : 0));
	}
};
//! nullable: whether the loop's rows may hold NULLs in the updates' null_refs
SljitSimdUpdateMasks PlanSljitSimdUpdateMasks(const vector<SljitSimdPackedUpdate> &updates, bool nullable);
//! The vector registers a loop over rows with NULLs holds beyond one over valid rows, its counts aside: the lane bits,
//! an update's mask beside the predicate's, and the valid lanes a mask takes
static constexpr idx_t SLJIT_SIMD_NULLABLE_UPDATE_REGISTERS = 3;

//! The columns in which a NULL keeps a packed mask from being TRUE: those a test reads (IS [NOT] NULL is TRUE or FALSE
//! at a NULL), those of any child of an AND, and those that every child of an OR has
vector<idx_t> SljitSimdRejectingColumns(const ExecutionExpressionIR &node);

//! The packed-lane loop of an ungrouped kernel's filter, its counts and its integer sums: per full lane group, each
//! mask of the updates counts its matches and masks its sums' payloads, which add into the sums' 64-bit lanes. plan is
//! the conjunction's of the predicate and every guard. Assumes the flat all-valid context (S1 = 0 on entry, S2 = count,
//! S5 = source_data_array), or with validity_refs, the predicate's rejecting columns, flat rows that may hold NULLs.
//! With updates_skip_nulls their updates' null_refs may hold some too. Advances S1 to the last full lane group; the
//! caller's scalar loop takes the tail. scratch_offset is a 16-byte, 16-aligned frame slot
void EmitSljitTypedExpressionTreeSimdAggregateLoop(struct sljit_compiler *compiler, SljitLoopKernel kernel,
                                                   const ExecutionExpressionIR &predicate,
                                                   const SljitTypedExpressionTreeSimdPlan &plan,
                                                   const vector<SljitSimdPackedUpdate> &updates,
                                                   sljit_sw scratch_offset, const vector<idx_t> *validity_refs,
                                                   bool updates_skip_nulls,
                                                   const vector<SljitTypedExpressionTreeLoopHoist> *hoists);

//! Per 4-bit lane mask: the passing lanes' offsets packed first, and how many pass
struct SljitSimdCompactTables {
	alignas(16) uint32_t offsets[16][4];
	uint8_t counts[16];
};
const SljitSimdCompactTables &GetSljitSimdCompactTables();
//! The vector registers EmitSljitTypedExpressionTreeSimdCompactLoop needs beyond the predicate's: the offsets, the
//! group's row and, over rows with NULLs, the lane bits and the valid lanes
static constexpr sljit_s32 SLJIT_SIMD_COMPACT_VECTOR_REGISTERS = 4;
//! The lane groups the select loop's uniform blocks take at once, and the vector registers they fold their masks in
static constexpr sljit_s32 SLJIT_SIMD_UNIFORM_BLOCK_GROUPS = 4;
static constexpr sljit_s32 SLJIT_SIMD_UNIFORM_BLOCK_VECTOR_REGISTERS = 2;
//! The groups a sampling compaction runs, and the most changes the rows may show in that sample while they still
//! count as clustered: a group whose state, holding a match or not, differs from the one before, and a mixed group
//! (some rows kept, some not). The hybrid loop's branches predict runs of uniform groups only; the end of a run
//! shows both changes
static constexpr idx_t SLJIT_SIMD_COMPACT_SAMPLE_GROUPS = 16;
static constexpr sljit_sw SLJIT_SIMD_COMPACT_CLUSTERED_CHANGES = 2;
// Appends the rows of each packed group the predicate keeps to output_selection at count, advancing count, with no
// branch that depends on the rows: a table indexed by the group's lane mask gives the passing lanes in order
// (`tables`, a register or a stack slot, holds GetSljitSimdCompactTables()). At random selectivities the hybrid loop's
// group classification and per-lane branches mispredict on most groups that hold a match; on clustered rows they
// predict well and skip empty groups for free. With sample_end_offset >= 0 the loop runs at most
// SLJIT_SIMD_COMPACT_SAMPLE_GROUPS groups and leaves in R4 the changes they showed
// (SLJIT_SIMD_COMPACT_CLUSTERED_CHANGES; the stack word there is scratch). Assumes flat rows, all valid
// unless nullable (nullable_capable). The output selection has room for the input's rows; advances S1 past the groups
// it ran.
void EmitSljitTypedExpressionTreeSimdCompactLoop(struct sljit_compiler *compiler, SljitLoopKernel kernel,
                                                 const ExecutionExpressionIR &predicate,
                                                 const SljitTypedExpressionTreeSimdPlan &plan,
                                                 sljit_s32 output_selection, sljit_s32 count, SljitOperand tables,
                                                 sljit_sw sample_end_offset = -1, bool nullable = false);

// Emits the hybrid packed-mask filter loop: the predicate mask for `lanes` rows is
// computed with packed SIMD, then `emit_matching_row` is invoked once per lane to
// emit the scalar work for a matching row (S1 holds that row's flat index; the
// callback must preserve S1/S2/S5 and may clobber R0-R4). S3/S4/S6 are
// callback-owned saved registers: the shared loop neither reads nor writes them.
// Used when the payloads have no packed form (arbitrary aggregate payload kinds). Uniform groups advance
// directly; mixed groups test a compact scalar mask without recomputing the
// predicate, so rejected lanes do not pay scalar predicate or payload work.
// Assumes the flat all-valid context; advances S1 to the last full lane group,
// and the caller's scalar fast loop handles the tail. `mask_offset` is a stack
// word that holds the mixed mask.
void EmitSljitTypedExpressionTreeSimdHybridFilterLoop(
    struct sljit_compiler *compiler, SljitLoopKernel kernel, const ExecutionExpressionIR &predicate,
    const SljitTypedExpressionTreeSimdPlan &plan, sljit_sw mask_offset, const std::function<void()> &emit_matching_row,
    const vector<idx_t> *validity_refs = nullptr, const vector<SljitTypedExpressionTreeLoopHoist> *hoists = nullptr);

} // namespace duckdb
