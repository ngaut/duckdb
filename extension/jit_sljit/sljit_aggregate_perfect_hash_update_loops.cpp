#include "sljit_aggregate_perfect_hash_update_codegen.hpp"

#include "sljit_aggregate_fused_codegen.hpp"
#include "sljit_aggregate_primitive_codegen.hpp"
#include "sljit_aggregate_perfect_hash_codegen.hpp"
#include "sljit_aggregate_perfect_hash_local_codegen.hpp"
#include "sljit_codegen_internal.hpp"
#include "sljit_codegen_util.hpp"
#include "sljit_loop_version.hpp"
#include "sljit_row_shape_loops.hpp"

#include "sljitLir.h"

#include <algorithm>
#include <functional>

namespace duckdb {

static sljit_s32 SljitPerfectHashGroupSelectionArrayBaseReg() {
	return GetSljitNativeVectorRegisterLayout().optional_invariant;
}

static void EmitSljitPerfectHashGroupSelectionArrayBase(struct sljit_compiler *compiler) {
	const auto group_selection_array_base = SljitPerfectHashGroupSelectionArrayBaseReg();
	if (group_selection_array_base == 0) {
		return;
	}
	sljit_emit_op1(compiler, SLJIT_MOV_P, group_selection_array_base, 0, SLJIT_MEM1(SLJIT_S0),
	               offsetof(SljitNativeVectorInput, group_sel_array));
}

struct SljitPerfectHashUpdateLoopOptions {
	bool reset_index = false;
	bool direct_logical_index = false;
	bool predicate_fast_path = false;
	bool all_valid = false;
	bool no_source_selection = false;
	const vector<SljitTypedExpressionTreeLoopHoist> *predicate_data_hoists = nullptr;
	bool load_fast_group_dictionary_runtime_array_base = false;
	SljitPerfectHashGroupLookupOptions group_lookup;
	bool load_common_selected_source_index = false;
	SljitPerfectHashPayloadUpdateOptions payload_update;
	//! the packed loop the rows run first where they branch on the predicate, leaving S1 at the first row it did not
	//! take. Its argument updates the row S1 as the loop does
	std::function<void(const std::function<void()> &emit_kept_row)> branching_prelude;
	//! whether the batch's sample already decided payload_update.guard_nulls
	bool nulls_sampled = false;
};

static void EmitSljitPerfectHashFastGroupDictionaryRuntimeArrayBase(struct sljit_compiler *compiler) {
	sljit_emit_op1(compiler, SLJIT_MOV_P, GetSljitPerfectHashRegisterLayout().state, 0, SLJIT_MEM1(SLJIT_S0),
	               offsetof(SljitNativeVectorInput, perfect_hash_dictionary_groups));
}

static void EmitSljitPerfectHashRowUpdate(const SljitPerfectHashFusedUpdateEmitContext &context,
                                          const SljitPerfectHashGroupLookupOptions &group_lookup,
                                          const SljitPerfectHashPayloadUpdateOptions &payload_update,
                                          bool load_common_selected_source_index) {
	auto compiler = context.compiler;
	D_ASSERT(group_lookup.group_marking == SljitPerfectHashGroupMarking::PER_ROW || payload_update.all_valid);
	EmitSljitPerfectHashGroupLookup(context, group_lookup);
	if (load_common_selected_source_index) {
		EmitLoadSljitCommonSelectedSourceIndex(compiler);
	}
	auto updates = payload_update;
	updates.states_marked_on_first_touch = group_lookup.group_marking == SljitPerfectHashGroupMarking::FIRST_TOUCH;
	EmitSljitPerfectHashPayloadUpdates(context, updates);
}

//! A sample's outcomes are the bits of one stack word, newest lowest: a branch on the outcome predicts where it rarely
//! differs from its value lag rows before for some lag from 1 to lags (runs, an outcome nearly always the same, or one
//! repeating with a short period): under one outcome in rare_in does. The sample holds at most 32 rows, fewer
//! pairs of them the longer the lag: a rule that takes some differences takes more random outcomes with every lag
struct SljitOutcomeRule {
	sljit_sw rare_in;
	sljit_sw lags;
	//! how many rows more a kept row counts: the rows without the branches cost more the more of them are kept
	sljit_sw kept_weight;
};
//! A row without the branches costs about as much as branches on an outcome that changes every fourteenth row, one with
//! a guarded extremum on one that changes every eighth
static constexpr SljitOutcomeRule SLJIT_ROW_OUTCOME_RULE {14, 16, 0};
static constexpr SljitOutcomeRule SLJIT_EXTREMUM_OUTCOME_RULE {8, 8, 0};
//! Lane groups that compact packed cost less, and the walk over the rows they keep adds to it: a sample that keeps few
//! rows branches only on an outcome that repeats throughout, one that keeps most of them past two differences too
static constexpr SljitOutcomeRule SLJIT_PACKED_OUTCOME_RULE {44, 12, 3};
static_assert(SLJIT_PREDICATE_SAMPLE_ROWS <= 32, "the outcome sample's bit counts cover 32 bits");

static void EmitSljitOutcomeSampleInit(struct sljit_compiler *compiler, sljit_sw offset) {
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_SP), offset, SLJIT_IMM, 0);
}

//! Appends the row's outcome in R2 (0 or 1); clobbers R0
static void EmitSljitOutcomeSampleRow(struct sljit_compiler *compiler, sljit_sw offset) {
	sljit_emit_op2(compiler, SLJIT_SHL, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_SP), offset, SLJIT_IMM, 1);
	sljit_emit_op2(compiler, SLJIT_OR, SLJIT_R0, 0, SLJIT_R0, 0, SLJIT_R2, 0);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_SP), offset, SLJIT_R0, 0);
}

//! R1 = the number of set bits of R1, a value below 2^32; clobbers R2
static void EmitSljitBitCount32(struct sljit_compiler *compiler) {
	sljit_emit_op2(compiler, SLJIT_LSHR, SLJIT_R2, 0, SLJIT_R1, 0, SLJIT_IMM, 1);
	sljit_emit_op2(compiler, SLJIT_AND, SLJIT_R2, 0, SLJIT_R2, 0, SLJIT_IMM, 0x55555555);
	sljit_emit_op2(compiler, SLJIT_SUB, SLJIT_R1, 0, SLJIT_R1, 0, SLJIT_R2, 0);
	sljit_emit_op2(compiler, SLJIT_LSHR, SLJIT_R2, 0, SLJIT_R1, 0, SLJIT_IMM, 2);
	sljit_emit_op2(compiler, SLJIT_AND, SLJIT_R2, 0, SLJIT_R2, 0, SLJIT_IMM, 0x33333333);
	sljit_emit_op2(compiler, SLJIT_AND, SLJIT_R1, 0, SLJIT_R1, 0, SLJIT_IMM, 0x33333333);
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R1, 0, SLJIT_R1, 0, SLJIT_R2, 0);
	sljit_emit_op2(compiler, SLJIT_LSHR, SLJIT_R2, 0, SLJIT_R1, 0, SLJIT_IMM, 4);
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R1, 0, SLJIT_R1, 0, SLJIT_R2, 0);
	sljit_emit_op2(compiler, SLJIT_AND, SLJIT_R1, 0, SLJIT_R1, 0, SLJIT_IMM, 0x0f0f0f0f);
	sljit_emit_op2(compiler, SLJIT_MUL, SLJIT_R1, 0, SLJIT_R1, 0, SLJIT_IMM, 0x01010101);
	sljit_emit_op2(compiler, SLJIT_LSHR, SLJIT_R1, 0, SLJIT_R1, 0, SLJIT_IMM, 24);
	sljit_emit_op2(compiler, SLJIT_AND, SLJIT_R1, 0, SLJIT_R1, 0, SLJIT_IMM, 0xff);
}

//! The jump taken where a branch on the sampled outcome predicts by the rule: R0 holds the sample's rows, each of which
//! counts at a lag if the sample has the row lag before it; clobbers R1 to R4
static sljit_jump *EmitSljitOutcomeSamplePredictsJump(struct sljit_compiler *compiler, sljit_sw offset,
                                                      const SljitOutcomeRule &rule) {
	// a lag's count is scaled from the pairs a whole sample holds at that lag to the sample's rows
	static constexpr sljit_sw SCALE = 64;
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R4, 0, SLJIT_IMM, SCALE * SLJIT_PREDICATE_SAMPLE_ROWS);
	for (sljit_sw lag = 1; lag <= rule.lags; lag++) {
		// the outcomes that differ from the one lag rows older: the oldest lag rows have none in the sample
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R1, 0, SLJIT_MEM1(SLJIT_SP), offset);
		sljit_emit_op2(compiler, SLJIT_LSHR, SLJIT_R3, 0, SLJIT_R1, 0, SLJIT_IMM, lag);
		sljit_emit_op2(compiler, SLJIT_XOR, SLJIT_R1, 0, SLJIT_R1, 0, SLJIT_R3, 0);
		sljit_emit_op2(compiler, SLJIT_SUB | SLJIT_SET_SIG_LESS, SLJIT_R3, 0, SLJIT_R0, 0, SLJIT_IMM, lag);
		sljit_emit_select(compiler, SLJIT_SIG_LESS, SLJIT_R3, SLJIT_IMM, 0, SLJIT_R3);
		sljit_emit_op2(compiler, SLJIT_SHL, SLJIT_R3, 0, SLJIT_IMM, 1, SLJIT_R3, 0);
		sljit_emit_op2(compiler, SLJIT_SUB, SLJIT_R3, 0, SLJIT_R3, 0, SLJIT_IMM, 1);
		sljit_emit_op2(compiler, SLJIT_AND, SLJIT_R1, 0, SLJIT_R1, 0, SLJIT_R3, 0);
		EmitSljitBitCount32(compiler);
		sljit_emit_op2(compiler, SLJIT_MUL, SLJIT_R1, 0, SLJIT_R1, 0, SLJIT_IMM,
		               SCALE * SLJIT_PREDICATE_SAMPLE_ROWS / (SLJIT_PREDICATE_SAMPLE_ROWS - lag));
		sljit_emit_select(compiler, SLJIT_LESS | SLJIT_COMPARE_SELECT, SLJIT_R4, SLJIT_R1, 0, SLJIT_R4);
	}
	sljit_emit_op2(compiler, SLJIT_MUL, SLJIT_R4, 0, SLJIT_R4, 0, SLJIT_IMM, rule.rare_in);
	if (rule.kept_weight > 0) {
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R1, 0, SLJIT_MEM1(SLJIT_SP), offset);
		EmitSljitBitCount32(compiler);
		sljit_emit_op2(compiler, SLJIT_MUL, SLJIT_R1, 0, SLJIT_R1, 0, SLJIT_IMM, rule.kept_weight);
		sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R0, 0, SLJIT_R0, 0, SLJIT_R1, 0);
	}
	sljit_emit_op2(compiler, SLJIT_MUL, SLJIT_R0, 0, SLJIT_R0, 0, SLJIT_IMM, SCALE);
	return sljit_emit_cmp(compiler, SLJIT_LESS, SLJIT_R4, 0, SLJIT_R0, 0);
}

//! Samples the outcome in R2, 0 or 1, that emit_outcome computes at each of the first SLJIT_PREDICATE_SAMPLE_ROWS rows
//! from S1, and leaves S1 and the count in S2 as they were. Returns the jump taken where a branch on it predicts.
//! batch_offset holds the batch's count and first row in two stack words, outcomes_offset the outcomes as bits
template <class EMIT_OUTCOME>
static sljit_jump *EmitSljitOutcomeSample(struct sljit_compiler *compiler, sljit_sw batch_offset,
                                          sljit_sw outcomes_offset, const SljitOutcomeRule &rule,
                                          EMIT_OUTCOME emit_outcome) {
	const auto count_offset = batch_offset;
	const auto start_offset = batch_offset + NumericCast<sljit_sw>(sizeof(sljit_sw));
	EmitSljitOutcomeSampleInit(compiler, outcomes_offset);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_SP), count_offset, SLJIT_S2, 0);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_SP), start_offset, SLJIT_S1, 0);
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R0, 0, SLJIT_S1, 0, SLJIT_IMM, SLJIT_PREDICATE_SAMPLE_ROWS);
	auto whole_batch = sljit_emit_cmp(compiler, SLJIT_GREATER_EQUAL, SLJIT_R0, 0, SLJIT_S2, 0);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_S2, 0, SLJIT_R0, 0);
	sljit_set_label(whole_batch, sljit_emit_label(compiler));
	vector<sljit_jump *> sample_done;
	auto sample_loop = EmitSljitRowLoopHead(compiler, sample_done);
	emit_outcome();
	EmitSljitOutcomeSampleRow(compiler, outcomes_offset);
	sljit_set_label(EmitSljitRowLoopLatchExit(compiler, sample_loop, sample_done), sljit_emit_label(compiler));
	sljit_emit_op2(compiler, SLJIT_SUB, SLJIT_R0, 0, SLJIT_S1, 0, SLJIT_MEM1(SLJIT_SP), start_offset);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_S1, 0, SLJIT_MEM1(SLJIT_SP), start_offset);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_S2, 0, SLJIT_MEM1(SLJIT_SP), count_offset);
	return EmitSljitOutcomeSamplePredictsJump(compiler, outcomes_offset, rule);
}

//! Samples each outcome that emit_outcome computes for one of the sampled: rows that branch on all of them predict only
//! where every one does (EmitSljitOutcomeSamplePredictsJump). Returns the jumps of the ones that do not, and runs on
//! where all do
template <class SAMPLED, class EMIT_OUTCOME>
static vector<sljit_jump *> EmitSljitOutcomeSamples(struct sljit_compiler *compiler, sljit_sw batch_offset,
                                                    sljit_sw outcomes_offset, const SljitOutcomeRule &rule,
                                                    const vector<SAMPLED> &sampled, EMIT_OUTCOME emit_outcome) {
	vector<sljit_jump *> varies;
	for (auto &entry : sampled) {
		auto predicts =
		    EmitSljitOutcomeSample(compiler, batch_offset, outcomes_offset, rule, [&]() { emit_outcome(entry); });
		varies.push_back(sljit_emit_jump(compiler, SLJIT_JUMP));
		sljit_set_label(predicts, sljit_emit_label(compiler));
	}
	return varies;
}

//! SljitPerfectHashFusedUpdatePlan::null_sample_offset: a loop over rows that may be NULL
static bool SljitPerfectHashLoopSamplesNulls(const SljitPerfectHashFusedUpdateEmitContext &context,
                                             const SljitPerfectHashUpdateLoopOptions &options) {
	return context.null_sample_offset >= 0 && !options.nulls_sampled && !options.payload_update.all_valid;
}

//! SljitPerfectHashFusedUpdatePlan::guard_sample_offset: a loop whose rows run guarded, without a predicate
static bool SljitPerfectHashLoopSamplesGuard(const SljitPerfectHashFusedUpdateEmitContext &context,
                                             const SljitPerfectHashUpdateLoopOptions &options) {
	return context.guard_sample_offset >= 0 && !context.predicate && !options.payload_update.branch_guards &&
	       (options.payload_update.fast_path || options.payload_update.all_valid);
}

//! SljitPerfectHashFusedUpdatePlan::predicate_sample_offset
static bool SljitPerfectHashLoopCompactsRows(const SljitPerfectHashFusedUpdateEmitContext &context) {
	return context.predicate_sample_offset >= 0 && context.predicate;
}

//! The shape of the batches whose payloads a loop reads as the options say
static SljitRowShape SljitPerfectHashLoopShape(const SljitPerfectHashPayloadUpdateOptions &options) {
	const bool valid = options.all_valid;
	if (options.fast_path) {
		return valid ? SljitRowShape::FLAT_VALID : SljitRowShape::FLAT_NULLABLE;
	}
	if (options.no_source_selection) {
		return valid ? SljitRowShape::LOGICAL_VALID : SljitRowShape::LOGICAL_NULLABLE;
	}
	return valid ? SljitRowShape::SELECTED_VALID : SljitRowShape::SELECTED_NULLABLE;
}

static sljit_jump *EmitSljitPerfectHashUpdateLoop(const SljitPerfectHashFusedUpdateEmitContext &context,
                                                  const SljitPerfectHashUpdateLoopOptions &options) {
	auto compiler = context.compiler;
	if (options.reset_index) {
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_S1, 0, SLJIT_IMM, 0);
	}
	if (SljitPerfectHashLoopSamplesNulls(context, options)) {
		const auto outcomes_offset = context.null_sample_offset + NumericCast<sljit_sw>(2 * sizeof(sljit_sw));
		// each source has a branch of its own
		auto varies = EmitSljitOutcomeSamples(
		    compiler, context.null_sample_offset, outcomes_offset, SLJIT_ROW_OUTCOME_RULE,
		    SljitPerfectHashNullGuardedSources(context), [&](idx_t source_index) {
			    EmitLoadFusedAggregateExecuteIndex(compiler, options.direct_logical_index);
			    EmitSljitPerfectHashSourcesValid(context, options.payload_update, {source_index});
		    });
		auto rows = options;
		rows.reset_index = false;
		rows.nulls_sampled = true;
		vector<sljit_jump *> done {EmitSljitPerfectHashUpdateLoop(context, rows)};
		SetSljitJumpLabels(varies, sljit_emit_label(compiler));
		rows.payload_update.guard_nulls = true;
		done.push_back(EmitSljitPerfectHashUpdateLoop(context, rows));
		SetSljitJumpLabels(done, sljit_emit_label(compiler));
		return sljit_emit_jump(compiler, SLJIT_JUMP);
	}
	auto group_lookup = options.group_lookup;
	// a payload of rows with NULLs reads its values once it tested its sources; a computed key tests its own
	group_lookup.expression_fast_path = options.payload_update.fast_path && !options.payload_update.null_rows;
	group_lookup.expression_all_valid = options.payload_update.all_valid;
	// the payloads read their rows through the common selection the row loads after the lookup: a group expression,
	// evaluated before that load, resolves each source's selection itself
	group_lookup.expression_no_source_selection =
	    (options.payload_update.no_source_selection || options.payload_update.null_rows) &&
	    !options.load_common_selected_source_index;
	group_lookup.expression_data_hoists = options.payload_update.payload_data_hoists;
	auto emit_row_start = [&]() {
		EmitLoadFusedAggregateExecuteIndex(compiler, options.direct_logical_index);
	};
	auto emit_array_bases = [&]() {
		if (options.load_fast_group_dictionary_runtime_array_base) {
			EmitSljitPerfectHashFastGroupDictionaryRuntimeArrayBase(compiler);
		}
	};
	auto emit_outcome = [&](const ExecutionExpressionIR &condition) {
		EmitSljitPerfectHashOutcome(context, condition, options.predicate_fast_path, options.all_valid,
		                            options.no_source_selection, options.predicate_data_hoists);
	};
	const bool samples_guard = SljitPerfectHashLoopSamplesGuard(context, options);
	auto emit_loop_mark = [&](const SljitPerfectHashPayloadUpdateOptions &payload_update, bool guarded) {
		const auto mode = guarded ? SljitRowLoopMode::GUARDED : SljitRowLoopMode::BRANCHING;
		const auto shape = static_cast<idx_t>(SljitPerfectHashLoopShape(payload_update));
		EmitSljitLoopMark(compiler, {SljitLoopKernel::PERFECT_HASH_AGGREGATE, SljitRowLoopVersion(shape, mode)});
	};
	auto emit_rows = [&](const SljitPerfectHashPayloadUpdateOptions &payload_update) {
		emit_loop_mark(payload_update, payload_update.guard_nulls || (samples_guard && !payload_update.branch_guards));
		if (options.branching_prelude) {
			options.branching_prelude([&]() {
				emit_row_start();
				EmitSljitPerfectHashRowUpdate(context, group_lookup, payload_update,
				                              options.load_common_selected_source_index);
			});
		}
		auto emit_row = [&]() {
			emit_row_start();
			auto predicate_skip_jumps =
			    EmitSljitPerfectHashPredicateSkipJumps(context, options.predicate_fast_path, options.all_valid,
			                                           options.no_source_selection, options.predicate_data_hoists);
			emit_array_bases();
			EmitSljitPerfectHashRowUpdate(context, group_lookup, payload_update,
			                              options.load_common_selected_source_index);
			EmitSljitPerfectHashPredicateSkipLabel(compiler, predicate_skip_jumps);
		};
		if (context.interleave_offset >= 0) {
			EmitSljitRowStreams(compiler, context.interleave_offset, emit_row);
		}
		vector<sljit_jump *> done;
		auto loop = EmitSljitRowLoopHead(compiler, done);
		emit_row();
		return EmitSljitRowLoopLatchExit(compiler, loop, done);
	};
	auto emit_branching_rows = [&]() {
		return emit_rows(options.payload_update);
	};
	if (samples_guard) {
		// the batch's first rows count how often the shared guard changes from one row to the next: rarely, and the
		// guarded payloads branch on it
		auto &payload_update = options.payload_update;
		const auto outcomes_offset = context.guard_sample_offset + NumericCast<sljit_sw>(2 * sizeof(sljit_sw));
		auto branching = EmitSljitOutcomeSample(
		    compiler, context.guard_sample_offset, outcomes_offset, SLJIT_EXTREMUM_OUTCOME_RULE, [&]() {
			    emit_row_start();
			    EmitSljitPerfectHashOutcome(context, *context.shared_guard, payload_update.fast_path,
			                                payload_update.all_valid, payload_update.no_source_selection,
			                                payload_update.payload_data_hoists);
		    });
		vector<sljit_jump *> done {emit_rows(payload_update)};
		sljit_set_label(branching, sljit_emit_label(compiler));
		auto branching_update = payload_update;
		branching_update.branch_guards = true;
		done.push_back(emit_rows(branching_update));
		SetSljitJumpLabels(done, sljit_emit_label(compiler));
		return sljit_emit_jump(compiler, SLJIT_JUMP);
	}
	if (!SljitPerfectHashLoopCompactsRows(context)) {
		return emit_branching_rows();
	}
	// the batch's first rows count how often the outcome changes from one row to the next, and how often the first
	// branch of a conjunction does: rarely (runs, an outcome that is nearly always the same) and every row branches on
	// them, which predicts. A flat loop whose predicate packs compacts whole lane groups first
	const bool flat_nullable = options.no_source_selection && !options.all_valid;
	const bool packed_compaction =
	    context.compact_simd_plan.supported && options.direct_logical_index &&
	    (flat_nullable ? context.compact_simd_plan.nullable_capable : options.predicate_fast_path && options.all_valid);
	const auto word = NumericCast<sljit_sw>(sizeof(sljit_sw));
	const auto end_offset = context.predicate_sample_offset + 2 * word;
	const auto tables_offset = context.predicate_sample_offset + 3 * word;
	const auto outcomes_offset = context.predicate_sample_offset + 4 * word;
	const auto cursor = context.compact_cursor;
	vector<reference<const ExecutionExpressionIR>> sampled {*context.predicate};
	// a loop that evaluates the predicate packed branches on its outcome alone, one that goes row by row on the first
	// conjunct's too
	if (!options.branching_prelude && SljitTypedExpressionTreeFoldsConjunction(*context.predicate)) {
		sampled.push_back(*context.predicate->children[0]);
	}
	const auto &rule = packed_compaction ? SLJIT_PACKED_OUTCOME_RULE : SLJIT_ROW_OUTCOME_RULE;
	auto varies = EmitSljitOutcomeSamples(compiler, context.predicate_sample_offset, outcomes_offset, rule, sampled,
	                                      [&](const ExecutionExpressionIR &condition) {
		                                      emit_row_start();
		                                      emit_outcome(condition);
	                                      });
	auto branching = sljit_emit_jump(compiler, SLJIT_JUMP);
	SetSljitJumpLabels(varies, sljit_emit_label(compiler));

	// else the rows it keeps are appended to the selection, their loop positions with no branch on the outcome: whole
	// lane groups packed, then four rows an iteration (the selection's end slot holds the last position a whole
	// iteration starts at, plus one)
	sljit_get_local_base(compiler, cursor, 0, context.compact_selection_offset);
	if (packed_compaction) {
		sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_MEM1(SLJIT_SP), tables_offset, SLJIT_IMM,
		               reinterpret_cast<sljit_sw>(&GetSljitSimdCompactTables()));
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_S4, 0, SLJIT_IMM, 0);
		EmitSljitTypedExpressionTreeSimdCompactLoop(compiler, SljitLoopKernel::PERFECT_HASH_AGGREGATE,
		                                            *context.predicate, context.compact_simd_plan, cursor, SLJIT_S4,
		                                            SljitOperand::Stack(tables_offset), -1, flat_nullable);
		sljit_emit_op2(compiler, SLJIT_SHL, SLJIT_R0, 0, SLJIT_S4, 0, SLJIT_IMM, 2);
		sljit_emit_op2(compiler, SLJIT_ADD, cursor, 0, cursor, 0, SLJIT_R0, 0);
	}
	auto emit_compact_row = [&]() {
		emit_row_start();
		emit_outcome(*context.predicate);
		sljit_emit_op1(compiler, SLJIT_MOV32, SLJIT_MEM1(cursor), 0, SLJIT_S1, 0);
		sljit_emit_op2(compiler, SLJIT_SHL, SLJIT_R2, 0, SLJIT_R2, 0, SLJIT_IMM, 2);
		sljit_emit_op2(compiler, SLJIT_ADD, cursor, 0, cursor, 0, SLJIT_R2, 0);
	};
	static constexpr sljit_sw COMPACT_UNROLL = 4;
	sljit_emit_op2(compiler, SLJIT_SUB, SLJIT_R0, 0, SLJIT_S2, 0, SLJIT_IMM, COMPACT_UNROLL - 1);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_SP), end_offset, SLJIT_R0, 0);
	auto no_whole_iteration = sljit_emit_cmp(compiler, SLJIT_SIG_GREATER_EQUAL, SLJIT_S1, 0, SLJIT_R0, 0);
	auto unrolled_loop = EmitSljitLoopHeadLabel(compiler);
	for (sljit_sw row = 0; row < COMPACT_UNROLL; row++) {
		emit_compact_row();
		sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_S1, 0, SLJIT_S1, 0, SLJIT_IMM, 1);
	}
	sljit_set_label(sljit_emit_cmp(compiler, SLJIT_SIG_LESS, SLJIT_S1, 0, SLJIT_MEM1(SLJIT_SP), end_offset),
	                unrolled_loop);
	sljit_set_label(no_whole_iteration, sljit_emit_label(compiler));
	vector<sljit_jump *> compact_done;
	auto compact_loop = EmitSljitRowLoopHead(compiler, compact_done);
	emit_compact_row();
	sljit_set_label(EmitSljitRowLoopLatchExit(compiler, compact_loop, compact_done), sljit_emit_label(compiler));
	// then the updates walk the selection, each row at its loop position
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_SP), end_offset, cursor, 0);
	sljit_get_local_base(compiler, cursor, 0, context.compact_selection_offset);
	vector<sljit_jump *> done;
	done.push_back(sljit_emit_cmp(compiler, SLJIT_GREATER_EQUAL, cursor, 0, SLJIT_MEM1(SLJIT_SP), end_offset));
	emit_loop_mark(options.payload_update, true);
	auto walk_loop = EmitSljitLoopHeadLabel(compiler);
	sljit_emit_op1(compiler, SLJIT_MOV_U32, SLJIT_S1, 0, SLJIT_MEM1(cursor), 0);
	emit_row_start();
	emit_array_bases();
	EmitSljitPerfectHashRowUpdate(context, group_lookup, options.payload_update,
	                              options.load_common_selected_source_index);
	sljit_emit_op2(compiler, SLJIT_ADD, cursor, 0, cursor, 0, SLJIT_IMM, sizeof(sel_t));
	sljit_set_label(sljit_emit_cmp(compiler, SLJIT_LESS, cursor, 0, SLJIT_MEM1(SLJIT_SP), end_offset), walk_loop);
	done.push_back(sljit_emit_jump(compiler, SLJIT_JUMP));
	sljit_set_label(branching, sljit_emit_label(compiler));
	done.push_back(emit_branching_rows());
	SetSljitJumpLabels(done, sljit_emit_label(compiler));
	return sljit_emit_jump(compiler, SLJIT_JUMP);
}

static SljitPerfectHashGroupLookupOptions
SljitPerfectHashDirectGroupLookupOptions(const SljitPerfectHashFusedUpdateEmitContext &context);
static SljitPerfectHashPayloadUpdateOptions
SljitPerfectHashPayloadUpdateOptionsForLoop(bool fast_path, bool all_valid, bool no_source_selection,
                                            const vector<SljitTypedExpressionTreeLoopHoist> *payload_data_hoists);

static SljitPerfectHashGroupLookupOptions
SljitPerfectHashDirectGroupLookupOptions(const SljitPerfectHashFusedUpdateEmitContext &context) {
	SljitPerfectHashGroupLookupOptions result;
	result.materialize_state_pointer = !context.dense_reduction_plan.Ready();
	result.group_marking = context.valid_row_group_marking;
	result.direct_group_index = true;
	return result;
}

static SljitPerfectHashGroupLookupOptions
SljitPerfectHashSelectedGroupLookupOptions(const SljitPerfectHashFusedUpdateEmitContext &context) {
	SljitPerfectHashGroupLookupOptions result;
	result.materialize_state_pointer = !context.dense_reduction_plan.Ready();
	result.group_marking = context.valid_row_group_marking;
	return result;
}

static SljitPerfectHashPayloadUpdateOptions
SljitPerfectHashPayloadUpdateOptionsForLoop(bool fast_path, bool all_valid, bool no_source_selection,
                                            const vector<SljitTypedExpressionTreeLoopHoist> *payload_data_hoists) {
	SljitPerfectHashPayloadUpdateOptions result;
	result.fast_path = fast_path;
	result.all_valid = all_valid;
	result.no_source_selection = no_source_selection;
	result.payload_data_hoists = payload_data_hoists;
	return result;
}

//! Loads the key registers of a loop whose keys are all selected, with their dictionary contribution maps when the
//! loop caches contributions, for its lookup to read
static void EmitSljitPerfectHashAllSelectedGroupKeys(struct sljit_compiler *compiler,
                                                     const SljitPerfectHashFusedUpdatePlan &update_plan,
                                                     bool contributions, SljitPerfectHashGroupLookupOptions &lookup) {
	EmitSljitPerfectHashGroupSelectionArrayBase(compiler);
	EmitLoadSljitPerfectHashGroupKeySelections(compiler, update_plan.group_key_registers, contributions);
	lookup.group_key_selections_loaded = true;
}

static SljitPerfectHashUpdateLoopOptions SljitPerfectHashDictionaryGroupLoopOptions(
    const SljitPerfectHashFusedUpdateEmitContext &context, const SljitPerfectHashFusedUpdatePlan &update_plan,
    const vector<SljitTypedExpressionTreeLoopHoist> *data_hoists, bool payload_uses_common_selection) {
	SljitPerfectHashUpdateLoopOptions result;
	result.reset_index = true;
	result.direct_logical_index = true;
	result.all_valid = true;
	result.predicate_data_hoists = data_hoists;
	const auto &registers = GetSljitPerfectHashRegisterLayout();
	// the rows read the runtime array only for the contribution maps no key register holds
	const auto &keys = update_plan.group_key_registers;
	const bool maps_in_registers = std::all_of(
	    keys.begin(), keys.end(), [](const SljitPerfectHashGroupKeyRegisters &key) { return key.contributions != 0; });
	result.load_fast_group_dictionary_runtime_array_base = registers.has_dedicated_state && !maps_in_registers;
	result.group_lookup = SljitPerfectHashSelectedGroupLookupOptions(context);
	result.group_lookup.group_selection_all_present = true;
	result.group_lookup.use_dictionary_group_contributions = true;
	result.group_lookup.group_sel_array_base_reg = SljitPerfectHashGroupSelectionArrayBaseReg();
	result.group_lookup.group_dictionary_runtime_array_base_reg =
	    result.load_fast_group_dictionary_runtime_array_base ? registers.state : 0;
	result.load_common_selected_source_index = payload_uses_common_selection;
	result.payload_update =
	    SljitPerfectHashPayloadUpdateOptionsForLoop(false, true, payload_uses_common_selection, data_hoists);
	return result;
}

// The packed-predicate hybrid loop emits this body once per matching lane: load the selected execute index,
// re-establish the dictionary runtime array base the packed loop may have clobbered, and update the row through the
// fast expression path.
static void EmitSljitPerfectHashSimdLaneRowUpdate(const SljitPerfectHashFusedUpdateEmitContext &context,
                                                  SljitPerfectHashGroupLookupOptions lookup,
                                                  const SljitPerfectHashPayloadUpdateOptions &payload_update,
                                                  const vector<SljitTypedExpressionTreeLoopHoist> *data_hoists,
                                                  bool load_dictionary_runtime_array_base) {
	EmitLoadFusedAggregateExecuteIndex(context.compiler, true);
	if (load_dictionary_runtime_array_base) {
		EmitSljitPerfectHashFastGroupDictionaryRuntimeArrayBase(context.compiler);
	}
	lookup.expression_fast_path = true;
	lookup.expression_all_valid = true;
	lookup.expression_data_hoists = data_hoists;
	EmitSljitPerfectHashRowUpdate(context, lookup, payload_update, false);
}

static sljit_jump *EmitSljitPerfectHashFlatFastLoop(const SljitPerfectHashFusedUpdateEmitContext &context,
                                                    const SljitPerfectHashFusedUpdatePlan &update_plan,
                                                    const vector<SljitTypedExpressionTreeLoopHoist> *data_hoists) {
	auto compiler = context.compiler;
	SljitPerfectHashUpdateLoopOptions loop_options;
	loop_options.direct_logical_index = true;
	loop_options.predicate_fast_path = true;
	loop_options.all_valid = true;
	loop_options.predicate_data_hoists = data_hoists;
	loop_options.group_lookup = SljitPerfectHashDirectGroupLookupOptions(context);
	loop_options.payload_update = SljitPerfectHashPayloadUpdateOptionsForLoop(true, true, false, data_hoists);
	if (update_plan.predicate_simd_plan.supported) {
		loop_options.branching_prelude = [&](const std::function<void()> &emit_kept_row) {
			EmitSljitTypedExpressionTreeSimdHybridFilterLoop(compiler, SljitLoopKernel::PERFECT_HASH_AGGREGATE,
			                                                 *context.predicate, update_plan.predicate_simd_plan,
			                                                 update_plan.predicate_simd_mask_offset, emit_kept_row);
		};
	}
	return EmitSljitPerfectHashUpdateLoop(context, loop_options);
}

// Flat rows with valid group keys whose payload sources may be NULL. Group and state flags are set per row: a state
// whose payloads were all NULL keeps its flag unset.
static vector<sljit_jump *>
EmitSljitPerfectHashNullCheckedLoop(const SljitPerfectHashFusedUpdateEmitContext &context,
                                    const SljitPerfectHashFusedUpdatePlan &update_plan,
                                    const vector<SljitTypedExpressionTreeLoopHoist> *data_hoists) {
	auto compiler = context.compiler;
	const auto &registers = GetSljitNativeVectorRegisterLayout();
	if (registers.HasOptionalInvariant()) {
		// the source validity array
		sljit_emit_op1(compiler, SLJIT_MOV_P, registers.optional_invariant, 0, SLJIT_MEM1(SLJIT_S0),
		               offsetof(SljitNativeVectorInput, source_validity_array));
	}
	// flat rows: the predicate and a computed key read their sources' validity (a NULL key takes the NULL group); a
	// payload skips its update on a NULL source
	SljitPerfectHashUpdateLoopOptions loop_options;
	loop_options.reset_index = true;
	loop_options.direct_logical_index = true;
	loop_options.no_source_selection = true;
	loop_options.predicate_data_hoists = data_hoists;
	loop_options.group_lookup = SljitPerfectHashDirectGroupLookupOptions(context);
	loop_options.group_lookup.group_marking = SljitPerfectHashGroupMarking::PER_ROW;
	loop_options.payload_update = SljitPerfectHashPayloadUpdateOptionsForLoop(true, false, false, data_hoists);
	loop_options.payload_update.null_rows = true;
	if (update_plan.predicate_simd_plan.supported) {
		loop_options.branching_prelude = [&](const std::function<void()> &emit_kept_row) {
			// a batch whose NULLs are the payloads' alone tests its rows as one without NULLs
			const auto &rejecting_refs = update_plan.predicate_simd_plan.rejecting_refs;
			auto predicate_nulls = EmitSljitSourceNullsJumps(compiler, rejecting_refs);
			auto emit_packed = [&](const vector<idx_t> *validity_refs) {
				EmitSljitTypedExpressionTreeSimdHybridFilterLoop(compiler, SljitLoopKernel::PERFECT_HASH_AGGREGATE,
				                                                 *context.predicate, update_plan.predicate_simd_plan,
				                                                 update_plan.predicate_simd_mask_offset, emit_kept_row,
				                                                 validity_refs);
			};
			emit_packed(nullptr);
			auto packed_done = sljit_emit_jump(compiler, SLJIT_JUMP);
			SetSljitJumpLabels(predicate_nulls, sljit_emit_label(compiler));
			emit_packed(&rejecting_refs);
			sljit_set_label(packed_done, sljit_emit_label(compiler));
		};
	}
	return {EmitSljitPerfectHashUpdateLoop(context, loop_options)};
}

//! The dictionary loops run only when every group key caches dictionary contributions; other plans omit them
static bool SljitPerfectHashGroupsCacheDictionaryContributions(const vector<SljitPerfectHashGroupPlan> &groups) {
	for (auto &group : groups) {
		if (!SljitPerfectHashGroupKeyCachesDictionaryContributions(group.expression_kind,
		                                                           group.string_compress_target_size)) {
			return false;
		}
	}
	return !groups.empty();
}

static sljit_jump *
EmitSljitPerfectHashFlatPayloadDictionaryGroupLoop(const SljitPerfectHashFusedUpdateEmitContext &context,
                                                   const SljitPerfectHashFusedUpdatePlan &update_plan,
                                                   const vector<SljitTypedExpressionTreeLoopHoist> *data_hoists) {
	auto compiler = context.compiler;
	auto loop_options = SljitPerfectHashDictionaryGroupLoopOptions(context, update_plan, data_hoists, false);
	EmitSljitPerfectHashAllSelectedGroupKeys(compiler, update_plan, true, loop_options.group_lookup);
	loop_options.reset_index = false;
	loop_options.predicate_fast_path = true;
	loop_options.predicate_data_hoists = data_hoists;
	loop_options.payload_update = SljitPerfectHashPayloadUpdateOptionsForLoop(true, true, false, data_hoists);
	if (update_plan.predicate_simd_plan.supported) {
		EmitSljitTypedExpressionTreeSimdHybridFilterLoop(
		    compiler, SljitLoopKernel::PERFECT_HASH_AGGREGATE, *context.predicate, update_plan.predicate_simd_plan,
		    update_plan.predicate_simd_mask_offset, [&]() {
			    EmitSljitPerfectHashSimdLaneRowUpdate(context, loop_options.group_lookup, loop_options.payload_update,
			                                          data_hoists,
			                                          loop_options.load_fast_group_dictionary_runtime_array_base);
		    });
	}
	return EmitSljitPerfectHashUpdateLoop(context, loop_options);
}

static sljit_jump *
EmitSljitPerfectHashFlatPayloadSelectedGroupLoop(const SljitPerfectHashFusedUpdateEmitContext &context,
                                                 const SljitPerfectHashFusedUpdatePlan &update_plan,
                                                 const vector<SljitTypedExpressionTreeLoopHoist> *data_hoists) {
	auto compiler = context.compiler;
	SljitPerfectHashUpdateLoopOptions loop_options;
	loop_options.direct_logical_index = true;
	loop_options.predicate_fast_path = true;
	loop_options.all_valid = true;
	loop_options.predicate_data_hoists = data_hoists;
	loop_options.group_lookup = SljitPerfectHashSelectedGroupLookupOptions(context);
	EmitSljitPerfectHashAllSelectedGroupKeys(compiler, update_plan, false, loop_options.group_lookup);
	loop_options.group_lookup.group_selection_all_present = true;
	loop_options.group_lookup.group_sel_array_base_reg = SljitPerfectHashGroupSelectionArrayBaseReg();
	loop_options.payload_update = SljitPerfectHashPayloadUpdateOptionsForLoop(true, true, false, data_hoists);
	if (update_plan.predicate_simd_plan.supported) {
		EmitSljitTypedExpressionTreeSimdHybridFilterLoop(
		    compiler, SljitLoopKernel::PERFECT_HASH_AGGREGATE, *context.predicate, update_plan.predicate_simd_plan,
		    update_plan.predicate_simd_mask_offset, [&]() {
			    EmitSljitPerfectHashSimdLaneRowUpdate(context, loop_options.group_lookup, loop_options.payload_update,
			                                          data_hoists, false);
		    });
	}
	return EmitSljitPerfectHashUpdateLoop(context, loop_options);
}

void EmitSljitPerfectHashFusedUpdateLoops(const SljitPerfectHashFusedUpdateEmitContext &context,
                                          const SljitPerfectHashFusedUpdatePlan &update_plan) {
	auto compiler = context.compiler;
	const auto data_hoists = update_plan.source_data_hoists.empty() ? nullptr : &update_plan.source_data_hoists;

	struct sljit_jump *fast_done = nullptr;
	const bool dictionary_groups = SljitPerfectHashGroupsCacheDictionaryContributions(context.group_plans);
	struct sljit_jump *flat_payload_dictionary_group_done = nullptr;
	struct sljit_jump *flat_payload_selected_group_done = nullptr;
	struct sljit_jump *logical_fast_done = nullptr;
	struct sljit_jump *common_source_dictionary_group_fast_done = nullptr;
	struct sljit_jump *selected_source_dictionary_group_fast_done = nullptr;
	struct sljit_jump *common_selected_group_present_fast_done = nullptr;
	struct sljit_jump *common_selected_fast_done = nullptr;
	struct sljit_jump *selected_fast_done = nullptr;
	vector<sljit_jump *> null_checked_exits;
	struct sljit_jump *flat_nullable_done = nullptr;
	struct sljit_jump *use_nullable_group_loop = nullptr;
	struct sljit_jump *use_partially_selected_group_loop = nullptr;

	if (update_plan.codegen_plan.fast_path_supported) {
		sljit_emit_op1(compiler, SLJIT_MOV_U8, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
		               offsetof(SljitNativeVectorInput, expression_tree_flat_all_valid));
		auto use_generic_loop = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0);
		sljit_emit_op1(compiler, SLJIT_MOV_U8, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
		               offsetof(SljitNativeVectorInput, perfect_hash_group_flat_all_valid));
		auto use_selected_group_loop = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0);
		fast_done = EmitSljitPerfectHashFlatFastLoop(context, update_plan, data_hoists);

		sljit_set_label(use_selected_group_loop, sljit_emit_label(compiler));
		sljit_emit_op1(compiler, SLJIT_MOV_U8, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
		               offsetof(SljitNativeVectorInput, perfect_hash_group_all_valid));
		use_nullable_group_loop = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0);
		if (dictionary_groups) {
			sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
			               offsetof(SljitNativeVectorInput, perfect_hash_dictionary_groups));
			auto use_uncached_selected_group_loop = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0);
			flat_payload_dictionary_group_done =
			    EmitSljitPerfectHashFlatPayloadDictionaryGroupLoop(context, update_plan, data_hoists);
			sljit_set_label(use_uncached_selected_group_loop, sljit_emit_label(compiler));
		}
		sljit_emit_op1(compiler, SLJIT_MOV_U8, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
		               offsetof(SljitNativeVectorInput, group_selection_all_present));
		use_partially_selected_group_loop = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0);
		flat_payload_selected_group_done =
		    EmitSljitPerfectHashFlatPayloadSelectedGroupLoop(context, update_plan, data_hoists);

		auto generic_loop_label = sljit_emit_label(compiler);
		sljit_set_label(use_generic_loop, generic_loop_label);
		sljit_emit_op1(compiler, SLJIT_MOV_U8, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
		               offsetof(SljitNativeVectorInput, perfect_hash_inputs_all_valid));
		auto use_generic_selected_loop = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0);
		sljit_emit_op1(compiler, SLJIT_MOV_U8, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
		               offsetof(SljitNativeVectorInput, perfect_hash_inputs_flat_no_selection));
		auto use_source_selected_loop = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0);

		SljitPerfectHashUpdateLoopOptions loop_options;
		loop_options.reset_index = true;
		loop_options.all_valid = true;
		loop_options.no_source_selection = true;
		loop_options.predicate_data_hoists = data_hoists;
		loop_options.group_lookup = SljitPerfectHashDirectGroupLookupOptions(context);
		loop_options.payload_update = SljitPerfectHashPayloadUpdateOptionsForLoop(false, true, true, data_hoists);
		logical_fast_done = EmitSljitPerfectHashUpdateLoop(context, loop_options);

		sljit_set_label(use_source_selected_loop, sljit_emit_label(compiler));
		sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
		               offsetof(SljitNativeVectorInput, source_common_sel));
		auto use_per_source_selected_loop = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0);
		if (dictionary_groups) {
			sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R1, 0, SLJIT_MEM1(SLJIT_S0),
			               offsetof(SljitNativeVectorInput, perfect_hash_dictionary_groups));
			auto use_decoded_common_group_loop = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R1, 0, SLJIT_IMM, 0);
			loop_options = SljitPerfectHashDictionaryGroupLoopOptions(context, update_plan, data_hoists, true);
			EmitSljitPerfectHashAllSelectedGroupKeys(compiler, update_plan, true, loop_options.group_lookup);
			common_source_dictionary_group_fast_done = EmitSljitPerfectHashUpdateLoop(context, loop_options);
			sljit_set_label(use_decoded_common_group_loop, sljit_emit_label(compiler));
		}
		sljit_emit_op1(compiler, SLJIT_MOV_U8, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
		               offsetof(SljitNativeVectorInput, group_selection_all_present));
		auto use_nullable_common_selected_loop = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0);

		loop_options = SljitPerfectHashUpdateLoopOptions();
		loop_options.reset_index = true;
		loop_options.direct_logical_index = true;
		loop_options.all_valid = true;
		loop_options.predicate_data_hoists = data_hoists;
		loop_options.group_lookup = SljitPerfectHashSelectedGroupLookupOptions(context);
		EmitSljitPerfectHashAllSelectedGroupKeys(compiler, update_plan, false, loop_options.group_lookup);
		loop_options.group_lookup.group_selection_all_present = true;
		loop_options.group_lookup.group_sel_array_base_reg = SljitPerfectHashGroupSelectionArrayBaseReg();
		loop_options.load_common_selected_source_index = true;
		loop_options.payload_update = SljitPerfectHashPayloadUpdateOptionsForLoop(false, true, true, data_hoists);
		common_selected_group_present_fast_done = EmitSljitPerfectHashUpdateLoop(context, loop_options);

		sljit_set_label(use_nullable_common_selected_loop, sljit_emit_label(compiler));
		loop_options = SljitPerfectHashUpdateLoopOptions();
		loop_options.reset_index = true;
		loop_options.direct_logical_index = true;
		loop_options.all_valid = true;
		loop_options.predicate_data_hoists = data_hoists;
		loop_options.group_lookup = SljitPerfectHashSelectedGroupLookupOptions(context);
		loop_options.load_common_selected_source_index = true;
		loop_options.payload_update = SljitPerfectHashPayloadUpdateOptionsForLoop(false, true, true, data_hoists);
		common_selected_fast_done = EmitSljitPerfectHashUpdateLoop(context, loop_options);

		sljit_set_label(use_per_source_selected_loop, sljit_emit_label(compiler));
		if (dictionary_groups) {
			sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
			               offsetof(SljitNativeVectorInput, perfect_hash_dictionary_groups));
			auto use_decoded_per_source_group_loop = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0);
			loop_options = SljitPerfectHashDictionaryGroupLoopOptions(context, update_plan, data_hoists, false);
			EmitSljitPerfectHashAllSelectedGroupKeys(compiler, update_plan, true, loop_options.group_lookup);
			selected_source_dictionary_group_fast_done = EmitSljitPerfectHashUpdateLoop(context, loop_options);
			sljit_set_label(use_decoded_per_source_group_loop, sljit_emit_label(compiler));
		}
		loop_options = SljitPerfectHashUpdateLoopOptions();
		loop_options.reset_index = true;
		loop_options.all_valid = true;
		loop_options.predicate_data_hoists = data_hoists;
		loop_options.group_lookup = SljitPerfectHashSelectedGroupLookupOptions(context);
		loop_options.payload_update = SljitPerfectHashPayloadUpdateOptionsForLoop(false, true, false, data_hoists);
		selected_fast_done = EmitSljitPerfectHashUpdateLoop(context, loop_options);

		auto generic_selected_loop_label = sljit_emit_label(compiler);
		sljit_set_label(use_generic_selected_loop, generic_selected_loop_label);
		sljit_set_label(use_nullable_group_loop, generic_selected_loop_label);
		sljit_set_label(use_partially_selected_group_loop, generic_selected_loop_label);

		// Flat inputs with nullable group keys or payloads: every input is read at the row's position, and validity
		// is checked as in the generic loop. Group flags are set per row: a group whose payloads were all NULL keeps
		// its states unset.
		sljit_emit_op1(compiler, SLJIT_MOV_U8, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
		               offsetof(SljitNativeVectorInput, perfect_hash_inputs_flat_no_selection));
		auto inputs_selected = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0);
		if (update_plan.null_checked_loop) {
			sljit_emit_op1(compiler, SLJIT_MOV_U8, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
			               offsetof(SljitNativeVectorInput, perfect_hash_group_all_valid));
			auto groups_nullable = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0);
			null_checked_exits = EmitSljitPerfectHashNullCheckedLoop(context, update_plan, data_hoists);
			sljit_set_label(groups_nullable, sljit_emit_label(compiler));
		}
		loop_options = SljitPerfectHashUpdateLoopOptions();
		loop_options.reset_index = true;
		loop_options.direct_logical_index = true;
		loop_options.no_source_selection = true;
		loop_options.predicate_data_hoists = data_hoists;
		loop_options.group_lookup.check_group_validity = true;
		loop_options.group_lookup.materialize_state_pointer = !update_plan.dense_reduction_plan.Ready();
		loop_options.group_lookup.direct_group_index = true;
		loop_options.payload_update = SljitPerfectHashPayloadUpdateOptionsForLoop(false, false, true, data_hoists);
		flat_nullable_done = EmitSljitPerfectHashUpdateLoop(context, loop_options);
		auto generic_label = sljit_emit_label(compiler);
		sljit_set_label(inputs_selected, generic_label);
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_S1, 0, SLJIT_IMM, 0);
	}

	SljitPerfectHashUpdateLoopOptions loop_options;
	loop_options.group_lookup.check_group_validity = true;
	loop_options.group_lookup.materialize_state_pointer = !update_plan.dense_reduction_plan.Ready();
	loop_options.payload_update = SljitPerfectHashPayloadUpdateOptionsForLoop(false, false, false, data_hoists);
	auto done = EmitSljitPerfectHashUpdateLoop(context, loop_options);

	auto done_label = sljit_emit_label(compiler);
	if (fast_done) {
		sljit_set_label(fast_done, done_label);
	}
	if (flat_payload_dictionary_group_done) {
		sljit_set_label(flat_payload_dictionary_group_done, done_label);
	}
	if (flat_payload_selected_group_done) {
		sljit_set_label(flat_payload_selected_group_done, done_label);
	}
	if (logical_fast_done) {
		sljit_set_label(logical_fast_done, done_label);
	}
	if (common_source_dictionary_group_fast_done) {
		sljit_set_label(common_source_dictionary_group_fast_done, done_label);
	}
	if (selected_source_dictionary_group_fast_done) {
		sljit_set_label(selected_source_dictionary_group_fast_done, done_label);
	}
	if (common_selected_group_present_fast_done) {
		sljit_set_label(common_selected_group_present_fast_done, done_label);
	}
	if (common_selected_fast_done) {
		sljit_set_label(common_selected_fast_done, done_label);
	}
	if (selected_fast_done) {
		sljit_set_label(selected_fast_done, done_label);
	}
	SetSljitJumpLabels(null_checked_exits, done_label);
	if (flat_nullable_done) {
		sljit_set_label(flat_nullable_done, done_label);
	}
	sljit_set_label(done, done_label);
}

} // namespace duckdb
