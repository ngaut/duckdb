//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_aggregate_perfect_hash_update_codegen.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_aggregate_payload_descriptor.hpp"
#include "sljit_aggregate_perfect_hash_codegen.hpp"
#include "sljit_aggregate_typed_payload_codegen.hpp"
#include "sljit_typed_expression_plan.hpp"
#include "sljit_typed_expression_simd_codegen.hpp"

namespace duckdb {

struct SljitPerfectHashFusedUpdateEmitContext {
	struct sljit_compiler *compiler;
	const ExecutionExpressionIR *predicate;
	const vector<SljitNativeRegionExpressionPlan> &payloads;
	const vector<ExecutionRegionAggregateInput> &aggregates;
	const vector<SljitPerfectHashGroupPlan> &group_plans;
	const ExecutionRegionAggregateContract &contract;
	const SljitFusedAggregateCodegenPlan &codegen_plan;
	const SljitDensePerfectHashAggregateReductionPlan &dense_reduction_plan;
	vector<SljitPerfectHashFirstTouchSite> &first_touch_sites;
	vector<SljitArithmeticOverflowSite> &overflows;
	vector<sljit_jump *> &group_out_of_range;
	idx_t perfect_hash_group_count;
	sljit_sw state_pointer_offset;
	sljit_sw group_index_offset;
	sljit_sw binary_shared_value_offset;
	bool dedicated_state_register;
	sljit_s32 state_pointer_reg;
	sljit_s32 reduction_state_reg;
	//! How the loops whose payload rows are valid mark their groups
	SljitPerfectHashGroupMarking valid_row_group_marking;
	//! Stack slot of a guarded sum's mask, or -1 when the fast rows branch on the payloads that may skip them
	sljit_sw guard_offset;
	//! SljitPerfectHashFusedUpdatePlan::shared_guard and guard_sample_offset
	const ExecutionExpressionIR *shared_guard;
	sljit_sw guard_sample_offset;
	//! SljitPerfectHashFusedUpdatePlan::null_sample_offset and null_guarded
	sljit_sw null_sample_offset;
	const vector<bool> &null_guarded;
	//! SljitPerfectHashFusedUpdatePlan::predicate_sample_offset, compact_selection_offset, compact_cursor and
	//! compact_simd_plan
	sljit_sw predicate_sample_offset;
	sljit_sw compact_selection_offset;
	sljit_s32 compact_cursor;
	const SljitTypedExpressionTreeSimdPlan &compact_simd_plan;
	//! SljitPerfectHashFusedUpdatePlan::table_registers, loaded when the kernel enters
	const SljitPerfectHashTableRegisters &table_registers;
	//! SljitPerfectHashFusedUpdatePlan::group_key_registers: their data pointers loaded when the kernel enters
	const vector<SljitPerfectHashGroupKeyRegisters> &group_key_registers;
	//! SljitPerfectHashFusedUpdatePlan::slot_hoists
	const vector<SljitTypedExpressionTreeLoopHoist> &slot_hoists;
	//! SljitPerfectHashFusedUpdatePlan::interleave_offset
	sljit_sw interleave_offset;
};

struct SljitPerfectHashGroupLookupOptions {
	bool check_group_validity = false;
	bool materialize_state_pointer = false;
	//! FIRST_TOUCH and DEFERRED only for rows whose payload values are valid: a state is then set as soon as its group
	//! is, and the witness counts every row
	SljitPerfectHashGroupMarking group_marking = SljitPerfectHashGroupMarking::PER_ROW;
	bool direct_group_index = false;
	bool expression_fast_path = false;
	bool expression_all_valid = false;
	bool expression_no_source_selection = false;
	bool group_selection_all_present = false;
	bool use_dictionary_group_contributions = false;
	sljit_s32 group_sel_array_base_reg = 0;
	sljit_s32 group_dictionary_runtime_array_base_reg = 0;
	//! Whether the loop loaded the keys' selections (and, with use_dictionary_group_contributions, their contribution
	//! maps) into their registers
	bool group_key_selections_loaded = false;
	const vector<SljitTypedExpressionTreeLoopHoist> *expression_data_hoists = nullptr;
};

struct SljitPerfectHashPayloadUpdateOptions {
	bool fast_path = false;
	bool all_valid = false;
	bool no_source_selection = false;
	//! Flat rows whose payload sources may be NULL (SljitPerfectHashFusedUpdatePlan::null_checked_loop): a payload
	//! skips its update when one of its sources is NULL. The source validity array must be in the native vector
	//! layout's optional invariant register.
	bool null_rows = false;
	//! The group lookup marks the states set on the group's first touch: the updates leave the flags alone
	bool states_marked_on_first_touch = false;
	//! The guarded payloads branch on their guard instead (SljitPerfectHashFusedUpdatePlan::guard_sample_offset)
	bool branch_guards = false;
	//! Rows that may be NULL update the null_guarded payloads by their sources' validity instead of branching on it
	//! (SljitPerfectHashFusedUpdatePlan::null_sample_offset)
	bool guard_nulls = false;
	const vector<SljitTypedExpressionTreeLoopHoist> *payload_data_hoists = nullptr;
};

struct SljitPerfectHashFusedUpdatePlan {
	vector<SljitPerfectHashGroupPlan> group_plans;
	SljitFusedAggregateCodegenPlan codegen_plan;
	SljitDensePerfectHashAggregateReductionPlan dense_reduction_plan;
	//! Every aggregate's state is a count or a sum, whose set flag the first touch of its group can set: the table
	//! marks the groups by a witness when every valid row updates one aggregate, the first touch marks them otherwise
	SljitPerfectHashGroupMarking valid_row_group_marking = SljitPerfectHashGroupMarking::PER_ROW;
	SljitPerfectHashGroupWitness group_witness;
	SljitTypedExpressionTreeSimdPlan predicate_simd_plan;
	//! The sources every loop reads through a register holding the data pointer, and the stack slots of the string
	//! matches' dictionary results, loaded when the kernel enters
	vector<SljitTypedExpressionTreeLoopHoist> source_data_hoists;
	//! The string matches the kernel reads dictionary results for, numbered as SljitNativeVectorInput::string_matches
	vector<SljitStringMatch> string_matches;
	//! SljitCombinedSourceFacts::match_only_sources over the kernel's sources
	vector<bool> string_match_only_sources;
	//! The hoists in stack slots, which the generic loops read too: they read every source through its own selection
	//! instead of a data pointer register
	vector<SljitTypedExpressionTreeLoopHoist> slot_hoists;
	idx_t perfect_hash_group_count = 0;
	sljit_sw local_size = 0;
	sljit_sw state_pointer_offset = -1;
	sljit_sw group_index_offset = -1;
	sljit_sw binary_shared_value_offset = -1;
	sljit_sw predicate_simd_mask_offset = -1;
	//! Every payload that may skip a fast row is a COUNT, a 64-bit sum, or a MIN or MAX of an INTEGER or BIGINT, of
	//! CASE WHEN c THEN v END whose v cannot raise an error: the fast rows update them without a branch (a COUNT adds
	//! c, a sum adds v masked by -c, kept in this stack slot, and ORs c into its set flag, an extremum keeps v or its
	//! value by c). -1 otherwise
	sljit_sw guard_offset = -1;
	//! Without a predicate, the guard every guarded payload shares (an aggregate FILTER, CASE WHEN g THEN v END) when
	//! one of them is a MIN or MAX: a loop whose rows run guarded samples a batch's first SLJIT_PREDICATE_SAMPLE_ROWS
	//! rows' g, and branches on the guard where a branch predicts (it rarely differs from its value one to eight rows
	//! before, in under one row in eight); the rows still reach their groups, which a FILTER keeps. Three stack words
	//! at guard_sample_offset: the batch's count and first row, then the sample's outcomes as bits. -1 (and nullptr)
	//! when the guarded rows run guarded throughout
	const ExecutionExpressionIR *shared_guard = nullptr;
	sljit_sw guard_sample_offset = -1;
	//! Every payload that may skip a row for a NULL in its sources is a COUNT, a 64-bit sum, or a MIN or MAX of an
	//! INTEGER or BIGINT, of a value that evaluates on whatever bits a NULL holds: null_guarded names them. A loop over
	//! rows that may be NULL samples where a batch's first rows have a NULL in each of their sources, and where a
	//! branch on one would mispredict it updates them as guarded payloads, their sources' validity the guard. Four
	//! stack words: those of guard_sample_offset, then the guard's mask. -1 (and empty) when the rows branch
	sljit_sw null_sample_offset = -1;
	vector<bool> null_guarded;
	//! A loop with a predicate samples a batch's first SLJIT_PREDICATE_SAMPLE_ROWS rows (a NULL outcome rejects a row):
	//! where the outcome rarely differs from its value one to eight rows before, in under one row in four (runs, an
	//! outcome nearly always the same, short periods), the rows branch on it, which predicts; else the rows it keeps
	//! are appended to the stack selection at compact_selection_offset without a branch on it, and the row updates then
	//! walk that selection, compact_cursor holding the walk's position; a flat loop whose predicate packs four lanes
	//! (compact_simd_plan) appends whole lane groups first. Five stack words at predicate_sample_offset: the batch's
	//! count and first row, the selection's end, the lane groups' compaction tables, then the sample's outcomes as
	//! bits. -1 (and 0) when the loops branch
	sljit_sw predicate_sample_offset = -1;
	//! Where the order the rows update their states in is invisible -- integer states, and no expression raises an
	//! error naming its row's operands -- the rows run in SLJIT_ROW_STREAMS streams a batch's share
	//! apart: consecutive rows of a key run update one state, which chains their updates through memory, while rows
	//! a share apart update different states. Two stack words: a stream's row count and the first stream's end. -1
	//! when the rows run in order
	sljit_sw interleave_offset = -1;
	sljit_sw compact_selection_offset = -1;
	sljit_s32 compact_cursor = 0;
	SljitTypedExpressionTreeSimdPlan compact_simd_plan;
	//! Flat batches whose payload sources hold NULLs run a fast loop: every payload is NULL where one of its sources is
	//! (SljitTypedExpressionTreeIsNullOnNullSource: a payload skips its update on a NULL source, then runs as a valid
	//! row would, guarded included) and the predicate decides NULL as FALSE
	bool null_checked_loop = false;
	bool dedicated_state_register = false;
	bool dedicated_reduction_state_register = false;
	//! The registers every loop keeps the table's invariants in. No loop resumes after a helper call, so these are the
	//! scratch registers past the loop protocol's, then saved ones. group_flags holds the array the valid rows' marking
	//! reads, which the loops that mark otherwise load themselves
	SljitPerfectHashTableRegisters table_registers;
	//! Per group key, the registers its data pointer, selection and contribution map are held in
	//! (SljitPerfectHashGroupKeyRegisters)
	vector<SljitPerfectHashGroupKeyRegisters> group_key_registers;
	sljit_s32 state_pointer_reg = SLJIT_S4;
	sljit_s32 reduction_state_reg = SLJIT_S4;
	sljit_s32 saved_register_count = 0;
	sljit_s32 scratch_register_count = 5;
};

bool TryBuildSljitPerfectHashFusedUpdatePlan(
    const ExecutionExpressionIR *predicate, const vector<SljitNativeRegionExpressionPlan> &payloads,
    const vector<ExecutionRegionAggregateInput> &aggregates, const vector<ExecutionRegionGroupInput> &groups,
    const vector<SljitNativeRegionExpressionPlan> &group_expressions, const ExecutionRegionAggregateContract &contract,
    const vector<bool> &source_not_null, const vector<Value> &source_min_values, const vector<Value> &source_max_values,
    SljitPerfectHashFusedUpdatePlan &result, string &error);

void EmitSljitPerfectHashFusedUpdateLoops(const SljitPerfectHashFusedUpdateEmitContext &context,
                                          const SljitPerfectHashFusedUpdatePlan &update_plan);
void EmitSljitPerfectHashGroupLookup(const SljitPerfectHashFusedUpdateEmitContext &context,
                                     const SljitPerfectHashGroupLookupOptions &options);
void EmitSljitPerfectHashPayloadUpdates(const SljitPerfectHashFusedUpdateEmitContext &context,
                                        const SljitPerfectHashPayloadUpdateOptions &options);
vector<sljit_jump *>
EmitSljitPerfectHashPredicateSkipJumps(const SljitPerfectHashFusedUpdateEmitContext &context, bool fast_path,
                                       bool all_valid, bool no_source_selection,
                                       const vector<SljitTypedExpressionTreeLoopHoist> *predicate_data_hoists);
//! The predicate's outcome, 0 or 1, into R2, read as the index flags say: a NULL outcome is 0
void EmitSljitPerfectHashPredicateValue(const SljitPerfectHashFusedUpdateEmitContext &context, bool fast_path,
                                        bool all_valid, bool no_source_selection,
                                        const vector<SljitTypedExpressionTreeLoopHoist> *predicate_data_hoists);
//! SljitPerfectHashFusedUpdatePlan::shared_guard's outcome, 0 or 1, into R2, read as the index flags say: a NULL
//! outcome is 0
void EmitSljitPerfectHashGuardValue(const SljitPerfectHashFusedUpdateEmitContext &context, bool fast_path,
                                    bool all_valid, bool no_source_selection,
                                    const vector<SljitTypedExpressionTreeLoopHoist> *data_hoists);
//! The sources of the null-guarded payloads
vector<idx_t> SljitPerfectHashNullGuardedSources(const SljitPerfectHashFusedUpdateEmitContext &context);
//! Whether no source is NULL at the row, 0 or 1, into R2, read as the options say. Clobbers R0, R1 and R3, and S4 where
//! the sources have selections
void EmitSljitPerfectHashSourcesValid(const SljitPerfectHashFusedUpdateEmitContext &context,
                                      const SljitPerfectHashPayloadUpdateOptions &options,
                                      const vector<idx_t> &sources);
void EmitSljitPerfectHashPredicateSkipLabel(struct sljit_compiler *compiler,
                                            const vector<sljit_jump *> &predicate_skip_jumps);
void EmitLoadSljitCommonSelectedSourceIndex(struct sljit_compiler *compiler);
//! The key's value in R2 as its share of the group index: offset past the NULL group and its minimum, shifted to its
//! bits
void EmitSljitPerfectHashNormalizeGroupContribution(struct sljit_compiler *compiler,
                                                    const SljitPerfectHashGroupPlan &group,
                                                    bool fuse_nonempty_string_compress_bias);

} // namespace duckdb
