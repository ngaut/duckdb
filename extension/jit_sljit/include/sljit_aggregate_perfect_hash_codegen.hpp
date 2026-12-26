//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_aggregate_perfect_hash_codegen.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_aggregate_payload_descriptor.hpp"
#include "sljit_codegen_internal.hpp"
#include "sljit_codegen_util.hpp"
#include "sljit_region_plan.hpp"

#include "duckdb/common/constants.hpp"
#include "duckdb/execution/execution_region_ir.hpp"

namespace duckdb {

constexpr idx_t SLJIT_LOCAL_PERFECT_HASH_MAX_GROUPS = 16;
constexpr sljit_sw SLJIT_STRING_T_SHIFT = 4;

struct SljitDensePerfectHashAggregateReductionLane {
	sljit_sw lower_offset = -1;
	sljit_sw upper_offset = -1;
	sljit_sw saw_offset = -1;
	sljit_sw count_offset = -1;
	bool value_always_seen = false;
	bool batch_lower_never_overflows = false;
};

struct SljitDensePerfectHashAggregateReductionPlan {
	idx_t group_count = 0;
	idx_t count_seen_lane = DConstants::INVALID_INDEX;
	sljit_sw state_rows_offset = -1;
	sljit_sw state_row_shift = 0;
	sljit_sw group_seen_offset = -1;
	vector<SljitDensePerfectHashAggregateReductionLane> lanes;

	bool Ready() const {
		return group_count > 0;
	}
};

//! A row update that leaves its group's flags to the first touch of the group: the row branches out of line, to the
//! block that marks the group and its states set, when the group's states are not yet marked
struct SljitPerfectHashFirstTouchSite {
	sljit_jump *first_touch = nullptr;
	sljit_label *resume = nullptr;
};

struct SljitPerfectHashGroupPlan {
	SljitNativeRegionExpressionKind expression_kind = SljitNativeRegionExpressionKind::REFERENCE;
	SljitNativeIntegerKind integer_kind = SljitNativeIntegerKind::INT64;
	unique_ptr<ExecutionExpressionIR> expression_tree;
	vector<idx_t> expression_tree_source_indices;
	//! a computed key that may be evaluated once per entry of its column (SljitGroupKeyEvaluatesPerEntry)
	bool evaluates_per_entry = false;
	idx_t source_index = DConstants::INVALID_INDEX;
	idx_t string_compress_target_size = 0;
	//! what the key a column holds subtracts from the column's value: a compressed key's minimum
	int64_t column_offset = 0;
	int64_t minimum = 0;
	idx_t shift = 0;
};

//! How a row update marks its group and its states set
enum class SljitPerfectHashGroupMarking : uint8_t {
	//! every row stores its group's flag and its sums' set flags
	PER_ROW,
	//! a group's first row marks the group and its states, out of line
	FIRST_TOUCH,
	//! rows store only their sums' set flags: the table marks every group whose witness state is nonzero before it
	//! combines (SljitPerfectHashGroupWitness)
	DEFERRED
};

//! Registers a loop keeps the perfect-hash table's invariants in; an invariant without one is loaded from the input on
//! every row. Each row stores to a random state, so a load after it waits on that store's address unless held here
struct SljitPerfectHashTableRegisters {
	sljit_s32 state_base = 0;
	//! The flag array of the group lookup: the marked states when it marks them on a group's first touch, the set
	//! groups when every row marks its group
	sljit_s32 group_flags = 0;
	sljit_s32 tuple_size = 0;
	//! Holds 1, the value a row stores into its group's flag and its sums' set flags
	sljit_s32 one = 0;
};

//! Registers the loops keep a group key's invariants in; 0 where none was left
struct SljitPerfectHashGroupKeyRegisters {
	//! The key's data pointer, loaded when the kernel enters
	sljit_s32 data = 0;
	//! The key's selection, loaded by the loops whose keys all have one
	sljit_s32 selection = 0;
	//! The key's dictionary contribution map, loaded by the loops that cache contributions; they read the key's data
	//! only for a new dictionary entry, from the input, so the map may take the data register
	sljit_s32 contributions = 0;
};

enum class SljitFusedAggregateGroupIndexMode : uint8_t { LOGICAL, SELECTED_NULLABLE, SELECTED_PRESENT };

//! The kind a perfect-hash group key of this type loads as, when the generated lookup reads it
bool TryGetSljitPerfectHashGroupIntegerKind(const LogicalType &type, SljitNativeIntegerKind &kind);
//! A group key whose value is one column's: the column, casts of it that keep every value, or its compression into
//! the key's unsigned type. Sets the column the lookup reads, the kind of its values and what the key subtracts
bool SljitTryReadPerfectHashGroupColumn(const SljitNativeRegionExpressionPlan &expr,
                                        const ExecutionRegionGroupInput &group, idx_t &source_index,
                                        SljitNativeIntegerKind &kind, int64_t &column_offset);
//! Whether a computed key reads one column and cannot fail: its value over a dictionary's entries, each evaluated once,
//! stands for its value over the rows
bool SljitGroupKeyEvaluatesPerEntry(const SljitNativeRegionExpressionPlan &expr);
//! Whether the key is a typed expression the lookup evaluates, not the value of a column it reads
bool SljitGroupExpressionIsComputed(const SljitNativeRegionExpressionPlan &expr,
                                    const ExecutionRegionGroupInput &group);

bool TryBuildSljitPerfectHashGroupPlans(const vector<ExecutionRegionGroupInput> &groups,
                                        const vector<SljitNativeRegionExpressionPlan> &group_expressions,
                                        const ExecutionRegionAggregateContract &contract,
                                        vector<SljitPerfectHashGroupPlan> &result);
bool SljitCanPrecomputePerfectHashStringGroupOffset(const vector<SljitPerfectHashGroupPlan> &groups);
//! The row loop's expressions besides its payloads: the typed group keys and the predicate
vector<reference<const ExecutionExpressionIR>>
SljitPerfectHashRowExpressions(const vector<SljitPerfectHashGroupPlan> &groups, const ExecutionExpressionIR *predicate);
void EmitSljitPerfectHashSetOutputGroup(struct sljit_compiler *compiler, sljit_s32 group_index_reg,
                                        const SljitPerfectHashTableRegisters &table);
void EmitSljitPerfectHashStatePointer(struct sljit_compiler *compiler, sljit_s32 group_index_reg, sljit_s32 target_reg,
                                      const SljitPerfectHashTableRegisters &table);
//! Loads the invariants the registers hold, for a loop whose lookup marks its groups so
void EmitLoadSljitPerfectHashTableRegisters(struct sljit_compiler *compiler,
                                            const SljitPerfectHashTableRegisters &table,
                                            SljitPerfectHashGroupMarking marking);
//! Loads each key's data pointer into its register
void EmitLoadSljitPerfectHashGroupKeyData(struct sljit_compiler *compiler,
                                          const vector<SljitPerfectHashGroupKeyRegisters> &keys);
//! Loads each key's selection into its register, and its dictionary contribution map when contributions is set. The
//! input's keys must all be selected, and its dictionary groups ready for the contribution maps
void EmitLoadSljitPerfectHashGroupKeySelections(struct sljit_compiler *compiler,
                                                const vector<SljitPerfectHashGroupKeyRegisters> &keys,
                                                bool contributions);
//! Loads the key's source row into target_reg; a SELECTED_PRESENT key reads its selection from selection_reg when set
void EmitLoadFusedAggregateGroupSourceIndex(
    struct sljit_compiler *compiler, idx_t group_idx, sljit_s32 target_reg,
    SljitFusedAggregateGroupIndexMode mode = SljitFusedAggregateGroupIndexMode::SELECTED_NULLABLE,
    sljit_s32 group_sel_array_base_reg = 0, sljit_s32 selection_reg = 0);
//! Makes value_reg, the key's part of the group index read at index_reg, 0 where the key is NULL: its NULL group's
//! part. Takes no branch on the row's validity, as NULLs in no order would mispredict it. Clobbers R0 and R3
void EmitSljitPerfectHashMaskNullGroup(struct sljit_compiler *compiler, idx_t group_idx, sljit_s32 index_reg,
                                       sljit_s32 value_reg);
//! Loads the key's value at index_reg into target_reg, from the data pointer in data_reg (0: read from the input)
void EmitLoadFusedAggregateGroupData(struct sljit_compiler *compiler, idx_t group_idx,
                                     const SljitPerfectHashGroupPlan &group, sljit_s32 index_reg, sljit_s32 target_reg,
                                     sljit_s32 data_reg, bool use_precomputed_string_offset = false,
                                     bool fuse_nonempty_string_compress_bias = false);

vector<bool> BuildSljitAggregatePayloadNotNull(const vector<SljitNativeRegionExpressionPlan> &payloads,
                                               const vector<ExecutionRegionAggregateInput> &aggregates,
                                               const vector<bool> &source_not_null);
bool TryBuildSljitDensePerfectHashAggregateReductionPlan(const vector<SljitAggregatePayloadDescriptor> &descriptors,
                                                         const ExecutionRegionAggregateContract &contract,
                                                         const vector<bool> &payloads_not_null,
                                                         const vector<bool> &batch_lower_never_overflows,
                                                         sljit_sw &local_size,
                                                         SljitDensePerfectHashAggregateReductionPlan &result);
bool SljitPerfectHashStatesMarkableOnFirstTouch(const vector<ExecutionRegionAggregateInput> &aggregates);
vector<bool> BuildSljitDensePerfectHashLowerNeverOverflows(const vector<SljitNativeRegionExpressionPlan> &payloads,
                                                           const vector<ExecutionRegionAggregateInput> &aggregates,
                                                           const vector<Value> &source_min_values,
                                                           const vector<Value> &source_max_values);
void EmitZeroSljitDensePerfectHashAggregateReduction(struct sljit_compiler *compiler,
                                                     const SljitDensePerfectHashAggregateReductionPlan &plan);
void EmitMarkSljitDensePerfectHashGroupSeen(struct sljit_compiler *compiler,
                                            const SljitDensePerfectHashAggregateReductionPlan &plan,
                                            sljit_s32 group_index_reg);
void EmitSljitPerfectHashReductionStatePointer(struct sljit_compiler *compiler,
                                               const SljitDensePerfectHashAggregateReductionPlan &plan,
                                               sljit_s32 reduction_index_reg, sljit_s32 state_pointer_reg);
void EmitSljitPerfectHashJumpIfFirstTouch(struct sljit_compiler *compiler, sljit_s32 group_index_reg,
                                          const SljitPerfectHashTableRegisters &table,
                                          vector<SljitPerfectHashFirstTouchSite> &sites);
void EmitSljitDensePerfectHashIncrementCount(struct sljit_compiler *compiler,
                                             const SljitDensePerfectHashAggregateReductionLane &lane,
                                             sljit_s32 state_pointer_reg);
void EmitSljitDensePerfectHashAccumulate(struct sljit_compiler *compiler,
                                         const SljitDensePerfectHashAggregateReductionLane &lane,
                                         AggregatePrimitiveUpdateKind kind, sljit_s32 state_pointer_reg,
                                         sljit_s32 value_reg);
void EmitSljitDensePerfectHashAggregateReductionCommit(
    struct sljit_compiler *compiler, const SljitDensePerfectHashAggregateReductionPlan &reduction_plan,
    const vector<SljitAggregatePayloadDescriptor> &payload_descriptors,
    const ExecutionRegionAggregateContract &contract);
void EmitSljitPerfectHashFirstTouchBlocks(struct sljit_compiler *compiler,
                                          const vector<SljitPerfectHashFirstTouchSite> &sites,
                                          const vector<SljitAggregatePayloadDescriptor> &payload_descriptors,
                                          const ExecutionRegionAggregateContract &contract);

} // namespace duckdb
