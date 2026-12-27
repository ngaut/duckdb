//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_aggregate_run_carried_codegen.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_aggregate_payload_descriptor.hpp"
#include "sljit_codegen_internal.hpp"
#include "sljit_region_plan.hpp"

#include <functional>

namespace duckdb {

//! A lane whose run's state the run loop carries in registers: its value (lower and upper words of a HUGEINT), its row
//! count (an average's), or its DOUBLE value, and its set flag
struct SljitRunCarriedLane {
	//! false: the registers ran out, or the update is no single word's, and each row updates the state in memory
	bool carried = false;
	sljit_s32 value = 0;
	sljit_s32 upper = 0;
	sljit_s32 count = 0;
	sljit_s32 double_value = 0;
	//! the state's set flag, for an update that has one
	sljit_s32 set = 0;
	//! the payload column's data, for a row that reads it at one index with the others, where a register was left
	sljit_s32 data = 0;
	//! a computed payload whose update an outcome decides instead of branches on what may skip the row
	bool by_outcome = false;
	//! a payload whose update an outcome can decide where the batch's NULLs would mispredict a branch
	bool nulls_by_outcome = false;
	//! a computed payload that may skip a row without NULLs
	bool skips_valid_rows = false;
	sljit_sw state_offset = 0;
};

//! How the run loop reads a batch's payloads: at S1 (FLAT, no NULLs; FLAT_NULLABLE), at S3, the row S1 of the selection
//! all sources share (COMMON_SELECTED), or each through its own selection at S3, the row S1 (SELECTED). S5 holds the
//! data array and the seventh saved register the validity array
enum class SljitRunCarriedRowShape : uint8_t { FLAT, FLAT_NULLABLE, COMMON_SELECTED, SELECTED };

//! What the run loop's row does for the lanes that do more than take a valid column value into registers; each may
//! clobber R0 to R4, FR0 and FR1
struct SljitRunCarriedLaneEmitters {
	//! updates the state at S4 with a lane that is not carried
	std::function<void(idx_t lane_idx, SljitRunCarriedRowShape shape)> emit_state_update;
	//! R2 = the lane's value, a DOUBLE's as its bits; the jumps leave a row that does not update the lane. A lane by
	//! outcome takes the value the row's bits give, NULL or not
	std::function<void(idx_t lane_idx, SljitRunCarriedRowShape shape, bool by_outcome, vector<sljit_jump *> &skips)>
	    emit_value;
	//! R2 = 1 where the row updates the lane, else 0
	std::function<void(idx_t lane_idx, SljitRunCarriedRowShape shape)> emit_outcome;
	//! a stack slot for the outcome's mask
	sljit_sw mask_offset = 0;
};

//! Plans the registers that carry each lane's run state, from R5 and FR2 up, above the saved_count saved registers the
//! kernel enters with; false when a lane is not carried
bool PlanSljitRunCarriedLanes(const vector<SljitNativeRegionExpressionPlan> &payloads,
                              const vector<SljitAggregatePayloadDescriptor> &descriptors,
                              const ExecutionRegionAggregateContract &contract, sljit_s32 saved_count,
                              vector<SljitRunCarriedLane> &lanes, sljit_s32 &scratch_count, sljit_s32 &float_count);

//! Whether the lane stores its set flag on every valid row: a DOUBLE extremum's first valid row takes its value by the
//! flag, and a computed payload may skip the row; other lanes of rows without NULLs mark it once per run
bool SljitRunCarriedLaneSetsPerRow(const SljitAggregatePayloadDescriptor &descriptor, const SljitRunCarriedLane &lane);

//! Plans, from scratch_count up and while registers are left, a register per payload column that holds its data for
//! the rows that read every column at one index
void PlanSljitRunCarriedData(const vector<SljitNativeRegionExpressionPlan> &payloads,
                             const vector<SljitAggregatePayloadDescriptor> &descriptors, sljit_s32 saved_count,
                             vector<SljitRunCarriedLane> &lanes, sljit_s32 &scratch_count);

//! The rows from S1 to the count, flat rows, update the lanes' registers run by run, as they show their runs; lane i
//! reads source lane_sources[i] of the input's source arrays, and every lane is a carried column. emit_key leaves the
//! row's run key in R0: a row whose key differs from the one in run_key_reg stores the lanes into the run state at S4,
//! takes the key into run_key_reg, emit_state turns it into the new run's state at S4, and the lanes load that state.
//! no_run is the key before the first row; the last run is stored when the rows end. Clobbers R0 to R4, FR0, FR1, S4,
//! S5 and the seventh saved register
void EmitSljitRunCarriedRows(struct sljit_compiler *compiler, const vector<SljitNativeRegionExpressionPlan> &payloads,
                             const vector<SljitAggregatePayloadDescriptor> &descriptors,
                             const vector<SljitRunCarriedLane> &lanes, const vector<idx_t> &lane_sources,
                             SljitRunCarriedRowShape shape, sljit_s32 run_key_reg, sljit_sw no_run,
                             const std::function<void()> &emit_key, const std::function<void()> &emit_state);

//! The runs of a batch that has some (SljitNativeVectorInput::aggregate_run_starts) update their states: a run's rows
//! update the lanes' registers, and its state is loaded and stored once. nulls_by_outcome: every lane that can updates
//! by its outcome, for a batch often NULL. run_offset is a stack slot. Clobbers R0 to R4, FR0, FR1, S1 to S5 and the
//! seventh saved register
void EmitSljitRunCarriedRuns(struct sljit_compiler *compiler, const vector<SljitNativeRegionExpressionPlan> &payloads,
                             const vector<SljitAggregatePayloadDescriptor> &descriptors,
                             const vector<SljitRunCarriedLane> &lanes, const vector<idx_t> &lane_sources,
                             SljitRunCarriedRowShape shape, const SljitRunCarriedLaneEmitters &emitters,
                             bool nulls_by_outcome, sljit_sw run_offset);

} // namespace duckdb
