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
	sljit_s32 value = 0;
	sljit_s32 upper = 0;
	sljit_s32 count = 0;
	sljit_s32 double_value = 0;
	//! the state's set flag, for an update that has one
	sljit_s32 set = 0;
	//! the payload column's data, for a flat row that reads it, where a register was left
	sljit_s32 data = 0;
	sljit_sw state_offset = 0;
};

//! How the run loop reads a batch's payloads: at S1 through the data array in S3 (FLAT, no NULLs; FLAT_NULLABLE, the
//! validity array in the seventh saved register), or each through its source selection (SELECTED)
enum class SljitRunCarriedRowShape : uint8_t { FLAT, FLAT_NULLABLE, SELECTED };

//! Plans the registers that carry each lane's run state, from R5 and FR2 up, above the saved_count saved registers the
//! kernel enters with; false when a lane's update is not carried (a computed payload, a double-word sum) or the
//! registers run out
bool PlanSljitRunCarriedLanes(const vector<SljitNativeRegionExpressionPlan> &payloads,
                              const vector<SljitAggregatePayloadDescriptor> &descriptors,
                              const ExecutionRegionAggregateContract &contract, sljit_s32 saved_count,
                              vector<SljitRunCarriedLane> &lanes, sljit_s32 &scratch_count, sljit_s32 &float_count);

//! Whether the lane stores its set flag on every valid row: a DOUBLE extremum's first valid row takes its value by the
//! flag; other lanes of rows without NULLs mark it once per run
bool SljitRunCarriedLaneSetsPerRow(const SljitAggregatePayloadDescriptor &descriptor, const SljitRunCarriedLane &lane);

//! Plans, from scratch_count up and while registers are left, a register per payload column that holds its data for
//! the flat rows
void PlanSljitRunCarriedData(const vector<SljitNativeRegionExpressionPlan> &payloads,
                             const vector<SljitAggregatePayloadDescriptor> &descriptors, sljit_s32 saved_count,
                             vector<SljitRunCarriedLane> &lanes, sljit_s32 &scratch_count);

//! The rows from S1 to the count update the lanes' registers run by run; lane i reads source lane_sources[i] of the
//! input's source arrays. emit_key leaves the row's run key in R0: a row whose key differs from the one in run_key_reg
//! stores the lanes into the run state at S4, takes the key into run_key_reg, emit_state turns it into the new run's
//! state at S4, and the lanes load that state. no_run is the key before the first row; the last run is stored when the
//! rows end. Clobbers R0 to R4, FR0, FR1, S3, S4 and, for FLAT_NULLABLE rows, the seventh saved register
void EmitSljitRunCarriedRows(struct sljit_compiler *compiler, const vector<SljitNativeRegionExpressionPlan> &payloads,
                             const vector<SljitAggregatePayloadDescriptor> &descriptors,
                             const vector<SljitRunCarriedLane> &lanes, const vector<idx_t> &lane_sources,
                             SljitRunCarriedRowShape shape, sljit_s32 run_key_reg, sljit_sw no_run,
                             const std::function<void()> &emit_key, const std::function<void()> &emit_state);

} // namespace duckdb
