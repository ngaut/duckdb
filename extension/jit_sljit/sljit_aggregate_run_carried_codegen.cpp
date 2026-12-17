#include "sljit_aggregate_run_carried_codegen.hpp"

#include "sljit_aggregate_fused_codegen.hpp"
#include "sljit_aggregate_primitive_codegen.hpp"
#include "sljit_codegen_internal.hpp"
#include "sljit_codegen_util.hpp"
#include "sljit_platform.hpp"

#include "sljitLir.h"

#include <unordered_map>

namespace duckdb {

//! Plans the registers that carry each lane's run state, from R5 and FR2 up; false when a lane's update is not carried
//! (a double-word sum) or the registers run out
bool SljitRunCarriedLaneSetsPerRow(const SljitAggregatePayloadDescriptor &descriptor, const SljitRunCarriedLane &lane) {
	return lane.double_value && (descriptor.primitive_kind == AggregatePrimitiveUpdateKind::MIN ||
	                             descriptor.primitive_kind == AggregatePrimitiveUpdateKind::MAX);
}

bool PlanSljitRunCarriedLanes(const vector<SljitNativeRegionExpressionPlan> &payloads,
                              const vector<SljitAggregatePayloadDescriptor> &descriptors,
                              const ExecutionRegionAggregateContract &contract, sljit_s32 saved_count,
                              vector<SljitRunCarriedLane> &lanes, sljit_s32 &scratch_count, sljit_s32 &float_count) {
	scratch_count = 5;
	float_count = 2;
	lanes.clear();
	// lanes reading one column see the same valid rows: their set flags are equal, and share a register
	unordered_map<idx_t, sljit_s32> column_set_registers;
	for (idx_t lane_idx = 0; lane_idx < descriptors.size(); lane_idx++) {
		auto &descriptor = descriptors[lane_idx];
		if (descriptor.primitive_kind != AggregatePrimitiveUpdateKind::COUNT_STAR &&
		    payloads[lane_idx].kind != SljitNativeRegionExpressionKind::REFERENCE) {
			return false;
		}
		SljitRunCarriedLane lane;
		lane.state_offset = NumericCast<sljit_sw>(contract.grouped_state_offsets[descriptor.aggregate_index]);
		const bool is_double = descriptor.value_abi == SljitAggregatePayloadValueABI::DOUBLE;
		switch (descriptor.primitive_kind) {
		case AggregatePrimitiveUpdateKind::COUNT_STAR:
		case AggregatePrimitiveUpdateKind::COUNT:
		case AggregatePrimitiveUpdateKind::SUM_INT64:
			lane.value = SLJIT_R(scratch_count++);
			break;
		case AggregatePrimitiveUpdateKind::MIN:
		case AggregatePrimitiveUpdateKind::MAX:
			if (is_double) {
				lane.double_value = SLJIT_FR(float_count++);
			} else {
				lane.value = SLJIT_R(scratch_count++);
			}
			break;
		case AggregatePrimitiveUpdateKind::SUM_HUGEINT:
		case AggregatePrimitiveUpdateKind::AVG_HUGEINT:
			if (descriptor.IsDoubleWord()) {
				return false;
			}
			lane.value = SLJIT_R(scratch_count++);
			lane.upper = SLJIT_R(scratch_count++);
			if (descriptor.primitive_kind == AggregatePrimitiveUpdateKind::AVG_HUGEINT) {
				lane.count = SLJIT_R(scratch_count++);
			}
			break;
		case AggregatePrimitiveUpdateKind::SUM_DOUBLE:
		case AggregatePrimitiveUpdateKind::AVG_DOUBLE:
			lane.double_value = SLJIT_FR(float_count++);
			if (descriptor.primitive_kind == AggregatePrimitiveUpdateKind::AVG_DOUBLE) {
				lane.count = SLJIT_R(scratch_count++);
			}
			break;
		default:
			return false;
		}
		if (AggregatePrimitiveUpdateHasStateIsSet(descriptor.primitive_kind)) {
			auto &payload = payloads[lane_idx];
			// a DOUBLE extremum's first valid row takes its value by the flag: it owns its flag
			if (!SljitRunCarriedLaneSetsPerRow(descriptor, lane)) {
				auto entry = column_set_registers.find(payload.source_index);
				if (entry == column_set_registers.end()) {
					entry = column_set_registers.emplace(payload.source_index, SLJIT_R(scratch_count++)).first;
				}
				lane.set = entry->second;
			} else {
				lane.set = SLJIT_R(scratch_count++);
			}
		}
		lanes.push_back(lane);
	}
	auto &registers = GetSljitTargetCapabilities().registers;
	return registers.CanEnter(scratch_count, saved_count) && SljitSavedRegisterAt(saved_count - 1) != 0 &&
	       float_count <= registers.float_register_count;
}

void PlanSljitRunCarriedData(const vector<SljitNativeRegionExpressionPlan> &payloads,
                             const vector<SljitAggregatePayloadDescriptor> &descriptors, sljit_s32 saved_count,
                             vector<SljitRunCarriedLane> &lanes, sljit_s32 &scratch_count) {
	auto &registers = GetSljitTargetCapabilities().registers;
	unordered_map<idx_t, sljit_s32> column_data_registers;
	for (idx_t lane_idx = 0; lane_idx < lanes.size(); lane_idx++) {
		if (!descriptors[lane_idx].ReadsValue()) {
			continue;
		}
		auto entry = column_data_registers.find(payloads[lane_idx].source_index);
		if (entry == column_data_registers.end()) {
			if (!registers.CanEnter(scratch_count + 1, saved_count)) {
				continue;
			}
			entry = column_data_registers.emplace(payloads[lane_idx].source_index, SLJIT_R(scratch_count++)).first;
		}
		lanes[lane_idx].data = entry->second;
	}
}

//! The run state at state_reg into the lanes' registers; an extremum's state without a value starts at the extreme of
//! its type, which any row's value replaces
static void EmitSljitRunCarriedLoad(struct sljit_compiler *compiler,
                                    const vector<SljitAggregatePayloadDescriptor> &descriptors,
                                    const vector<SljitRunCarriedLane> &lanes, sljit_s32 state_reg) {
	for (idx_t lane_idx = 0; lane_idx < lanes.size(); lane_idx++) {
		auto &descriptor = descriptors[lane_idx];
		auto &lane = lanes[lane_idx];
		const auto value_offset = lane.state_offset + NumericCast<sljit_sw>(descriptor.state_value_offset);
		const auto count_offset = lane.state_offset + NumericCast<sljit_sw>(descriptor.state_count_offset);
		switch (descriptor.primitive_kind) {
		case AggregatePrimitiveUpdateKind::MIN:
		case AggregatePrimitiveUpdateKind::MAX: {
			if (lane.double_value) {
				sljit_emit_fop1(compiler, SLJIT_MOV_F64, lane.double_value, 0, SLJIT_MEM1(state_reg), value_offset);
				break;
			}
			const bool narrow = descriptor.input_type == PhysicalType::INT32;
			const bool keep_smaller = descriptor.primitive_kind == AggregatePrimitiveUpdateKind::MIN;
			sljit_emit_op1(compiler, narrow ? SLJIT_MOV_S32 : SLJIT_MOV, lane.value, 0, SLJIT_MEM1(state_reg),
			               value_offset);
			sljit_emit_op1(compiler, SLJIT_MOV_U8, SLJIT_R3, 0, SLJIT_MEM1(state_reg),
			               lane.state_offset + NumericCast<sljit_sw>(descriptor.state_is_set_offset));
			sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R4, 0, SLJIT_IMM,
			               keep_smaller ? NumericLimits<int64_t>::Maximum() : NumericLimits<int64_t>::Minimum());
			sljit_emit_op2u(compiler, SLJIT_SUB | SLJIT_SET_Z, SLJIT_R3, 0, SLJIT_IMM, 0);
			sljit_emit_select(compiler, SLJIT_ZERO, lane.value, SLJIT_R4, 0, lane.value);
			break;
		}
		case AggregatePrimitiveUpdateKind::SUM_HUGEINT:
		case AggregatePrimitiveUpdateKind::AVG_HUGEINT:
			sljit_emit_op1(compiler, SLJIT_MOV, lane.value, 0, SLJIT_MEM1(state_reg),
			               value_offset + NumericCast<sljit_sw>(offsetof(hugeint_t, lower)));
			sljit_emit_op1(compiler, SLJIT_MOV, lane.upper, 0, SLJIT_MEM1(state_reg),
			               value_offset + NumericCast<sljit_sw>(offsetof(hugeint_t, upper)));
			break;
		case AggregatePrimitiveUpdateKind::SUM_DOUBLE:
		case AggregatePrimitiveUpdateKind::AVG_DOUBLE:
			sljit_emit_fop1(compiler, SLJIT_MOV_F64, lane.double_value, 0, SLJIT_MEM1(state_reg), value_offset);
			break;
		default:
			sljit_emit_op1(compiler, SLJIT_MOV, lane.value, 0, SLJIT_MEM1(state_reg), value_offset);
			break;
		}
		if (lane.count) {
			sljit_emit_op1(compiler, SLJIT_MOV, lane.count, 0, SLJIT_MEM1(state_reg), count_offset);
		}
		if (lane.set) {
			sljit_emit_op1(compiler, SLJIT_MOV_U8, lane.set, 0, SLJIT_MEM1(state_reg),
			               lane.state_offset + NumericCast<sljit_sw>(descriptor.state_is_set_offset));
		}
	}
}

//! The lanes' registers back into the run state at state_reg
static void EmitSljitRunCarriedStore(struct sljit_compiler *compiler,
                                     const vector<SljitAggregatePayloadDescriptor> &descriptors,
                                     const vector<SljitRunCarriedLane> &lanes, sljit_s32 state_reg) {
	for (idx_t lane_idx = 0; lane_idx < lanes.size(); lane_idx++) {
		auto &descriptor = descriptors[lane_idx];
		auto &lane = lanes[lane_idx];
		const auto value_offset = lane.state_offset + NumericCast<sljit_sw>(descriptor.state_value_offset);
		switch (descriptor.primitive_kind) {
		case AggregatePrimitiveUpdateKind::MIN:
		case AggregatePrimitiveUpdateKind::MAX:
			if (lane.double_value) {
				sljit_emit_fop1(compiler, SLJIT_MOV_F64, SLJIT_MEM1(state_reg), value_offset, lane.double_value, 0);
				break;
			}
			sljit_emit_op1(compiler, descriptor.input_type == PhysicalType::INT32 ? SLJIT_MOV32 : SLJIT_MOV,
			               SLJIT_MEM1(state_reg), value_offset, lane.value, 0);
			break;
		case AggregatePrimitiveUpdateKind::SUM_HUGEINT:
		case AggregatePrimitiveUpdateKind::AVG_HUGEINT:
			sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(state_reg),
			               value_offset + NumericCast<sljit_sw>(offsetof(hugeint_t, lower)), lane.value, 0);
			sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(state_reg),
			               value_offset + NumericCast<sljit_sw>(offsetof(hugeint_t, upper)), lane.upper, 0);
			break;
		case AggregatePrimitiveUpdateKind::SUM_DOUBLE:
		case AggregatePrimitiveUpdateKind::AVG_DOUBLE:
			sljit_emit_fop1(compiler, SLJIT_MOV_F64, SLJIT_MEM1(state_reg), value_offset, lane.double_value, 0);
			break;
		default:
			sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(state_reg), value_offset, lane.value, 0);
			break;
		}
		if (lane.count) {
			sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(state_reg),
			               lane.state_offset + NumericCast<sljit_sw>(descriptor.state_count_offset), lane.count, 0);
		}
		if (lane.set) {
			sljit_emit_op1(compiler, SLJIT_MOV_U8, SLJIT_MEM1(state_reg),
			               lane.state_offset + NumericCast<sljit_sw>(descriptor.state_is_set_offset), lane.set, 0);
		}
	}
}

//! A DOUBLE extremum keeps the row's value in FR0 where its state holds none, or the state is NaN (a minimum's), or
//! the row is NaN (a maximum's), or the row is at or past the state's value. Few rows of a run move its extremum: the
//! branch over the move predicts, and the rows' compares do not wait on one another
static void EmitSljitRunCarriedDoubleExtremum(struct sljit_compiler *compiler, bool keep_smaller,
                                              const SljitRunCarriedLane &lane) {
	vector<sljit_jump *> take;
	take.push_back(sljit_emit_cmp(compiler, SLJIT_EQUAL, lane.set, 0, SLJIT_IMM, 0));
	const auto nan_reg = keep_smaller ? lane.double_value : SLJIT_FR0;
	take.push_back(sljit_emit_fcmp(compiler, SLJIT_UNORDERED, nan_reg, 0, nan_reg, 0));
	take.push_back(sljit_emit_fcmp(compiler, keep_smaller ? SLJIT_ORDERED_LESS_EQUAL : SLJIT_ORDERED_GREATER_EQUAL,
	                               SLJIT_FR0, 0, lane.double_value, 0));
	auto keep = sljit_emit_jump(compiler, SLJIT_JUMP);
	SetSljitJumpLabels(take, sljit_emit_label(compiler));
	sljit_emit_fop1(compiler, SLJIT_MOV_F64, lane.double_value, 0, SLJIT_FR0, 0);
	sljit_set_label(keep, sljit_emit_label(compiler));
}

//! The row at S1 updates the lanes' registers with its valid payloads
static void EmitSljitRunCarriedRow(struct sljit_compiler *compiler,
                                   const vector<SljitNativeRegionExpressionPlan> &payloads,
                                   const vector<SljitAggregatePayloadDescriptor> &descriptors,
                                   const vector<SljitRunCarriedLane> &lanes, const vector<idx_t> &lane_sources,
                                   SljitRunCarriedRowShape shape) {
	sljit_s32 loaded_data = 0;
	bool loaded_double = false;
	const bool flat = shape != SljitRunCarriedRowShape::SELECTED;
	const auto source_data_array = offsetof(SljitNativeVectorInput, source_data_array);
	for (idx_t lane_idx = 0; lane_idx < lanes.size(); lane_idx++) {
		auto &descriptor = descriptors[lane_idx];
		auto &lane = lanes[lane_idx];
		const auto source = lane_sources[lane_idx];
		if (descriptor.primitive_kind == AggregatePrimitiveUpdateKind::COUNT_STAR) {
			sljit_emit_op2(compiler, SLJIT_ADD, lane.value, 0, lane.value, 0, SLJIT_IMM, 1);
			continue;
		}
		sljit_jump *source_is_null = nullptr;
		const bool is_double = descriptor.value_abi == SljitAggregatePayloadValueABI::DOUBLE;
		if (flat) {
			if (shape == SljitRunCarriedRowShape::FLAT_NULLABLE) {
				// a lane's validity is absent or present for the whole batch: the branch on it predicts
				sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_MEM1(SljitSavedRegisterAt(6)),
				               SljitPointerArrayOffset(source));
				auto all_valid = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0);
				source_is_null = EmitJumpIfSljitValidityBitClear(compiler, SLJIT_R0, SLJIT_S1, SLJIT_R4);
				sljit_set_label(all_valid, sljit_emit_label(compiler));
			}
			// a lane reading the column the previous lane read finds its value still in R2 or FR0: the lanes' updates
			// leave both, and both lanes see the same NULLs
			const bool reloads = !lane.data || lane.data != loaded_data || is_double != loaded_double;
			if (descriptor.ReadsValue() && reloads) {
				auto data = lane.data;
				if (!data) {
					sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S3),
					               SljitPointerArrayOffset(source));
					data = SLJIT_R0;
				}
				if (is_double) {
					sljit_emit_fmem(compiler, SLJIT_MOV_F64 | SLJIT_MEM_ALIGNED_32, SLJIT_FR0,
					                SLJIT_MEM2(data, SLJIT_S1), 3);
				} else {
					const auto kind = payloads[lane_idx].integer_kind;
					sljit_emit_op1(compiler, NativeIntegerLoadOp(kind), SLJIT_R2, 0, SLJIT_MEM2(data, SLJIT_S1),
					               NativeIntegerDataScale(kind));
				}
				loaded_data = lane.data;
				loaded_double = is_double;
			}
		} else {
			EmitLoadFusedAggregateSourceIndex(compiler, offsetof(SljitNativeVectorInput, source_sel_array), source,
			                                  SLJIT_R1, true);
			source_is_null = EmitFusedAggregateJumpIfValidityNull(
			    compiler, offsetof(SljitNativeVectorInput, source_validity_array), source, SLJIT_R1);
			if (is_double) {
				EmitLoadFusedAggregateDoubleData(compiler, source_data_array, source, SLJIT_R1, SLJIT_FR0);
			} else if (descriptor.primitive_kind != AggregatePrimitiveUpdateKind::COUNT) {
				EmitLoadFusedAggregateIntegerData(compiler, source_data_array, source, payloads[lane_idx].integer_kind,
				                                  SLJIT_R1, SLJIT_R2);
			}
		}
		switch (descriptor.primitive_kind) {
		case AggregatePrimitiveUpdateKind::COUNT:
			sljit_emit_op2(compiler, SLJIT_ADD, lane.value, 0, lane.value, 0, SLJIT_IMM, 1);
			break;
		case AggregatePrimitiveUpdateKind::SUM_INT64:
			sljit_emit_op2(compiler, SLJIT_ADD, lane.value, 0, lane.value, 0, SLJIT_R2, 0);
			break;
		case AggregatePrimitiveUpdateKind::SUM_DOUBLE:
		case AggregatePrimitiveUpdateKind::AVG_DOUBLE:
			sljit_emit_fop2(compiler, SLJIT_ADD_F64, lane.double_value, 0, lane.double_value, 0, SLJIT_FR0, 0);
			break;
		case AggregatePrimitiveUpdateKind::MIN:
		case AggregatePrimitiveUpdateKind::MAX: {
			const bool keep_smaller = descriptor.primitive_kind == AggregatePrimitiveUpdateKind::MIN;
			if (is_double) {
				EmitSljitRunCarriedDoubleExtremum(compiler, keep_smaller, lane);
			} else {
				sljit_emit_select(compiler, (keep_smaller ? SLJIT_SIG_LESS : SLJIT_SIG_GREATER) | SLJIT_COMPARE_SELECT,
				                  lane.value, SLJIT_R2, 0, lane.value);
			}
			break;
		}
		default:
			// a HUGEINT sum or average adds the row's sign-extended value
			sljit_emit_op2(compiler, SLJIT_ASHR, SLJIT_R3, 0, SLJIT_R2, 0, SLJIT_IMM, 63);
			sljit_emit_op2(compiler, SLJIT_ADD | SLJIT_SET_CARRY, lane.value, 0, lane.value, 0, SLJIT_R2, 0);
			sljit_emit_op2(compiler, SLJIT_ADDC, lane.upper, 0, lane.upper, 0, SLJIT_R3, 0);
			break;
		}
		if (lane.count) {
			sljit_emit_op2(compiler, SLJIT_ADD, lane.count, 0, lane.count, 0, SLJIT_IMM, 1);
		}
		// a flat row without NULLs is valid: its lanes were marked set when the run started
		if (lane.set && (shape != SljitRunCarriedRowShape::FLAT || SljitRunCarriedLaneSetsPerRow(descriptor, lane))) {
			sljit_emit_op1(compiler, SLJIT_MOV, lane.set, 0, SLJIT_IMM, 1);
		}
		if (source_is_null) {
			sljit_set_label(source_is_null, sljit_emit_label(compiler));
		}
	}
}

void EmitSljitRunCarriedRows(struct sljit_compiler *compiler, const vector<SljitNativeRegionExpressionPlan> &payloads,
                             const vector<SljitAggregatePayloadDescriptor> &descriptors,
                             const vector<SljitRunCarriedLane> &lanes, const vector<idx_t> &lane_sources,
                             SljitRunCarriedRowShape shape, sljit_s32 run_key_reg, sljit_sw no_run,
                             const std::function<void()> &emit_key, const std::function<void()> &emit_state) {
	const bool flat = shape != SljitRunCarriedRowShape::SELECTED;
	if (flat) {
		sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_S3, 0, SLJIT_MEM1(SLJIT_S0),
		               offsetof(SljitNativeVectorInput, source_data_array));
	}
	if (shape == SljitRunCarriedRowShape::FLAT_NULLABLE) {
		sljit_emit_op1(compiler, SLJIT_MOV_P, SljitSavedRegisterAt(6), 0, SLJIT_MEM1(SLJIT_S0),
		               offsetof(SljitNativeVectorInput, source_validity_array));
	}
	for (idx_t lane_idx = 0; flat && lane_idx < lanes.size(); lane_idx++) {
		if (lanes[lane_idx].data) {
			sljit_emit_op1(compiler, SLJIT_MOV_P, lanes[lane_idx].data, 0, SLJIT_MEM1(SLJIT_S3),
			               SljitPointerArrayOffset(lane_sources[lane_idx]));
		}
	}
	sljit_emit_op1(compiler, SLJIT_MOV, run_key_reg, 0, SLJIT_IMM, no_run);
	vector<sljit_jump *> rows_done;
	auto loop = EmitSljitRowLoopHead(compiler, rows_done);
	if (!flat) {
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_S3, 0, SLJIT_S1, 0);
	}
	emit_key();
	auto same_run = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R0, 0, run_key_reg, 0);
	auto first_run = sljit_emit_cmp(compiler, SLJIT_EQUAL, run_key_reg, 0, SLJIT_IMM, no_run);
	EmitSljitRunCarriedStore(compiler, descriptors, lanes, SLJIT_S4);
	sljit_set_label(first_run, sljit_emit_label(compiler));
	sljit_emit_op1(compiler, SLJIT_MOV, run_key_reg, 0, SLJIT_R0, 0);
	emit_state();
	EmitSljitRunCarriedLoad(compiler, descriptors, lanes, SLJIT_S4);
	for (idx_t lane_idx = 0; shape == SljitRunCarriedRowShape::FLAT && lane_idx < lanes.size(); lane_idx++) {
		auto &lane = lanes[lane_idx];
		if (lane.set && !SljitRunCarriedLaneSetsPerRow(descriptors[lane_idx], lane)) {
			sljit_emit_op1(compiler, SLJIT_MOV, lane.set, 0, SLJIT_IMM, 1);
		}
	}
	sljit_set_label(same_run, sljit_emit_label(compiler));
	EmitSljitRunCarriedRow(compiler, payloads, descriptors, lanes, lane_sources, shape);
	EmitSljitRowLoopLatch(compiler, loop, rows_done);
	SetSljitJumpLabels(rows_done, sljit_emit_label(compiler));
	auto no_rows = sljit_emit_cmp(compiler, SLJIT_EQUAL, run_key_reg, 0, SLJIT_IMM, no_run);
	EmitSljitRunCarriedStore(compiler, descriptors, lanes, SLJIT_S4);
	sljit_set_label(no_rows, sljit_emit_label(compiler));
}

} // namespace duckdb
