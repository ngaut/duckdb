#include "sljit_aggregate_run_carried_codegen.hpp"

#include "sljit_aggregate_fused_codegen.hpp"
#include "sljit_aggregate_primitive_codegen.hpp"
#include "sljit_codegen_internal.hpp"
#include "sljit_codegen_util.hpp"
#include "sljit_platform.hpp"

#include "sljitLir.h"

#include <unordered_map>

namespace duckdb {

bool SljitRunCarriedLaneSetsPerRow(const SljitAggregatePayloadDescriptor &descriptor, const SljitRunCarriedLane &lane) {
	return lane.skips_valid_rows ||
	       (lane.double_value && AggregatePrimitiveFacts(descriptor.primitive_kind).IsExtremum());
}

bool PlanSljitRunCarriedLanes(const vector<SljitNativeRegionExpressionPlan> &payloads,
                              const vector<SljitAggregatePayloadDescriptor> &descriptors,
                              const ExecutionRegionAggregateContract &contract, sljit_s32 saved_count,
                              vector<SljitRunCarriedLane> &lanes, sljit_s32 &scratch_count, sljit_s32 &float_count) {
	scratch_count = 5;
	float_count = 2;
	lanes.clear();
	auto &registers = GetSljitTargetCapabilities().registers;
	const bool enters = SljitSavedRegisterAt(saved_count - 1) != 0;
	bool all_carried = true;
	// lanes reading one column see the same valid rows: their set flags are equal, and share a register
	unordered_map<idx_t, sljit_s32> column_set_registers;
	for (idx_t lane_idx = 0; lane_idx < descriptors.size(); lane_idx++) {
		auto &descriptor = descriptors[lane_idx];
		const AggregatePrimitiveFacts facts(descriptor.primitive_kind);
		SljitRunCarriedLane lane;
		lane.state_offset = NumericCast<sljit_sw>(contract.grouped_state_offsets[descriptor.aggregate_index]);
		auto lane_scratch_count = scratch_count;
		auto lane_float_count = float_count;
		if (descriptor.value_abi == SljitAggregatePayloadValueABI::DOUBLE && descriptor.ReadsValue()) {
			lane.double_value = SLJIT_FR(lane_float_count++);
		} else {
			lane.value = SLJIT_R(lane_scratch_count++);
		}
		if (descriptor.primitive_kind == AggregatePrimitiveUpdateKind::SUM_HUGEINT ||
		    descriptor.primitive_kind == AggregatePrimitiveUpdateKind::AVG_HUGEINT) {
			lane.upper = SLJIT_R(lane_scratch_count++);
		}
		if (descriptor.primitive_kind == AggregatePrimitiveUpdateKind::AVG_HUGEINT ||
		    descriptor.primitive_kind == AggregatePrimitiveUpdateKind::AVG_DOUBLE) {
			lane.count = SLJIT_R(lane_scratch_count++);
		}
		// a DOUBLE extremum's first valid row takes its value by the flag: it owns its flag, as a computed payload does
		const bool shares_set = facts.HasSetFlag() && !payloads[lane_idx].ComputesTree() &&
		                        !SljitRunCarriedLaneSetsPerRow(descriptor, lane);
		if (shares_set && column_set_registers.count(payloads[lane_idx].source_index)) {
			lane.set = column_set_registers[payloads[lane_idx].source_index];
		} else if (facts.HasSetFlag()) {
			lane.set = SLJIT_R(lane_scratch_count++);
		}
		if (!enters || descriptor.IsDoubleWord() || !registers.CanEnter(lane_scratch_count, saved_count) ||
		    lane_float_count > registers.float_register_count) {
			SljitRunCarriedLane updates_state;
			lanes.push_back(updates_state);
			all_carried = false;
			continue;
		}
		lane.carried = true;
		scratch_count = lane_scratch_count;
		float_count = lane_float_count;
		if (shares_set) {
			column_set_registers.emplace(payloads[lane_idx].source_index, lane.set);
		}
		lanes.push_back(lane);
	}
	return all_carried;
}

void PlanSljitRunCarriedData(const vector<SljitNativeRegionExpressionPlan> &payloads,
                             const vector<SljitAggregatePayloadDescriptor> &descriptors, sljit_s32 saved_count,
                             vector<SljitRunCarriedLane> &lanes, sljit_s32 &scratch_count) {
	auto &registers = GetSljitTargetCapabilities().registers;
	unordered_map<idx_t, sljit_s32> column_data_registers;
	for (idx_t lane_idx = 0; lane_idx < lanes.size(); lane_idx++) {
		if (!lanes[lane_idx].carried || !descriptors[lane_idx].ReadsValue() || payloads[lane_idx].ComputesTree()) {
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
		if (!lane.carried) {
			continue;
		}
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
		if (!lane.carried) {
			continue;
		}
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
                                   SljitRunCarriedRowShape shape,
                                   optional_ptr<const SljitRunCarriedLaneEmitters> emitters, bool nulls_by_outcome) {
	auto updates_by_outcome = [&](idx_t lane_idx) {
		return lanes[lane_idx].by_outcome || (nulls_by_outcome && lanes[lane_idx].nulls_by_outcome);
	};
	// lanes in a row that read one column see the same NULLs: the first one's test skips them all
	vector<sljit_jump *> skips;
	auto reads_column = [&](idx_t lane_idx) {
		return lane_idx < lanes.size() && lanes[lane_idx].carried && descriptors[lane_idx].has_payload &&
		       !payloads[lane_idx].ComputesTree() && !updates_by_outcome(lane_idx);
	};
	bool tested_nulls = false;
	sljit_s32 loaded_data = 0;
	bool loaded_double = false;
	const bool one_index = shape != SljitRunCarriedRowShape::SELECTED;
	const auto index_reg = shape == SljitRunCarriedRowShape::COMMON_SELECTED ? SLJIT_S3 : SLJIT_S1;
	const auto source_data_array = offsetof(SljitNativeVectorInput, source_data_array);
	for (idx_t lane_idx = 0; lane_idx < lanes.size(); lane_idx++) {
		auto &descriptor = descriptors[lane_idx];
		auto &lane = lanes[lane_idx];
		const auto source = lane_sources[lane_idx];
		if (!lane.carried) {
			loaded_data = 0;
			emitters->emit_state_update(lane_idx, shape);
			continue;
		}
		if (descriptor.primitive_kind == AggregatePrimitiveUpdateKind::COUNT_STAR) {
			sljit_emit_op2(compiler, SLJIT_ADD, lane.value, 0, lane.value, 0, SLJIT_IMM, 1);
			continue;
		}
		const bool is_double = descriptor.value_abi == SljitAggregatePayloadValueABI::DOUBLE;
		const bool by_outcome = updates_by_outcome(lane_idx);
		if (payloads[lane_idx].ComputesTree() || by_outcome) {
			loaded_data = 0;
			if (by_outcome) {
				emitters->emit_outcome(lane_idx, shape);
				if (lane.set) {
					sljit_emit_op2(compiler, SLJIT_OR, lane.set, 0, lane.set, 0, SLJIT_R2, 0);
				}
				if (lane.count) {
					sljit_emit_op2(compiler, SLJIT_ADD, lane.count, 0, lane.count, 0, SLJIT_R2, 0);
				}
				if (!descriptor.ReadsValue()) {
					sljit_emit_op2(compiler, SLJIT_ADD, lane.value, 0, lane.value, 0, SLJIT_R2, 0);
					continue;
				}
				sljit_emit_op2(compiler, SLJIT_SUB, SLJIT_MEM1(SLJIT_SP), emitters->mask_offset, SLJIT_IMM, 0, SLJIT_R2,
				               0);
			}
			emitters->emit_value(lane_idx, shape, by_outcome, skips);
			if (by_outcome) {
				// a row that does not update the lane adds zero, or leaves its extremum
				if (AggregatePrimitiveFacts(descriptor.primitive_kind).IsExtremum()) {
					sljit_emit_op2u(compiler, SLJIT_SUB | SLJIT_SET_Z, SLJIT_MEM1(SLJIT_SP), emitters->mask_offset,
					                SLJIT_IMM, 0);
					sljit_emit_select(compiler, SLJIT_ZERO, SLJIT_R2, lane.value, 0, SLJIT_R2);
				} else {
					sljit_emit_op2(compiler, SLJIT_AND, SLJIT_R2, 0, SLJIT_R2, 0, SLJIT_MEM1(SLJIT_SP),
					               emitters->mask_offset);
				}
			}
			if (is_double) {
				sljit_emit_fcopy(compiler, SLJIT_COPY_TO_F64, SLJIT_FR0, SLJIT_R2);
			}
		} else if (one_index) {
			if (shape != SljitRunCarriedRowShape::FLAT && !tested_nulls) {
				// a lane's validity is absent or present for the whole batch: the branch on it predicts
				sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_MEM1(SljitSavedRegisterAt(6)),
				               SljitPointerArrayOffset(source));
				auto all_valid = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0);
				skips.push_back(EmitJumpIfSljitValidityBitClear(compiler, SLJIT_R0, index_reg, SLJIT_R4));
				sljit_set_label(all_valid, sljit_emit_label(compiler));
			}
			// a lane reading the column the previous lane read finds its value still in R2 or FR0: the lanes' updates
			// leave both, and both lanes see the same NULLs
			const bool reloads = !lane.data || lane.data != loaded_data || is_double != loaded_double;
			if (descriptor.ReadsValue() && reloads) {
				auto data = lane.data;
				if (!data) {
					sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S5),
					               SljitPointerArrayOffset(source));
					data = SLJIT_R0;
				}
				if (is_double) {
					sljit_emit_fmem(compiler, SLJIT_MOV_F64 | SLJIT_MEM_ALIGNED_32, SLJIT_FR0,
					                SLJIT_MEM2(data, index_reg), 3);
				} else {
					const auto kind = payloads[lane_idx].integer_kind;
					sljit_emit_op1(compiler, NativeIntegerLoadOp(kind), SLJIT_R2, 0, SLJIT_MEM2(data, index_reg),
					               NativeIntegerDataScale(kind));
				}
				loaded_data = lane.data;
				loaded_double = is_double;
			}
		} else {
			EmitLoadFusedAggregateSourceIndex(compiler, offsetof(SljitNativeVectorInput, source_sel_array), source,
			                                  SLJIT_R1, true);
			if (!tested_nulls) {
				skips.push_back(EmitFusedAggregateJumpIfValidityNull(
				    compiler, offsetof(SljitNativeVectorInput, source_validity_array), source, SLJIT_R1));
			}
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
		if (by_outcome) {
			continue;
		}
		if (lane.count) {
			sljit_emit_op2(compiler, SLJIT_ADD, lane.count, 0, lane.count, 0, SLJIT_IMM, 1);
		}
		// a flat row without NULLs is valid: its lanes were marked set when the run started
		if (lane.set && (shape != SljitRunCarriedRowShape::FLAT || SljitRunCarriedLaneSetsPerRow(descriptor, lane))) {
			sljit_emit_op1(compiler, SLJIT_MOV, lane.set, 0, SLJIT_IMM, 1);
		}
		tested_nulls = reads_column(lane_idx) && reads_column(lane_idx + 1) && lane_sources[lane_idx + 1] == source;
		if (!tested_nulls) {
			SetSljitJumpLabels(skips, sljit_emit_label(compiler));
			skips.clear();
		}
	}
}

//! The arrays the rows read, and the columns' data the lanes hold
static void EmitSljitRunCarriedSources(struct sljit_compiler *compiler, const vector<SljitRunCarriedLane> &lanes,
                                       const vector<idx_t> &lane_sources, SljitRunCarriedRowShape shape) {
	sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_S5, 0, SLJIT_MEM1(SLJIT_S0),
	               offsetof(SljitNativeVectorInput, source_data_array));
	sljit_emit_op1(compiler, SLJIT_MOV_P, SljitSavedRegisterAt(6), 0, SLJIT_MEM1(SLJIT_S0),
	               offsetof(SljitNativeVectorInput, source_validity_array));
	for (idx_t lane_idx = 0; shape != SljitRunCarriedRowShape::SELECTED && lane_idx < lanes.size(); lane_idx++) {
		if (lanes[lane_idx].data) {
			sljit_emit_op1(compiler, SLJIT_MOV_P, lanes[lane_idx].data, 0, SLJIT_MEM1(SLJIT_S5),
			               SljitPointerArrayOffset(lane_sources[lane_idx]));
		}
	}
}

//! A run whose state S4 holds starts: the lanes load it, and those every row of the shape sets are set
static void EmitSljitRunCarriedRunStart(struct sljit_compiler *compiler,
                                        const vector<SljitAggregatePayloadDescriptor> &descriptors,
                                        const vector<SljitRunCarriedLane> &lanes, SljitRunCarriedRowShape shape) {
	EmitSljitRunCarriedLoad(compiler, descriptors, lanes, SLJIT_S4);
	for (idx_t lane_idx = 0; shape == SljitRunCarriedRowShape::FLAT && lane_idx < lanes.size(); lane_idx++) {
		auto &lane = lanes[lane_idx];
		if (lane.set && !SljitRunCarriedLaneSetsPerRow(descriptors[lane_idx], lane)) {
			sljit_emit_op1(compiler, SLJIT_MOV, lane.set, 0, SLJIT_IMM, 1);
		}
	}
}

void EmitSljitRunCarriedRows(struct sljit_compiler *compiler, const vector<SljitNativeRegionExpressionPlan> &payloads,
                             const vector<SljitAggregatePayloadDescriptor> &descriptors,
                             const vector<SljitRunCarriedLane> &lanes, const vector<idx_t> &lane_sources,
                             SljitRunCarriedRowShape shape, sljit_s32 run_key_reg, sljit_sw no_run,
                             const std::function<void()> &emit_key, const std::function<void()> &emit_state) {
	EmitSljitRunCarriedSources(compiler, lanes, lane_sources, shape);
	sljit_emit_op1(compiler, SLJIT_MOV, run_key_reg, 0, SLJIT_IMM, no_run);
	vector<sljit_jump *> rows_done;
	auto loop = EmitSljitRowLoopHead(compiler, rows_done);
	emit_key();
	auto same_run = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R0, 0, run_key_reg, 0);
	auto first_run = sljit_emit_cmp(compiler, SLJIT_EQUAL, run_key_reg, 0, SLJIT_IMM, no_run);
	EmitSljitRunCarriedStore(compiler, descriptors, lanes, SLJIT_S4);
	sljit_set_label(first_run, sljit_emit_label(compiler));
	sljit_emit_op1(compiler, SLJIT_MOV, run_key_reg, 0, SLJIT_R0, 0);
	emit_state();
	EmitSljitRunCarriedRunStart(compiler, descriptors, lanes, shape);
	sljit_set_label(same_run, sljit_emit_label(compiler));
	EmitSljitRunCarriedRow(compiler, payloads, descriptors, lanes, lane_sources, shape, nullptr, false);
	EmitSljitRowLoopLatch(compiler, loop, rows_done);
	SetSljitJumpLabels(rows_done, sljit_emit_label(compiler));
	auto no_rows = sljit_emit_cmp(compiler, SLJIT_EQUAL, run_key_reg, 0, SLJIT_IMM, no_run);
	EmitSljitRunCarriedStore(compiler, descriptors, lanes, SLJIT_S4);
	sljit_set_label(no_rows, sljit_emit_label(compiler));
}

void EmitSljitRunCarriedRuns(struct sljit_compiler *compiler, const vector<SljitNativeRegionExpressionPlan> &payloads,
                             const vector<SljitAggregatePayloadDescriptor> &descriptors,
                             const vector<SljitRunCarriedLane> &lanes, const vector<idx_t> &lane_sources,
                             SljitRunCarriedRowShape shape, const SljitRunCarriedLaneEmitters &emitters,
                             bool nulls_by_outcome, sljit_sw run_offset) {
	EmitSljitRunCarriedSources(compiler, lanes, lane_sources, shape);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_SP), run_offset, SLJIT_IMM, 0);
	auto runs = sljit_emit_label(compiler);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_SP), run_offset);
	sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R1, 0, SLJIT_MEM1(SLJIT_S0),
	               offsetof(SljitNativeVectorInput, aggregate_state_addresses));
	sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_S4, 0, SLJIT_MEM2(SLJIT_R1, SLJIT_R0), 3);
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R0, 0, SLJIT_R0, 0, SLJIT_IMM, 1);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_SP), run_offset, SLJIT_R0, 0);
	// S2 is where the run ends
	sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R1, 0, SLJIT_MEM1(SLJIT_S0),
	               offsetof(SljitNativeVectorInput, aggregate_run_starts));
	sljit_emit_op1(compiler, SLJIT_MOV_U32, SLJIT_S2, 0, SLJIT_MEM2(SLJIT_R1, SLJIT_R0), 2);
	EmitSljitRunCarriedRunStart(compiler, descriptors, lanes, shape);
	auto rows = EmitSljitLoopHeadLabel(compiler);
	if (shape == SljitRunCarriedRowShape::COMMON_SELECTED) {
		sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
		               offsetof(SljitNativeVectorInput, source_common_sel));
		sljit_emit_op1(compiler, SLJIT_MOV_U32, SLJIT_S3, 0, SLJIT_MEM2(SLJIT_R0, SLJIT_S1), 2);
	} else if (shape == SljitRunCarriedRowShape::SELECTED) {
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_S3, 0, SLJIT_S1, 0);
	}
	EmitSljitRunCarriedRow(compiler, payloads, descriptors, lanes, lane_sources, shape, emitters, nulls_by_outcome);
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_S1, 0, SLJIT_S1, 0, SLJIT_IMM, 1);
	sljit_set_label(sljit_emit_cmp(compiler, SLJIT_LESS, SLJIT_S1, 0, SLJIT_S2, 0), rows);
	EmitSljitRunCarriedStore(compiler, descriptors, lanes, SLJIT_S4);
	sljit_set_label(sljit_emit_cmp(compiler, SLJIT_LESS, SLJIT_S1, 0, SLJIT_MEM1(SLJIT_S0),
	                               offsetof(SljitNativeVectorInput, count)),
	                runs);
}

} // namespace duckdb
