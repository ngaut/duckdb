#include "sljit_native_codegen.hpp"

#include "sljit_aggregate_payload_descriptor.hpp"
#include "sljit_aggregate_fused_codegen.hpp"
#include "sljit_aggregate_primitive_codegen.hpp"
#include "sljit_codegen_internal.hpp"
#include "sljit_codegen_util.hpp"
#include "sljit_platform.hpp"

#include "sljitLir.h"

namespace duckdb {

static bool SljitGroupedFusedCountOnlyFastPathSupported(const vector<SljitAggregatePayloadDescriptor> &descriptors) {
	for (auto &descriptor : descriptors) {
		if (descriptor.primitive_kind == AggregatePrimitiveUpdateKind::COUNT_STAR) {
			continue;
		}
		if (descriptor.primitive_kind != AggregatePrimitiveUpdateKind::COUNT) {
			return false;
		}
	}
	return true;
}

static void EmitSljitGroupedFusedCountOnlyFastPathGuards(struct sljit_compiler *compiler, bool has_count_payload,
                                                         vector<sljit_jump *> &use_generic_loop) {
	sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
	               offsetof(SljitNativeVectorInput, execute_sel));
	use_generic_loop.push_back(sljit_emit_cmp(compiler, SLJIT_NOT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0));
	sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
	               offsetof(SljitNativeVectorInput, aggregate_state_address_sel));
	use_generic_loop.push_back(sljit_emit_cmp(compiler, SLJIT_NOT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0));
	if (!has_count_payload) {
		return;
	}
	sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
	               offsetof(SljitNativeVectorInput, source_validity_array));
	use_generic_loop.push_back(sljit_emit_cmp(compiler, SLJIT_NOT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0));
}

//! A row whose state address in S4 is null (its group is not resolved yet) is appended to the deferred rows by its
//! input index in row_index_reg; the returned jump skips the row
static sljit_jump *EmitSljitDeferRowWithUnresolvedState(struct sljit_compiler *compiler, sljit_s32 row_index_reg) {
	auto resolved = sljit_emit_cmp(compiler, SLJIT_NOT_EQUAL, SLJIT_S4, 0, SLJIT_IMM, 0);
	sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
	               offsetof(SljitNativeVectorInput, aggregate_state_deferred_rows));
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R2, 0, SLJIT_MEM1(SLJIT_S0),
	               offsetof(SljitNativeVectorInput, aggregate_state_deferred_row_count));
	sljit_emit_op1(compiler, SLJIT_MOV_U32, SLJIT_MEM2(SLJIT_R0, SLJIT_R2), 2, row_index_reg, 0);
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R2, 0, SLJIT_R2, 0, SLJIT_IMM, 1);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_S0),
	               offsetof(SljitNativeVectorInput, aggregate_state_deferred_row_count), SLJIT_R2, 0);
	auto skip = sljit_emit_jump(compiler, SLJIT_JUMP);
	sljit_set_label(resolved, sljit_emit_label(compiler));
	return skip;
}

//! A lane whose run's state the run loop carries in registers: its value (lower and upper words of a HUGEINT), its row
//! count (an average's), or its DOUBLE value, and its set flag
struct SljitRunCarriedLane {
	sljit_s32 value = 0;
	sljit_s32 upper = 0;
	sljit_s32 count = 0;
	sljit_s32 double_value = 0;
	//! the state's set flag, for an update that has one
	sljit_s32 set = 0;
	sljit_sw state_offset = 0;
};

//! Plans the registers that carry each lane's run state, from R5 and FR2 up; false when a lane's update is not carried
//! (a double-word sum) or the registers run out
static bool PlanSljitRunCarriedLanes(const vector<SljitNativeRegionExpressionPlan> &payloads,
                                     const vector<SljitAggregatePayloadDescriptor> &descriptors,
                                     const ExecutionRegionAggregateContract &contract, sljit_s32 saved_count,
                                     vector<SljitRunCarriedLane> &lanes, sljit_s32 &scratch_count,
                                     sljit_s32 &float_count) {
	scratch_count = 5;
	float_count = 2;
	lanes.clear();
	// lanes reading one column see the same valid rows: their set flags are equal, and share a register
	unordered_map<idx_t, sljit_s32> column_set_registers;
	for (idx_t lane_idx = 0; lane_idx < descriptors.size(); lane_idx++) {
		auto &descriptor = descriptors[lane_idx];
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
			if (payload.kind == SljitNativeRegionExpressionKind::REFERENCE) {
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

//! The run state at S4 into the lanes' registers; an extremum's state without a value starts at the extreme of its
//! type, which any row's value replaces
static void EmitSljitRunCarriedLoad(struct sljit_compiler *compiler,
                                    const vector<SljitAggregatePayloadDescriptor> &descriptors,
                                    const vector<SljitRunCarriedLane> &lanes) {
	for (idx_t lane_idx = 0; lane_idx < lanes.size(); lane_idx++) {
		auto &descriptor = descriptors[lane_idx];
		auto &lane = lanes[lane_idx];
		const auto value_offset = lane.state_offset + NumericCast<sljit_sw>(descriptor.state_value_offset);
		const auto count_offset = lane.state_offset + NumericCast<sljit_sw>(descriptor.state_count_offset);
		switch (descriptor.primitive_kind) {
		case AggregatePrimitiveUpdateKind::MIN:
		case AggregatePrimitiveUpdateKind::MAX: {
			if (lane.double_value) {
				sljit_emit_fop1(compiler, SLJIT_MOV_F64, lane.double_value, 0, SLJIT_MEM1(SLJIT_S4), value_offset);
				break;
			}
			const bool narrow = descriptor.input_type == PhysicalType::INT32;
			const bool keep_smaller = descriptor.primitive_kind == AggregatePrimitiveUpdateKind::MIN;
			sljit_emit_op1(compiler, narrow ? SLJIT_MOV_S32 : SLJIT_MOV, lane.value, 0, SLJIT_MEM1(SLJIT_S4),
			               value_offset);
			sljit_emit_op1(compiler, SLJIT_MOV_U8, SLJIT_R3, 0, SLJIT_MEM1(SLJIT_S4),
			               lane.state_offset + NumericCast<sljit_sw>(descriptor.state_is_set_offset));
			sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R4, 0, SLJIT_IMM,
			               keep_smaller ? NumericLimits<int64_t>::Maximum() : NumericLimits<int64_t>::Minimum());
			sljit_emit_op2u(compiler, SLJIT_SUB | SLJIT_SET_Z, SLJIT_R3, 0, SLJIT_IMM, 0);
			sljit_emit_select(compiler, SLJIT_ZERO, lane.value, SLJIT_R4, 0, lane.value);
			break;
		}
		case AggregatePrimitiveUpdateKind::SUM_HUGEINT:
		case AggregatePrimitiveUpdateKind::AVG_HUGEINT:
			sljit_emit_op1(compiler, SLJIT_MOV, lane.value, 0, SLJIT_MEM1(SLJIT_S4),
			               value_offset + NumericCast<sljit_sw>(offsetof(hugeint_t, lower)));
			sljit_emit_op1(compiler, SLJIT_MOV, lane.upper, 0, SLJIT_MEM1(SLJIT_S4),
			               value_offset + NumericCast<sljit_sw>(offsetof(hugeint_t, upper)));
			break;
		case AggregatePrimitiveUpdateKind::SUM_DOUBLE:
		case AggregatePrimitiveUpdateKind::AVG_DOUBLE:
			sljit_emit_fop1(compiler, SLJIT_MOV_F64, lane.double_value, 0, SLJIT_MEM1(SLJIT_S4), value_offset);
			break;
		default:
			sljit_emit_op1(compiler, SLJIT_MOV, lane.value, 0, SLJIT_MEM1(SLJIT_S4), value_offset);
			break;
		}
		if (lane.count) {
			sljit_emit_op1(compiler, SLJIT_MOV, lane.count, 0, SLJIT_MEM1(SLJIT_S4), count_offset);
		}
		if (lane.set) {
			sljit_emit_op1(compiler, SLJIT_MOV_U8, lane.set, 0, SLJIT_MEM1(SLJIT_S4),
			               lane.state_offset + NumericCast<sljit_sw>(descriptor.state_is_set_offset));
		}
	}
}

//! The lanes' registers back into the run state at S4
static void EmitSljitRunCarriedStore(struct sljit_compiler *compiler,
                                     const vector<SljitAggregatePayloadDescriptor> &descriptors,
                                     const vector<SljitRunCarriedLane> &lanes) {
	for (idx_t lane_idx = 0; lane_idx < lanes.size(); lane_idx++) {
		auto &descriptor = descriptors[lane_idx];
		auto &lane = lanes[lane_idx];
		const auto value_offset = lane.state_offset + NumericCast<sljit_sw>(descriptor.state_value_offset);
		switch (descriptor.primitive_kind) {
		case AggregatePrimitiveUpdateKind::MIN:
		case AggregatePrimitiveUpdateKind::MAX:
			if (lane.double_value) {
				sljit_emit_fop1(compiler, SLJIT_MOV_F64, SLJIT_MEM1(SLJIT_S4), value_offset, lane.double_value, 0);
				break;
			}
			sljit_emit_op1(compiler, descriptor.input_type == PhysicalType::INT32 ? SLJIT_MOV32 : SLJIT_MOV,
			               SLJIT_MEM1(SLJIT_S4), value_offset, lane.value, 0);
			break;
		case AggregatePrimitiveUpdateKind::SUM_HUGEINT:
		case AggregatePrimitiveUpdateKind::AVG_HUGEINT:
			sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_S4),
			               value_offset + NumericCast<sljit_sw>(offsetof(hugeint_t, lower)), lane.value, 0);
			sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_S4),
			               value_offset + NumericCast<sljit_sw>(offsetof(hugeint_t, upper)), lane.upper, 0);
			break;
		case AggregatePrimitiveUpdateKind::SUM_DOUBLE:
		case AggregatePrimitiveUpdateKind::AVG_DOUBLE:
			sljit_emit_fop1(compiler, SLJIT_MOV_F64, SLJIT_MEM1(SLJIT_S4), value_offset, lane.double_value, 0);
			break;
		default:
			sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_S4), value_offset, lane.value, 0);
			break;
		}
		if (lane.count) {
			sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_S4),
			               lane.state_offset + NumericCast<sljit_sw>(descriptor.state_count_offset), lane.count, 0);
		}
		if (lane.set) {
			sljit_emit_op1(compiler, SLJIT_MOV_U8, SLJIT_MEM1(SLJIT_S4),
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

//! How the run loop reads a batch's payloads: at S1 through the data array in S3 (FLAT, no NULLs; FLAT_NULLABLE, the
//! validity array in the seventh saved register), or each through its source selection (SELECTED)
enum class SljitRunCarriedRowShape : uint8_t { FLAT, FLAT_NULLABLE, SELECTED };

//! The row at S1 updates the lanes' registers with its valid payloads
static void EmitSljitRunCarriedRow(struct sljit_compiler *compiler,
                                   const vector<SljitNativeRegionExpressionPlan> &payloads,
                                   const vector<SljitAggregatePayloadDescriptor> &descriptors,
                                   const vector<SljitRunCarriedLane> &lanes, SljitRunCarriedRowShape shape) {
	const bool flat = shape != SljitRunCarriedRowShape::SELECTED;
	const auto source_data_array = offsetof(SljitNativeVectorInput, source_data_array);
	for (idx_t lane_idx = 0; lane_idx < lanes.size(); lane_idx++) {
		auto &descriptor = descriptors[lane_idx];
		auto &lane = lanes[lane_idx];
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
				               SljitPointerArrayOffset(lane_idx));
				auto all_valid = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0);
				source_is_null = EmitJumpIfSljitValidityBitClear(compiler, SLJIT_R0, SLJIT_S1, SLJIT_R2);
				sljit_set_label(all_valid, sljit_emit_label(compiler));
			}
			if (descriptor.primitive_kind != AggregatePrimitiveUpdateKind::COUNT) {
				sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S3),
				               SljitPointerArrayOffset(lane_idx));
				if (is_double) {
					sljit_emit_fmem(compiler, SLJIT_MOV_F64 | SLJIT_MEM_ALIGNED_32, SLJIT_FR0,
					                SLJIT_MEM2(SLJIT_R0, SLJIT_S1), 3);
				} else {
					const auto kind = payloads[lane_idx].integer_kind;
					sljit_emit_op1(compiler, NativeIntegerLoadOp(kind), SLJIT_R2, 0, SLJIT_MEM2(SLJIT_R0, SLJIT_S1),
					               NativeIntegerDataScale(kind));
				}
			}
		} else {
			EmitLoadFusedAggregateSourceIndex(compiler, offsetof(SljitNativeVectorInput, source_sel_array), lane_idx,
			                                  SLJIT_R1, true);
			source_is_null = EmitFusedAggregateJumpIfValidityNull(
			    compiler, offsetof(SljitNativeVectorInput, source_validity_array), lane_idx, SLJIT_R1);
			if (is_double) {
				EmitLoadFusedAggregateDoubleData(compiler, source_data_array, lane_idx, SLJIT_R1, SLJIT_FR0);
			} else if (descriptor.primitive_kind != AggregatePrimitiveUpdateKind::COUNT) {
				EmitLoadFusedAggregateIntegerData(compiler, source_data_array, lane_idx,
				                                  payloads[lane_idx].integer_kind, SLJIT_R1, SLJIT_R2);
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
		if (lane.set) {
			sljit_emit_op1(compiler, SLJIT_MOV, lane.set, 0, SLJIT_IMM, 1);
		}
		if (source_is_null) {
			sljit_set_label(source_is_null, sljit_emit_label(compiler));
		}
	}
}

unique_ptr<ExecutionRegionCodeHandle> BuildSljitNativeGroupedFusedPrimitiveAggregateUpdate(
    const vector<SljitNativeRegionExpressionPlan> &payloads, const vector<ExecutionRegionAggregateInput> &aggregates,
    const ExecutionRegionAggregateContract &contract, SljitNativeAggregateUpdateFunction &function, string &error) {
	if (!contract.grouped_state_layout_ready || payloads.size() != aggregates.size() || payloads.empty()) {
		error = "unsupported fused grouped aggregate payload shape";
		return nullptr;
	}
	vector<SljitAggregatePayloadDescriptor> descriptors(payloads.size());
	for (idx_t payload_idx = 0; payload_idx < payloads.size(); payload_idx++) {
		if (!SljitFusedGroupedPrimitiveAggregatePayloadSupported(payloads[payload_idx], aggregates[payload_idx],
		                                                         contract) ||
		    !SljitTryBindAggregatePayloadDescriptor(payloads[payload_idx], aggregates[payload_idx],
		                                            descriptors[payload_idx])) {
			error = "unsupported fused grouped aggregate payload shape";
			return nullptr;
		}
	}

	auto compiler = sljit_create_compiler(nullptr);
	if (!compiler) {
		error = "failed to create SLJIT compiler";
		return nullptr;
	}

	vector<SljitRunCarriedLane> carried_lanes;
	sljit_s32 scratch_count = 5;
	sljit_s32 float_count = 2;
	const bool run_carried =
	    PlanSljitRunCarriedLanes(payloads, descriptors, contract, 7, carried_lanes, scratch_count, float_count);
	if (!run_carried) {
		scratch_count = 5;
		float_count = 2;
	}
	// the run loop keeps a batch's validity array in the seventh saved register
	sljit_emit_enter(compiler, 0, SLJIT_ARGS1V(P), scratch_count | SLJIT_ENTER_FLOAT(float_count), run_carried ? 7 : 6,
	                 SLJIT_GROUPED_STREAM_LOCALS);
	EmitInitSljitNativeVectorLoop(compiler);

	vector<sljit_jump *> fast_count_done;
	if (SljitGroupedFusedCountOnlyFastPathSupported(descriptors)) {
		bool has_count_payload = false;
		for (auto &descriptor : descriptors) {
			has_count_payload = has_count_payload || descriptor.primitive_kind == AggregatePrimitiveUpdateKind::COUNT;
		}

		vector<sljit_jump *> use_generic_loop;
		EmitSljitGroupedFusedCountOnlyFastPathGuards(compiler, has_count_payload, use_generic_loop);
		sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_S3, 0, SLJIT_MEM1(SLJIT_S0),
		               offsetof(SljitNativeVectorInput, aggregate_state_addresses));
		auto fast_loop = EmitSljitRowLoopHead(compiler, fast_count_done);
		sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_S4, 0, SLJIT_MEM2(SLJIT_S3, SLJIT_S1), 3);
		for (idx_t payload_idx = 0; payload_idx < payloads.size(); payload_idx++) {
			auto &descriptor = descriptors[payload_idx];
			const auto state_offset = contract.grouped_state_offsets[descriptor.aggregate_index];
			EmitSljitGroupedAggregateIncrementInt64Immediate(compiler, SLJIT_S4, state_offset,
			                                                 descriptor.state_value_offset);
		}
		EmitSljitRowLoopLatch(compiler, fast_loop, fast_count_done);

		auto generic_loop = sljit_emit_label(compiler);
		for (auto jump : use_generic_loop) {
			sljit_set_label(jump, generic_loop);
		}
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_S1, 0, SLJIT_IMM, 0);
	}

	// a valid payload value of the row at index_reg updates the states at S4
	auto emit_valid_payload_update = [&](idx_t payload_idx, sljit_s32 index_reg) {
		auto &descriptor = descriptors[payload_idx];
		auto &payload = payloads[payload_idx];
		const auto state_offset = contract.grouped_state_offsets[descriptor.aggregate_index];
		const auto source_data_array = offsetof(SljitNativeVectorInput, source_data_array);
		if (descriptor.primitive_kind == AggregatePrimitiveUpdateKind::COUNT) {
			EmitSljitGroupedAggregateIncrementInt64Immediate(compiler, SLJIT_S4, state_offset,
			                                                 descriptor.state_value_offset);
		} else if (descriptor.primitive_kind == AggregatePrimitiveUpdateKind::SUM_INT64) {
			EmitLoadFusedAggregateIntegerData(compiler, source_data_array, payload_idx, payload.integer_kind, index_reg,
			                                  SLJIT_R2);
			EmitSljitGroupedAggregateAccumulateInt64Immediate(compiler, SLJIT_S4, state_offset,
			                                                  descriptor.state_value_offset,
			                                                  descriptor.state_is_set_offset, SLJIT_R2);
		} else if (descriptor.primitive_kind == AggregatePrimitiveUpdateKind::SUM_HUGEINT) {
			if (descriptor.IsDoubleWord()) {
				EmitLoadFusedAggregateHugeintData(compiler, source_data_array, payload_idx, index_reg, SLJIT_R2,
				                                  SLJIT_R3);
				EmitSljitGroupedAggregateAccumulateHugeintValueImmediate(
				    compiler, SLJIT_S4, state_offset, descriptor.state_value_offset, descriptor.state_is_set_offset,
				    SLJIT_R2, SLJIT_R3);
			} else {
				EmitLoadFusedAggregateIntegerData(compiler, source_data_array, payload_idx, payload.integer_kind,
				                                  index_reg, SLJIT_R2);
				EmitSljitGroupedAggregateAccumulateHugeintImmediate(compiler, SLJIT_S4, state_offset,
				                                                    descriptor.state_value_offset,
				                                                    descriptor.state_is_set_offset, SLJIT_R2);
			}
		} else if (descriptor.primitive_kind == AggregatePrimitiveUpdateKind::SUM_DOUBLE) {
			EmitLoadFusedAggregateDoubleData(compiler, source_data_array, payload_idx, index_reg, SLJIT_FR0);
			EmitSljitGroupedAggregateAccumulateDoubleImmediate(compiler, SLJIT_S4, state_offset,
			                                                   descriptor.state_value_offset,
			                                                   descriptor.state_is_set_offset, SLJIT_FR0);
		} else {
			// an extremum or an average of a column: a DOUBLE's bits load as a machine word
			EmitLoadFusedAggregateIntegerData(compiler, source_data_array, payload_idx, payload.integer_kind, index_reg,
			                                  SLJIT_R2);
			EmitSljitGroupedAggregateUpdateValueImmediate(compiler, descriptor, SLJIT_S4, state_offset, SLJIT_R2);
		}
	};
	// a DOUBLE sum or average rounds by the order of its rows, and a DOUBLE extremum keeps the first of equal values
	// (-0.0 and 0.0); the integer updates leave no trace of it
	bool rows_order_invisible = true;
	for (auto &descriptor : descriptors) {
		rows_order_invisible = rows_order_invisible && descriptor.value_abi != SljitAggregatePayloadValueABI::DOUBLE;
	}

	// rows whose states come in runs (every address resolved, no execute selection) carry each run's state in
	// registers: a run's rows update no memory, and its state is stored once, when the next run starts
	vector<sljit_jump *> run_carried_done;
	if (run_carried) {
		sljit_emit_op1(compiler, SLJIT_MOV_U8, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
		               offsetof(SljitNativeVectorInput, aggregate_state_address_runs));
		auto not_in_runs = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0);
		// a batch whose payloads have no selection and no NULLs runs the flat loop, S3 holding the data array; another
		// keeps the row's logical index in S3, which the payloads' selections read
		auto emit_carried_loop = [&](SljitRunCarriedRowShape shape) {
			const bool flat = shape != SljitRunCarriedRowShape::SELECTED;
			sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_S5, 0, SLJIT_MEM1(SLJIT_S0),
			               offsetof(SljitNativeVectorInput, aggregate_state_addresses));
			if (flat) {
				sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_S3, 0, SLJIT_MEM1(SLJIT_S0),
				               offsetof(SljitNativeVectorInput, source_data_array));
			}
			if (shape == SljitRunCarriedRowShape::FLAT_NULLABLE) {
				sljit_emit_op1(compiler, SLJIT_MOV_P, SljitSavedRegisterAt(6), 0, SLJIT_MEM1(SLJIT_S0),
				               offsetof(SljitNativeVectorInput, source_validity_array));
			}
			sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_S4, 0, SLJIT_IMM, 0);
			vector<sljit_jump *> carried_rows_done;
			auto carried_loop = EmitSljitRowLoopHead(compiler, carried_rows_done);
			if (!flat) {
				sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_S3, 0, SLJIT_S1, 0);
			}
			sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
			               offsetof(SljitNativeVectorInput, aggregate_state_address_sel));
			sljit_emit_op1(compiler, SLJIT_MOV_U32, SLJIT_R1, 0, SLJIT_MEM2(SLJIT_R0, SLJIT_S1), 2);
			sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_MEM2(SLJIT_S5, SLJIT_R1), 3);
			auto same_run = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R0, 0, SLJIT_S4, 0);
			auto first_run = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_S4, 0, SLJIT_IMM, 0);
			EmitSljitRunCarriedStore(compiler, descriptors, carried_lanes);
			sljit_set_label(first_run, sljit_emit_label(compiler));
			sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_S4, 0, SLJIT_R0, 0);
			EmitSljitRunCarriedLoad(compiler, descriptors, carried_lanes);
			sljit_set_label(same_run, sljit_emit_label(compiler));
			EmitSljitRunCarriedRow(compiler, payloads, descriptors, carried_lanes, shape);
			EmitSljitRowLoopLatch(compiler, carried_loop, carried_rows_done);
			SetSljitJumpLabels(carried_rows_done, sljit_emit_label(compiler));
			auto no_rows = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_S4, 0, SLJIT_IMM, 0);
			EmitSljitRunCarriedStore(compiler, descriptors, carried_lanes);
			run_carried_done.push_back(no_rows);
			run_carried_done.push_back(sljit_emit_jump(compiler, SLJIT_JUMP));
		};
		sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
		               offsetof(SljitNativeVectorInput, source_sel_array));
		auto selected_rows = sljit_emit_cmp(compiler, SLJIT_NOT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0);
		sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
		               offsetof(SljitNativeVectorInput, source_validity_array));
		auto nullable_rows = sljit_emit_cmp(compiler, SLJIT_NOT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0);
		emit_carried_loop(SljitRunCarriedRowShape::FLAT);
		sljit_set_label(nullable_rows, sljit_emit_label(compiler));
		emit_carried_loop(SljitRunCarriedRowShape::FLAT_NULLABLE);
		sljit_set_label(selected_rows, sljit_emit_label(compiler));
		emit_carried_loop(SljitRunCarriedRowShape::SELECTED);
		sljit_set_label(not_in_runs, sljit_emit_label(compiler));
	}
	// Rows that reach their states through a selection of addresses (one address per distinct group, as a storage
	// dictionary's groups resolve), with flat payloads and no NULLs: the bases stay in registers and nothing is
	// checked per row
	vector<sljit_jump *> use_generic_loop;
	for (auto offset :
	     {offsetof(SljitNativeVectorInput, execute_sel), offsetof(SljitNativeVectorInput, source_sel_array),
	      offsetof(SljitNativeVectorInput, source_validity_array)}) {
		sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0), NumericCast<sljit_sw>(offset));
		use_generic_loop.push_back(sljit_emit_cmp(compiler, SLJIT_NOT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0));
	}
	sljit_emit_op1(compiler, SLJIT_MOV_U8, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
	               offsetof(SljitNativeVectorInput, aggregate_state_addresses_by_loop_index));
	use_generic_loop.push_back(sljit_emit_cmp(compiler, SLJIT_NOT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0));
	sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_S3, 0, SLJIT_MEM1(SLJIT_S0),
	               offsetof(SljitNativeVectorInput, aggregate_state_address_sel));
	use_generic_loop.push_back(sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_S3, 0, SLJIT_IMM, 0));
	sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_S5, 0, SLJIT_MEM1(SLJIT_S0),
	               offsetof(SljitNativeVectorInput, aggregate_state_addresses));
	auto emit_selected_address_row = [&]() {
		sljit_emit_op1(compiler, SLJIT_MOV_U32, SLJIT_R1, 0, SLJIT_MEM2(SLJIT_S3, SLJIT_S1), 2);
		sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_S4, 0, SLJIT_MEM2(SLJIT_S5, SLJIT_R1), 3);
		auto skip_selected_address_row = EmitSljitDeferRowWithUnresolvedState(compiler, SLJIT_S1);
		for (idx_t payload_idx = 0; payload_idx < payloads.size(); payload_idx++) {
			auto &descriptor = descriptors[payload_idx];
			if (descriptor.primitive_kind == AggregatePrimitiveUpdateKind::COUNT_STAR) {
				EmitSljitGroupedAggregateIncrementInt64Immediate(
				    compiler, SLJIT_S4, contract.grouped_state_offsets[descriptor.aggregate_index],
				    descriptor.state_value_offset);
				continue;
			}
			emit_valid_payload_update(payload_idx, SLJIT_S1);
		}
		sljit_set_label(skip_selected_address_row, sljit_emit_label(compiler));
	};
	// rows reaching one state per run of their keys run in streams
	if (rows_order_invisible) {
		EmitSljitRowStreams(compiler, 0, emit_selected_address_row);
	}
	vector<sljit_jump *> selected_address_done;
	auto selected_address_loop = EmitSljitRowLoopHead(compiler, selected_address_done);
	emit_selected_address_row();
	EmitSljitRowLoopLatch(compiler, selected_address_loop, selected_address_done);
	auto generic_loop_start = sljit_emit_label(compiler);
	for (auto jump : use_generic_loop) {
		sljit_set_label(jump, generic_loop_start);
	}

	auto emit_row = [&]() {
		EmitLoadFusedAggregateExecuteIndex(compiler);
		EmitLoadGroupedAggregateStateAddress(compiler, SLJIT_S4, SLJIT_S3);
		auto skip_row = EmitSljitDeferRowWithUnresolvedState(compiler, SLJIT_S3);
		for (idx_t payload_idx = 0; payload_idx < payloads.size(); payload_idx++) {
			auto &descriptor = descriptors[payload_idx];
			const auto state_offset = contract.grouped_state_offsets[descriptor.aggregate_index];
			if (descriptor.primitive_kind == AggregatePrimitiveUpdateKind::COUNT_STAR) {
				EmitSljitGroupedAggregateIncrementInt64Immediate(compiler, SLJIT_S4, state_offset,
				                                                 descriptor.state_value_offset);
				continue;
			}
			EmitLoadFusedAggregateSourceIndex(compiler, offsetof(SljitNativeVectorInput, source_sel_array), payload_idx,
			                                  SLJIT_R1, true);
			auto source_is_null = EmitFusedAggregateJumpIfValidityNull(
			    compiler, offsetof(SljitNativeVectorInput, source_validity_array), payload_idx, SLJIT_R1);
			emit_valid_payload_update(payload_idx, SLJIT_R1);
			sljit_set_label(source_is_null, sljit_emit_label(compiler));
		}
		sljit_set_label(skip_row, sljit_emit_label(compiler));
	};
	if (rows_order_invisible) {
		EmitSljitRowStreams(compiler, 0, emit_row);
	}
	vector<sljit_jump *> done;
	auto loop = EmitSljitRowLoopHead(compiler, done);
	emit_row();
	EmitSljitRowLoopLatch(compiler, loop, done);

	auto done_label = sljit_emit_label(compiler);
	SetSljitJumpLabels(fast_count_done, done_label);
	SetSljitJumpLabels(selected_address_done, done_label);
	SetSljitJumpLabels(run_carried_done, done_label);
	SetSljitJumpLabels(done, done_label);
	sljit_emit_return_void(compiler);

	return FinishSljitCode(compiler, function, error);
}

} // namespace duckdb
