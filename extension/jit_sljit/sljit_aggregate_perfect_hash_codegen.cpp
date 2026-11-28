#include "sljit_aggregate_perfect_hash_codegen.hpp"

#include "sljit_aggregate_perfect_hash_local_codegen.hpp"
#include "sljit_aggregate_primitive_codegen.hpp"
#include "sljit_codegen_internal.hpp"

namespace duckdb {

template <class EMIT_GROUP>
static void EmitSljitLocalPerfectHashGroupIndexLoop(struct sljit_compiler *compiler, idx_t group_count,
                                                    EMIT_GROUP &&emit_group) {
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_S1, 0, SLJIT_IMM, 0);
	auto loop = EmitSljitLoopHeadLabel(compiler);
	auto done =
	    sljit_emit_cmp(compiler, SLJIT_GREATER_EQUAL, SLJIT_S1, 0, SLJIT_IMM, NumericCast<sljit_sw>(group_count));
	emit_group();
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_S1, 0, SLJIT_S1, 0, SLJIT_IMM, 1);
	sljit_set_label(sljit_emit_jump(compiler, SLJIT_JUMP), loop);
	sljit_set_label(done, sljit_emit_label(compiler));
}

void EmitZeroSljitDensePerfectHashAggregateReduction(struct sljit_compiler *compiler,
                                                     const SljitDensePerfectHashAggregateReductionPlan &plan) {
	if (!plan.Ready()) {
		return;
	}
	EmitSljitLocalPerfectHashGroupIndexLoop(compiler, plan.group_count, [&]() {
		EmitSljitPerfectHashReductionStatePointer(compiler, plan, SLJIT_S1, SLJIT_S2);
		if (plan.group_seen_offset >= 0) {
			EmitStoreSljitLocalArrayImmediate(compiler, plan.group_seen_offset, SLJIT_S1, 0);
		}
		for (auto &lane : plan.lanes) {
			if (lane.count_offset >= 0) {
				sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_S2), lane.count_offset, SLJIT_IMM, 0);
			}
			if (lane.lower_offset >= 0) {
				sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_S2), lane.lower_offset, SLJIT_IMM, 0);
			}
			if (lane.upper_offset >= 0) {
				sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_S2), lane.upper_offset, SLJIT_IMM, 0);
			}
			if (lane.saw_offset >= 0) {
				sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_S2), lane.saw_offset, SLJIT_IMM, 0);
			}
		}
	});
}

void EmitMarkSljitDensePerfectHashGroupSeen(struct sljit_compiler *compiler,
                                            const SljitDensePerfectHashAggregateReductionPlan &plan,
                                            sljit_s32 group_index_reg) {
	if (!plan.Ready()) {
		return;
	}
	if (plan.group_seen_offset >= 0) {
		EmitStoreSljitLocalArrayImmediate(compiler, plan.group_seen_offset, group_index_reg, 1);
	}
}

void EmitSljitPerfectHashReductionStatePointer(struct sljit_compiler *compiler,
                                               const SljitDensePerfectHashAggregateReductionPlan &plan,
                                               sljit_s32 reduction_index_reg, sljit_s32 state_pointer_reg) {
	D_ASSERT(plan.Ready());
	D_ASSERT(plan.state_rows_offset >= 0);
	D_ASSERT((sljit_uw(1) << plan.state_row_shift) >= sizeof(sljit_sw));
	D_ASSERT(reduction_index_reg != SLJIT_R3);
	D_ASSERT(state_pointer_reg != SLJIT_R3);
	sljit_emit_op2(compiler, SLJIT_SHL, SLJIT_R3, 0, reduction_index_reg, 0, SLJIT_IMM, plan.state_row_shift);
	sljit_get_local_base(compiler, state_pointer_reg, 0, plan.state_rows_offset);
	sljit_emit_op2(compiler, SLJIT_ADD, state_pointer_reg, 0, state_pointer_reg, 0, SLJIT_R3, 0);
}

void EmitSljitPerfectHashJumpIfFirstTouch(struct sljit_compiler *compiler, sljit_s32 group_index_reg,
                                          const SljitPerfectHashTableRegisters &table,
                                          vector<SljitPerfectHashFirstTouchSite> &sites) {
	auto states_marked = table.group_flags;
	if (!states_marked) {
		sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
		               offsetof(SljitNativeVectorInput, perfect_hash_group_states_marked));
		states_marked = SLJIT_R0;
	}
	sljit_emit_op1(compiler, SLJIT_MOV_U8, SLJIT_R0, 0, SLJIT_MEM2(states_marked, group_index_reg), 0);
	SljitPerfectHashFirstTouchSite site;
	site.first_touch = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0);
	site.resume = sljit_emit_label(compiler);
	sites.push_back(site);
}

void EmitSljitDensePerfectHashIncrementCount(struct sljit_compiler *compiler,
                                             const SljitDensePerfectHashAggregateReductionLane &lane,
                                             sljit_s32 state_pointer_reg) {
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R3, 0, SLJIT_MEM1(state_pointer_reg), lane.count_offset);
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R3, 0, SLJIT_R3, 0, SLJIT_IMM, 1);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(state_pointer_reg), lane.count_offset, SLJIT_R3, 0);
}

static void EmitSljitDensePerfectHashAccumulateInt64(struct sljit_compiler *compiler,
                                                     const SljitDensePerfectHashAggregateReductionLane &lane,
                                                     sljit_s32 state_pointer_reg, sljit_s32 value_reg) {
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R3, 0, SLJIT_MEM1(state_pointer_reg), lane.lower_offset);
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R3, 0, SLJIT_R3, 0, value_reg, 0);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(state_pointer_reg), lane.lower_offset, SLJIT_R3, 0);
	if (lane.saw_offset >= 0) {
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(state_pointer_reg), lane.saw_offset, SLJIT_IMM, 1);
	}
}

static void EmitSljitDensePerfectHashAccumulateHugeint(struct sljit_compiler *compiler,
                                                       const SljitDensePerfectHashAggregateReductionLane &lane,
                                                       sljit_s32 state_pointer_reg, sljit_s32 value_reg) {
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R3, 0, SLJIT_MEM1(state_pointer_reg), lane.lower_offset);
	if (lane.batch_lower_never_overflows) {
		sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R3, 0, SLJIT_R3, 0, value_reg, 0);
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(state_pointer_reg), lane.lower_offset, SLJIT_R3, 0);
		if (lane.saw_offset >= 0) {
			sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(state_pointer_reg), lane.saw_offset, SLJIT_IMM, 1);
		}
		return;
	}
	sljit_emit_op2(compiler, SLJIT_ASHR, SLJIT_R4, 0, value_reg, 0, SLJIT_IMM, 63);
	sljit_emit_op2(compiler, SLJIT_ADD | SLJIT_SET_CARRY, SLJIT_R3, 0, SLJIT_R3, 0, value_reg, 0);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(state_pointer_reg), lane.lower_offset, SLJIT_R3, 0);
	sljit_emit_op_flags(compiler, SLJIT_MOV, SLJIT_R1, 0, SLJIT_CARRY);
	sljit_emit_op2(compiler, SLJIT_OR, SLJIT_R2, 0, SLJIT_R4, 0, SLJIT_R1, 0);
	auto no_upper_update = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R2, 0, SLJIT_IMM, 0);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R3, 0, SLJIT_MEM1(state_pointer_reg), lane.upper_offset);
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R3, 0, SLJIT_R3, 0, SLJIT_R4, 0);
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R3, 0, SLJIT_R3, 0, SLJIT_R1, 0);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(state_pointer_reg), lane.upper_offset, SLJIT_R3, 0);
	sljit_set_label(no_upper_update, sljit_emit_label(compiler));
	if (lane.saw_offset >= 0) {
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(state_pointer_reg), lane.saw_offset, SLJIT_IMM, 1);
	}
}

void EmitSljitDensePerfectHashAccumulate(struct sljit_compiler *compiler,
                                         const SljitDensePerfectHashAggregateReductionLane &lane,
                                         AggregatePrimitiveUpdateKind kind, sljit_s32 state_pointer_reg,
                                         sljit_s32 value_reg) {
	if (kind == AggregatePrimitiveUpdateKind::SUM_HUGEINT) {
		EmitSljitDensePerfectHashAccumulateHugeint(compiler, lane, state_pointer_reg, value_reg);
	} else {
		EmitSljitDensePerfectHashAccumulateInt64(compiler, lane, state_pointer_reg, value_reg);
	}
}

} // namespace duckdb
