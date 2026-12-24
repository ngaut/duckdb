//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_hash_join_probe_regular_key_codegen.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_hash_join_probe_key_codegen.hpp"
#include "sljit_hash_join_probe_loop_codegen.hpp"
#include "sljit_hash_join_probe_regular_codegen_util.hpp"
#include "sljit_hash_join_probe_regular_input_codegen.hpp"
#include "sljit_hash_join_probe_regular_setup_codegen.hpp"
#include "sljit_join_probe_codegen.hpp"

#include "duckdb/common/numeric_utils.hpp"

#include "sljitLir.h"

#include <cstddef>

namespace duckdb {

struct SljitRegularHashJoinProbeKeyJumps {
	vector<struct sljit_jump *> equality_key_mismatches;
	vector<struct sljit_jump *> predicate_key_mismatches;
};

struct SljitRegularHashJoinProbeHashJumps {
	vector<struct sljit_jump *> source_is_null;
	vector<struct sljit_jump *> no_match;
};

//! Leaves the probe row's position in the directory in R1; a key outside the directory has no match
static inline SljitRegularHashJoinProbeHashJumps
EmitHashJoinDirectoryPosition(struct sljit_compiler *compiler, const SljitNativeHashJoinProbePlan &plan,
                              const SljitHashJoinProbeCodegenConfig &config,
                              const SljitRegularHashJoinProbeRegisters &registers) {
	auto &key = plan.keys[0];
	const auto source_index_reg = registers.source_index_reg;
	const auto min = registers.directory_min_reg ? registers.directory_min_reg : SLJIT_MEM1(SLJIT_S0);
	const auto min_offset =
	    registers.directory_min_reg ? 0 : offsetof(SljitNativeRegularHashJoinProbeInput, directory_min);
	const auto size = registers.directory_size_reg ? registers.directory_size_reg : SLJIT_MEM1(SLJIT_S0);
	const auto size_offset =
	    registers.directory_size_reg ? 0 : offsetof(SljitNativeRegularHashJoinProbeInput, directory_size);

	SljitRegularHashJoinProbeHashJumps jumps;
	EmitLoadRegularHashJoinRowSourceIndex(compiler, config, registers, SLJIT_R0);
	if (!registers.assume_all_keys_valid) {
		EmitLoadRegularHashJoinSourceIndex(compiler, 0, SLJIT_R1, SLJIT_R0);
	}
	auto source_null = EmitJumpIfRegularHashJoinSourceNull(compiler, 0, source_index_reg, SLJIT_R0, SLJIT_R4,
	                                                       registers.assume_all_keys_valid);
	auto source_data_reg = EmitPrepareRegularHashJoinSourceData(compiler, 0, SLJIT_R0, registers.source_data_regs);
	EmitLoadHashJoinSourceKey(compiler, 0, key.key_kind, SLJIT_R2, source_data_reg, source_index_reg, 0, SLJIT_R4);
	sljit_emit_op2(compiler, SLJIT_SUB, SLJIT_R1, 0, SLJIT_R2, 0, min, min_offset);
	jumps.no_match.push_back(
	    sljit_emit_cmp(compiler, SLJIT_GREATER_EQUAL, SLJIT_R1, 0, size, NumericCast<sljit_sw>(size_offset)));
	if (!source_null) {
		return jumps;
	}
	if (!key.null_equal) {
		jumps.source_is_null.push_back(source_null);
		return jumps;
	}
	auto position_ready = sljit_emit_jump(compiler, SLJIT_JUMP);
	sljit_set_label(source_null, sljit_emit_label(compiler));
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R1, 0, size, NumericCast<sljit_sw>(size_offset));
	sljit_set_label(position_ready, sljit_emit_label(compiler));
	return jumps;
}

//! Loads what the directory holds at position R1 into R0: the key's first build row, or a bitmap's bit. Returns the
//! jump of a key no build row has
static inline struct sljit_jump *EmitHashJoinDirectoryLookup(struct sljit_compiler *compiler,
                                                             const SljitHashJoinProbeCodegenConfig &config) {
	if (config.lookup == ExecutionHashJoinLookup::ROWS) {
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R0, 0, SLJIT_MEM2(SLJIT_S4, SLJIT_R1), 3);
		return sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0);
	}
	sljit_emit_op2(compiler, SLJIT_LSHR, SLJIT_R0, 0, SLJIT_R1, 0, SLJIT_IMM, 6);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R0, 0, SLJIT_MEM2(SLJIT_S4, SLJIT_R0), 3);
	sljit_emit_op2(compiler, SLJIT_AND, SLJIT_R4, 0, SLJIT_R1, 0, SLJIT_IMM, 63);
	sljit_emit_op2(compiler, SLJIT_LSHR, SLJIT_R0, 0, SLJIT_R0, 0, SLJIT_R4, 0);
	sljit_emit_op2(compiler, SLJIT_AND | SLJIT_SET_Z, SLJIT_R0, 0, SLJIT_R0, 0, SLJIT_IMM, 1);
	return sljit_emit_jump(compiler, SLJIT_ZERO);
}

static void SLJIT_FUNC SljitMarkHashJoinDirectoryMatch(SljitNativeRegularHashJoinProbeInput *input, sljit_uw position) {
	input->directory_matches[position / 64].fetch_or(uint64_t(1) << (position % 64), std::memory_order_relaxed);
}

//! Marks position R1 as matched. Threads share the words, so setting a bit is atomic; a bit already set is left alone.
//! Clobbers the scratch registers
static inline void EmitMarkHashJoinDirectoryMatch(struct sljit_compiler *compiler) {
	static_assert(sizeof(atomic<uint64_t>) == sizeof(uint64_t), "a bitmap word holds its atomic flags alone");
	sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
	               offsetof(SljitNativeRegularHashJoinProbeInput, directory_matches));
	sljit_emit_op2(compiler, SLJIT_LSHR, SLJIT_R2, 0, SLJIT_R1, 0, SLJIT_IMM, 6);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R0, 0, SLJIT_MEM2(SLJIT_R0, SLJIT_R2), 3);
	sljit_emit_op2(compiler, SLJIT_AND, SLJIT_R4, 0, SLJIT_R1, 0, SLJIT_IMM, 63);
	sljit_emit_op2(compiler, SLJIT_LSHR, SLJIT_R0, 0, SLJIT_R0, 0, SLJIT_R4, 0);
	sljit_emit_op2(compiler, SLJIT_AND | SLJIT_SET_Z, SLJIT_R0, 0, SLJIT_R0, 0, SLJIT_IMM, 1);
	auto already_marked = sljit_emit_jump(compiler, SLJIT_NOT_ZERO);
	sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_S0, 0);
	sljit_emit_icall(compiler, SLJIT_CALL, SLJIT_ARGS2V(P, W), SLJIT_IMM,
	                 SLJIT_FUNC_ADDR(SljitMarkHashJoinDirectoryMatch));
	sljit_set_label(already_marked, sljit_emit_label(compiler));
}

static inline SljitRegularHashJoinProbeHashJumps
EmitRegularHashJoinProbeHash(struct sljit_compiler *compiler, const SljitNativeHashJoinProbePlan &plan,
                             const SljitHashJoinProbeCodegenConfig &config,
                             const SljitRegularHashJoinProbeRegisters &registers) {
	auto &keys = plan.keys;
	const auto equality_key_count = plan.equality_key_count;
	const auto hash_multiplier_reg = registers.hash_multiplier_reg;
	const auto pointer_mask_reg = registers.pointer_mask_reg;
	const auto bitmask_reg = registers.bitmask_reg;
	const auto source_index_reg = registers.source_index_reg;
	const auto &source_data_regs = registers.source_data_regs;
	const bool assume_all_keys_valid = registers.assume_all_keys_valid;

	EmitLoadRegularHashJoinRowSourceIndex(compiler, config, registers, SLJIT_R0);

	SljitRegularHashJoinProbeHashJumps jumps;
	for (idx_t key_idx = 0; key_idx < equality_key_count; key_idx++) {
		auto &key = keys[key_idx];
		if (!assume_all_keys_valid) {
			EmitLoadRegularHashJoinSourceIndex(compiler, key_idx, SLJIT_R1, SLJIT_R0);
		}
		auto source_null = EmitJumpIfRegularHashJoinSourceNull(compiler, key_idx, source_index_reg, SLJIT_R0, SLJIT_R4,
		                                                       assume_all_keys_valid);
		if (!key.null_equal || assume_all_keys_valid) {
			if (source_null) {
				jumps.source_is_null.push_back(source_null);
			}
			auto source_data_reg = EmitPrepareRegularHashJoinSourceData(compiler, key_idx, SLJIT_R0, source_data_regs);
			EmitHashJoinKeyHashFromSourceData(compiler, key_idx, key.key_kind, SLJIT_R2, source_data_reg,
			                                  source_index_reg, SLJIT_R4, hash_multiplier_reg);
		} else {
			auto source_data_reg = EmitPrepareRegularHashJoinSourceData(compiler, key_idx, SLJIT_R0, source_data_regs);
			EmitHashJoinKeyHashFromSourceData(compiler, key_idx, key.key_kind, SLJIT_R2, source_data_reg,
			                                  source_index_reg, SLJIT_R4, hash_multiplier_reg);
			auto source_hash_ready = sljit_emit_jump(compiler, SLJIT_JUMP);
			sljit_set_label(source_null, sljit_emit_label(compiler));
			sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R2, 0, SLJIT_IMM, DuckDBNullHashImmediate());
			sljit_set_label(source_hash_ready, sljit_emit_label(compiler));
		}
		if (key_idx == 0) {
			sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R3, 0, SLJIT_R2, 0);
		} else {
			EmitDuckDBCombineHashScalar(compiler, SLJIT_R3, SLJIT_R2, SLJIT_R4, hash_multiplier_reg);
		}
	}
	if (config.UsesBloomFilter()) {
		jumps.no_match.push_back(
		    EmitJumpIfRegularHashJoinBloomMiss(compiler, SLJIT_R3, SLJIT_R0, SLJIT_R1, SLJIT_R2, SLJIT_R4));
	}
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R1, 0, SLJIT_R3, 0);
	EmitLoadHashJoinPointerMask(compiler, SLJIT_R4, pointer_mask_reg);
	sljit_emit_op2(compiler, SLJIT_OR, SLJIT_R3, 0, SLJIT_R3, 0, SLJIT_R4, 0);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R4, 0, SLJIT_MEM1(SLJIT_S0),
	               offsetof(SljitNativeRegularHashJoinProbeInput, bucket_shift));
	sljit_emit_op2(compiler, SLJIT_LSHR, SLJIT_R1, 0, SLJIT_R1, 0, SLJIT_R4, 0);
	EmitApplyHashJoinBitmask(compiler, SLJIT_R1, SLJIT_R4, bitmask_reg);
	return jumps;
}

static inline struct sljit_jump *EmitRegularHashJoinSaltMismatch(struct sljit_compiler *compiler,
                                                                 const SljitHashJoinProbeCodegenConfig &config,
                                                                 sljit_s32 pointer_mask_reg) {
	if (!config.HasRuntimeLayout() && !config.UsesSalt()) {
		return nullptr;
	}

	struct sljit_jump *skip_salt = nullptr;
	if (config.HasRuntimeLayout()) {
		EmitLoadHashJoinProbeLayoutKind(compiler, SLJIT_R4);
		auto no_chain_salt =
		    sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R4, 0, SLJIT_IMM,
		                   SljitHashJoinProbeLayoutImmediate(SljitHashJoinProbeLayoutKind::NO_CHAIN_SALT));
		auto chain_salt =
		    sljit_emit_cmp(compiler, SLJIT_GREATER_EQUAL, SLJIT_R4, 0, SLJIT_IMM,
		                   SljitHashJoinProbeLayoutImmediate(SljitHashJoinProbeLayoutKind::CHAIN_SALT_DIRECT));
		skip_salt = sljit_emit_jump(compiler, SLJIT_JUMP);
		auto salt_layout = sljit_emit_label(compiler);
		sljit_set_label(no_chain_salt, salt_layout);
		sljit_set_label(chain_salt, salt_layout);
	}

	EmitLoadHashJoinPointerMask(compiler, SLJIT_R4, pointer_mask_reg);
	sljit_emit_op2(compiler, SLJIT_OR, SLJIT_R4, 0, SLJIT_R0, 0, SLJIT_R4, 0);
	auto salt_mismatch = sljit_emit_cmp(compiler, SLJIT_NOT_EQUAL, SLJIT_R4, 0, SLJIT_R3, 0);
	if (skip_salt) {
		sljit_set_label(skip_salt, sljit_emit_label(compiler));
	}
	return salt_mismatch;
}

//! Compares a FLOAT or DOUBLE probe value with the build row at R0. Clobbers R2, R3, FR0 and FR1.
static inline void EmitFloatingHashJoinPredicateMismatch(struct sljit_compiler *compiler,
                                                         const SljitNativeHashJoinProbeKeyPlan &key,
                                                         sljit_s32 source_data_reg, sljit_s32 source_index_reg,
                                                         vector<struct sljit_jump *> &mismatches) {
	const bool single_precision = key.key_kind == SljitNativeHashJoinKeyKind::FLOAT;
	const auto load_op = single_precision ? SLJIT_MOV_F32 : SLJIT_MOV_F64;
	sljit_emit_fop1(compiler, load_op, SLJIT_FR0, 0, SLJIT_MEM2(source_data_reg, source_index_reg),
	                SljitHashJoinKeyScale(key.key_kind));
	sljit_emit_fop1(compiler, load_op, SLJIT_FR1, 0, SLJIT_MEM1(SLJIT_R0),
	                NumericCast<sljit_sw>(key.key_layout_offset));
	vector<struct sljit_jump *> matches;
	EmitSljitDuckDBDoubleCompareJumps(compiler, SljitHashJoinPredicateCompareOp(key.comparison_type), single_precision,
	                                  false, matches, mismatches);
	auto matched = sljit_emit_label(compiler);
	for (auto jump : matches) {
		sljit_set_label(jump, matched);
	}
}

static inline SljitRegularHashJoinProbeKeyJumps
EmitRegularHashJoinKeyChecks(struct sljit_compiler *compiler, const SljitNativeHashJoinProbePlan &plan,
                             const SljitHashJoinProbeCodegenConfig &config,
                             const SljitRegularHashJoinProbeRegisters &registers) {
	auto &keys = plan.keys;
	const auto equality_key_count = plan.equality_key_count;
	const auto source_index_reg = registers.source_index_reg;
	const auto &source_data_regs = registers.source_data_regs;
	const bool assume_all_keys_valid = registers.assume_all_keys_valid;

	SljitRegularHashJoinProbeKeyJumps jumps;
	// a directory finds the rows of its equality key
	for (idx_t key_idx = config.LooksUpDirectory() ? 1 : 0; key_idx < keys.size(); key_idx++) {
		auto &key = keys[key_idx];
		if (!assume_all_keys_valid) {
			EmitLoadRegularHashJoinSourceIndex(compiler, key_idx, SLJIT_R1, SLJIT_R4);
		}
		if (key_idx >= equality_key_count) {
			auto source_null = EmitJumpIfRegularHashJoinSourceNull(compiler, key_idx, source_index_reg, SLJIT_R2,
			                                                       SLJIT_R4, assume_all_keys_valid);
			if (source_null) {
				jumps.predicate_key_mismatches.push_back(source_null);
			}
			auto rhs_null =
			    EmitJumpIfHashJoinRhsKeyNull(compiler, key_idx, SLJIT_R0, SLJIT_R2, SLJIT_R4, assume_all_keys_valid);
			if (rhs_null) {
				jumps.predicate_key_mismatches.push_back(rhs_null);
			}
			auto source_data_reg = EmitPrepareRegularHashJoinSourceData(compiler, key_idx, SLJIT_R4, source_data_regs);
			if (SljitHashJoinKeyKindIsFloating(key.key_kind)) {
				EmitFloatingHashJoinPredicateMismatch(compiler, key, source_data_reg, source_index_reg,
				                                      jumps.predicate_key_mismatches);
				continue;
			}
			EmitLoadHashJoinSourceKey(compiler, key_idx, key.key_kind, SLJIT_R2, source_data_reg, source_index_reg, 0,
			                          SLJIT_R3, false);
			sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R4, 0, SLJIT_R0, 0, SLJIT_IMM,
			               NumericCast<sljit_sw>(key.key_layout_offset));
			EmitLoadHashJoinKey(compiler, key.key_kind, SLJIT_R4, SLJIT_R4, SLJIT_IMM, 0);
			jumps.predicate_key_mismatches.push_back(
			    sljit_emit_cmp(compiler, SljitHashJoinPredicateMismatchComparison(key.comparison_type, key.key_kind),
			                   SLJIT_R2, 0, SLJIT_R4, 0));
		} else if (key.null_equal && !assume_all_keys_valid) {
			auto source_null = EmitJumpIfRegularHashJoinSourceNull(compiler, key_idx, SLJIT_R1, SLJIT_R2, SLJIT_R4);
			jumps.equality_key_mismatches.push_back(
			    EmitJumpIfHashJoinRhsKeyNull(compiler, key_idx, SLJIT_R0, SLJIT_R2, SLJIT_R4));
			EmitHashJoinEqualityKeyMismatch(compiler, key_idx, key.key_kind,
			                                NumericCast<sljit_sw>(key.key_layout_offset), jumps.equality_key_mismatches,
			                                source_data_regs, source_index_reg);
			auto key_done = sljit_emit_jump(compiler, SLJIT_JUMP);

			sljit_set_label(source_null, sljit_emit_label(compiler));
			auto rhs_null_match = EmitJumpIfHashJoinRhsKeyNull(compiler, key_idx, SLJIT_R0, SLJIT_R2, SLJIT_R4);
			jumps.equality_key_mismatches.push_back(sljit_emit_jump(compiler, SLJIT_JUMP));
			auto nulls_match = sljit_emit_label(compiler);
			sljit_set_label(rhs_null_match, nulls_match);
			sljit_set_label(key_done, nulls_match);
		} else {
			auto rhs_null =
			    EmitJumpIfHashJoinRhsKeyNull(compiler, key_idx, SLJIT_R0, SLJIT_R2, SLJIT_R4, assume_all_keys_valid);
			if (rhs_null) {
				jumps.equality_key_mismatches.push_back(rhs_null);
			}
			EmitHashJoinEqualityKeyMismatch(compiler, key_idx, key.key_kind,
			                                NumericCast<sljit_sw>(key.key_layout_offset), jumps.equality_key_mismatches,
			                                source_data_regs, source_index_reg);
		}
	}
	return jumps;
}

} // namespace duckdb
