//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_typed_expression_string_codegen.cpp
//
//
//===----------------------------------------------------------------------===//

#include "sljit_codegen_internal.hpp"
#include "sljit_kernel_frame.hpp"
#include "sljit_string_chunk_codegen.hpp"
#include "sljit_string_test_runtime.hpp"
#include "sljit_typed_expression_plan.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/helper.hpp"
#include "duckdb/common/types/string_type.hpp"

namespace duckdb {

static_assert(sizeof(string_t) == 16, "SLJIT string matches expect DuckDB's string_t layout");
static constexpr sljit_sw SLJIT_STRING_T_SHIFT = 4;
static constexpr sljit_sw SLJIT_STRING_LENGTH_OFFSET = 0;
static constexpr sljit_sw SLJIT_STRING_INLINE_OFFSET = sizeof(uint32_t);
static constexpr sljit_sw SLJIT_STRING_POINTER_OFFSET = sizeof(uint32_t) + string_t::PREFIX_BYTES;

//! R0 = the row's string_t; clobbers R1
static void EmitLoadSljitStringMatchString(struct sljit_compiler *compiler, idx_t source_index,
                                           SljitTypedExpressionTreeFastIndexMode index_mode,
                                           const vector<SljitTypedExpressionTreeLoopHoist> *hoists) {
	sljit_s32 data_reg;
	sljit_s32 index_reg;
	EmitSljitTypedExpressionTreeFastSourceRow(compiler, source_index, index_mode, hoists, data_reg, index_reg);
	sljit_emit_op2_shift(compiler, SLJIT_ADD | SLJIT_SHL_IMM, SLJIT_R0, 0, data_reg, 0, index_reg, 0,
	                     SLJIT_STRING_T_SHIFT);
}

//! R2 = the length of the string in R0
static void EmitLoadSljitStringMatchLength(struct sljit_compiler *compiler) {
	sljit_emit_op1(compiler, SLJIT_MOV_U32, SLJIT_R2, 0, SLJIT_MEM1(SLJIT_R0), SLJIT_STRING_LENGTH_OFFSET);
}

//! R4 = the bytes of the string in R0 (length R2): inline after its length, or behind its pointer
static void EmitLoadSljitStringMatchBytes(struct sljit_compiler *compiler) {
	auto non_inlined =
	    sljit_emit_cmp(compiler, SLJIT_GREATER, SLJIT_R2, 0, SLJIT_IMM, NumericCast<sljit_sw>(string_t::INLINE_LENGTH));
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R4, 0, SLJIT_R0, 0, SLJIT_IMM, SLJIT_STRING_INLINE_OFFSET);
	auto have_bytes = sljit_emit_jump(compiler, SLJIT_JUMP);
	sljit_set_label(non_inlined, sljit_emit_label(compiler));
	sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R4, 0, SLJIT_MEM1(SLJIT_R0), SLJIT_STRING_POINTER_OFFSET);
	sljit_set_label(have_bytes, sljit_emit_label(compiler));
}

//! Jumps to mismatch where the constant's bytes [begin, end) differ from the bytes from base + offset on; clobbers R3
static void EmitSljitStringBytesMismatch(struct sljit_compiler *compiler, const string &constant, idx_t begin,
                                         idx_t end, sljit_s32 base, sljit_sw offset, vector<sljit_jump *> &mismatch) {
	for (idx_t byte_idx = begin; byte_idx < end;) {
		const auto chunk_size = SljitStringCompareChunkSize(end - byte_idx);
		sljit_emit_mem(compiler, SljitStringChunkLoadOp(chunk_size) | SLJIT_MEM_UNALIGNED, SLJIT_R3, SLJIT_MEM1(base),
		               offset + NumericCast<sljit_sw>(byte_idx - begin));
		mismatch.push_back(sljit_emit_cmp(compiler, SLJIT_NOT_EQUAL, SLJIT_R3, 0, SLJIT_IMM,
		                                  SljitStringChunkImmediate(constant, byte_idx, chunk_size)));
		byte_idx += chunk_size;
	}
}

//! Jumps to mismatch where the string in R0, at least as long as the constant, does not start with it: the first bytes
//! are those string_t keeps inline for any string, the rest are read through the string's bytes
static void EmitSljitStringLeadingBytesMismatch(struct sljit_compiler *compiler, const string &constant,
                                                vector<sljit_jump *> &mismatch) {
	const auto inline_bytes = MinValue<idx_t>(constant.size(), string_t::PREFIX_BYTES);
	EmitSljitStringBytesMismatch(compiler, constant, 0, inline_bytes, SLJIT_R0, SLJIT_STRING_INLINE_OFFSET, mismatch);
	if (constant.size() <= string_t::PREFIX_BYTES) {
		return;
	}
	EmitLoadSljitStringMatchBytes(compiler);
	EmitSljitStringBytesMismatch(compiler, constant, inline_bytes, constant.size(), SLJIT_R4,
	                             NumericCast<sljit_sw>(inline_bytes), mismatch);
}

//! R0 = whether the string in R0 equals (EQUALS) or starts with (STARTS_WITH) one of the constants, by its string_t
//! alone (SljitStringMatch::ReadsStringHeaderOnly) and without a branch, because which constant a row matches is hard
//! to predict. A string_t's first word holds its length and prefix, the second an inlined string's other bytes, both
//! zero-padded: two words decide an equality, the prefix a start without a zero byte. Clobbers R1 to R4
static void EmitSljitStringHeaderListReg(struct sljit_compiler *compiler, const SljitStringMatch &match,
                                         const vector<reference<const string>> &constants,
                                         const vector<SljitTypedExpressionTreeLoopHoist> *hoists) {
	static_assert(sizeof(sljit_sw) == sizeof(uint64_t), "SLJIT string matches compare 64-bit words");
	const bool equals = match.kind == SljitStringMatchKind::EQUALS;
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R1, 0, SLJIT_MEM1(SLJIT_R0), 0);
	if (equals) {
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R2, 0, SLJIT_MEM1(SLJIT_R0), sizeof(sljit_sw));
	}
	for (idx_t constant_idx = 0; constant_idx < constants.size(); constant_idx++) {
		const auto words = match.HeaderWords(constants[constant_idx].get());
		const auto first = SljitTypedExpressionTreeConstantOperand(hoists, words[0]);
		const auto second = SljitTypedExpressionTreeConstantOperand(hoists, words[1]);
		if (equals) {
			sljit_emit_op2(compiler, SLJIT_XOR, SLJIT_R3, 0, SLJIT_R1, 0, first.operand, first.operand_w);
			sljit_emit_op2(compiler, SLJIT_XOR, SLJIT_R4, 0, SLJIT_R2, 0, second.operand, second.operand_w);
			sljit_emit_op2(compiler, SLJIT_OR | SLJIT_SET_Z, SLJIT_R3, 0, SLJIT_R3, 0, SLJIT_R4, 0);
		} else {
			sljit_emit_op2(compiler, SLJIT_AND, SLJIT_R3, 0, SLJIT_R1, 0, second.operand, second.operand_w);
			sljit_emit_op2(compiler, SLJIT_XOR | SLJIT_SET_Z, SLJIT_R3, 0, SLJIT_R3, 0, first.operand, first.operand_w);
		}
		sljit_emit_op_flags(compiler, constant_idx == 0 ? SLJIT_MOV : SLJIT_OR, SLJIT_R0, 0, SLJIT_ZERO);
	}
}

//! Tests the string in R0 (length R2) against a list of constants, those its string_t alone decides last and together.
//! A longer constant reads the string's bytes only where its first ones match. A match jumps to hit or runs on, a
//! string that matches none jumps to miss. Clobbers R0 to R4
static void EmitSljitStringListBranches(struct sljit_compiler *compiler, const SljitStringMatch &match,
                                        const vector<SljitTypedExpressionTreeLoopHoist> *hoists,
                                        vector<sljit_jump *> &hit, vector<sljit_jump *> &miss) {
	vector<reference<const string>> header_constants;
	for (auto &constant : match.constants) {
		if (match.ReadsStringHeaderOnly(constant)) {
			header_constants.push_back(constant);
			continue;
		}
		vector<sljit_jump *> next;
		if (match.kind == SljitStringMatchKind::EQUALS) {
			next.push_back(sljit_emit_cmp(compiler, SLJIT_NOT_EQUAL, SLJIT_R2, 0, SLJIT_IMM,
			                              NumericCast<sljit_sw>(constant.size())));
		} else {
			next.push_back(
			    sljit_emit_cmp(compiler, SLJIT_LESS, SLJIT_R2, 0, SLJIT_IMM, NumericCast<sljit_sw>(constant.size())));
		}
		EmitSljitStringLeadingBytesMismatch(compiler, constant, next);
		hit.push_back(sljit_emit_jump(compiler, SLJIT_JUMP));
		SetSljitJumpLabels(next, sljit_emit_label(compiler));
	}
	if (header_constants.empty()) {
		miss.push_back(sljit_emit_jump(compiler, SLJIT_JUMP));
		return;
	}
	EmitSljitStringHeaderListReg(compiler, match, header_constants, hoists);
	miss.push_back(sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0));
}

//! With R4 at the first byte not yet searched, R2 past the string's last byte and R0 at the last eight of its readable
//! bytes: R4 past the first occurrence of the fragment from R4 on, or a jump to miss. Eight bytes at a time are tested
//! for the fragment's first one. Clobbers R1 and R3
static void EmitSljitStringFindFragment(struct sljit_compiler *compiler, const string &fragment,
                                        const vector<SljitTypedExpressionTreeLoopHoist> *hoists,
                                        vector<sljit_jump *> &miss) {
	D_ASSERT(!fragment.empty());
	static constexpr sljit_sw WORD_BYTES = sizeof(sljit_sw);
	const auto length = NumericCast<sljit_sw>(fragment.size());
	auto search = sljit_emit_label(compiler);
	auto last_word = sljit_emit_cmp(compiler, SLJIT_GREATER, SLJIT_R4, 0, SLJIT_R0, 0);
	auto next_word = sljit_emit_label(compiler);
	sljit_emit_mem(compiler, SLJIT_MOV | SLJIT_MEM_UNALIGNED, SLJIT_R1, SLJIT_MEM1(SLJIT_R4), 0);
	// R1 holds the eight bytes from R4 on. A lane that holds the first byte is all ones after the XOR with the byte's
	// complement: the only one whose lower bits carry into its high bit while that is set itself
	auto test_word = sljit_emit_label(compiler);
	const auto complement = SljitTypedExpressionTreeConstantOperand(hoists, SljitStringSearchWord(fragment[0]));
	sljit_emit_op2(compiler, SLJIT_XOR, SLJIT_R1, 0, SLJIT_R1, 0, complement.operand, complement.operand_w);
	sljit_emit_op2(compiler, SLJIT_AND, SLJIT_R3, 0, SLJIT_R1, 0, SLJIT_IMM, SljitByteLanes(0x7f));
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R3, 0, SLJIT_R3, 0, SLJIT_IMM, SljitByteLanes(0x01));
	sljit_emit_op2(compiler, SLJIT_AND, SLJIT_R1, 0, SLJIT_R1, 0, SLJIT_R3, 0);
	sljit_emit_op2(compiler, SLJIT_AND | SLJIT_SET_Z, SLJIT_R1, 0, SLJIT_R1, 0, SLJIT_IMM, SljitByteLanes(0x80));
	auto candidate = sljit_emit_jump(compiler, SLJIT_NOT_ZERO);
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R4, 0, SLJIT_R4, 0, SLJIT_IMM, WORD_BYTES);
	sljit_set_label(sljit_emit_cmp(compiler, SLJIT_LESS_EQUAL, SLJIT_R4, 0, SLJIT_R0, 0), next_word);

	// fewer than eight bytes are left: they are the last readable word's upper lanes, and zeros follow them
	sljit_set_label(last_word, sljit_emit_label(compiler));
	sljit_emit_op2(compiler, SLJIT_SUB, SLJIT_R3, 0, SLJIT_R4, 0, SLJIT_R0, 0);
	miss.push_back(sljit_emit_cmp(compiler, SLJIT_GREATER_EQUAL, SLJIT_R3, 0, SLJIT_IMM, WORD_BYTES));
	sljit_emit_mem(compiler, SLJIT_MOV | SLJIT_MEM_UNALIGNED, SLJIT_R1, SLJIT_MEM1(SLJIT_R0), 0);
	sljit_emit_op2(compiler, SLJIT_SHL, SLJIT_R3, 0, SLJIT_R3, 0, SLJIT_IMM, 3);
	sljit_emit_op2(compiler, SLJIT_LSHR, SLJIT_R1, 0, SLJIT_R1, 0, SLJIT_R3, 0);
	sljit_set_label(sljit_emit_jump(compiler, SLJIT_JUMP), test_word);

	// R4: the first lane that holds it, R1: the end of an occurrence there
	sljit_set_label(candidate, sljit_emit_label(compiler));
	sljit_emit_op1(compiler, SLJIT_CTZ, SLJIT_R1, 0, SLJIT_R1, 0);
	sljit_emit_op2(compiler, SLJIT_LSHR, SLJIT_R1, 0, SLJIT_R1, 0, SLJIT_IMM, 3);
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R4, 0, SLJIT_R4, 0, SLJIT_R1, 0);
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R1, 0, SLJIT_R4, 0, SLJIT_IMM, length);
	miss.push_back(sljit_emit_cmp(compiler, SLJIT_GREATER, SLJIT_R1, 0, SLJIT_R2, 0));
	if (fragment.size() > 1) {
		vector<sljit_jump *> next;
		EmitSljitStringBytesMismatch(compiler, fragment, 1, fragment.size(), SLJIT_R4, 1, next);
		auto found = sljit_emit_jump(compiler, SLJIT_JUMP);
		SetSljitJumpLabels(next, sljit_emit_label(compiler));
		sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R4, 0, SLJIT_R4, 0, SLJIT_IMM, 1);
		sljit_set_label(sljit_emit_jump(compiler, SLJIT_JUMP), search);
		sljit_set_label(found, sljit_emit_label(compiler));
	}
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R4, 0, SLJIT_R1, 0);
}

//! A LIKE whose pattern holds no '_' over the bytes from R4 to R2, R0 at the last eight readable ones: its first
//! fragment starts the string where the pattern does not begin with '%', its last ends it where the pattern does not
//! end with '%', and each other follows the one before at its first occurrence, as SljitNativeStringLikePercentOnly
//! decides
static void EmitSljitStringLikeBranches(struct sljit_compiler *compiler, const SljitNativeStringConstant &pattern,
                                        const vector<SljitTypedExpressionTreeLoopHoist> *hoists,
                                        vector<sljit_jump *> &miss) {
	auto &fragments = pattern.like_fragments;
	if (fragments.empty()) {
		// only '%' passes every string; the empty pattern only the empty string
		if (pattern.like_anchor_start && pattern.like_anchor_end) {
			miss.push_back(sljit_emit_cmp(compiler, SLJIT_NOT_EQUAL, SLJIT_R4, 0, SLJIT_R2, 0));
		}
		return;
	}
	for (idx_t fragment_idx = 0; fragment_idx < fragments.size(); fragment_idx++) {
		const auto fragment = pattern.value.substr(fragments[fragment_idx].start, fragments[fragment_idx].length);
		const auto length = NumericCast<sljit_sw>(fragment.size());
		const bool first = fragment_idx == 0;
		const bool last = fragment_idx + 1 == fragments.size();
		if (first && pattern.like_anchor_start) {
			sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R1, 0, SLJIT_R4, 0, SLJIT_IMM, length);
			miss.push_back(sljit_emit_cmp(compiler, SLJIT_GREATER, SLJIT_R1, 0, SLJIT_R2, 0));
			EmitSljitStringBytesMismatch(compiler, fragment, 0, fragment.size(), SLJIT_R4, 0, miss);
			sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R4, 0, SLJIT_R1, 0);
			if (last && pattern.like_anchor_end) {
				miss.push_back(sljit_emit_cmp(compiler, SLJIT_NOT_EQUAL, SLJIT_R4, 0, SLJIT_R2, 0));
			}
			continue;
		}
		if (last && pattern.like_anchor_end) {
			// the suffix, which must not start before the bytes the fragments before consumed
			sljit_emit_op2(compiler, SLJIT_SUB, SLJIT_R0, 0, SLJIT_R2, 0, SLJIT_IMM, length);
			miss.push_back(sljit_emit_cmp(compiler, SLJIT_LESS, SLJIT_R0, 0, SLJIT_R4, 0));
			EmitSljitStringBytesMismatch(compiler, fragment, 0, fragment.size(), SLJIT_R0, 0, miss);
			continue;
		}
		EmitSljitStringFindFragment(compiler, fragment, hoists, miss);
	}
}

//! R0 = whether the string in R0 passes an ordering comparison with a constant its string_t alone decides,
//! without a branch. The prefix's first bytes, as many as the constant has, as a big-endian number above the length: a
//! padding byte is smaller than any of the constant's, so a string that ends within them orders as the shorter one, and
//! one that starts with the constant equals it only at its length. Clobbers R1 and R2
static void EmitSljitStringHeaderCompareReg(struct sljit_compiler *compiler, const SljitStringMatch &match,
                                            const vector<SljitTypedExpressionTreeLoopHoist> *hoists) {
	auto &constant = match.constants[0];
	EmitLoadSljitStringMatchLength(compiler);
	sljit_emit_op1(compiler, SLJIT_MOV_U32, SLJIT_R1, 0, SLJIT_MEM1(SLJIT_R0), SLJIT_STRING_INLINE_OFFSET);
	sljit_emit_op1(compiler, SLJIT_REV_U32, SLJIT_R1, 0, SLJIT_R1, 0);
	if (constant.size() < string_t::PREFIX_BYTES) {
		sljit_emit_op2(compiler, SLJIT_LSHR, SLJIT_R1, 0, SLJIT_R1, 0, SLJIT_IMM,
		               NumericCast<sljit_sw>(8 * (string_t::PREFIX_BYTES - constant.size())));
	}
	sljit_emit_op2(compiler, SLJIT_SHL, SLJIT_R1, 0, SLJIT_R1, 0, SLJIT_IMM, 32);
	sljit_emit_op2(compiler, SLJIT_OR, SLJIT_R1, 0, SLJIT_R1, 0, SLJIT_R2, 0);
	sljit_s32 passes;
	switch (match.compare_op) {
	case SljitNativeIntegerCompareOp::LESS_THAN:
		passes = SLJIT_LESS;
		break;
	case SljitNativeIntegerCompareOp::LESS_THAN_OR_EQUAL:
		passes = SLJIT_LESS_EQUAL;
		break;
	case SljitNativeIntegerCompareOp::GREATER_THAN:
		passes = SLJIT_GREATER;
		break;
	case SljitNativeIntegerCompareOp::GREATER_THAN_OR_EQUAL:
		passes = SLJIT_GREATER_EQUAL;
		break;
	default:
		throw InternalException("SLJIT string COMPARE match without an order");
	}
	const auto key = SljitTypedExpressionTreeConstantOperand(hoists, match.HeaderWords(constant)[0]);
	sljit_emit_op2u(compiler, SLJIT_SUB | SljitCompareConditionSetFlags(passes), SLJIT_R1, 0, key.operand,
	                key.operand_w);
	sljit_emit_op_flags(compiler, SLJIT_MOV, SLJIT_R0, 0, passes);
}

//! An ordering comparison of the string in R0 (length R2) with a constant its string_t alone does not decide, as DuckDB
//! compares strings: the first byte that differs, unsigned, decides, else the shorter string is the smaller. A constant
//! without a zero byte decides on its first bytes from the prefix every string_t keeps, zero-padded past a short
//! string's end; only a string whose prefix equals the constant's reads its bytes. Clobbers R0 to R4
static void EmitSljitStringCompareBranches(struct sljit_compiler *compiler, const string &constant,
                                           SljitNativeIntegerCompareOp compare_op, vector<sljit_jump *> &miss) {
	vector<sljit_jump *> less;
	vector<sljit_jump *> greater;
	vector<sljit_jump *> equal;
	idx_t begin = 0;
	if (constant.find('\0') == string::npos) {
		begin = string_t::PREFIX_BYTES;
		// the prefix as a big-endian number, against the constant's
		sljit_emit_op1(compiler, SLJIT_MOV_U32, SLJIT_R1, 0, SLJIT_MEM1(SLJIT_R0), SLJIT_STRING_INLINE_OFFSET);
		sljit_emit_op1(compiler, SLJIT_REV_U32, SLJIT_R1, 0, SLJIT_R1, 0);
		sljit_sw leading = 0;
		for (idx_t byte_idx = 0; byte_idx < begin; byte_idx++) {
			leading = (leading << 8) | static_cast<sljit_sw>(static_cast<unsigned char>(constant[byte_idx]));
		}
		less.push_back(sljit_emit_cmp(compiler, SLJIT_LESS, SLJIT_R1, 0, SLJIT_IMM, leading));
		greater.push_back(sljit_emit_cmp(compiler, SLJIT_GREATER, SLJIT_R1, 0, SLJIT_IMM, leading));
	}
	D_ASSERT(begin < constant.size());
	// R4 at the string's byte `begin`, R2 past its last
	EmitLoadSljitStringMatchBytes(compiler);
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R2, 0, SLJIT_R4, 0, SLJIT_R2, 0);
	if (begin > 0) {
		sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R4, 0, SLJIT_R4, 0, SLJIT_IMM, NumericCast<sljit_sw>(begin));
	}
	for (idx_t byte_idx = begin; byte_idx < constant.size(); byte_idx++) {
		// the string ends first: it is the smaller
		less.push_back(sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R4, 0, SLJIT_R2, 0));
		sljit_emit_op1(compiler, SLJIT_MOV_U8, SLJIT_R1, 0, SLJIT_MEM1(SLJIT_R4), 0);
		const auto byte = static_cast<sljit_sw>(static_cast<unsigned char>(constant[byte_idx]));
		less.push_back(sljit_emit_cmp(compiler, SLJIT_LESS, SLJIT_R1, 0, SLJIT_IMM, byte));
		greater.push_back(sljit_emit_cmp(compiler, SLJIT_GREATER, SLJIT_R1, 0, SLJIT_IMM, byte));
		sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R4, 0, SLJIT_R4, 0, SLJIT_IMM, 1);
	}
	equal.push_back(sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R4, 0, SLJIT_R2, 0));
	greater.push_back(sljit_emit_jump(compiler, SLJIT_JUMP));
	bool less_passes;
	bool equal_passes;
	bool greater_passes;
	switch (compare_op) {
	case SljitNativeIntegerCompareOp::LESS_THAN:
		less_passes = true, equal_passes = false, greater_passes = false;
		break;
	case SljitNativeIntegerCompareOp::LESS_THAN_OR_EQUAL:
		less_passes = true, equal_passes = true, greater_passes = false;
		break;
	case SljitNativeIntegerCompareOp::GREATER_THAN:
		less_passes = false, equal_passes = false, greater_passes = true;
		break;
	case SljitNativeIntegerCompareOp::GREATER_THAN_OR_EQUAL:
		less_passes = false, equal_passes = true, greater_passes = true;
		break;
	default:
		throw InternalException("SLJIT string COMPARE match without an order");
	}
	vector<sljit_jump *> passes;
	for (auto outcome : {std::make_pair(&less, less_passes), std::make_pair(&equal, equal_passes),
	                     std::make_pair(&greater, greater_passes)}) {
		auto &target = outcome.second ? passes : miss;
		target.insert(target.end(), outcome.first->begin(), outcome.first->end());
	}
	SetSljitJumpLabels(passes, sljit_emit_label(compiler));
}

//! Tests the string in R0 (length R2) with the match's search: a miss jumps to miss, a pass runs on. Clobbers R0 to R4
static void EmitSljitStringSearchBranches(struct sljit_compiler *compiler, const SljitStringMatch &match,
                                          const vector<SljitTypedExpressionTreeLoopHoist> *hoists,
                                          vector<sljit_jump *> &miss) {
	D_ASSERT(match.pattern);
	auto &pattern = *match.pattern;
	if (match.kind == SljitStringMatchKind::CONTAINS && pattern.value.empty()) {
		return;
	}
	if (match.kind == SljitStringMatchKind::COMPARE) {
		EmitSljitStringCompareBranches(compiler, pattern.value, match.compare_op, miss);
		return;
	}
	// R4 at the string's first byte, R0 at its last eight, R2 past its last. An inlined string is followed by zeros up
	// to the inline length, which are read with it
	EmitLoadSljitStringMatchBytes(compiler);
	const auto inline_length = NumericCast<sljit_sw>(string_t::INLINE_LENGTH);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R0, 0, SLJIT_IMM, inline_length);
	sljit_emit_op2u(compiler, SLJIT_SUB | SLJIT_SET_GREATER, SLJIT_R2, 0, SLJIT_IMM, inline_length);
	sljit_emit_select(compiler, SLJIT_GREATER, SLJIT_R0, SLJIT_R2, 0, SLJIT_R0);
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R0, 0, SLJIT_R4, 0, SLJIT_R0, 0);
	sljit_emit_op2(compiler, SLJIT_SUB, SLJIT_R0, 0, SLJIT_R0, 0, SLJIT_IMM, sizeof(sljit_sw));
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R2, 0, SLJIT_R4, 0, SLJIT_R2, 0);
	switch (match.kind) {
	case SljitStringMatchKind::CONTAINS:
		EmitSljitStringFindFragment(compiler, pattern.value, hoists, miss);
		return;
	case SljitStringMatchKind::LIKE:
		EmitSljitStringLikeBranches(compiler, pattern, hoists, miss);
		return;
	default:
		throw InternalException("SLJIT string match is no CONTAINS or LIKE search");
	}
}

//! R0 = whether the string in R0 matches, for a match its string_t alone decides. Clobbers R1 to R4
static void EmitSljitStringHeaderMatchReg(struct sljit_compiler *compiler, const SljitStringMatch &match,
                                          const vector<SljitTypedExpressionTreeLoopHoist> *hoists) {
	if (match.kind == SljitStringMatchKind::COMPARE) {
		EmitSljitStringHeaderCompareReg(compiler, match, hoists);
		return;
	}
	const vector<reference<const string>> constants(match.constants.begin(), match.constants.end());
	EmitSljitStringHeaderListReg(compiler, match, constants, hoists);
}

//! Tests the string in R0 against the match's constants: a constant before the last that matches jumps
//! to hit, the last one's mismatch jumps to miss, and its match runs on. Clobbers R0 to R4
static void EmitSljitStringMatchConstantBranches(struct sljit_compiler *compiler, const SljitStringMatch &match,
                                                 const vector<SljitTypedExpressionTreeLoopHoist> *hoists,
                                                 vector<sljit_jump *> &hit, vector<sljit_jump *> &miss) {
	D_ASSERT(!match.constants.empty());
	if (match.ReadsStringHeaderOnly()) {
		EmitSljitStringHeaderMatchReg(compiler, match, hoists);
		miss.push_back(sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0));
		return;
	}
	EmitLoadSljitStringMatchLength(compiler);
	if (!match.TestsConstantList()) {
		EmitSljitStringSearchBranches(compiler, match, hoists, miss);
		return;
	}
	if (match.kind != SljitStringMatchKind::ENDS_WITH) {
		EmitSljitStringListBranches(compiler, match, hoists, hit, miss);
		return;
	}
	for (idx_t constant_idx = 0; constant_idx < match.constants.size(); constant_idx++) {
		auto &constant = match.constants[constant_idx];
		const bool last = constant_idx + 1 == match.constants.size();
		const auto length = NumericCast<sljit_sw>(constant.size());
		vector<sljit_jump *> next;
		auto &mismatch = last ? miss : next;
		mismatch.push_back(sljit_emit_cmp(compiler, SLJIT_LESS, SLJIT_R2, 0, SLJIT_IMM, length));
		if (length > 0) {
			// the last bytes: those before the end of the string
			EmitLoadSljitStringMatchBytes(compiler);
			sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R4, 0, SLJIT_R4, 0, SLJIT_R2, 0);
			EmitSljitStringBytesMismatch(compiler, constant, 0, constant.size(), SLJIT_R4, -length, mismatch);
		}
		if (!last) {
			hit.push_back(sljit_emit_jump(compiler, SLJIT_JUMP));
			SetSljitJumpLabels(next, sljit_emit_label(compiler));
		}
	}
}

//! Where the batch computed the match's dictionary results: R2 = the row's entry result, and compare_rows is the jump a
//! batch without results takes to the code that compares the row's string. False, with no code, for a kernel that
//! reads no results for the match
static bool EmitSljitStringMatchDictionaryResult(struct sljit_compiler *compiler, const ExecutionExpressionIR &node,
                                                 const SljitStringMatch &match,
                                                 SljitTypedExpressionTreeFastIndexMode index_mode,
                                                 const vector<SljitTypedExpressionTreeLoopHoist> *hoists,
                                                 sljit_jump *&compare_rows) {
	auto results = FindSljitTypedExpressionTreeStringMatchHoist(hoists, node);
	if (!results) {
		return false;
	}
	D_ASSERT(!match.list_has_null);
	compare_rows =
	    sljit_emit_cmp(compiler, SLJIT_EQUAL, results->location.operand, results->location.operand_w, SLJIT_IMM, 0);
	// a dictionary source's row index is its dictionary entry. Loading the index uses R0, so the results pointer is
	// loaded after it
	EmitLoadSljitTypedExpressionTreeFastSourceIndex(compiler, match.source_index, SLJIT_R1, index_mode, hoists);
	const auto entry_results = SljitKernelFrameRegister(compiler, results->location, SLJIT_R0);
	sljit_emit_op1(compiler, SLJIT_MOV_U8, SLJIT_R2, 0, SLJIT_MEM2(entry_results, SLJIT_R1), 0);
	return true;
}

//! Compares the row's string with the match's constants (EmitSljitStringMatchConstantBranches): a row that matches runs
//! on or jumps to hit, one that matches none jumps to miss. A match of no constant (a comparison with NULL) misses
static void EmitSljitStringMatchRow(struct sljit_compiler *compiler, const SljitStringMatch &match,
                                    SljitTypedExpressionTreeFastIndexMode index_mode,
                                    const vector<SljitTypedExpressionTreeLoopHoist> *hoists, vector<sljit_jump *> &hit,
                                    vector<sljit_jump *> &miss) {
	if (match.constants.empty()) {
		miss.push_back(sljit_emit_jump(compiler, SLJIT_JUMP));
		return;
	}
	EmitLoadSljitStringMatchString(compiler, match.source_index, index_mode, hoists);
	EmitSljitStringMatchConstantBranches(compiler, match, hoists, hit, miss);
}

static SljitStringMatch ReadSljitTypedExpressionTreeStringMatch(const ExecutionExpressionIR &node) {
	SljitStringMatch match;
	if (!TryReadSljitStringMatch(node, match)) {
		throw InternalException("Unsupported SLJIT typed expression-tree string match");
	}
	return match;
}

bool SljitTypedExpressionTreeReadsStringMatchResults(const ExecutionExpressionIR &node,
                                                     const vector<SljitTypedExpressionTreeLoopHoist> *hoists) {
	return FindSljitTypedExpressionTreeStringMatchHoist(hoists, node) != nullptr;
}

void EmitSljitTypedExpressionTreeStringMatchJumps(struct sljit_compiler *compiler, const ExecutionExpressionIR &node,
                                                  SljitTypedExpressionTreeFastIndexMode index_mode,
                                                  const vector<SljitTypedExpressionTreeLoopHoist> *hoists,
                                                  vector<sljit_jump *> &true_jumps, vector<sljit_jump *> &false_jumps,
                                                  vector<sljit_jump *> &null_jumps) {
	const auto match = ReadSljitTypedExpressionTreeStringMatch(node);
	sljit_jump *compare_rows;
	if (EmitSljitStringMatchDictionaryResult(compiler, node, match, index_mode, hoists, compare_rows)) {
		true_jumps.push_back(sljit_emit_cmp(compiler, SLJIT_NOT_EQUAL, SLJIT_R2, 0, SLJIT_IMM, 0));
		false_jumps.push_back(sljit_emit_jump(compiler, SLJIT_JUMP));
		sljit_set_label(compare_rows, sljit_emit_label(compiler));
	}
	auto &hit_jumps = match.negated ? false_jumps : true_jumps;
	auto &miss_jumps = match.list_has_null ? null_jumps : match.negated ? true_jumps : false_jumps;
	vector<sljit_jump *> hit;
	vector<sljit_jump *> miss;
	EmitSljitStringMatchRow(compiler, match, index_mode, hoists, hit, miss);
	hit_jumps.push_back(sljit_emit_jump(compiler, SLJIT_JUMP));
	hit_jumps.insert(hit_jumps.end(), hit.begin(), hit.end());
	miss_jumps.insert(miss_jumps.end(), miss.begin(), miss.end());
}

vector<sljit_jump *>
EmitSljitTypedExpressionTreeStringMatchRowJumps(struct sljit_compiler *compiler, const ExecutionExpressionIR &node,
                                                bool when, SljitTypedExpressionTreeFastIndexMode index_mode,
                                                const vector<SljitTypedExpressionTreeLoopHoist> *hoists) {
	const auto match = ReadSljitTypedExpressionTreeStringMatch(node);
	D_ASSERT(!match.list_has_null);
	vector<sljit_jump *> hit;
	vector<sljit_jump *> miss;
	EmitSljitStringMatchRow(compiler, match, index_mode, hoists, hit, miss);
	// the outcome a match gives runs on past the code, or jumps where it is `when`
	if (when != match.negated) {
		hit.push_back(sljit_emit_jump(compiler, SLJIT_JUMP));
		SetSljitJumpLabels(miss, sljit_emit_label(compiler));
		return hit;
	}
	SetSljitJumpLabels(hit, sljit_emit_label(compiler));
	return miss;
}

void EmitSljitTypedExpressionTreeStringMatchReg(struct sljit_compiler *compiler, const ExecutionExpressionIR &node,
                                                const SljitTreeRowAccess &row, bool null_without_branch) {
	const auto index_mode = row.index_mode;
	const auto hoists = row.hoists;
	const auto match = ReadSljitTypedExpressionTreeStringMatch(node);
	D_ASSERT(!match.list_has_null);
	// a looked-up result is the value, without a jump on it
	sljit_jump *compare_rows = nullptr;
	sljit_jump *looked_up = nullptr;
	if (EmitSljitStringMatchDictionaryResult(compiler, node, match, index_mode, hoists, compare_rows)) {
		looked_up = sljit_emit_jump(compiler, SLJIT_JUMP);
		sljit_set_label(compare_rows, sljit_emit_label(compiler));
	}
	vector<sljit_jump *> hit;
	vector<sljit_jump *> miss;
	const bool reads_header = !match.constants.empty() && match.ReadsStringHeaderOnly();
	// a header compares on whatever bits a NULL row holds
	const bool masks_null = row.nullable && reads_header && null_without_branch;
	sljit_jump *null_row = nullptr;
	if (row.nullable && !masks_null) {
		// without results, a NULL row holds no string to compare
		null_row = EmitJumpIfSljitTypedExpressionTreeFastSourceNull(compiler, match.source_index, index_mode, hoists);
	}
	sljit_jump *hit_done = nullptr;
	if (reads_header) {
		EmitLoadSljitStringMatchString(compiler, match.source_index, index_mode, hoists);
		EmitSljitStringHeaderMatchReg(compiler, match, hoists);
		if (match.negated) {
			sljit_emit_op2(compiler, SLJIT_XOR, SLJIT_R2, 0, SLJIT_R0, 0, SLJIT_IMM, 1);
		} else {
			sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R2, 0, SLJIT_R0, 0);
		}
		if (masks_null) {
			EmitSljitTypedExpressionTreeAndSourceValidBit(compiler, match.source_index, index_mode, hoists);
		}
	} else {
		EmitSljitStringMatchRow(compiler, match, index_mode, hoists, hit, miss);
		SetSljitJumpLabels(hit, sljit_emit_label(compiler));
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R2, 0, SLJIT_IMM, match.negated ? 0 : 1);
		hit_done = sljit_emit_jump(compiler, SLJIT_JUMP);
		SetSljitJumpLabels(miss, sljit_emit_label(compiler));
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R2, 0, SLJIT_IMM, match.negated ? 1 : 0);
	}
	sljit_jump *miss_done = nullptr;
	if (null_row) {
		miss_done = sljit_emit_jump(compiler, SLJIT_JUMP);
		sljit_set_label(null_row, sljit_emit_label(compiler));
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R2, 0, SLJIT_IMM, 0);
	}
	auto done = sljit_emit_label(compiler);
	if (hit_done) {
		sljit_set_label(hit_done, done);
	}
	if (miss_done) {
		sljit_set_label(miss_done, done);
	}
	if (looked_up) {
		sljit_set_label(looked_up, done);
	}
}

} // namespace duckdb
