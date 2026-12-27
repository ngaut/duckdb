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

//! R4 = the bytes of the string in R0 (length R2): inline after its length, or behind its pointer. Without a branch, as
//! the lengths of a column's strings may lie on both sides of the inline limit
static void EmitLoadSljitStringMatchBytes(struct sljit_compiler *compiler) {
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R4, 0, SLJIT_R0, 0, SLJIT_IMM, SLJIT_STRING_INLINE_OFFSET);
	sljit_emit_op2u(compiler, SLJIT_SUB | SLJIT_SET_GREATER, SLJIT_R2, 0, SLJIT_IMM,
	                NumericCast<sljit_sw>(string_t::INLINE_LENGTH));
	sljit_emit_select(compiler, SLJIT_GREATER, SLJIT_R4, SLJIT_MEM1(SLJIT_R0), SLJIT_STRING_POINTER_OFFSET, SLJIT_R4);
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

//! R0 = whether the string in R0 equals (EQUALS) or starts with (STARTS_WITH) one of the constants, by its string_t
//! alone (SljitStringMatch::ReadsStringHeaderOnly) and without a branch, because which constant a row matches is hard
//! to predict. A string_t's first word holds its length and prefix, the second an inlined string's other bytes, both
//! zero-padded: two words decide an equality, the prefix a start without a zero byte. Clobbers R1 to R4
static void EmitSljitStringHeaderListReg(struct sljit_compiler *compiler, const SljitStringMatch &match,
                                         const vector<SljitTypedExpressionTreeLoopHoist> *hoists) {
	static_assert(sizeof(sljit_sw) == sizeof(uint64_t), "SLJIT string matches compare 64-bit words");
	const bool equals = match.kind == SljitStringMatchKind::EQUALS;
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R1, 0, SLJIT_MEM1(SLJIT_R0), 0);
	if (equals) {
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R2, 0, SLJIT_MEM1(SLJIT_R0), sizeof(sljit_sw));
	}
	for (idx_t constant_idx = 0; constant_idx < match.constants.size(); constant_idx++) {
		const auto words = match.HeaderWords(match.constants[constant_idx]);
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

//! R1 |= the bits in which the constant's bytes from begin on differ from those from base + offset on, where the
//! constant begins. The last bytes are read with some before them rather than in smaller pieces. A long constant's
//! difference jumps to mismatch every few words. Clobbers R3
static void EmitSljitStringBytesDifference(struct sljit_compiler *compiler, const string &constant, idx_t begin,
                                           sljit_s32 base, sljit_sw offset, vector<sljit_jump *> &mismatch) {
	static constexpr idx_t JUMP_CHUNKS = 4;
	idx_t chunk_count = 0;
	for (idx_t byte_idx = begin; byte_idx < constant.size();) {
		if (chunk_count > 0 && chunk_count % JUMP_CHUNKS == 0) {
			mismatch.push_back(sljit_emit_cmp(compiler, SLJIT_NOT_EQUAL, SLJIT_R1, 0, SLJIT_IMM, 0));
		}
		const auto remaining = MinValue<idx_t>(constant.size() - byte_idx, sizeof(sljit_sw));
		auto chunk_size = NextPowerOfTwo(remaining);
		if (chunk_size > constant.size()) {
			chunk_size = SljitStringCompareChunkSize(remaining);
		}
		const auto chunk_begin = MinValue(byte_idx, constant.size() - chunk_size);
		sljit_emit_mem(compiler, SljitStringChunkLoadOp(chunk_size) | SLJIT_MEM_UNALIGNED, SLJIT_R3, SLJIT_MEM1(base),
		               offset + NumericCast<sljit_sw>(chunk_begin));
		sljit_emit_op2(compiler, SLJIT_XOR, SLJIT_R3, 0, SLJIT_R3, 0, SLJIT_IMM,
		               SljitStringChunkImmediate(constant, chunk_begin, chunk_size));
		sljit_emit_op2(compiler, SLJIT_OR, SLJIT_R1, 0, SLJIT_R1, 0, SLJIT_R3, 0);
		byte_idx = chunk_begin + chunk_size;
		chunk_count++;
	}
}

//! R0 = whether the string in R0 equals, starts with or ends with one of the constants, some of which its string_t
//! alone does not decide. The branches are on a length that rules a constant out, whose bytes could lie outside the
//! string, and on the prefix, which a column's strings mostly agree on: which rows match is hard to predict. Clobbers
//! R1 to R4
static void EmitSljitStringListReg(struct sljit_compiler *compiler, const SljitStringMatch &match) {
	const bool equals = match.kind == SljitStringMatchKind::EQUALS;
	const bool ends_with = match.kind == SljitStringMatchKind::ENDS_WITH;
	EmitLoadSljitStringMatchLength(compiler);
	EmitLoadSljitStringMatchBytes(compiler);
	if (ends_with) {
		sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R4, 0, SLJIT_R4, 0, SLJIT_R2, 0);
	} else {
		// the length and the prefix, the string_t's first word
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R2, 0, SLJIT_MEM1(SLJIT_R0), 0);
	}
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R0, 0, SLJIT_IMM, 0);
	for (auto &constant : match.constants) {
		vector<sljit_jump *> mismatch;
		const auto length = NumericCast<sljit_sw>(constant.size());
		const bool in_leading_bytes = constant.size() <= string_t::INLINE_LENGTH;
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R1, 0, SLJIT_IMM, 0);
		if (equals) {
			const string_t value(constant.data(), NumericCast<uint32_t>(constant.size()));
			const auto first_word = Load<sljit_sw>(const_data_ptr_cast(&value));
			if (in_leading_bytes) {
				sljit_emit_op2(compiler, SLJIT_XOR, SLJIT_R1, 0, SLJIT_R2, 0, SLJIT_IMM, first_word);
			} else {
				mismatch.push_back(sljit_emit_cmp(compiler, SLJIT_NOT_EQUAL, SLJIT_R2, 0, SLJIT_IMM, first_word));
			}
		} else if (ends_with) {
			mismatch.push_back(sljit_emit_cmp(compiler, SLJIT_LESS, SLJIT_R2, 0, SLJIT_IMM, length));
		} else {
			if (constant.size() >= string_t::PREFIX_BYTES) {
				sljit_emit_op2(compiler, SLJIT_LSHR, SLJIT_R3, 0, SLJIT_R2, 0, SLJIT_IMM, 32);
				mismatch.push_back(sljit_emit_cmp(compiler, SLJIT_NOT_EQUAL, SLJIT_R3, 0, SLJIT_IMM,
				                                  SljitStringChunkImmediate(constant, 0, string_t::PREFIX_BYTES)));
			}
			if (!in_leading_bytes || constant.find('\0') != string::npos) {
				// the padding past a short string's end differs from a constant without a zero byte
				sljit_emit_op1(compiler, SLJIT_MOV_U32, SLJIT_R3, 0, SLJIT_R2, 0);
				mismatch.push_back(sljit_emit_cmp(compiler, SLJIT_LESS, SLJIT_R3, 0, SLJIT_IMM, length));
			}
		}
		const auto begin = ends_with || constant.size() < string_t::PREFIX_BYTES ? 0 : string_t::PREFIX_BYTES;
		EmitSljitStringBytesDifference(compiler, constant, begin, SLJIT_R4, ends_with ? -length : 0, mismatch);
		sljit_emit_op2u(compiler, SLJIT_SUB | SLJIT_SET_Z, SLJIT_R1, 0, SLJIT_IMM, 0);
		sljit_emit_op_flags(compiler, SLJIT_OR, SLJIT_R0, 0, SLJIT_ZERO);
		SetSljitJumpLabels(mismatch, sljit_emit_label(compiler));
	}
}

//! With R4 at the first byte not yet searched, R2 past the string's last byte and R0 at the last eight of its readable
//! bytes: R4 past the first occurrence of the fragment from R4 on, or a jump to miss. Eight bytes at a time are tested
//! for the fragment's first two, or its only one: a single byte is so common in text that a branch on finding it is
//! hard to predict. Clobbers R1 and R3
static void EmitSljitStringFindFragment(struct sljit_compiler *compiler, const string &fragment,
                                        const vector<SljitTypedExpressionTreeLoopHoist> *hoists,
                                        vector<sljit_jump *> &miss) {
	D_ASSERT(!fragment.empty());
	static constexpr sljit_sw WORD_BYTES = sizeof(sljit_sw);
	const auto length = NumericCast<sljit_sw>(fragment.size());
	const bool tests_pair = fragment.size() > 1;
	// the word of the second bytes ends one byte later
	const auto past_words = tests_pair ? SLJIT_GREATER_EQUAL : SLJIT_GREATER;
	const auto within_words = tests_pair ? SLJIT_LESS : SLJIT_LESS_EQUAL;
	auto search = sljit_emit_label(compiler);
	auto last_word = sljit_emit_cmp(compiler, past_words, SLJIT_R4, 0, SLJIT_R0, 0);
	auto next_word = sljit_emit_label(compiler);
	sljit_emit_mem(compiler, SLJIT_MOV | SLJIT_MEM_UNALIGNED, SLJIT_R1, SLJIT_MEM1(SLJIT_R4), 0);
	if (tests_pair) {
		sljit_emit_mem(compiler, SLJIT_MOV | SLJIT_MEM_UNALIGNED, SLJIT_R3, SLJIT_MEM1(SLJIT_R4), 1);
	}
	// R1 holds the eight bytes from R4 on, R3 the ones that follow each of them. A lane that holds the byte looked for
	// is all ones after the XOR with the byte's complement, and stays so after the AND where both do: the only one
	// whose lower bits carry into its high bit while that is set itself
	auto test_word = sljit_emit_label(compiler);
	const auto complement = SljitTypedExpressionTreeConstantOperand(hoists, SljitStringSearchWord(fragment[0]));
	sljit_emit_op2(compiler, SLJIT_XOR, SLJIT_R1, 0, SLJIT_R1, 0, complement.operand, complement.operand_w);
	if (tests_pair) {
		const auto second = SljitTypedExpressionTreeConstantOperand(hoists, SljitStringSearchWord(fragment[1]));
		sljit_emit_op2(compiler, SLJIT_XOR, SLJIT_R3, 0, SLJIT_R3, 0, second.operand, second.operand_w);
		sljit_emit_op2(compiler, SLJIT_AND, SLJIT_R1, 0, SLJIT_R1, 0, SLJIT_R3, 0);
	}
	sljit_emit_op2(compiler, SLJIT_AND, SLJIT_R3, 0, SLJIT_R1, 0, SLJIT_IMM, SljitByteLanes(0x7f));
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R3, 0, SLJIT_R3, 0, SLJIT_IMM, SljitByteLanes(0x01));
	sljit_emit_op2(compiler, SLJIT_AND, SLJIT_R1, 0, SLJIT_R1, 0, SLJIT_R3, 0);
	sljit_emit_op2(compiler, SLJIT_AND | SLJIT_SET_Z, SLJIT_R1, 0, SLJIT_R1, 0, SLJIT_IMM, SljitByteLanes(0x80));
	auto candidate = sljit_emit_jump(compiler, SLJIT_NOT_ZERO);
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R4, 0, SLJIT_R4, 0, SLJIT_IMM, WORD_BYTES);
	sljit_set_label(sljit_emit_cmp(compiler, within_words, SLJIT_R4, 0, SLJIT_R0, 0), next_word);

	// at most eight bytes are left: they are the last readable word's upper lanes, and zeros follow them, where an
	// occurrence would end past the string
	sljit_set_label(last_word, sljit_emit_label(compiler));
	sljit_emit_op2(compiler, SLJIT_SUB, SLJIT_R3, 0, SLJIT_R4, 0, SLJIT_R0, 0);
	miss.push_back(sljit_emit_cmp(compiler, SLJIT_GREATER_EQUAL, SLJIT_R3, 0, SLJIT_IMM, WORD_BYTES));
	sljit_emit_mem(compiler, SLJIT_MOV | SLJIT_MEM_UNALIGNED, SLJIT_R1, SLJIT_MEM1(SLJIT_R0), 0);
	sljit_emit_op2(compiler, SLJIT_SHL, SLJIT_R3, 0, SLJIT_R3, 0, SLJIT_IMM, 3);
	sljit_emit_op2(compiler, SLJIT_LSHR, SLJIT_R1, 0, SLJIT_R1, 0, SLJIT_R3, 0);
	if (tests_pair) {
		sljit_emit_op2(compiler, SLJIT_LSHR, SLJIT_R3, 0, SLJIT_R1, 0, SLJIT_IMM, 8);
	}
	sljit_set_label(sljit_emit_jump(compiler, SLJIT_JUMP), test_word);

	// R4: the first lane that holds it, R1: the end of an occurrence there
	sljit_set_label(candidate, sljit_emit_label(compiler));
	sljit_emit_op1(compiler, SLJIT_CTZ, SLJIT_R1, 0, SLJIT_R1, 0);
	sljit_emit_op2(compiler, SLJIT_LSHR, SLJIT_R1, 0, SLJIT_R1, 0, SLJIT_IMM, 3);
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R4, 0, SLJIT_R4, 0, SLJIT_R1, 0);
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R1, 0, SLJIT_R4, 0, SLJIT_IMM, length);
	miss.push_back(sljit_emit_cmp(compiler, SLJIT_GREATER, SLJIT_R1, 0, SLJIT_R2, 0));
	if (fragment.size() > 2) {
		vector<sljit_jump *> next;
		EmitSljitStringBytesMismatch(compiler, fragment, 2, fragment.size(), SLJIT_R4, 2, next);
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

//! A constant's prefix, zero-padded, as a big-endian number
static sljit_sw SljitStringPrefixNumber(const string &constant) {
	sljit_sw prefix = 0;
	for (idx_t byte_idx = 0; byte_idx < string_t::PREFIX_BYTES; byte_idx++) {
		prefix = (prefix << 8) | (byte_idx < constant.size() ? static_cast<unsigned char>(constant[byte_idx]) : 0);
	}
	return prefix;
}

//! target = the prefix of the string in R0, zero-padded, as a big-endian number
static void EmitLoadSljitStringPrefixNumber(struct sljit_compiler *compiler, sljit_s32 target) {
	sljit_emit_op1(compiler, SLJIT_MOV_U32, target, 0, SLJIT_MEM1(SLJIT_R0), SLJIT_STRING_INLINE_OFFSET);
	sljit_emit_op1(compiler, SLJIT_REV_U32, target, 0, target, 0);
}

//! Orders the prefix of the string in R0 against the constant's: jumps to equal where they are the same, and runs on
//! with the unsigned order's flags where they decide. Clobbers R1
static sljit_jump *EmitSljitStringPrefixOrder(struct sljit_compiler *compiler, const string &constant) {
	EmitLoadSljitStringPrefixNumber(compiler, SLJIT_R1);
	sljit_emit_op2u(compiler, SLJIT_SUB | SLJIT_SET_Z | SLJIT_SET_LESS, SLJIT_R1, 0, SLJIT_IMM,
	                SljitStringPrefixNumber(constant));
	return sljit_emit_jump(compiler, SLJIT_EQUAL);
}

//! R3 = the bytes of the string in R0 behind its prefix, as many as a string_t keeps inline, zero-padded, as a
//! big-endian number, and R4 = its bytes; R2 holds its length
static void EmitLoadSljitStringOrderKey(struct sljit_compiler *compiler) {
	EmitLoadSljitStringMatchBytes(compiler);
	sljit_emit_mem(compiler, SLJIT_MOV | SLJIT_MEM_UNALIGNED, SLJIT_R3, SLJIT_MEM1(SLJIT_R4), string_t::PREFIX_BYTES);
	sljit_emit_op1(compiler, SLJIT_REV, SLJIT_R3, 0, SLJIT_R3, 0);
}

//! R3 = the bytes from begin on of a string longer than begin, which a string_t does not keep inline, zero-padded, as a
//! big-endian number: its last eight bytes where fewer are left, shifted. R2 holds its length, R4 its bytes. Clobbers
//! R0 and R1
static void EmitLoadSljitStringOrderWord(struct sljit_compiler *compiler, idx_t begin) {
	D_ASSERT(begin >= string_t::INLINE_LENGTH);
	static constexpr sljit_sw WORD = sizeof(sljit_sw);
	const auto end = NumericCast<sljit_sw>(begin) + WORD;
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R1, 0, SLJIT_IMM, end);
	sljit_emit_op2u(compiler, SLJIT_SUB | SLJIT_SET_LESS, SLJIT_R2, 0, SLJIT_IMM, end);
	sljit_emit_select(compiler, SLJIT_LESS, SLJIT_R1, SLJIT_R2, 0, SLJIT_R1);
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R3, 0, SLJIT_R4, 0, SLJIT_R1, 0);
	sljit_emit_mem(compiler, SLJIT_MOV | SLJIT_MEM_UNALIGNED, SLJIT_R3, SLJIT_MEM1(SLJIT_R3), -WORD);
	sljit_emit_op1(compiler, SLJIT_REV, SLJIT_R3, 0, SLJIT_R3, 0);
	sljit_emit_op2(compiler, SLJIT_SUB, SLJIT_R0, 0, SLJIT_IMM, end, SLJIT_R1, 0);
	sljit_emit_op2(compiler, SLJIT_SHL, SLJIT_R0, 0, SLJIT_R0, 0, SLJIT_IMM, 3);
	sljit_emit_op2(compiler, SLJIT_SHL, SLJIT_R3, 0, SLJIT_R3, 0, SLJIT_R0, 0);
}

//! Orders a string that agrees with the constant before begin by its bytes from there on, the number in R3, and then
//! its length, one 128-bit subtraction: returns the condition its flags satisfy where the string passes. Clobbers R1
static sljit_s32 EmitSljitStringOrderFlags(struct sljit_compiler *compiler, const SljitStringMatch &match,
                                           const vector<SljitTypedExpressionTreeLoopHoist> *hoists,
                                           idx_t begin = string_t::PREFIX_BYTES) {
	auto &constant = match.constants[0];
	const auto key = SljitTypedExpressionTreeConstantOperand(hoists, match.OrderKey(constant, begin));
	sljit_emit_op2(compiler, SLJIT_SUB | SLJIT_SET_CARRY, SLJIT_R1, 0, SLJIT_R2, 0, SLJIT_IMM,
	               match.OrderLengthBound(constant));
	sljit_emit_op2(compiler, SLJIT_SUBC | SLJIT_SET_CARRY, SLJIT_R1, 0, SLJIT_R3, 0, key.operand, key.operand_w);
	return match.OrderNegates() ? SLJIT_NOT_CARRY : SLJIT_CARRY;
}

//! R0 = whether a string that agrees with the constant before `begin` passes: R3 is the number of its eight bytes from
//! there on, R2 its length and R4 its bytes. Only a string that equals a longer constant in all of them compares the
//! next eight. Clobbers R1 and R3
static void EmitSljitStringOrderWordsReg(struct sljit_compiler *compiler, const SljitStringMatch &match,
                                         const vector<SljitTypedExpressionTreeLoopHoist> *hoists, idx_t begin) {
	auto &constant = match.constants[0];
	vector<sljit_jump *> decided;
	vector<sljit_jump *> less;
	auto emit_decide = [&]() {
		const auto passes = EmitSljitStringOrderFlags(compiler, match, hoists, begin);
		sljit_emit_op_flags(compiler, SLJIT_MOV, SLJIT_R0, 0, passes);
	};
	while (begin + sizeof(sljit_sw) < constant.size()) {
		const auto key = SljitTypedExpressionTreeConstantOperand(hoists, match.OrderKey(constant, begin));
		auto equal_word = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R3, 0, key.operand, key.operand_w);
		emit_decide();
		decided.push_back(sljit_emit_jump(compiler, SLJIT_JUMP));
		sljit_set_label(equal_word, sljit_emit_label(compiler));
		begin += sizeof(sljit_sw);
		// the string ends first: it is the smaller
		less.push_back(
		    sljit_emit_cmp(compiler, SLJIT_LESS_EQUAL, SLJIT_R2, 0, SLJIT_IMM, NumericCast<sljit_sw>(begin)));
		EmitLoadSljitStringOrderWord(compiler, begin);
	}
	emit_decide();
	if (!less.empty()) {
		decided.push_back(sljit_emit_jump(compiler, SLJIT_JUMP));
		SetSljitJumpLabels(less, sljit_emit_label(compiler));
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R0, 0, SLJIT_IMM, match.OrderNegates() ? 0 : 1);
	}
	SetSljitJumpLabels(decided, sljit_emit_label(compiler));
}

//! R0 = whether the string in R0 passes an ordering comparison with a constant its string_t alone does not decide, as
//! DuckDB compares strings: the first byte that differs, unsigned, decides, else the shorter string is the smaller. The
//! one branch is on whether the prefixes are equal, which a column's strings mostly agree on, and which leaves the
//! string's bytes alone where they do not matter; what remains is hard to predict. Clobbers R1 to R4
static void EmitSljitStringCompareReg(struct sljit_compiler *compiler, const SljitStringMatch &match,
                                      const vector<SljitTypedExpressionTreeLoopHoist> *hoists) {
	auto equal_prefix = EmitSljitStringPrefixOrder(compiler, match.constants[0]);
	sljit_emit_op_flags(compiler, SLJIT_MOV, SLJIT_R0, 0, match.OrderNegates() ? SLJIT_GREATER_EQUAL : SLJIT_LESS);
	auto decided = sljit_emit_jump(compiler, SLJIT_JUMP);
	sljit_set_label(equal_prefix, sljit_emit_label(compiler));
	EmitLoadSljitStringMatchLength(compiler);
	EmitLoadSljitStringOrderKey(compiler);
	EmitSljitStringOrderWordsReg(compiler, match, hoists, string_t::PREFIX_BYTES);
	sljit_set_label(decided, sljit_emit_label(compiler));
}

//! R0 = the row's string, R2 = its length, R4 = its bytes and R3 = their number behind its prefix
//! (EmitLoadSljitStringOrderKey). A NULL row's string, which holds anything, counts as empty: its bytes lie in its
//! string_t. Clobbers R1
static void EmitLoadSljitStringOrder(struct sljit_compiler *compiler, idx_t source_index, bool nullable,
                                     SljitTypedExpressionTreeFastIndexMode index_mode,
                                     const vector<SljitTypedExpressionTreeLoopHoist> *hoists) {
	if (nullable) {
		EmitSljitTypedExpressionTreeFastSourceValidBit(compiler, source_index, index_mode, hoists);
		sljit_emit_op2(compiler, SLJIT_SUB, SLJIT_R3, 0, SLJIT_IMM, 0, SLJIT_R2, 0);
	}
	EmitLoadSljitStringMatchString(compiler, source_index, index_mode, hoists);
	EmitLoadSljitStringMatchLength(compiler);
	if (nullable) {
		sljit_emit_op2(compiler, SLJIT_AND, SLJIT_R2, 0, SLJIT_R2, 0, SLJIT_R3, 0);
	}
	EmitLoadSljitStringOrderKey(compiler);
}

//! R0 = whether the row's string passes every one of these ordering comparisons (EmitSljitStringCompareReg's, of one
//! column), or anything at a NULL row. NULL rows are hard to predict and hold any prefix, so neither the validity nor
//! the prefix is branched on: a NULL row's string counts as empty, whose bytes lie in its string_t, and the prefix
//! joins the order as its highest word. Only the string and a constant longer than a string_t keeps inline
//! being equal in every byte it does keep takes a branch. Clobbers R1 to R4
static void EmitSljitStringNullableCompareReg(struct sljit_compiler *compiler,
                                              const vector<reference<const SljitStringMatch>> &matches,
                                              SljitTypedExpressionTreeFastIndexMode index_mode,
                                              const vector<SljitTypedExpressionTreeLoopHoist> *hoists) {
	EmitLoadSljitStringOrder(compiler, matches[0].get().source_index, true, index_mode, hoists);
	EmitLoadSljitStringPrefixNumber(compiler, SLJIT_R0);
	auto emit_order_flags = [&](const SljitStringMatch &match) {
		const auto passes = EmitSljitStringOrderFlags(compiler, match, hoists);
		sljit_emit_op2(compiler, SLJIT_SUBC | SLJIT_SET_CARRY, SLJIT_R1, 0, SLJIT_R0, 0, SLJIT_IMM,
		               SljitStringPrefixNumber(match.constants[0]));
		return passes;
	};
	if (matches.size() == 1) {
		auto &match = matches[0].get();
		auto &constant = match.constants[0];
		sljit_jump *decided = nullptr;
		if (constant.size() > string_t::INLINE_LENGTH) {
			const auto key =
			    SljitTypedExpressionTreeConstantOperand(hoists, match.OrderKey(constant, string_t::PREFIX_BYTES));
			auto other_key = sljit_emit_cmp(compiler, SLJIT_NOT_EQUAL, SLJIT_R3, 0, key.operand, key.operand_w);
			auto other_prefix =
			    sljit_emit_cmp(compiler, SLJIT_NOT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, SljitStringPrefixNumber(constant));
			EmitSljitStringOrderWordsReg(compiler, match, hoists, string_t::PREFIX_BYTES);
			decided = sljit_emit_jump(compiler, SLJIT_JUMP);
			auto differs = sljit_emit_label(compiler);
			sljit_set_label(other_key, differs);
			sljit_set_label(other_prefix, differs);
		}
		const auto passes = emit_order_flags(match);
		sljit_emit_op_flags(compiler, SLJIT_MOV, SLJIT_R0, 0, passes);
		if (decided) {
			sljit_set_label(decided, sljit_emit_label(compiler));
		}
	} else {
		// constants a string_t keeps inline: the bytes' address is not read again
		for (idx_t match_idx = 0; match_idx < matches.size(); match_idx++) {
			D_ASSERT(matches[match_idx].get().constants[0].size() <= string_t::INLINE_LENGTH);
			const auto passes = emit_order_flags(matches[match_idx]);
			sljit_emit_op_flags(compiler, match_idx == 0 ? SLJIT_MOV : SLJIT_AND, SLJIT_R4, 0, passes);
		}
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R0, 0, SLJIT_R4, 0);
	}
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

//! R0 = whether the string in R0 matches, for any match but a search. Clobbers R1 to R4
static void EmitSljitStringMatchValueReg(struct sljit_compiler *compiler, const SljitStringMatch &match,
                                         const vector<SljitTypedExpressionTreeLoopHoist> *hoists) {
	D_ASSERT(match.HasValueWithoutSearch() && !match.constants.empty());
	const bool header_only = match.ReadsStringHeaderOnly();
	if (match.kind == SljitStringMatchKind::COMPARE) {
		if (header_only) {
			EmitSljitStringHeaderCompareReg(compiler, match, hoists);
		} else {
			EmitSljitStringCompareReg(compiler, match, hoists);
		}
	} else if (header_only) {
		EmitSljitStringHeaderListReg(compiler, match, hoists);
	} else {
		EmitSljitStringListReg(compiler, match);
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

//! Tests the row's string: a row that matches runs on, one that does not jumps to miss. A match of no constant (a
//! comparison with NULL) misses
static void EmitSljitStringMatchRow(struct sljit_compiler *compiler, const SljitStringMatch &match,
                                    SljitTypedExpressionTreeFastIndexMode index_mode,
                                    const vector<SljitTypedExpressionTreeLoopHoist> *hoists,
                                    vector<sljit_jump *> &miss) {
	if (match.constants.empty()) {
		miss.push_back(sljit_emit_jump(compiler, SLJIT_JUMP));
		return;
	}
	EmitLoadSljitStringMatchString(compiler, match.source_index, index_mode, hoists);
	if (match.HasValueWithoutSearch()) {
		EmitSljitStringMatchValueReg(compiler, match, hoists);
		miss.push_back(sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0));
		return;
	}
	EmitLoadSljitStringMatchLength(compiler);
	EmitSljitStringSearchBranches(compiler, match, hoists, miss);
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
	EmitSljitStringMatchRow(compiler, match, index_mode, hoists, miss_jumps);
	hit_jumps.push_back(sljit_emit_jump(compiler, SLJIT_JUMP));
}

vector<sljit_jump *>
EmitSljitTypedExpressionTreeStringMatchRowJumps(struct sljit_compiler *compiler, const ExecutionExpressionIR &node,
                                                bool when, SljitTypedExpressionTreeFastIndexMode index_mode,
                                                const vector<SljitTypedExpressionTreeLoopHoist> *hoists) {
	const auto match = ReadSljitTypedExpressionTreeStringMatch(node);
	D_ASSERT(!match.list_has_null);
	vector<sljit_jump *> miss;
	EmitSljitStringMatchRow(compiler, match, index_mode, hoists, miss);
	// the outcome a match gives runs on past the code, or jumps where it is `when`
	if (when != match.negated) {
		auto hit = sljit_emit_jump(compiler, SLJIT_JUMP);
		SetSljitJumpLabels(miss, sljit_emit_label(compiler));
		return {hit};
	}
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
	vector<sljit_jump *> miss;
	const bool has_value = !match.constants.empty() && match.HasValueWithoutSearch();
	const bool masks_null = row.nullable && null_without_branch && has_value && match.HasValueAtNullRow();
	sljit_jump *null_row = nullptr;
	if (row.nullable && !masks_null) {
		// without results, a NULL row holds no string to compare
		null_row = EmitJumpIfSljitTypedExpressionTreeFastSourceNull(compiler, match.source_index, index_mode, hoists);
	}
	sljit_jump *hit_done = nullptr;
	if (has_value) {
		if (masks_null && !match.ReadsStringHeaderOnly()) {
			EmitSljitStringNullableCompareReg(compiler, {match}, index_mode, hoists);
		} else {
			EmitLoadSljitStringMatchString(compiler, match.source_index, index_mode, hoists);
			EmitSljitStringMatchValueReg(compiler, match, hoists);
		}
		if (match.negated) {
			sljit_emit_op2(compiler, SLJIT_XOR, SLJIT_R2, 0, SLJIT_R0, 0, SLJIT_IMM, 1);
		} else {
			sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R2, 0, SLJIT_R0, 0);
		}
		if (masks_null) {
			EmitSljitTypedExpressionTreeAndSourceValidBit(compiler, match.source_index, index_mode, hoists);
		}
	} else {
		EmitSljitStringMatchRow(compiler, match, index_mode, hoists, miss);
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

//! The two bounds of a string range, of which at least one takes more than a string_t to decide. Bounds that share a
//! prefix differ within the last eight bytes that decide them (LastWord)
struct SljitStringRange {
	SljitStringMatch lower;
	SljitStringMatch upper;

	sljit_sw LowerPrefix() const {
		return SljitStringPrefixNumber(lower.constants[0]);
	}
	sljit_sw UpperPrefix() const {
		return SljitStringPrefixNumber(upper.constants[0]);
	}
	bool SharesPrefix() const {
		return LowerPrefix() == UpperPrefix();
	}
	bool FitsInline() const {
		return MaxValue(lower.constants[0].size(), upper.constants[0].size()) <= string_t::INLINE_LENGTH;
	}
	//! Where the last eight bytes begin that decide the bounds, if both share all bytes before them and go on there
	optional_idx LastWord() const {
		const auto size = MaxValue(lower.constants[0].size(), upper.constants[0].size());
		idx_t begin = string_t::PREFIX_BYTES;
		while (begin + sizeof(sljit_sw) < size) {
			if (MinValue(lower.constants[0].size(), upper.constants[0].size()) <= begin + sizeof(sljit_sw) ||
			    lower.OrderKey(lower.constants[0], begin) != upper.OrderKey(upper.constants[0], begin)) {
				return optional_idx();
			}
			begin += sizeof(sljit_sw);
		}
		return begin;
	}
};

static bool TryReadSljitStringRange(const ExecutionExpressionIR &left, const ExecutionExpressionIR &right,
                                    SljitStringRange &range) {
	SljitStringMatch matches[2];
	if (!TryReadSljitStringMatch(left, matches[0]) || !TryReadSljitStringMatch(right, matches[1]) ||
	    matches[0].source_index != matches[1].source_index) {
		return false;
	}
	for (auto &match : matches) {
		if (match.kind != SljitStringMatchKind::COMPARE || match.constants.size() != 1 || match.negated) {
			return false;
		}
	}
	if (matches[0].OrderNegates() == matches[1].OrderNegates() ||
	    (matches[0].ReadsStringHeaderOnly() && matches[1].ReadsStringHeaderOnly())) {
		return false;
	}
	const idx_t lower = matches[0].OrderNegates() ? 0 : 1;
	range.lower = std::move(matches[lower]);
	range.upper = std::move(matches[1 - lower]);
	return range.SharesPrefix() ? range.LastWord().IsValid() : range.LowerPrefix() < range.UpperPrefix();
}

bool SljitTypedExpressionTreeIsStringRange(const ExecutionExpressionIR &left, const ExecutionExpressionIR &right) {
	SljitStringRange range;
	return TryReadSljitStringRange(left, right, range);
}

//! R2 = whether a string with the prefix both bounds share lies between them, given what EmitLoadSljitStringOrder
//! loads: one that differs from the words they share lies below both or above both. Clobbers R0, R1 and R3
static void EmitSljitStringSharedPrefixRangeReg(struct sljit_compiler *compiler, const SljitStringRange &range,
                                                const vector<SljitTypedExpressionTreeLoopHoist> *hoists) {
	vector<sljit_jump *> outside;
	const auto last_word = range.LastWord().GetIndex();
	idx_t begin = string_t::PREFIX_BYTES;
	while (begin < last_word) {
		const auto key =
		    SljitTypedExpressionTreeConstantOperand(hoists, range.lower.OrderKey(range.lower.constants[0], begin));
		outside.push_back(sljit_emit_cmp(compiler, SLJIT_NOT_EQUAL, SLJIT_R3, 0, key.operand, key.operand_w));
		begin += sizeof(sljit_sw);
		// the string ends first: it is smaller than both
		outside.push_back(
		    sljit_emit_cmp(compiler, SLJIT_LESS_EQUAL, SLJIT_R2, 0, SLJIT_IMM, NumericCast<sljit_sw>(begin)));
		EmitLoadSljitStringOrderWord(compiler, begin);
	}
	auto passes = EmitSljitStringOrderFlags(compiler, range.lower, hoists, begin);
	sljit_emit_op_flags(compiler, SLJIT_MOV, SLJIT_R0, 0, passes);
	passes = EmitSljitStringOrderFlags(compiler, range.upper, hoists, begin);
	sljit_emit_op_flags(compiler, SLJIT_AND, SLJIT_R0, 0, passes);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R2, 0, SLJIT_R0, 0);
	if (!outside.empty()) {
		auto decided = sljit_emit_jump(compiler, SLJIT_JUMP);
		SetSljitJumpLabels(outside, sljit_emit_label(compiler));
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R2, 0, SLJIT_IMM, 0);
		sljit_set_label(decided, sljit_emit_label(compiler));
	}
}

//! R2 = whether the row's string lies between the bounds, or anything at a NULL row. Its prefix decides unless it is a
//! bound's: one subtraction orders it against both. Clobbers R0, R1, R3 and R4
static void EmitSljitStringRangeValueReg(struct sljit_compiler *compiler, const SljitStringRange &range,
                                         const SljitTreeRowAccess &row) {
	const auto source_index = range.lower.source_index;
	const auto width = range.UpperPrefix() - range.LowerPrefix();
	EmitLoadSljitStringMatchString(compiler, source_index, row.index_mode, row.hoists);
	EmitLoadSljitStringPrefixNumber(compiler, SLJIT_R1);
	sljit_emit_op2(compiler, SLJIT_SUB, SLJIT_R1, 0, SLJIT_R1, 0, SLJIT_IMM, range.LowerPrefix());
	auto at_lower = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R1, 0, SLJIT_IMM, 0);
	vector<sljit_jump *> decided;
	if (width == 0) {
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R2, 0, SLJIT_IMM, 0);
		decided.push_back(sljit_emit_jump(compiler, SLJIT_JUMP));
		sljit_set_label(at_lower, sljit_emit_label(compiler));
		EmitLoadSljitStringOrder(compiler, source_index, row.nullable, row.index_mode, row.hoists);
		EmitSljitStringSharedPrefixRangeReg(compiler, range, row.hoists);
	} else {
		auto at_upper = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R1, 0, SLJIT_IMM, width);
		sljit_emit_op2u(compiler, SLJIT_SUB | SLJIT_SET_LESS, SLJIT_R1, 0, SLJIT_IMM, width);
		sljit_emit_op_flags(compiler, SLJIT_MOV, SLJIT_R2, 0, SLJIT_LESS);
		decided.push_back(sljit_emit_jump(compiler, SLJIT_JUMP));
		auto emit_bound = [&](const SljitStringMatch &bound) {
			EmitLoadSljitStringOrder(compiler, source_index, row.nullable, row.index_mode, row.hoists);
			EmitSljitStringOrderWordsReg(compiler, bound, row.hoists, string_t::PREFIX_BYTES);
			sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R2, 0, SLJIT_R0, 0);
		};
		sljit_set_label(at_lower, sljit_emit_label(compiler));
		emit_bound(range.lower);
		decided.push_back(sljit_emit_jump(compiler, SLJIT_JUMP));
		sljit_set_label(at_upper, sljit_emit_label(compiler));
		emit_bound(range.upper);
	}
	SetSljitJumpLabels(decided, sljit_emit_label(compiler));
}

void EmitSljitTypedExpressionTreeStringRangeReg(struct sljit_compiler *compiler, const ExecutionExpressionIR &left,
                                                const ExecutionExpressionIR &right, const SljitTreeRowAccess &row) {
	SljitStringRange range;
	if (!TryReadSljitStringRange(left, right, range)) {
		throw InternalException("SLJIT string range reads two comparisons that are none");
	}
	const auto index_mode = row.index_mode;
	const auto hoists = row.hoists;
	const auto first = ReadSljitTypedExpressionTreeStringMatch(left);
	const auto second = ReadSljitTypedExpressionTreeStringMatch(right);
	sljit_jump *compare_first = nullptr;
	sljit_jump *looked_up = nullptr;
	if (EmitSljitStringMatchDictionaryResult(compiler, left, first, index_mode, hoists, compare_first)) {
		// the batch's results are of the column: both comparisons have them or neither
		sljit_jump *compare_second = nullptr;
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R3, 0, SLJIT_R2, 0);
		if (!EmitSljitStringMatchDictionaryResult(compiler, right, second, index_mode, hoists, compare_second)) {
			throw InternalException("SLJIT string range reads the results of one comparison");
		}
		sljit_emit_op2(compiler, SLJIT_AND, SLJIT_R2, 0, SLJIT_R2, 0, SLJIT_R3, 0);
		looked_up = sljit_emit_jump(compiler, SLJIT_JUMP);
		auto compare_rows = sljit_emit_label(compiler);
		sljit_set_label(compare_first, compare_rows);
		sljit_set_label(compare_second, compare_rows);
	}
	if (row.nullable && range.SharesPrefix() && range.FitsInline()) {
		EmitSljitStringNullableCompareReg(compiler, {range.lower, range.upper}, index_mode, hoists);
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R2, 0, SLJIT_R0, 0);
	} else {
		EmitSljitStringRangeValueReg(compiler, range, row);
	}
	if (row.nullable) {
		EmitSljitTypedExpressionTreeAndSourceValidBit(compiler, range.lower.source_index, index_mode, hoists);
	}
	if (looked_up) {
		sljit_set_label(looked_up, sljit_emit_label(compiler));
	}
}

} // namespace duckdb
