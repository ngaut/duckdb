//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_typed_expression_string_codegen.cpp
//
//
//===----------------------------------------------------------------------===//

#include "sljit_codegen_internal.hpp"
#include "sljit_string_chunk_codegen.hpp"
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

//! R0 = the row's string_t and R2 = its length; clobbers R1
static void EmitLoadSljitStringMatchString(struct sljit_compiler *compiler, idx_t source_index,
                                           SljitTypedExpressionTreeFastIndexMode index_mode,
                                           const vector<SljitTypedExpressionTreeLoopHoist> *hoists) {
	EmitLoadSljitTypedExpressionTreeFastSourceIndex(compiler, source_index, SLJIT_R1, index_mode, hoists);
	sljit_s32 data_reg;
	if (TryGetSljitTypedExpressionTreeSourceDataHoist(hoists, source_index, data_reg)) {
		sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, data_reg, 0);
	} else {
		sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S5),
		               NumericCast<sljit_sw>(source_index * sizeof(const_data_ptr_t)));
	}
	sljit_emit_op2(compiler, SLJIT_SHL, SLJIT_R1, 0, SLJIT_R1, 0, SLJIT_IMM, SLJIT_STRING_T_SHIFT);
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R0, 0, SLJIT_R0, 0, SLJIT_R1, 0);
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

//! Jumps to matched where the string in R0 (length R2) matches a constant, and runs on where it matches none. Clobbers
//! R3 and R4
static void EmitSljitStringMatchConstantJumps(struct sljit_compiler *compiler, const SljitStringMatch &match,
                                              vector<sljit_jump *> &matched) {
	for (auto &constant : match.constants) {
		const auto length = NumericCast<sljit_sw>(constant.size());
		vector<sljit_jump *> next;
		switch (match.kind) {
		case SljitStringMatchKind::EQUALS:
			next.push_back(sljit_emit_cmp(compiler, SLJIT_NOT_EQUAL, SLJIT_R2, 0, SLJIT_IMM, length));
			EmitSljitStringLeadingBytesMismatch(compiler, constant, next);
			break;
		case SljitStringMatchKind::STARTS_WITH:
			next.push_back(sljit_emit_cmp(compiler, SLJIT_LESS, SLJIT_R2, 0, SLJIT_IMM, length));
			EmitSljitStringLeadingBytesMismatch(compiler, constant, next);
			break;
		case SljitStringMatchKind::ENDS_WITH:
			next.push_back(sljit_emit_cmp(compiler, SLJIT_LESS, SLJIT_R2, 0, SLJIT_IMM, length));
			if (length > 0) {
				// the last bytes: those before the end of the string
				EmitLoadSljitStringMatchBytes(compiler);
				sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R4, 0, SLJIT_R4, 0, SLJIT_R2, 0);
				EmitSljitStringBytesMismatch(compiler, constant, 0, constant.size(), SLJIT_R4, -length, next);
			}
			break;
		}
		matched.push_back(sljit_emit_jump(compiler, SLJIT_JUMP));
		SetSljitJumpLabels(next, sljit_emit_label(compiler));
	}
}

//! R2 = the batch's result for the row's dictionary entry and the jump taken, where the batch computed the match's
//! results; nullptr where it did not, and the code that follows compares the row's string
static sljit_jump *EmitSljitStringMatchDictionaryResult(struct sljit_compiler *compiler,
                                                        const ExecutionExpressionIR &node,
                                                        const SljitStringMatch &match,
                                                        SljitTypedExpressionTreeFastIndexMode index_mode,
                                                        const vector<SljitTypedExpressionTreeLoopHoist> *hoists,
                                                        sljit_jump *&compare_rows) {
	compare_rows = nullptr;
	auto results = FindSljitTypedExpressionTreeStringMatchHoist(hoists, node);
	if (!results) {
		return nullptr;
	}
	D_ASSERT(!match.list_has_null);
	// a dictionary source's row index is its dictionary entry. Loading the index uses R0, so the results pointer is
	// loaded after it
	EmitLoadSljitTypedExpressionTreeFastSourceIndex(compiler, match.source_index, SLJIT_R1, index_mode, hoists);
	sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, results->location.operand, results->location.operand_w);
	compare_rows = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0);
	sljit_emit_op1(compiler, SLJIT_MOV_U8, SLJIT_R2, 0, SLJIT_MEM2(SLJIT_R0, SLJIT_R1), 0);
	return sljit_emit_jump(compiler, SLJIT_JUMP);
}

//! The jumps for the outcomes of comparing the row's string with the match's constants
static void EmitSljitStringMatchRowJumps(struct sljit_compiler *compiler, const SljitStringMatch &match,
                                         SljitTypedExpressionTreeFastIndexMode index_mode,
                                         const vector<SljitTypedExpressionTreeLoopHoist> *hoists,
                                         vector<sljit_jump *> &true_jumps, vector<sljit_jump *> &false_jumps,
                                         vector<sljit_jump *> &null_jumps) {
	EmitLoadSljitStringMatchString(compiler, match.source_index, index_mode, hoists);
	vector<sljit_jump *> matched;
	EmitSljitStringMatchConstantJumps(compiler, match, matched);
	auto &missed = match.list_has_null ? null_jumps : match.negated ? true_jumps : false_jumps;
	missed.push_back(sljit_emit_jump(compiler, SLJIT_JUMP));
	auto &hit = match.negated ? false_jumps : true_jumps;
	hit.insert(hit.end(), matched.begin(), matched.end());
}

static SljitStringMatch ReadSljitTypedExpressionTreeStringMatch(const ExecutionExpressionIR &node) {
	SljitStringMatch match;
	if (!TryReadSljitStringMatch(node, match)) {
		throw InternalException("Unsupported SLJIT typed expression-tree string match");
	}
	return match;
}

void EmitSljitTypedExpressionTreeStringMatchJumps(struct sljit_compiler *compiler, const ExecutionExpressionIR &node,
                                                  SljitTypedExpressionTreeFastIndexMode index_mode,
                                                  const vector<SljitTypedExpressionTreeLoopHoist> *hoists,
                                                  vector<sljit_jump *> &true_jumps, vector<sljit_jump *> &false_jumps,
                                                  vector<sljit_jump *> &null_jumps) {
	const auto match = ReadSljitTypedExpressionTreeStringMatch(node);
	sljit_jump *compare_rows;
	if (auto looked_up =
	        EmitSljitStringMatchDictionaryResult(compiler, node, match, index_mode, hoists, compare_rows)) {
		sljit_set_label(looked_up, sljit_emit_label(compiler));
		true_jumps.push_back(sljit_emit_cmp(compiler, SLJIT_NOT_EQUAL, SLJIT_R2, 0, SLJIT_IMM, 0));
		false_jumps.push_back(sljit_emit_jump(compiler, SLJIT_JUMP));
		sljit_set_label(compare_rows, sljit_emit_label(compiler));
	}
	EmitSljitStringMatchRowJumps(compiler, match, index_mode, hoists, true_jumps, false_jumps, null_jumps);
}

void EmitSljitTypedExpressionTreeStringMatchReg(struct sljit_compiler *compiler, const ExecutionExpressionIR &node,
                                                SljitTypedExpressionTreeFastIndexMode index_mode,
                                                const vector<SljitTypedExpressionTreeLoopHoist> *hoists) {
	const auto match = ReadSljitTypedExpressionTreeStringMatch(node);
	D_ASSERT(!match.list_has_null);
	// a looked-up result is the value, without a jump on it
	sljit_jump *compare_rows;
	auto looked_up = EmitSljitStringMatchDictionaryResult(compiler, node, match, index_mode, hoists, compare_rows);
	if (compare_rows) {
		sljit_set_label(compare_rows, sljit_emit_label(compiler));
	}
	vector<sljit_jump *> true_jumps;
	vector<sljit_jump *> false_jumps;
	vector<sljit_jump *> null_jumps;
	EmitSljitStringMatchRowJumps(compiler, match, index_mode, hoists, true_jumps, false_jumps, null_jumps);
	SetSljitJumpLabels(false_jumps, sljit_emit_label(compiler));
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R2, 0, SLJIT_IMM, 0);
	auto done = sljit_emit_jump(compiler, SLJIT_JUMP);
	SetSljitJumpLabels(true_jumps, sljit_emit_label(compiler));
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R2, 0, SLJIT_IMM, 1);
	auto done_label = sljit_emit_label(compiler);
	sljit_set_label(done, done_label);
	if (looked_up) {
		sljit_set_label(looked_up, done_label);
	}
}

} // namespace duckdb
