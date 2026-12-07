//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_codegen_util.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_native_types.hpp"

#include "duckdb/execution/execution_region_kernel.hpp"

#include "sljitLir.h"

namespace duckdb {

struct ExecutionRegionCompileTimings;

class SljitCodegenTimingScope {
public:
	explicit SljitCodegenTimingScope(ExecutionRegionCompileTimings *timings);
	~SljitCodegenTimingScope();

private:
	ExecutionRegionCompileTimings *previous_timings;
};

void *GenerateSljitCode(struct sljit_compiler *compiler);
unique_ptr<ExecutionRegionCodeHandle> MakeSljitCodeHandle(void *code, idx_t code_size,
                                                          vector<shared_ptr<void>> owned_data = {});
unique_ptr<ExecutionRegionCodeHandle> FinishSljitCode(struct sljit_compiler *compiler, void *&code, string &error,
                                                      vector<shared_ptr<void>> owned_data = {});

template <class FUNCTION>
unique_ptr<ExecutionRegionCodeHandle> FinishSljitCode(struct sljit_compiler *compiler, FUNCTION &function,
                                                      string &error, vector<shared_ptr<void>> owned_data = {}) {
	void *code = nullptr;
	auto handle = FinishSljitCode(compiler, code, error, std::move(owned_data));
	if (!handle) {
		return nullptr;
	}
	function = reinterpret_cast<FUNCTION>(code);
	return handle;
}

sljit_sw NativeIntegerDataScale(SljitNativeIntegerKind kind);
sljit_s32 NativeIntegerLoadOp(SljitNativeIntegerKind kind);
sljit_s32 NativeIntegerStoreOp(SljitNativeIntegerKind kind);
sljit_s32 NativeIntegerBinaryOp(SljitNativeIntegerKind kind, SljitNativeIntegerBinaryOp op);
sljit_s32 NativeIntegerCompareJumpType(SljitNativeIntegerKind kind, SljitNativeIntegerCompareOp op);
//! The jump type of a comparison of two doubles when neither is NaN
sljit_s32 NativeDoubleOrderedCompareJumpType(SljitNativeIntegerCompareOp op);
//! The jump type of `left op right` when only the left double can be NaN. DuckDB orders a NaN above every other value
//! (and equal to every other NaN), so a NaN on the left decides the comparison as it would a value above the right.
//! The jump type of the comparison's negation is this one with its lowest bit flipped.
sljit_s32 NativeDoubleCompareAgainstNumberJumpType(SljitNativeIntegerCompareOp op);
//! Jumps on `FR0 op FR1` in DuckDB's order, which ranks a NaN above every other value and equal to every other NaN:
//! into true_jumps where it holds, false_jumps where it does not. When the right operand is known not to be NaN one
//! comparison decides; otherwise an unordered pair compares the operands' ranks (1 for a NaN, 0 for any other value).
//! Clobbers R2 and R3
void EmitSljitDuckDBDoubleCompareJumps(struct sljit_compiler *compiler, SljitNativeIntegerCompareOp op,
                                       bool single_precision, bool right_is_number, vector<sljit_jump *> &true_jumps,
                                       vector<sljit_jump *> &false_jumps);
//! The flags a flag-setting subtraction must set for a comparison condition (without SLJIT_32) to be read from them
sljit_s32 SljitCompareConditionSetFlags(sljit_s32 condition);

//! Loads into word_reg the word of the validity mask at validity_reg that holds the bit of the row in index_reg. The
//! three registers are distinct.
void EmitLoadSljitValidityWord(struct sljit_compiler *compiler, sljit_s32 validity_reg, sljit_s32 index_reg,
                               sljit_s32 word_reg);
//! Jumps when the row's bit is clear in the word EmitLoadSljitValidityWord loaded into word_reg, which it clobbers
struct sljit_jump *EmitJumpIfSljitValidityWordBitClear(struct sljit_compiler *compiler, sljit_s32 word_reg,
                                                       sljit_s32 index_reg);
//! Jumps when the row's bit is clear in the validity mask at validity_reg. Clobbers word_reg.
struct sljit_jump *EmitJumpIfSljitValidityBitClear(struct sljit_compiler *compiler, sljit_s32 validity_reg,
                                                   sljit_s32 index_reg, sljit_s32 word_reg);
//! Loads the row's bit of the validity mask at validity_reg into target_reg: 1 when valid, 0 when NULL
void EmitLoadSljitValidityBit(struct sljit_compiler *compiler, sljit_s32 validity_reg, sljit_s32 index_reg,
                              sljit_s32 target_reg);
//! (upper:lower) += (value_upper:value_lower): the low words' carry feeds the high words. The pair is emitted adjacent,
//! since only an add that sets the carry may precede the add that consumes it
void EmitSljitAddDoubleWord(struct sljit_compiler *compiler, sljit_s32 lower_reg, sljit_s32 upper_reg,
                            sljit_s32 value_lower_reg, sljit_s32 value_upper_reg);

sljit_sw NativeSignedIntegerDataScale(SljitNativeSignedIntegerWidth width);
sljit_s32 NativeSignedIntegerLoadOp(SljitNativeSignedIntegerWidth width);
int64_t NativeSignedIntegerMin(SljitNativeSignedIntegerWidth width);
int64_t NativeSignedIntegerMax(SljitNativeSignedIntegerWidth width);
bool NativeSignedIntegerCastNeedsRangeCheck(SljitNativeSignedIntegerWidth source_width,
                                            SljitNativeSignedIntegerWidth target_width);

} // namespace duckdb
