//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_typed_expression_simd_codegen.cpp
//
// SIMD (packed) vectorization of boolean typed-expression predicates.
//
// The scalar fast path evaluates one row per iteration with branch-based
// comparisons and short-circuit conjunctions. This path evaluates
// `lane_count` rows per iteration with packed SLJIT SIMD ops and BRANCHLESS
// mask compares / mask ANDs, then extracts the set lanes into the selection
// vector. It is entered only when the whole predicate is SIMD-profitable for
// the target architecture (see TryPlanSljitTypedExpressionTreeSimd); otherwise
// the caller falls back to the scalar fast/generic loops. Rows that do not
// form a full lane group are handled by the existing scalar tail loop.
//===----------------------------------------------------------------------===//

#include "sljit_codegen_internal.hpp"
#include "sljit_codegen_util.hpp"
#include "sljit_typed_expression_plan.hpp"
#include "sljit_typed_expression_simd_codegen.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/helper.hpp"
#include "duckdb/common/map.hpp"
#include "duckdb/common/set.hpp"

#include "sljitLir.h"

#include <array>

namespace duckdb {

namespace {

struct SljitSimd128Op2Capabilities {
	bool supported[4][SLJIT_SIMD_OP2_CMPEQ + 1] {};
	//! the operations on 64-bit IEEE lanes
	bool float64_supported[SLJIT_SIMD_OP2_DIV + 1] {};

	SljitSimd128Op2Capabilities() {
		if (!GetSljitTargetCapabilities().simd_available) {
			return;
		}
		auto compiler = sljit_create_compiler(nullptr);
		if (!compiler) {
			return;
		}
		if (sljit_emit_enter(compiler, 0, SLJIT_ARGS1V(P), 1 | SLJIT_ENTER_VECTOR(3), 1, 0) != SLJIT_SUCCESS) {
			sljit_free_compiler(compiler);
			return;
		}
		const sljit_s32 elem_types[] = {SLJIT_SIMD_ELEM_8, SLJIT_SIMD_ELEM_16, SLJIT_SIMD_ELEM_32, SLJIT_SIMD_ELEM_64};
		const sljit_s32 operations[] = {SLJIT_SIMD_OP2_AND,   SLJIT_SIMD_OP2_OR,   SLJIT_SIMD_OP2_XOR,
		                                SLJIT_SIMD_OP2_ADD,   SLJIT_SIMD_OP2_SUB,  SLJIT_SIMD_OP2_MUL,
		                                SLJIT_SIMD_OP2_CMPGT, SLJIT_SIMD_OP2_CMPEQ};
		for (idx_t elem_idx = 0; elem_idx < 4; elem_idx++) {
			for (auto operation : operations) {
				auto type = SLJIT_SIMD_REG_128 | elem_types[elem_idx] | operation | SLJIT_SIMD_TEST;
				supported[elem_idx][operation] =
				    sljit_emit_simd_op2(compiler, type, SLJIT_VR0, SLJIT_VR0, SLJIT_VR1, 0) == SLJIT_SUCCESS;
			}
		}
		for (auto operation : {SLJIT_SIMD_OP2_ADD, SLJIT_SIMD_OP2_SUB, SLJIT_SIMD_OP2_MUL, SLJIT_SIMD_OP2_DIV,
		                       SLJIT_SIMD_OP2_CMPGT, SLJIT_SIMD_OP2_CMPEQ}) {
			auto type = SLJIT_SIMD_REG_128 | SLJIT_SIMD_ELEM_64 | SLJIT_SIMD_FLOAT | operation | SLJIT_SIMD_TEST;
			float64_supported[operation] =
			    sljit_emit_simd_op2(compiler, type, SLJIT_VR0, SLJIT_VR0, SLJIT_VR1, 0) == SLJIT_SUCCESS;
		}
		sljit_free_compiler(compiler);
	}
};

static idx_t SljitSimdElementIndex(sljit_s32 elem_type) {
	switch (elem_type) {
	case SLJIT_SIMD_ELEM_8:
		return 0;
	case SLJIT_SIMD_ELEM_16:
		return 1;
	case SLJIT_SIMD_ELEM_32:
		return 2;
	case SLJIT_SIMD_ELEM_64:
		return 3;
	default:
		return NumericLimits<idx_t>::Maximum();
	}
}

static sljit_s32 SljitSimdElementTypeForScale(sljit_s32 scale) {
	return scale == 2 ? SLJIT_SIMD_ELEM_32 : SLJIT_SIMD_ELEM_64;
}

static const SljitSimd128Op2Capabilities &SljitSimdCapabilities() {
	static const SljitSimd128Op2Capabilities capabilities;
	return capabilities;
}

} // namespace

bool SljitSimd128Op2Supported(sljit_s32 elem_type, sljit_s32 operation) {
	auto elem_idx = SljitSimdElementIndex(elem_type);
	if (elem_idx == NumericLimits<idx_t>::Maximum() || operation < SLJIT_SIMD_OP2_AND ||
	    operation > SLJIT_SIMD_OP2_CMPEQ) {
		return false;
	}
	return SljitSimdCapabilities().supported[elem_idx][operation];
}

//! The packed operation on 64-bit IEEE lanes of a DOUBLE +, -, * or /, which round each lane as the scalar operation
//! does
static bool SljitSimdFloat64Operation(ExecutionExpressionBinaryOp op, sljit_s32 &packed_op) {
	switch (op) {
	case ExecutionExpressionBinaryOp::ADD:
		packed_op = SLJIT_SIMD_OP2_ADD;
		break;
	case ExecutionExpressionBinaryOp::SUBTRACT:
		packed_op = SLJIT_SIMD_OP2_SUB;
		break;
	case ExecutionExpressionBinaryOp::MULTIPLY:
		packed_op = SLJIT_SIMD_OP2_MUL;
		break;
	case ExecutionExpressionBinaryOp::DIVIDE:
		packed_op = SLJIT_SIMD_OP2_DIV;
		break;
	default:
		return false;
	}
	return SljitSimdCapabilities().float64_supported[packed_op];
}

//! Whether packed lanes compare DOUBLEs in DuckDB's order (SljitSimdDoubleGreaterMask, SljitSimdDoubleEqualMask): the
//! ordered IEEE comparisons and the mask logic that ranks NaN
static bool SljitSimdFloat64CompareSupported() {
	auto &capabilities = SljitSimdCapabilities();
	return capabilities.float64_supported[SLJIT_SIMD_OP2_CMPGT] &&
	       capabilities.float64_supported[SLJIT_SIMD_OP2_CMPEQ] &&
	       SljitSimd128Op2Supported(SLJIT_SIMD_ELEM_64, SLJIT_SIMD_OP2_AND) &&
	       SljitSimd128Op2Supported(SLJIT_SIMD_ELEM_64, SLJIT_SIMD_OP2_OR) &&
	       SljitSimd128Op2Supported(SLJIT_SIMD_ELEM_64, SLJIT_SIMD_OP2_XOR);
}

//! A comparison of two DOUBLE lanes
static bool SljitSimdIsDoubleComparison(const ExecutionExpressionIR &node) {
	return node.kind == ExecutionExpressionIRKind::BINARY && node.left &&
	       SljitTypedExpressionTreeComparisonSupported(node.binary_op) &&
	       SljitTypedExpressionTreeIs(*node.left, SljitTypedValueClass::DOUBLE);
}

// Packed-op capability for (element scale, op) on the current architecture.
// This is the (type, op, arch) gate: SIMD is emitted only where the PoC proved
// it wins. int64 (scale 3) multiply is unsupported on ARM NEON / pre-AVX-512
// x86 and would regress, so it is excluded here (mirrors the SLJIT-layer gate
// that returns SLJIT_ERR_UNSUPPORTED for MUL.2d).
static bool SljitSimdPackedArithProfitable(sljit_s32 scale, ExecutionExpressionBinaryOp op) {
	const auto &capabilities = GetSljitTargetCapabilities();
	if (!capabilities.IsArm64() && !capabilities.IsX86_64()) {
		return false;
	}
	sljit_s32 packed_op;
	switch (op) {
	case ExecutionExpressionBinaryOp::ADD:
		packed_op = SLJIT_SIMD_OP2_ADD;
		break;
	case ExecutionExpressionBinaryOp::SUBTRACT:
		packed_op = SLJIT_SIMD_OP2_SUB;
		break;
	case ExecutionExpressionBinaryOp::MULTIPLY:
		// 64-bit element multiply has no NEON instruction and needs AVX-512DQ on
		// x86; only 32-bit element multiply is profitable on the supported backends.
		if (scale != 2) {
			return false;
		}
		packed_op = SLJIT_SIMD_OP2_MUL;
		break;
	default:
		return false;
	}
	return SljitSimd128Op2Supported(SljitSimdElementTypeForScale(scale), packed_op);
}

static bool SljitSimdComparisonOperation(ExecutionExpressionBinaryOp op, sljit_s32 &packed_op, bool &needs_negate) {
	switch (op) {
	case ExecutionExpressionBinaryOp::COMPARE_EQUAL:
		packed_op = SLJIT_SIMD_OP2_CMPEQ;
		needs_negate = false;
		return true;
	case ExecutionExpressionBinaryOp::COMPARE_GREATERTHAN:
	case ExecutionExpressionBinaryOp::COMPARE_LESSTHAN:
		packed_op = SLJIT_SIMD_OP2_CMPGT;
		needs_negate = false;
		return true;
	case ExecutionExpressionBinaryOp::COMPARE_NOTEQUAL:
		packed_op = SLJIT_SIMD_OP2_CMPEQ;
		needs_negate = true;
		return true;
	case ExecutionExpressionBinaryOp::COMPARE_GREATERTHANOREQUALTO:
	case ExecutionExpressionBinaryOp::COMPARE_LESSTHANOREQUALTO:
		packed_op = SLJIT_SIMD_OP2_CMPGT;
		needs_negate = true;
		return true;
	default:
		return false;
	}
}

// Only signed 32-bit and 64-bit elements map to a packed lane, whose comparisons are signed: an integer, an ordered
// value or a DECIMAL64's raw integer; return the SLJIT data scale (2 or 3) or false. A narrow DECIMAL128 value lives
// in a 64-bit register but its physical vector element is 16 bytes wide, so it has no packed lane.
static bool SljitSimdNodeScale(const ExecutionExpressionIR &node, sljit_s32 &scale) {
	const auto value = SljitTypedExpressionTreeValue(node);
	if (value.value_class != SljitTypedValueClass::INTEGER && value.value_class != SljitTypedValueClass::ORDERED &&
	    value.kind != SljitNativeIntegerKind::DECIMAL64) {
		return false;
	}
	auto data_scale = NativeIntegerDataScale(value.kind);
	if (data_scale != 2 && data_scale != 3) {
		return false;
	}
	scale = NumericCast<sljit_s32>(data_scale);
	return true;
}

//! A cast of a column between integral types that checks no value, as a packed load: a narrower column's elements
//! extend into the cast's lanes, an equally wide one moves, and a 64-bit column's values narrow into 32-bit lanes
//! (ARM64 UZP1 of two loads)
struct SljitSimdColumnCast {
	idx_t ref_index = 0;
	sljit_s32 source_scale = 0;
	bool source_signed = true;
	sljit_s32 target_scale = 0;
};

static bool TryGetSljitSimdColumnCast(const ExecutionExpressionIR &node, SljitSimdColumnCast &cast) {
	SljitTypedExpressionTreeCastCheck check;
	if (node.kind != ExecutionExpressionIRKind::CAST || node.try_cast || !node.left ||
	    node.left->kind != ExecutionExpressionIRKind::REFERENCE ||
	    !TryGetSljitTypedExpressionTreeCastCheck(node, check) || check.Checks() ||
	    !SljitSimdNodeScale(node, cast.target_scale)) {
		return false;
	}
	const auto source_kind = SljitTypedExpressionTreeValue(*node.left).kind;
	switch (source_kind) {
	case SljitNativeIntegerKind::INT8:
	case SljitNativeIntegerKind::INT16:
	case SljitNativeIntegerKind::INT32:
	case SljitNativeIntegerKind::INT64:
		cast.source_signed = true;
		break;
	case SljitNativeIntegerKind::UINT8:
	case SljitNativeIntegerKind::UINT16:
	case SljitNativeIntegerKind::UINT32:
		cast.source_signed = false;
		break;
	default:
		return false;
	}
	cast.ref_index = node.left->ref_index;
	cast.source_scale = NumericCast<sljit_s32>(NativeIntegerDataScale(source_kind));
	if (cast.source_scale > cast.target_scale) {
		return cast.source_scale == 3 && cast.target_scale == 2 && GetSljitTargetCapabilities().IsArm64();
	}
	return true;
}

//! A value's packed lane: a signed integer one (SljitSimdNodeScale), or with floating a DOUBLE's 64-bit IEEE lane
static bool SljitSimdValueLaneScale(const ExecutionExpressionIR &node, bool floating, sljit_s32 &scale) {
	if (!floating) {
		return SljitSimdNodeScale(node, scale);
	}
	scale = 3;
	return SljitTypedExpressionTreeIs(node, SljitTypedValueClass::DOUBLE);
}

// Recursively validate a pure VALUE subtree (references, constants, add/sub/mul)
// and resolve its single element width. `value_scale` is anchored by the first
// reference; constants adapt and are collected for later width-tagged broadcast.
// A floating value's lanes are DOUBLEs, which also divide; a comparison's operands
// are integer lanes only, as its packed comparison is signed.
static bool CheckSljitSimdEligibleValue(const ExecutionExpressionIR &node, sljit_s32 &value_scale,
                                        vector<int64_t> &constants, idx_t &node_count, bool floating) {
	node_count++;
	switch (node.kind) {
	case ExecutionExpressionIRKind::REFERENCE: {
		sljit_s32 scale;
		if (!SljitSimdValueLaneScale(node, floating, scale)) {
			return false;
		}
		if (value_scale == 0) {
			value_scale = scale;
		} else if (value_scale != scale) {
			return false; // a single value expression cannot mix element widths
		}
		return true;
	}
	case ExecutionExpressionIRKind::CONSTANT: {
		sljit_s32 scale;
		if (!SljitSimdValueLaneScale(node, floating, scale)) {
			return false;
		}
		constants.push_back(SljitTypedExpressionTreeConstantValue(node));
		return true;
	}
	case ExecutionExpressionIRKind::CAST: {
		SljitSimdColumnCast cast;
		if (floating || !TryGetSljitSimdColumnCast(node, cast)) {
			return false;
		}
		if (value_scale == 0) {
			value_scale = cast.target_scale;
		}
		return value_scale == cast.target_scale;
	}
	case ExecutionExpressionIRKind::BINARY: {
		if (!node.left || !node.right || SljitTypedExpressionTreeComparisonSupported(node.binary_op)) {
			return false;
		}
		// Arithmetic: packed ops wrap silently, so only accept when no overflow
		// trap is required. Check children first so `value_scale` is resolved,
		// then validate a profitable packed op exists (excludes 64-bit multiply).
		if (node.arithmetic_overflow_check) {
			return false;
		}
		if (!CheckSljitSimdEligibleValue(*node.left, value_scale, constants, node_count, floating) ||
		    !CheckSljitSimdEligibleValue(*node.right, value_scale, constants, node_count, floating)) {
			return false;
		}
		if (floating) {
			sljit_s32 packed_op;
			return SljitTypedExpressionTreeIs(node, SljitTypedValueClass::DOUBLE) &&
			       SljitSimdFloat64Operation(node.binary_op, packed_op);
		}
		return SljitSimdPackedArithProfitable(value_scale, node.binary_op);
	}
	default:
		return false;
	}
}

//! A string match packed lanes decide from the string_ts alone, two rows' 64-bit words at a time (ARM64): equality with
//! short constants, a short prefix, and the orders >= and < with a constant no longer than the prefix, which the
//! prefix's bytes decide whatever the length
static bool TryReadSljitSimdStringMatch(const ExecutionExpressionIR &node, SljitStringMatch &match) {
	if (!GetSljitTargetCapabilities().IsArm64() || !TryReadSljitStringMatch(node, match) || match.list_has_null ||
	    match.constants.empty() || !match.ReadsStringHeaderOnly()) {
		return false;
	}
	return match.kind != SljitStringMatchKind::COMPARE ||
	       match.compare_op == SljitNativeIntegerCompareOp::GREATER_THAN_OR_EQUAL ||
	       match.compare_op == SljitNativeIntegerCompareOp::LESS_THAN;
}

//! Whether the match's mask is complemented: a negated match, or the >= that the constant > prefix lanes decide
static bool SljitSimdStringMatchComplements(const SljitStringMatch &match) {
	const bool greater_equal = match.kind == SljitStringMatchKind::COMPARE &&
	                           match.compare_op == SljitNativeIntegerCompareOp::GREATER_THAN_OR_EQUAL;
	return match.negated != greater_equal;
}

static constexpr int64_t SLJIT_SIMD_SIGN_BIT = NumericLimits<int64_t>::Minimum();

//! The 64-bit words a match's lanes compare with one of its constants. An order compares big-endian prefixes above
//! bits that do not matter, their sign bit flipped as the lanes compare signed
static vector<int64_t> SljitSimdStringMatchWords(const SljitStringMatch &match, const string &constant) {
	if (match.kind != SljitStringMatchKind::COMPARE) {
		return match.HeaderWords(constant);
	}
	uint64_t prefix = 0;
	for (idx_t byte_idx = 0; byte_idx < string_t::PREFIX_BYTES; byte_idx++) {
		prefix = (prefix << 8) | (byte_idx < constant.size() ? static_cast<unsigned char>(constant[byte_idx]) : 0);
	}
	return {static_cast<int64_t>(prefix << 32) ^ SLJIT_SIMD_SIGN_BIT, SLJIT_SIMD_SIGN_BIT};
}

//! What packed lanes test, besides the AND and OR that combine the tests
enum class SljitSimdMaskLeafKind : uint8_t {
	//! a string match the rows' string_ts decide
	STRING_MATCH,
	//! a comparison of two packed values
	COMPARISON,
	//! a BOOLEAN column: its bytes, 0 or 1, subtract from a zero register into the mask
	BOOLEAN_COLUMN,
	//! IS NOT NULL of a column, or IS NULL: its validity bits expanded to the lanes
	COLUMN_VALIDITY,
	//! TRUE, which keeps every lane (an unfiltered aggregate's predicate): the all-ones register
	TRUE_CONSTANT
};

//! One test of a packed mask. Everything that walks a mask reads its tests here: the plan's check and its register
//! budget, the constants broadcast before the loop, and the emitter. A new kind of test is one more case here and one
//! in each switch over the kind.
struct SljitSimdMaskLeaf {
	SljitSimdMaskLeafKind kind = SljitSimdMaskLeafKind::TRUE_CONSTANT;
	//! The lane scale its values compare at: each comparison anchors its own, so a conjunction may mix 32-bit and
	//! 64-bit ones. 0 for a test that takes the loop's.
	sljit_s32 scale = 0;
	//! A comparison of DOUBLEs
	bool floating = false;
	//! Whether it reads the all-ones register: to complement its mask, or as the mask itself
	bool needs_all_ones = false;
	//! The constants its lanes compare with, in the emitter's order: each is broadcast at `scale` into a register that
	//! outlives the loop
	vector<int64_t> constants;
	//! The match of a STRING_MATCH
	SljitStringMatch match;
	//! The nodes of the expression it covers
	idx_t node_count = 1;
};

static bool TryReadSljitSimdMaskLeaf(const ExecutionExpressionIR &node, SljitSimdMaskLeaf &leaf) {
	if (TryReadSljitSimdStringMatch(node, leaf.match)) {
		leaf.kind = SljitSimdMaskLeafKind::STRING_MATCH;
		leaf.scale = 3;
		for (auto &constant : leaf.match.constants) {
			for (auto word : SljitSimdStringMatchWords(leaf.match, constant)) {
				leaf.constants.push_back(word);
			}
		}
		leaf.needs_all_ones = SljitSimdStringMatchComplements(leaf.match);
		return true;
	}
	switch (node.kind) {
	case ExecutionExpressionIRKind::BINARY: {
		bool negate;
		sljit_s32 packed_op;
		if (!node.left || !node.right || !SljitSimdComparisonOperation(node.binary_op, packed_op, negate)) {
			return false;
		}
		leaf.kind = SljitSimdMaskLeafKind::COMPARISON;
		leaf.floating = SljitSimdIsDoubleComparison(node);
		if (!CheckSljitSimdEligibleValue(*node.left, leaf.scale, leaf.constants, leaf.node_count, leaf.floating) ||
		    !CheckSljitSimdEligibleValue(*node.right, leaf.scale, leaf.constants, leaf.node_count, leaf.floating)) {
			return false;
		}
		if (leaf.scale != 2 && leaf.scale != 3) {
			return false; // no reference to anchor the comparison width
		}
		if (leaf.floating) {
			// a NaN lane's mask negates an equality, as do >=, <= and <>
			leaf.needs_all_ones = true;
			return SljitSimdFloat64CompareSupported();
		}
		auto elem_type = SljitSimdElementTypeForScale(leaf.scale);
		leaf.needs_all_ones = negate;
		return SljitSimd128Op2Supported(elem_type, packed_op) &&
		       (!negate || SljitSimd128Op2Supported(elem_type, SLJIT_SIMD_OP2_XOR));
	}
	case ExecutionExpressionIRKind::UNARY:
		leaf.kind = SljitSimdMaskLeafKind::COLUMN_VALIDITY;
		leaf.needs_all_ones = node.unary_op == ExecutionExpressionUnaryOp::IS_NULL;
		return (leaf.needs_all_ones || node.unary_op == ExecutionExpressionUnaryOp::IS_NOT_NULL) && node.left &&
		       node.left->kind == ExecutionExpressionIRKind::REFERENCE;
	case ExecutionExpressionIRKind::REFERENCE:
		leaf.kind = SljitSimdMaskLeafKind::BOOLEAN_COLUMN;
		leaf.constants.push_back(0);
		return node.physical_type == PhysicalType::BOOL;
	case ExecutionExpressionIRKind::CONSTANT:
		leaf.kind = SljitSimdMaskLeafKind::TRUE_CONSTANT;
		leaf.needs_all_ones = true;
		return node.physical_type == PhysicalType::BOOL && !node.constant.IsNull() && BooleanValue::Get(node.constant);
	default:
		return false;
	}
}

//! What a mask of tests combined by AND and OR needs
struct SljitSimdMaskFacts {
	set<std::pair<int64_t, sljit_s32>> distinct_constants;
	bool needs_all_ones = false;
	idx_t node_count = 0;
	bool has_scale32 = false;
	bool has_scale64 = false;
	bool has_or = false;
	bool reads_validity = false;
	//! the columns whose NULL makes a test NULL: every column but those tested for NULL
	vector<idx_t> source_refs;
};

static bool CheckSljitSimdEligibleMask(const ExecutionExpressionIR &node, SljitSimdMaskFacts &facts,
                                       bool string_headers) {
	if (node.kind == ExecutionExpressionIRKind::CONJUNCTION) {
		if ((node.conjunction_op != ExecutionExpressionConjunctionOp::AND &&
		     node.conjunction_op != ExecutionExpressionConjunctionOp::OR) ||
		    node.children.empty()) {
			return false;
		}
		facts.node_count++;
		facts.has_or = facts.has_or || node.conjunction_op == ExecutionExpressionConjunctionOp::OR;
		for (auto &child : node.children) {
			if (!CheckSljitSimdEligibleMask(*child, facts, string_headers)) {
				return false;
			}
		}
		return true;
	}
	SljitSimdMaskLeaf leaf;
	if (!TryReadSljitSimdMaskLeaf(node, leaf) ||
	    (leaf.kind == SljitSimdMaskLeafKind::STRING_MATCH && !string_headers)) {
		return false;
	}
	for (auto constant : leaf.constants) {
		facts.distinct_constants.insert({constant, leaf.scale});
	}
	facts.needs_all_ones = facts.needs_all_ones || leaf.needs_all_ones;
	facts.node_count += leaf.node_count;
	facts.has_scale32 = facts.has_scale32 || leaf.scale == 2;
	facts.has_scale64 = facts.has_scale64 || leaf.scale == 3;
	if (leaf.kind == SljitSimdMaskLeafKind::COLUMN_VALIDITY) {
		facts.reads_validity = true;
	} else {
		CollectSljitTypedExpressionTreeReferences(node, facts.source_refs);
	}
	return true;
}

vector<idx_t> SljitSimdRejectingColumns(const ExecutionExpressionIR &node) {
	vector<idx_t> result;
	if (node.kind != ExecutionExpressionIRKind::CONJUNCTION) {
		SljitSimdMaskLeaf leaf;
		if (TryReadSljitSimdMaskLeaf(node, leaf) && leaf.kind != SljitSimdMaskLeafKind::COLUMN_VALIDITY) {
			CollectSljitTypedExpressionTreeReferences(node, result);
		}
		return result;
	}
	const bool is_or = node.conjunction_op == ExecutionExpressionConjunctionOp::OR;
	for (idx_t child_idx = 0; child_idx < node.children.size(); child_idx++) {
		auto columns = SljitSimdRejectingColumns(*node.children[child_idx]);
		if (child_idx == 0) {
			result = std::move(columns);
		} else if (is_or) {
			result.erase(std::remove_if(result.begin(), result.end(),
			                            [&](idx_t column) {
				                            return std::find(columns.begin(), columns.end(), column) == columns.end();
			                            }),
			             result.end());
		} else {
			for (auto column : columns) {
				AddSljitTypedKnownValidSource(result, column);
			}
		}
	}
	return result;
}

// Resolve the anchored element scale of a value subtree (0 when only constants).
static sljit_s32 SljitSimdSubtreeScale(const ExecutionExpressionIR &node) {
	switch (node.kind) {
	case ExecutionExpressionIRKind::REFERENCE:
	case ExecutionExpressionIRKind::CAST: {
		sljit_s32 scale;
		return SljitSimdValueLaneScale(node, SljitTypedExpressionTreeIs(node, SljitTypedValueClass::DOUBLE), scale)
		           ? scale
		           : 0;
	}
	case ExecutionExpressionIRKind::BINARY: {
		auto left = node.left ? SljitSimdSubtreeScale(*node.left) : 0;
		return left != 0 ? left : (node.right ? SljitSimdSubtreeScale(*node.right) : 0);
	}
	default:
		return 0;
	}
}

//! The column a comparison with a constant reads directly, or INVALID_INDEX
static idx_t SljitSimdComparedColumn(const ExecutionExpressionIR &node) {
	if (node.kind != ExecutionExpressionIRKind::BINARY ||
	    !SljitTypedExpressionTreeComparisonSupported(node.binary_op) ||
	    node.left->return_type.InternalType() == PhysicalType::VARCHAR) {
		return DConstants::INVALID_INDEX;
	}
	const bool left_column = node.left->kind == ExecutionExpressionIRKind::REFERENCE;
	auto &column = left_column ? *node.left : *node.right;
	auto &constant = left_column ? *node.right : *node.left;
	return column.kind == ExecutionExpressionIRKind::REFERENCE && constant.kind == ExecutionExpressionIRKind::CONSTANT
	           ? column.ref_index
	           : DConstants::INVALID_INDEX;
}

//! The end of the run of conjunction children from begin that compare one column with constants
static idx_t SljitSimdComparedColumnRunEnd(const ExecutionExpressionIR &conjunction, idx_t begin) {
	const auto column = SljitSimdComparedColumn(*conjunction.children[begin]);
	auto end = begin + 1;
	while (column != DConstants::INVALID_INDEX && end < conjunction.children.size() &&
	       SljitSimdComparedColumn(*conjunction.children[end]) == column) {
		end++;
	}
	return end;
}

// The peak of simultaneous vector temporaries (register pressure), by the emitters' allocation and free discipline: a
// subtree's result stays live until its parent has allocated its own destination and finished the op (so a binary node
// holds left result + right result + destination at once); constants are persistent, not temps. `live` is incremented
// by the net temp the node's result occupies. Over-estimates only when the free list could reuse a slot, which is safe.
static void SljitSimdSimulateValuePressure(const ExecutionExpressionIR &node, idx_t &live, idx_t &peak) {
	switch (node.kind) {
	case ExecutionExpressionIRKind::CONSTANT:
		return; // persistent broadcast register, not a temp
	case ExecutionExpressionIRKind::CAST: {
		SljitSimdColumnCast cast;
		if (TryGetSljitSimdColumnCast(node, cast) && cast.source_scale > cast.target_scale) {
			// two 64-bit loads, then their narrowing into the destination
			peak = MaxValue<idx_t>(peak, live + 3);
		}
		break;
	}
	case ExecutionExpressionIRKind::BINARY:
		SljitSimdSimulateValuePressure(*node.left, live, peak);
		SljitSimdSimulateValuePressure(*node.right, live, peak);
		// the destination is allocated while both operand results are still live
		peak = MaxValue<idx_t>(peak, live + 1);
		live -= node.left->kind != ExecutionExpressionIRKind::CONSTANT ? 1 : 0;
		live -= node.right->kind != ExecutionExpressionIRKind::CONSTANT ? 1 : 0;
		break;
	default:
		break;
	}
	live++;
	peak = MaxValue<idx_t>(peak, live);
}

static void SljitSimdSimulateRegPressure(const ExecutionExpressionIR &node, idx_t &live, idx_t &peak) {
	if (node.kind == ExecutionExpressionIRKind::CONJUNCTION) {
		SljitSimdSimulateRegPressure(*node.children[0], live, peak);
		if (node.children[0]->kind == ExecutionExpressionIRKind::CONSTANT) {
			live++; // TRUE as the first child is copied into a temp accumulator
			peak = MaxValue<idx_t>(peak, live);
		}
		for (idx_t begin = 0; begin < node.children.size(); begin++) {
			if (SljitSimdComparedColumnRunEnd(node, begin) > begin + 1) {
				peak++; // the column its comparisons share stays loaded
				break;
			}
		}
		for (idx_t child_idx = 1; child_idx < node.children.size(); child_idx++) {
			SljitSimdSimulateRegPressure(*node.children[child_idx], live, peak);
			if (node.children[child_idx]->kind != ExecutionExpressionIRKind::CONSTANT) {
				live--; // child mask freed after being AND/OR-ed into the accumulator
			}
		}
		return;
	}
	SljitSimdMaskLeaf leaf;
	if (!TryReadSljitSimdMaskLeaf(node, leaf)) {
		SljitSimdSimulateValuePressure(node, live, peak);
		return;
	}
	switch (leaf.kind) {
	case SljitSimdMaskLeafKind::STRING_MATCH:
		// the rows' two words, a constant's two masks and the match's own
		peak = MaxValue<idx_t>(peak, live + 5);
		live++;
		return;
	case SljitSimdMaskLeafKind::COMPARISON:
		SljitSimdSimulateValuePressure(*node.left, live, peak);
		SljitSimdSimulateValuePressure(*node.right, live, peak);
		live++; // the mask is allocated while both operand results are still live
		// a DOUBLE comparison ranks NaN through one mask per operand
		peak = MaxValue<idx_t>(peak, live + (leaf.floating ? 2 : 0));
		live -= node.left->kind != ExecutionExpressionIRKind::CONSTANT ? 1 : 0;
		live -= node.right->kind != ExecutionExpressionIRKind::CONSTANT ? 1 : 0;
		return;
	case SljitSimdMaskLeafKind::BOOLEAN_COLUMN:
		live++;
		// its mask is its bytes subtracted from zero into a second register
		peak = MaxValue<idx_t>(peak, live + 1);
		return;
	case SljitSimdMaskLeafKind::COLUMN_VALIDITY:
		live++;
		peak = MaxValue<idx_t>(peak, live);
		return;
	case SljitSimdMaskLeafKind::TRUE_CONSTANT:
		return; // the all-ones register, not a temp
	}
}

static idx_t SljitSimdMaxLiveTemps(const ExecutionExpressionIR &node) {
	idx_t live = 0;
	idx_t peak = 0;
	SljitSimdSimulateRegPressure(node, live, peak);
	return MaxValue<idx_t>(peak, 1);
}

//! The arithmetic operations of a packed value
static idx_t SljitSimdValueOperationCount(const ExecutionExpressionIR &node) {
	if (node.kind != ExecutionExpressionIRKind::BINARY) {
		return 0;
	}
	return 1 + SljitSimdValueOperationCount(*node.left) + SljitSimdValueOperationCount(*node.right);
}

//! The scalar operations a packed mask stands for
static idx_t SljitSimdScalarOperationCount(const ExecutionExpressionIR &node) {
	if (node.kind == ExecutionExpressionIRKind::CONJUNCTION) {
		idx_t result = node.children.empty() ? 0 : node.children.size() - 1;
		for (auto &child : node.children) {
			result += SljitSimdScalarOperationCount(*child);
		}
		return result;
	}
	SljitSimdMaskLeaf leaf;
	if (!TryReadSljitSimdMaskLeaf(node, leaf)) {
		return 0;
	}
	switch (leaf.kind) {
	case SljitSimdMaskLeafKind::STRING_MATCH:
		return leaf.match.constants.size();
	case SljitSimdMaskLeafKind::COMPARISON:
		return 1 + SljitSimdValueOperationCount(*node.left) + SljitSimdValueOperationCount(*node.right);
	case SljitSimdMaskLeafKind::COLUMN_VALIDITY:
		return 1;
	case SljitSimdMaskLeafKind::BOOLEAN_COLUMN:
	case SljitSimdMaskLeafKind::TRUE_CONSTANT:
		return 0;
	}
	return 0;
}

SljitTypedExpressionTreeSimdPlan TryPlanSljitTypedExpressionTreeSimd(const ExecutionExpressionIR &root,
                                                                     sljit_s32 unanchored_scale, bool string_headers,
                                                                     bool narrow_masks) {
	SljitTypedExpressionTreeSimdPlan plan;
	if (getenv("DUCKDB_JIT_NO_SIMD")) {
		return plan; // A/B measurement toggle: fall back to the scalar fast path
	}
	// The root must produce a mask: a test (SljitSimdMaskLeaf) or tests that AND and OR combine
	SljitSimdMaskFacts facts;
	if (!CheckSljitSimdEligibleMask(root, facts, string_headers)) {
		return plan;
	}
	// 64->32 mask narrowing (UZP1) is emitted as a raw ARM64 instruction
	const bool narrows = GetSljitTargetCapabilities().IsArm64();
	const bool mixed = facts.has_scale64 && (facts.has_scale32 || (narrow_masks && narrows));
	if (mixed && !narrows) {
		return plan;
	}
	// Register budget: persistent registers (constants + all-ones) plus peak live
	// temporaries plus one accumulator and the select loop's block folds must fit
	// the vector register file with margin. This uses true register pressure, not
	// node count. Mixed-width masks hold up to two extra half-masks while narrowing.
	// A child of an OR over rows with NULLs masks its columns' valid lanes in a register beside the others'.
	const bool masks_children = facts.has_or && !facts.source_refs.empty();
	auto max_live = SljitSimdMaxLiveTemps(root) + (mixed ? 2 : 0) + (masks_children ? 1 : 0);
	auto persistent = facts.distinct_constants.size() + (facts.needs_all_ones ? 1 : 0) + (facts.reads_validity ? 1 : 0);
	if (persistent + max_live + 1 + SLJIT_SIMD_UNIFORM_BLOCK_VECTOR_REGISTERS > 28) {
		return plan;
	}
	// Mixed and narrowed masks combine at the 32-bit width (4 lanes); pure trees keep their width, and BOOLEAN columns
	// alone take the width the caller's values need
	const auto loop_scale = mixed               ? sljit_s32(2)
	                        : facts.has_scale64 ? sljit_s32(3)
	                        : facts.has_scale32 ? sljit_s32(2)
	                                            : unanchored_scale;
	plan.supported = true;
	plan.mixed_width = mixed;
	plan.elem_scale = loop_scale;
	plan.lanes = loop_scale == 2 ? 4 : 2;
	plan.simd_type = SLJIT_SIMD_REG_128 | (loop_scale == 2 ? SLJIT_SIMD_ELEM_32 : SLJIT_SIMD_ELEM_64);
	plan.constant_count = facts.distinct_constants.size();
	plan.needs_all_ones = facts.needs_all_ones;
	plan.node_count = facts.node_count;
	plan.scalar_operation_count = SljitSimdScalarOperationCount(root);
	plan.root_is_conjunction = root.kind == ExecutionExpressionIRKind::CONJUNCTION;
	plan.has_or = facts.has_or;
	plan.max_live_temps = max_live;
	plan.reads_validity = facts.reads_validity;
	plan.source_refs = std::move(facts.source_refs);
	plan.rejecting_refs = SljitSimdRejectingColumns(root);
	plan.nullable_capable = plan.reads_validity || !plan.source_refs.empty();
	return plan;
}

bool SljitTypedExpressionTreeSimdHybridFilterProfitable(const SljitTypedExpressionTreeSimdPlan &plan) {
	if (!plan.supported) {
		return false;
	}
	// OR scalar-terminal hybrids are neutral-to-negative in matched production
	// measurements: their all-true group check does not recover enough work. Keep
	// OR available to fully packed terminals while rejecting it here.
	if (plan.has_or) {
		return false;
	}
	// Arithmetic comparisons need one operation beyond the final comparison to
	// amortize lane dispatch. Conjunctions need at least two comparisons, whose
	// branchless mask combine is useful packed work rather than dispatch overhead.
	return plan.scalar_operation_count >= (plan.root_is_conjunction ? 3 : 2);
}

unique_ptr<ExecutionExpressionIR> CopySljitConjunctionRange(const ExecutionExpressionIR &root, idx_t begin, idx_t end) {
	D_ASSERT(root.kind == ExecutionExpressionIRKind::CONJUNCTION);
	D_ASSERT(begin < end);
	D_ASSERT(end <= root.children.size());
	if (end - begin == 1) {
		return root.children[begin]->Copy();
	}
	auto result = root.Copy();
	result->left.reset();
	result->right.reset();
	result->else_node.reset();
	result->children.clear();
	result->children.reserve(end - begin);
	for (idx_t child_idx = begin; child_idx < end; child_idx++) {
		result->children.push_back(root.children[child_idx]->Copy());
	}
	return result;
}

SljitTypedExpressionTreePackedPrefixPlan
TryPlanSljitTypedExpressionTreePackedPrefix(const ExecutionExpressionIR &root) {
	SljitTypedExpressionTreePackedPrefixPlan result;
	if (root.kind != ExecutionExpressionIRKind::CONJUNCTION ||
	    root.conjunction_op != ExecutionExpressionConjunctionOp::AND || root.children.size() < 2) {
		return result;
	}
	idx_t prefix_count = 0;
	while (prefix_count < root.children.size() &&
	       TryPlanSljitTypedExpressionTreeSimd(*root.children[prefix_count]).supported) {
		prefix_count++;
	}
	if (prefix_count == 0 || prefix_count == root.children.size()) {
		return result;
	}
	auto packed_prefix = CopySljitConjunctionRange(root, 0, prefix_count);
	auto simd = TryPlanSljitTypedExpressionTreeSimd(*packed_prefix);
	if (!SljitTypedExpressionTreeSimdHybridFilterProfitable(simd)) {
		return result;
	}
	result.supported = true;
	result.packed_prefix = std::move(packed_prefix);
	result.simd = std::move(simd);
	result.residual_begin = prefix_count;
	return result;
}

// A pure integer value expression: references, casts of them, constants and add/sub/mul only.
// Excludes comparisons/conjunctions (which produce -1/0 masks, not values) so a
// SUM payload never accumulates a boolean mask.
static bool SljitSimdIsPureValueExpression(const ExecutionExpressionIR &node) {
	switch (node.kind) {
	case ExecutionExpressionIRKind::REFERENCE:
	case ExecutionExpressionIRKind::CONSTANT:
	case ExecutionExpressionIRKind::CAST:
		return true;
	case ExecutionExpressionIRKind::BINARY:
		if (!node.left || !node.right || SljitTypedExpressionTreeComparisonSupported(node.binary_op)) {
			return false;
		}
		return SljitSimdIsPureValueExpression(*node.left) && SljitSimdIsPureValueExpression(*node.right);
	default:
		return false;
	}
}

SljitTypedExpressionTreeSimdPlan TryPlanSljitTypedExpressionTreeSimdValue(const ExecutionExpressionIR &root,
                                                                          sljit_s32 want_scale) {
	SljitTypedExpressionTreeSimdPlan plan;
	if (!SljitSimdIsPureValueExpression(root)) {
		return plan;
	}
	sljit_s32 value_scale = want_scale;
	vector<int64_t> constants;
	idx_t node_count = 0;
	if (!CheckSljitSimdEligibleValue(root, value_scale, constants, node_count,
	                                 SljitTypedExpressionTreeIs(root, SljitTypedValueClass::DOUBLE))) {
		return plan;
	}
	if (value_scale != want_scale) {
		return plan; // payload width must match the predicate width
	}
	set<std::pair<int64_t, sljit_s32>> distinct_constants;
	for (auto value : constants) {
		distinct_constants.insert({value, want_scale});
	}
	plan.supported = true;
	plan.elem_scale = want_scale;
	plan.lanes = want_scale == 2 ? 4 : 2;
	plan.simd_type = SLJIT_SIMD_REG_128 | (want_scale == 2 ? SLJIT_SIMD_ELEM_32 : SLJIT_SIMD_ELEM_64);
	plan.constant_count = distinct_constants.size();
	plan.needs_all_ones = false; // a pure value has no comparisons
	plan.node_count = node_count;
	plan.max_live_temps = SljitSimdMaxLiveTemps(root);
	return plan;
}

namespace {

// Vector-register allocator: constants and the all-ones mask occupy fixed low
// registers (persistent for the whole loop); tree temporaries are drawn from a
// free list above them. `scale`/`simd_type` describe the LOOP width (the width
// masks are combined at); individual comparisons may evaluate at a different
// width and narrow (mixed mode).
struct SljitSimdEmitContext {
	//! the mark of the packed loop being emitted
	SljitLoopMark loop_mark;
	sljit_s32 simd_type;
	sljit_s32 scale;
	bool mixed = false;
	//! the loop's rows may hold NULLs, and the columns whose NULLs the masks around the one being emitted reject
	bool nullable = false;
	vector<idx_t> null_masked_columns;
	map<std::pair<int64_t, sljit_s32>, sljit_s32> constant_reg; // (value, element scale) -> vreg
	map<idx_t, sljit_s32> source_data_reg;                      // flat-loop source pointer hoists
	//! The column that adjacent comparisons of a conjunction read: its group's lanes stay in one register
	idx_t held_column = DConstants::INVALID_INDEX;
	sljit_s32 held_scale = 0;
	sljit_s32 held_reg = -1;
	sljit_s32 all_ones_reg = -1;
	// Lane bit positions {1,2,4,8} (or {1,2}) used to expand a group's validity bits
	// into a lane mask; only initialized when the loop runs on nullable data.
	sljit_s32 lane_bits_reg = -1;
	sljit_s32 next_temp = 0;
	vector<sljit_s32> free_temps;
};

struct SljitSimdValue {
	sljit_s32 reg;
	bool is_temp;
};

sljit_s32 SljitSimdTypeForScale(sljit_s32 scale) {
	return SLJIT_SIMD_REG_128 | (scale == 2 ? SLJIT_SIMD_ELEM_32 : SLJIT_SIMD_ELEM_64);
}

sljit_s32 AllocSimdTemp(SljitSimdEmitContext &ctx) {
	if (!ctx.free_temps.empty()) {
		auto reg = ctx.free_temps.back();
		ctx.free_temps.pop_back();
		return reg;
	}
	return ctx.next_temp++;
}

void FreeSimdValue(SljitSimdEmitContext &ctx, const SljitSimdValue &value) {
	if (value.is_temp) {
		ctx.free_temps.push_back(value.reg);
	}
}

void EmitSljitSimdOp2(struct sljit_compiler *compiler, sljit_s32 type, sljit_s32 dst_vreg, sljit_s32 src1_vreg,
                      sljit_s32 src2, sljit_sw src2w) {
	if (sljit_emit_simd_op2(compiler, type, dst_vreg, src1_vreg, src2, src2w) != SLJIT_SUCCESS) {
		throw InternalException("SLJIT backend rejected a SIMD binary operation admitted by the expression plan");
	}
}

void EmitSljitSimdNot(struct sljit_compiler *compiler, SljitSimdEmitContext &ctx, sljit_s32 reg) {
	// Bitwise complement via the shared all-ones register; width-agnostic.
	EmitSljitSimdOp2(compiler, ctx.simd_type | SLJIT_SIMD_OP2_XOR, SLJIT_VR(reg), SLJIT_VR(reg),
	                 SLJIT_VR(ctx.all_ones_reg), 0);
}

// UZP1 Vd.4S, Vn.4S, Vm.4S : take the even-indexed 32-bit elements of Vn then Vm.
// For two 2x64-bit masks (each lane all-ones/all-zeros) this packs the low words
// into one 4x32-bit mask covering rows 0..3 — the 64->32 mask narrowing step.
void EmitSljitSimdUzp1Narrow(struct sljit_compiler *compiler, sljit_s32 dst_vreg, sljit_s32 lo_vreg,
                             sljit_s32 hi_vreg) {
	auto dst = sljit_get_register_index(SLJIT_SIMD_REG_128, SLJIT_VR(dst_vreg));
	auto lo = sljit_get_register_index(SLJIT_SIMD_REG_128, SLJIT_VR(lo_vreg));
	auto hi = sljit_get_register_index(SLJIT_SIMD_REG_128, SLJIT_VR(hi_vreg));
	uint32_t instruction = 0x4e801800u | (UnsafeNumericCast<uint32_t>(hi) << 16) |
	                       (UnsafeNumericCast<uint32_t>(lo) << 5) | UnsafeNumericCast<uint32_t>(dst);
	sljit_emit_op_custom(compiler, &instruction, sizeof(instruction));
}

//! UZP1 (odd false) or UZP2 Vd.2D, Vn.2D, Vm.2D: the first or the second 64-bit lanes of Vn and Vm
static void EmitSljitSimdUnzipWords(struct sljit_compiler *compiler, sljit_s32 dst_vreg, sljit_s32 lo_vreg,
                                    sljit_s32 hi_vreg, bool odd) {
	auto dst = sljit_get_register_index(SLJIT_SIMD_REG_128, SLJIT_VR(dst_vreg));
	auto lo = sljit_get_register_index(SLJIT_SIMD_REG_128, SLJIT_VR(lo_vreg));
	auto hi = sljit_get_register_index(SLJIT_SIMD_REG_128, SLJIT_VR(hi_vreg));
	uint32_t instruction = (odd ? 0x4ec05800u : 0x4ec01800u) | (UnsafeNumericCast<uint32_t>(hi) << 16) |
	                       (UnsafeNumericCast<uint32_t>(lo) << 5) | UnsafeNumericCast<uint32_t>(dst);
	sljit_emit_op_custom(compiler, &instruction, sizeof(instruction));
}

//! REV32 Vd.16B, Vd.16B: reverses the bytes of each 32-bit element
static void EmitSljitSimdReverseWordBytes(struct sljit_compiler *compiler, sljit_s32 vreg) {
	auto reg = UnsafeNumericCast<uint32_t>(sljit_get_register_index(SLJIT_SIMD_REG_128, SLJIT_VR(vreg)));
	uint32_t instruction = 0x6e200800u | (reg << 5) | reg;
	sljit_emit_op_custom(compiler, &instruction, sizeof(instruction));
}

// Reduce an all-ones/all-zeros predicate mask to the signed sum of its lanes.
// 4x32 uses ADDV; 2x64 uses ADDP. A second UMOV transfers the scalar result to
// a GP register. The portable sljit_emit_simd_sign movemask needs several more
// instructions on ARM64 and is reserved for genuinely mixed masks.
void EmitSljitSimdMaskLaneSum(struct sljit_compiler *compiler, sljit_s32 dst_vreg, sljit_s32 src_vreg,
                              sljit_s32 elem_scale, sljit_s32 target_reg) {
	auto dst = sljit_get_register_index(SLJIT_SIMD_REG_128, SLJIT_VR(dst_vreg));
	auto src = sljit_get_register_index(SLJIT_SIMD_REG_128, SLJIT_VR(src_vreg));
	auto target = sljit_get_register_index(SLJIT_GP_REGISTER, target_reg);
	uint32_t reduce;
	uint32_t move;
	if (elem_scale == 2) {
		// ADDV Sd, Vn.4S; SMOV Xd, Vd.S[0]: the 32-bit lane sum must reach the 64-bit register sign-extended, or the
		// all-true sum -4 reads as 0xFFFFFFFC and never matches
		reduce = 0x4eb1b800u | (UnsafeNumericCast<uint32_t>(src) << 5) | UnsafeNumericCast<uint32_t>(dst);
		move = 0x4e042c00u | (UnsafeNumericCast<uint32_t>(dst) << 5) | UnsafeNumericCast<uint32_t>(target);
	} else {
		D_ASSERT(elem_scale == 3);
		reduce = 0x5ef1b800u | (UnsafeNumericCast<uint32_t>(src) << 5) | UnsafeNumericCast<uint32_t>(dst);
		move = 0x4e083c00u | (UnsafeNumericCast<uint32_t>(dst) << 5) | UnsafeNumericCast<uint32_t>(target);
	}
	sljit_emit_op_custom(compiler, &reduce, sizeof(reduce));
	sljit_emit_op_custom(compiler, &move, sizeof(move));
}

// Publish a packed boolean mask as one scalar classification value. On ARM64
// this is the signed lane sum (0 for all-false, -lanes for all-true); elsewhere
// it is the conventional lane bitset (0 for all-false, (1 << lanes) - 1 for
// all-true). The hybrid loop uses this contract once for final dispatch.
static sljit_sw EmitSljitSimdMaskClass(struct sljit_compiler *compiler, const SljitSimdEmitContext &ctx,
                                       const SljitTypedExpressionTreeSimdPlan &plan, sljit_s32 mask_reg,
                                       sljit_s32 mask_reduce_reg) {
	if (GetSljitTargetCapabilities().IsArm64()) {
		EmitSljitSimdMaskLaneSum(compiler, mask_reduce_reg, mask_reg, plan.elem_scale, SLJIT_R3);
		return NumericCast<sljit_sw>(-plan.lanes);
	}
	(void)mask_reduce_reg;
	sljit_emit_simd_sign(compiler, ctx.simd_type | SLJIT_SIMD_STORE | SLJIT_32, SLJIT_VR(mask_reg), SLJIT_R3, 0);
	const auto all_lanes_mask = NumericCast<sljit_sw>((sljit_uw(1) << plan.lanes) - 1);
	sljit_emit_op2(compiler, SLJIT_AND, SLJIT_R3, 0, SLJIT_R3, 0, SLJIT_IMM, all_lanes_mask);
	return all_lanes_mask;
}

// Evaluate a pure VALUE expression (references, constants, add/sub/mul) at the
// given element scale, reading rows starting at S1 + row_offset.
//! Loads rows S1 + row_offset onward of the column at ref_index: elements of `source_scale` bytes (log2), extended to
//! the lanes of `scale` when narrower
static SljitSimdValue EmitSljitSimdColumnLoad(struct sljit_compiler *compiler, idx_t ref_index,
                                              SljitSimdEmitContext &ctx, sljit_s32 source_scale, bool source_signed,
                                              sljit_s32 scale, sljit_sw row_offset) {
	if (ref_index == ctx.held_column && source_scale == scale && scale == ctx.held_scale && row_offset == 0) {
		return {ctx.held_reg, false};
	}
	auto reg = AllocSimdTemp(ctx);
	// Column base pointer = source_data_array[ref_index], unless the flat
	// selector hoisted its one or two hot sources into saved registers.
	auto hoisted = ctx.source_data_reg.find(ref_index);
	auto data_reg = SLJIT_R0;
	if (hoisted != ctx.source_data_reg.end()) {
		data_reg = hoisted->second;
	} else {
		sljit_emit_op1(compiler, SLJIT_MOV_P, data_reg, 0, SLJIT_MEM1(SLJIT_S5),
		               NumericCast<sljit_sw>(ref_index * sizeof(const_data_ptr_t)));
	}
	auto index_reg = SLJIT_S1;
	if (row_offset != 0) {
		sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R1, 0, SLJIT_S1, 0, SLJIT_IMM, row_offset);
		index_reg = SLJIT_R1;
	}
	if (source_scale == scale) {
		sljit_emit_simd_mov(compiler, SljitSimdTypeForScale(scale), SLJIT_VR(reg), SLJIT_MEM2(data_reg, index_reg),
		                    scale);
		return {reg, true};
	}
	D_ASSERT(source_scale < scale);
	// the lane group's source elements are 16 >> (scale - source_scale) bytes: one load of exactly them into the low
	// lane of a zeroed register (no read past the column, no wait on the register's last value), then the extension
	const auto group_scale = 4 - scale + source_scale;
	sljit_emit_simd_lane_mov(compiler,
	                         SLJIT_SIMD_LOAD | SLJIT_SIMD_REG_128 | (group_scale << 18) | SLJIT_SIMD_LANE_ZERO,
	                         SLJIT_VR(reg), 0, SLJIT_MEM2(data_reg, index_reg), source_scale);
	sljit_s32 type =
	    SLJIT_SIMD_REG_128 | (source_scale << 18) | (scale == 2 ? SLJIT_SIMD_EXTEND_32 : SLJIT_SIMD_EXTEND_64);
	if (source_signed) {
		type |= SLJIT_SIMD_EXTEND_SIGNED;
	}
	sljit_emit_simd_extend(compiler, type, SLJIT_VR(reg), SLJIT_VR(reg), 0);
	return {reg, true};
}

SljitSimdValue EmitSljitSimdValueExpr(struct sljit_compiler *compiler, const ExecutionExpressionIR &node,
                                      SljitSimdEmitContext &ctx, sljit_s32 scale, sljit_sw row_offset) {
	switch (node.kind) {
	case ExecutionExpressionIRKind::REFERENCE:
		return EmitSljitSimdColumnLoad(compiler, node.ref_index, ctx, scale, true, scale, row_offset);
	case ExecutionExpressionIRKind::CAST: {
		SljitSimdColumnCast cast;
		if (!TryGetSljitSimdColumnCast(node, cast) || cast.target_scale != scale) {
			throw InternalException("Unsupported SLJIT SIMD cast");
		}
		if (cast.source_scale <= scale) {
			return EmitSljitSimdColumnLoad(compiler, cast.ref_index, ctx, cast.source_scale, cast.source_signed, scale,
			                               row_offset);
		}
		// the values fit 32 bits: the low halves of two loads' 64-bit lanes are the rows' 32-bit values
		auto lo = EmitSljitSimdColumnLoad(compiler, cast.ref_index, ctx, 3, true, 3, row_offset);
		auto hi = EmitSljitSimdColumnLoad(compiler, cast.ref_index, ctx, 3, true, 3, row_offset + 2);
		auto dst = AllocSimdTemp(ctx);
		EmitSljitSimdUzp1Narrow(compiler, dst, lo.reg, hi.reg);
		FreeSimdValue(ctx, lo);
		FreeSimdValue(ctx, hi);
		return {dst, true};
	}
	case ExecutionExpressionIRKind::CONSTANT:
		return {ctx.constant_reg.at({SljitTypedExpressionTreeConstantValue(node), scale}), false};
	case ExecutionExpressionIRKind::BINARY: {
		auto left = EmitSljitSimdValueExpr(compiler, *node.left, ctx, scale, row_offset);
		auto right = EmitSljitSimdValueExpr(compiler, *node.right, ctx, scale, row_offset);
		auto dst = AllocSimdTemp(ctx);
		sljit_s32 op;
		if (SljitTypedExpressionTreeIs(node, SljitTypedValueClass::DOUBLE)) {
			if (!SljitSimdFloat64Operation(node.binary_op, op)) {
				throw InternalException("Unsupported SLJIT SIMD DOUBLE operator");
			}
			EmitSljitSimdOp2(compiler, SLJIT_SIMD_REG_128 | SLJIT_SIMD_ELEM_64 | SLJIT_SIMD_FLOAT | op, SLJIT_VR(dst),
			                 SLJIT_VR(left.reg), SLJIT_VR(right.reg), 0);
			FreeSimdValue(ctx, left);
			FreeSimdValue(ctx, right);
			return {dst, true};
		}
		switch (node.binary_op) {
		case ExecutionExpressionBinaryOp::ADD:
			op = SLJIT_SIMD_OP2_ADD;
			break;
		case ExecutionExpressionBinaryOp::SUBTRACT:
			op = SLJIT_SIMD_OP2_SUB;
			break;
		case ExecutionExpressionBinaryOp::MULTIPLY:
			op = SLJIT_SIMD_OP2_MUL;
			break;
		default:
			throw InternalException("Unsupported SLJIT SIMD arithmetic operator");
		}
		EmitSljitSimdOp2(compiler, SljitSimdTypeForScale(scale) | op, SLJIT_VR(dst), SLJIT_VR(left.reg),
		                 SLJIT_VR(right.reg), 0);
		FreeSimdValue(ctx, left);
		FreeSimdValue(ctx, right);
		return {dst, true};
	}
	default:
		throw InternalException("Unsupported SLJIT SIMD value node kind");
	}
}

// Emit one comparison at the given element scale / row offset, producing a mask
// of that width.
static constexpr sljit_s32 SLJIT_SIMD_DOUBLE_LANES = SLJIT_SIMD_REG_128 | SLJIT_SIMD_ELEM_64 | SLJIT_SIMD_FLOAT;

//! dst: x >= y per lane, false where a DOUBLE lane holds NaN; only ARM64 has the operation (CMGE, FCMGE)
static void EmitSljitSimdArmGreaterEqualMask(struct sljit_compiler *compiler, sljit_s32 scale, bool floating,
                                             sljit_s32 dst, sljit_s32 x, sljit_s32 y) {
	D_ASSERT(GetSljitTargetCapabilities().IsArm64() && (scale == 3 || (scale == 2 && !floating)));
	uint32_t instruction = floating ? 0x6e60e400u : scale == 3 ? 0x4ee03c00u : 0x4ea03c00u;
	instruction |= UnsafeNumericCast<uint32_t>(sljit_get_register_index(SLJIT_SIMD_REG_128, SLJIT_VR(y))) << 16;
	instruction |= UnsafeNumericCast<uint32_t>(sljit_get_register_index(SLJIT_SIMD_REG_128, SLJIT_VR(x))) << 5;
	instruction |= UnsafeNumericCast<uint32_t>(sljit_get_register_index(SLJIT_SIMD_REG_128, SLJIT_VR(dst)));
	sljit_emit_op_custom(compiler, &instruction, sizeof(instruction));
}

//! dst: x >= y for integer lanes
static void EmitSljitSimdGreaterEqualMask(struct sljit_compiler *compiler, SljitSimdEmitContext &ctx, sljit_s32 scale,
                                          sljit_s32 dst, sljit_s32 x, sljit_s32 y) {
	if (GetSljitTargetCapabilities().IsArm64()) {
		EmitSljitSimdArmGreaterEqualMask(compiler, scale, false, dst, x, y);
		return;
	}
	EmitSljitSimdOp2(compiler, SljitSimdTypeForScale(scale) | SLJIT_SIMD_OP2_CMPGT, SLJIT_VR(dst), SLJIT_VR(y),
	                 SLJIT_VR(x), 0);
	EmitSljitSimdNot(compiler, ctx, dst);
}

//! Whether a DOUBLE lane of the operand may hold NaN: any operand but a constant number
static bool SljitSimdDoubleMayBeNan(const ExecutionExpressionIR &operand) {
	return operand.kind != ExecutionExpressionIRKind::CONSTANT || operand.constant.IsNull() ||
	       Value::IsNan(operand.constant.GetValueUnsafe<double>());
}

//! dst: the lanes where x holds NaN, the one value an ordered comparison finds unequal to itself
static void EmitSljitSimdDoubleNanMask(struct sljit_compiler *compiler, SljitSimdEmitContext &ctx, sljit_s32 dst,
                                       sljit_s32 x) {
	EmitSljitSimdOp2(compiler, SLJIT_SIMD_DOUBLE_LANES | SLJIT_SIMD_OP2_CMPEQ, SLJIT_VR(dst), SLJIT_VR(x), SLJIT_VR(x),
	                 0);
	EmitSljitSimdNot(compiler, ctx, dst);
}

//! dst: x > y in DuckDB's order, which ranks a NaN above every other value: the ordered comparison, or x NaN and y not
static void EmitSljitSimdDoubleGreaterMask(struct sljit_compiler *compiler, SljitSimdEmitContext &ctx, sljit_s32 dst,
                                           sljit_s32 x, bool x_may_be_nan, sljit_s32 y, bool y_may_be_nan) {
	EmitSljitSimdOp2(compiler, SLJIT_SIMD_DOUBLE_LANES | SLJIT_SIMD_OP2_CMPGT, SLJIT_VR(dst), SLJIT_VR(x), SLJIT_VR(y),
	                 0);
	if (!x_may_be_nan) {
		return;
	}
	auto nan_x = AllocSimdTemp(ctx);
	EmitSljitSimdDoubleNanMask(compiler, ctx, nan_x, x);
	if (y_may_be_nan) {
		auto number_y = AllocSimdTemp(ctx);
		EmitSljitSimdOp2(compiler, SLJIT_SIMD_DOUBLE_LANES | SLJIT_SIMD_OP2_CMPEQ, SLJIT_VR(number_y), SLJIT_VR(y),
		                 SLJIT_VR(y), 0);
		EmitSljitSimdOp2(compiler, ctx.simd_type | SLJIT_SIMD_OP2_AND, SLJIT_VR(nan_x), SLJIT_VR(nan_x),
		                 SLJIT_VR(number_y), 0);
		FreeSimdValue(ctx, {number_y, true});
	}
	EmitSljitSimdOp2(compiler, ctx.simd_type | SLJIT_SIMD_OP2_OR, SLJIT_VR(dst), SLJIT_VR(dst), SLJIT_VR(nan_x), 0);
	FreeSimdValue(ctx, {nan_x, true});
}

//! dst: x >= y in DuckDB's order: the ordered comparison when x is a number, else not y > x
static void EmitSljitSimdDoubleGreaterEqualMask(struct sljit_compiler *compiler, SljitSimdEmitContext &ctx,
                                                sljit_s32 dst, sljit_s32 x, bool x_may_be_nan, sljit_s32 y,
                                                bool y_may_be_nan) {
	if (!x_may_be_nan && GetSljitTargetCapabilities().IsArm64()) {
		EmitSljitSimdArmGreaterEqualMask(compiler, 3, true, dst, x, y);
		return;
	}
	EmitSljitSimdDoubleGreaterMask(compiler, ctx, dst, y, y_may_be_nan, x, x_may_be_nan);
	EmitSljitSimdNot(compiler, ctx, dst);
}

//! dst: x = y in DuckDB's order, where every NaN equals every other: the ordered comparison, or both NaN
static void EmitSljitSimdDoubleEqualMask(struct sljit_compiler *compiler, SljitSimdEmitContext &ctx, sljit_s32 dst,
                                         sljit_s32 x, bool x_may_be_nan, sljit_s32 y, bool y_may_be_nan) {
	EmitSljitSimdOp2(compiler, SLJIT_SIMD_DOUBLE_LANES | SLJIT_SIMD_OP2_CMPEQ, SLJIT_VR(dst), SLJIT_VR(x), SLJIT_VR(y),
	                 0);
	if (!x_may_be_nan || !y_may_be_nan) {
		return;
	}
	auto nan_x = AllocSimdTemp(ctx);
	auto nan_y = AllocSimdTemp(ctx);
	EmitSljitSimdDoubleNanMask(compiler, ctx, nan_x, x);
	EmitSljitSimdDoubleNanMask(compiler, ctx, nan_y, y);
	EmitSljitSimdOp2(compiler, ctx.simd_type | SLJIT_SIMD_OP2_AND, SLJIT_VR(nan_x), SLJIT_VR(nan_x), SLJIT_VR(nan_y),
	                 0);
	EmitSljitSimdOp2(compiler, ctx.simd_type | SLJIT_SIMD_OP2_OR, SLJIT_VR(dst), SLJIT_VR(dst), SLJIT_VR(nan_x), 0);
	FreeSimdValue(ctx, {nan_y, true});
	FreeSimdValue(ctx, {nan_x, true});
}

//! A comparison of DOUBLE lanes in DuckDB's order, a total order: <> negates =
static void EmitSljitSimdDoubleComparison(struct sljit_compiler *compiler, const ExecutionExpressionIR &node,
                                          SljitSimdEmitContext &ctx, sljit_s32 dst, sljit_s32 left, sljit_s32 right) {
	const bool left_nan = SljitSimdDoubleMayBeNan(*node.left);
	const bool right_nan = SljitSimdDoubleMayBeNan(*node.right);
	switch (node.binary_op) {
	case ExecutionExpressionBinaryOp::COMPARE_GREATERTHAN:
		EmitSljitSimdDoubleGreaterMask(compiler, ctx, dst, left, left_nan, right, right_nan);
		return;
	case ExecutionExpressionBinaryOp::COMPARE_LESSTHAN:
		EmitSljitSimdDoubleGreaterMask(compiler, ctx, dst, right, right_nan, left, left_nan);
		return;
	case ExecutionExpressionBinaryOp::COMPARE_GREATERTHANOREQUALTO:
		EmitSljitSimdDoubleGreaterEqualMask(compiler, ctx, dst, left, left_nan, right, right_nan);
		return;
	case ExecutionExpressionBinaryOp::COMPARE_LESSTHANOREQUALTO:
		EmitSljitSimdDoubleGreaterEqualMask(compiler, ctx, dst, right, right_nan, left, left_nan);
		return;
	case ExecutionExpressionBinaryOp::COMPARE_EQUAL:
		EmitSljitSimdDoubleEqualMask(compiler, ctx, dst, left, left_nan, right, right_nan);
		return;
	case ExecutionExpressionBinaryOp::COMPARE_NOTEQUAL:
		EmitSljitSimdDoubleEqualMask(compiler, ctx, dst, left, left_nan, right, right_nan);
		EmitSljitSimdNot(compiler, ctx, dst);
		return;
	default:
		throw InternalException("Unsupported SLJIT SIMD DOUBLE comparison operator");
	}
}

SljitSimdValue EmitSljitSimdComparisonAt(struct sljit_compiler *compiler, const ExecutionExpressionIR &node,
                                         const SljitSimdMaskLeaf &leaf, SljitSimdEmitContext &ctx, sljit_s32 scale,
                                         sljit_sw row_offset) {
	auto left = EmitSljitSimdValueExpr(compiler, *node.left, ctx, scale, row_offset);
	auto right = EmitSljitSimdValueExpr(compiler, *node.right, ctx, scale, row_offset);
	auto dst = AllocSimdTemp(ctx);
	auto st = SljitSimdTypeForScale(scale);
	if (leaf.floating) {
		D_ASSERT(scale == 3);
		EmitSljitSimdDoubleComparison(compiler, node, ctx, dst, left.reg, right.reg);
		FreeSimdValue(ctx, left);
		FreeSimdValue(ctx, right);
		return {dst, true};
	}
	switch (node.binary_op) {
	case ExecutionExpressionBinaryOp::COMPARE_GREATERTHAN: // left > right
		EmitSljitSimdOp2(compiler, st | SLJIT_SIMD_OP2_CMPGT, SLJIT_VR(dst), SLJIT_VR(left.reg), SLJIT_VR(right.reg),
		                 0);
		break;
	case ExecutionExpressionBinaryOp::COMPARE_LESSTHAN: // left < right == right > left
		EmitSljitSimdOp2(compiler, st | SLJIT_SIMD_OP2_CMPGT, SLJIT_VR(dst), SLJIT_VR(right.reg), SLJIT_VR(left.reg),
		                 0);
		break;
	case ExecutionExpressionBinaryOp::COMPARE_GREATERTHANOREQUALTO:
		EmitSljitSimdGreaterEqualMask(compiler, ctx, scale, dst, left.reg, right.reg);
		break;
	case ExecutionExpressionBinaryOp::COMPARE_LESSTHANOREQUALTO:
		EmitSljitSimdGreaterEqualMask(compiler, ctx, scale, dst, right.reg, left.reg);
		break;
	case ExecutionExpressionBinaryOp::COMPARE_EQUAL:
		EmitSljitSimdOp2(compiler, st | SLJIT_SIMD_OP2_CMPEQ, SLJIT_VR(dst), SLJIT_VR(left.reg), SLJIT_VR(right.reg),
		                 0);
		break;
	case ExecutionExpressionBinaryOp::COMPARE_NOTEQUAL:
		EmitSljitSimdOp2(compiler, st | SLJIT_SIMD_OP2_CMPEQ, SLJIT_VR(dst), SLJIT_VR(left.reg), SLJIT_VR(right.reg),
		                 0);
		EmitSljitSimdNot(compiler, ctx, dst);
		break;
	default:
		throw InternalException("Unsupported SLJIT SIMD comparison operator");
	}
	FreeSimdValue(ctx, left);
	FreeSimdValue(ctx, right);
	return {dst, true};
}

SljitSimdValue EmitSljitSimdMask(struct sljit_compiler *compiler, const ExecutionExpressionIR &node,
                                 SljitSimdEmitContext &ctx);
static SljitSimdValue EmitSljitSimdValidityMask(struct sljit_compiler *compiler, SljitSimdEmitContext &ctx,
                                                const vector<idx_t> &source_refs, bool valid_rows);

//! The value in a register its owner may change: a persistent one (a constant's) copied to a temporary
static SljitSimdValue OwnSljitSimdValue(struct sljit_compiler *compiler, SljitSimdEmitContext &ctx,
                                        SljitSimdValue value) {
	if (value.is_temp) {
		return value;
	}
	auto reg = AllocSimdTemp(ctx);
	sljit_emit_simd_mov(compiler, ctx.simd_type, SLJIT_VR(reg), SLJIT_VR(value.reg), 0);
	return {reg, true};
}

//! The 64-bit masks of a string match at rows S1 + row_offset and the one after
static SljitSimdValue EmitSljitSimdStringMatchAt(struct sljit_compiler *compiler, const SljitStringMatch &match,
                                                 SljitSimdEmitContext &ctx, sljit_sw row_offset) {
	static constexpr sljit_s32 WORDS = SLJIT_SIMD_REG_128 | SLJIT_SIMD_ELEM_64;
	const auto row_size = NumericCast<sljit_sw>(sizeof(string_t));
	auto op2 = [&](sljit_s32 op, sljit_s32 dst, sljit_s32 left, sljit_s32 right) {
		EmitSljitSimdOp2(compiler, WORDS | op, SLJIT_VR(dst), SLJIT_VR(left), SLJIT_VR(right), 0);
	};
	auto hoisted = ctx.source_data_reg.find(match.source_index);
	auto data_reg = SLJIT_R0;
	if (hoisted != ctx.source_data_reg.end()) {
		data_reg = hoisted->second;
	} else {
		sljit_emit_op1(compiler, SLJIT_MOV_P, data_reg, 0, SLJIT_MEM1(SLJIT_S5),
		               NumericCast<sljit_sw>(match.source_index * sizeof(const_data_ptr_t)));
	}
	sljit_emit_op2_shift(compiler, SLJIT_ADD | SLJIT_SHL_IMM, SLJIT_R0, 0, data_reg, 0, SLJIT_S1, 0, 4);
	// each row's length and prefix in first, and for an equality its other inlined bytes in second
	const auto first = AllocSimdTemp(ctx);
	const auto second = AllocSimdTemp(ctx);
	const auto spare = AllocSimdTemp(ctx);
	const auto mask = AllocSimdTemp(ctx);
	sljit_emit_simd_mov(compiler, WORDS, SLJIT_VR(spare), SLJIT_MEM1(SLJIT_R0), row_offset * row_size);
	sljit_emit_simd_mov(compiler, WORDS, SLJIT_VR(second), SLJIT_MEM1(SLJIT_R0), (row_offset + 1) * row_size);
	EmitSljitSimdUnzipWords(compiler, first, spare, second, false);
	const bool equals = match.kind == SljitStringMatchKind::EQUALS;
	if (equals) {
		EmitSljitSimdUnzipWords(compiler, second, spare, second, true);
	} else if (match.kind == SljitStringMatchKind::COMPARE) {
		EmitSljitSimdReverseWordBytes(compiler, first);
	}
	for (idx_t constant_idx = 0; constant_idx < match.constants.size(); constant_idx++) {
		const auto words = SljitSimdStringMatchWords(match, match.constants[constant_idx]);
		const auto word = ctx.constant_reg.at({words[0], 3});
		const auto other_word = ctx.constant_reg.at({words[1], 3});
		const auto matches = constant_idx == 0 ? mask : AllocSimdTemp(ctx);
		if (equals) {
			op2(SLJIT_SIMD_OP2_CMPEQ, matches, first, word);
			op2(SLJIT_SIMD_OP2_CMPEQ, spare, second, other_word);
			op2(SLJIT_SIMD_OP2_AND, matches, matches, spare);
		} else if (match.kind == SljitStringMatchKind::STARTS_WITH) {
			op2(SLJIT_SIMD_OP2_AND, spare, first, other_word);
			op2(SLJIT_SIMD_OP2_CMPEQ, matches, spare, word);
		} else {
			op2(SLJIT_SIMD_OP2_XOR, spare, first, other_word);
			op2(SLJIT_SIMD_OP2_CMPGT, matches, word, spare);
		}
		if (constant_idx > 0) {
			op2(SLJIT_SIMD_OP2_OR, mask, mask, matches);
			FreeSimdValue(ctx, {matches, true});
		}
	}
	for (auto reg : {first, second, spare}) {
		FreeSimdValue(ctx, {reg, true});
	}
	return {mask, true};
}

//! A string match's mask at the loop's width: the masks of a 32-bit loop's two row halves narrowed into one
static SljitSimdValue EmitSljitSimdStringMatchMask(struct sljit_compiler *compiler, const SljitStringMatch &match,
                                                   SljitSimdEmitContext &ctx) {
	auto mask = EmitSljitSimdStringMatchAt(compiler, match, ctx, 0);
	if (ctx.scale == 2) {
		auto hi = EmitSljitSimdStringMatchAt(compiler, match, ctx, 2);
		EmitSljitSimdUzp1Narrow(compiler, mask.reg, mask.reg, hi.reg);
		FreeSimdValue(ctx, hi);
	}
	if (SljitSimdStringMatchComplements(match)) {
		EmitSljitSimdNot(compiler, ctx, mask.reg);
	}
	return mask;
}

// Emit a comparison as a LOOP-width mask. In mixed mode a 64-bit comparison is
// evaluated for both row halves and the two 2x64 masks are narrowed into one
// 4x32 mask; otherwise the comparison width equals the loop width.
SljitSimdValue EmitSljitSimdComparisonMask(struct sljit_compiler *compiler, const ExecutionExpressionIR &node,
                                           const SljitSimdMaskLeaf &leaf, SljitSimdEmitContext &ctx) {
	if (!ctx.mixed || leaf.scale == ctx.scale) {
		return EmitSljitSimdComparisonAt(compiler, node, leaf, ctx, ctx.scale, 0);
	}
	if (!GetSljitTargetCapabilities().IsArm64()) {
		throw InternalException("SLJIT SIMD mixed-width mask narrowing requires ARM64");
	}
	D_ASSERT(leaf.scale == 3 && ctx.scale == 2);
	auto lo = EmitSljitSimdComparisonAt(compiler, node, leaf, ctx, 3, 0);
	auto hi = EmitSljitSimdComparisonAt(compiler, node, leaf, ctx, 3, 2);
	auto dst = AllocSimdTemp(ctx);
	EmitSljitSimdUzp1Narrow(compiler, dst, lo.reg, hi.reg);
	FreeSimdValue(ctx, lo);
	FreeSimdValue(ctx, hi);
	return {dst, true};
}

static void EmitSljitSimdValidityAnd(struct sljit_compiler *compiler, SljitSimdEmitContext &ctx,
                                     const vector<idx_t> &source_refs, sljit_s32 mask_reg);

//! The mask of a conjunction's child. A NULL makes a test NULL, which a filter takes as FALSE: over rows with NULLs a
//! child of an OR ANDs the validity of the columns that reject it and that no mask around it covers
static SljitSimdValue EmitSljitSimdConjunctionChild(struct sljit_compiler *compiler, const ExecutionExpressionIR &node,
                                                    const ExecutionExpressionIR &child, SljitSimdEmitContext &ctx) {
	if (!ctx.nullable || node.conjunction_op != ExecutionExpressionConjunctionOp::OR) {
		return EmitSljitSimdMask(compiler, child, ctx);
	}
	const auto outer_columns = ctx.null_masked_columns;
	vector<idx_t> columns;
	for (auto column : SljitSimdRejectingColumns(child)) {
		if (std::find(outer_columns.begin(), outer_columns.end(), column) == outer_columns.end()) {
			columns.push_back(column);
			ctx.null_masked_columns.push_back(column);
		}
	}
	auto mask = EmitSljitSimdMask(compiler, child, ctx);
	ctx.null_masked_columns = outer_columns;
	if (!columns.empty()) {
		// only TRUE, which reads no column, is a register the loop shares
		D_ASSERT(mask.is_temp);
		EmitSljitSimdValidityAnd(compiler, ctx, columns, mask.reg);
	}
	return mask;
}

SljitSimdValue EmitSljitSimdConjunction(struct sljit_compiler *compiler, const ExecutionExpressionIR &node,
                                        SljitSimdEmitContext &ctx) {
	auto combine =
	    node.conjunction_op == ExecutionExpressionConjunctionOp::AND ? SLJIT_SIMD_OP2_AND : SLJIT_SIMD_OP2_OR;
	SljitSimdValue acc {-1, false};
	for (idx_t begin = 0; begin < node.children.size();) {
		const auto end = SljitSimdComparedColumnRunEnd(node, begin);
		const auto scale = end > begin + 1 ? SljitSimdSubtreeScale(*node.children[begin]) : 0;
		// a comparison at the loop's width reads its column once per group
		const bool hold = scale == ctx.scale;
		if (hold) {
			const auto column = SljitSimdComparedColumn(*node.children[begin]);
			ctx.held_reg = EmitSljitSimdColumnLoad(compiler, column, ctx, scale, true, scale, 0).reg;
			ctx.held_column = column;
			ctx.held_scale = scale;
		}
		for (; begin < end; begin++) {
			auto child = EmitSljitSimdConjunctionChild(compiler, node, *node.children[begin], ctx);
			if (acc.reg >= 0) {
				EmitSljitSimdOp2(compiler, ctx.simd_type | combine, SLJIT_VR(acc.reg), SLJIT_VR(acc.reg),
				                 SLJIT_VR(child.reg), 0);
				FreeSimdValue(ctx, child);
			} else if (child.is_temp) {
				acc = child;
			} else {
				// TRUE is the all-ones register, which outlives the conjunction: the masks combine in a copy
				acc = {AllocSimdTemp(ctx), true};
				sljit_emit_simd_mov(compiler, ctx.simd_type, SLJIT_VR(acc.reg), SLJIT_VR(child.reg), 0);
			}
		}
		if (hold) {
			FreeSimdValue(ctx, {ctx.held_reg, true});
			ctx.held_column = DConstants::INVALID_INDEX;
		}
	}
	return acc;
}

//! A BOOLEAN column's mask: its bytes, 0 or 1, extended to the loop's lanes and subtracted from zero
static SljitSimdValue EmitSljitSimdBooleanMask(struct sljit_compiler *compiler, const ExecutionExpressionIR &node,
                                               SljitSimdEmitContext &ctx) {
	auto value = EmitSljitSimdColumnLoad(compiler, node.ref_index, ctx, 0, false, ctx.scale, 0);
	auto mask = AllocSimdTemp(ctx);
	EmitSljitSimdOp2(compiler, ctx.simd_type | SLJIT_SIMD_OP2_SUB, SLJIT_VR(mask),
	                 SLJIT_VR(ctx.constant_reg.at({0, ctx.scale})), SLJIT_VR(value.reg), 0);
	FreeSimdValue(ctx, value);
	return {mask, true};
}

//! The mask of a test or of the tests a conjunction combines. A payload's packed value is emitted here too, as what
//! its lanes hold.
SljitSimdValue EmitSljitSimdMask(struct sljit_compiler *compiler, const ExecutionExpressionIR &node,
                                 SljitSimdEmitContext &ctx) {
	if (node.kind == ExecutionExpressionIRKind::CONJUNCTION) {
		return EmitSljitSimdConjunction(compiler, node, ctx);
	}
	SljitSimdMaskLeaf leaf;
	if (!TryReadSljitSimdMaskLeaf(node, leaf)) {
		return EmitSljitSimdValueExpr(compiler, node, ctx, ctx.scale, 0);
	}
	switch (leaf.kind) {
	case SljitSimdMaskLeafKind::STRING_MATCH:
		return EmitSljitSimdStringMatchMask(compiler, leaf.match, ctx);
	case SljitSimdMaskLeafKind::COMPARISON:
		return EmitSljitSimdComparisonMask(compiler, node, leaf, ctx);
	case SljitSimdMaskLeafKind::BOOLEAN_COLUMN:
		return EmitSljitSimdBooleanMask(compiler, node, ctx);
	case SljitSimdMaskLeafKind::COLUMN_VALIDITY: {
		auto mask = EmitSljitSimdValidityMask(compiler, ctx, {node.left->ref_index}, true);
		if (leaf.needs_all_ones) {
			EmitSljitSimdNot(compiler, ctx, mask.reg);
		}
		return mask;
	}
	case SljitSimdMaskLeafKind::TRUE_CONSTANT:
		D_ASSERT(ctx.all_ones_reg >= 0);
		return {ctx.all_ones_reg, false};
	}
	throw InternalException("Unsupported SLJIT SIMD mask test");
}

//! Loads each lane's bit in a group's validity bits, {1, 2, 4, 8} or {1, 2}, into ctx.lane_bits_reg
static void EmitSljitSimdLoadLaneBits(struct sljit_compiler *compiler, const SljitSimdEmitContext &ctx) {
	alignas(16) static constexpr uint32_t LANE_BITS32[4] = {1, 2, 4, 8};
	alignas(16) static constexpr uint64_t LANE_BITS64[2] = {1, 2};
	const auto table =
	    ctx.scale == 2 ? reinterpret_cast<sljit_sw>(LANE_BITS32) : reinterpret_cast<sljit_sw>(LANE_BITS64);
	sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_IMM, table);
	sljit_emit_simd_mov(compiler, ctx.simd_type, SLJIT_VR(ctx.lane_bits_reg), SLJIT_MEM1(SLJIT_R0), 0);
}

//! The registers a mask of the plan holds through its loop besides its constants: all ones, and the lane bits when it
//! reads a column's validity or the loop masks its sources' (nullable)
static void EmitSljitSimdMaskInvariants(struct sljit_compiler *compiler, const SljitTypedExpressionTreeSimdPlan &plan,
                                        bool nullable, SljitSimdEmitContext &ctx) {
	if (plan.needs_all_ones) {
		ctx.all_ones_reg = ctx.next_temp++;
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R0, 0, SLJIT_IMM, -1);
		sljit_emit_simd_replicate(compiler, ctx.simd_type, SLJIT_VR(ctx.all_ones_reg), SLJIT_R0, 0);
	}
	ctx.nullable = nullable;
	if (plan.reads_validity || nullable) {
		ctx.lane_bits_reg = ctx.next_temp++;
		EmitSljitSimdLoadLaneBits(compiler, ctx);
	}
}

// Packed loops run while a whole lane group remains. The entry guard skips the loop and the bottom-tested latch takes
// one branch per group, instead of a forward exit test plus a back jump on every group.
struct SljitSimdLaneLoop {
	struct sljit_label *body;
	struct sljit_jump *skip;
};

//! mark: the loop a batch with a whole lane group runs; none for a sample's groups
static SljitSimdLaneLoop EmitSljitSimdLaneLoopEntry(struct sljit_compiler *compiler, sljit_s32 lanes,
                                                    optional_ptr<const SljitLoopMark> mark) {
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R0, 0, SLJIT_S1, 0, SLJIT_IMM, lanes);
	auto skip = sljit_emit_cmp(compiler, SLJIT_GREATER, SLJIT_R0, 0, SLJIT_S2, 0);
	if (mark) {
		EmitSljitLoopMark(compiler, *mark);
	}
	return {EmitSljitLoopHeadLabel(compiler), skip};
}

// S1 already names the first row of the next group.
static void EmitSljitSimdLaneLoopLatch(struct sljit_compiler *compiler, const SljitSimdLaneLoop &loop,
                                       sljit_s32 lanes) {
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R0, 0, SLJIT_S1, 0, SLJIT_IMM, lanes);
	sljit_set_label(sljit_emit_cmp(compiler, SLJIT_LESS_EQUAL, SLJIT_R0, 0, SLJIT_S2, 0), loop.body);
	sljit_set_label(loop.skip, sljit_emit_label(compiler));
}

// Two lane groups per iteration accumulate into independent register sets: one accumulator chain would bound the
// loop at its latency instead of its throughput. At most one whole group is left for the guarded single group.
static void EmitSljitSimdPairedLaneLoop(struct sljit_compiler *compiler, sljit_s32 lanes, const SljitLoopMark &mark,
                                        const std::function<void(idx_t accumulator_set)> &emit_group) {
	auto emit_step = [&](idx_t accumulator_set) {
		emit_group(accumulator_set);
		sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_S1, 0, SLJIT_S1, 0, SLJIT_IMM, lanes);
	};
	auto pair_loop = EmitSljitSimdLaneLoopEntry(compiler, 2 * lanes, mark);
	emit_step(0);
	emit_step(1);
	EmitSljitSimdLaneLoopLatch(compiler, pair_loop, 2 * lanes);
	auto single_group = EmitSljitSimdLaneLoopEntry(compiler, lanes, mark);
	emit_step(0);
	sljit_set_label(single_group.skip, sljit_emit_label(compiler));
}

// Source data pointers the caller's fast loop already holds in saved registers serve the packed loop too.
static void UseSljitSimdSourceDataHoists(SljitSimdEmitContext &ctx,
                                         const vector<SljitTypedExpressionTreeLoopHoist> *hoists) {
	if (!hoists) {
		return;
	}
	for (auto &hoist : *hoists) {
		if (hoist.source_index != DConstants::INVALID_INDEX) {
			ctx.source_data_reg[hoist.source_index] = hoist.location.operand;
		}
	}
}

// Reload the loop-invariant vector registers (broadcast constants, all-ones, lane bits) into the registers they
// already own. Vector registers are caller-saved in every ABI SLJIT targets, so code that calls into C between two
// packed groups (a matching-row callback with a helper call) leaves them undefined.
static void EmitSljitSimdReloadLoopInvariants(struct sljit_compiler *compiler, const SljitSimdEmitContext &ctx) {
	for (auto &constant : ctx.constant_reg) {
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R0, 0, SLJIT_IMM, NumericCast<sljit_sw>(constant.first.first));
		sljit_emit_simd_replicate(compiler, SljitSimdTypeForScale(constant.first.second), SLJIT_VR(constant.second),
		                          SLJIT_R0, 0);
	}
	if (ctx.all_ones_reg >= 0) {
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R0, 0, SLJIT_IMM, -1);
		sljit_emit_simd_replicate(compiler, ctx.simd_type, SLJIT_VR(ctx.all_ones_reg), SLJIT_R0, 0);
	}
	if (ctx.lane_bits_reg >= 0) {
		EmitSljitSimdLoadLaneBits(compiler, ctx);
	}
}

// The lanes whose rows, S1..S1+lanes-1, hold no NULL in any of the sources: combine the per-source validity bits (a
// NULL validity pointer means all-valid) and expand them to lanes (broadcast, AND lane bits, CMPEQ lane bits). No
// branch on the group's validity: which groups hold a NULL is hard to predict. Clobbers R0-R3. The register that holds
// the sources' validity array holds something else in a loop over rows without NULLs: with valid_rows the array is
// read from the kernel's input
static SljitSimdValue EmitSljitSimdValidityMask(struct sljit_compiler *compiler, SljitSimdEmitContext &ctx,
                                                const vector<idx_t> &source_refs, bool valid_rows) {
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R2, 0, SLJIT_IMM, -1);
	for (auto source_index : source_refs) {
		if (valid_rows) {
			sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
			               offsetof(SljitNativeVectorInput, source_validity_array));
			sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_R0),
			               NumericCast<sljit_sw>(source_index * sizeof(const validity_t *)));
		} else {
			EmitLoadSljitNativeSourceValidity(compiler, source_index, SLJIT_R0);
		}
		auto source_all_valid = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0);
		// R3 = validity_word[S1 >> 6] >> (S1 & 63); the group's bits stay inside one
		// word because the loop advances S1 by `lanes`, which divides 64.
		sljit_emit_op2(compiler, SLJIT_LSHR, SLJIT_R1, 0, SLJIT_S1, 0, SLJIT_IMM, 6);
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R3, 0, SLJIT_MEM2(SLJIT_R0, SLJIT_R1), 3);
		sljit_emit_op2(compiler, SLJIT_MLSHR, SLJIT_R3, 0, SLJIT_R3, 0, SLJIT_S1, 0);
		sljit_emit_op2(compiler, SLJIT_AND, SLJIT_R2, 0, SLJIT_R2, 0, SLJIT_R3, 0);
		sljit_set_label(source_all_valid, sljit_emit_label(compiler));
	}
	auto valid_lanes = AllocSimdTemp(ctx);
	sljit_emit_simd_replicate(compiler, ctx.simd_type, SLJIT_VR(valid_lanes), SLJIT_R2, 0);
	EmitSljitSimdOp2(compiler, ctx.simd_type | SLJIT_SIMD_OP2_AND, SLJIT_VR(valid_lanes), SLJIT_VR(valid_lanes),
	                 SLJIT_VR(ctx.lane_bits_reg), 0);
	EmitSljitSimdOp2(compiler, ctx.simd_type | SLJIT_SIMD_OP2_CMPEQ, SLJIT_VR(valid_lanes), SLJIT_VR(valid_lanes),
	                 SLJIT_VR(ctx.lane_bits_reg), 0);
	return {valid_lanes, true};
}

//! ANDs the sources' validity into a mask
static void EmitSljitSimdValidityAnd(struct sljit_compiler *compiler, SljitSimdEmitContext &ctx,
                                     const vector<idx_t> &source_refs, sljit_s32 mask_reg) {
	if (source_refs.empty()) {
		return;
	}
	const auto valid_lanes = EmitSljitSimdValidityMask(compiler, ctx, source_refs, false);
	EmitSljitSimdOp2(compiler, ctx.simd_type | SLJIT_SIMD_OP2_AND, SLJIT_VR(mask_reg), SLJIT_VR(mask_reg),
	                 SLJIT_VR(valid_lanes.reg), 0);
	FreeSimdValue(ctx, valid_lanes);
}

//! Broadcasts a constant to every lane of a persistent register, once
static void EmitSljitSimdBroadcastConstant(struct sljit_compiler *compiler, int64_t value, SljitSimdEmitContext &ctx,
                                           sljit_s32 scale) {
	if (ctx.constant_reg.find({value, scale}) != ctx.constant_reg.end()) {
		return;
	}
	auto reg = ctx.next_temp++;
	ctx.constant_reg[{value, scale}] = reg;
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R0, 0, SLJIT_IMM, NumericCast<sljit_sw>(value));
	sljit_emit_simd_replicate(compiler, SljitSimdTypeForScale(scale), SLJIT_VR(reg), SLJIT_R0, 0);
}

// Broadcast the distinct constants of a VALUE subtree at the given element scale.
void EmitSljitSimdBroadcastValueConstants(struct sljit_compiler *compiler, const ExecutionExpressionIR &node,
                                          SljitSimdEmitContext &ctx, sljit_s32 scale) {
	switch (node.kind) {
	case ExecutionExpressionIRKind::CONSTANT:
		EmitSljitSimdBroadcastConstant(compiler, SljitTypedExpressionTreeConstantValue(node), ctx, scale);
		return;
	case ExecutionExpressionIRKind::BINARY:
		if (node.left) {
			EmitSljitSimdBroadcastValueConstants(compiler, *node.left, ctx, scale);
		}
		if (node.right) {
			EmitSljitSimdBroadcastValueConstants(compiler, *node.right, ctx, scale);
		}
		return;
	default:
		return;
	}
}

// Broadcast every distinct (value, width) constant of a MASK tree into a
// persistent vector register before the loop starts. Each test's constants
// broadcast at that test's width.
void EmitSljitSimdBroadcastConstants(struct sljit_compiler *compiler, const ExecutionExpressionIR &node,
                                     SljitSimdEmitContext &ctx) {
	if (node.kind == ExecutionExpressionIRKind::CONJUNCTION) {
		for (auto &child : node.children) {
			EmitSljitSimdBroadcastConstants(compiler, *child, ctx);
		}
		return;
	}
	SljitSimdMaskLeaf leaf;
	if (!TryReadSljitSimdMaskLeaf(node, leaf)) {
		throw InternalException("Unsupported SLJIT SIMD mask test");
	}
	for (auto constant : leaf.constants) {
		EmitSljitSimdBroadcastConstant(compiler, constant, ctx, leaf.scale != 0 ? leaf.scale : ctx.scale);
	}
}

} // namespace

const SljitSimdCompactTables &GetSljitSimdCompactTables() {
	static const SljitSimdCompactTables tables = [] {
		SljitSimdCompactTables result {};
		for (uint32_t mask = 0; mask < 16; mask++) {
			uint32_t count = 0;
			for (uint32_t lane = 0; lane < 4; lane++) {
				if (mask & (1u << lane)) {
					result.offsets[mask][count++] = lane;
				}
			}
			result.counts[mask] = NumericCast<uint8_t>(count);
		}
		return result;
	}();
	return tables;
}

//! The rows of the lane group at S1 that its mask bitset in R3 keeps, stored at selection[count], without a branch that
//! depends on the rows: a table indexed by the mask gives the passing lanes' offsets, packed first, to which the
//! group's first row adds. The store writes a whole group, of which the rows past the passing ones are overwritten by
//! the next group or lie past the count; a group of two stores two rows, so the store stays within the group's rows.
//! `tables` holds GetSljitSimdCompactTables(). Overwrites R0 and the vector registers offsets_reg and rows_reg
static void EmitSljitSimdStoreKeptRows(struct sljit_compiler *compiler, sljit_s32 lanes, sljit_s32 selection,
                                       sljit_s32 count, SljitOperand tables, sljit_s32 offsets_reg,
                                       sljit_s32 rows_reg) {
	constexpr auto row_type = SLJIT_SIMD_REG_128 | SLJIT_SIMD_ELEM_32;
	const auto store_type = (lanes == 4 ? SLJIT_SIMD_REG_128 : SLJIT_SIMD_REG_64) | SLJIT_SIMD_ELEM_32;
	sljit_emit_op2(compiler, SLJIT_SHL, SLJIT_R0, 0, SLJIT_R3, 0, SLJIT_IMM, 4);
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R0, 0, SLJIT_R0, 0, tables.operand, tables.operand_w);
	sljit_emit_simd_mov(compiler, row_type, SLJIT_VR(offsets_reg), SLJIT_MEM1(SLJIT_R0),
	                    NumericCast<sljit_sw>(offsetof(SljitSimdCompactTables, offsets)));
	sljit_emit_simd_replicate(compiler, row_type, SLJIT_VR(rows_reg), SLJIT_S1, 0);
	sljit_emit_simd_op2(compiler, row_type | SLJIT_SIMD_OP2_ADD, SLJIT_VR(offsets_reg), SLJIT_VR(offsets_reg),
	                    SLJIT_VR(rows_reg), 0);
	sljit_emit_simd_mov(compiler, store_type | SLJIT_SIMD_STORE, SLJIT_VR(offsets_reg), SLJIT_MEM2(selection, count),
	                    2);
}

//! Adds the lanes the mask bitset in R3 keeps to count. Overwrites R0
static void EmitSljitSimdAddKeptLanes(struct sljit_compiler *compiler, sljit_s32 count, SljitOperand tables) {
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R0, 0, SLJIT_R3, 0, tables.operand, tables.operand_w);
	sljit_emit_op1(compiler, SLJIT_MOV_U8, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_R0),
	               NumericCast<sljit_sw>(offsetof(SljitSimdCompactTables, counts)));
	sljit_emit_op2(compiler, SLJIT_ADD, count, 0, count, 0, SLJIT_R0, 0);
}

//! The select loop's compaction of the group at S1: the kept rows go to the selection S4 at the cursor S3, or are only
//! counted without a selection. R4 holds the compaction tables
static void EmitSljitSelectKeptLanes(struct sljit_compiler *compiler, sljit_s32 lanes, sljit_s32 offsets_reg,
                                     sljit_s32 rows_reg) {
	const auto tables = SljitOperand::Register(SLJIT_R4);
	auto no_true_sel = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_S4, 0, SLJIT_IMM, 0);
	EmitSljitSimdStoreKeptRows(compiler, lanes, SLJIT_S4, SLJIT_S3, tables, offsets_reg, rows_reg);
	sljit_set_label(no_true_sel, sljit_emit_label(compiler));
	EmitSljitSimdAddKeptLanes(compiler, SLJIT_S3, tables);
}

// Materialize the deferred identity prefix [0, S1) when a packed filter sees
// its first false lane. S3 == S1 means every preceding row passed. A completely
// all-true selection stays implicit and is represented by selected_count.
static void EmitSljitSimdEnsureIdentityPrefixMaterialized(struct sljit_compiler *compiler) {
	auto already_materialized = sljit_emit_cmp(compiler, SLJIT_NOT_EQUAL, SLJIT_S3, 0, SLJIT_S1, 0);
	auto no_true_sel = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_S4, 0, SLJIT_IMM, 0);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R0, 0, SLJIT_IMM, 0);
	auto backfill_loop = sljit_emit_label(compiler);
	auto backfill_done = sljit_emit_cmp(compiler, SLJIT_GREATER_EQUAL, SLJIT_R0, 0, SLJIT_S1, 0);
	sljit_emit_op1(compiler, SLJIT_MOV_U32, SLJIT_MEM2(SLJIT_S4, SLJIT_R0), 2, SLJIT_R0, 0);
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R0, 0, SLJIT_R0, 0, SLJIT_IMM, 1);
	auto backfill_repeat = sljit_emit_jump(compiler, SLJIT_JUMP);
	sljit_set_label(backfill_repeat, backfill_loop);
	auto materialized = sljit_emit_label(compiler);
	sljit_set_label(already_materialized, materialized);
	sljit_set_label(no_true_sel, materialized);
	sljit_set_label(backfill_done, materialized);
}

//! Appends the rows S1, S1 + 1, ... S1 + rows - 1 at the selection cursor S3 (when there is a selection)
static void EmitSljitAppendRowRange(struct sljit_compiler *compiler, sljit_s32 rows) {
	auto no_true_sel = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_S4, 0, SLJIT_IMM, 0);
	sljit_emit_op2(compiler, SLJIT_SHL, SLJIT_R2, 0, SLJIT_S3, 0, SLJIT_IMM, 2);
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R2, 0, SLJIT_S4, 0, SLJIT_R2, 0);
	for (sljit_s32 row = 0; row < rows; row++) {
		if (row == 0) {
			sljit_emit_op1(compiler, SLJIT_MOV_U32, SLJIT_MEM1(SLJIT_R2), 0, SLJIT_S1, 0);
		} else {
			sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R1, 0, SLJIT_S1, 0, SLJIT_IMM, row);
			sljit_emit_op1(compiler, SLJIT_MOV_U32, SLJIT_MEM1(SLJIT_R2), row * sizeof(sel_t), SLJIT_R1, 0);
		}
	}
	sljit_set_label(no_true_sel, sljit_emit_label(compiler));
}

//! Blocks of SLJIT_SIMD_UNIFORM_BLOCK_GROUPS lane groups, while a whole block remains: a block whose groups keep no
//! lane, or every lane, takes one branch for all its rows (outcomes that come in runs, like a range over clustered
//! values, pass and fail whole blocks), and a block whose groups disagree compacts each group without a branch. Leaves
//! S1 at the first row no block took
template <class EMIT_MASK, class EMIT_MASK_BITS>
static void EmitSljitSimdUniformBlocks(struct sljit_compiler *compiler, const SljitTypedExpressionTreeSimdPlan &plan,
                                       SljitSimdEmitContext &ctx, sljit_s32 mask_reduce_reg, sljit_s32 any_reg,
                                       sljit_s32 all_reg, EMIT_MASK &emit_mask, EMIT_MASK_BITS &emit_mask_bits) {
	const sljit_s32 block_rows = SLJIT_SIMD_UNIFORM_BLOCK_GROUPS * plan.lanes;
	auto block_loop = EmitSljitSimdLaneLoopEntry(compiler, block_rows, ctx.loop_mark);
	for (sljit_s32 group = 0; group < SLJIT_SIMD_UNIFORM_BLOCK_GROUPS; group++) {
		auto mask = emit_mask();
		EmitSljitSimdOp2(compiler, ctx.simd_type | SLJIT_SIMD_OP2_OR, SLJIT_VR(any_reg),
		                 SLJIT_VR(group == 0 ? mask.reg : any_reg), SLJIT_VR(mask.reg), 0);
		EmitSljitSimdOp2(compiler, ctx.simd_type | SLJIT_SIMD_OP2_AND, SLJIT_VR(all_reg),
		                 SLJIT_VR(group == 0 ? mask.reg : all_reg), SLJIT_VR(mask.reg), 0);
		FreeSimdValue(ctx, mask);
		sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_S1, 0, SLJIT_S1, 0, SLJIT_IMM, plan.lanes);
	}
	sljit_emit_op2(compiler, SLJIT_SUB, SLJIT_S1, 0, SLJIT_S1, 0, SLJIT_IMM, block_rows);
	EmitSljitSimdMaskClass(compiler, ctx, plan, any_reg, mask_reduce_reg);
	auto no_lane_kept = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R3, 0, SLJIT_IMM, 0);
	const auto all_lanes = EmitSljitSimdMaskClass(compiler, ctx, plan, all_reg, mask_reduce_reg);
	auto every_lane_kept = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R3, 0, SLJIT_IMM, all_lanes);

	// groups that disagree: the deferred identity prefix becomes real before the first compacted lane
	EmitSljitSimdEnsureIdentityPrefixMaterialized(compiler);
	for (sljit_s32 group = 0; group < SLJIT_SIMD_UNIFORM_BLOCK_GROUPS; group++) {
		emit_mask_bits();
		EmitSljitSelectKeptLanes(compiler, plan.lanes, any_reg, all_reg);
		sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_S1, 0, SLJIT_S1, 0, SLJIT_IMM, plan.lanes);
	}
	auto mixed_done = sljit_emit_jump(compiler, SLJIT_JUMP);

	// every row kept: appended, or still counted alone while every row so far passed
	sljit_set_label(every_lane_kept, sljit_emit_label(compiler));
	auto defer_kept = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_S3, 0, SLJIT_S1, 0);
	EmitSljitAppendRowRange(compiler, block_rows);
	sljit_set_label(defer_kept, sljit_emit_label(compiler));
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_S3, 0, SLJIT_S3, 0, SLJIT_IMM, block_rows);
	auto kept_done = sljit_emit_jump(compiler, SLJIT_JUMP);

	// no row kept: the first such block makes the deferred identity prefix real
	sljit_set_label(no_lane_kept, sljit_emit_label(compiler));
	EmitSljitSimdEnsureIdentityPrefixMaterialized(compiler);
	sljit_set_label(kept_done, sljit_emit_label(compiler));
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_S1, 0, SLJIT_S1, 0, SLJIT_IMM, block_rows);
	sljit_set_label(mixed_done, sljit_emit_label(compiler));
	EmitSljitSimdLaneLoopLatch(compiler, block_loop, block_rows);
}

idx_t SljitTypedExpressionTreeSimdMaskRegisterCount(const SljitTypedExpressionTreeSimdPlan &plan) {
	return plan.constant_count + (plan.needs_all_ones ? 1 : 0) + (plan.reads_validity ? 1 : 0) + plan.max_live_temps;
}

void EmitSljitTypedExpressionTreeSimdBooleanLoop(struct sljit_compiler *compiler, const ExecutionExpressionIR &root,
                                                 const SljitTypedExpressionTreeSimdPlan &plan) {
	SljitSimdEmitContext ctx;
	ctx.loop_mark = {SljitLoopKernel::VECTOR, SljitPackedLoopVersion(SljitPackedLoop::VECTOR, false)};
	ctx.simd_type = plan.simd_type;
	ctx.scale = plan.elem_scale;
	ctx.mixed = plan.mixed_width;
	EmitSljitSimdBroadcastConstants(compiler, root, ctx);
	EmitSljitSimdMaskInvariants(compiler, plan, false, ctx);
	// The lane sign bits b0..b3 spread to one 0/1 byte per row: the multiplier's shifted copies of the 4-bit (or
	// 2-bit) value land 7 bits apart, so they never carry into each other, and the AND keeps bit 8 * lane of each
	const bool four_lanes = plan.lanes == 4;
	const sljit_sw spread = four_lanes ? 0x204081 : 0x81;
	const sljit_sw lane_bytes = four_lanes ? 0x01010101 : 0x0101;
	auto loop = EmitSljitSimdLaneLoopEntry(compiler, plan.lanes, ctx.loop_mark);
	auto mask = EmitSljitSimdMask(compiler, root, ctx);
	sljit_emit_simd_sign(compiler, ctx.simd_type | SLJIT_SIMD_STORE | SLJIT_32, SLJIT_VR(mask.reg), SLJIT_R3, 0);
	FreeSimdValue(ctx, mask);
	sljit_emit_op2(compiler, SLJIT_MUL, SLJIT_R3, 0, SLJIT_R3, 0, SLJIT_IMM, spread);
	sljit_emit_op2(compiler, SLJIT_AND, SLJIT_R3, 0, SLJIT_R3, 0, SLJIT_IMM, lane_bytes);
	sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R2, 0, SLJIT_MEM1(SLJIT_S0),
	               offsetof(SljitNativeVectorInput, result_data));
	sljit_emit_op1(compiler, four_lanes ? SLJIT_MOV32 : SLJIT_MOV_U16, SLJIT_MEM2(SLJIT_R2, SLJIT_S1), 0, SLJIT_R3, 0);
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_S1, 0, SLJIT_S1, 0, SLJIT_IMM, plan.lanes);
	EmitSljitSimdLaneLoopLatch(compiler, loop, plan.lanes);
}

void EmitSljitTypedExpressionTreeSimdValueLoop(struct sljit_compiler *compiler, const ExecutionExpressionIR &root,
                                               const SljitTypedExpressionTreeSimdPlan &plan) {
	SljitSimdEmitContext ctx;
	ctx.loop_mark = {SljitLoopKernel::VECTOR, SljitPackedLoopVersion(SljitPackedLoop::VECTOR, false)};
	ctx.simd_type = plan.simd_type;
	ctx.scale = plan.elem_scale;
	EmitSljitSimdBroadcastValueConstants(compiler, root, ctx, plan.elem_scale);
	sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R2, 0, SLJIT_MEM1(SLJIT_S0),
	               offsetof(SljitNativeVectorInput, result_data));
	auto loop = EmitSljitSimdLaneLoopEntry(compiler, plan.lanes, ctx.loop_mark);
	auto value = EmitSljitSimdValueExpr(compiler, root, ctx, plan.elem_scale, 0);
	sljit_emit_simd_mov(compiler, plan.simd_type | SLJIT_SIMD_STORE, SLJIT_VR(value.reg),
	                    SLJIT_MEM2(SLJIT_R2, SLJIT_S1), plan.elem_scale);
	FreeSimdValue(ctx, value);
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_S1, 0, SLJIT_S1, 0, SLJIT_IMM, plan.lanes);
	EmitSljitSimdLaneLoopLatch(compiler, loop, plan.lanes);
}

void EmitSljitTypedExpressionTreeSimdProjectionLoop(struct sljit_compiler *compiler,
                                                    const vector<SljitTypedExpressionTreeSimdProjection> &values,
                                                    sljit_s32 rows,
                                                    const vector<SljitTypedExpressionTreeLoopHoist> *hoists) {
	D_ASSERT(!values.empty());
	SljitSimdEmitContext ctx;
	ctx.loop_mark = {SljitLoopKernel::VECTOR, SljitPackedLoopVersion(SljitPackedLoop::VECTOR, false)};
	ctx.simd_type = SljitSimdTypeForScale(values[0].scale);
	ctx.scale = values[0].scale;
	if (hoists) {
		for (auto &hoist : *hoists) {
			if (hoist.source_index != DConstants::INVALID_INDEX && hoist.location.operand_w == 0 &&
			    !(hoist.location.operand & SLJIT_MEM)) {
				ctx.source_data_reg[hoist.source_index] = hoist.location.operand;
			}
		}
	}
	for (auto &value : values) {
		EmitSljitSimdBroadcastValueConstants(compiler, *value.root, ctx, value.scale);
	}
	auto loop = EmitSljitSimdLaneLoopEntry(compiler, rows, ctx.loop_mark);
	for (auto &value : values) {
		const sljit_s32 lanes = value.scale == 2 ? 4 : 2;
		auto base = value.result_operand;
		if (base & SLJIT_MEM) {
			sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R2, 0, base, value.result_operand_w);
			base = SLJIT_R2;
		}
		for (sljit_s32 row_offset = 0; row_offset < rows; row_offset += lanes) {
			auto packed = EmitSljitSimdValueExpr(compiler, *value.root, ctx, value.scale, row_offset);
			if (row_offset == 0) {
				sljit_emit_simd_mov(compiler, SljitSimdTypeForScale(value.scale) | SLJIT_SIMD_STORE,
				                    SLJIT_VR(packed.reg), SLJIT_MEM2(base, SLJIT_S1), value.scale);
			} else {
				sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R1, 0, SLJIT_S1, 0, SLJIT_IMM, row_offset);
				sljit_emit_simd_mov(compiler, SljitSimdTypeForScale(value.scale) | SLJIT_SIMD_STORE,
				                    SLJIT_VR(packed.reg), SLJIT_MEM2(base, SLJIT_R1), value.scale);
			}
			FreeSimdValue(ctx, packed);
		}
	}
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_S1, 0, SLJIT_S1, 0, SLJIT_IMM, rows);
	EmitSljitSimdLaneLoopLatch(compiler, loop, rows);
}

void EmitSljitTypedExpressionTreeSimdSelectLoop(struct sljit_compiler *compiler, SljitLoopKernel kernel,
                                                const ExecutionExpressionIR &root,
                                                const SljitTypedExpressionTreeSimdPlan &plan,
                                                const vector<idx_t> *validity_refs) {
	SljitSimdEmitContext ctx;
	ctx.loop_mark = {kernel, SljitPackedLoopVersion(SljitPackedLoop::SELECT, validity_refs != nullptr)};
	ctx.simd_type = plan.simd_type;
	ctx.scale = plan.elem_scale;
	ctx.mixed = plan.mixed_width;

	EmitSljitSimdBroadcastConstants(compiler, root, ctx);
	EmitSljitSimdMaskInvariants(compiler, plan, validity_refs != nullptr, ctx);
	if (validity_refs) {
		ctx.null_masked_columns = *validity_refs;
	}
	// Persistent reduction destination; predicate temporaries start after it.
	const auto mask_reduce_reg = GetSljitTargetCapabilities().IsArm64() ? ctx.next_temp++ : 0;
	// a block's masks folded: some lane kept (OR) and every lane kept (AND). A group's compaction, which needs neither,
	// takes both
	const auto block_any_reg = ctx.next_temp++;
	const auto block_all_reg = ctx.next_temp++;

	// Flat packed selection does not use the generic-loop logical-index register
	// (S3) or the source-selection-array register (S4). Keep the append cursor in
	// those saved registers for the whole packed loop. Reloading selected_count
	// and true_sel through native_input for every true lane made result compaction
	// more expensive than the comparison itself for common column-vs-column
	// filters.
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_S3, 0, SLJIT_MEM1(SLJIT_S0),
	               offsetof(SljitNativeVectorInput, selected_count));
	sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_S4, 0, SLJIT_MEM1(SLJIT_S0),
	               offsetof(SljitNativeVectorInput, true_sel));
	sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R4, 0, SLJIT_IMM,
	               reinterpret_cast<sljit_sw>(&GetSljitSimdCompactTables()));
	const auto &registers = GetSljitNativeVectorRegisterLayout();
	const auto max_source_data_hoists = registers.HasOptionalInvariant() ? idx_t(2) : idx_t(1);
	const bool hoist_source_data = !validity_refs && !plan.reads_validity && !plan.source_refs.empty() &&
	                               plan.source_refs.size() <= max_source_data_hoists;
	if (hoist_source_data) {
		// Load the second pointer first because S5 initially owns the pointer
		// array and becomes the first source pointer after the final load.
		if (plan.source_refs.size() == 2) {
			auto source_index = plan.source_refs[1];
			sljit_emit_op1(compiler, SLJIT_MOV_P, registers.optional_invariant, 0, SLJIT_MEM1(SLJIT_S5),
			               NumericCast<sljit_sw>(source_index * sizeof(const_data_ptr_t)));
			ctx.source_data_reg[source_index] = registers.optional_invariant;
		}
		auto source_index = plan.source_refs[0];
		sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_S5, 0, SLJIT_MEM1(SLJIT_S5),
		               NumericCast<sljit_sw>(source_index * sizeof(const_data_ptr_t)));
		ctx.source_data_reg[source_index] = SLJIT_S5;
	}

	auto emit_mask = [&]() {
		auto mask = EmitSljitSimdMask(compiler, root, ctx);
		if (validity_refs) {
			EmitSljitSimdValidityAnd(compiler, ctx, *validity_refs, mask.reg);
		}
		return mask;
	};
	// The mask's bitset into R3
	auto emit_mask_bits = [&]() {
		auto mask = emit_mask();
		sljit_emit_simd_sign(compiler, ctx.simd_type | SLJIT_SIMD_STORE | SLJIT_32, SLJIT_VR(mask.reg), SLJIT_R3, 0);
		FreeSimdValue(ctx, mask);
	};

	// S1 is the flat row base (already 0 after the loop-init helper). The branching loop below mispredicts where a lane
	// group's class (no lane kept, some, all) changes from the group before, however many lanes it keeps: the sample
	// counts those changes over SLJIT_PREDICATE_SAMPLE_ROWS groups (fewer misjudge rare outcomes, whose few kept groups
	// each change class twice), (changes << 2) | the last group's class in S3, with the count in S4 and the sample's
	// end in S2 until it is done
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_S3, 0, SLJIT_IMM, 0);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_S4, 0, SLJIT_S2, 0);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R0, 0, SLJIT_IMM, SLJIT_PREDICATE_SAMPLE_ROWS * plan.lanes);
	auto whole_batch = sljit_emit_cmp(compiler, SLJIT_GREATER_EQUAL, SLJIT_R0, 0, SLJIT_S2, 0);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_S2, 0, SLJIT_R0, 0);
	sljit_set_label(whole_batch, sljit_emit_label(compiler));
	auto sample_loop = EmitSljitSimdLaneLoopEntry(compiler, plan.lanes, nullptr);
	emit_mask_bits();
	// the class: (some lane kept) + (every lane kept)
	sljit_emit_op2u(compiler, SLJIT_SUB | SLJIT_SET_Z, SLJIT_R3, 0, SLJIT_IMM, 0);
	sljit_emit_op_flags(compiler, SLJIT_MOV, SLJIT_R0, 0, SLJIT_NOT_ZERO);
	sljit_emit_op2u(compiler, SLJIT_SUB | SLJIT_SET_Z, SLJIT_R3, 0, SLJIT_IMM,
	                NumericCast<sljit_sw>((sljit_uw(1) << plan.lanes) - 1));
	sljit_emit_op_flags(compiler, SLJIT_MOV, SLJIT_R1, 0, SLJIT_ZERO);
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R0, 0, SLJIT_R0, 0, SLJIT_R1, 0);
	sljit_emit_op2(compiler, SLJIT_AND, SLJIT_R1, 0, SLJIT_S3, 0, SLJIT_IMM, 3);
	sljit_emit_op2u(compiler, SLJIT_SUB | SLJIT_SET_Z, SLJIT_R0, 0, SLJIT_R1, 0);
	sljit_emit_op_flags(compiler, SLJIT_MOV, SLJIT_R1, 0, SLJIT_NOT_ZERO);
	sljit_emit_op2(compiler, SLJIT_LSHR, SLJIT_S3, 0, SLJIT_S3, 0, SLJIT_IMM, 2);
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_S3, 0, SLJIT_S3, 0, SLJIT_R1, 0);
	sljit_emit_op2(compiler, SLJIT_SHL, SLJIT_S3, 0, SLJIT_S3, 0, SLJIT_IMM, 2);
	sljit_emit_op2(compiler, SLJIT_OR, SLJIT_S3, 0, SLJIT_S3, 0, SLJIT_R0, 0);
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_S1, 0, SLJIT_S1, 0, SLJIT_IMM, plan.lanes);
	EmitSljitSimdLaneLoopLatch(compiler, sample_loop, plan.lanes);
	// fewer than one group in four changing class branches: changes * 4 * lanes < sampled rows
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R0, 0, SLJIT_S1, 0);
	sljit_emit_op2(compiler, SLJIT_LSHR, SLJIT_R3, 0, SLJIT_S3, 0, SLJIT_IMM, 2);
	sljit_emit_op2(compiler, SLJIT_SHL, SLJIT_R3, 0, SLJIT_R3, 0, SLJIT_IMM, plan.lanes == 4 ? 4 : 3);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_S1, 0, SLJIT_IMM, 0);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_S2, 0, SLJIT_S4, 0);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_S3, 0, SLJIT_MEM1(SLJIT_S0),
	               offsetof(SljitNativeVectorInput, selected_count));
	sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_S4, 0, SLJIT_MEM1(SLJIT_S0),
	               offsetof(SljitNativeVectorInput, true_sel));
	vector<sljit_jump *> classified {sljit_emit_cmp(compiler, SLJIT_LESS, SLJIT_R3, 0, SLJIT_R0, 0)};

	// A mask that varies: every group compacts its lanes without a branch (EmitSljitSelectKeptLanes)
	auto compact_loop = EmitSljitSimdLaneLoopEntry(compiler, plan.lanes, ctx.loop_mark);
	emit_mask_bits();
	EmitSljitSelectKeptLanes(compiler, plan.lanes, block_any_reg, block_all_reg);
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_S1, 0, SLJIT_S1, 0, SLJIT_IMM, plan.lanes);
	EmitSljitSimdLaneLoopLatch(compiler, compact_loop, plan.lanes);
	auto compact_done = sljit_emit_jump(compiler, SLJIT_JUMP);

	// A mask that is mostly uniform: whole blocks of groups, then whole groups, take their lanes at once, and a
	// selection all rows pass so far stays implicit
	SetSljitJumpLabels(classified, sljit_emit_label(compiler));
	EmitSljitSimdUniformBlocks(compiler, plan, ctx, mask_reduce_reg, block_any_reg, block_all_reg, emit_mask,
	                           emit_mask_bits);
	auto simd_loop = EmitSljitSimdLaneLoopEntry(compiler, plan.lanes, ctx.loop_mark);
	auto mask = emit_mask();
	// Classify all-true/all-false masks cheaply. ARM64 uses a two-instruction
	// horizontal lane sum; other backends use their native movemask. The full
	// bitset is needed only by the mixed-lane path below.
	sljit_sw all_lanes_mask;
	if (GetSljitTargetCapabilities().IsArm64()) {
		EmitSljitSimdMaskLaneSum(compiler, mask_reduce_reg, mask.reg, plan.elem_scale, SLJIT_R3);
		all_lanes_mask = NumericCast<sljit_sw>(-plan.lanes);
	} else {
		sljit_emit_simd_sign(compiler, ctx.simd_type | SLJIT_SIMD_STORE | SLJIT_32, SLJIT_VR(mask.reg), SLJIT_R3, 0);
		all_lanes_mask = NumericCast<sljit_sw>((sljit_uw(1) << plan.lanes) - 1);
	}
	auto not_all_lanes = sljit_emit_cmp(compiler, SLJIT_NOT_EQUAL, SLJIT_R3, 0, SLJIT_IMM, all_lanes_mask);

	// All lanes pass. Defer writes while the whole prefix remains identity;
	// already-mixed vectors append the contiguous group eagerly.
	auto defer_all_true = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_S3, 0, SLJIT_S1, 0);
	auto no_true_sel = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_S4, 0, SLJIT_IMM, 0);
	sljit_emit_op2(compiler, SLJIT_SHL, SLJIT_R2, 0, SLJIT_S3, 0, SLJIT_IMM, 2);
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R2, 0, SLJIT_S4, 0, SLJIT_R2, 0);
	for (sljit_s32 lane = 0; lane < plan.lanes; lane++) {
		if (lane == 0) {
			sljit_emit_op1(compiler, SLJIT_MOV_U32, SLJIT_MEM1(SLJIT_R2), 0, SLJIT_S1, 0);
		} else {
			sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R1, 0, SLJIT_S1, 0, SLJIT_IMM, lane);
			sljit_emit_op1(compiler, SLJIT_MOV_U32, SLJIT_MEM1(SLJIT_R2), lane * sizeof(sel_t), SLJIT_R1, 0);
		}
	}
	sljit_set_label(no_true_sel, sljit_emit_label(compiler));
	auto count_all_true = sljit_emit_label(compiler);
	sljit_set_label(defer_all_true, count_all_true);
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_S3, 0, SLJIT_S3, 0, SLJIT_IMM, plan.lanes);
	auto lanes_appended = sljit_emit_jump(compiler, SLJIT_JUMP);

	// A mixed mask is uncommon for high-selectivity range predicates. Test its
	// scalar bitset without reloading vector lanes from the stack.
	sljit_set_label(not_all_lanes, sljit_emit_label(compiler));
	auto no_lanes_true = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R3, 0, SLJIT_IMM, 0);
	EmitSljitSimdEnsureIdentityPrefixMaterialized(compiler);
	if (GetSljitTargetCapabilities().IsArm64()) {
		sljit_emit_simd_sign(compiler, ctx.simd_type | SLJIT_SIMD_STORE | SLJIT_32, SLJIT_VR(mask.reg), SLJIT_R3, 0);
	}
	EmitSljitSelectKeptLanes(compiler, plan.lanes, block_any_reg, block_all_reg);
	auto mixed_lanes_appended = sljit_emit_jump(compiler, SLJIT_JUMP);

	// The first empty group proves the deferred identity prefix now needs to be
	// real. Later empty groups skip the backfill because S3 no longer equals S1.
	sljit_set_label(no_lanes_true, sljit_emit_label(compiler));
	EmitSljitSimdEnsureIdentityPrefixMaterialized(compiler);
	auto append_done = sljit_emit_label(compiler);
	sljit_set_label(lanes_appended, append_done);
	sljit_set_label(mixed_lanes_appended, append_done);

	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_S1, 0, SLJIT_S1, 0, SLJIT_IMM, plan.lanes);
	EmitSljitSimdLaneLoopLatch(compiler, simd_loop, plan.lanes);
	sljit_set_label(compact_done, sljit_emit_label(compiler));
	// The scalar tail uses the eager append helper. If a partial group remains,
	// materialize a still-deferred prefix before handing control back to it.
	auto no_scalar_tail = sljit_emit_cmp(compiler, SLJIT_GREATER_EQUAL, SLJIT_S1, 0, SLJIT_S2, 0);
	EmitSljitSimdEnsureIdentityPrefixMaterialized(compiler);
	sljit_set_label(no_scalar_tail, sljit_emit_label(compiler));
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_S0), offsetof(SljitNativeVectorInput, selected_count),
	               SLJIT_S3, 0);
	if (hoist_source_data) {
		// The caller's scalar tail expects the generic source-array register map.
		EmitInitSljitNativeVectorSourceArrays(compiler);
	}
}

// SADALP Vd.2D, Vn.4S : sign-extend each 32-bit lane of src and pairwise-add into
// the 64-bit lanes of dst (widen + accumulate in one instruction). ARM-specific,
// emitted as a raw instruction; the SUM SIMD path is gated to ARM64 (no portable op).
static void EmitSljitSimdSadalp2d4s(struct sljit_compiler *compiler, sljit_s32 dst_vreg, sljit_s32 src_vreg) {
	// dst_vreg / src_vreg are context temp indices; map them through SLJIT_VR() the
	// same way the sljit_emit_simd_* calls do before resolving the physical register.
	auto dst = sljit_get_register_index(SLJIT_SIMD_REG_128, SLJIT_VR(dst_vreg));
	auto src = sljit_get_register_index(SLJIT_SIMD_REG_128, SLJIT_VR(src_vreg));
	uint32_t instruction = 0x4ea06800u | (UnsafeNumericCast<uint32_t>(src) << 5) | UnsafeNumericCast<uint32_t>(dst);
	sljit_emit_op_custom(compiler, &instruction, sizeof(instruction));
}

//! SSHLL Vd.2D, Vn.2S / SSHLL2 Vd.2D, Vn.4S (#0): sign-extends the low or high two 32-bit lanes of src into dst's
//! 64-bit lanes. ARM-specific, emitted as a raw instruction like SADALP
static void EmitSljitSimdSignExtendHalf(struct sljit_compiler *compiler, sljit_s32 dst_vreg, sljit_s32 src_vreg,
                                        bool high) {
	auto dst = sljit_get_register_index(SLJIT_SIMD_REG_128, SLJIT_VR(dst_vreg));
	auto src = sljit_get_register_index(SLJIT_SIMD_REG_128, SLJIT_VR(src_vreg));
	uint32_t instruction =
	    (high ? 0x4f20a400u : 0x0f20a400u) | (UnsafeNumericCast<uint32_t>(src) << 5) | UnsafeNumericCast<uint32_t>(dst);
	sljit_emit_op_custom(compiler, &instruction, sizeof(instruction));
}

SljitSimdUpdateMasks PlanSljitSimdUpdateMasks(const vector<SljitSimdPackedUpdate> &updates, bool nullable) {
	SljitSimdUpdateMasks result;
	for (auto &update : updates) {
		const auto null_refs = nullable ? update.null_refs : vector<idx_t>();
		if (!update.guard && null_refs.empty()) {
			result.update_masks.push_back(DConstants::INVALID_INDEX);
			result.counts_predicate = true;
			continue;
		}
		idx_t mask_idx = 0;
		while (mask_idx < result.masks.size() &&
		       (update.guard || result.masks[mask_idx].guard || result.masks[mask_idx].null_refs != null_refs)) {
			mask_idx++;
		}
		if (mask_idx == result.masks.size()) {
			result.masks.push_back({update.guard, null_refs});
		}
		result.update_masks.push_back(mask_idx);
	}
	return result;
}

void EmitSljitTypedExpressionTreeSimdAggregateLoop(struct sljit_compiler *compiler, SljitLoopKernel kernel,
                                                   const ExecutionExpressionIR &predicate,
                                                   const SljitTypedExpressionTreeSimdPlan &plan,
                                                   const vector<SljitSimdPackedUpdate> &updates,
                                                   sljit_sw scratch_offset, const vector<idx_t> *validity_refs,
                                                   bool updates_skip_nulls,
                                                   const vector<SljitTypedExpressionTreeLoopHoist> *hoists) {
	// under 4 int32 mask lanes an int32 sum widens into its 64-bit lanes (SADALP) and an int64 sum takes the mask in
	// two halves (SSHLL, SSHLL2) over two loads; under 2 int64 mask lanes an int64 sum adds
	SljitSimdEmitContext ctx;
	ctx.loop_mark = {kernel, SljitPackedLoopVersion(SljitPackedLoop::AGGREGATE, validity_refs != nullptr)};
	ctx.simd_type = plan.simd_type;
	ctx.scale = plan.elem_scale;
	ctx.mixed = plan.mixed_width;
	UseSljitSimdSourceDataHoists(ctx, hoists);
	const auto sum_type = SLJIT_SIMD_REG_128 | SLJIT_SIMD_ELEM_64;

	// the predicate's, the guards' and the payloads' constants share one broadcast map (deduplicated by value)
	EmitSljitSimdBroadcastConstants(compiler, predicate, ctx);
	for (auto &update : updates) {
		if (update.guard) {
			EmitSljitSimdBroadcastConstants(compiler, *update.guard, ctx);
		}
		if (update.payload) {
			D_ASSERT(update.scale == plan.elem_scale || (plan.elem_scale == 2 && update.scale == 3));
			EmitSljitSimdBroadcastValueConstants(compiler, *update.payload, ctx, update.scale);
		}
	}
	EmitSljitSimdMaskInvariants(compiler, plan, validity_refs != nullptr, ctx);
	if (validity_refs) {
		ctx.null_masked_columns = *validity_refs;
	}
	// two accumulator sets, which alternate groups: each mask's count, in the mask's lanes, and each sum's 64-bit lanes
	using AccumulatorSets = std::array<sljit_s32, 2>;
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R0, 0, SLJIT_IMM, 0);
	auto zero_accumulators = [&](sljit_s32 type) {
		AccumulatorSets sets;
		for (auto &reg : sets) {
			reg = ctx.next_temp++;
			sljit_emit_simd_replicate(compiler, type, SLJIT_VR(reg), SLJIT_R0, 0);
		}
		return sets;
	};
	const auto update_masks = PlanSljitSimdUpdateMasks(updates, updates_skip_nulls);
	const bool counts_predicate = update_masks.counts_predicate;
	AccumulatorSets predicate_count {};
	if (counts_predicate) {
		predicate_count = zero_accumulators(ctx.simd_type);
	}
	vector<AccumulatorSets> mask_counts;
	for (idx_t mask_idx = 0; mask_idx < update_masks.masks.size(); mask_idx++) {
		mask_counts.push_back(zero_accumulators(ctx.simd_type));
	}
	vector<AccumulatorSets> sum_accs;
	for (auto &update : updates) {
		sum_accs.push_back(update.payload ? zero_accumulators(sum_type) : AccumulatorSets {});
	}

	auto emit_sum = [&](const SljitSimdPackedUpdate &update, sljit_s32 acc, sljit_s32 mask_reg) {
		if (update.scale != ctx.scale) {
			for (idx_t half = 0; half < 2; half++) {
				auto half_mask = AllocSimdTemp(ctx);
				EmitSljitSimdSignExtendHalf(compiler, half_mask, mask_reg, half == 1);
				auto value = EmitSljitSimdValueExpr(compiler, *update.payload, ctx, 3, NumericCast<sljit_sw>(half * 2));
				EmitSljitSimdOp2(compiler, sum_type | SLJIT_SIMD_OP2_AND, SLJIT_VR(half_mask), SLJIT_VR(half_mask),
				                 SLJIT_VR(value.reg), 0);
				EmitSljitSimdOp2(compiler, sum_type | SLJIT_SIMD_OP2_ADD, SLJIT_VR(acc), SLJIT_VR(acc),
				                 SLJIT_VR(half_mask), 0);
				FreeSimdValue(ctx, value);
				FreeSimdValue(ctx, {half_mask, true});
			}
			return;
		}
		// the payload's value (a column load or arithmetic), 0 where the mask is false
		auto value = OwnSljitSimdValue(compiler, ctx, EmitSljitSimdMask(compiler, *update.payload, ctx));
		EmitSljitSimdOp2(compiler, ctx.simd_type | SLJIT_SIMD_OP2_AND, SLJIT_VR(value.reg), SLJIT_VR(value.reg),
		                 SLJIT_VR(mask_reg), 0);
		if (ctx.scale == 2) {
			EmitSljitSimdSadalp2d4s(compiler, acc, value.reg);
		} else {
			EmitSljitSimdOp2(compiler, sum_type | SLJIT_SIMD_OP2_ADD, SLJIT_VR(acc), SLJIT_VR(acc), SLJIT_VR(value.reg),
			                 0);
		}
		FreeSimdValue(ctx, value);
	};
	// mask lanes are all ones (-1) where true: subtracting them counts the matches
	auto emit_matches = [&](sljit_s32 acc, sljit_s32 mask_reg) {
		EmitSljitSimdOp2(compiler, ctx.simd_type | SLJIT_SIMD_OP2_SUB, SLJIT_VR(acc), SLJIT_VR(acc), SLJIT_VR(mask_reg),
		                 0);
	};
	const bool filters = !SljitExpressionIRIsTrue(predicate);
	// the predicate's mask with the update's own conditions
	auto emit_update_mask = [&](const SljitSimdUpdateMasks::UpdateMask &update_mask, const SljitSimdValue &mask) {
		SljitSimdValue result {};
		if (update_mask.guard) {
			const auto predicate_columns = ctx.null_masked_columns;
			ctx.null_masked_columns.insert(ctx.null_masked_columns.end(), update_mask.null_refs.begin(),
			                               update_mask.null_refs.end());
			result = OwnSljitSimdValue(compiler, ctx, EmitSljitSimdMask(compiler, *update_mask.guard, ctx));
			ctx.null_masked_columns = predicate_columns;
			EmitSljitSimdValidityAnd(compiler, ctx, update_mask.null_refs, result.reg);
		} else {
			result = EmitSljitSimdValidityMask(compiler, ctx, update_mask.null_refs, false);
		}
		if (filters) {
			EmitSljitSimdOp2(compiler, ctx.simd_type | SLJIT_SIMD_OP2_AND, SLJIT_VR(result.reg), SLJIT_VR(result.reg),
			                 SLJIT_VR(mask.reg), 0);
		}
		return result;
	};
	auto emit_sums = [&](idx_t mask_idx, idx_t set, sljit_s32 mask_reg) {
		for (idx_t update_idx = 0; update_idx < updates.size(); update_idx++) {
			if (update_masks.update_masks[update_idx] == mask_idx && updates[update_idx].payload) {
				emit_sum(updates[update_idx], sum_accs[update_idx][set], mask_reg);
			}
		}
	};
	EmitSljitSimdPairedLaneLoop(compiler, plan.lanes, ctx.loop_mark, [&](idx_t set) {
		SljitSimdValue mask {};
		if (filters || counts_predicate) {
			mask = EmitSljitSimdMask(compiler, predicate, ctx);
		}
		if (validity_refs) {
			EmitSljitSimdValidityAnd(compiler, ctx, *validity_refs, mask.reg);
		}
		if (counts_predicate) {
			emit_matches(predicate_count[set], mask.reg);
			emit_sums(DConstants::INVALID_INDEX, set, mask.reg);
		}
		for (idx_t mask_idx = 0; mask_idx < update_masks.masks.size(); mask_idx++) {
			auto update_mask = emit_update_mask(update_masks.masks[mask_idx], mask);
			emit_matches(mask_counts[mask_idx][set], update_mask.reg);
			emit_sums(mask_idx, set, update_mask.reg);
			FreeSimdValue(ctx, update_mask);
		}
		FreeSimdValue(ctx, mask);
	});

	// folds both sets and adds their lanes into R2
	auto emit_lane_total = [&](sljit_s32 type, sljit_s32 scale, const AccumulatorSets &sets) {
		EmitSljitSimdOp2(compiler, type | SLJIT_SIMD_OP2_ADD, SLJIT_VR(sets[0]), SLJIT_VR(sets[0]), SLJIT_VR(sets[1]),
		                 0);
		sljit_emit_simd_mov(compiler, type | SLJIT_SIMD_STORE, SLJIT_VR(sets[0]), SLJIT_MEM1(SLJIT_SP), scratch_offset);
		const auto load = scale == 2 ? SLJIT_MOV_S32 : SLJIT_MOV;
		const auto lane_bytes = sljit_sw(1) << scale;
		sljit_emit_op1(compiler, load, SLJIT_R2, 0, SLJIT_MEM1(SLJIT_SP), scratch_offset);
		for (sljit_sw lane_offset = lane_bytes; lane_offset < 16; lane_offset += lane_bytes) {
			sljit_emit_op1(compiler, load, SLJIT_R3, 0, SLJIT_MEM1(SLJIT_SP), scratch_offset + lane_offset);
			sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R2, 0, SLJIT_R2, 0, SLJIT_R3, 0);
		}
	};
	auto emit_add_slot = [&](sljit_sw offset) {
		sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_MEM1(SLJIT_SP), offset, SLJIT_MEM1(SLJIT_SP), offset, SLJIT_R2, 0);
	};
	// the span's matches in R2 update a count; a span that matched a row set the sum's state
	auto emit_update_count = [&](const SljitSimdPackedUpdate &update) {
		emit_add_slot(update.count_offset);
		if (update.payload) {
			auto no_match = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_R2, 0, SLJIT_IMM, 0);
			sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_SP), update.saw_value_offset, SLJIT_IMM, 1);
			sljit_set_label(no_match, sljit_emit_label(compiler));
		}
	};
	auto emit_mask_counts = [&](idx_t mask_idx, const AccumulatorSets &count) {
		emit_lane_total(ctx.simd_type, ctx.scale, count);
		for (idx_t update_idx = 0; update_idx < updates.size(); update_idx++) {
			if (update_masks.update_masks[update_idx] == mask_idx) {
				emit_update_count(updates[update_idx]);
			}
		}
	};
	if (counts_predicate) {
		emit_mask_counts(DConstants::INVALID_INDEX, predicate_count);
	}
	for (idx_t mask_idx = 0; mask_idx < update_masks.masks.size(); mask_idx++) {
		emit_mask_counts(mask_idx, mask_counts[mask_idx]);
	}
	for (idx_t update_idx = 0; update_idx < updates.size(); update_idx++) {
		if (updates[update_idx].payload) {
			emit_lane_total(sum_type, 3, sum_accs[update_idx]);
			emit_add_slot(updates[update_idx].sum_offset);
		}
	}
}

void EmitSljitTypedExpressionTreeSimdCompactLoop(struct sljit_compiler *compiler, SljitLoopKernel kernel,
                                                 const ExecutionExpressionIR &predicate,
                                                 const SljitTypedExpressionTreeSimdPlan &plan,
                                                 sljit_s32 output_selection, sljit_s32 count, SljitOperand tables,
                                                 sljit_sw sample_end_offset, bool nullable) {
	D_ASSERT(plan.lanes == 2 || plan.lanes == 4);
	SljitSimdEmitContext ctx;
	D_ASSERT(!nullable || plan.nullable_capable);
	ctx.loop_mark = {kernel, SljitPackedLoopVersion(SljitPackedLoop::COMPACT, nullable)};
	ctx.simd_type = plan.simd_type;
	ctx.scale = plan.elem_scale;
	ctx.mixed = plan.mixed_width;
	EmitSljitSimdBroadcastConstants(compiler, predicate, ctx);
	EmitSljitSimdMaskInvariants(compiler, plan, nullable, ctx);
	ctx.null_masked_columns = plan.rejecting_refs;
	const auto offsets = ctx.next_temp++;
	const auto rows = ctx.next_temp++;
	const bool sample = sample_end_offset >= 0;
	if (sample) {
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R4, 0, SLJIT_IMM, 0);
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R2, 0, SLJIT_IMM, 0);
		sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R1, 0, SLJIT_S1, 0, SLJIT_IMM,
		               NumericCast<sljit_sw>(SLJIT_SIMD_COMPACT_SAMPLE_GROUPS * plan.lanes));
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_SP), sample_end_offset, SLJIT_R1, 0);
	}
	auto loop = EmitSljitSimdLaneLoopEntry(compiler, plan.lanes, ctx.loop_mark);
	auto mask = EmitSljitSimdMask(compiler, predicate, ctx);
	if (nullable) {
		mask = OwnSljitSimdValue(compiler, ctx, mask);
		EmitSljitSimdValidityAnd(compiler, ctx, plan.rejecting_refs, mask.reg);
	}
	sljit_emit_simd_sign(compiler, ctx.simd_type | SLJIT_SIMD_STORE | SLJIT_32, SLJIT_VR(mask.reg), SLJIT_R3, 0);
	FreeSimdValue(ctx, mask);
	EmitSljitSimdStoreKeptRows(compiler, plan.lanes, output_selection, count, tables, offsets, rows);
	EmitSljitSimdAddKeptLanes(compiler, count, tables);
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_S1, 0, SLJIT_S1, 0, SLJIT_IMM, plan.lanes);
	sljit_jump *sample_done = nullptr;
	if (sample) {
		// R4 counts the groups whose state, holding a match or not, differs from the group before (R2), and the mixed
		// groups: a lane mask above zero and below all lanes, so mask - 1 < all lanes - 1 unsigned
		sljit_emit_op2u(compiler, SLJIT_SUB | SLJIT_SET_Z, SLJIT_R3, 0, SLJIT_IMM, 0);
		sljit_emit_op_flags(compiler, SLJIT_MOV, SLJIT_R0, 0, SLJIT_NOT_ZERO);
		sljit_emit_op2(compiler, SLJIT_XOR, SLJIT_R1, 0, SLJIT_R0, 0, SLJIT_R2, 0);
		sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R4, 0, SLJIT_R4, 0, SLJIT_R1, 0);
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R2, 0, SLJIT_R0, 0);
		sljit_emit_op2(compiler, SLJIT_SUB, SLJIT_R0, 0, SLJIT_R3, 0, SLJIT_IMM, 1);
		sljit_emit_op2u(compiler, SLJIT_SUB | SLJIT_SET_LESS, SLJIT_R0, 0, SLJIT_IMM,
		                NumericCast<sljit_sw>((sljit_sw(1) << plan.lanes) - 2));
		sljit_emit_op_flags(compiler, SLJIT_MOV, SLJIT_R0, 0, SLJIT_LESS);
		sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R4, 0, SLJIT_R4, 0, SLJIT_R0, 0);
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R1, 0, SLJIT_MEM1(SLJIT_SP), sample_end_offset);
		sample_done = sljit_emit_cmp(compiler, SLJIT_GREATER_EQUAL, SLJIT_S1, 0, SLJIT_R1, 0);
	}
	EmitSljitSimdLaneLoopLatch(compiler, loop, plan.lanes);
	if (sample_done) {
		sljit_set_label(sample_done, sljit_emit_label(compiler));
	}
}

void EmitSljitTypedExpressionTreeSimdHybridFilterLoop(
    struct sljit_compiler *compiler, SljitLoopKernel kernel, const ExecutionExpressionIR &predicate,
    const SljitTypedExpressionTreeSimdPlan &plan, sljit_sw mask_offset, const std::function<void()> &emit_matching_row,
    const vector<idx_t> *validity_refs, const vector<SljitTypedExpressionTreeLoopHoist> *hoists) {
	SljitSimdEmitContext ctx;
	ctx.loop_mark = {kernel, SljitPackedLoopVersion(SljitPackedLoop::HYBRID, validity_refs != nullptr)};
	ctx.simd_type = plan.simd_type;
	ctx.scale = plan.elem_scale;
	ctx.mixed = plan.mixed_width;
	UseSljitSimdSourceDataHoists(ctx, hoists);

	EmitSljitSimdBroadcastConstants(compiler, predicate, ctx);
	EmitSljitSimdMaskInvariants(compiler, plan, validity_refs != nullptr, ctx);
	if (validity_refs) {
		ctx.null_masked_columns = *validity_refs;
	}
	// Keep the horizontal classifier live across predicate evaluation. It lets
	// all-true and all-false groups bypass ARM64's more expensive full movemask.
	const auto mask_reduce_reg = GetSljitTargetCapabilities().IsArm64() ? ctx.next_temp++ : 0;

	// S1 is the flat row base, lane-aligned on entry.
	auto simd_loop = EmitSljitSimdLaneLoopEntry(compiler, plan.lanes, ctx.loop_mark);

	// Keep packed conjunction evaluation branchless. Classifying intermediate
	// masks serializes the vector pipeline and costs more than the comparisons it
	// can skip on broad scans. Classify once after the complete predicate instead.
	auto mask = EmitSljitSimdMask(compiler, predicate, ctx);
	if (validity_refs) {
		EmitSljitSimdValidityAnd(compiler, ctx, *validity_refs, mask.reg);
	}
	const auto all_lanes_mask = EmitSljitSimdMaskClass(compiler, ctx, plan, mask.reg, mask_reduce_reg);

	// Classify uniform groups before materializing a full bitset. High-selectivity
	// predicates commonly produce all-true masks, while clustered data also makes
	// all-false masks common. Only genuinely mixed masks need lane extraction.
	auto mixed_mask = sljit_emit_cmp(compiler, SLJIT_NOT_EQUAL, SLJIT_R3, 0, SLJIT_IMM, all_lanes_mask);
	D_ASSERT(plan.lanes == 2 || plan.lanes == 4);
	auto all_true_loop = sljit_emit_label(compiler);
	emit_matching_row();
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_S1, 0, SLJIT_S1, 0, SLJIT_IMM, 1);
	// Packed groups begin at a lane-aligned index. The callback preserves S1, so
	// its low bits are a free loop counter and avoid a stack reload per lane.
	sljit_emit_op2(compiler, SLJIT_AND, SLJIT_R0, 0, SLJIT_S1, 0, SLJIT_IMM, plan.lanes - 1);
	auto repeat_all_true = sljit_emit_cmp(compiler, SLJIT_NOT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0);
	sljit_set_label(repeat_all_true, all_true_loop);
	// The callback may call into C: the next group needs its vector invariants back
	EmitSljitSimdReloadLoopInvariants(compiler, ctx);
	auto group_done = sljit_emit_jump(compiler, SLJIT_JUMP);

	sljit_set_label(mixed_mask, sljit_emit_label(compiler));
	// Empty groups need no compact-loop state. Advance directly; only genuinely
	// mixed masks publish an end index for the callback loop below.
	auto nonempty_mask = sljit_emit_cmp(compiler, SLJIT_NOT_EQUAL, SLJIT_R3, 0, SLJIT_IMM, 0);
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_S1, 0, SLJIT_S1, 0, SLJIT_IMM, plan.lanes);
	auto empty_done = sljit_emit_jump(compiler, SLJIT_JUMP);
	sljit_set_label(nonempty_mask, sljit_emit_label(compiler));
	// The lane sum distinguishes uniform masks but does not preserve lane bits.
	// Materialize the full movemask only for a genuinely mixed group.
	if (GetSljitTargetCapabilities().IsArm64()) {
		sljit_emit_simd_sign(compiler, ctx.simd_type | SLJIT_SIMD_STORE | SLJIT_32, SLJIT_VR(mask.reg), SLJIT_R3, 0);
	}
	FreeSimdValue(ctx, mask);
	auto mixed_loop = sljit_emit_label(compiler);
	// Visit only set lanes. The old shift-and-test loop dispatched once per lane,
	// including rejected lanes; CTZ plus x & (x - 1) makes mixed-group work
	// proportional to the number of prefix matches. Clear and publish the bitset
	// before the callback: R3 is still live here, and the single reload afterward
	// restores the remaining matches across callback-clobbered scratch registers.
	sljit_emit_op1(compiler, SLJIT_CTZ32, SLJIT_R2, 0, SLJIT_R3, 0);
	sljit_emit_op2(compiler, SLJIT_AND, SLJIT_R0, 0, SLJIT_S1, 0, SLJIT_IMM, -NumericCast<sljit_sw>(plan.lanes));
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_S1, 0, SLJIT_R0, 0, SLJIT_R2, 0);
	sljit_emit_op2(compiler, SLJIT_SUB, SLJIT_R2, 0, SLJIT_R3, 0, SLJIT_IMM, 1);
	sljit_emit_op2(compiler, SLJIT_AND, SLJIT_R3, 0, SLJIT_R3, 0, SLJIT_R2, 0);
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_SP), mask_offset, SLJIT_R3, 0);
	emit_matching_row();
	sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R3, 0, SLJIT_MEM1(SLJIT_SP), mask_offset);
	auto repeat_mixed = sljit_emit_cmp(compiler, SLJIT_NOT_EQUAL, SLJIT_R3, 0, SLJIT_IMM, 0);
	sljit_set_label(repeat_mixed, mixed_loop);
	EmitSljitSimdReloadLoopInvariants(compiler, ctx);
	// S1 names the final matching lane. Recover the aligned group base and move
	// to the next packed group without carrying another live register in callbacks.
	sljit_emit_op2(compiler, SLJIT_AND, SLJIT_R0, 0, SLJIT_S1, 0, SLJIT_IMM, -NumericCast<sljit_sw>(plan.lanes));
	sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_S1, 0, SLJIT_R0, 0, SLJIT_IMM, plan.lanes);
	auto mixed_done = sljit_emit_jump(compiler, SLJIT_JUMP);
	auto advance_done = sljit_emit_label(compiler);
	sljit_set_label(group_done, advance_done);
	sljit_set_label(empty_done, advance_done);
	sljit_set_label(mixed_done, advance_done);
	EmitSljitSimdLaneLoopLatch(compiler, simd_loop, plan.lanes);
}

} // namespace duckdb
