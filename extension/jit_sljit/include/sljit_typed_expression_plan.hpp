//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_typed_expression_plan.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_native_types.hpp"

#include "duckdb/execution/execution_expression_ir.hpp"

namespace duckdb {

struct SljitTypedExpressionTreeFastPathPlan {
	bool fast_path_supported = false;
	//! A CASE result is NULL: the fast emitters evaluate the tree only for a caller that takes the rows whose value is
	//! NULL (see SljitTypedExpressionTreeFastNullExitSupported)
	bool fast_path_needs_null_exits = false;

	//! The fast emitters evaluate the tree for a caller that takes the rows whose value is NULL
	bool FastPathSupportedWithNullExits() const {
		return fast_path_supported || fast_path_needs_null_exits;
	}
};

//! What a typed tree may do with a node's value
enum class SljitTypedValueClass : uint8_t {
	//! no value a typed tree holds
	NONE,
	//! TRUE or FALSE
	BOOLEAN,
	//! an INTEGER or BIGINT: arithmetic, comparison, division by a constant and casts
	INTEGER,
	//! a TINYINT, a SMALLINT or an unsigned integer: casts produce and consume it
	MOVED_INTEGER,
	//! a DECIMAL's raw integer in one 64-bit register: arithmetic and comparison under the scale rules
	DECIMAL,
	//! a DOUBLE: its bits move as a machine word, arithmetic runs in float registers
	DOUBLE,
	//! a DATE, TIMESTAMP or TIME: it compares with its own type as a signed integer; no cast produces or consumes one,
	//! and the only arithmetic is a DATE's shift by days (SljitTypedExpressionTreeIsDateShift)
	ORDERED,
};

//! Every class moves, selects, stores and tests for NULL its values
struct SljitTypedValue {
	SljitTypedValueClass value_class = SljitTypedValueClass::NONE;
	//! how a register loads, moves and stores a value of a class other than NONE; a DOUBLE's bits move as INT64
	SljitNativeIntegerKind kind = SljitNativeIntegerKind::INT64;
};

struct SljitTypedExpressionTreePlan {
	bool supported = false;
	SljitTypedValue result;
	idx_t node_count = 0;
	SljitTypedExpressionTreeFastPathPlan fast_path;

	//! an INTEGER sum's value: a BIGINT or a DECIMAL in a 64-bit register
	bool ResultIsInt64() const {
		return result.value_class == SljitTypedValueClass::DECIMAL ||
		       (result.value_class == SljitTypedValueClass::INTEGER && result.kind == SljitNativeIntegerKind::INT64);
	}
};

bool SljitExpressionTreeBinaryOpSupported(ExecutionExpressionBinaryOp op);
bool SljitTypedExpressionTreeComparisonSupported(ExecutionExpressionBinaryOp op);
SljitTypedValue SljitTypedExpressionTreeValue(const ExecutionExpressionIR &node);
//! A constant node's value as a register of its value class holds it: an integer sign- or zero-extended, a DOUBLE's
//! bits
int64_t SljitTypedExpressionTreeConstantValue(const ExecutionExpressionIR &node);
SljitTypedValueClass SljitTypedExpressionTreeValueClass(const ExecutionExpressionIR &node);
bool SljitTypedExpressionTreeIs(const ExecutionExpressionIR &node, SljitTypedValueClass value_class);
//! Values a comparison, select or arithmetic combines: one class in one register kind, an ordered value of one type
bool SljitTypedExpressionTreeSameValue(const ExecutionExpressionIR &left, const ExecutionExpressionIR &right);
//! The register kind of a value of a class other than NONE
SljitNativeIntegerKind SljitTypedExpressionTreeIntegerKind(const ExecutionExpressionIR &node);
//! The widest DECIMAL whose every raw value is exact as a double (10^15 - 1 < 2^53)
static constexpr uint8_t SLJIT_EXACT_DOUBLE_DECIMAL_WIDTH = 15;
bool TryGetSljitTypedExpressionTreeDecimal64Range(const LogicalType &type, int64_t &result_min, int64_t &result_max);
bool SljitTypedExpressionTreeCastExceptionBehaviorIsSafe(const ExecutionExpressionIR &node);
//! A narrow DECIMAL128 node is a DECIMAL node with physical INT128 whose magnitude is structurally bounded by
//! INT64_MAX, so it is computed exactly in one 64-bit register (INT64 register semantics) and only sign-extended where
//! the value leaves the tree. On success, `bound` is a conservative bound on |value|.
bool TryGetSljitTypedExpressionTreeNarrowDecimal128Bound(const ExecutionExpressionIR &node, uint64_t &bound);
//! The largest magnitude a register may hold for the node's raw value, and its decimal scale (0 for an integer): an
//! integer's type range, a DECIMAL64's width, or a narrow DECIMAL128's bound
bool TryGetSljitTypedExpressionTreeRawBound(const ExecutionExpressionIR &node, uint64_t &bound, uint8_t &scale);
bool SljitTypedExpressionTreeIsNarrowDecimal128Node(const ExecutionExpressionIR &node);
//! A function of an INTEGER/BIGINT/DATE column read from the table the planner bound over the column's statistics
bool SljitTypedExpressionTreeReadsTable(const ExecutionExpressionIR &node);
//! A signed integer column narrower than the tree's arithmetic: read only through a cast that widens it
bool SljitTypedExpressionTreeIsNarrowSignedReference(const ExecutionExpressionIR &node);
//! A cast widening a narrow signed integer column to INT32 or INT64: a sign-extending load of the column
bool SljitTypedExpressionTreeIsNarrowSourceWideningCast(const ExecutionExpressionIR &node);
//! Whether some node of the tree is a string: a column or constant the tree compares
bool SljitTypedExpressionTreeReadsStrings(const ExecutionExpressionIR &node);
struct SljitNativeStringConstant;
//! A 64-bit word that holds the byte in each of its eight lanes
static constexpr int64_t SljitByteLanes(uint8_t byte) {
	return static_cast<int64_t>(0x0101010101010101ULL * byte);
}
//! The word a search for a fragment XORs a string's bytes with: the complement of its first byte
static constexpr int64_t SljitStringSearchWord(char first_byte) {
	return ~SljitByteLanes(static_cast<uint8_t>(first_byte));
}
//! How a string match tests a string, byte by byte: against each of its constants (EQUALS, STARTS_WITH, ENDS_WITH), or
//! by a search of its one pattern (CONTAINS, LIKE, COMPARE)
enum class SljitStringMatchKind : uint8_t { EQUALS, STARTS_WITH, ENDS_WITH, CONTAINS, LIKE, COMPARE };
//! A string column tested against constants: equal to one (=, <>, IN, NOT IN), starting with one (prefix(), and
//! substring(s, 1, n) compared with constants of n ASCII bytes), ending with it (suffix()), holding a substring
//! (contains()), matching a LIKE whose pattern holds no '_', or ordered against a constant (`column op constant`, the
//! bytes unsigned and then the lengths, as DuckDB compares strings). A string that matches is the inverse of `negated`,
//! one that does not is `negated`, unless the list holds a NULL, which makes a miss NULL; a NULL string is NULL
struct SljitStringMatch {
	SljitStringMatchKind kind = SljitStringMatchKind::EQUALS;
	idx_t source_index = 0;
	//! the constants that are no NULL (a search's pattern is its one constant); empty after a read of the match's
	//! shape alone
	vector<string> constants;
	idx_t constant_count = 0;
	bool negated = false;
	bool list_has_null = false;
	//! a search's pattern, read with the constants
	shared_ptr<SljitNativeStringConstant> pattern;
	//! COMPARE's order
	SljitNativeIntegerCompareOp compare_op = SljitNativeIntegerCompareOp::EQUAL;

	//! Whether the match tests a list of constants one by one, which a single search cannot join
	bool TestsConstantList() const {
		return kind == SljitStringMatchKind::EQUALS || kind == SljitStringMatchKind::STARTS_WITH ||
		       kind == SljitStringMatchKind::ENDS_WITH;
	}
	//! Whether a string_t alone decides the constant, without the pointer it may hold
	bool ReadsStringHeaderOnly(const string &constant) const;
	//! The 64-bit words the test of such a constant compares a string_t's words with: for EQUALS both words of the
	//! constant's string_t, for STARTS_WITH the first word's prefix and the mask that keeps it, for COMPARE the
	//! big-endian prefix above the length
	vector<int64_t> HeaderWords(const string &constant) const;
	//! COMPARE's constant behind its prefix: the bytes a string_t keeps inline there, zero-padded, as a big-endian
	//! number. A string with the constant's prefix whose own number and then length are less than this one and
	//! OrderLengthBound is < or <= the constant, which > and >= negate
	int64_t OrderKey(const string &constant, idx_t begin) const;
	int64_t OrderLengthBound(const string &constant) const;
	bool OrderNegates() const {
		return compare_op == SljitNativeIntegerCompareOp::GREATER_THAN ||
		       compare_op == SljitNativeIntegerCompareOp::GREATER_THAN_OR_EQUAL;
	}
	//! Whether generated code computes the match as a value, without the loop of a search
	bool HasValueWithoutSearch() const {
		return TestsConstantList() || kind == SljitStringMatchKind::COMPARE;
	}
	//! The 64-bit words its generated test reads for every row: its constants' header words or order key, and the word
	//! of each fragment a search looks for (SljitStringSearchWord)
	vector<int64_t> RowTestWords() const;
	//! Whether it decides every constant, so the match runs on whatever bits a NULL row left there. Read with the
	//! constants
	bool ReadsStringHeaderOnly() const;
	//! Whether generated code computes the match without a branch on the row being NULL
	//! (EmitSljitTypedExpressionTreeStringMatchReg). Read with the constants
	bool HasValueAtNullRow() const;
	//! Whether the string matches a constant, or passes the search
	bool Matches(const string_t &value) const;
};
//! The longest pattern a search tests: its generated row test compares the pattern's bytes as immediates
static constexpr idx_t SLJIT_STRING_SEARCH_MAX_BYTES = 64;
//! A boolean's value under three-valued logic
enum class SljitStringMatchTruth : uint8_t { FALSE_VALUE, TRUE_VALUE, NULL_VALUE };
//! An AND, OR and NOT of string matches of one column, decided for a string by three-valued logic: a NULL string makes
//! each match NULL
struct SljitStringMatchFormula {
	enum class NodeKind : uint8_t { MATCH, AND, OR, NOT };
	struct Node {
		NodeKind kind = NodeKind::MATCH;
		SljitStringMatch match;
		vector<idx_t> children;
	};
	//! nodes[0] is the formula
	vector<Node> nodes;
	idx_t source_index = 0;

	//! The formula's value for the string (a NULL one when it is not valid)
	SljitStringMatchTruth Truth(const string_t &value, bool valid) const;
	//! Whether the formula is TRUE for the string
	bool Passes(const string_t &value, bool valid) const {
		return Truth(value, valid) == SljitStringMatchTruth::TRUE_VALUE;
	}
};
//! The formula of the AND of root's children [begin, end), when each is one of tests of one column
bool TryReadSljitStringMatchFormula(const ExecutionExpressionIR &root, idx_t begin, idx_t end,
                                    SljitStringMatchFormula &formula);
//! The formula a node is, when it is one
bool TryReadSljitStringMatchFormula(const ExecutionExpressionIR &node, SljitStringMatchFormula &formula);
//! The most constants a string match tests, one after another
static constexpr idx_t SLJIT_STRING_MATCH_MAX_CONSTANTS = 16;
bool TryReadSljitStringMatch(const ExecutionExpressionIR &node, SljitStringMatch &match);
//! Reads a string match without copying its constants
bool TryReadSljitStringMatchShape(const ExecutionExpressionIR &node, SljitStringMatch &match);
//! A comparison of a DOUBLE or FLOAT column with a constant of its type, read as `column op constant` with a constant
//! that is no NaN (a comparison with NaN reads as the comparison with an infinity that DuckDB's ordering makes it), or
//! of two FLOAT columns, which no other tree compares
struct SljitTypedExpressionTreeFloatCompare {
	idx_t source_index = 0;
	//! the right column of a comparison of two FLOAT columns, or INVALID_INDEX for a constant
	idx_t right_source_index = DConstants::INVALID_INDEX;
	//! the column is FLOAT: its value widens to DOUBLE exactly, which keeps every comparison
	bool single_precision = false;
	double constant = 0;
	SljitNativeIntegerCompareOp op = SljitNativeIntegerCompareOp::EQUAL;
};
bool TryReadSljitTypedExpressionTreeFloatCompareConstant(const ExecutionExpressionIR &node,
                                                         SljitTypedExpressionTreeFloatCompare &compare);
//! A comparison of 128-bit integers of one type (HUGEINT, or a DECIMAL of one width and scale stored in 128 bits): a
//! column with a constant or with another column, read as `column op right`. A tree compares them in place, with no
//! 128-bit value of its own. Columns whose statistics prove their values narrower are cast to a 64-bit type
//! (SljitElideStatsProvenChecks): their lower words decide
struct SljitTypedExpressionTreeInt128Compare {
	idx_t source_index = 0;
	//! the right column, or INVALID_INDEX for the constant
	idx_t right_source_index = DConstants::INVALID_INDEX;
	hugeint_t constant;
	SljitNativeIntegerCompareOp op = SljitNativeIntegerCompareOp::EQUAL;
	bool lower_words_decide = false;

	bool IsEquality() const {
		return op == SljitNativeIntegerCompareOp::EQUAL || op == SljitNativeIntegerCompareOp::NOT_EQUAL;
	}
	//! The constant's upper word as the generated test compares it: an ordering compares unsigned words, so the sign
	//! bit is flipped
	int64_t ConstantUpper() const {
		return IsEquality() ? constant.upper : constant.upper ^ NumericLimits<int64_t>::Minimum();
	}
	int64_t ConstantLower() const {
		return static_cast<int64_t>(constant.lower);
	}
};
bool TryReadSljitTypedExpressionTreeInt128Compare(const ExecutionExpressionIR &node,
                                                  SljitTypedExpressionTreeInt128Compare &compare);
//! DATE + INTEGER, INTEGER + DATE or DATE - INTEGER: an infinite date stays itself, and DuckDB rejects a finite date
//! whose result reaches infinity or leaves the 32-bit range. One without its check is a sum: only statistics that prove
//! the date finite and the result in range remove the check (SljitElideStatsProvenChecks)
bool SljitTypedExpressionTreeIsDateShift(const ExecutionExpressionIR &node);
bool SljitTypedExpressionTreeIsSupported(const ExecutionExpressionIR &node);
bool SljitTypedExpressionTreeValueCastSupported(const ExecutionExpressionIR &node);
//! The range an integral cast's value must lie in, as signed 64-bit integers, and which of its bounds the source's
//! values may pass: none for a cast the planner or the statistics proved keeps every value
struct SljitTypedExpressionTreeCastCheck {
	int64_t min = 0;
	int64_t max = 0;
	bool check_min = false;
	bool check_max = false;

	bool Checks() const {
		return check_min || check_max;
	}
};
//! Whether the node is a cast between integral types whose source a register holds as a signed 64-bit integer
bool TryGetSljitTypedExpressionTreeCastCheck(const ExecutionExpressionIR &node,
                                             SljitTypedExpressionTreeCastCheck &check);
//! A cast into a DECIMAL64 from an integer a register holds as a signed 64-bit integer, or from a DECIMAL64 of no
//! larger scale. DuckDB raises its cast error where the source's raw value reaches the target's limit (the check) and
//! multiplies the others by 10^(scale difference) (the factor)
struct SljitTypedExpressionTreeDecimalCast {
	SljitTypedExpressionTreeCastCheck check;
	int64_t factor = 1;
};
bool TryGetSljitTypedExpressionTreeDecimalCast(const ExecutionExpressionIR &node,
                                               SljitTypedExpressionTreeDecimalCast &cast);
//! The range check an integral or decimal cast runs on its source, if it is one of them
bool TryGetSljitTypedExpressionTreeCastRangeCheck(const ExecutionExpressionIR &node,
                                                  SljitTypedExpressionTreeCastCheck &check);
//! DuckDB's compressed-materialization encoding of an integer: compression stores its value minus the minimum in an
//! unsigned type, decompression widens that back and adds the minimum. The optimizer's statistics prove the result
//! fits its type, and DuckDB's functions neither check nor raise, so neither does the tree
struct SljitTypedExpressionTreeIntegralCompression {
	bool compress = true;
	//! the minimum's bits, as a register holds a value of its type
	int64_t minimum = 0;
};
//! Whether the node compresses or decompresses an integral value the trees evaluate
bool TryGetSljitTypedExpressionTreeIntegralCompression(const ExecutionExpressionIR &node,
                                                       SljitTypedExpressionTreeIntegralCompression &compression);
bool SljitTypedExpressionTreeConstantDivisorReductionSupported(const ExecutionExpressionIR &node);
//! IS [NOT] NULL of a source: it reads the source's validity, never its value, so the source may have any type
bool SljitTypedExpressionTreeIsValidityRead(const ExecutionExpressionIR &node);
bool SljitTypedExpressionTreeFastPathSupported(const ExecutionExpressionIR &node);
//! Whether the fast emitters evaluate the node given a target for the rows whose value is NULL: a fast-path node, or a
//! CASE whose conditions take the fast path and whose results are NULL constants or again such nodes, such as an
//! aggregate payload CASE WHEN c THEN x END, whose NULL rows leave the aggregate's state alone
bool SljitTypedExpressionTreeFastNullExitSupported(const ExecutionExpressionIR &node);
//! Whether evaluating the expression raises no error
//! The constant TRUE: as a predicate it keeps every row. Any other constant is a predicate like any other
bool SljitExpressionIRIsTrue(const ExecutionExpressionIR &node);
bool SljitExpressionIRCannotThrow(const ExecutionExpressionIR &node);
//! CASE WHEN c THEN v END whose c and v the fast loops evaluate and whose v raises no error: a loop may evaluate v on
//! every row and keep it where c holds, without a branch
bool SljitTypedExpressionTreeIsFastGuardedValue(const ExecutionExpressionIR &node);
//! A NULL in any source the node reads makes it NULL
bool SljitTypedExpressionTreeIsNullStrict(const ExecutionExpressionIR &node);
//! Whether the tree is NULL at every row where one of its sources is NULL (a null-strict tree, or a CASE of one
//! null-strict condition and value without an ELSE, as an aggregate FILTER lowers): an aggregate skips such rows on
//! their sources' validity alone
bool SljitTypedExpressionTreeIsNullOnNullSource(const ExecutionExpressionIR &node);
//! A projection one fused loop computes with others: valid sources give it a valid value and it raises no error, so
//! computing the projections row by row stores and raises what DuckDB's projections one after another do
bool SljitTypedExpressionTreeProjectionFuses(const ExecutionExpressionIR &root);
//! Whether the expression can run on whatever bits its sources hold, such as the leftover value of a NULL row: it reads
//! no string through a pointer and neither divides integers nor checks for overflow, so it never faults or raises an
//! error
bool SljitTypedExpressionTreeEvaluatesAnyBits(const ExecutionExpressionIR &node);
//! The predicate's leaves are null-strict or test a column for IS NOT NULL, and meet only at AND and OR, which are
//! monotone: a leaf with a NULL source can be decided as FALSE without changing which rows the predicate accepts (a
//! NULL that a TRUE row reads is outvoted for every value it could take)
bool SljitTypedExpressionTreeNullDecidesFalse(const ExecutionExpressionIR &predicate);
SljitNativeIntegerCompareOp SljitTypedExpressionTreeCompareOp(ExecutionExpressionBinaryOp op);
idx_t CountSljitTypedExpressionTreeNodes(const ExecutionExpressionIR &node);
void AddSljitTypedKnownValidSource(vector<idx_t> &known_valid_sources, idx_t source_index);
void CollectSljitTypedExpressionTreeReferences(const ExecutionExpressionIR &node, vector<idx_t> &known_valid_sources);
SljitTypedExpressionTreeFastPathPlan BuildSljitTypedExpressionTreeFastPathPlan(const ExecutionExpressionIR &root);
void CollectSljitTypedExpressionTreeTrueFacts(const ExecutionExpressionIR &node, vector<idx_t> &known_valid_sources);
void CollectSljitTypedExpressionTreeNotTrueFacts(const ExecutionExpressionIR &node, vector<idx_t> &known_valid_sources);
SljitTypedExpressionTreePlan BuildSljitTypedExpressionTreePlan(const ExecutionExpressionIR &root);

} // namespace duckdb
