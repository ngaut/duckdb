//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_typed_expression_plan.cpp
//
//
//===----------------------------------------------------------------------===//

#include "sljit_typed_expression_plan.hpp"

#include "sljit_native_plan.hpp"
#include "sljit_native_string_plan.hpp"
#include "sljit_string_test_runtime.hpp"

#include "duckdb/common/types/cast_helpers.hpp"
#include "duckdb/common/types/decimal.hpp"
#include "duckdb/common/types/string_type.hpp"
#include "duckdb/common/types/value.hpp"

#include <cstring>
#include <limits>

namespace duckdb {

static bool SljitTypedExpressionTreeIsDecimal64(const ExecutionExpressionIR &node) {
	return SljitTypedExpressionTreeValue(node).kind == SljitNativeIntegerKind::DECIMAL64;
}

//! An integer or a DECIMAL's raw integer: adds, subtracts and multiplies in integer registers
static bool SljitTypedExpressionTreeIsArithmeticNode(const ExecutionExpressionIR &node) {
	const auto value_class = SljitTypedExpressionTreeValueClass(node);
	return value_class == SljitTypedValueClass::INTEGER || value_class == SljitTypedValueClass::DECIMAL;
}

//! An integer or a DECIMAL, whose negation is the subtraction of its raw value from zero, or a DOUBLE, whose negation
//! flips its sign
static bool SljitTypedExpressionTreeIsNegatableNode(const ExecutionExpressionIR &node) {
	return SljitTypedExpressionTreeIsArithmeticNode(node) ||
	       SljitTypedExpressionTreeIs(node, SljitTypedValueClass::DOUBLE);
}

//! DuckDB adds, subtracts, multiplies and divides DOUBLEs with plain IEEE arithmetic that raises no error (the
//! expression IR lowers only an IEEE-bound division)
static bool SljitTypedExpressionTreeDoubleArithmeticSupported(const ExecutionExpressionIR &node) {
	switch (node.binary_op) {
	case ExecutionExpressionBinaryOp::ADD:
	case ExecutionExpressionBinaryOp::SUBTRACT:
	case ExecutionExpressionBinaryOp::MULTIPLY:
	case ExecutionExpressionBinaryOp::DIVIDE:
		break;
	default:
		return false;
	}
	return SljitTypedExpressionTreeIs(node, SljitTypedValueClass::DOUBLE) &&
	       SljitTypedExpressionTreeIs(*node.left, SljitTypedValueClass::DOUBLE) &&
	       SljitTypedExpressionTreeIs(*node.right, SljitTypedValueClass::DOUBLE);
}

bool SljitTypedExpressionTreeIsDateShift(const ExecutionExpressionIR &node) {
	if (node.kind != ExecutionExpressionIRKind::BINARY || !node.left || !node.right ||
	    node.return_type.id() != LogicalTypeId::DATE || node.physical_type != PhysicalType::INT32) {
		return false;
	}
	auto is_date = [](const ExecutionExpressionIR &operand) {
		return operand.return_type.id() == LogicalTypeId::DATE;
	};
	auto is_days = [](const ExecutionExpressionIR &operand) {
		const auto value = SljitTypedExpressionTreeValue(operand);
		return value.value_class == SljitTypedValueClass::INTEGER && value.kind == SljitNativeIntegerKind::INT32;
	};
	switch (node.binary_op) {
	case ExecutionExpressionBinaryOp::ADD:
		return (is_date(*node.left) && is_days(*node.right)) || (is_days(*node.left) && is_date(*node.right));
	case ExecutionExpressionBinaryOp::SUBTRACT:
		return is_date(*node.left) && is_days(*node.right);
	default:
		return false;
	}
}

//! Values a comparison orders: signed integers of one register kind, or DOUBLEs in DuckDB's order (a NaN above every
//! other value and equal to every other NaN)
static bool SljitTypedExpressionTreeComparable(const ExecutionExpressionIR &left, const ExecutionExpressionIR &right) {
	const auto value_class = SljitTypedExpressionTreeValueClass(left);
	return (value_class == SljitTypedValueClass::INTEGER || value_class == SljitTypedValueClass::DECIMAL ||
	        value_class == SljitTypedValueClass::ORDERED || value_class == SljitTypedValueClass::DOUBLE) &&
	       SljitTypedExpressionTreeSameValue(left, right);
}

static bool SljitTypedExpressionTreeDecimalBinaryHasRawSemantics(const ExecutionExpressionIR &node) {
	if (!node.left || !node.right) {
		return false;
	}
	const auto left_decimal = SljitTypedExpressionTreeIs(*node.left, SljitTypedValueClass::DECIMAL);
	const auto right_decimal = SljitTypedExpressionTreeIs(*node.right, SljitTypedValueClass::DECIMAL);
	if (!left_decimal && !right_decimal) {
		return true;
	}
	if (left_decimal != right_decimal) {
		return false;
	}
	switch (node.binary_op) {
	case ExecutionExpressionBinaryOp::ADD:
	case ExecutionExpressionBinaryOp::SUBTRACT: {
		// A narrow DECIMAL128 sum is admitted together with its same-scale magnitude proof.
		if (SljitTypedExpressionTreeIsNarrowDecimal128Node(node)) {
			return true;
		}
		int64_t result_min;
		int64_t result_max;
		return SljitTypedExpressionTreeIsDecimal64(node) &&
		       DecimalType::GetScale(node.return_type) == DecimalType::GetScale(node.left->return_type) &&
		       DecimalType::GetScale(node.return_type) == DecimalType::GetScale(node.right->return_type) &&
		       TryGetSljitTypedExpressionTreeDecimal64Range(node.return_type, result_min, result_max);
	}
	case ExecutionExpressionBinaryOp::MULTIPLY: {
		int64_t result_min;
		int64_t result_max;
		return SljitTypedExpressionTreeIsDecimal64(node) &&
		       DecimalType::GetScale(node.return_type) ==
		           DecimalType::GetScale(node.left->return_type) + DecimalType::GetScale(node.right->return_type) &&
		       TryGetSljitTypedExpressionTreeDecimal64Range(node.return_type, result_min, result_max);
	}
	case ExecutionExpressionBinaryOp::COMPARE_EQUAL:
	case ExecutionExpressionBinaryOp::COMPARE_NOTEQUAL:
	case ExecutionExpressionBinaryOp::COMPARE_LESSTHAN:
	case ExecutionExpressionBinaryOp::COMPARE_GREATERTHAN:
	case ExecutionExpressionBinaryOp::COMPARE_LESSTHANOREQUALTO:
	case ExecutionExpressionBinaryOp::COMPARE_GREATERTHANOREQUALTO:
		return SljitTypedExpressionTreeIs(node, SljitTypedValueClass::BOOLEAN) &&
		       DecimalType::GetScale(node.left->return_type) == DecimalType::GetScale(node.right->return_type);
	default:
		return false;
	}
}

bool SljitTypedExpressionTreeReadsStrings(const ExecutionExpressionIR &node) {
	if (node.physical_type == PhysicalType::VARCHAR) {
		return true;
	}
	for (auto child : {node.left.get(), node.right.get(), node.else_node.get()}) {
		if (child && SljitTypedExpressionTreeReadsStrings(*child)) {
			return true;
		}
	}
	for (auto &child : node.children) {
		if (child && SljitTypedExpressionTreeReadsStrings(*child)) {
			return true;
		}
	}
	return false;
}

bool SljitStringMatch::ReadsStringHeaderOnly(const string &constant) const {
	switch (kind) {
	case SljitStringMatchKind::EQUALS:
		return constant.size() <= string_t::INLINE_LENGTH;
	case SljitStringMatchKind::STARTS_WITH:
	case SljitStringMatchKind::COMPARE:
		// a zero byte could not be told from the padding past a short string's end
		return constant.size() <= string_t::PREFIX_BYTES && constant.find('\0') == string::npos;
	default:
		return false;
	}
}

vector<int64_t> SljitStringMatch::HeaderWords(const string &constant) const {
	D_ASSERT(ReadsStringHeaderOnly(constant));
	switch (kind) {
	case SljitStringMatchKind::EQUALS: {
		const string_t value(constant.data(), NumericCast<uint32_t>(constant.size()));
		const auto words = const_data_ptr_cast(&value);
		return {Load<int64_t>(words), Load<int64_t>(words + sizeof(int64_t))};
	}
	case SljitStringMatchKind::STARTS_WITH: {
		data_t value[sizeof(int64_t)] = {};
		data_t mask[sizeof(int64_t)] = {};
		memcpy(value + sizeof(uint32_t), constant.data(), constant.size());
		memset(mask + sizeof(uint32_t), 0xFF, constant.size());
		return {Load<int64_t>(value), Load<int64_t>(mask)};
	}
	case SljitStringMatchKind::COMPARE: {
		uint64_t key = 0;
		for (auto byte : constant) {
			key = (key << 8) | static_cast<unsigned char>(byte);
		}
		return {static_cast<int64_t>((key << 32) | constant.size())};
	}
	default:
		throw InternalException("SLJIT string match is not decided by a string_t alone");
	}
}

int64_t SljitStringMatch::OrderLengthBound(const string &constant) const {
	const bool or_equal = compare_op == SljitNativeIntegerCompareOp::LESS_THAN_OR_EQUAL ||
	                      compare_op == SljitNativeIntegerCompareOp::GREATER_THAN;
	return NumericCast<int64_t>(constant.size()) + (or_equal ? 1 : 0);
}

int64_t SljitStringMatch::OrderKey(const string &constant, idx_t begin) const {
	D_ASSERT(kind == SljitStringMatchKind::COMPARE);
	uint64_t key = 0;
	for (idx_t byte_idx = begin; byte_idx < begin + sizeof(key); byte_idx++) {
		key = (key << 8) | (byte_idx < constant.size() ? static_cast<unsigned char>(constant[byte_idx]) : 0);
	}
	return static_cast<int64_t>(key);
}

vector<int64_t> SljitStringMatch::RowTestWords() const {
	vector<int64_t> result;
	auto add_fragment = [&](idx_t start, idx_t length) {
		for (idx_t byte_idx = start; byte_idx < start + MinValue<idx_t>(length, 2); byte_idx++) {
			result.push_back(SljitStringSearchWord(pattern->value[byte_idx]));
		}
	};
	if (kind == SljitStringMatchKind::CONTAINS && pattern && !pattern->value.empty()) {
		add_fragment(0, pattern->value.size());
	} else if (kind == SljitStringMatchKind::LIKE && pattern) {
		auto &fragments = pattern->like_fragments;
		const idx_t end = fragments.size() - (pattern->like_anchor_end && !fragments.empty());
		for (idx_t idx = pattern->like_anchor_start; idx < end; idx++) {
			add_fragment(fragments[idx].start, fragments[idx].length);
		}
	}
	for (auto &constant : constants) {
		if (ReadsStringHeaderOnly(constant)) {
			for (auto word : HeaderWords(constant)) {
				result.push_back(word);
			}
		} else if (kind == SljitStringMatchKind::COMPARE) {
			result.push_back(OrderKey(constant, string_t::PREFIX_BYTES));
		}
	}
	return result;
}

bool SljitStringMatch::HasValueAtNullRow() const {
	return ReadsStringHeaderOnly() || kind == SljitStringMatchKind::COMPARE;
}

bool SljitStringMatch::ReadsStringHeaderOnly() const {
	for (auto &constant : constants) {
		if (!ReadsStringHeaderOnly(constant)) {
			return false;
		}
	}
	return true;
}

bool SljitStringMatch::Matches(const string_t &value) const {
	const auto data = value.GetData();
	const auto size = value.GetSize();
	switch (kind) {
	case SljitStringMatchKind::CONTAINS:
		return pattern->value.empty() || SljitNativeStringContainsConstant(data, size, pattern.get());
	case SljitStringMatchKind::LIKE:
		return SljitNativeStringLikePercentOnly(data, size, pattern.get());
	case SljitStringMatchKind::COMPARE: {
		const auto order = SljitNativeStringCompareConstant(data, size, pattern.get());
		switch (compare_op) {
		case SljitNativeIntegerCompareOp::LESS_THAN:
			return order < 0;
		case SljitNativeIntegerCompareOp::GREATER_THAN:
			return order > 0;
		case SljitNativeIntegerCompareOp::LESS_THAN_OR_EQUAL:
			return order <= 0;
		case SljitNativeIntegerCompareOp::GREATER_THAN_OR_EQUAL:
			return order >= 0;
		default:
			throw InternalException("SLJIT string COMPARE match without an order");
		}
	}
	default:
		break;
	}
	for (auto &constant : constants) {
		const auto length = constant.size();
		switch (kind) {
		case SljitStringMatchKind::EQUALS:
			if (size == length && memcmp(data, constant.data(), length) == 0) {
				return true;
			}
			break;
		case SljitStringMatchKind::STARTS_WITH:
			if (size >= length && memcmp(data, constant.data(), length) == 0) {
				return true;
			}
			break;
		default:
			if (size >= length && memcmp(data + size - length, constant.data(), length) == 0) {
				return true;
			}
			break;
		}
	}
	return false;
}

static bool SljitStringMatchIsAscii(const string &value) {
	for (auto character : value) {
		if (static_cast<unsigned char>(character) >= 0x80) {
			return false;
		}
	}
	return true;
}

//! The string a match tests: a VARCHAR column, or the first n characters of one (substring(s, 1, n)), which equal a
//! constant of n ASCII bytes exactly when the column starts with it
static bool TryReadSljitStringMatchSubject(const ExecutionExpressionIR &node, SljitStringMatch &match,
                                           idx_t &substring_length) {
	if (node.kind == ExecutionExpressionIRKind::REFERENCE && node.return_type.id() == LogicalTypeId::VARCHAR) {
		match.kind = SljitStringMatchKind::EQUALS;
		match.source_index = node.ref_index;
		return true;
	}
	if (TryReadNativeStringSubstringReference(node, match.source_index, substring_length)) {
		match.kind = SljitStringMatchKind::STARTS_WITH;
		return true;
	}
	return false;
}

//! Adds a constant the subject is compared with; a NULL one marks the list
static bool TryAddSljitStringMatchConstant(const ExecutionExpressionIR &node, SljitStringMatch &match,
                                           idx_t substring_length, bool copy_constants) {
	if (node.kind != ExecutionExpressionIRKind::CONSTANT || node.return_type.id() != LogicalTypeId::VARCHAR) {
		return false;
	}
	if (node.constant.IsNull()) {
		match.list_has_null = true;
		return true;
	}
	auto &constant = StringValue::Get(node.constant);
	if (match.kind == SljitStringMatchKind::STARTS_WITH &&
	    (constant.size() != substring_length || !SljitStringMatchIsAscii(constant))) {
		return false;
	}
	match.constant_count++;
	if (copy_constants) {
		match.constants.push_back(constant);
	}
	return true;
}

//! A search of a VARCHAR column: contains(column, constant), column LIKE a pattern holding no '_', or an ordering
//! comparison of the column with an ASCII constant, the pattern no longer than SLJIT_STRING_SEARCH_MAX_BYTES
static bool TryReadSljitStringSearch(const ExecutionExpressionIR &node, SljitStringMatch &match, bool copy_constants) {
	string constant;
	if (TryReadNativeStringMatchConstant(node, ExecutionExpressionIntrinsicKind::STRING_CONTAINS, match.source_index,
	                                     constant)) {
		match.kind = SljitStringMatchKind::CONTAINS;
	} else if (TryReadNativeStringMatchConstant(node, ExecutionExpressionIntrinsicKind::STRING_LIKE, match.source_index,
	                                            constant) &&
	           SljitNativeLikePatternIsPercentOnly(constant)) {
		match.kind = SljitStringMatchKind::LIKE;
	} else if (TryReadNativeStringCompareConstant(node, match.compare_op, match.source_index, constant) &&
	           match.compare_op != SljitNativeIntegerCompareOp::EQUAL &&
	           match.compare_op != SljitNativeIntegerCompareOp::NOT_EQUAL) {
		match.kind = SljitStringMatchKind::COMPARE;
	} else {
		match = SljitStringMatch();
		return false;
	}
	if (constant.size() > SLJIT_STRING_SEARCH_MAX_BYTES) {
		match = SljitStringMatch();
		return false;
	}
	match.constant_count = 1;
	if (copy_constants) {
		match.constants.push_back(constant);
		match.pattern = make_shared_ptr<SljitNativeStringConstant>(std::move(constant));
	}
	return true;
}

static bool TryReadSljitStringMatch(const ExecutionExpressionIR &node, SljitStringMatch &match, bool copy_constants);

bool TryReadSljitStringMatch(const ExecutionExpressionIR &node, SljitStringMatch &match) {
	return TryReadSljitStringMatch(node, match, true);
}

bool TryReadSljitStringMatchShape(const ExecutionExpressionIR &node, SljitStringMatch &match) {
	return TryReadSljitStringMatch(node, match, false);
}

static bool TryReadSljitStringMatch(const ExecutionExpressionIR &node, SljitStringMatch &match, bool copy_constants) {
	match = SljitStringMatch();
	if (node.return_type.id() != LogicalTypeId::BOOLEAN) {
		return false;
	}
	if (TryReadSljitStringSearch(node, match, copy_constants)) {
		return true;
	}
	idx_t substring_length = 0;
	switch (node.kind) {
	case ExecutionExpressionIRKind::BINARY: {
		if ((node.binary_op != ExecutionExpressionBinaryOp::COMPARE_EQUAL &&
		     node.binary_op != ExecutionExpressionBinaryOp::COMPARE_NOTEQUAL) ||
		    !node.left || !node.right) {
			return false;
		}
		match.negated = node.binary_op == ExecutionExpressionBinaryOp::COMPARE_NOTEQUAL;
		const bool subject_left = TryReadSljitStringMatchSubject(*node.left, match, substring_length);
		if (!subject_left && !TryReadSljitStringMatchSubject(*node.right, match, substring_length)) {
			return false;
		}
		// a comparison with NULL is NULL at every row: a match of no constant whose miss is NULL
		if (!TryAddSljitStringMatchConstant(subject_left ? *node.right : *node.left, match, substring_length,
		                                    copy_constants)) {
			return false;
		}
		break;
	}
	case ExecutionExpressionIRKind::CONJUNCTION:
		// an OR of matches of one kind on one column, none negated, is the match of all their constants (DuckDB writes
		// a short IN list so)
		if (node.conjunction_op != ExecutionExpressionConjunctionOp::OR || node.children.size() < 2) {
			return false;
		}
		for (idx_t child_idx = 0; child_idx < node.children.size(); child_idx++) {
			SljitStringMatch child;
			if (!TryReadSljitStringMatch(*node.children[child_idx], child, copy_constants) ||
			    !child.TestsConstantList() || child.negated ||
			    (child_idx > 0 && (child.kind != match.kind || child.source_index != match.source_index)) ||
			    match.constant_count + child.constant_count > SLJIT_STRING_MATCH_MAX_CONSTANTS) {
				return false;
			}
			match.kind = child.kind;
			match.source_index = child.source_index;
			match.list_has_null = match.list_has_null || child.list_has_null;
			match.constant_count += child.constant_count;
			match.constants.insert(match.constants.end(), child.constants.begin(), child.constants.end());
		}
		break;
	case ExecutionExpressionIRKind::UNARY:
		// NOT of a match is the match negated: NULL stays NULL
		if (node.unary_op != ExecutionExpressionUnaryOp::NOT || !node.left ||
		    !TryReadSljitStringMatch(*node.left, match, copy_constants)) {
			return false;
		}
		match.negated = !match.negated;
		break;
	case ExecutionExpressionIRKind::IN_LIST:
		if (node.children.size() < 2 || node.children.size() > SLJIT_STRING_MATCH_MAX_CONSTANTS + 1 ||
		    !TryReadSljitStringMatchSubject(*node.children[0], match, substring_length)) {
			return false;
		}
		match.negated = node.not_in;
		for (idx_t child_idx = 1; child_idx < node.children.size(); child_idx++) {
			if (!TryAddSljitStringMatchConstant(*node.children[child_idx], match, substring_length, copy_constants)) {
				return false;
			}
		}
		break;
	case ExecutionExpressionIRKind::INTRINSIC:
		// prefix() and suffix() of a NULL constant are NULL at every row too
		if ((node.intrinsic != ExecutionExpressionIntrinsicKind::STRING_PREFIX &&
		     node.intrinsic != ExecutionExpressionIntrinsicKind::STRING_SUFFIX) ||
		    node.children.size() != 2 || node.children[0]->kind != ExecutionExpressionIRKind::REFERENCE ||
		    node.children[0]->return_type.id() != LogicalTypeId::VARCHAR ||
		    !TryAddSljitStringMatchConstant(*node.children[1], match, substring_length, copy_constants)) {
			return false;
		}
		match.kind = node.intrinsic == ExecutionExpressionIntrinsicKind::STRING_PREFIX
		                 ? SljitStringMatchKind::STARTS_WITH
		                 : SljitStringMatchKind::ENDS_WITH;
		match.source_index = node.children[0]->ref_index;
		break;
	default:
		return false;
	}
	return true;
}

static bool TryReadSljitStringMatchFormulaNode(const ExecutionExpressionIR &node, SljitStringMatchFormula &formula,
                                               bool &has_source, idx_t &node_index) {
	node_index = formula.nodes.size();
	formula.nodes.emplace_back();
	SljitStringMatch match;
	if (TryReadSljitStringMatch(node, match)) {
		if (has_source && match.source_index != formula.source_index) {
			return false;
		}
		has_source = true;
		formula.source_index = match.source_index;
		formula.nodes[node_index].match = std::move(match);
		return true;
	}
	vector<reference<const ExecutionExpressionIR>> children;
	if (node.kind == ExecutionExpressionIRKind::CONJUNCTION) {
		formula.nodes[node_index].kind = node.conjunction_op == ExecutionExpressionConjunctionOp::AND
		                                     ? SljitStringMatchFormula::NodeKind::AND
		                                     : SljitStringMatchFormula::NodeKind::OR;
		for (auto &child : node.children) {
			children.push_back(*child);
		}
	} else if (node.kind == ExecutionExpressionIRKind::UNARY && node.unary_op == ExecutionExpressionUnaryOp::NOT &&
	           node.left) {
		formula.nodes[node_index].kind = SljitStringMatchFormula::NodeKind::NOT;
		children.push_back(*node.left);
	} else {
		return false;
	}
	for (auto &child : children) {
		idx_t child_index;
		if (!TryReadSljitStringMatchFormulaNode(child.get(), formula, has_source, child_index)) {
			return false;
		}
		formula.nodes[node_index].children.push_back(child_index);
	}
	return true;
}

bool TryReadSljitStringMatchFormula(const ExecutionExpressionIR &node, SljitStringMatchFormula &formula) {
	formula = SljitStringMatchFormula();
	bool has_source = false;
	idx_t node_index;
	return TryReadSljitStringMatchFormulaNode(node, formula, has_source, node_index) && has_source;
}

bool TryReadSljitStringMatchFormula(const ExecutionExpressionIR &root, idx_t begin, idx_t end,
                                    SljitStringMatchFormula &formula) {
	formula = SljitStringMatchFormula();
	formula.nodes.emplace_back();
	formula.nodes[0].kind = SljitStringMatchFormula::NodeKind::AND;
	bool has_source = false;
	for (idx_t child_idx = begin; child_idx < end; child_idx++) {
		idx_t child_index;
		if (!TryReadSljitStringMatchFormulaNode(*root.children[child_idx], formula, has_source, child_index)) {
			return false;
		}
		formula.nodes[0].children.push_back(child_index);
	}
	return has_source;
}

static SljitStringMatchTruth SljitStringMatchFormulaTruth(const SljitStringMatchFormula &formula, idx_t node_index,
                                                          const string_t &value, bool valid) {
	using Truth = SljitStringMatchTruth;
	auto &node = formula.nodes[node_index];
	switch (node.kind) {
	case SljitStringMatchFormula::NodeKind::MATCH:
		if (!valid) {
			return Truth::NULL_VALUE;
		}
		if (node.match.Matches(value)) {
			return node.match.negated ? Truth::FALSE_VALUE : Truth::TRUE_VALUE;
		}
		if (node.match.list_has_null) {
			return Truth::NULL_VALUE;
		}
		return node.match.negated ? Truth::TRUE_VALUE : Truth::FALSE_VALUE;
	case SljitStringMatchFormula::NodeKind::NOT: {
		auto child = SljitStringMatchFormulaTruth(formula, node.children[0], value, valid);
		return child == Truth::NULL_VALUE ? child : child == Truth::TRUE_VALUE ? Truth::FALSE_VALUE : Truth::TRUE_VALUE;
	}
	default: {
		// AND: FALSE decides, OR: TRUE decides; otherwise a NULL child makes it NULL
		const bool is_and = node.kind == SljitStringMatchFormula::NodeKind::AND;
		const auto deciding = is_and ? Truth::FALSE_VALUE : Truth::TRUE_VALUE;
		bool saw_null = false;
		for (auto child_index : node.children) {
			auto child = SljitStringMatchFormulaTruth(formula, child_index, value, valid);
			if (child == deciding) {
				return deciding;
			}
			saw_null = saw_null || child == Truth::NULL_VALUE;
		}
		return saw_null ? Truth::NULL_VALUE : is_and ? Truth::TRUE_VALUE : Truth::FALSE_VALUE;
	}
	}
}

SljitStringMatchTruth SljitStringMatchFormula::Truth(const string_t &value, bool valid) const {
	return SljitStringMatchFormulaTruth(*this, 0, value, valid);
}

bool TryReadSljitTypedExpressionTreeFloatCompareConstant(const ExecutionExpressionIR &node,
                                                         SljitTypedExpressionTreeFloatCompare &compare) {
	if (node.kind != ExecutionExpressionIRKind::BINARY ||
	    !SljitTypedExpressionTreeIs(node, SljitTypedValueClass::BOOLEAN) ||
	    !SljitTypedExpressionTreeComparisonSupported(node.binary_op) || !node.left || !node.right) {
		return false;
	}
	auto try_read = [&](const ExecutionExpressionIR &reference, const ExecutionExpressionIR &constant_node,
	                    bool constant_on_left) {
		const auto type = reference.physical_type;
		if (reference.kind != ExecutionExpressionIRKind::REFERENCE ||
		    (type != PhysicalType::DOUBLE && type != PhysicalType::FLOAT) ||
		    constant_node.kind != ExecutionExpressionIRKind::CONSTANT || constant_node.physical_type != type ||
		    constant_node.constant.IsNull()) {
			return false;
		}
		double constant = type == PhysicalType::DOUBLE ? constant_node.constant.GetValueUnsafe<double>()
		                                               : constant_node.constant.GetValueUnsafe<float>();
		const auto op = SljitTypedExpressionTreeCompareOp(node.binary_op);
		compare.source_index = reference.ref_index;
		compare.single_precision = type == PhysicalType::FLOAT;
		compare.op = constant_on_left ? FlipNativeIntegerCompareOp(op) : op;
		if (Value::IsNan(constant)) {
			// DuckDB orders NaN above every number and equal to itself: only NaN exceeds +inf, and no value is below
			// -inf, so a comparison with NaN is one with an infinity
			constant = std::numeric_limits<double>::infinity();
			switch (compare.op) {
			case SljitNativeIntegerCompareOp::EQUAL:
			case SljitNativeIntegerCompareOp::GREATER_THAN_OR_EQUAL:
				compare.op = SljitNativeIntegerCompareOp::GREATER_THAN;
				break;
			case SljitNativeIntegerCompareOp::NOT_EQUAL:
			case SljitNativeIntegerCompareOp::LESS_THAN:
				compare.op = SljitNativeIntegerCompareOp::LESS_THAN_OR_EQUAL;
				break;
			case SljitNativeIntegerCompareOp::LESS_THAN_OR_EQUAL:
				compare.op = SljitNativeIntegerCompareOp::GREATER_THAN_OR_EQUAL;
				constant = -constant;
				break;
			case SljitNativeIntegerCompareOp::GREATER_THAN:
				compare.op = SljitNativeIntegerCompareOp::LESS_THAN;
				constant = -constant;
				break;
			}
		}
		compare.constant = constant;
		return true;
	};
	if (try_read(*node.left, *node.right, false) || try_read(*node.right, *node.left, true)) {
		return true;
	}
	auto &left = *node.left;
	auto &right = *node.right;
	if (left.kind != ExecutionExpressionIRKind::REFERENCE || right.kind != ExecutionExpressionIRKind::REFERENCE ||
	    left.physical_type != PhysicalType::FLOAT || right.physical_type != PhysicalType::FLOAT) {
		return false;
	}
	compare.source_index = left.ref_index;
	compare.right_source_index = right.ref_index;
	compare.single_precision = true;
	compare.op = SljitTypedExpressionTreeCompareOp(node.binary_op);
	return true;
}

bool TryReadSljitTypedExpressionTreeInt128Compare(const ExecutionExpressionIR &node,
                                                  SljitTypedExpressionTreeInt128Compare &compare) {
	if (node.kind != ExecutionExpressionIRKind::BINARY ||
	    !SljitTypedExpressionTreeIs(node, SljitTypedValueClass::BOOLEAN) ||
	    !SljitTypedExpressionTreeComparisonSupported(node.binary_op) || !node.left || !node.right) {
		return false;
	}
	auto &left = *node.left;
	auto &right = *node.right;
	if (left.return_type != right.return_type || left.physical_type != right.physical_type) {
		return false;
	}
	compare.lower_words_decide = left.physical_type == PhysicalType::INT64;
	if (!compare.lower_words_decide && left.physical_type != PhysicalType::INT128) {
		return false;
	}
	//! the 128-bit column the operand reads, or nullptr
	auto read_column = [&](const ExecutionExpressionIR &operand) -> const ExecutionExpressionIR * {
		auto column = &operand;
		if (compare.lower_words_decide) {
			if (operand.kind != ExecutionExpressionIRKind::CAST || !operand.value_preserving_cast) {
				return nullptr;
			}
			column = operand.left.get();
		}
		const bool reads =
		    column->kind == ExecutionExpressionIRKind::REFERENCE && column->physical_type == PhysicalType::INT128;
		return reads ? column : nullptr;
	};
	const auto op = SljitTypedExpressionTreeCompareOp(node.binary_op);
	const auto left_column = read_column(left);
	const auto right_column = read_column(right);
	if (left_column && right_column) {
		compare.source_index = left_column->ref_index;
		compare.right_source_index = right_column->ref_index;
		compare.op = op;
		return true;
	}
	auto try_read = [&](const ExecutionExpressionIR *column, const ExecutionExpressionIR &constant,
	                    bool constant_on_left) {
		if (!column || constant.kind != ExecutionExpressionIRKind::CONSTANT || constant.constant.IsNull()) {
			return false;
		}
		compare.source_index = column->ref_index;
		compare.right_source_index = DConstants::INVALID_INDEX;
		compare.constant = compare.lower_words_decide ? hugeint_t(constant.constant.GetValueUnsafe<int64_t>())
		                                              : constant.constant.GetValueUnsafe<hugeint_t>();
		compare.op = constant_on_left ? FlipNativeIntegerCompareOp(op) : op;
		return true;
	};
	return try_read(left_column, right, false) || try_read(right_column, left, true);
}

static bool SljitTypedExpressionTreeDateYearSupported(const ExecutionExpressionIR &node) {
	return node.kind == ExecutionExpressionIRKind::INTRINSIC &&
	       node.intrinsic == ExecutionExpressionIntrinsicKind::DATE_YEAR &&
	       node.return_type.id() == LogicalTypeId::BIGINT && node.physical_type == PhysicalType::INT64 &&
	       node.children.size() == 1 && node.children[0] && node.children[0]->return_type.id() == LogicalTypeId::DATE &&
	       node.children[0]->physical_type == PhysicalType::INT32 &&
	       SljitTypedExpressionTreeIsSupported(*node.children[0]);
}

bool SljitTypedExpressionTreeReadsTable(const ExecutionExpressionIR &node) {
	if (node.kind != ExecutionExpressionIRKind::INTRINSIC || !node.table ||
	    node.table->value_type != node.physical_type || node.children.size() != 1 || !node.children[0]) {
		return false;
	}
	auto &column = *node.children[0];
	const auto value_class = SljitTypedExpressionTreeValueClass(node);
	// the table's index is the column's value, over its integer or DATE statistics
	return (value_class == SljitTypedValueClass::INTEGER || value_class == SljitTypedValueClass::DOUBLE ||
	        value_class == SljitTypedValueClass::ORDERED) &&
	       column.kind == ExecutionExpressionIRKind::REFERENCE &&
	       (SljitTypedExpressionTreeIs(column, SljitTypedValueClass::INTEGER) ||
	        column.return_type.id() == LogicalTypeId::DATE) &&
	       SljitTypedExpressionTreeIsSupported(column);
}

//! An INTEGER/BIGINT, or a DECIMAL64 of at most 15 digits or without fractional digits, to DOUBLE: DuckDB converts an
//! integer exactly or to the nearest double, and a decimal as `raw / 10^scale` whenever |raw| <= 2^53, which 15 digits
//! always are, or its scale is 0. A wider decimal's values reach the cast narrowed to 15 digits where its statistics
//! prove they fit (SljitNarrowStatsProvenDoubleCasts)
static bool SljitTypedExpressionTreeDoubleCastLogic(const ExecutionExpressionIR &node) {
	if (node.kind != ExecutionExpressionIRKind::CAST || !SljitTypedExpressionTreeCastExceptionBehaviorIsSafe(node) ||
	    !SljitTypedExpressionTreeIs(node, SljitTypedValueClass::DOUBLE) || !node.left) {
		return false;
	}
	auto &source = *node.left;
	const bool integer_source = SljitTypedExpressionTreeIs(source, SljitTypedValueClass::INTEGER);
	const bool decimal_source = SljitTypedExpressionTreeIsDecimal64(source) &&
	                            (DecimalType::GetWidth(source.return_type) <= SLJIT_EXACT_DOUBLE_DECIMAL_WIDTH ||
	                             DecimalType::GetScale(source.return_type) == 0);
	return (integer_source || decimal_source) && SljitTypedExpressionTreeIsSupported(source);
}

bool SljitTypedExpressionTreeIsNarrowSignedReference(const ExecutionExpressionIR &node) {
	if (node.kind != ExecutionExpressionIRKind::REFERENCE) {
		return false;
	}
	if (node.return_type.id() == LogicalTypeId::DECIMAL) {
		return node.physical_type == PhysicalType::INT16 || node.physical_type == PhysicalType::INT32;
	}
	return node.return_type.IsIntegral() &&
	       (node.physical_type == PhysicalType::INT8 || node.physical_type == PhysicalType::INT16);
}

//! A narrow signed column's sign-extending load: TINYINT/SMALLINT to an integer, or a DECIMAL stored in 16 or 32 bits
//! to the same-scale DECIMAL64, whose raw value is the same integer
bool SljitTypedExpressionTreeIsNarrowSourceWideningCast(const ExecutionExpressionIR &node) {
	if (node.kind != ExecutionExpressionIRKind::CAST || !SljitTypedExpressionTreeCastExceptionBehaviorIsSafe(node) ||
	    !node.left || !SljitTypedExpressionTreeIsNarrowSignedReference(*node.left)) {
		return false;
	}
	auto &source = *node.left;
	if (source.return_type.id() == LogicalTypeId::DECIMAL) {
		return SljitTypedExpressionTreeIsDecimal64(node) &&
		       DecimalType::GetScale(node.return_type) == DecimalType::GetScale(source.return_type);
	}
	return SljitTypedExpressionTreeIs(node, SljitTypedValueClass::INTEGER);
}

static bool SljitTypedExpressionTreeNarrowDecimal128CastLogic(const ExecutionExpressionIR &node) {
	// A same-scale cast into a narrow DECIMAL128 (the binder's DECIMAL64 -> DECIMAL128 widening for +/-) keeps the
	// exact value, proven to fit INT64, in its 64-bit register, so it is a passthrough that cannot round or overflow.
	return node.kind == ExecutionExpressionIRKind::CAST && node.left &&
	       SljitTypedExpressionTreeIsNarrowDecimal128Node(node) && SljitTypedExpressionTreeIsSupported(*node.left);
}

static bool SljitTypedExpressionTreeIsIntegralNode(const ExecutionExpressionIR &node) {
	const auto value_class = SljitTypedExpressionTreeValueClass(node);
	return value_class == SljitTypedValueClass::INTEGER || value_class == SljitTypedValueClass::MOVED_INTEGER;
}

static bool SljitTypedExpressionTreeIsUnsignedKind(SljitNativeIntegerKind kind) {
	return kind == SljitNativeIntegerKind::UINT8 || kind == SljitNativeIntegerKind::UINT16 ||
	       kind == SljitNativeIntegerKind::UINT32 || kind == SljitNativeIntegerKind::UINT64;
}

bool TryGetSljitTypedExpressionTreeIntegralCompression(const ExecutionExpressionIR &node,
                                                       SljitTypedExpressionTreeIntegralCompression &compression) {
	if (node.kind != ExecutionExpressionIRKind::INTRINSIC ||
	    (node.intrinsic != ExecutionExpressionIntrinsicKind::INTEGRAL_COMPRESS &&
	     node.intrinsic != ExecutionExpressionIntrinsicKind::INTEGRAL_DECOMPRESS) ||
	    node.children.size() != 2 || !node.children[0] || !node.children[1]) {
		return false;
	}
	auto &value = *node.children[0];
	auto &minimum = *node.children[1];
	if (!SljitTypedExpressionTreeIsIntegralNode(node) || !SljitTypedExpressionTreeIsIntegralNode(value) ||
	    minimum.kind != ExecutionExpressionIRKind::CONSTANT || minimum.constant.IsNull() ||
	    !SljitTypedExpressionTreeIsSupported(value)) {
		return false;
	}
	compression.compress = node.intrinsic == ExecutionExpressionIntrinsicKind::INTEGRAL_COMPRESS;
	// the minimum has the type of the uncompressed value, the compressed one an unsigned type
	auto &uncompressed = compression.compress ? value : node;
	auto &compressed = compression.compress ? node : value;
	if (!SljitTypedExpressionTreeSameValue(uncompressed, minimum) ||
	    !SljitTypedExpressionTreeIsUnsignedKind(SljitTypedExpressionTreeValue(compressed).kind)) {
		return false;
	}
	compression.minimum = SljitTypedExpressionTreeConstantValue(minimum);
	return true;
}

//! The values of an integral kind as signed 64-bit integers: a UBIGINT's register holds the bits of values past
//! INT64_MAX, so as a target it takes only the values a signed register holds
static void GetSljitTypedExpressionTreeIntegralRange(SljitNativeIntegerKind kind, int64_t &min, int64_t &max) {
	switch (kind) {
	case SljitNativeIntegerKind::INT8:
		min = NumericLimits<int8_t>::Minimum();
		max = NumericLimits<int8_t>::Maximum();
		return;
	case SljitNativeIntegerKind::INT16:
		min = NumericLimits<int16_t>::Minimum();
		max = NumericLimits<int16_t>::Maximum();
		return;
	case SljitNativeIntegerKind::INT32:
		min = NumericLimits<int32_t>::Minimum();
		max = NumericLimits<int32_t>::Maximum();
		return;
	case SljitNativeIntegerKind::UINT8:
		min = 0;
		max = NumericLimits<uint8_t>::Maximum();
		return;
	case SljitNativeIntegerKind::UINT16:
		min = 0;
		max = NumericLimits<uint16_t>::Maximum();
		return;
	case SljitNativeIntegerKind::UINT32:
		min = 0;
		max = NumericLimits<uint32_t>::Maximum();
		return;
	case SljitNativeIntegerKind::UINT64:
		min = 0;
		max = NumericLimits<int64_t>::Maximum();
		return;
	default:
		min = NumericLimits<int64_t>::Minimum();
		max = NumericLimits<int64_t>::Maximum();
		return;
	}
}

bool TryGetSljitTypedExpressionTreeCastCheck(const ExecutionExpressionIR &node,
                                             SljitTypedExpressionTreeCastCheck &check) {
	check = SljitTypedExpressionTreeCastCheck();
	if (node.kind != ExecutionExpressionIRKind::CAST || !node.left || !SljitTypedExpressionTreeIsIntegralNode(node) ||
	    !SljitTypedExpressionTreeIsIntegralNode(*node.left)) {
		return false;
	}
	if (node.value_preserving_cast) {
		return true;
	}
	const auto source_kind = SljitTypedExpressionTreeValue(*node.left).kind;
	if (source_kind == SljitNativeIntegerKind::UINT64) {
		// a UBIGINT past INT64_MAX is no signed 64-bit integer the check could compare
		return false;
	}
	int64_t source_min;
	int64_t source_max;
	GetSljitTypedExpressionTreeIntegralRange(source_kind, source_min, source_max);
	GetSljitTypedExpressionTreeIntegralRange(SljitTypedExpressionTreeValue(node).kind, check.min, check.max);
	check.check_min = check.min > source_min;
	check.check_max = check.max < source_max;
	return true;
}

//! A cast between integral types: the source's register holds the value the target type stores, so the cast only
//! checks that it lies in the target type's range (SljitTypedExpressionTreeCastCheck), where DuckDB's cast fails
static bool SljitTypedExpressionTreeIntegralCastLogic(const ExecutionExpressionIR &node) {
	SljitTypedExpressionTreeCastCheck check;
	if (node.try_cast || !TryGetSljitTypedExpressionTreeCastCheck(node, check) ||
	    !SljitTypedExpressionTreeIsSupported(*node.left)) {
		return false;
	}
	// a cast that may fail raises DuckDB's cast error, which the expression IR records
	return check.Checks() ? node.exception_behavior == ExecutionExpressionExceptionKind::CAST
	                      : SljitTypedExpressionTreeCastExceptionBehaviorIsSafe(node);
}

bool TryGetSljitTypedExpressionTreeDecimalCast(const ExecutionExpressionIR &node,
                                               SljitTypedExpressionTreeDecimalCast &cast) {
	cast = SljitTypedExpressionTreeDecimalCast();
	if (node.kind != ExecutionExpressionIRKind::CAST || !node.left ||
	    !SljitTypedExpressionTreeCastExceptionBehaviorIsSafe(node)) {
		return false;
	}
	auto &source = *node.left;
	if (SljitTypedExpressionTreeIsNarrowDecimal128Node(node)) {
		// the narrow bound proves the scaled raw value a 64-bit integer: the cast cannot fail
		uint64_t source_bound;
		uint8_t source_scale;
		if (!TryGetSljitTypedExpressionTreeRawBound(source, source_bound, source_scale)) {
			return false;
		}
		cast.factor = NumericHelper::POWERS_OF_TEN[DecimalType::GetScale(node.return_type) - source_scale];
		return true;
	}
	if (!SljitTypedExpressionTreeIsDecimal64(node)) {
		return false;
	}
	const auto source_kind = SljitTypedExpressionTreeValue(source).kind;
	uint8_t source_scale = 0;
	int64_t source_min;
	int64_t source_max;
	if (source_kind == SljitNativeIntegerKind::DECIMAL64) {
		source_scale = DecimalType::GetScale(source.return_type);
		if (!TryGetSljitTypedExpressionTreeDecimal64Range(source.return_type, source_min, source_max)) {
			return false;
		}
	} else if (SljitTypedExpressionTreeIsIntegralNode(source) && source_kind != SljitNativeIntegerKind::UINT64) {
		GetSljitTypedExpressionTreeIntegralRange(source_kind, source_min, source_max);
	} else {
		return false;
	}
	const auto target_scale = DecimalType::GetScale(node.return_type);
	if (source_scale > target_scale) {
		return false;
	}
	const auto scale_difference = target_scale - source_scale;
	cast.factor = NumericHelper::POWERS_OF_TEN[scale_difference];
	if (node.value_preserving_cast) {
		return true;
	}
	// TryCastToDecimal and DecimalScaleUpCheckOperator reject |raw| >= 10^(target width - scale difference)
	const auto limit = NumericHelper::POWERS_OF_TEN[DecimalType::GetWidth(node.return_type) - scale_difference];
	cast.check.min = 1 - limit;
	cast.check.max = limit - 1;
	cast.check.check_min = source_min < cast.check.min;
	cast.check.check_max = source_max > cast.check.max;
	return true;
}

bool TryGetSljitTypedExpressionTreeCastRangeCheck(const ExecutionExpressionIR &node,
                                                  SljitTypedExpressionTreeCastCheck &check) {
	SljitTypedExpressionTreeDecimalCast decimal_cast;
	if (TryGetSljitTypedExpressionTreeDecimalCast(node, decimal_cast)) {
		check = decimal_cast.check;
		return true;
	}
	return TryGetSljitTypedExpressionTreeCastCheck(node, check);
}

static bool SljitTypedExpressionTreeDecimalCastLogic(const ExecutionExpressionIR &node) {
	SljitTypedExpressionTreeDecimalCast cast;
	if (node.try_cast || !TryGetSljitTypedExpressionTreeDecimalCast(node, cast) ||
	    !SljitTypedExpressionTreeIsSupported(*node.left)) {
		return false;
	}
	// a cast that may fail raises DuckDB's cast error, which the expression IR records
	return !cast.check.Checks() || node.exception_behavior == ExecutionExpressionExceptionKind::CAST;
}

bool SljitTypedExpressionTreeValueCastSupported(const ExecutionExpressionIR &node) {
	return SljitTypedExpressionTreeIntegralCastLogic(node) || SljitTypedExpressionTreeDoubleCastLogic(node) ||
	       SljitTypedExpressionTreeIsNarrowSourceWideningCast(node) || SljitTypedExpressionTreeDecimalCastLogic(node) ||
	       SljitTypedExpressionTreeNarrowDecimal128CastLogic(node);
}

bool SljitTypedExpressionTreeConstantDivisorReductionSupported(const ExecutionExpressionIR &node) {
	if (node.kind != ExecutionExpressionIRKind::BINARY ||
	    (node.binary_op != ExecutionExpressionBinaryOp::MODULO &&
	     node.binary_op != ExecutionExpressionBinaryOp::INTEGER_DIVIDE) ||
	    !node.left || !node.right) {
		return false;
	}
	if (!SljitTypedExpressionTreeIs(node, SljitTypedValueClass::INTEGER) ||
	    !SljitTypedExpressionTreeSameValue(node, *node.left) || !SljitTypedExpressionTreeSameValue(node, *node.right)) {
		return false;
	}
	auto &divisor = *node.right;
	if (divisor.kind != ExecutionExpressionIRKind::CONSTANT || divisor.constant.IsNull()) {
		return false;
	}
	// Require a constant divisor >= 2. That is the range where the signed magic-multiply strength reduction (shared by
	// modulo and truncating integer division) is well-defined, and it rules out both undefined division inputs (zero
	// divisor, and -1 with INT_MIN dividend).
	const int64_t divisor_value = SljitTypedExpressionTreeIntegerKind(divisor) == SljitNativeIntegerKind::INT32
	                                  ? static_cast<int64_t>(divisor.constant.GetValueUnsafe<int32_t>())
	                                  : divisor.constant.GetValueUnsafe<int64_t>();
	if (divisor_value < 2) {
		return false;
	}
	return SljitTypedExpressionTreeIsSupported(*node.left);
}

bool SljitTypedExpressionTreeIsSupported(const ExecutionExpressionIR &node) {
	SljitStringMatch string_match;
	if (TryReadSljitStringMatchShape(node, string_match)) {
		return true;
	}
	switch (node.kind) {
	case ExecutionExpressionIRKind::REFERENCE:
	case ExecutionExpressionIRKind::CONSTANT:
		return !SljitTypedExpressionTreeIs(node, SljitTypedValueClass::NONE);
	case ExecutionExpressionIRKind::CAST:
		return SljitTypedExpressionTreeValueCastSupported(node);
	case ExecutionExpressionIRKind::UNARY:
		if (!node.left) {
			return false;
		}
		switch (node.unary_op) {
		case ExecutionExpressionUnaryOp::NOT:
			return SljitTypedExpressionTreeIs(node, SljitTypedValueClass::BOOLEAN) &&
			       SljitTypedExpressionTreeIs(*node.left, SljitTypedValueClass::BOOLEAN) &&
			       SljitTypedExpressionTreeIsSupported(*node.left);
		case ExecutionExpressionUnaryOp::IS_NULL:
		case ExecutionExpressionUnaryOp::IS_NOT_NULL:
			return SljitTypedExpressionTreeIs(node, SljitTypedValueClass::BOOLEAN) &&
			       (SljitTypedExpressionTreeIsValidityRead(node) || SljitTypedExpressionTreeIsSupported(*node.left));
		case ExecutionExpressionUnaryOp::NEGATE:
			return SljitTypedExpressionTreeIsNegatableNode(node) && node.left->return_type == node.return_type &&
			       SljitTypedExpressionTreeIsSupported(*node.left);
		default:
			return false;
		}
	case ExecutionExpressionIRKind::BINARY:
		if (!node.left || !node.right) {
			return false;
		}
		{
			SljitTypedExpressionTreeFloatCompare float_compare;
			SljitTypedExpressionTreeInt128Compare int128_compare;
			if (TryReadSljitTypedExpressionTreeFloatCompareConstant(node, float_compare) ||
			    TryReadSljitTypedExpressionTreeInt128Compare(node, int128_compare)) {
				return true;
			}
		}
		if (SljitTypedExpressionTreeComparisonSupported(node.binary_op)) {
			return SljitTypedExpressionTreeIs(node, SljitTypedValueClass::BOOLEAN) &&
			       SljitTypedExpressionTreeComparable(*node.left, *node.right) &&
			       SljitTypedExpressionTreeDecimalBinaryHasRawSemantics(node) &&
			       SljitTypedExpressionTreeIsSupported(*node.left) && SljitTypedExpressionTreeIsSupported(*node.right);
		}
		if (SljitTypedExpressionTreeConstantDivisorReductionSupported(node)) {
			return true;
		}
		if (SljitTypedExpressionTreeIsDateShift(node)) {
			return SljitTypedExpressionTreeIsSupported(*node.left) && SljitTypedExpressionTreeIsSupported(*node.right);
		}
		if (SljitTypedExpressionTreeDoubleArithmeticSupported(node)) {
			return SljitTypedExpressionTreeIsSupported(*node.left) && SljitTypedExpressionTreeIsSupported(*node.right);
		}
		return SljitTypedExpressionTreeIsArithmeticNode(node) && SljitTypedExpressionTreeSameValue(node, *node.left) &&
		       SljitTypedExpressionTreeSameValue(node, *node.right) &&
		       SljitExpressionTreeBinaryOpSupported(node.binary_op) &&
		       SljitTypedExpressionTreeDecimalBinaryHasRawSemantics(node) &&
		       SljitTypedExpressionTreeIsSupported(*node.left) && SljitTypedExpressionTreeIsSupported(*node.right);
	case ExecutionExpressionIRKind::CONJUNCTION:
		if (!SljitTypedExpressionTreeIs(node, SljitTypedValueClass::BOOLEAN) || node.children.empty()) {
			return false;
		}
		for (auto &child : node.children) {
			if (!child || !SljitTypedExpressionTreeIs(*child, SljitTypedValueClass::BOOLEAN) ||
			    !SljitTypedExpressionTreeIsSupported(*child)) {
				return false;
			}
		}
		return true;
	case ExecutionExpressionIRKind::COALESCE:
		if (node.children.empty()) {
			return false;
		}
		for (auto &child : node.children) {
			if (!child || !SljitTypedExpressionTreeSameValue(node, *child) ||
			    !SljitTypedExpressionTreeIsSupported(*child)) {
				return false;
			}
		}
		return true;
	case ExecutionExpressionIRKind::CASE:
		if (!node.else_node || node.children.empty() || node.children.size() % 2 != 0 ||
		    !SljitTypedExpressionTreeSameValue(node, *node.else_node) ||
		    !SljitTypedExpressionTreeIsSupported(*node.else_node)) {
			return false;
		}
		for (idx_t child_idx = 0; child_idx < node.children.size(); child_idx += 2) {
			auto &condition = node.children[child_idx];
			auto &value = node.children[child_idx + 1];
			if (!condition || !value || !SljitTypedExpressionTreeIs(*condition, SljitTypedValueClass::BOOLEAN) ||
			    !SljitTypedExpressionTreeSameValue(node, *value) || !SljitTypedExpressionTreeIsSupported(*condition) ||
			    !SljitTypedExpressionTreeIsSupported(*value)) {
				return false;
			}
		}
		return true;
	case ExecutionExpressionIRKind::INTRINSIC: {
		SljitTypedExpressionTreeIntegralCompression compression;
		return SljitTypedExpressionTreeDateYearSupported(node) ||
		       TryGetSljitTypedExpressionTreeIntegralCompression(node, compression) ||
		       SljitTypedExpressionTreeReadsTable(node);
	}
	default:
		return false;
	}
}

bool SljitTypedExpressionTreeIsValidityRead(const ExecutionExpressionIR &node) {
	return node.kind == ExecutionExpressionIRKind::UNARY &&
	       (node.unary_op == ExecutionExpressionUnaryOp::IS_NULL ||
	        node.unary_op == ExecutionExpressionUnaryOp::IS_NOT_NULL) &&
	       node.left && node.left->kind == ExecutionExpressionIRKind::REFERENCE;
}

bool SljitTypedExpressionTreeFastPathSupported(const ExecutionExpressionIR &node) {
	if (SljitTypedExpressionTreeIsValidityRead(node)) {
		return SljitTypedExpressionTreeIsSupported(node);
	}
	// the fast emitters test a string source in place; a NULL list item makes a miss NULL, which they cannot give
	SljitStringMatch string_match;
	if (TryReadSljitStringMatchShape(node, string_match)) {
		return !string_match.list_has_null;
	}
	if (node.kind == ExecutionExpressionIRKind::INTRINSIC) {
		if (SljitTypedExpressionTreeReadsTable(node)) {
			return SljitTypedExpressionTreeFastPathSupported(*node.children[0]);
		}
		SljitTypedExpressionTreeIntegralCompression compression;
		if (TryGetSljitTypedExpressionTreeIntegralCompression(node, compression)) {
			return SljitTypedExpressionTreeFastPathSupported(*node.children[0]);
		}
		return false;
	}
	if (node.kind == ExecutionExpressionIRKind::CONSTANT && node.constant.IsNull()) {
		return false;
	}
	if (SljitTypedExpressionTreeIsNarrowSourceWideningCast(node)) {
		return true;
	}
	{
		// the fast emitters compare a floating-point or 128-bit source in place; the source itself is no fast value
		SljitTypedExpressionTreeFloatCompare float_compare;
		SljitTypedExpressionTreeInt128Compare int128_compare;
		if (TryReadSljitTypedExpressionTreeFloatCompareConstant(node, float_compare) ||
		    TryReadSljitTypedExpressionTreeInt128Compare(node, int128_compare)) {
			return true;
		}
	}
	if (node.left && !SljitTypedExpressionTreeFastPathSupported(*node.left)) {
		return false;
	}
	if (node.right && !SljitTypedExpressionTreeFastPathSupported(*node.right)) {
		return false;
	}
	if (node.else_node && !SljitTypedExpressionTreeFastPathSupported(*node.else_node)) {
		return false;
	}
	for (auto &child : node.children) {
		if (!child || !SljitTypedExpressionTreeFastPathSupported(*child)) {
			return false;
		}
	}
	return SljitTypedExpressionTreeIsSupported(node);
}

static bool SljitTypedExpressionTreeFastNullExitResult(const ExecutionExpressionIR &node) {
	return (node.kind == ExecutionExpressionIRKind::CONSTANT && node.constant.IsNull()) ||
	       SljitTypedExpressionTreeFastNullExitSupported(node);
}

bool SljitExpressionIRIsTrue(const ExecutionExpressionIR &node) {
	return node.kind == ExecutionExpressionIRKind::CONSTANT && node.return_type.id() == LogicalTypeId::BOOLEAN &&
	       !node.constant.IsNull() && BooleanValue::Get(node.constant);
}

bool SljitExpressionIRCannotThrow(const ExecutionExpressionIR &node) {
	if (node.exception_behavior != ExecutionExpressionExceptionKind::NONE &&
	    node.exception_behavior != ExecutionExpressionExceptionKind::NULL_ON_CAST_ERROR) {
		return false;
	}
	for (auto child : {node.left.get(), node.right.get(), node.else_node.get()}) {
		if (child && !SljitExpressionIRCannotThrow(*child)) {
			return false;
		}
	}
	for (auto &child : node.children) {
		if (!SljitExpressionIRCannotThrow(*child)) {
			return false;
		}
	}
	return true;
}

bool SljitTypedExpressionTreeIsFastGuardedValue(const ExecutionExpressionIR &node) {
	return node.kind == ExecutionExpressionIRKind::CASE && node.children.size() == 2 && node.else_node &&
	       node.else_node->kind == ExecutionExpressionIRKind::CONSTANT && node.else_node->constant.IsNull() &&
	       SljitTypedExpressionTreeFastPathSupported(*node.children[0]) &&
	       SljitTypedExpressionTreeFastPathSupported(*node.children[1]) &&
	       SljitExpressionIRCannotThrow(*node.children[1]);
}

//! year() of a column's date, or its value compressed by a constant: an infinite date has no year, so the value leaves
//! through a null exit
static bool SljitTypedExpressionTreeFastNullExitDateYear(const ExecutionExpressionIR &node) {
	if (node.kind != ExecutionExpressionIRKind::INTRINSIC) {
		return false;
	}
	if (node.intrinsic == ExecutionExpressionIntrinsicKind::INTEGRAL_COMPRESS) {
		return node.children.size() == 2 && node.children[0] && node.children[1] &&
		       node.children[1]->kind == ExecutionExpressionIRKind::CONSTANT && !node.children[1]->constant.IsNull() &&
		       SljitTypedExpressionTreeFastNullExitDateYear(*node.children[0]) &&
		       SljitTypedExpressionTreeIsSupported(node);
	}
	return SljitTypedExpressionTreeDateYearSupported(node) &&
	       node.children[0]->kind == ExecutionExpressionIRKind::REFERENCE &&
	       SljitTypedExpressionTreeFastPathSupported(*node.children[0]);
}

bool SljitTypedExpressionTreeFastNullExitSupported(const ExecutionExpressionIR &node) {
	if (node.kind != ExecutionExpressionIRKind::CASE) {
		return SljitTypedExpressionTreeFastPathSupported(node) || SljitTypedExpressionTreeFastNullExitDateYear(node);
	}
	if (!node.else_node || node.children.size() % 2 != 0) {
		return false;
	}
	for (idx_t child_idx = 0; child_idx < node.children.size(); child_idx += 2) {
		auto &condition = node.children[child_idx];
		auto &value = node.children[child_idx + 1];
		if (!condition || !value || !SljitTypedExpressionTreeFastPathSupported(*condition) ||
		    !SljitTypedExpressionTreeFastNullExitResult(*value)) {
			return false;
		}
	}
	return SljitTypedExpressionTreeFastNullExitResult(*node.else_node) && SljitTypedExpressionTreeIsSupported(node);
}

bool SljitTypedExpressionTreeIsNullStrict(const ExecutionExpressionIR &node) {
	SljitStringMatch string_match;
	if (TryReadSljitStringMatchShape(node, string_match)) {
		return !string_match.list_has_null;
	}
	switch (node.kind) {
	case ExecutionExpressionIRKind::CONSTANT:
		return !node.constant.IsNull();
	case ExecutionExpressionIRKind::REFERENCE:
		return true;
	case ExecutionExpressionIRKind::CAST:
		break;
	case ExecutionExpressionIRKind::UNARY:
		if (node.unary_op == ExecutionExpressionUnaryOp::IS_NULL ||
		    node.unary_op == ExecutionExpressionUnaryOp::IS_NOT_NULL) {
			return false;
		}
		break;
	case ExecutionExpressionIRKind::BINARY:
		if (node.binary_op == ExecutionExpressionBinaryOp::COMPARE_DISTINCT_FROM ||
		    node.binary_op == ExecutionExpressionBinaryOp::COMPARE_NOT_DISTINCT_FROM) {
			return false;
		}
		break;
	case ExecutionExpressionIRKind::INTRINSIC:
		// year() of an infinite date is NULL, its source valid; a table holds no NULL
		if (node.intrinsic == ExecutionExpressionIntrinsicKind::ERROR ||
		    (node.intrinsic == ExecutionExpressionIntrinsicKind::DATE_YEAR && !node.table)) {
			return false;
		}
		break;
	default:
		return false;
	}
	for (auto child : {node.left.get(), node.right.get(), node.else_node.get()}) {
		if (child && !SljitTypedExpressionTreeIsNullStrict(*child)) {
			return false;
		}
	}
	for (auto &child : node.children) {
		if (!SljitTypedExpressionTreeIsNullStrict(*child)) {
			return false;
		}
	}
	return true;
}

bool SljitTypedExpressionTreeIsNullOnNullSource(const ExecutionExpressionIR &node) {
	if (SljitTypedExpressionTreeIsNullStrict(node)) {
		return true;
	}
	// CASE WHEN c THEN v END: a NULL source makes c NULL, which takes the ELSE, or v NULL; a row c rejects is NULL. A
	// second condition could take a value while the first's source is NULL
	const bool null_else = !node.else_node || (node.else_node->kind == ExecutionExpressionIRKind::CONSTANT &&
	                                           node.else_node->constant.IsNull());
	return node.kind == ExecutionExpressionIRKind::CASE && node.children.size() == 2 && null_else &&
	       SljitTypedExpressionTreeIsNullStrict(*node.children[0]) &&
	       SljitTypedExpressionTreeIsNullStrict(*node.children[1]);
}

bool SljitTypedExpressionTreeProjectionFuses(const ExecutionExpressionIR &root) {
	return SljitTypedExpressionTreeIsSupported(root) && SljitTypedExpressionTreeIsNullStrict(root) &&
	       SljitExpressionIRCannotThrow(root);
}

bool SljitTypedExpressionTreeEvaluatesAnyBits(const ExecutionExpressionIR &node) {
	SljitStringMatch match;
	if (TryReadSljitStringMatch(node, match)) {
		return !match.list_has_null && match.ReadsStringHeaderOnly();
	}
	switch (node.kind) {
	case ExecutionExpressionIRKind::CONSTANT:
		return true;
	case ExecutionExpressionIRKind::REFERENCE:
		return node.return_type.InternalType() != PhysicalType::VARCHAR;
	case ExecutionExpressionIRKind::CONJUNCTION:
		break;
	case ExecutionExpressionIRKind::INTRINSIC: {
		// a table lookup reads some entry for any bits; a compression adds a constant to them
		SljitTypedExpressionTreeIntegralCompression compression;
		if (!SljitTypedExpressionTreeReadsTable(node) &&
		    !TryGetSljitTypedExpressionTreeIntegralCompression(node, compression)) {
			return false;
		}
		break;
	}
	case ExecutionExpressionIRKind::CAST: {
		SljitTypedExpressionTreeCastCheck check;
		if (TryGetSljitTypedExpressionTreeCastRangeCheck(node, check) && check.Checks()) {
			return false;
		}
		break;
	}
	case ExecutionExpressionIRKind::UNARY:
		if (node.unary_op == ExecutionExpressionUnaryOp::NEGATE && node.arithmetic_overflow_check) {
			return false;
		}
		break;
	case ExecutionExpressionIRKind::BINARY:
		switch (node.binary_op) {
		case ExecutionExpressionBinaryOp::DIVIDE:
			// an IEEE division never faults, whatever bits it divides
			if (!SljitTypedExpressionTreeIs(node, SljitTypedValueClass::DOUBLE)) {
				return false;
			}
			break;
		case ExecutionExpressionBinaryOp::INTEGER_DIVIDE:
		case ExecutionExpressionBinaryOp::MODULO:
			return false;
		case ExecutionExpressionBinaryOp::ADD:
		case ExecutionExpressionBinaryOp::SUBTRACT:
		case ExecutionExpressionBinaryOp::MULTIPLY:
			if (node.arithmetic_overflow_check) {
				return false;
			}
			break;
		default:
			break;
		}
		break;
	default:
		return false;
	}
	for (auto child : {node.left.get(), node.right.get(), node.else_node.get()}) {
		if (child && !SljitTypedExpressionTreeEvaluatesAnyBits(*child)) {
			return false;
		}
	}
	for (auto &child : node.children) {
		if (!SljitTypedExpressionTreeEvaluatesAnyBits(*child)) {
			return false;
		}
	}
	return true;
}

bool SljitTypedExpressionTreeNullDecidesFalse(const ExecutionExpressionIR &predicate) {
	if (predicate.kind != ExecutionExpressionIRKind::CONJUNCTION) {
		// a NULL column is FALSE for IS NOT NULL by itself
		return SljitTypedExpressionTreeIsNullStrict(predicate) ||
		       (predicate.unary_op == ExecutionExpressionUnaryOp::IS_NOT_NULL &&
		        predicate.left->kind == ExecutionExpressionIRKind::REFERENCE);
	}
	for (auto &child : predicate.children) {
		if (!SljitTypedExpressionTreeNullDecidesFalse(*child)) {
			return false;
		}
	}
	return !predicate.children.empty();
}

SljitTypedExpressionTreePlan BuildSljitTypedExpressionTreePlan(const ExecutionExpressionIR &root) {
	SljitTypedExpressionTreePlan result;
	result.supported = SljitTypedExpressionTreeIsSupported(root);
	if (!result.supported) {
		return result;
	}
	result.result = SljitTypedExpressionTreeValue(root);
	D_ASSERT(result.result.value_class != SljitTypedValueClass::NONE);
	result.node_count = CountSljitTypedExpressionTreeNodes(root);
	result.fast_path = BuildSljitTypedExpressionTreeFastPathPlan(root);
	return result;
}

} // namespace duckdb
