//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_executable_range_stats.cpp
//
//
//===----------------------------------------------------------------------===//

#include "sljit_executable_range_analysis.hpp"
#include "sljit_executable_stats.hpp"
#include "sljit_typed_expression_plan.hpp"

#include "duckdb/common/operator/numeric_cast.hpp"
#include "duckdb/common/types/date.hpp"
#include "duckdb/common/types/cast_helpers.hpp"
#include "duckdb/common/types/decimal.hpp"

namespace duckdb {

template <class T>
static bool SljitSignedIntegerStatsValue(const Value &value, int64_t &result) {
	if (value.IsNull()) {
		return false;
	}
	switch (value.type().InternalType()) {
	case PhysicalType::INT8:
		result = value.GetValueUnsafe<int8_t>();
		break;
	case PhysicalType::INT16:
		result = value.GetValueUnsafe<int16_t>();
		break;
	case PhysicalType::INT32:
		result = value.GetValueUnsafe<int32_t>();
		break;
	case PhysicalType::INT64:
		result = value.GetValueUnsafe<int64_t>();
		break;
	default:
		return false;
	}
	return result >= NumericLimits<T>::Minimum() && result <= NumericLimits<T>::Maximum();
}

static bool SljitExpressionRangeValues(const SljitNativeRegionExpressionPlan &expr,
                                       const vector<Value> &input_min_values, const vector<Value> &input_max_values,
                                       Value &min_value, Value &max_value) {
	switch (expr.kind) {
	case SljitNativeRegionExpressionKind::CONSTANT:
		if (expr.constant_value.IsNull() || expr.constant_value.type() != expr.return_type) {
			return false;
		}
		min_value = expr.constant_value;
		max_value = expr.constant_value;
		return true;
	case SljitNativeRegionExpressionKind::REFERENCE:
		if (expr.source_index >= input_min_values.size() || expr.source_index >= input_max_values.size() ||
		    input_min_values[expr.source_index].IsNull() || input_max_values[expr.source_index].IsNull() ||
		    input_min_values[expr.source_index].type() != expr.return_type ||
		    input_max_values[expr.source_index].type() != expr.return_type) {
			return false;
		}
		min_value = input_min_values[expr.source_index];
		max_value = input_max_values[expr.source_index];
		return true;
	case SljitNativeRegionExpressionKind::TYPED_EXPRESSION_TREE: {
		if (!expr.expression_tree) {
			return false;
		}
		SljitExecutableInt128Range range;
		if (!SljitExecutableExpressionPlanRange(expr, *expr.expression_tree, input_min_values, input_max_values,
		                                        range)) {
			return false;
		}
		return SljitExecutableRangeValue(expr.return_type, range.min, min_value) &&
		       SljitExecutableRangeValue(expr.return_type, range.max, max_value);
	}
	default:
		return false;
	}
}

static vector<Value> BuildSljitProjectionOutputRanges(const SljitNativeRegionOpPlan &op,
                                                      const vector<Value> &input_min_values,
                                                      const vector<Value> &input_max_values, bool min_values) {
	vector<Value> result;
	result.reserve(op.Projections().size());
	for (auto &projection : op.Projections()) {
		Value min_value;
		Value max_value;
		if (!SljitExpressionRangeValues(projection, input_min_values, input_max_values, min_value, max_value)) {
			result.push_back(Value());
			continue;
		}
		result.push_back(min_values ? min_value : max_value);
	}
	return result;
}

static bool SljitTryCastHashJoinEqualityRangeValue(const Value &input, const LogicalType &output_type, Value &result) {
	if (input.IsNull()) {
		return false;
	}
	if (input.type() == output_type) {
		result = input;
		return true;
	}
	int64_t integer_value;
	switch (output_type.InternalType()) {
	case PhysicalType::INT8:
		if (!SljitSignedIntegerStatsValue<int8_t>(input, integer_value)) {
			return false;
		}
		result = Value::TINYINT(UnsafeNumericCast<int8_t>(integer_value));
		return true;
	case PhysicalType::INT16:
		if (!SljitSignedIntegerStatsValue<int16_t>(input, integer_value)) {
			return false;
		}
		result = Value::SMALLINT(UnsafeNumericCast<int16_t>(integer_value));
		return true;
	case PhysicalType::INT32:
		if (!SljitSignedIntegerStatsValue<int32_t>(input, integer_value)) {
			return false;
		}
		result = Value::INTEGER(UnsafeNumericCast<int32_t>(integer_value));
		return true;
	case PhysicalType::INT64:
		if (!SljitSignedIntegerStatsValue<int64_t>(input, integer_value)) {
			return false;
		}
		result = Value::BIGINT(integer_value);
		return true;
	default:
		return false;
	}
}

static vector<Value> BuildSljitHashJoinProbeOutputRanges(const SljitNativeRegionOpPlan &op,
                                                         const vector<Value> &input_values) {
	vector<Value> result;
	result.reserve(op.output_types.size());
	auto &contract = op.HashJoinProbe().operator_info.HashJoin().contract;
	if (contract.present) {
		for (idx_t output_idx = 0; output_idx < contract.lhs_output_column_indices.size(); output_idx++) {
			auto input_idx = contract.lhs_output_column_indices[output_idx];
			if (input_idx >= input_values.size() || output_idx >= op.output_types.size() ||
			    input_values[input_idx].IsNull() || input_values[input_idx].type() != op.output_types[output_idx]) {
				result.push_back(Value());
			} else {
				result.push_back(input_values[input_idx]);
			}
		}
	}
	while (result.size() < op.output_types.size()) {
		result.push_back(Value());
	}
	if (result.size() > op.output_types.size()) {
		result.resize(op.output_types.size());
	}
	if (!contract.present ||
	    op.HashJoinProbe().output_mode != ExecutionHashJoinProbeOutputMode::MATCHED_PROBE_AND_BUILD) {
		return result;
	}
	const auto rhs_output_offset = contract.lhs_output_column_indices.size();
	for (idx_t rhs_output_idx = 0; rhs_output_idx < contract.rhs_output_column_count; rhs_output_idx++) {
		const auto output_idx = rhs_output_offset + rhs_output_idx;
		if (output_idx >= result.size() || output_idx >= op.output_types.size()) {
			continue;
		}
		idx_t condition_idx;
		idx_t input_idx;
		if (!SljitTryGetHashJoinRHSOutputConditionIndex(contract, rhs_output_idx, condition_idx) ||
		    !SljitTryGetHashJoinProbeKeyInputIndex(op, condition_idx, input_idx) || input_idx >= input_values.size()) {
			continue;
		}
		Value range_value;
		if (SljitTryCastHashJoinEqualityRangeValue(input_values[input_idx], op.output_types[output_idx], range_value)) {
			result[output_idx] = std::move(range_value);
		}
	}
	return result;
}

//! The range a checked arithmetic node's generated check guards (SljitTypedExpressionTreeOverflowChecks)
static bool SljitTreeArithmeticCheckedRange(const ExecutionExpressionIR &node, SljitExecutableInt128Range &bounds) {
	if (SljitTypedExpressionTreeIsDateShift(node)) {
		bounds.min = hugeint_t(date_t::ninfinity().days + 1);
		bounds.max = hugeint_t(date_t::infinity().days - 1);
		return true;
	}
	const auto value = SljitTypedExpressionTreeValue(node);
	int64_t min_value;
	int64_t max_value;
	switch (value.kind) {
	case SljitNativeIntegerKind::INT32:
		if (value.value_class != SljitTypedValueClass::INTEGER) {
			return false;
		}
		min_value = NumericLimits<int32_t>::Minimum();
		max_value = NumericLimits<int32_t>::Maximum();
		break;
	case SljitNativeIntegerKind::INT64:
		if (value.value_class != SljitTypedValueClass::INTEGER) {
			return false;
		}
		min_value = NumericLimits<int64_t>::Minimum();
		max_value = NumericLimits<int64_t>::Maximum();
		break;
	case SljitNativeIntegerKind::DECIMAL64:
		if (!TryGetSljitTypedExpressionTreeDecimal64Range(node.return_type, min_value, max_value)) {
			return false;
		}
		break;
	default:
		return false;
	}
	bounds.min = hugeint_t(min_value);
	bounds.max = hugeint_t(max_value);
	return true;
}

//! Casts both operands of a comparison of 128-bit integers to a 64-bit type of their scale, where every value either
//! takes fits it: their lower words then decide the comparison
static void SljitNarrowStatsProvenInt128Compare(ExecutionExpressionIR &node, const vector<Value> &min_values,
                                                const vector<Value> &max_values) {
	SljitTypedExpressionTreeInt128Compare compare;
	if (!TryReadSljitTypedExpressionTreeInt128Compare(node, compare) || compare.lower_words_decide) {
		return;
	}
	const auto &type = node.left->return_type;
	const bool decimal = type.id() == LogicalTypeId::DECIMAL;
	if (!decimal && type.id() != LogicalTypeId::HUGEINT) {
		return;
	}
	const auto scale = decimal ? DecimalType::GetScale(type) : uint8_t(0);
	if (scale > Decimal::MAX_WIDTH_INT64) {
		return;
	}
	const auto narrow_type = decimal ? LogicalType::DECIMAL(Decimal::MAX_WIDTH_INT64, scale) : LogicalType::BIGINT;
	const auto max_value =
	    decimal ? NumericHelper::POWERS_OF_TEN[Decimal::MAX_WIDTH_INT64] - 1 : NumericLimits<int64_t>::Maximum();
	SljitExecutableInt128Range ranges[2];
	auto operands = {&node.left, &node.right};
	idx_t operand_idx = 0;
	for (auto operand : operands) {
		auto &range = ranges[operand_idx++];
		if (!SljitExecutableExpressionTreeRange(**operand, min_values, max_values, range) ||
		    range.min < hugeint_t(-max_value) || range.max > hugeint_t(max_value)) {
			return;
		}
	}
	operand_idx = 0;
	for (auto operand : operands) {
		auto narrow = make_uniq<ExecutionExpressionIR>();
		narrow->return_type = narrow_type;
		narrow->physical_type = PhysicalType::INT64;
		narrow->validity = (*operand)->validity;
		narrow->source = (*operand)->source;
		narrow->exception_behavior = ExecutionExpressionExceptionKind::NONE;
		auto &range = ranges[operand_idx++];
		if ((*operand)->kind == ExecutionExpressionIRKind::CONSTANT) {
			const auto value = Hugeint::Cast<int64_t>(range.min);
			narrow->constant = decimal ? Value::DECIMAL(value, Decimal::MAX_WIDTH_INT64, scale) : Value::BIGINT(value);
		} else {
			narrow->kind = ExecutionExpressionIRKind::CAST;
			narrow->validity = ExecutionExpressionValidityKind::CHILD;
			narrow->value_preserving_cast = true;
			narrow->left = std::move(*operand);
		}
		*operand = std::move(narrow);
	}
}

static void SljitElideStatsProvenTreeChecks(ExecutionExpressionIR &node, const vector<Value> &min_values,
                                            const vector<Value> &max_values) {
	for (auto child : {node.left.get(), node.right.get(), node.else_node.get()}) {
		if (child) {
			SljitElideStatsProvenTreeChecks(*child, min_values, max_values);
		}
	}
	for (auto &child : node.children) {
		SljitElideStatsProvenTreeChecks(*child, min_values, max_values);
	}
	SljitTypedExpressionTreeCastCheck check;
	if (TryGetSljitTypedExpressionTreeCastRangeCheck(node, check) && check.Checks()) {
		SljitExecutableInt128Range range;
		if (SljitExecutableExpressionTreeRange(*node.left, min_values, max_values, range) &&
		    range.min >= hugeint_t(check.min) && range.max <= hugeint_t(check.max)) {
			// every value fits the target type, so the cast raises nothing
			node.value_preserving_cast = true;
			node.exception_behavior = ExecutionExpressionExceptionKind::NONE;
		}
		return;
	}
	SljitNarrowStatsProvenInt128Compare(node, min_values, max_values);
	if (node.kind != ExecutionExpressionIRKind::BINARY || !node.arithmetic_overflow_check) {
		return;
	}
	switch (node.binary_op) {
	case ExecutionExpressionBinaryOp::ADD:
	case ExecutionExpressionBinaryOp::SUBTRACT:
	case ExecutionExpressionBinaryOp::MULTIPLY:
		break;
	default:
		return;
	}
	SljitExecutableInt128Range bounds;
	SljitExecutableInt128Range range;
	if (SljitTreeArithmeticCheckedRange(node, bounds) &&
	    SljitExecutableExpressionTreeRange(node, min_values, max_values, range) && range.min >= bounds.min &&
	    range.max <= bounds.max) {
		// an unchecked sum, difference or product raises nothing, as the expression IR derives for one
		node.arithmetic_overflow_check = false;
		node.exception_behavior = ExecutionExpressionExceptionKind::NONE;
	}
}

void SljitExpressionPlanSourceRanges(const SljitNativeRegionExpressionPlan &expr, const vector<Value> &input_min_values,
                                     const vector<Value> &input_max_values, vector<Value> &min_values,
                                     vector<Value> &max_values) {
	min_values.clear();
	max_values.clear();
	for (auto source_idx : expr.expression_tree_source_indices) {
		const bool known = source_idx < input_min_values.size() && source_idx < input_max_values.size();
		min_values.push_back(known ? input_min_values[source_idx] : Value());
		max_values.push_back(known ? input_max_values[source_idx] : Value());
	}
}

bool SljitExecutableExpressionPlanRange(const SljitNativeRegionExpressionPlan &expr, const ExecutionExpressionIR &node,
                                        const vector<Value> &input_min_values, const vector<Value> &input_max_values,
                                        SljitExecutableInt128Range &result) {
	vector<Value> min_values;
	vector<Value> max_values;
	SljitExpressionPlanSourceRanges(expr, input_min_values, input_max_values, min_values, max_values);
	return SljitExecutableExpressionTreeRange(node, min_values, max_values, result);
}

void SljitElideStatsProvenChecks(SljitNativeRegionExpressionPlan &expr, const vector<Value> &input_min_values,
                                 const vector<Value> &input_max_values) {
	if (!expr.expression_tree) {
		return;
	}
	vector<Value> min_values;
	vector<Value> max_values;
	SljitExpressionPlanSourceRanges(expr, input_min_values, input_max_values, min_values, max_values);
	SljitElideStatsProvenTreeChecks(*expr.expression_tree, min_values, max_values);
}

void SljitUpdateExecutableCurrentRanges(const SljitNativeRegionOpPlan &op, vector<Value> &current_min_values,
                                        vector<Value> &current_max_values) {
	switch (op.Kind()) {
	case SljitNativeRegionOpKind::FILTER:
		return;
	case SljitNativeRegionOpKind::PROJECTION: {
		auto next_min_values = BuildSljitProjectionOutputRanges(op, current_min_values, current_max_values, true);
		auto next_max_values = BuildSljitProjectionOutputRanges(op, current_min_values, current_max_values, false);
		current_min_values = std::move(next_min_values);
		current_max_values = std::move(next_max_values);
		return;
	}
	case SljitNativeRegionOpKind::HASH_JOIN_PROBE: {
		auto next_min_values = BuildSljitHashJoinProbeOutputRanges(op, current_min_values);
		auto next_max_values = BuildSljitHashJoinProbeOutputRanges(op, current_max_values);
		current_min_values = std::move(next_min_values);
		current_max_values = std::move(next_max_values);
		return;
	}
	default:
		current_min_values.assign(op.output_types.size(), Value());
		current_max_values.assign(op.output_types.size(), Value());
		return;
	}
}

} // namespace duckdb
