//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_aggregate_perfect_hash_group_plan.cpp
//
//
//===----------------------------------------------------------------------===//

#include "sljit_aggregate_perfect_hash_codegen.hpp"

#include "duckdb/common/helper.hpp"
#include "duckdb/common/types/string_type.hpp"

#include "sljit_typed_expression_plan.hpp"

namespace duckdb {

bool TryGetSljitPerfectHashGroupIntegerKind(const LogicalType &type, SljitNativeIntegerKind &kind) {
	switch (type.InternalType()) {
	case PhysicalType::INT8:
		kind = SljitNativeIntegerKind::INT8;
		return true;
	case PhysicalType::UINT8:
		kind = SljitNativeIntegerKind::UINT8;
		return true;
	case PhysicalType::INT16:
		kind = SljitNativeIntegerKind::INT16;
		return true;
	case PhysicalType::UINT16:
		kind = SljitNativeIntegerKind::UINT16;
		return true;
	case PhysicalType::UINT32:
		kind = SljitNativeIntegerKind::UINT32;
		return true;
	case PhysicalType::INT32:
		kind = SljitNativeIntegerKind::INT32;
		return true;
	case PhysicalType::INT64:
		kind = SljitNativeIntegerKind::INT64;
		return true;
	default:
		return false;
	}
}

static bool TryGetSljitPerfectHashGroupMinimum(const LogicalType &type, const Value &minimum, int64_t &result) {
	switch (type.InternalType()) {
	case PhysicalType::INT8:
		result = NumericCast<int64_t>(minimum.GetValueUnsafe<int8_t>());
		return true;
	case PhysicalType::UINT8:
		result = NumericCast<int64_t>(minimum.GetValueUnsafe<uint8_t>());
		return true;
	case PhysicalType::INT16:
		result = NumericCast<int64_t>(minimum.GetValueUnsafe<int16_t>());
		return true;
	case PhysicalType::UINT16:
		result = NumericCast<int64_t>(minimum.GetValueUnsafe<uint16_t>());
		return true;
	case PhysicalType::INT32:
		result = NumericCast<int64_t>(minimum.GetValueUnsafe<int32_t>());
		return true;
	case PhysicalType::UINT32:
		result = NumericCast<int64_t>(minimum.GetValueUnsafe<uint32_t>());
		return true;
	case PhysicalType::INT64:
		result = minimum.GetValueUnsafe<int64_t>();
		return true;
	default:
		return false;
	}
}

//! A signed column compressed into the 8, 16 or 32 bits of the group key
static bool SljitTryReadPerfectHashCompressedColumn(const SljitNativeRegionExpressionPlan &expr,
                                                    const ExecutionRegionGroupInput &group,
                                                    SljitColumnCompression &compression) {
	if (!SljitTryReadColumnCompression(expr, compression) || !compression.compress) {
		return false;
	}
	const auto source = compression.source_type.InternalType();
	const auto target = compression.target_type.InternalType();
	return (source == PhysicalType::INT8 || source == PhysicalType::INT16 || source == PhysicalType::INT32 ||
	        source == PhysicalType::INT64) &&
	       (target == PhysicalType::UINT8 || target == PhysicalType::UINT16 || target == PhysicalType::UINT32) &&
	       target == group.type.InternalType();
}

static bool SljitPerfectHashGroupExpressionSupported(const SljitNativeRegionExpressionPlan &expr,
                                                     const ExecutionRegionGroupInput &group) {
	if (expr.return_type.InternalType() != group.type.InternalType()) {
		return false;
	}
	// a compressed column: the lookup reads the column, as every plan's does
	SljitColumnCompression compression;
	if (SljitTryReadPerfectHashCompressedColumn(expr, group, compression)) {
		return true;
	}
	switch (expr.kind) {
	case SljitNativeRegionExpressionKind::REFERENCE:
		return true;
	case SljitNativeRegionExpressionKind::STRING_COMPRESS:
		// the rows read a string's first byte inlined, a NULL string's too
		return string_t::PREFIX_LENGTH > 0 && group.type.InternalType() == PhysicalType::UINT8 &&
		       expr.string_compress_target_size == sizeof(uint8_t);
	case SljitNativeRegionExpressionKind::TYPED_EXPRESSION_TREE: {
		if (!expr.expression_tree) {
			return false;
		}
		SljitNativeIntegerKind group_kind;
		if (!TryGetSljitPerfectHashGroupIntegerKind(group.type, group_kind)) {
			return false;
		}
		auto tree_plan = BuildSljitTypedExpressionTreePlan(*expr.expression_tree);
		return tree_plan.supported && tree_plan.result.kind == group_kind;
	}
	default:
		return false;
	}
}

bool SljitTryReadPerfectHashGroupColumn(const SljitNativeRegionExpressionPlan &expr,
                                        const ExecutionRegionGroupInput &group, idx_t &source_index,
                                        SljitNativeIntegerKind &kind, int64_t &column_offset) {
	column_offset = 0;
	if (expr.kind == SljitNativeRegionExpressionKind::REFERENCE) {
		source_index = expr.source_index;
		return TryGetSljitPerfectHashGroupIntegerKind(group.type, kind);
	}
	SljitColumnCompression compression;
	if (SljitTryReadPerfectHashCompressedColumn(expr, group, compression)) {
		source_index = compression.source_index;
		column_offset = compression.minimum;
		return TryGetSljitPerfectHashGroupIntegerKind(compression.source_type, kind);
	}
	// casts that keep every value, as the planner or the statistics prove, or as DuckDB's statistics of the group
	// bound it: the key's value is its column's
	SljitColumnCast cast;
	if (!SljitTryReadColumnCast(expr, cast) || (!cast.cannot_fail && !group.statistics_bound)) {
		return false;
	}
	source_index = cast.source_index;
	return TryGetSljitPerfectHashGroupIntegerKind(cast.source_type, kind);
}

bool SljitGroupKeyEvaluatesPerEntry(const SljitNativeRegionExpressionPlan &expr) {
	if (expr.kind != SljitNativeRegionExpressionKind::TYPED_EXPRESSION_TREE || !expr.expression_tree ||
	    !expr.cannot_throw) {
		return false;
	}
	vector<idx_t> references;
	CollectSljitTypedExpressionTreeReferences(*expr.expression_tree, references);
	for (auto reference : references) {
		if (expr.expression_tree_source_indices[reference] != expr.expression_tree_source_indices[references[0]]) {
			return false;
		}
	}
	return !references.empty();
}

bool SljitGroupExpressionIsComputed(const SljitNativeRegionExpressionPlan &expr,
                                    const ExecutionRegionGroupInput &group) {
	idx_t source_index;
	SljitNativeIntegerKind kind;
	int64_t column_offset;
	return expr.kind == SljitNativeRegionExpressionKind::TYPED_EXPRESSION_TREE &&
	       !SljitTryReadPerfectHashGroupColumn(expr, group, source_index, kind, column_offset);
}

bool TryBuildSljitPerfectHashGroupPlans(const vector<ExecutionRegionGroupInput> &groups,
                                        const vector<SljitNativeRegionExpressionPlan> &group_expressions,
                                        const ExecutionRegionAggregateContract &contract,
                                        vector<SljitPerfectHashGroupPlan> &result) {
	if (contract.kind != ExecutionRegionAggregateOperatorKind::PERFECT_HASH ||
	    contract.perfect_required_bits.size() != groups.size() ||
	    contract.perfect_group_minima.size() != groups.size() ||
	    (!group_expressions.empty() && group_expressions.size() != groups.size())) {
		return false;
	}
	result.reserve(groups.size());
	idx_t shift = contract.perfect_required_bits_total;
	for (idx_t group_idx = 0; group_idx < groups.size(); group_idx++) {
		auto &group = groups[group_idx];
		if (!group.supported_reference) {
			return false;
		}
		if (shift < contract.perfect_required_bits[group_idx]) {
			return false;
		}
		shift -= contract.perfect_required_bits[group_idx];
		SljitPerfectHashGroupPlan plan;
		if (!TryGetSljitPerfectHashGroupMinimum(group.type, contract.perfect_group_minima[group_idx], plan.minimum)) {
			return false;
		}
		SljitNativeRegionExpressionPlan reference_group;
		reference_group.kind = SljitNativeRegionExpressionKind::REFERENCE;
		reference_group.return_type = group.type;
		reference_group.source_index = group.input_index;
		auto &group_expression = group_expressions.empty() ? reference_group : group_expressions[group_idx];
		if (!SljitPerfectHashGroupExpressionSupported(group_expression, group)) {
			return false;
		}
		if (SljitTryReadPerfectHashGroupColumn(group_expression, group, plan.source_index, plan.integer_kind,
		                                       plan.column_offset)) {
			plan.expression_kind = SljitNativeRegionExpressionKind::REFERENCE;
		} else {
			plan.expression_kind = group_expression.kind;
			plan.source_index = group_expression.source_index;
			plan.string_compress_target_size = group_expression.string_compress_target_size;
			if (group_expression.kind == SljitNativeRegionExpressionKind::TYPED_EXPRESSION_TREE) {
				plan.expression_tree = group_expression.expression_tree->Copy();
				plan.expression_tree_source_indices = group_expression.expression_tree_source_indices;
				plan.evaluates_per_entry = SljitGroupKeyEvaluatesPerEntry(group_expression);
				if (!TryGetSljitPerfectHashGroupIntegerKind(group.type, plan.integer_kind)) {
					return false;
				}
			}
		}
		plan.shift = shift;
		result.push_back(std::move(plan));
	}
	return true;
}

bool SljitCanPrecomputePerfectHashStringGroupOffset(const vector<SljitPerfectHashGroupPlan> &groups) {
	idx_t string_group_count = 0;
	for (auto &group : groups) {
		if (group.expression_kind == SljitNativeRegionExpressionKind::STRING_COMPRESS) {
			string_group_count++;
		}
		// the offset lives in R4 across the groups, a typed group's evaluation borrows R0-R4
		if (group.expression_kind == SljitNativeRegionExpressionKind::TYPED_EXPRESSION_TREE) {
			return false;
		}
	}
	return string_group_count > 1;
}

} // namespace duckdb
