//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_region_aggregate_projection_rewrite.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_native_plan.hpp"
#include "sljit_region_plan_internal.hpp"

#include "duckdb/common/constants.hpp"

namespace duckdb {

static idx_t AddSljitProjectionSourceReference(const vector<LogicalType> &input_types,
                                               vector<SljitNativeRegionExpressionPlan> &projections,
                                               vector<LogicalType> &projection_types, vector<idx_t> &source_map,
                                               idx_t source_index, bool render_diagnostics) {
	if (source_index >= input_types.size()) {
		return DConstants::INVALID_INDEX;
	}
	if (source_map[source_index] != DConstants::INVALID_INDEX) {
		return source_map[source_index];
	}
	const auto projection_index = projections.size();
	auto ir = render_diagnostics ? "primitive-payload-source-reference" : string();
	projections.push_back(SljitNativeReferenceExpression(source_index, input_types[source_index], std::move(ir), true));
	projection_types.push_back(input_types[source_index]);
	source_map[source_index] = projection_index;
	return projection_index;
}

static bool RewriteSljitDirectPayloadSourceThroughPartialProjection(
    const vector<LogicalType> &input_types, vector<SljitNativeRegionExpressionPlan> &projections,
    vector<LogicalType> &projection_types, vector<idx_t> &source_map, idx_t &source_index, bool render_diagnostics) {
	auto projection_index = AddSljitProjectionSourceReference(input_types, projections, projection_types, source_map,
	                                                          source_index, render_diagnostics);
	if (projection_index == DConstants::INVALID_INDEX) {
		return false;
	}
	source_index = projection_index;
	return true;
}

static bool RewriteSljitDirectExpressionTreeSourcesThroughPartialProjection(
    const vector<LogicalType> &input_types, vector<SljitNativeRegionExpressionPlan> &projections,
    vector<LogicalType> &projection_types, vector<idx_t> &source_map, SljitNativeRegionExpressionPlan &expr,
    bool render_diagnostics) {
	for (auto &source_index : expr.expression_tree_source_indices) {
		if (!RewriteSljitDirectPayloadSourceThroughPartialProjection(input_types, projections, projection_types,
		                                                             source_map, source_index, render_diagnostics)) {
			return false;
		}
	}
	return true;
}

static bool RewriteSljitDirectPayloadSourcesThroughPartialProjection(
    const vector<LogicalType> &input_types, vector<SljitNativeRegionExpressionPlan> &payloads,
    vector<SljitNativeRegionExpressionPlan> &projections, vector<LogicalType> &projection_types,
    bool render_diagnostics) {
	vector<idx_t> source_map(input_types.size(), DConstants::INVALID_INDEX);
	for (auto &payload : payloads) {
		switch (payload.kind) {
		case SljitNativeRegionExpressionKind::CONSTANT:
			break;
		case SljitNativeRegionExpressionKind::REFERENCE:
		case SljitNativeRegionExpressionKind::STRING_COMPRESS:
		case SljitNativeRegionExpressionKind::STRING_DECOMPRESS:
		case SljitNativeRegionExpressionKind::STRING_SUBSTRING:
			if (!RewriteSljitDirectPayloadSourceThroughPartialProjection(
			        input_types, projections, projection_types, source_map, payload.source_index, render_diagnostics)) {
				return false;
			}
			break;
		case SljitNativeRegionExpressionKind::ERROR_GUARDED_REFERENCE:
			if (!RewriteSljitDirectPayloadSourceThroughPartialProjection(
			        input_types, projections, projection_types, source_map, payload.source_index, render_diagnostics) ||
			    !RewriteSljitDirectPayloadSourceThroughPartialProjection(input_types, projections, projection_types,
			                                                             source_map, payload.guard_source_index,
			                                                             render_diagnostics)) {
				return false;
			}
			break;
		case SljitNativeRegionExpressionKind::STRING_FORMULA:
		case SljitNativeRegionExpressionKind::TYPED_EXPRESSION_TREE:
			break;
		default:
			return false;
		}
		if (!RewriteSljitDirectExpressionTreeSourcesThroughPartialProjection(input_types, projections, projection_types,
		                                                                     source_map, payload, render_diagnostics)) {
			return false;
		}
	}
	return true;
}

} // namespace duckdb
