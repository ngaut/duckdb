//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_aggregate_fused_payload_sources.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_region_executable.hpp"

namespace duckdb {

static bool
SljitFusedAggregatePayloadsUseTypedExpressionTrees(const vector<SljitExecutableRegionExpression> &payloads,
                                                   const vector<SljitAggregatePayloadDescriptor> &descriptors) {
	if (payloads.size() != descriptors.size()) {
		return false;
	}
	bool has_typed_payload = false;
	for (idx_t payload_idx = 0; payload_idx < payloads.size(); payload_idx++) {
		if (!descriptors[payload_idx].has_payload) {
			continue;
		}
		if (payloads[payload_idx].plan.kind == SljitNativeRegionExpressionKind::TYPED_EXPRESSION_TREE) {
			has_typed_payload = true;
			continue;
		}
		if (payloads[payload_idx].plan.kind == SljitNativeRegionExpressionKind::REFERENCE) {
			continue;
		}
		return false;
	}
	return has_typed_payload;
}

//! Whether the direct update's runtime input adapters feed every payload that reads an input: each is a reference or
//! a typed tree (a COUNT(*) reads none)
static bool
SljitFusedGroupedAggregatePayloadsUseRuntimeInputAdapter(const vector<SljitExecutableRegionExpression> &payloads,
                                                         const vector<SljitAggregatePayloadDescriptor> &descriptors) {
	if (payloads.size() != descriptors.size()) {
		return false;
	}
	for (idx_t payload_idx = 0; payload_idx < payloads.size(); payload_idx++) {
		const auto kind = payloads[payload_idx].plan.kind;
		if (descriptors[payload_idx].has_payload && kind != SljitNativeRegionExpressionKind::REFERENCE &&
		    kind != SljitNativeRegionExpressionKind::TYPED_EXPRESSION_TREE) {
			return false;
		}
	}
	return true;
}

} // namespace duckdb
