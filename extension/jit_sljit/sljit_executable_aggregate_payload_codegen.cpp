//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_executable_aggregate_payload_codegen.cpp
//
//
//===----------------------------------------------------------------------===//

#include "sljit_executable_aggregate_codegen.hpp"

#include "sljit_aggregate_payload_descriptor.hpp"
#include "sljit_aggregate_primitive_codegen.hpp"
#include "sljit_native_codegen.hpp"

namespace duckdb {

bool SljitBuildExecutableAggregateUpdateFallbackPayloadCode(const SljitNativeAggregateUpdatePlan &op,
                                                            SljitExecutableAggregateUpdate &executable, string &error) {
	executable.payload_updates.reserve(op.payloads.size());
	for (idx_t payload_idx = 0; payload_idx < op.payloads.size(); payload_idx++) {
		auto &payload = op.payloads[payload_idx];
		if (payload_idx >= op.sink_info.aggregates.size()) {
			error = "SLJIT aggregate update payload has no aggregate contract";
			return false;
		}
		SljitAggregatePayloadDescriptor descriptor;
		if (!SljitTryBindAggregatePayloadDescriptor(payload, op.sink_info.aggregates[payload_idx], descriptor)) {
			error = "SLJIT aggregate update payload descriptor is invalid";
			return false;
		}
		auto primitive_kind = descriptor.primitive_kind;
		SljitNativeAggregateUpdateFunction function = nullptr;
		unique_ptr<ExecutionRegionCodeHandle> code;
		if (primitive_kind == AggregatePrimitiveUpdateKind::COUNT_STAR) {
			if (op.use_grouped_state_addresses) {
				code = BuildSljitNativeGroupedCountStar(function, error);
			} else {
				code = BuildSljitNativeUngroupedCountStar(function, error);
			}
			if (!code || !function) {
				if (error.empty()) {
					error = "SLJIT count-star aggregate update has no native primitive reducer";
				}
				return false;
			}
			executable.payload_updates.emplace_back(std::move(code), function);
			continue;
		}
		switch (payload.kind) {
		case SljitNativeRegionExpressionKind::REFERENCE:
			if (op.use_grouped_state_addresses) {
				if (primitive_kind == AggregatePrimitiveUpdateKind::SUM_INT64) {
					code = BuildSljitNativeGroupedSumInt64Reference(payload.integer_kind, function, error);
				} else if (primitive_kind == AggregatePrimitiveUpdateKind::SUM_HUGEINT) {
					code = descriptor.IsDoubleWord()
					           ? BuildSljitNativeGroupedSumHugeint128Reference(function, error)
					           : BuildSljitNativeGroupedSumHugeintReference(payload.integer_kind, function, error);
				} else if (primitive_kind == AggregatePrimitiveUpdateKind::SUM_DOUBLE) {
					code = BuildSljitNativeGroupedSumDoubleReference(function, error);
				} else if (primitive_kind == AggregatePrimitiveUpdateKind::COUNT) {
					code = BuildSljitNativeGroupedCountReference(function, error);
				} else if (descriptor.value_abi != SljitAggregatePayloadValueABI::DOUBLE &&
				           (primitive_kind == AggregatePrimitiveUpdateKind::MIN ||
				            primitive_kind == AggregatePrimitiveUpdateKind::MAX ||
				            primitive_kind == AggregatePrimitiveUpdateKind::AVG_HUGEINT)) {
					code = BuildSljitNativeGroupedPrimitiveReference(descriptor, payload.integer_kind, function, error);
				} else {
					error = "SLJIT grouped aggregate reference reducer has no primitive state kind";
					return false;
				}
			} else {
				if (primitive_kind == AggregatePrimitiveUpdateKind::SUM_INT64) {
					code = BuildSljitNativeUngroupedSumInt64Reference(payload.integer_kind, function, error);
				} else if (primitive_kind == AggregatePrimitiveUpdateKind::SUM_HUGEINT) {
					code = descriptor.IsDoubleWord()
					           ? BuildSljitNativeUngroupedSumHugeint128Reference(function, error)
					           : BuildSljitNativeUngroupedSumHugeintReference(payload.integer_kind, function, error);
				} else if (primitive_kind == AggregatePrimitiveUpdateKind::SUM_DOUBLE) {
					code = BuildSljitNativeUngroupedSumDoubleReference(function, error);
				} else if (primitive_kind == AggregatePrimitiveUpdateKind::COUNT) {
					code = BuildSljitNativeUngroupedCountReference(function, error);
				} else {
					error = "SLJIT aggregate reference reducer has no primitive state kind";
					return false;
				}
			}
			break;
		case SljitNativeRegionExpressionKind::TYPED_EXPRESSION_TREE:
			if (op.use_grouped_state_addresses) {
				error = "SLJIT grouped aggregate typed expression-tree reducer is not supported";
				return false;
			}
			if (payload.expression_tree) {
				if (primitive_kind == AggregatePrimitiveUpdateKind::SUM_INT64) {
					code = BuildSljitNativeUngroupedSumInt64TypedExpressionTree(
					    *payload.expression_tree, function, error, payload.emit_flat_nullable_fast_path);
				} else if (primitive_kind == AggregatePrimitiveUpdateKind::SUM_HUGEINT) {
					code = BuildSljitNativeUngroupedSumHugeintTypedExpressionTree(
					    *payload.expression_tree, function, error, payload.emit_flat_nullable_fast_path);
				} else if (primitive_kind == AggregatePrimitiveUpdateKind::SUM_DOUBLE) {
					code = BuildSljitNativeUngroupedSumDoubleTypedExpressionTree(
					    *payload.expression_tree, function, error, payload.emit_flat_nullable_fast_path);
				} else {
					error = "SLJIT aggregate typed expression-tree reducer has no primitive state kind";
					return false;
				}
			}
			break;
		default:
			break;
		}
		if (!code || !function) {
			if (error.empty()) {
				error = "SLJIT aggregate update payload has no native primitive reducer";
			}
			return false;
		}
		executable.payload_updates.emplace_back(std::move(code), function);
	}
	return true;
}

} // namespace duckdb
