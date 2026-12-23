//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_region_aggregate_fusion.cpp
//
//
//===----------------------------------------------------------------------===//

#include "sljit_region_plan_internal.hpp"

#include "sljit_region_aggregate_partial_fusion.hpp"
#include "sljit_region_aggregate_payload_fusion.hpp"
#include "sljit_region_aggregate_projection_fusion.hpp"

#include "duckdb/common/types/cast_helpers.hpp"

namespace duckdb {

static bool TryUsePrimitiveReferenceAggregateUpdate(const vector<LogicalType> &input_types,
                                                    SljitNativeRegionOpPlan &aggregate_update,
                                                    bool render_diagnostics) {
	if (aggregate_update.Kind() != SljitNativeRegionOpKind::AGGREGATE_UPDATE ||
	    aggregate_update.AggregateUpdate().generated_update) {
		return false;
	}
	auto &sink = aggregate_update.AggregateUpdate().sink_info;
	const bool grouped_state =
	    (sink.Kind() == ExecutionRegionSinkKind::HASH_AGGREGATE_UPDATE ||
	     sink.Kind() == ExecutionRegionSinkKind::PERFECT_HASH_AGGREGATE_UPDATE) &&
	    sink.contract.native_grouped_state_contract.status == ExecutionRegionStateContractStatus::READY;
	if (sink.Kind() != ExecutionRegionSinkKind::UNGROUPED_AGGREGATE_UPDATE && !grouped_state) {
		return false;
	}

	// a perfect hash's kernel takes more payloads than the updates of the states DuckDB's table resolves
	const bool perfect_hash = sink.Kind() == ExecutionRegionSinkKind::PERFECT_HASH_AGGREGATE_UPDATE;
	vector<SljitNativeRegionExpressionPlan> payloads;
	payloads.reserve(sink.aggregates.size());
	for (auto &aggregate : sink.aggregates) {
		SljitNativeRegionExpressionPlan payload;
		if (!TryBuildSljitPrimitiveReferencePayload(input_types, aggregate, payload, grouped_state, perfect_hash,
		                                            render_diagnostics)) {
			return false;
		}
		payloads.push_back(std::move(payload));
	}
	// admit exactly the payloads one kernel compiles together: without aggregates a perfect hash's kernel still marks
	// its groups, and no other kernel has anything to do
	const bool supported = perfect_hash    ? SljitPerfectHashGroupLookupSupported(sink, payloads)
	                       : grouped_state ? SljitGroupedStateAddressPayloadsSupported(sink, payloads)
	                                       : !payloads.empty();
	if (!supported) {
		return false;
	}

	aggregate_update.AggregateUpdate().input_types = input_types;
	aggregate_update.AggregateUpdate().payloads = std::move(payloads);
	aggregate_update.AggregateUpdate().generated_update = true;
	if (render_diagnostics) {
		AppendSljitAggregateUpdateDiagnostic(aggregate_update.AggregateUpdate(), "payload_update=generated-primitive");
		if (perfect_hash) {
			AppendSljitAggregateUpdateDiagnostic(aggregate_update.AggregateUpdate(),
			                                     "grouped_state_lookup=generated-perfect-hash");
		} else if (grouped_state) {
			AppendSljitAggregateUpdateDiagnostic(aggregate_update.AggregateUpdate(),
			                                     "grouped_state_lookup=native-state-address");
		}
	}
	return true;
}

//! An aggregate that absorbed the projection before it reads that projection's input, and computes its operator too
static void SljitAbsorbProjectionInput(const SljitNativeRegionOpPlan &projection, SljitNativeRegionOpPlan &aggregate) {
	aggregate.input_is_operator_input = projection.input_is_operator_input;
	aggregate.operator_index = projection.operator_index;
}

void FusePrimitiveAggregateUpdates(SljitNativeRegionPlan &region, const vector<LogicalType> &region_input_types,
                                   bool render_diagnostics) {
	bool changed;
	do {
		changed = false;
		auto input_types = region_input_types;
		idx_t op_idx = 0;
		while (op_idx + 1 < region.ops.size()) {
			auto &op = region.ops[op_idx];
			auto &next = region.ops[op_idx + 1];
			if (TryComposePrimitiveAggregatePayloadsThroughProjection(input_types, op, next, render_diagnostics)) {
				SljitAbsorbProjectionInput(op, next);
				region.ops.erase(region.ops.begin() + NumericCast<int64_t>(op_idx));
				changed = true;
				op_idx = 0;
				input_types = region_input_types;
				continue;
			}
			if (TryFuseNativeProjectionIntoPerfectHashAggregateUpdate(input_types, op, next, render_diagnostics)) {
				SljitAbsorbProjectionInput(op, next);
				region.ops.erase(region.ops.begin() + NumericCast<int64_t>(op_idx));
				changed = true;
				op_idx = 0;
				input_types = region_input_types;
				continue;
			}
			if (TryFuseNativeProjectionIntoPrimitiveAggregateUpdate(input_types, op, next, render_diagnostics)) {
				SljitAbsorbProjectionInput(op, next);
				region.ops.erase(region.ops.begin() + NumericCast<int64_t>(op_idx));
				changed = true;
				op_idx = 0;
				input_types = region_input_types;
				continue;
			}
			if (TryPartiallyFuseNativeProjectionIntoPerfectHashAggregateUpdate(input_types, op, next,
			                                                                   render_diagnostics)) {
				next.input_is_operator_input = false;
				changed = true;
				input_types = op.output_types;
				op_idx++;
				continue;
			}
			if (TryPartiallyFuseNativeProjectionIntoRegularHashAggregateUpdate(input_types, op, next,
			                                                                   render_diagnostics)) {
				next.input_is_operator_input = false;
				changed = true;
				input_types = op.output_types;
				op_idx++;
				continue;
			}
			input_types = op.output_types;
			op_idx++;
		}
		input_types = region_input_types;
		for (auto &op : region.ops) {
			if (TryUsePrimitiveReferenceAggregateUpdate(input_types, op, render_diagnostics)) {
				changed = true;
			}
			input_types = op.output_types;
		}
	} while (changed);
}

} // namespace duckdb
