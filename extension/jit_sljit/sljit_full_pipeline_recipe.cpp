//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_full_pipeline_recipe.cpp
//
//
//===----------------------------------------------------------------------===//

#include "sljit_full_pipeline_recipe.hpp"

#include "duckdb/common/constants.hpp"

#include "sljit_expression_plan_tree.hpp"
#include "sljit_full_pipeline_recipe_sequence_builder.hpp"
#include "sljit_projection_source_runtime.hpp"

#include <utility>

namespace duckdb {

static constexpr idx_t SLJIT_PRIMITIVE_STATE_SOURCE_MIN_SEMANTIC_BYTES = 128;

static bool SljitPrimitiveAggregateStateKindsCanCombine(AggregatePrimitiveUpdateKind source,
                                                        AggregatePrimitiveUpdateKind target) {
	switch (target) {
	case AggregatePrimitiveUpdateKind::SUM_INT64:
		return AggregatePrimitiveFacts(source).AccumulatesInto(AggregatePrimitiveStateType::INT64);
	case AggregatePrimitiveUpdateKind::SUM_HUGEINT:
		return AggregatePrimitiveFacts(source).AccumulatesInto(AggregatePrimitiveStateType::HUGEINT) ||
		       AggregatePrimitiveFacts(source).AccumulatesInto(AggregatePrimitiveStateType::INT64);
	case AggregatePrimitiveUpdateKind::SUM_DOUBLE:
		return source == AggregatePrimitiveUpdateKind::SUM_DOUBLE;
	default:
		return false;
	}
}

static idx_t SljitPrimitiveAggregateStateSemanticBytes(const ExecutionRegionPrimitiveAggregateStateLane &lane) {
	const auto kind = lane.primitive_update_kind;
	auto bytes = AggregatePrimitiveFacts(kind).StateValueSize(lane.return_type.InternalType());
	if (AggregatePrimitiveFacts(kind).HasSetFlag()) {
		bytes += sizeof(uint64_t);
	}
	return bytes;
}

static bool SljitTryBindPrimitiveAggregateStateSource(const SljitNativeAggregateStateSourcePlan &source,
                                                      const vector<SljitExecutableRegionOp> &ops, idx_t aggregate_idx,
                                                      vector<ExecutionAggregateStateCombineLane> &lanes) {
	if (source.function_name != "hash_aggregate_scan" || !source.state_scan_contract.primitive_aggregate_batch_ready ||
	    aggregate_idx >= ops.size()) {
		return false;
	}
	auto &aggregate_op = ops[aggregate_idx];
	auto &sink_aggregates = aggregate_op.AggregateUpdate().plan.sink_info.aggregates;
	auto &payloads = aggregate_op.AggregateUpdate().payloads;
	if (sink_aggregates.empty() || sink_aggregates.size() != payloads.size()) {
		return false;
	}
	vector<ExecutionAggregateStateCombineLane> candidate;
	candidate.reserve(sink_aggregates.size());
	for (idx_t target_idx = 0; target_idx < sink_aggregates.size(); target_idx++) {
		auto &target = sink_aggregates[target_idx];
		auto &payload = payloads[target_idx];
		if (!target.primitive_update_ready) {
			return false;
		}
		ExecutionAggregateStateCombineLane lane;
		lane.target_aggregate_index = target.aggregate_index;
		if (target.primitive_update_kind == AggregatePrimitiveUpdateKind::COUNT_STAR) {
			if (target.child_count != 0) {
				return false;
			}
			lane.source_kind = ExecutionAggregateStateCombineSourceKind::ROW_COUNT;
			candidate.push_back(lane);
			continue;
		}
		idx_t source_output_idx;
		if (target.child_count != 1 || target.child_types.size() != 1 ||
		    !SljitTryGetAggregatePayloadReferenceInputIndex(payload, source_output_idx)) {
			return false;
		}
		optional_ptr<const ExecutionRegionPrimitiveAggregateStateLane> source_lane;
		for (auto &candidate_lane : source.state_scan_contract.primitive_aggregate_lanes) {
			if (candidate_lane.source_output_index == source_output_idx) {
				source_lane = candidate_lane;
				break;
			}
		}
		if (!source_lane) {
			return false;
		}
		if (source_lane->return_type != target.child_types[0] ||
		    !SljitPrimitiveAggregateStateKindsCanCombine(source_lane->primitive_update_kind,
		                                                 target.primitive_update_kind)) {
			return false;
		}
		lane.source_aggregate_index = source_lane->aggregate_index;
		candidate.push_back(lane);
	}
	idx_t semantic_state_bytes = 0;
	vector<idx_t> counted_source_aggregates;
	for (auto &mapping : candidate) {
		if (mapping.source_kind != ExecutionAggregateStateCombineSourceKind::AGGREGATE_STATE) {
			continue;
		}
		bool already_counted = false;
		for (auto aggregate_index : counted_source_aggregates) {
			if (aggregate_index == mapping.source_aggregate_index) {
				already_counted = true;
				break;
			}
		}
		if (already_counted) {
			continue;
		}
		for (auto &source_lane : source.state_scan_contract.primitive_aggregate_lanes) {
			if (source_lane.aggregate_index == mapping.source_aggregate_index) {
				semantic_state_bytes += SljitPrimitiveAggregateStateSemanticBytes(source_lane);
				counted_source_aggregates.push_back(mapping.source_aggregate_index);
				break;
			}
		}
	}
	// Narrow scans are already cheaper through DuckDB's finalized vector path.
	// Elide materialization only once the mapped state row spans enough semantic
	// payload to recover at least two typical cache lines per row-major visit.
	if (semantic_state_bytes < SLJIT_PRIMITIVE_STATE_SOURCE_MIN_SEMANTIC_BYTES) {
		return false;
	}
	lanes = std::move(candidate);
	return true;
}

class SljitFullPipelineRecipeBuilder {
public:
	SljitFullPipelineRecipeBuilder(const vector<SljitExecutableRegionOp> &ops_p,
	                               const SljitNativeAggregateStateSourcePlan &source_p,
	                               const vector<LogicalType> &source_output_types_p,
	                               const vector<Value> &source_min_values_p, const vector<Value> &source_max_values_p,
	                               idx_t source_filter_idx_p)
	    : ops(ops_p), source(source_p), source_filter_idx(source_filter_idx_p),
	      walker(ops_p, source_output_types_p, source_min_values_p, source_max_values_p) {
	}

	SljitFullPipelineRecipePlan Build() const {
		SljitFullPipelineRecipe recipe;
		if (!walker.TryMakeRecipe(recipe)) {
			return SljitFullPipelineRecipePlan();
		}
		BindPrimitiveAggregateStateSource(recipe);
		BindFiltersHoldSequence(recipe);
		recipe.source_filter_idx = source_filter_idx;
		return SljitMakeFullPipelinePrimitiveRecipePlan(std::move(recipe));
	}

private:
	//! A chunk whose zone maps prove the source's filter needs no step to evaluate it: its generated filter passes the
	//! rows on, and an ungrouped sink that fused it runs its unfiltered update, whose code the filter's implications
	//! (non-NULL inputs, narrowed ranges) still hold for
	void BindFiltersHoldSequence(SljitFullPipelineRecipe &recipe) const {
		if (source_filter_idx == DConstants::INVALID_INDEX) {
			return;
		}
		auto sequence = recipe.primitive_sequence;
		bool evaluates_source_filter = false;
		for (idx_t step_idx = 0; step_idx < sequence.Count(); step_idx++) {
			auto &step = sequence.Step(step_idx);
			if (step.kind == SljitFullPipelinePrimitiveKind::GENERATED_FILTER &&
			    step.generated_filter.filter_idx == source_filter_idx) {
				step = SljitFullPipelinePrimitiveStep::HeldFilter(step.generated_filter);
				evaluates_source_filter = true;
				continue;
			}
			SljitUngroupedAggregateUpdatePrimitive unfiltered;
			if (step.kind == SljitFullPipelinePrimitiveKind::UNGROUPED_AGGREGATE_UPDATE &&
			    step.ungrouped_aggregate_update.filter_idx == source_filter_idx &&
			    SljitTryBindUngroupedAggregateUpdatePrimitive(ops, step.ungrouped_aggregate_update.aggregate_idx,
			                                                  unfiltered)) {
				step = SljitFullPipelinePrimitiveStep::UngroupedAggregateUpdate(unfiltered);
				evaluates_source_filter = true;
			}
		}
		if (evaluates_source_filter) {
			recipe.filters_hold_sequence = std::move(sequence);
		}
	}

	//! An ungrouped aggregate fed straight by an aggregate-state scan combines the scanned states instead of rows
	void BindPrimitiveAggregateStateSource(SljitFullPipelineRecipe &recipe) const {
		auto &sequence = recipe.primitive_sequence;
		if (sequence.Count() != 2 || sequence.Step(0).kind != SljitFullPipelinePrimitiveKind::SOURCE_FETCH ||
		    sequence.Step(1).kind != SljitFullPipelinePrimitiveKind::UNGROUPED_AGGREGATE_UPDATE ||
		    sequence.Step(1).ungrouped_aggregate_update.filter_idx != DConstants::INVALID_INDEX) {
			return;
		}
		SljitTryBindPrimitiveAggregateStateSource(source, ops,
		                                          sequence.Step(1).ungrouped_aggregate_update.aggregate_idx,
		                                          recipe.primitive_aggregate_state_source_lanes);
	}

private:
	const vector<SljitExecutableRegionOp> &ops;
	const SljitNativeAggregateStateSourcePlan &source;
	//! The op evaluating the source's table filters, or INVALID_INDEX when storage evaluates them
	idx_t source_filter_idx;
	SljitFullPipelineRecipeSequenceBuilder walker;
};

SljitFullPipelineRecipePlan BuildSljitFullPipelineRecipePlan(const vector<SljitExecutableRegionOp> &ops,
                                                             const SljitNativeAggregateStateSourcePlan &source,
                                                             const vector<LogicalType> &source_output_types,
                                                             const vector<Value> &source_min_values,
                                                             const vector<Value> &source_max_values,
                                                             idx_t source_filter_idx) {
	return SljitFullPipelineRecipeBuilder(ops, source, source_output_types, source_min_values, source_max_values,
	                                      source_filter_idx)
	    .Build();
}

} // namespace duckdb
