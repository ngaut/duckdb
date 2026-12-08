//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_direct_join_output_grouped_update.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_dense_group_domain.hpp"
#include "sljit_direct_join_output_aggregate_state.hpp"
#include "sljit_grouped_update_runtime.hpp"

namespace duckdb {

static bool SljitTryBuildDirectJoinOutputAggregateDenseDomain(const SljitDirectJoinOutputAggregateStrategy &strategy,
                                                              const SljitJoinProjectionAggregateDescriptor &descriptor,
                                                              ExecutionDenseGroupDomain &domain) {
	domain = ExecutionDenseGroupDomain();
	if (!strategy.source_distinct_counts || !strategy.source_min_values || !strategy.source_max_values ||
	    descriptor.group_sources.size() != 1) {
		return false;
	}
	auto &group_source = descriptor.group_sources[0];
	if (group_source.source_kind != ExecutionRowPointerGroupKeySourceKind::INPUT_VECTOR ||
	    group_source.input_vector_index >= descriptor.input_sources.size()) {
		return false;
	}
	if (group_source.cast_kind != ExecutionRowPointerGroupKeyCastKind::NONE &&
	    group_source.cast_kind != ExecutionRowPointerGroupKeyCastKind::INT64_TO_INT32) {
		return false;
	}
	auto &input_source = descriptor.input_sources[group_source.input_vector_index];
	if (input_source.kind != SljitJoinProjectionAggregateInputKind::HASH_JOIN_LHS_INPUT) {
		return false;
	}
	const auto source_idx = input_source.input_idx;
	if (source_idx >= strategy.source_distinct_counts->size() || source_idx >= strategy.source_min_values->size() ||
	    source_idx >= strategy.source_max_values->size()) {
		return false;
	}
	return SljitTryBuildDenseGroupDomainFromStats(
	    group_source.target_physical_type, (*strategy.source_distinct_counts)[source_idx],
	    (*strategy.source_min_values)[source_idx], (*strategy.source_max_values)[source_idx], domain);
}

//! The direct join output's grouped update, set up on its first use: it reads the descriptor's sources
static SljitGroupedUpdate &SljitDirectJoinOutputGroupedUpdate(SljitDirectJoinOutputAggregateStrategy &strategy) {
	if (!strategy.grouped_update) {
		strategy.grouped_update = make_shared_ptr<SljitGroupedUpdate>();
		auto &sources = strategy.grouped_update_sources;
		sources.group_sources = &strategy.descriptor.group_sources;
		sources.payload_source_indices = &strategy.descriptor.payload_source_indices;
		sources.payload_source_layout = strategy.descriptor.payload_source_layout;
		if (SljitTryBuildDirectJoinOutputAggregateDenseDomain(strategy, strategy.descriptor,
		                                                      strategy.dense_group_domain)) {
			sources.dense_domain = &strategy.dense_group_domain;
		}
		sources.elision_path = "projection_aggregate.input_vector_grouped_update";
	}
	return *strategy.grouped_update;
}

} // namespace duckdb
