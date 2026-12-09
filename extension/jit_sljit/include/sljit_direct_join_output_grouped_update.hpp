//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_direct_join_output_grouped_update.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_direct_join_output_aggregate_state.hpp"
#include "sljit_grouped_update_runtime.hpp"

namespace duckdb {

//! The direct join output's grouped update, set up on its first use: it reads the descriptor's sources
static SljitGroupedUpdate &SljitDirectJoinOutputGroupedUpdate(SljitDirectJoinOutputAggregateStrategy &strategy) {
	if (!strategy.grouped_update) {
		strategy.grouped_update = make_shared_ptr<SljitGroupedUpdate>();
		auto &sources = strategy.grouped_update_sources;
		sources.group_sources = &strategy.descriptor.group_sources;
		sources.payload_source_indices = &strategy.descriptor.payload_source_indices;
		sources.payload_source_layout = strategy.descriptor.payload_source_layout;
		sources.elision_path = "projection_aggregate.input_vector_grouped_update";
	}
	return *strategy.grouped_update;
}

} // namespace duckdb
