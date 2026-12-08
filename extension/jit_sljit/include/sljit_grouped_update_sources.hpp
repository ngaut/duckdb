//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_grouped_update_sources.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_region_executable.hpp"

#include "duckdb/execution/execution_aggregate_runtime.hpp"

namespace duckdb {

class SljitGroupedUpdate;

//! How a grouped update reads the batches it takes: the group keys and payloads are columns of the batch (keys cast or
//! transformed as their sources say), and what is known of them. The vectors belong to the caller and stay put while
//! the update holds rows: a caller that changes them between batches (cast proofs) flushes first
struct SljitGroupedUpdateSources {
	optional_ptr<const vector<ExecutionRowPointerGroupKeySource>> group_sources;
	optional_ptr<const vector<idx_t>> payload_source_indices;
	SljitAggregatePayloadSourceLayout payload_source_layout = SljitAggregatePayloadSourceLayout::DIRECT_PER_LANE;
	optional_ptr<const vector<bool>> payload_source_not_null;
	optional_ptr<const ExecutionDenseGroupDomain> dense_domain;
	//! the materialization elision a batch's update records
	const char *elision_path = "grouped_update";
};

} // namespace duckdb
