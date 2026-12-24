//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/aggregate/primitive_aggregate_state_scan.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/execution/execution_aggregate_runtime.hpp"
#include "duckdb/execution/execution_operator_runtime.hpp"
#include "duckdb/execution/radix_partitioned_hashtable.hpp"

namespace duckdb {

//! Batches of finalized group rows whose primitive aggregate states a parent aggregate combines by lane.
class PrimitiveAggregateStateScanBatch : public ExecutionAggregateStateScanBatch {
public:
	explicit PrimitiveAggregateStateScanBatch(const RadixPartitionedHashTable &radix_ht);

public:
	void Bind(Vector &row_locations, idx_t count);
	void Reset();
	idx_t Count() const override;
	bool CombinePrimitive(const vector<ExecutionAggregateStateCombineLane> &lanes,
	                      ExecutionPrimitiveAggregateUpdateBinding &target, string &blocker) const override;

private:
	//! The primitive lanes of the rows' states
	ExecutionPrimitiveAggregateUpdateBinding source;
	const data_ptr_t *row_locations = nullptr;
	idx_t count = 0;
};

} // namespace duckdb
