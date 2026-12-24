//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/perfect_aggregate_hashtable.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/execution/base_aggregate_hashtable.hpp"
#include "duckdb/storage/arena_allocator.hpp"
#include "duckdb/common/clustered_aggregate.hpp"
#include "duckdb/execution/execution_operator_runtime.hpp"
#include "duckdb/common/row_operations/row_operations.hpp"

namespace duckdb {

struct PerfectAggregateHashTableStateLayout {
	data_ptr_t data = nullptr;
	bool *group_is_set = nullptr;
	bool *group_states_marked = nullptr;
	PerfectAggregateDeferredGroupMarks *deferred_group_marks = nullptr;
	idx_t total_groups = 0;
	idx_t tuple_size = 0;
	idx_t aggregate_state_offset = 0;
};

class PerfectAggregateHashTable : public BaseAggregateHashTable {
public:
	PerfectAggregateHashTable(ClientContext &context, Allocator &allocator, const vector<LogicalType> &group_types,
	                          vector<LogicalType> payload_types_p, vector<AggregateObject> aggregate_objects,
	                          vector<Value> group_minima, vector<idx_t> required_bits);
	~PerfectAggregateHashTable() override;

public:
	//! Get the layout of this perfect aggregate HT
	const TupleDataLayout &GetLayout() const;

	//! Add the given data to the HT
	void AddChunk(DataChunk &groups, DataChunk &payload);

	//! Expose the stable state-address layout for generated perfect-hash aggregate updates.
	PerfectAggregateHashTableStateLayout GetStateLayout();
	void ResolveStateAddresses(DataChunk &groups, Vector &addresses_out, idx_t state_offset);
	idx_t OccupiedCount() const;

	//! Sets every group the generated updates' deferred marks prove touched; a table that is done adding calls it
	//! before others read its groups
	void ResolveDeferredGroupMarks();
	//! Combines the groups [begin, end) of other into this table and returns how many of them this table did not
	//! hold. Allocations go to other's arena, so threads can combine disjoint ranges into one table at once
	idx_t CombineRange(PerfectAggregateHashTable &other, idx_t begin, idx_t end);
	//! Takes over the arena of a table whose groups were combined into this one, and counts its new groups
	void FinishCombine(PerfectAggregateHashTable &other, idx_t new_group_count);

	//! Scans up to a vector of the groups in [scan_position, scan_end) into result; threads scan disjoint ranges at
	//! once
	void Scan(idx_t &scan_position, idx_t scan_end, DataChunk &result, ArenaAllocator &allocator) const;
	//! Scans up to a vector of the groups in [scan_position, scan_end), in key order: their keys into groups and the
	//! addresses of their aggregate states into states
	void ScanGroupStates(idx_t &scan_position, idx_t scan_end, DataChunk &groups, Vector &states) const;
	//! The groups the table has room for
	idx_t Capacity() const {
		return total_groups;
	}

protected:
	Vector addresses;
	//! The required bits per group
	vector<idx_t> required_bits;
	//! The total required bits for the HT (this determines the max capacity)
	idx_t total_required_bits;
	//! The total amount of groups
	idx_t total_groups;
	//! The number of occupied groups
	idx_t occupied_count;
	//! The tuple size
	idx_t tuple_size;
	//! The number of grouping columns
	idx_t grouping_columns;

	// The actual pointer to the data
	data_ptr_t data;
	//! The owned data of the HT
	unsafe_unique_array<data_t> owned_data;
	//! Information on whether or not a specific group has any entries
	unsafe_unique_array<bool> group_is_set;
	//! Groups whose aggregate states a generated update has marked set; only generated updates read or write it
	unsafe_unique_array<bool> group_states_marked;
	PerfectAggregateDeferredGroupMarks deferred_group_marks;

	//! The minimum values for each of the group columns
	vector<Value> group_minima;

	//! Reused selection vector
	SelectionVector sel;

	//! The active arena allocator used by the aggregates for their internal state
	unique_ptr<ArenaAllocator> aggregate_allocator;
	//! Owning arena allocators that this HT has data from
	vector<unique_ptr<ArenaAllocator>> stored_allocators;

	ClusteredAggrState clustered_state;

private:
	//! Compute raw perfect-hash group ids into addresses_out
	uintptr_t *ComputeGroupLocationIds(DataChunk &groups, Vector &addresses_out);
	//! Validate raw group ids, mark occupied groups, and rewrite them to state addresses
	idx_t ResolveGroupStateAddresses(uintptr_t *address_data, idx_t count, idx_t state_offset);
	//! Try adding a chunk using the clustered aggregation path. Returns false if not applicable.
	bool AddChunkClustered(uintptr_t *address_data, DataChunk &payload);
	//! Destroy the perfect aggregate HT (called automatically by the destructor)
	void Destroy();
};

} // namespace duckdb
