//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/aggregate/radix_ht_proven_unique.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/vector.hpp"
#include "duckdb/execution/aggregate_hashtable.hpp"

namespace duckdb {

class RadixHTGlobalSinkState;

//! A key two threads' proven-unique rows share: the source row's states combine into the target row's
struct RadixHTSharedEdge {
	idx_t source_collection;
	idx_t source_row;
	idx_t target_collection;
	idx_t target_row;
};

//! Threads that each append a strictly increasing key prove the keys of their own rows unique, and record the key
//! ranges they covered. When the ranges of all threads are disjoint, their rows are the finalized groups as they are.
class RadixHTProvenUnique {
public:
	//! Whether the contributions of all threads are duplicate free but for the shared edges returned. Collections are
	//! numbered in the order the contributions hold them.
	static bool AreDisjoint(RadixHTGlobalSinkState &gstate, vector<RadixHTSharedEdge> &edges);
	//! Combines the states of each shared key's other rows into its first row, and marks those other rows as skipped
	//! in the partitions the collections were published to.
	static void CombineSharedEdges(ClientContext &context, RadixHTGlobalSinkState &gstate,
	                               const vector<RadixHTSharedEdge> &edges);
};

} // namespace duckdb
