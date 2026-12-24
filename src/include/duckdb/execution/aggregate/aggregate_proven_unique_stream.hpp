//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/aggregate/aggregate_proven_unique_stream.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/constants.hpp"
#include "duckdb/common/vector.hpp"

namespace duckdb {

class Vector;

//! An interval covering the keys of consecutive rows. Keys are encoded so that their unsigned order is the type's
//! order.
struct AggregateProvenUniqueRange {
	uint64_t first_key;
	uint64_t last_key;
	//! Rows of the local table's data holding the first and last keys (its rows are appended in key order)
	idx_t first_row;
	idx_t last_row;
	//! The deferred collection holding the rows, set when the thread combines
	idx_t collection = DConstants::INVALID_INDEX;
};

//! The keys of groups appended without lookups. While they strictly increase, each is a group of its own, and the
//! ranges tell which keys other threads may hold: a thread that scans scattered parts of a table leaves out the keys
//! between them. The widest gaps between the keys separate the ranges, however the groups were batched.
class AggregateProvenUniqueStream {
public:
	static constexpr idx_t MAX_RANGES = 2048;

public:
	static bool SupportsType(PhysicalType type);

	//! Appends the keys of the rows from base_row on. Returns false if a key is NULL or does not exceed the one before.
	bool Append(const Vector &keys, idx_t count, idx_t base_row);
	void Reset();

	const vector<AggregateProvenUniqueRange> &Ranges() const {
		return ranges;
	}

private:
	template <class KEY_TYPE>
	bool AppendKeys(const Vector &keys, idx_t count, idx_t base_row);
	//! Joins the ranges across the narrower half of the gaps, and ignores gaps that narrow from now on
	void CloseNarrowGaps();

private:
	vector<AggregateProvenUniqueRange> ranges;
	//! The fewest keys left out between two keys that separate ranges
	uint64_t minimum_gap = 1;
};

} // namespace duckdb
