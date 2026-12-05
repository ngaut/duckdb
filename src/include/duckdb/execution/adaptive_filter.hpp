//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/adaptive_filter.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/planner/table_filter_set.hpp"
#include "duckdb/common/common.hpp"
#include "duckdb/common/random_engine.hpp"
#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/common/pair.hpp"
#include "duckdb/common/time_point.hpp"

namespace duckdb {

class Logger;

struct AdaptiveFilterState {
	TimePoint monotonic_start;
};

enum class AdaptiveFilterSource : uint8_t {
	INITIAL,
	SEEDED,
};

class AdaptiveFilter {
public:
	explicit AdaptiveFilter(const Expression &expr);
	explicit AdaptiveFilter(const TableFilterSet &table_filters, vector<idx_t> filter_global_pos = {});

public:
	//! Returns whether the filter kept a new order
	bool AdaptRuntimeStatistics(double duration);

	bool Remap(const TableFilterSet &new_filters, vector<idx_t> new_ids);

	AdaptiveFilterState BeginFilter() const;
	//! Returns whether the filter kept a new order
	bool EndFilter(AdaptiveFilterState state);
	//! Continues from an order another adaptive filter of the same filters kept, measuring it before the next swap
	void Adopt(const vector<idx_t> &order);

	const vector<idx_t> &GetPermutation() const {
		return permutation;
	}

	void SetLogger(shared_ptr<Logger> logger, string file_path = "",
	               AdaptiveFilterSource source = AdaptiveFilterSource::INITIAL,
	               const vector<idx_t> &filter_identities = {});

private:
	vector<pair<string, string>> BuildInitInfo(AdaptiveFilterSource source,
	                                           const vector<idx_t> &filter_identities) const;
	void InitializeSwaps();

private:
	vector<idx_t> permutation;
	//! The pairs of positions a trial swaps, and how likely each is tried
	vector<pair<idx_t, idx_t>> swaps;
	vector<idx_t> swap_likeliness;
	//! The trials in a row in which a swap was faster, though not by the margin
	vector<idx_t> swap_wins;
	bool disable_permutations = false;
	vector<idx_t> filter_global_pos;
	//! used for adaptive expression reordering
	idx_t swap_idx = 0;
	idx_t right_random_border = 0;
	idx_t observe_interval = 0;
	idx_t execute_interval = 0;
	//! The runtimes of the vectors filtered since the current phase began
	vector<double> runtimes;
	//! The typical runtime of the order before the swap under observation
	double prev_runtime = 0;
	bool observe = false;
	bool warmup = false;
	unique_ptr<RandomEngine> generator;
	shared_ptr<Logger> logger;
	string log_file_path;
};
} // namespace duckdb
