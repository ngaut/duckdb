#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/optimizer/expression_heuristics.hpp"
#include "duckdb/execution/adaptive_filter.hpp"
#include "duckdb/logging/logger.hpp"
#include "duckdb/planner/table_filter.hpp"
#include "duckdb/common/enum_util.hpp"
#include "duckdb/common/numeric_utils.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/planner/table_filter_set.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/expression/expression_barrier.hpp"

namespace duckdb {

AdaptiveFilter::AdaptiveFilter(const Expression &expr) : observe_interval(10), execute_interval(20), warmup(true) {
	auto &conj_expr = expr.Cast<BoundConjunctionExpression>();
	D_ASSERT(conj_expr.GetChildren().size() > 1);
	for (idx_t idx = 0; idx < conj_expr.GetChildren().size(); idx++) {
		permutation.push_back(idx);
		if (conj_expr.GetChildren()[idx]->CanThrow() || ExpressionBarrier::Contains(*conj_expr.GetChildren()[idx])) {
			disable_permutations = true;
		}
	}
	InitializeSwaps();
}

AdaptiveFilter::AdaptiveFilter(const TableFilterSet &table_filters, vector<idx_t> filter_global_pos_p)
    : observe_interval(10), execute_interval(20), warmup(true) {
	permutation = ExpressionHeuristics::GetInitialOrder(table_filters);
	for (auto &entry : table_filters.ColumnFilters()) {
		auto &expr_filter = ExpressionFilter::GetExpressionFilter(entry.Filter(), "AdaptiveFilter");
		if (expr_filter.expr->CanThrow() || ExpressionBarrier::Contains(*expr_filter.expr)) {
			// a filter that can throw must keep the order the optimizer put it in
			disable_permutations = true;
		}
	}
	filter_global_pos = std::move(filter_global_pos_p);
	InitializeSwaps();
}

void AdaptiveFilter::InitializeSwaps() {
	// any two positions swap: a selective filter behind several others reaches the front in one step instead of
	// through orders that are slower on the way
	for (idx_t left = 0; left < permutation.size(); left++) {
		for (idx_t right = left + 1; right < permutation.size(); right++) {
			swaps.emplace_back(left, right);
			swap_likeliness.push_back(100);
			swap_wins.push_back(0);
		}
	}
	right_random_border = 100 * swaps.size();
}

bool AdaptiveFilter::Remap(const TableFilterSet &new_filters, vector<idx_t> new_ids) {
	if (new_ids.size() != filter_global_pos.size() || new_ids.size() != new_filters.ColumnFilterCount()) {
		// missing filter cant remap
		return false;
	}
	unordered_map<idx_t, idx_t> new_position_by_identity;
	for (idx_t i = 0; i < new_ids.size(); i++) {
		new_position_by_identity.emplace(new_ids[i], i);
	}
	vector<idx_t> old_to_new(filter_global_pos.size());
	for (idx_t i = 0; i < filter_global_pos.size(); i++) {
		auto it = new_position_by_identity.find(filter_global_pos[i]);
		if (it == new_position_by_identity.end()) {
			return false;
		}
		old_to_new[i] = it->second;
	}
	for (auto &p : permutation) {
		p = old_to_new[p];
	}
	filter_global_pos = std::move(new_ids);
	return true;
}

void AdaptiveFilter::SetLogger(shared_ptr<Logger> logger_p, string file_path, AdaptiveFilterSource source,
                               const vector<idx_t> &filter_identities) {
	logger = std::move(logger_p);
	log_file_path = std::move(file_path);
	if (!logger) {
		return;
	}
	DUCKDB_LOG(logger, AdaptiveFilterLogType, "INIT", log_file_path, permutation,
	           BuildInitInfo(source, filter_identities));
}

vector<pair<string, string>> AdaptiveFilter::BuildInitInfo(AdaptiveFilterSource source,
                                                           const vector<idx_t> &filter_identities) const {
	vector<pair<string, string>> info;
	info.emplace_back("source", EnumUtil::ToChars(source));
	if (!filter_identities.empty() && filter_identities.size() == permutation.size()) {
		auto columns_str = "[" +
		                   StringUtil::Join(permutation, permutation.size(), ", ",
		                                    [&](idx_t p) { return to_string(filter_identities[p]); }) +
		                   "]";
		info.emplace_back("columns", std::move(columns_str));
	}
	return info;
}

AdaptiveFilterState AdaptiveFilter::BeginFilter() const {
	if (permutation.size() <= 1 || disable_permutations) {
		return AdaptiveFilterState();
	}
	AdaptiveFilterState state;
	state.monotonic_start = TimePoint::Tick();
	return state;
}

bool AdaptiveFilter::EndFilter(AdaptiveFilterState state) {
	if (permutation.size() <= 1 || disable_permutations) {
		// nothing to permute
		return false;
	}
	return AdaptRuntimeStatistics(state.monotonic_start.ElapsedSeconds());
}

void AdaptiveFilter::Adopt(const vector<idx_t> &order) {
	D_ASSERT(order.size() == permutation.size());
	permutation = order;
	observe = false;
	runtimes.clear();
}

//! The mean of the middle half of the runtimes: a slow vector (its thread was preempted, a row group began) or a short
//! one (the last of a row group) moves neither, and averaging the rest smooths over the ticks of the timer
static double TypicalRuntime(vector<double> &runtimes) {
	std::sort(runtimes.begin(), runtimes.end());
	const auto quarter = runtimes.size() / 4;
	double sum = 0;
	for (idx_t i = quarter; i < runtimes.size() - quarter; i++) {
		sum += runtimes[i];
	}
	return sum / static_cast<double>(runtimes.size() - 2 * quarter);
}

//! Whether a trial whose remaining runtimes were all zero would still be no faster than typical
static bool TrialIsLost(vector<double> runtimes, idx_t trial_length, double typical) {
	runtimes.resize(trial_length, 0.0);
	return TypicalRuntime(runtimes) >= typical;
}

bool AdaptiveFilter::AdaptRuntimeStatistics(double duration) {
	D_ASSERT(!disable_permutations);
	runtimes.push_back(duration);
	if (warmup) {
		if (runtimes.size() == 5) {
			runtimes.clear();
			observe = false;
			warmup = false;
		}
		return false;
	}
	bool kept = false;
	if (observe && (runtimes.size() == observe_interval || TrialIsLost(runtimes, observe_interval, prev_runtime))) {
		// a lost trial ends early with the decision its last vectors could not have changed
		runtimes.resize(observe_interval, 0.0);
		// keep the swap if it saves more than the timings of a busy host vary, a sixteenth, or if it was faster in each
		// of the last few trials: keeping noise would reset the swap's likeliness and swap back and forth between
		// orders that cost the same, while a saving below the margin keeps winning
		static constexpr idx_t CONSISTENT_WINS = 3;
		const auto trial_runtime = TypicalRuntime(runtimes);
		swap_wins[swap_idx] = trial_runtime < prev_runtime ? swap_wins[swap_idx] + 1 : 0;
		const char *action;
		if (trial_runtime >= prev_runtime * 15 / 16 && swap_wins[swap_idx] < CONSISTENT_WINS) {
			// reverse swap because runtime didn't decrease
			std::swap(permutation[swaps[swap_idx].first], permutation[swaps[swap_idx].second]);

			// a swap that was slower is tried less often, but there is always a small likeliness left
			if (swap_wins[swap_idx] == 0 && swap_likeliness[swap_idx] > 1) {
				swap_likeliness[swap_idx] /= 2;
			}
			action = "reverted";
		} else {
			// keep swap because runtime decreased, reset likeliness
			swap_likeliness[swap_idx] = 100;
			swap_wins[swap_idx] = 0;
			action = "kept";
			kept = true;
		}
		if (logger) {
			DUCKDB_LOG(
			    logger, AdaptiveFilterLogType, "REORDER", log_file_path, permutation,
			    (vector<pair<string, string>> {{"action", action},
			                                   {"swap_idx", to_string(swap_idx)},
			                                   {"prev_runtime_us", StringUtil::Format("%.3f", prev_runtime * 1e6)},
			                                   {"trial_runtime_us", StringUtil::Format("%.3f", trial_runtime * 1e6)}}));
		}
		observe = false;
		runtimes.clear();
	} else if (!observe && runtimes.size() == execute_interval) {
		// save the runtime of the current order to evaluate the swap
		prev_runtime = TypicalRuntime(runtimes);

		// get swap index and swap likeliness
		if (!generator) {
			generator = make_uniq<RandomEngine>();
		}
		auto random_number = generator->NextRandomInteger(1, NumericCast<uint32_t>(right_random_border));

		swap_idx = random_number / 100;                    // index to be swapped
		idx_t likeliness = random_number - 100 * swap_idx; // random number between [0, 100)

		// check if swap is going to happen
		if (swap_likeliness[swap_idx] > likeliness) { // always true for the first swap of an index
			// swap
			std::swap(permutation[swaps[swap_idx].first], permutation[swaps[swap_idx].second]);

			// observe whether swap will be applied
			observe = true;
		}
		runtimes.clear();
	}
	return kept;
}

} // namespace duckdb
