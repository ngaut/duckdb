//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_native_leg_pool.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/atomic.hpp"
#include "duckdb/common/common.hpp"

#include <algorithm>
#include <array>

namespace duckdb {

//! Decides whether the region or DuckDB's operators run a class of a pipeline's reads faster, for all the region's
//! threads. One thread at a time measures (SljitNativeLegMeasurement) and adds the ratio of each pair of legs it ran,
//! while the other threads run the region. The k ratios so far decide as soon as every one of them favors the same leg
//! by more than a k-th, so a leg that is much slower reads few rows. A single ratio decides only for the region: a leg
//! whose thread was preempted looks slow, and giving up generated code by mistake can cost several times the query,
//! where keeping it costs what the cost model accepted. After MAX_PAIRS ratios their median decides, so a leg whose
//! thread was preempted or moved to a slower core sways only its own pair. DuckDB's operators then keep the class's
//! remaining reads only when they were faster beyond the measurement's noise
class SljitNativeLegPool {
public:
	static constexpr idx_t MAX_PAIRS = 16;

	//! Whether the calling thread now measures; it does until it calls Release
	bool Claim() {
		return !claimed.exchange(true, std::memory_order_acquire);
	}
	void Release() {
		claimed.store(false, std::memory_order_release);
	}

	bool Decided() const {
		return state.load(std::memory_order_acquire) != State::UNDECIDED;
	}
	//! Whether DuckDB's operators take the class's reads; only once decided
	bool Native() const {
		return state.load(std::memory_order_relaxed) == State::NATIVE;
	}

	//! Adds the time per row of DuckDB's leg over the region's. Only the measuring thread calls it
	void AddRatio(double native_ratio) {
		D_ASSERT(!Decided());
		native_ratios[pair_count++] = native_ratio;
		const auto pairs = static_cast<double>(pair_count);
		const auto begin = native_ratios.begin();
		const auto end = begin + pair_count;
		const auto range = std::minmax_element(begin, end);
		const auto margin = 1 + 1 / pairs;
		if (pair_count == MAX_PAIRS || *range.first > margin ||
		    (pair_count >= MIN_NATIVE_PAIRS && *range.second < 1 / margin)) {
			std::nth_element(begin, begin + pair_count / 2, end);
			const bool native = native_ratios[pair_count / 2] < 1 - NOISE;
			state.store(native ? State::NATIVE : State::GENERATED, std::memory_order_release);
		}
	}

private:
	enum class State : uint8_t { UNDECIDED, GENERATED, NATIVE };

	static constexpr idx_t MIN_NATIVE_PAIRS = 2;
	static constexpr double NOISE = 0.03;

	atomic<bool> claimed {false};
	//! The measuring thread's: claiming the measurement hands them over
	std::array<double, MAX_PAIRS> native_ratios;
	idx_t pair_count = 0;
	atomic<State> state {State::UNDECIDED};
};

} // namespace duckdb
