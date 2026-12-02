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
#include "duckdb/common/mutex.hpp"

#include <algorithm>
#include <array>

namespace duckdb {

//! Decides whether the region or DuckDB's operators run a class of a pipeline's chunks faster, from the chunks of all
//! the region's threads. Each thread alternates the legs chunk by chunk (SljitNativeLegMeasurement) and adds the ratio
//! of each of DuckDB's chunks to the generated chunk before it; the first LEG_CHUNKS ratios of any threads decide for
//! all of them, so more threads measure fewer chunks each instead of every thread measuring them all. The median of the
//! ratios decides, so a chunk whose thread was preempted or moved to a slower core sways only its own pair. DuckDB's
//! operators keep the class's remaining chunks only when they were faster beyond the measurement's noise
class SljitNativeLegPool {
public:
	static constexpr idx_t LEG_CHUNKS = 16;

	bool Decided() const {
		return state.load(std::memory_order_acquire) != State::UNDECIDED;
	}
	//! Whether DuckDB's operators take the class's chunks; only once decided
	bool Native() const {
		return state.load(std::memory_order_relaxed) == State::NATIVE;
	}
	void AddRatio(int64_t native_ratio) {
		lock_guard<mutex> guard(lock);
		if (Decided()) {
			return;
		}
		native_ratios[pair_count++] = native_ratio;
		if (pair_count == LEG_CHUNKS) {
			DecideLocked();
		}
	}
	//! Decides on the ratios so far: a thread ends its own measurement before the pool filled
	void Decide() {
		lock_guard<mutex> guard(lock);
		if (!Decided()) {
			DecideLocked();
		}
	}

	//! fixed point for the times per row and their ratios
	static constexpr int64_t RATIO_SCALE = 1024;

private:
	enum class State : uint8_t { UNDECIDED, GENERATED, NATIVE };

	void DecideLocked() {
		bool native = false;
		if (pair_count != 0) {
			std::nth_element(native_ratios.begin(), native_ratios.begin() + pair_count / 2,
			                 native_ratios.begin() + pair_count);
			native = native_ratios[pair_count / 2] * NOISE_PERCENT_DENOMINATOR <
			         RATIO_SCALE * (NOISE_PERCENT_DENOMINATOR - NOISE_PERCENT);
		}
		state.store(native ? State::NATIVE : State::GENERATED, std::memory_order_release);
	}

	static constexpr int64_t NOISE_PERCENT = 3;
	static constexpr int64_t NOISE_PERCENT_DENOMINATOR = 100;

	mutex lock;
	std::array<int64_t, LEG_CHUNKS> native_ratios;
	idx_t pair_count = 0;
	atomic<State> state {State::UNDECIDED};
};

} // namespace duckdb
