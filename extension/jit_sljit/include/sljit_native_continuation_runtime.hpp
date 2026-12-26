//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_native_continuation_runtime.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_filter_runtime.hpp"
#include "sljit_native_leg_pool.hpp"
#include "sljit_projection_executor_runtime.hpp"
#include "sljit_region_adapter_scratch.hpp"
#include "sljit_region_executable.hpp"
#include "sljit_runtime_batch_runtime.hpp"

#include <algorithm>
#include <array>

namespace duckdb {

//! One thread's side of the pooled leg measurements. The legs alternate read by read, so both see the pipeline's state
//! warm up alike (the first chunks of an aggregate touch most of its groups for the first time). A read is timed from
//! the source's first look at the data to its next: DuckDB's side scans, filters and aggregates as it does without a
//! region, and the region's side does all of that its own way. The waits for the scan's lock are left out. Reads that
//! find few rows scan more of them, so times compare per scanned row. The thread's first read of each leg, which warms
//! its code, is left out. Each of DuckDB's reads is compared with the generated one before it, which ran on the same
//! kind of core unless the thread just moved. The reads whose zone maps prove the source's filters are measured apart
//! from the rest, since the region runs them through different steps.
class SljitNativeLegMeasurement {
public:
	static constexpr idx_t LEG_READS = SljitNativeLegPool::LEG_CHUNKS;

	SljitNativeLegMeasurement(ExecutionRegionRuntime &runtime_p, std::array<SljitNativeLegPool, 2> &pools)
	    : runtime(runtime_p), classes {{ReadClass(pools[0]), ReadClass(pools[1])}} {
	}

	//! Whether DuckDB's operators take the next read
	bool BeginRead(bool table_filters_hold) {
		auto &read_class = classes[table_filters_hold];
		auto &pool = read_class.pool.get();
		if (!pool.Decided() && read_class.read_count == 2 * LEG_READS) {
			FinishRead();
			if (!pool.Decided()) {
				pool.Decide();
				RecordDecision(pool);
			}
		}
		if (pool.Decided()) {
			return pool.Native();
		}
		current.filters_hold = table_filters_hold;
		current.native = !read_class.last_native;
		current.start = ExecutionClockNanos();
		reading = true;
		return current.native;
	}

	void EndRead(idx_t scanned_rows) {
		if (!reading) {
			return;
		}
		reading = false;
		current.nanos = ExecutionClockNanos() - current.start;
		if (scanned_rows == 0) {
			// it took the rest of the rows the read before it scanned
			previous.nanos += current.nanos;
			return;
		}
		FinishRead();
		auto &read_class = classes[current.filters_hold];
		read_class.last_native = current.native;
		previous = current;
		previous.rows = scanned_rows;
		previous.warm = ++read_class.read_count > 2;
	}

	//! Runs work the read before left behind, on that read's time
	template <class WORK>
	auto FinishPreviousRead(WORK &&work) -> decltype(work()) {
		if (!reading) {
			return work();
		}
		const auto start = ExecutionClockNanos();
		auto result = work();
		const auto nanos = ExecutionClockNanos() - start;
		previous.nanos += nanos;
		current.start += nanos;
		return result;
	}

private:
	struct Read {
		bool filters_hold = false;
		bool native = false;
		bool warm = false;
		int64_t start = 0;
		int64_t nanos = 0;
		//! none once its time is recorded
		idx_t rows = 0;
	};

	struct ReadClass {
		explicit ReadClass(SljitNativeLegPool &pool_p) : pool(pool_p) {
		}

		reference<SljitNativeLegPool> pool;
		idx_t read_count = 0;
		bool last_native = true;
		//! The generated read DuckDB's next one is compared with, or 0
		int64_t generated_nanos_per_row = 0;
	};

	//! Records the time of the read before, which no later one adds to
	void FinishRead() {
		auto &read_class = classes[previous.filters_hold];
		auto &pool = read_class.pool.get();
		const auto rows = previous.rows;
		previous.rows = 0;
		if (rows == 0 || !previous.warm || pool.Decided()) {
			return;
		}
		constexpr auto scale = SljitNativeLegPool::RATIO_SCALE;
		const auto nanos_per_row =
		    std::max<int64_t>(std::max<int64_t>(previous.nanos, 1) * scale / NumericCast<int64_t>(rows), 1);
		if (!previous.native) {
			read_class.generated_nanos_per_row = nanos_per_row;
			return;
		}
		if (read_class.generated_nanos_per_row != 0) {
			pool.AddRatio(nanos_per_row * scale / read_class.generated_nanos_per_row);
			read_class.generated_nanos_per_row = 0;
			if (pool.Decided()) {
				RecordDecision(pool);
			}
		}
	}

	void RecordDecision(const SljitNativeLegPool &pool) {
		if (runtime.TraceRuntime()) {
			runtime.RecordJitRuntimePath(pool.Native() ? "native_leg_measurement.native"
			                                           : "native_leg_measurement.generated");
		}
	}

private:
	ExecutionRegionRuntime &runtime;
	//! The reads whose rows the source's filters test, and those whose zone maps prove them
	std::array<ReadClass, 2> classes;
	Read current;
	Read previous;
	bool reading = false;
};

//! Turns the chunks a source reads natively into the ones DuckDB's scan hands its operators: the layout differs
class SljitNativeContinuation {
public:
	explicit SljitNativeContinuation(SljitExecutableNativeContinuation &plan_p)
	    : plan(plan_p), ops(plan_p.source_ops), adapters(ops.size()), projections(ops.size()) {
		for (idx_t op_idx = 0; op_idx < ops.size(); op_idx++) {
			adapters[op_idx].resize(ops[op_idx].Projections().size());
		}
	}

	DataChunk &Prepare(ExecutionRegionRuntime &runtime, DataChunk &input) {
		reference<DataChunk> current(input);
		for (idx_t op_idx = 0; op_idx < ops.size(); op_idx++) {
			auto &output = Output(runtime, op_idx);
			output.Reset();
			SljitExecuteProjection(runtime, *this, op_idx, ops[op_idx], current.get(), output);
			current = output;
		}
		if (runtime.TraceRuntime()) {
			runtime.RecordJitRuntimePath("source.native_continuation", input.size());
			runtime.RecordJitRuntimeProof(ExecutionRegionJitRuntimeProof::NATIVE_CONTINUATION, input.size());
		}
		return current.get();
	}

	const SljitExecutableNativeContinuation &Plan() const {
		return plan;
	}

	SljitExpressionAdapterScratch &ExpressionAdapterScratch(idx_t op_idx, idx_t col_idx) {
		return adapters[op_idx][col_idx];
	}

	SljitProjectionAdapterScratch &ProjectionScratch(idx_t op_idx) {
		return projections[op_idx];
	}

private:
	DataChunk &Output(ExecutionRegionRuntime &runtime, idx_t op_idx) {
		if (outputs.size() <= op_idx) {
			outputs.resize(op_idx + 1);
		}
		if (!outputs[op_idx]) {
			outputs[op_idx] = make_uniq<DataChunk>();
			outputs[op_idx]->Initialize(runtime.GetAllocator(), ops[op_idx].output_types);
		}
		return *outputs[op_idx];
	}

private:
	SljitExecutableNativeContinuation &plan;
	vector<SljitExecutableRegionOp> &ops;
	vector<vector<SljitExpressionAdapterScratch>> adapters;
	vector<SljitProjectionAdapterScratch> projections;
	vector<unique_ptr<DataChunk>> outputs;
};

//! Which chunks of a step DuckDB's operators take. A region whose sink takes chunks of either side is measured; any
//! other decides once, on its first chunk, or after its own batches decided when the first chunk left it pending
class SljitNativeContinuationDecision {
public:
	SljitNativeContinuationDecision(ExecutionRegionRuntime &runtime_p,
	                                optional_ptr<SljitExecutableNativeContinuation> plan,
	                                std::array<SljitNativeLegPool, 2> &leg_pools)
	    : runtime(runtime_p), measurement(runtime_p, leg_pools) {
		if (plan && (!plan->measured || runtime.MeasureNativeLegs())) {
			continuation = make_uniq<SljitNativeContinuation>(*plan);
			measured = plan->measured;
		}
	}

	bool MayContinueNatively() const {
		return continuation != nullptr;
	}

	//! Whether the source reads the next chunk natively. PENDING_HANDOVER reports the decision of a step whose first
	//! chunk left it pending
	template <class PENDING_HANDOVER>
	bool BeginRead(bool table_filters_hold, PENDING_HANDOVER &&pending_handover) {
		if (measured) {
			return measurement.BeginRead(table_filters_hold);
		}
		if (!asked) {
			// either side can run the first chunk, whichever the step decides for
			return true;
		}
		if (handover == SljitNativeHandover::PENDING) {
			handover = pending_handover();
		}
		return handover == SljitNativeHandover::NATIVE;
	}

	void EndRead(idx_t scanned_rows) {
		measurement.EndRead(scanned_rows);
	}

	//! The chunk DuckDB's operators take, or null when the step runs it. HANDS_OVER decides an unmeasured step on its
	//! first chunk. FLUSH sinks the rows the step holds before DuckDB's operators take a chunk, and returns whether
	//! that finished the pipeline: the chunk then is not handed over
	template <class HANDS_OVER, class FLUSH>
	optional_ptr<DataChunk> ContinuesNatively(DataChunk &input, bool read_natively, HANDS_OVER &&hands_over,
	                                          FLUSH &&flush) {
		if (!continuation) {
			return nullptr;
		}
		bool native = read_natively;
		if (!measured) {
			if (!asked) {
				D_ASSERT(read_natively);
				asked = true;
				handover = hands_over(continuation->Plan());
			}
			if (handover == SljitNativeHandover::GENERATED) {
				continuation.reset();
				return nullptr;
			}
			// a chunk the source read for the region before the step decided still runs through it
			native = read_natively && handover == SljitNativeHandover::NATIVE;
		}
		const bool hands_over_now = native && !previous_native;
		previous_native = native;
		if (!native || (hands_over_now && measurement.FinishPreviousRead(flush))) {
			return nullptr;
		}
		return &continuation->Prepare(runtime, input);
	}

private:
	ExecutionRegionRuntime &runtime;
	unique_ptr<SljitNativeContinuation> continuation;
	bool measured = false;
	bool asked = false;
	SljitNativeHandover handover = SljitNativeHandover::PENDING;
	SljitNativeLegMeasurement measurement;
	bool previous_native = false;
};

} // namespace duckdb
