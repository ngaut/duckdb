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

//! One thread's side of a pooled leg measurement. The legs alternate chunk by chunk, so both see the pipeline's state
//! warm up alike (the first chunks of an aggregate touch most of its groups for the first time). Each chunk is timed
//! from one source chunk to the next, without the source's fetch: the fetch is the same for either leg and holds the
//! waits for the scan's lock, which would bury the legs' difference. The thread's first chunk of each leg, which warms
//! its code, is left out. Each of DuckDB's chunks is compared with the generated chunk before it, which ran on the same
//! kind of core unless the thread just moved.
class SljitNativeLegMeasurement {
public:
	static constexpr idx_t LEG_CHUNKS = SljitNativeLegPool::LEG_CHUNKS;

	explicit SljitNativeLegMeasurement(SljitNativeLegPool &pool_p) : pool(pool_p) {
	}

	//! Whether DuckDB's operators take the class's next chunk
	bool TakesNative() {
		if (pool.Decided()) {
			return pool.Native();
		}
		const auto chunk = chunk_count++;
		if (chunk < 2 * LEG_CHUNKS) {
			return IsNativeChunk(chunk);
		}
		pool.Decide();
		return pool.Native();
	}

	//! The time and rows of the class's latest chunk
	void Attribute(int64_t nanos, idx_t rows) {
		const auto chunk = chunk_count - 1;
		if (chunk < 2 || chunk >= 2 * LEG_CHUNKS || rows == 0 || pool.Decided()) {
			return;
		}
		constexpr auto scale = SljitNativeLegPool::RATIO_SCALE;
		const auto nanos_per_row = std::max<int64_t>(nanos, 1) * scale / NumericCast<int64_t>(rows);
		if (!IsNativeChunk(chunk)) {
			generated_chunk = chunk;
			generated_nanos_per_row = nanos_per_row;
			return;
		}
		if (generated_chunk + 1 == chunk) {
			pool.AddRatio(nanos_per_row * scale / std::max<int64_t>(generated_nanos_per_row, 1));
		}
	}

	bool Decided() const {
		return pool.Decided();
	}

private:
	static bool IsNativeChunk(idx_t chunk) {
		return chunk % 2 == 1;
	}

private:
	SljitNativeLegPool &pool;
	idx_t chunk_count = 0;
	idx_t generated_chunk = 0;
	int64_t generated_nanos_per_row = 0;
};

//! Turns the chunks a region fetches through its source contract into the chunks DuckDB's scan would have produced,
//! with the source's own filters and layout repair, once the region handed its pipeline to DuckDB's operators
class SljitNativeContinuation {
public:
	explicit SljitNativeContinuation(SljitExecutableNativeContinuation &plan_p)
	    : plan(plan_p), ops(plan_p.source_ops), adapters(ops.size()), projections(ops.size()) {
		for (idx_t op_idx = 0; op_idx < ops.size(); op_idx++) {
			auto &op = ops[op_idx];
			adapters[op_idx].resize(op.Kind() == SljitNativeRegionOpKind::PROJECTION ? op.Projections().size() : 1);
		}
	}

	//! A chunk whose zone maps prove the source's filters for every row passes them unfiltered. The columns the scan
	//! deferred are read for the rows the source's filter keeps, as no source filter reads them, or whole before any
	//! other op
	DataChunk &Prepare(ExecutionRegionRuntime &runtime, DataChunk &input, bool source_filters_hold,
	                   optional_ptr<ExecutionDeferredColumns> deferred_columns) {
		const auto source_rows = input.size();
		reference<DataChunk> current(input);
		for (idx_t op_idx = 0; op_idx < ops.size(); op_idx++) {
			auto &op = ops[op_idx];
			if (op.Kind() == SljitNativeRegionOpKind::FILTER) {
				if (source_filters_hold) {
					continue;
				}
				const auto count = current.get().size();
				const auto selected =
				    SljitSelectFilter(op, current.get(), selection, adapters[op_idx][0], nullptr, count, &runtime);
				if (deferred_columns) {
					deferred_columns->Read(current.get(), selected == count ? nullptr : &selection, selected);
					deferred_columns = nullptr;
				}
				if (selected == count) {
					continue;
				}
				// Gathering costs every kept row while a slice costs the same for any count: a filter that keeps at
				// most half of the rows hands them over gathered
				if (selected * 2 > count) {
					current.get().Slice(selection, selected);
				} else {
					auto &output = Output(runtime, op_idx);
					Compact(current.get(), selected, output);
					current = output;
				}
				continue;
			}
			D_ASSERT(op.Kind() == SljitNativeRegionOpKind::PROJECTION);
			if (deferred_columns) {
				deferred_columns->ReadAll(current.get());
				deferred_columns = nullptr;
			}
			auto &output = Output(runtime, op_idx);
			output.Reset();
			SljitExecuteProjection(runtime, *this, op_idx, op, current.get(), output);
			current = output;
		}
		if (deferred_columns) {
			deferred_columns->ReadAll(current.get());
		}
		if (runtime.TraceRuntime()) {
			runtime.RecordJitRuntimePath("source.native_continuation", current.get().size());
			runtime.RecordJitRuntimeProof(ExecutionRegionJitRuntimeProof::NATIVE_CONTINUATION, source_rows);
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
	//! The rows the filter selected, as DuckDB's scan hands a region source the rows its filters keep: a flat
	//! fixed-width column holds just those rows, any other column keeps its entries under the selection
	void Compact(DataChunk &input, idx_t selected, DataChunk &output) {
		output.Reset();
		for (idx_t col_idx = 0; col_idx < input.ColumnCount(); col_idx++) {
			auto &source = input.data[col_idx];
			auto &target = output.data[col_idx];
			const auto physical_type = source.GetType().InternalType();
			if (source.GetVectorType() != VectorType::FLAT_VECTOR || !TypeIsConstantSize(physical_type)) {
				target.Slice(source, selection, selected);
			} else if (FlatVector::Validity(source).AllValid()) {
				UnifiedVectorFormat source_format;
				source.ToUnifiedFormat(source_format);
				source_format.sel = &selection;
				SljitCopyFixedWidthUnifiedAllValid(source_format, FlatVector::GetDataMutable(target), selected,
				                                   GetTypeIdSize(physical_type));
			} else {
				VectorOperations::Copy(source, target, selection, selected, 0, 0);
			}
		}
		output.SetChildCardinality(selected);
	}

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
	SelectionVector selection {STANDARD_VECTOR_SIZE};
};

//! Which chunks of a step DuckDB's operators take: a region that may hand over decides on its first chunk, or on the
//! first chunk after its own batches decided when the first chunk left the decision pending, and a measured one
//! measures the chunks whose zone maps prove the source's filters apart from the rest, since the region runs them
//! through different steps. FLUSH sinks every row the step still holds before DuckDB's operators take a chunk after the
//! step ran one
class SljitNativeContinuationDecision {
public:
	SljitNativeContinuationDecision(ExecutionRegionRuntime &runtime_p,
	                                optional_ptr<SljitExecutableNativeContinuation> plan,
	                                std::array<SljitNativeLegPool, 2> &leg_pools)
	    : runtime(runtime_p), measurements {
	                              {SljitNativeLegMeasurement(leg_pools[0]), SljitNativeLegMeasurement(leg_pools[1])}} {
		if (!plan) {
			return;
		}
		continuation = make_uniq<SljitNativeContinuation>(*plan);
		measured = plan->measured;
		if (measured && !runtime.MeasureNativeLegs()) {
			continuation.reset();
		}
	}

	//! Whether the next chunk is still measured: the source then times its fetch
	bool TimesSourceChunks() const {
		if (!continuation || !measured) {
			return false;
		}
		// a class no chunk reached yet keeps no measurement open
		return (!seen_class[0] && !seen_class[1]) || (seen_class[0] && !measurements[0].Decided()) ||
		       (seen_class[1] && !measurements[1].Decided());
	}

	//! HANDS_OVER decides an unmeasured step on its first chunk; when it leaves the decision PENDING, PENDING_HANDOVER
	//! reports the step's own decision before each later chunk. FLUSH sinks the rows the step holds before DuckDB's
	//! operators take a chunk, and returns whether that finished the pipeline: the chunk then is not handed over.
	//! HANDS_OVER looks at every column of the chunk; DuckDB's operators get the columns the scan deferred read
	template <class HANDS_OVER, class PENDING_HANDOVER, class FLUSH>
	optional_ptr<DataChunk> ContinuesNatively(DataChunk &input, bool source_filters_hold, int64_t source_nanos,
	                                          HANDS_OVER &&hands_over, PENDING_HANDOVER &&pending_handover,
	                                          FLUSH &&flush, optional_ptr<ExecutionDeferredColumns> deferred_columns) {
		if (!continuation) {
			return nullptr;
		}
		if (!measured) {
			if (handover == SljitNativeHandover::PENDING) {
				if (asked) {
					handover = pending_handover();
					if (handover == SljitNativeHandover::NATIVE && flush()) {
						return nullptr;
					}
				} else {
					asked = true;
					if (deferred_columns) {
						deferred_columns->ReadAll(input);
						deferred_columns = nullptr;
					}
					handover = hands_over(continuation->Plan());
				}
			}
			switch (handover) {
			case SljitNativeHandover::PENDING:
				return nullptr;
			case SljitNativeHandover::GENERATED:
				continuation.reset();
				return nullptr;
			case SljitNativeHandover::NATIVE:
				break;
			}
			return &continuation->Prepare(runtime, input, source_filters_hold, deferred_columns);
		}
		const bool native = TakesNativeMeasured(input.size(), source_filters_hold, source_nanos);
		const bool hands_over_now = native && !previous_native;
		previous_native = native;
		if (hands_over_now && flush()) {
			return nullptr;
		}
		if (!native) {
			return nullptr;
		}
		return &continuation->Prepare(runtime, input, source_filters_hold, deferred_columns);
	}

private:
	bool TakesNativeMeasured(idx_t rows, bool source_filters_hold, int64_t source_nanos) {
		auto &measurement = measurements[source_filters_hold];
		if (has_previous || TimesSourceChunks()) {
			const auto now = ExecutionClockNanos();
			if (has_previous) {
				// the window ran the previous chunk's leg and fetched this chunk, whose fetch is left out
				measurements[previous_filters_hold].Attribute(now - previous_start - source_nanos, previous_rows);
			}
			has_previous = !measurement.Decided();
			previous_start = now;
			previous_rows = rows;
			previous_filters_hold = source_filters_hold;
		}
		seen_class[source_filters_hold] = true;
		const bool was_decided = measurement.Decided();
		const bool native = measurement.TakesNative();
		if (!was_decided && measurement.Decided() && runtime.TraceRuntime()) {
			runtime.RecordJitRuntimePath(native ? "native_leg_measurement.native" : "native_leg_measurement.generated");
		}
		return native;
	}

	ExecutionRegionRuntime &runtime;
	unique_ptr<SljitNativeContinuation> continuation;
	bool measured = false;
	bool asked = false;
	SljitNativeHandover handover = SljitNativeHandover::PENDING;
	//! Per chunk class: the chunks whose zone maps prove the source's filters, and the rest
	std::array<SljitNativeLegMeasurement, 2> measurements;
	std::array<bool, 2> seen_class {{false, false}};
	bool has_previous = false;
	int64_t previous_start = 0;
	idx_t previous_rows = 0;
	bool previous_filters_hold = false;
	bool previous_native = false;
};

} // namespace duckdb
