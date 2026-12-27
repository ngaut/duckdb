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

//! The measurement of a region's two legs on one of its threads. A leg reads until it scanned LEG_ROWS, and the
//! region's also as many as DuckDB's leg before it, whose reads can be longer: the region batches the rows it finds
//! across reads, and what a batch costs shows only once it filled. The legs alternate, so both see the pipeline's
//! state warm up alike (the first chunks of an aggregate touch most of its groups for the first time) and neither pays
//! for its first cold read more than the other. A read is timed from the source's first look at the data to its next:
//! DuckDB's side scans, filters and aggregates as it does without a region, and the region's side does all of that its
//! own way. The waits for the scan's lock are left out. A read scans more rows the fewer it finds, so times compare
//! per scanned row. The thread's first pair of legs warms their code, the region's first: it counts only when the
//! region won it all the same. The reads whose zone maps prove the source's filters are measured apart from the rest,
//! since the region runs them through different steps.
class SljitNativeLegMeasurement {
public:
	static constexpr idx_t LEG_ROWS = 8 * STANDARD_VECTOR_SIZE;

	SljitNativeLegMeasurement(ExecutionRegionRuntime &runtime_p, std::array<SljitNativeLegPool, 2> &pools)
	    : runtime(runtime_p), classes {{ReadClass(pools[0]), ReadClass(pools[1])}} {
	}

	~SljitNativeLegMeasurement() {
		for (auto &read_class : classes) {
			if (read_class.measures) {
				read_class.pool.get().Release();
			}
		}
	}

	//! Whether the source reads natively next
	bool BeginRead(bool table_filters_hold) {
		auto &read_class = classes[table_filters_hold];
		auto &pool = read_class.pool.get();
		if (pool.Decided()) {
			return pool.Native();
		}
		if (!read_class.measures) {
			read_class.measures = pool.Claim();
			if (!read_class.measures) {
				return false;
			}
		}
		const auto leg_rows = read_class.native ? LEG_ROWS : read_class.generated_leg_rows;
		if (!read_class.pair_complete && read_class.legs[read_class.native].rows >= leg_rows) {
			read_class.pair_complete = read_class.native;
			read_class.native = !read_class.native;
		}
		current.filters_hold = table_filters_hold;
		current.native = read_class.native;
		current.start = ExecutionClockNanos();
		reading = true;
		return current.native;
	}

	void EndRead(idx_t scanned_rows) {
		if (!reading) {
			return;
		}
		reading = false;
		const auto nanos = ExecutionClockNanos() - current.start;
		if (scanned_rows == 0) {
			// it took the rest of the rows the read before it scanned
			LegOf(previous).nanos += nanos;
			return;
		}
		auto &read_class = classes[current.filters_hold];
		if (read_class.pair_complete) {
			FinishPair(read_class);
		}
		auto &leg = LegOf(current);
		leg.nanos += nanos;
		leg.rows += scanned_rows;
		previous = current;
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
		LegOf(previous).nanos += nanos;
		current.start += nanos;
		return result;
	}

private:
	struct Read {
		bool filters_hold = false;
		bool native = false;
		int64_t start = 0;
	};

	struct Leg {
		int64_t nanos = 0;
		idx_t rows = 0;
	};

	struct ReadClass {
		explicit ReadClass(SljitNativeLegPool &pool_p) : pool(pool_p) {
		}

		reference<SljitNativeLegPool> pool;
		//! Whether this thread measures the class for all the region's threads
		bool measures = false;
		//! The leg that reads: the region's and DuckDB's take turns
		bool native = false;
		std::array<Leg, 2> legs;
		idx_t generated_leg_rows = LEG_ROWS;
		//! Both legs read their rows; the next read that scans rows shows that no work of theirs is left
		bool pair_complete = false;
		bool warm = false;
	};

	Leg &LegOf(const Read &read) {
		return classes[read.filters_hold].legs[read.native];
	}

	void FinishPair(ReadClass &read_class) {
		const auto &generated = read_class.legs[0];
		const auto &native = read_class.legs[1];
		auto &pool = read_class.pool.get();
		const auto nanos_per_row = [](const Leg &leg) {
			return static_cast<double>(std::max<int64_t>(leg.nanos, 1)) / static_cast<double>(leg.rows);
		};
		const auto native_ratio = nanos_per_row(native) / nanos_per_row(generated);
		if (read_class.warm || native_ratio > 1) {
			pool.AddRatio(native_ratio);
			if (pool.Decided() && runtime.TraceRuntime()) {
				runtime.RecordJitRuntimePath(pool.Native() ? "native_leg_measurement.native"
				                                           : "native_leg_measurement.generated");
			}
		}
		read_class.warm = true;
		read_class.generated_leg_rows = std::max(native.rows, LEG_ROWS);
		read_class.legs = {};
		read_class.pair_complete = false;
	}

private:
	ExecutionRegionRuntime &runtime;
	//! The reads whose rows the source's filters test, and those whose zone maps prove them
	std::array<ReadClass, 2> classes;
	Read current;
	Read previous;
	bool reading = false;
};

//! Turns the chunks of a source contract into the ones DuckDB's scan hands its operators: the region's own filters
//! drop the rows of a chunk the source read for the region, and the layout differs in every chunk
class SljitNativeContinuation {
public:
	explicit SljitNativeContinuation(SljitExecutableNativeContinuation &plan_p)
	    : plan(plan_p), ops(plan_p.source_ops), adapters(ops.size()), projections(ops.size()), gathers(ops.size()) {
		for (idx_t op_idx = 0; op_idx < ops.size(); op_idx++) {
			auto &op = ops[op_idx];
			gathers[op_idx] = ColumnsReadAfter(op_idx);
			adapters[op_idx].resize(op.Kind() == SljitNativeRegionOpKind::PROJECTION ? op.Projections().size() : 1);
		}
	}

	//! A chunk whose rows all pass the source's filters, proven by zone maps or read natively, skips them. The columns
	//! the scan deferred are read for the rows the source's filter keeps, as no source filter reads them, or whole
	//! before any other op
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
				if (selected < count) {
					auto &output = Output(runtime, op_idx);
					Compact(current.get(), selected, output, gathers[op_idx], deferred_columns);
					deferred_columns = nullptr;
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

	//! Whether the region filters the rows the source reads for it
	bool FiltersRows() const {
		return std::any_of(ops.begin(), ops.end(), [](const SljitExecutableRegionOp &op) {
			return op.Kind() == SljitNativeRegionOpKind::FILTER;
		});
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
	//! Per output column of the op, whether what follows it reads the column: a projection drops the ones only the
	//! source's filter reads
	vector<bool> ColumnsReadAfter(idx_t op_idx) const {
		const auto column_count = ops[op_idx].output_types.size();
		if (op_idx + 1 == ops.size() || ops[op_idx + 1].Kind() != SljitNativeRegionOpKind::PROJECTION) {
			return vector<bool>(column_count, true);
		}
		vector<bool> result(column_count, false);
		vector<idx_t> sources;
		for (auto &expression : ops[op_idx + 1].Projections()) {
			if (!SljitCollectExpressionSourceIndices(expression, sources)) {
				return vector<bool>(column_count, true);
			}
		}
		for (auto source : sources) {
			result[source] = true;
		}
		return result;
	}

	//! The rows the filter selected of the columns `gathered`, as DuckDB's scan hands a region source the rows its
	//! filters keep: a flat fixed-width column holds just those rows, any other column keeps its entries under the
	//! selection
	void Compact(DataChunk &input, idx_t selected, DataChunk &output, const vector<bool> &gathered,
	             optional_ptr<ExecutionDeferredColumns> deferred_columns) {
		output.Reset();
		copies = gathered;
		if (deferred_columns) {
			for (auto col_idx : deferred_columns->Columns()) {
				copies[col_idx] = false;
			}
			deferred_columns->Gather(output, selection, selected);
		}
		for (idx_t col_idx = 0; col_idx < input.ColumnCount(); col_idx++) {
			if (!copies[col_idx]) {
				continue;
			}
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
	//! Per op, the columns of its output that are read after it
	vector<vector<bool>> gathers;
	vector<bool> copies;
	vector<unique_ptr<DataChunk>> outputs;
	SelectionVector selection {STANDARD_VECTOR_SIZE};
};

//! Which chunks of a step DuckDB's operators take, and who reads them. A region whose sink takes chunks of either side
//! is measured against DuckDB's operators on chunks of their own scan. Any other decides once, on its first chunk, or
//! after its own batches decided when the first chunk left it pending; once DuckDB's operators took over, the region's
//! filters are measured against the scan's own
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
			// either side can run a chunk the source filtered, and the decision may look at any of its columns
			return true;
		}
		if (handover == SljitNativeHandover::PENDING) {
			handover = pending_handover();
		}
		if (handover != SljitNativeHandover::NATIVE) {
			return false;
		}
		if (!continuation->FiltersRows()) {
			return true;
		}
		return runtime.MeasureNativeLegs() && measurement.BeginRead(table_filters_hold);
	}

	void EndRead(idx_t scanned_rows) {
		measurement.EndRead(scanned_rows);
	}

	//! The chunk DuckDB's operators take, or null when the step runs it. HANDS_OVER decides an unmeasured step on its
	//! first chunk. FLUSH sinks the rows the step holds before DuckDB's operators take a chunk, and returns whether
	//! that finished the pipeline: the chunk then is not handed over
	template <class HANDS_OVER, class FLUSH>
	optional_ptr<DataChunk> ContinuesNatively(DataChunk &input, const ExecutionSourceChunkProof &proof,
	                                          HANDS_OVER &&hands_over, FLUSH &&flush) {
		if (!continuation) {
			return nullptr;
		}
		bool native = proof.read_natively;
		if (!measured) {
			if (!asked) {
				D_ASSERT(proof.read_natively);
				asked = true;
				handover = hands_over(continuation->Plan());
			}
			if (handover == SljitNativeHandover::GENERATED) {
				continuation.reset();
				return nullptr;
			}
			native = handover == SljitNativeHandover::NATIVE;
		}
		const bool hands_over_now = native && !previous_native;
		previous_native = native;
		if (!native || (hands_over_now && measurement.FinishPreviousRead(flush))) {
			return nullptr;
		}
		return &continuation->Prepare(runtime, input, proof.table_filters_hold, proof.deferred_columns);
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
