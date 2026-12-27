//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_group_key_runs.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_key_runs.hpp"
#include "sljit_native_types.hpp"
#include "sljit_runtime_batch_state.hpp"

#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/common/types/selection_vector.hpp"
#include "duckdb/common/types/vector.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/execution/execution_aggregate_runtime.hpp"

namespace duckdb {

//! What a grouped update's keys show it, decided on a batch: runs it takes (STREAMING), no runs (BUFFERED: its
//! batches may go to DuckDB's operators), or no runs but a storage dictionary whose groups resolve once per entry
//! (DICTIONARY: the update keeps its batches)
enum class SljitPendingRunStrategy : uint8_t { UNDECIDED, BUFFERED, STREAMING, DICTIONARY };

//! Whether an update of this strategy may still take runs: until a batch decides it showed none
static bool SljitRunStrategyMayTakeRuns(SljitPendingRunStrategy strategy) {
	return strategy == SljitPendingRunStrategy::UNDECIDED || strategy == SljitPendingRunStrategy::STREAMING;
}

//! The group keys of rows, as the table reads them. The columns' buffers serve every batch: preparing the chunk drops
//! the keys it held, so what still reads those needs a chunk of its own
struct SljitGroupKeyChunk {
	DataChunk &Prepare(Allocator &allocator, const vector<ExecutionRowPointerGroupKeySource> &sources) {
		vector<LogicalType> types;
		types.reserve(sources.size());
		for (auto &source : sources) {
			types.push_back(source.target_type);
		}
		if (chunk.ColumnCount() != 0 && prepared_types == types) {
			chunk.Reset();
			return chunk;
		}
		chunk.Destroy();
		chunk.Initialize(allocator, types);
		prepared_types = std::move(types);
		return chunk;
	}

private:
	DataChunk chunk;
	//! the types of the columns as initialized: a column may come to reference another vector
	vector<LogicalType> prepared_types;
};

//! The runs of equal key tuples in a batch: each row's run, and the row each run starts at. Tuples compare by
//! their bytes: equal bytes are one group, and values that group together under unequal bytes (-0.0 and 0.0) start
//! separate runs, which the table merges
struct SljitGroupKeyRuns {
	//! the rows that start the runs, then the batch's row count
	SelectionVector starts {STANDARD_VECTOR_SIZE + 1};
	idx_t count = 0;
	uint8_t boundaries[STANDARD_VECTOR_SIZE];
	//! the batch's rows that start runs, with the columns the update reads its keys from
	SljitSlicedChunk start_rows;
	//! the runs' keys, computed from the rows that start them
	SljitGroupKeyChunk run_keys;
	//! the table states of the runs
	Vector run_state_addresses {LogicalType::POINTER};
	//! whether the thread's keys repeat in runs, for an update whose owner keeps no strategy of its own
	SljitPendingRunStrategy run_strategy = SljitPendingRunStrategy::UNDECIDED;

	//! Each row's run, as a selection over the runs, for an update that does not go run by run
	const sel_t *RowRuns() {
		const auto run_starts = starts.data();
		auto result = row_runs.data();
		for (idx_t run_idx = 0; run_idx < count; run_idx++) {
			for (idx_t row_idx = run_starts[run_idx]; row_idx < run_starts[run_idx + 1]; row_idx++) {
				result[row_idx] = UnsafeNumericCast<sel_t>(run_idx);
			}
		}
		return result;
	}

private:
	SelectionVector row_runs {STANDARD_VECTOR_SIZE};
};

//! The vectors of a key tuple as columns whose runs are found; the formats own what the columns point to
struct SljitKeyRunVectors {
	SljitKeyRunVectors(const vector<reference<Vector>> &keys, idx_t count) : formats(keys.size()) {
		columns.reserve(keys.size());
		for (idx_t key_idx = 0; key_idx < keys.size(); key_idx++) {
			auto &key = keys[key_idx].get();
			key.ToUnifiedFormat(count, formats[key_idx]);
			columns.emplace_back(key.GetType().InternalType(), formats[key_idx]);
		}
	}

	vector<UnifiedVectorFormat> formats;
	vector<SljitKeyRunColumn> columns;
};

//! The runs of the key tuple of the vectors, count rows each
static bool SljitComputeGroupKeyRuns(const vector<reference<Vector>> &keys, idx_t count, SljitGroupKeyRuns &runs) {
	if (count == 0 || keys.empty() ||
	    !SljitMarkKeyTupleRunStarts(SljitKeyRunVectors(keys, count).columns, 0, count, runs.boundaries)) {
		return false;
	}
	auto starts = runs.starts.data();
	runs.count = SljitListKeyRunStarts(runs.boundaries, 0, count, starts);
	starts[runs.count] = UnsafeNumericCast<sel_t>(count);
	return true;
}

//! The vectors the sources read their keys from; false where a key is no vector of the input
static bool SljitGroupKeyVectors(DataChunk &input, const vector<ExecutionRowPointerGroupKeySource> &sources,
                                 vector<reference<Vector>> &keys) {
	for (auto &source : sources) {
		if (!source.ready || source.source_kind != ExecutionRowPointerGroupKeySourceKind::INPUT_VECTOR ||
		    source.input_vector_index >= input.ColumnCount()) {
			return false;
		}
		keys.push_back(input.data[source.input_vector_index]);
	}
	return true;
}

//! Whether the first rows of the vectors repeat in runs as a tuple
static bool SljitVectorsRepeatInRuns(const vector<reference<Vector>> &vectors, idx_t count) {
	return SljitKeysRepeatInRuns(SljitKeyRunVectors(vectors, count).columns, 0, count);
}

//! Whether an update takes the runs of its keys. An undecided strategy is decided by the batch
static bool SljitTakesKeyRuns(SljitPendingRunStrategy &strategy, const vector<reference<Vector>> &keys, idx_t count) {
	if (strategy == SljitPendingRunStrategy::UNDECIDED) {
		strategy = SljitVectorsRepeatInRuns(keys, count) ? SljitPendingRunStrategy::STREAMING
		                                                 : SljitPendingRunStrategy::BUFFERED;
	}
	return strategy == SljitPendingRunStrategy::STREAMING;
}

//! Whether interleaved row streams pay over the vectors' keys: the first rows repeat in runs, and the rows that start
//! the streams, a quarter of the batch apart, hold different keys (a key with few values puts every stream on the same
//! states)
static bool SljitKeysSeparateInStreams(const vector<reference<Vector>> &vectors, idx_t count) {
	static constexpr idx_t STREAMS = 4;
	const auto share = count / STREAMS;
	if (share < SLJIT_KEY_RUN_SAMPLE_ROWS || !SljitVectorsRepeatInRuns(vectors, count)) {
		return false;
	}
	SelectionVector stream_starts(STREAMS);
	for (idx_t stream = 0; stream < STREAMS; stream++) {
		stream_starts.set_index(stream, stream * share);
	}
	vector<Vector> starts;
	vector<reference<Vector>> stream_keys;
	starts.reserve(vectors.size());
	for (auto &vector : vectors) {
		starts.emplace_back(vector.get(), stream_starts, STREAMS);
		stream_keys.push_back(starts.back());
	}
	uint8_t boundaries[STREAMS];
	if (!SljitMarkKeyTupleRunStarts(SljitKeyRunVectors(stream_keys, STREAMS).columns, 0, STREAMS, boundaries)) {
		return false;
	}
	for (idx_t stream = 1; stream < STREAMS; stream++) {
		if (!boundaries[stream]) {
			return false;
		}
	}
	return true;
}

//! The runs of a batch's keys, columns of the input, where the update takes them, and the keys of the rows that start
//! them as start_rows
static bool SljitPrepareGroupKeyRunStarts(DataChunk &input, const vector<reference<Vector>> &keys,
                                          SljitPendingRunStrategy &strategy, SljitGroupKeyRuns &runs) {
	const auto count = input.size();
	if (!SljitTakesKeyRuns(strategy, keys, count) || !SljitComputeGroupKeyRuns(keys, count, runs)) {
		return false;
	}
	runs.start_rows.Slice(input, runs.starts, runs.count, [&](idx_t column) {
		return std::any_of(keys.begin(), keys.end(),
		                   [&](const reference<Vector> &key) { return &key.get() == &input.data[column]; });
	});
	return true;
}

} // namespace duckdb
