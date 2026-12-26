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

#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/common/types/selection_vector.hpp"
#include "duckdb/common/types/vector.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/execution/execution_aggregate_runtime.hpp"

namespace duckdb {

//! The key a row of a group key tuple takes in the generated run update: its run ordinal, the number of runs of equal
//! tuples that started before it
static constexpr PhysicalType SLJIT_GROUP_KEY_RUN_ORDINAL_TYPE = PhysicalType::INT64;

//! What a grouped update's keys show it, decided on a batch: runs it takes (STREAMING), no runs (BUFFERED: its
//! batches may go to DuckDB's operators), or no runs but a storage dictionary whose groups resolve once per entry
//! (DICTIONARY: the update keeps its batches)
enum class SljitPendingRunStrategy : uint8_t { UNDECIDED, BUFFERED, STREAMING, DICTIONARY };

//! Whether an update of this strategy may still take runs: until a batch decides it showed none
static bool SljitRunStrategyMayTakeRuns(SljitPendingRunStrategy strategy) {
	return strategy == SljitPendingRunStrategy::UNDECIDED || strategy == SljitPendingRunStrategy::STREAMING;
}

//! The runs of equal key tuples in a batch: each row's run ordinal, and the row each run starts at. Tuples compare by
//! their bytes: equal bytes are one group, and values that group together under unequal bytes (-0.0 and 0.0) start
//! separate runs, which the table merges
struct SljitGroupKeyRuns {
	Vector ordinals {LogicalType::BIGINT};
	SelectionVector starts {STANDARD_VECTOR_SIZE};
	idx_t count = 0;
	uint8_t boundaries[STANDARD_VECTOR_SIZE];
	//! the batch's rows that start runs, as the update reads its keys
	DataChunk start_rows;
	vector<SljitNativePrimitiveRunLaneInput> lane_inputs;
	//! the generated update's run keys: the ordinals
	DataChunk run_keys;
	//! each row's run, as a selection over the runs
	SelectionVector row_runs {STANDARD_VECTOR_SIZE};
	//! the table states of the runs, which the rows reach through row_runs
	Vector run_state_addresses {LogicalType::POINTER};
	//! whether the thread's keys repeat in runs, for an update whose owner keeps no strategy of its own
	SljitPendingRunStrategy run_strategy = SljitPendingRunStrategy::UNDECIDED;
	//! whether the thread's runs separate rows a quarter batch apart (SljitKeysSeparateInStreams), decided on the
	//! first batch the runs are taken from: unset until then
	optional_idx keys_separate_in_streams;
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

//! The runs of the key tuple of the vectors, count rows each: the rows' runs go to row_runs as T (ordinals or
//! row_runs' selection)
template <class T>
static bool SljitComputeGroupKeyRuns(const vector<reference<Vector>> &keys, idx_t count, SljitGroupKeyRuns &runs,
                                     T *row_runs) {
	if (count == 0 || keys.empty() ||
	    !SljitMarkKeyTupleRunStarts(SljitKeyRunVectors(keys, count).columns, 0, count, runs.boundaries)) {
		return false;
	}
	auto starts = runs.starts.data();
	runs.count = SljitListKeyRunStarts(runs.boundaries, 0, count, starts);
	for (idx_t run_idx = 0; run_idx < runs.count; run_idx++) {
		const idx_t run_end = run_idx + 1 < runs.count ? starts[run_idx + 1] : count;
		for (idx_t row_idx = starts[run_idx]; row_idx < run_end; row_idx++) {
			row_runs[row_idx] = UnsafeNumericCast<T>(run_idx);
		}
	}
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

//! The runs of a batch's keys, where the update takes them: each row's run in row_runs, and the rows that start the
//! runs sliced from the input as start_rows
static bool SljitPrepareGroupKeyRunStarts(DataChunk &input, const vector<reference<Vector>> &keys,
                                          SljitPendingRunStrategy &strategy, SljitGroupKeyRuns &runs) {
	const auto count = input.size();
	if (!SljitTakesKeyRuns(strategy, keys, count) ||
	    !SljitComputeGroupKeyRuns(keys, count, runs, runs.row_runs.data())) {
		return false;
	}
	if (!runs.keys_separate_in_streams.IsValid()) {
		runs.keys_separate_in_streams = SljitKeysSeparateInStreams(keys, count) ? 1 : 0;
	}
	runs.start_rows.Destroy();
	runs.start_rows.InitializeEmpty(input.GetTypes());
	runs.start_rows.Slice(input, runs.starts, runs.count);
	return true;
}

//! Whether rows a quarter batch apart lie in different runs of the thread's keys
static bool SljitRunsSeparateInStreams(const SljitGroupKeyRuns &runs) {
	return runs.keys_separate_in_streams.IsValid() && runs.keys_separate_in_streams.GetIndex() != 0;
}

} // namespace duckdb
