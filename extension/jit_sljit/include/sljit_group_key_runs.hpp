//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_group_key_runs.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_native_types.hpp"

#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/common/types/selection_vector.hpp"
#include "duckdb/common/types/vector.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/execution/execution_aggregate_runtime.hpp"

namespace duckdb {

static constexpr idx_t SLJIT_PRIMITIVE_RUN_MIN_COMPRESSION = 3;
static constexpr idx_t SLJIT_PRIMITIVE_RUN_SAMPLE_SIZE = 64;

//! Transitions measure the distance between run starts without charging the sample's partial leading and trailing
//! runs as complete groups
static bool SljitPrimitiveRunsProfitable(idx_t transition_count, idx_t sample_count) {
	return transition_count == 0 || transition_count * SLJIT_PRIMITIVE_RUN_MIN_COMPRESSION <= sample_count - 1;
}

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

//! Whether two keys have the same bytes
template <class T>
static inline bool SljitGroupKeyBytesEqual(const T &left, const T &right) {
	return left == right;
}

template <>
inline bool SljitGroupKeyBytesEqual(const uhugeint_t &left, const uhugeint_t &right) {
	return ((left.lower ^ right.lower) | (left.upper ^ right.upper)) == 0;
}

template <class T>
static void SljitMarkGroupKeyRunBoundaries(const UnifiedVectorFormat &format, idx_t count, uint8_t *boundaries) {
	// the key compares by its bytes, read under the unsigned type of their width
	auto data = reinterpret_cast<const T *>(format.data);
	if (format.validity.CannotHaveNull() && !format.sel->IsSet()) {
		for (idx_t row_idx = 1; row_idx < count; row_idx++) {
			boundaries[row_idx] |= !SljitGroupKeyBytesEqual(data[row_idx], data[row_idx - 1]);
		}
		return;
	}
	if (!format.sel->IsSet()) {
		auto previous_valid = format.validity.RowIsValid(0);
		for (idx_t row_idx = 1; row_idx < count; row_idx++) {
			const auto valid = format.validity.RowIsValid(row_idx);
			boundaries[row_idx] |=
			    valid != previous_valid || (valid && !SljitGroupKeyBytesEqual(data[row_idx], data[row_idx - 1]));
			previous_valid = valid;
		}
		return;
	}
	// a filter's survivors or a dictionary's rows. Rows that read one entry hold one key, which the selection shows
	// without a read of the entry: a scan hands an encoded key that repeats in runs over as a dictionary
	auto sel = format.sel->data();
	uint8_t entry_changes[STANDARD_VECTOR_SIZE];
	D_ASSERT(count <= STANDARD_VECTOR_SIZE);
	for (idx_t row_idx = 1; row_idx < count; row_idx++) {
		entry_changes[row_idx] = sel[row_idx] != sel[row_idx - 1];
	}
	const auto all_valid = format.validity.CannotHaveNull();
	auto mark = [&](idx_t row_idx) {
		const auto source_idx = sel[row_idx];
		const auto previous_idx = sel[row_idx - 1];
		const auto valid = all_valid || format.validity.RowIsValidUnsafe(source_idx);
		const auto previous_valid = all_valid || format.validity.RowIsValidUnsafe(previous_idx);
		boundaries[row_idx] |=
		    valid != previous_valid || (valid && !SljitGroupKeyBytesEqual(data[source_idx], data[previous_idx]));
	};
	// rows whose entries change compare their keys; eight rows without a change pass at once
	static constexpr idx_t STRIDE = sizeof(uint64_t);
	idx_t row_idx = 1;
	for (; row_idx + STRIDE <= count; row_idx += STRIDE) {
		if (Load<uint64_t>(entry_changes + row_idx) == 0) {
			continue;
		}
		for (idx_t changed_idx = row_idx; changed_idx < row_idx + STRIDE; changed_idx++) {
			if (entry_changes[changed_idx]) {
				mark(changed_idx);
			}
		}
	}
	for (; row_idx < count; row_idx++) {
		if (entry_changes[row_idx]) {
			mark(row_idx);
		}
	}
}

//! Marks the rows whose key differs from the previous row's: a NULL differs from a value, two NULLs do not. False for
//! a key whose values have no byte equality
static bool SljitMarkGroupKeyRunBoundaries(Vector &key, idx_t count, uint8_t *boundaries) {
	UnifiedVectorFormat format;
	key.ToUnifiedFormat(count, format);
	switch (key.GetType().InternalType()) {
	case PhysicalType::BOOL:
	case PhysicalType::INT8:
	case PhysicalType::UINT8:
		SljitMarkGroupKeyRunBoundaries<uint8_t>(format, count, boundaries);
		return true;
	case PhysicalType::INT16:
	case PhysicalType::UINT16:
		SljitMarkGroupKeyRunBoundaries<uint16_t>(format, count, boundaries);
		return true;
	case PhysicalType::INT32:
	case PhysicalType::UINT32:
	case PhysicalType::FLOAT:
		SljitMarkGroupKeyRunBoundaries<uint32_t>(format, count, boundaries);
		return true;
	case PhysicalType::INT64:
	case PhysicalType::UINT64:
	case PhysicalType::DOUBLE:
		SljitMarkGroupKeyRunBoundaries<uint64_t>(format, count, boundaries);
		return true;
	case PhysicalType::INT128:
	case PhysicalType::UINT128:
	case PhysicalType::INTERVAL:
		SljitMarkGroupKeyRunBoundaries<uhugeint_t>(format, count, boundaries);
		return true;
	case PhysicalType::VARCHAR:
		SljitMarkGroupKeyRunBoundaries<string_t>(format, count, boundaries);
		return true;
	default:
		return false;
	}
}

//! Marks the first count rows' run boundaries over the key tuple of the vectors
static bool SljitMarkGroupKeyTupleRunBoundaries(const vector<reference<Vector>> &keys, idx_t count,
                                                uint8_t *boundaries) {
	memset(boundaries, 0, count);
	for (auto &key : keys) {
		if (!SljitMarkGroupKeyRunBoundaries(key.get(), count, boundaries)) {
			return false;
		}
	}
	return true;
}

//! The runs of the key tuple of the vectors, count rows each: the rows' runs go to row_runs as T (ordinals or
//! row_runs' selection)
template <class T>
static bool SljitComputeGroupKeyRuns(const vector<reference<Vector>> &keys, idx_t count, SljitGroupKeyRuns &runs,
                                     T *row_runs) {
	if (count == 0 || keys.empty() || !SljitMarkGroupKeyTupleRunBoundaries(keys, count, runs.boundaries)) {
		return false;
	}
	auto starts = runs.starts.data();
	T run = 0;
	starts[0] = 0;
	row_runs[0] = 0;
	for (idx_t row_idx = 1; row_idx < count; row_idx++) {
		if (runs.boundaries[row_idx]) {
			run++;
			starts[run] = UnsafeNumericCast<sel_t>(row_idx);
		}
		row_runs[row_idx] = run;
	}
	runs.count = UnsafeNumericCast<idx_t>(run) + 1;
	return true;
}

//! The runs of the key tuple the sources read from the input
static bool SljitComputeGroupKeyRuns(DataChunk &input, const vector<ExecutionRowPointerGroupKeySource> &sources,
                                     SljitGroupKeyRuns &runs) {
	vector<reference<Vector>> keys;
	for (auto &source : sources) {
		if (!source.ready || source.source_kind != ExecutionRowPointerGroupKeySourceKind::INPUT_VECTOR ||
		    source.input_vector_index >= input.ColumnCount()) {
			return false;
		}
		keys.push_back(input.data[source.input_vector_index]);
	}
	runs.ordinals.SetVectorType(VectorType::FLAT_VECTOR);
	return SljitComputeGroupKeyRuns(keys, input.size(), runs, FlatVector::GetDataMutable<int64_t>(runs.ordinals));
}

//! Whether the first rows of the vectors repeat in runs as a tuple; vectors without byte equality show none
static bool SljitVectorsRepeatInRuns(const vector<reference<Vector>> &vectors, idx_t count) {
	const auto sample_count = MinValue<idx_t>(count, SLJIT_PRIMITIVE_RUN_SAMPLE_SIZE);
	if (sample_count < 2 || vectors.empty()) {
		return false;
	}
	uint8_t boundaries[SLJIT_PRIMITIVE_RUN_SAMPLE_SIZE] = {};
	for (auto &vector : vectors) {
		if (!SljitMarkGroupKeyRunBoundaries(vector.get(), sample_count, boundaries)) {
			return false;
		}
	}
	idx_t transition_count = 0;
	for (idx_t row_idx = 1; row_idx < sample_count; row_idx++) {
		transition_count += boundaries[row_idx];
	}
	return SljitPrimitiveRunsProfitable(transition_count, sample_count);
}

//! Whether interleaved row streams pay over the vectors' keys: the first rows repeat in runs, and the rows that start
//! the streams, a quarter of the batch apart, hold different keys (a key with few values puts every stream on the same
//! states)
static bool SljitKeysSeparateInStreams(const vector<reference<Vector>> &vectors, idx_t count) {
	static constexpr idx_t STREAMS = 4;
	const auto share = count / STREAMS;
	if (share < SLJIT_PRIMITIVE_RUN_SAMPLE_SIZE || !SljitVectorsRepeatInRuns(vectors, count)) {
		return false;
	}
	SelectionVector stream_starts(STREAMS);
	for (idx_t stream = 0; stream < STREAMS; stream++) {
		stream_starts.set_index(stream, stream * share);
	}
	uint8_t boundaries[STREAMS] = {};
	for (auto &vector : vectors) {
		Vector starts(vector.get(), stream_starts, STREAMS);
		if (!SljitMarkGroupKeyRunBoundaries(starts, STREAMS, boundaries)) {
			return false;
		}
	}
	for (idx_t stream = 1; stream < STREAMS; stream++) {
		if (!boundaries[stream]) {
			return false;
		}
	}
	return true;
}

//! The runs of a batch's keys, where the update takes them: each row's run in row_runs, and the rows that start the
//! runs sliced from the input as start_rows. An undecided strategy is decided by the batch
static bool SljitPrepareGroupKeyRunStarts(DataChunk &input, const vector<reference<Vector>> &keys,
                                          SljitPendingRunStrategy &strategy, SljitGroupKeyRuns &runs) {
	const auto count = input.size();
	if (strategy == SljitPendingRunStrategy::UNDECIDED) {
		strategy = SljitVectorsRepeatInRuns(keys, count) ? SljitPendingRunStrategy::STREAMING
		                                                 : SljitPendingRunStrategy::BUFFERED;
	}
	if (strategy != SljitPendingRunStrategy::STREAMING ||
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
