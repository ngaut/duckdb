//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_group_key_runs.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_native_types.hpp"

#include "duckdb/common/operator/comparison_operators.hpp"
#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/common/types/selection_vector.hpp"
#include "duckdb/common/types/vector.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/execution/execution_aggregate_runtime.hpp"

namespace duckdb {

//! The key a row of a group key tuple takes in the generated run update: its run ordinal, the number of runs of equal
//! tuples that started before it
static constexpr PhysicalType SLJIT_GROUP_KEY_RUN_ORDINAL_TYPE = PhysicalType::INT64;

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
};

template <class T, class EQUAL>
static void SljitMarkGroupKeyRunBoundaries(const UnifiedVectorFormat &format, idx_t count, uint8_t *boundaries) {
	// the key compares by its bytes, read under the unsigned type of their width
	auto data = reinterpret_cast<const T *>(format.data);
	if (!format.sel->IsSet() && format.validity.CannotHaveNull()) {
		for (idx_t row_idx = 1; row_idx < count; row_idx++) {
			boundaries[row_idx] |= !EQUAL::Operation(data[row_idx], data[row_idx - 1]);
		}
		return;
	}
	auto previous_idx = format.sel->get_index(0);
	auto previous_valid = format.validity.RowIsValid(previous_idx);
	for (idx_t row_idx = 1; row_idx < count; row_idx++) {
		const auto source_idx = format.sel->get_index(row_idx);
		const auto valid = format.validity.RowIsValid(source_idx);
		boundaries[row_idx] |=
		    valid != previous_valid || (valid && !EQUAL::Operation(data[source_idx], data[previous_idx]));
		previous_idx = source_idx;
		previous_valid = valid;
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
		SljitMarkGroupKeyRunBoundaries<uint8_t, Equals>(format, count, boundaries);
		return true;
	case PhysicalType::INT16:
	case PhysicalType::UINT16:
		SljitMarkGroupKeyRunBoundaries<uint16_t, Equals>(format, count, boundaries);
		return true;
	case PhysicalType::INT32:
	case PhysicalType::UINT32:
	case PhysicalType::FLOAT:
		SljitMarkGroupKeyRunBoundaries<uint32_t, Equals>(format, count, boundaries);
		return true;
	case PhysicalType::INT64:
	case PhysicalType::UINT64:
	case PhysicalType::DOUBLE:
		SljitMarkGroupKeyRunBoundaries<uint64_t, Equals>(format, count, boundaries);
		return true;
	case PhysicalType::INT128:
	case PhysicalType::UINT128:
	case PhysicalType::INTERVAL:
		SljitMarkGroupKeyRunBoundaries<uhugeint_t, Equals>(format, count, boundaries);
		return true;
	case PhysicalType::VARCHAR:
		SljitMarkGroupKeyRunBoundaries<string_t, Equals>(format, count, boundaries);
		return true;
	default:
		return false;
	}
}

//! Marks the first count rows' run boundaries over the key tuple the sources read from the input
static bool SljitMarkGroupKeyTupleRunBoundaries(DataChunk &input, const vector<ExecutionRowPointerGroupKeySource> &sources,
                                                idx_t count, uint8_t *boundaries) {
	memset(boundaries, 0, count);
	for (auto &source : sources) {
		if (!source.ready || source.source_kind != ExecutionRowPointerGroupKeySourceKind::INPUT_VECTOR ||
		    source.input_vector_index >= input.ColumnCount() ||
		    !SljitMarkGroupKeyRunBoundaries(input.data[source.input_vector_index], count, boundaries)) {
			return false;
		}
	}
	return true;
}

//! The runs of the key tuple the sources read from the input
static bool SljitComputeGroupKeyRuns(DataChunk &input, const vector<ExecutionRowPointerGroupKeySource> &sources,
                                     SljitGroupKeyRuns &runs) {
	const auto count = input.size();
	if (count == 0 || !SljitMarkGroupKeyTupleRunBoundaries(input, sources, count, runs.boundaries)) {
		return false;
	}
	runs.ordinals.SetVectorType(VectorType::FLAT_VECTOR);
	auto ordinals = FlatVector::GetDataMutable<int64_t>(runs.ordinals);
	int64_t run = 0;
	ordinals[0] = 0;
	runs.starts.set_index(0, 0);
	for (idx_t row_idx = 1; row_idx < count; row_idx++) {
		if (runs.boundaries[row_idx]) {
			run++;
			runs.starts.set_index(NumericCast<idx_t>(run), row_idx);
		}
		ordinals[row_idx] = run;
	}
	runs.count = NumericCast<idx_t>(run) + 1;
	return true;
}

//! The boundaries among the first rows of the key tuple, for a sample of whether it repeats in runs
static bool SljitSampleGroupKeyTupleTransitions(DataChunk &input, const vector<ExecutionRowPointerGroupKeySource> &sources,
                                                idx_t sample_count, idx_t &transition_count) {
	uint8_t boundaries[STANDARD_VECTOR_SIZE];
	if (sample_count > STANDARD_VECTOR_SIZE ||
	    !SljitMarkGroupKeyTupleRunBoundaries(input, sources, sample_count, boundaries)) {
		return false;
	}
	transition_count = 0;
	for (idx_t row_idx = 1; row_idx < sample_count; row_idx++) {
		transition_count += boundaries[row_idx];
	}
	return true;
}

} // namespace duckdb
