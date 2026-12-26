//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_key_runs.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/bit_utils.hpp"
#include "duckdb/common/helper.hpp"
#include "duckdb/common/numeric_utils.hpp"
#include "duckdb/common/types/string_type.hpp"
#include "duckdb/common/types/uhugeint.hpp"
#include "duckdb/common/types/validity_mask.hpp"
#include "duckdb/common/types/vector.hpp"

namespace duckdb {

//! Runs of rows that follow each other with equal keys: a grouped update resolves a run's group once, and a hash join
//! probe looks a run's key up once. Keys compare by their bytes: equal bytes are one key, and values that are equal
//! under unequal bytes (-0.0 and 0.0) start separate runs. A NULL differs from a value, two NULLs do not

//! Runs pay from this many rows each on average
static constexpr idx_t SLJIT_KEY_RUN_MIN_ROWS = 3;
//! The first rows of a batch that decide whether its keys repeat in runs
static constexpr idx_t SLJIT_KEY_RUN_SAMPLE_ROWS = 64;

//! A key column: a row's value sits at the row, or where the selection says
struct SljitKeyRunColumn {
	SljitKeyRunColumn(PhysicalType type, const_data_ptr_t data, const sel_t *sel, const validity_t *validity)
	    : type(type), data(data), sel(sel), validity(validity) {
	}
	SljitKeyRunColumn(PhysicalType type, const UnifiedVectorFormat &format)
	    : type(type), data(format.data), sel(format.sel->data()),
	      validity(format.validity.CannotHaveNull() ? nullptr : format.validity.GetData()) {
	}

	PhysicalType type;
	const_data_ptr_t data;
	const sel_t *sel;
	const validity_t *validity;
};

template <class T>
static inline bool SljitKeyBytesEqual(const T &left, const T &right) {
	return left == right;
}

template <>
inline bool SljitKeyBytesEqual(const uhugeint_t &left, const uhugeint_t &right) {
	return ((left.lower ^ right.lower) | (left.upper ^ right.upper)) == 0;
}

//! Marks the rows of (begin, end) whose key differs from the previous row's, the key read under the unsigned type of
//! its width
template <class T>
static void SljitMarkKeyRunStarts(const SljitKeyRunColumn &column, idx_t begin, idx_t end, uint8_t *__restrict starts) {
	auto data = reinterpret_cast<const T *>(column.data);
	const auto sel = column.sel;
	const auto validity = column.validity;
	auto is_valid = [&](idx_t source_idx) {
		return !validity || ValidityMask::RowIsValid(validity[source_idx / ValidityMask::BITS_PER_VALUE],
		                                             source_idx % ValidityMask::BITS_PER_VALUE);
	};
	auto differs = [&](idx_t source_idx, idx_t previous_idx) {
		const auto valid = is_valid(source_idx);
		return valid != is_valid(previous_idx) || (valid && !SljitKeyBytesEqual(data[source_idx], data[previous_idx]));
	};
	if (!sel) {
		if (validity) {
			for (idx_t row_idx = begin + 1; row_idx < end; row_idx++) {
				starts[row_idx] |= differs(row_idx, row_idx - 1);
			}
			return;
		}
		for (idx_t row_idx = begin + 1; row_idx < end; row_idx++) {
			starts[row_idx] |= !SljitKeyBytesEqual(data[row_idx], data[row_idx - 1]);
		}
		return;
	}
	// a filter's survivors or a dictionary's rows. Rows that read one entry hold one key, which the selection shows
	// without a read of the entry: a scan hands an encoded key that repeats in runs over as a dictionary
	uint8_t entry_changes[STANDARD_VECTOR_SIZE];
	D_ASSERT(end <= STANDARD_VECTOR_SIZE);
	for (idx_t row_idx = begin + 1; row_idx < end; row_idx++) {
		entry_changes[row_idx] = sel[row_idx] != sel[row_idx - 1];
	}
	// rows whose entries change compare their keys; eight rows without a change pass at once
	static constexpr idx_t STRIDE = sizeof(uint64_t);
	idx_t row_idx = begin + 1;
	for (; row_idx + STRIDE <= end; row_idx += STRIDE) {
		if (Load<uint64_t>(entry_changes + row_idx) == 0) {
			continue;
		}
		for (idx_t changed_idx = row_idx; changed_idx < row_idx + STRIDE; changed_idx++) {
			if (entry_changes[changed_idx]) {
				starts[changed_idx] |= differs(sel[changed_idx], sel[changed_idx - 1]);
			}
		}
	}
	for (; row_idx < end; row_idx++) {
		if (entry_changes[row_idx]) {
			starts[row_idx] |= differs(sel[row_idx], sel[row_idx - 1]);
		}
	}
}

//! Marks a key column's run starts. False for a key whose values have no byte equality
static bool SljitMarkKeyRunStarts(const SljitKeyRunColumn &column, idx_t begin, idx_t end, uint8_t *starts) {
	switch (column.type) {
	case PhysicalType::BOOL:
	case PhysicalType::INT8:
	case PhysicalType::UINT8:
		SljitMarkKeyRunStarts<uint8_t>(column, begin, end, starts);
		return true;
	case PhysicalType::INT16:
	case PhysicalType::UINT16:
		SljitMarkKeyRunStarts<uint16_t>(column, begin, end, starts);
		return true;
	case PhysicalType::INT32:
	case PhysicalType::UINT32:
	case PhysicalType::FLOAT:
		SljitMarkKeyRunStarts<uint32_t>(column, begin, end, starts);
		return true;
	case PhysicalType::INT64:
	case PhysicalType::UINT64:
	case PhysicalType::DOUBLE:
		SljitMarkKeyRunStarts<uint64_t>(column, begin, end, starts);
		return true;
	case PhysicalType::INT128:
	case PhysicalType::UINT128:
	case PhysicalType::INTERVAL:
		SljitMarkKeyRunStarts<uhugeint_t>(column, begin, end, starts);
		return true;
	case PhysicalType::VARCHAR:
		SljitMarkKeyRunStarts<string_t>(column, begin, end, starts);
		return true;
	default:
		return false;
	}
}

//! Marks the rows of [begin, end) that start runs of the columns' key tuple: the row begin always does
template <class COLUMNS>
static bool SljitMarkKeyTupleRunStarts(const COLUMNS &columns, idx_t begin, idx_t end, uint8_t *starts) {
	memset(starts + begin, 0, end - begin);
	for (auto &column : columns) {
		if (!SljitMarkKeyRunStarts(column, begin, end, starts)) {
			return false;
		}
	}
	starts[begin] = 1;
	return true;
}

//! Lists the rows of [begin, end) marked as run starts, eight marks at a time; returns their number
static inline idx_t SljitListKeyRunStarts(const uint8_t *marks, idx_t begin, idx_t end, sel_t *starts) {
	static constexpr idx_t STRIDE = sizeof(uint64_t);
	idx_t count = 0;
	idx_t row_idx = begin;
	for (; row_idx + STRIDE <= end; row_idx += STRIDE) {
		for (auto marked = Load<uint64_t>(marks + row_idx); marked; marked &= marked - 1) {
			starts[count++] = UnsafeNumericCast<sel_t>(row_idx + CountZeros<uint64_t>::Trailing(marked) / 8);
		}
	}
	for (; row_idx < end; row_idx++) {
		if (marks[row_idx]) {
			starts[count++] = UnsafeNumericCast<sel_t>(row_idx);
		}
	}
	return count;
}

//! Whether the first rows of [begin, end) repeat their key tuple in runs; keys without byte equality show none
template <class COLUMNS>
static bool SljitKeysRepeatInRuns(const COLUMNS &columns, idx_t begin, idx_t end) {
	const auto sample_end = MinValue<idx_t>(end, begin + SLJIT_KEY_RUN_SAMPLE_ROWS);
	if (sample_end < begin + 2 || columns.empty()) {
		return false;
	}
	uint8_t starts[STANDARD_VECTOR_SIZE];
	if (!SljitMarkKeyTupleRunStarts(columns, begin, sample_end, starts)) {
		return false;
	}
	// the distance between run starts, without charging the sample's cut first and last runs as whole ones
	idx_t changes = 0;
	for (idx_t row_idx = begin + 1; row_idx < sample_end; row_idx++) {
		changes += starts[row_idx];
	}
	return changes * SLJIT_KEY_RUN_MIN_ROWS <= sample_end - begin - 1;
}

} // namespace duckdb
