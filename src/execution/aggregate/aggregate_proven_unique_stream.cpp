#include "duckdb/execution/aggregate/aggregate_proven_unique_stream.hpp"

#include "duckdb/common/algorithm.hpp"
#include "duckdb/common/vector/unified_vector_format.hpp"
#include "duckdb/common/types/vector.hpp"

#include <type_traits>

namespace duckdb {

//! Encodes a key so that unsigned comparisons and differences are those of its type
template <class KEY_TYPE>
static uint64_t EncodeProvenUniqueKey(KEY_TYPE key) {
	if constexpr (std::is_signed<KEY_TYPE>::value) {
		return static_cast<uint64_t>(static_cast<int64_t>(key)) ^ (uint64_t(1) << 63);
	} else {
		return static_cast<uint64_t>(key);
	}
}

bool AggregateProvenUniqueStream::SupportsType(PhysicalType type) {
	switch (type) {
	case PhysicalType::INT8:
	case PhysicalType::INT16:
	case PhysicalType::INT32:
	case PhysicalType::INT64:
	case PhysicalType::UINT8:
	case PhysicalType::UINT16:
	case PhysicalType::UINT32:
	case PhysicalType::UINT64:
		return true;
	default:
		return false;
	}
}

void AggregateProvenUniqueStream::Reset() {
	ranges.clear();
	minimum_gap = 1;
}

void AggregateProvenUniqueStream::CloseNarrowGaps() {
	vector<uint64_t> gaps;
	gaps.reserve(ranges.size());
	for (idx_t range_idx = 1; range_idx < ranges.size(); range_idx++) {
		gaps.push_back(ranges[range_idx].first_key - ranges[range_idx - 1].last_key - 1);
	}
	auto median = gaps.begin() + UnsafeNumericCast<int64_t>(gaps.size() / 2);
	std::nth_element(gaps.begin(), median, gaps.end());
	minimum_gap = *median + 1;

	idx_t last_range = 0;
	for (idx_t range_idx = 1; range_idx < ranges.size(); range_idx++) {
		auto &range = ranges[range_idx];
		auto &last = ranges[last_range];
		if (range.first_key - last.last_key - 1 < minimum_gap) {
			last.last_key = range.last_key;
			last.last_row = range.last_row;
		} else {
			ranges[++last_range] = range;
		}
	}
	ranges.resize(last_range + 1);
}

//! Whether all keys increase from the previous one without leaving out more than minimum_gap - 1 keys
template <class KEY_TYPE>
static bool ProvenUniqueKeysContinueRange(const KEY_TYPE *data, idx_t count, uint64_t previous, uint64_t minimum_gap) {
	uint64_t leaves_range = 0;
	for (idx_t row_idx = 0; row_idx < count; row_idx++) {
		const auto key = EncodeProvenUniqueKey(data[row_idx]);
		leaves_range |= static_cast<uint64_t>(key <= previous) | static_cast<uint64_t>(key - previous > minimum_gap);
		previous = key;
	}
	return leaves_range == 0;
}

template <class KEY_TYPE>
bool AggregateProvenUniqueStream::AppendKeys(const Vector &keys, idx_t count, idx_t base_row) {
	UnifiedVectorFormat format;
	keys.ToUnifiedFormat(format);
	const auto data = UnifiedVectorFormat::GetData<KEY_TYPE>(format);
	const auto &sel = *format.sel;
	if (format.validity.CanHaveNull()) {
		for (idx_t row_idx = 0; row_idx < count; row_idx++) {
			if (!format.validity.RowIsValid(sel.get_index(row_idx))) {
				return false;
			}
		}
	}

	if (!ranges.empty() && !sel.IsSet() &&
	    ProvenUniqueKeysContinueRange(data, count, ranges.back().last_key, minimum_gap)) {
		ranges.back().last_key = EncodeProvenUniqueKey(data[count - 1]);
		ranges.back().last_row = base_row + count - 1;
		return true;
	}

	idx_t row_idx = 0;
	auto previous = EncodeProvenUniqueKey(data[sel.get_index(0)]);
	if (ranges.empty()) {
		ranges.push_back({previous, previous, base_row, base_row});
		row_idx = 1;
	} else {
		previous = ranges.back().last_key;
	}
	for (; row_idx < count; row_idx++) {
		const auto key = EncodeProvenUniqueKey(data[sel.get_index(row_idx)]);
		if (key <= previous) {
			return false;
		}
		if (key - previous > minimum_gap) {
			ranges.back().last_key = previous;
			ranges.back().last_row = base_row + row_idx - 1;
			if (ranges.size() == MAX_RANGES) {
				CloseNarrowGaps();
			}
			ranges.push_back({key, key, base_row + row_idx, base_row + row_idx});
		}
		previous = key;
	}
	ranges.back().last_key = previous;
	ranges.back().last_row = base_row + count - 1;
	return true;
}

bool AggregateProvenUniqueStream::Append(const Vector &keys, idx_t count, idx_t base_row) {
	D_ASSERT(count > 0);
	switch (keys.GetType().InternalType()) {
	case PhysicalType::INT8:
		return AppendKeys<int8_t>(keys, count, base_row);
	case PhysicalType::INT16:
		return AppendKeys<int16_t>(keys, count, base_row);
	case PhysicalType::INT32:
		return AppendKeys<int32_t>(keys, count, base_row);
	case PhysicalType::INT64:
		return AppendKeys<int64_t>(keys, count, base_row);
	case PhysicalType::UINT8:
		return AppendKeys<uint8_t>(keys, count, base_row);
	case PhysicalType::UINT16:
		return AppendKeys<uint16_t>(keys, count, base_row);
	case PhysicalType::UINT32:
		return AppendKeys<uint32_t>(keys, count, base_row);
	case PhysicalType::UINT64:
		return AppendKeys<uint64_t>(keys, count, base_row);
	default:
		return false;
	}
}

} // namespace duckdb
