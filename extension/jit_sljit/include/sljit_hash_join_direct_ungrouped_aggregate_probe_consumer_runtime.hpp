//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_hash_join_direct_ungrouped_aggregate_probe_consumer_runtime.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_aggregate_payload_lane_runtime.hpp"
#include "sljit_hash_join_rhs_fixed_column_runtime.hpp"

#include "duckdb/common/types/hugeint.hpp"

#include <type_traits>

namespace duckdb {

//! Folds a probe's matches into an ungrouped COUNT(*), COUNT or integer SUM of a build column, read from the matched
//! build rows: a list of matches at a time, with the column's storage and validity resolved once per list
struct SljitHashJoinDirectUngroupedAggregateProbeConsumer {
	SljitHashJoinDirectUngroupedAggregateProbeConsumer(AggregatePrimitiveUpdateKind primitive_kind_p,
	                                                   const ExecutionHashJoinRHSFixedColumnSource &source)
	    : primitive_kind(primitive_kind_p), storage_kind(source.storage_kind),
	      layout_column_idx(source.layout_column_idx), layout_column_count(source.layout_column_count),
	      layout_offset(source.layout_offset), dictionary_index_offset(source.dictionary_index_offset),
	      dictionary_index_width(source.dictionary_index_width), dictionary_data(source.dictionary_data),
	      dictionary_validity(source.dictionary_validity), dictionary_count(source.dictionary_count),
	      all_valid(source.all_valid), local_sum(0, 0) {
		if (storage_kind == StorageKind::DICTIONARY && dictionary_index_offset == DConstants::INVALID_INDEX) {
			throw InternalException("SLJIT direct hash-join aggregate dictionary source is invalid");
		}
	}

	void Consume(data_ptr_t const *row_pointers, idx_t count) {
		D_ASSERT(count <= STANDARD_VECTOR_SIZE);
		switch (primitive_kind) {
		case AggregatePrimitiveUpdateKind::COUNT_STAR:
			aggregate_delta += count;
			return;
		case AggregatePrimitiveUpdateKind::COUNT:
			ForEachMatch(row_pointers, count, [&](auto storage, auto valid, data_ptr_t row_pointer) {
				aggregate_delta += IsValid<decltype(storage)::value, decltype(valid)::value>(row_pointer);
			});
			return;
		case AggregatePrimitiveUpdateKind::SUM_INT64: {
			// the state's sum is proven to fit 64 bits
			int64_t sum = 0;
			ForEachMatch(row_pointers, count, [&](auto storage, auto valid, data_ptr_t row_pointer) {
				constexpr auto STORAGE = decltype(storage)::value;
				constexpr auto ALL_VALID = decltype(valid)::value;
				const bool row_valid = IsValid<STORAGE, ALL_VALID>(row_pointer);
				if (row_valid) {
					sum += LoadInt64<STORAGE>(row_pointer);
				}
				aggregate_delta += row_valid;
			});
			local_int64_sum += sum;
			return;
		}
		case AggregatePrimitiveUpdateKind::SUM_HUGEINT: {
			// a list's values sum without a carry as their low and (signed) high 32-bit halves: neither half's sum
			// over a vector's rows leaves 64 bits
			int64_t high_sum = 0;
			uint64_t low_sum = 0;
			ForEachMatch(row_pointers, count, [&](auto storage, auto valid, data_ptr_t row_pointer) {
				constexpr auto STORAGE = decltype(storage)::value;
				constexpr auto ALL_VALID = decltype(valid)::value;
				const bool row_valid = IsValid<STORAGE, ALL_VALID>(row_pointer);
				if (row_valid) {
					const auto value = LoadInt64<STORAGE>(row_pointer);
					high_sum += value >> 32;
					low_sum += static_cast<uint32_t>(value);
				}
				aggregate_delta += row_valid;
			});
			// high_sum * 2^32 in two's complement
			hugeint_t high;
			high.upper = high_sum >> 32;
			high.lower = static_cast<uint64_t>(high_sum) << 32;
			local_sum += high + hugeint_t(static_cast<int64_t>(low_sum));
			return;
		}
		default:
			throw InternalException("SLJIT direct hash-join aggregate consumer received an unsupported primitive");
		}
	}

	idx_t AggregateDelta() const {
		return aggregate_delta;
	}

	int64_t LocalInt64Sum() const {
		return local_int64_sum;
	}

	const hugeint_t &LocalSum() const {
		return local_sum;
	}

private:
	using StorageKind = ExecutionHashJoinRHSFixedColumnStorageKind;
	template <StorageKind STORAGE>
	using Storage = std::integral_constant<StorageKind, STORAGE>;
	template <bool ALL_VALID>
	using Valid = std::integral_constant<bool, ALL_VALID>;

	//! Calls func(storage, valid, row pointer) for each match, with the storage and validity as constants
	template <class FUNC>
	void ForEachMatch(data_ptr_t const *row_pointers, idx_t count, FUNC &&func) const {
		auto for_each = [&](auto storage, auto valid) {
			for (idx_t match_idx = 0; match_idx < count; match_idx++) {
				func(storage, valid, row_pointers[match_idx]);
			}
		};
		switch (storage_kind) {
		case StorageKind::ROW:
			return all_valid ? for_each(Storage<StorageKind::ROW>(), Valid<true>())
			                 : for_each(Storage<StorageKind::ROW>(), Valid<false>());
		case StorageKind::DICTIONARY:
			return all_valid ? for_each(Storage<StorageKind::DICTIONARY>(), Valid<true>())
			                 : for_each(Storage<StorageKind::DICTIONARY>(), Valid<false>());
		default:
			throw InternalException("SLJIT direct hash-join aggregate storage source is invalid");
		}
	}

	inline idx_t DictionaryIndex(data_ptr_t row_pointer) const {
		const auto dictionary_idx =
		    SljitLoadHashJoinRHSDictionaryIndex(row_pointer, dictionary_index_offset, dictionary_index_width);
		if (dictionary_idx >= dictionary_count) {
			throw InternalException("SLJIT direct hash-join aggregate dictionary index is out of range");
		}
		return dictionary_idx;
	}

	template <StorageKind STORAGE, bool ALL_VALID>
	inline bool IsValid(data_ptr_t row_pointer) const {
		if constexpr (ALL_VALID) {
			return true;
		} else if constexpr (STORAGE == StorageKind::ROW) {
			idx_t entry_idx;
			idx_t idx_in_entry;
			SljitHashJoinRowValidityMask::GetEntryIndex(layout_column_idx, entry_idx, idx_in_entry);
			return SljitHashJoinRowValidityMask::RowIsValid(
			    SljitHashJoinRowValidityMask(row_pointer, layout_column_count).GetValidityEntryUnsafe(entry_idx),
			    idx_in_entry);
		} else {
			idx_t entry_idx;
			idx_t idx_in_entry;
			ValidityMask::GetEntryIndex(DictionaryIndex(row_pointer), entry_idx, idx_in_entry);
			return ValidityMask::RowIsValid(dictionary_validity[entry_idx], idx_in_entry);
		}
	}

	template <StorageKind STORAGE>
	inline int64_t LoadInt64(data_ptr_t row_pointer) const {
		if constexpr (STORAGE == StorageKind::ROW) {
			return Load<int64_t>(row_pointer + layout_offset);
		} else {
			return reinterpret_cast<const int64_t *>(dictionary_data)[DictionaryIndex(row_pointer)];
		}
	}

	AggregatePrimitiveUpdateKind primitive_kind;
	StorageKind storage_kind;
	idx_t layout_column_idx;
	idx_t layout_column_count;
	idx_t layout_offset;
	idx_t dictionary_index_offset;
	uint8_t dictionary_index_width;
	const_data_ptr_t dictionary_data;
	const validity_t *dictionary_validity;
	idx_t dictionary_count;
	bool all_valid;
	idx_t aggregate_delta = 0;
	int64_t local_int64_sum = 0;
	hugeint_t local_sum;
};

} // namespace duckdb
