//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_hash_join_directory_runtime.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_native_types.hpp"

#include "duckdb/common/prefix_range_lookup.hpp"

namespace duckdb {

//! Looks keys up in a direct table (ExecutionHashJoinLookup::ROWS or BITMAP) without a branch
struct SljitHashJoinDirectory {
	explicit SljitHashJoinDirectory(const SljitNativeRegularHashJoinProbeInput &input)
	    : words(input.entries), min(input.directory_min), size(input.directory_size) {
	}

	//! ROWS: the key's first build row. BITMAP: 1 where a build row has the key. 0 for no match
	template <bool BITMAP, class T>
	inline uint64_t Find(T key) const {
		const uint64_t position = WidenIntegralBits(key) - min;
		return Load<BITMAP>(position, position < size);
	}

	//! What Find returns for the NULL key, whose position follows those of the keys that hold a value
	template <bool BITMAP>
	inline uint64_t FindNull() const {
		return Load<BITMAP>(size, true);
	}

	const uint64_t *__restrict words;
	uint64_t min;
	uint64_t size;

private:
	template <bool BITMAP>
	inline uint64_t Load(const uint64_t position, const bool present) const {
		// a key outside the directory reads word 0, which is masked out
		const uint64_t in_range = uint64_t(0) - uint64_t(present);
		if constexpr (BITMAP) {
			return (words[(position & in_range) / 64] >> (position % 64)) & in_range & 1;
		}
		return words[position & in_range] & in_range;
	}
};

} // namespace duckdb
