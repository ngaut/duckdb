//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_hash_join_all_valid_probe_base_runtime.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_hash_join_runtime.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/hash_bloom_filter.hpp"
#include "duckdb/common/numeric_utils.hpp"
#include "duckdb/common/prefix_range_lookup.hpp"
#include "duckdb/common/types/hash.hpp"

namespace duckdb {

static inline hash_t SljitHashJoinCombineHashScalar(hash_t left, hash_t right) {
	left ^= left >> 32;
	left *= 0xd6e8feb86659fd93U;
	return left ^ right;
}

template <class T>
static inline bool SljitHashJoinKeysEqual(const data_ptr_t row_location, idx_t layout_offset, T probe_key) {
	return Load<T>(row_location + layout_offset) == probe_key;
}

static inline void SljitPrefetchHashJoinEntry(const uint64_t *entries, idx_t ht_offset) {
#if defined(__GNUC__) || defined(__clang__)
	__builtin_prefetch(entries + ht_offset, 0, 3);
#else
	(void)entries;
	(void)ht_offset;
#endif
}

static inline void SljitPrefetchHashJoinRow(data_ptr_t row_location, idx_t layout_offset) {
#if defined(__GNUC__) || defined(__clang__)
	__builtin_prefetch(row_location + layout_offset, 0, 3);
#else
	(void)row_location;
	(void)layout_offset;
#endif
}

struct SljitHashJoinEntryDecoder {
	explicit SljitHashJoinEntryDecoder(const SljitNativeRegularHashJoinProbeInput &input)
	    : pointer_mask(input.pointer_mask) {
	}

	inline data_ptr_t Pointer(hash_t entry_value) const {
		return cast_uint64_to_pointer(entry_value & pointer_mask);
	}

	inline hash_t Salt(hash_t hash) const {
		return hash & ~pointer_mask;
	}

	inline bool SaltMatches(hash_t entry_value, hash_t salt) const {
		return (entry_value & ~pointer_mask) == salt;
	}

	uint64_t pointer_mask;
};

static inline uint64_t SljitBloomFilterMask(hash_t hash) {
	return HashBloomFilterMask(hash);
}

static inline bool SljitBloomFilterMayContainKnownPresent(const uint64_t *bits, uint64_t bitmask, hash_t hash) {
	const auto slot = bits[HashBloomFilterSector(hash, bitmask)];
	const auto mask = SljitBloomFilterMask(hash);
	return (slot & mask) == mask;
}

template <bool HAS_BLOOM>
static inline bool SljitBloomFilterMayContainTemplated(const SljitNativeRegularHashJoinProbeInput &input, hash_t hash) {
	if constexpr (!HAS_BLOOM) {
		return true;
	} else {
		return SljitBloomFilterMayContainKnownPresent(input.bloom_filter_bits, input.bloom_filter_bitmask, hash);
	}
}

//! Whether the probe's output starts from the list of its rows' matches: a LEFT join's rows without one are emitted
//! after it, by the probe's executor
static bool SljitHashJoinCanUseAllValidMatchedProbe(const SljitNativeHashJoinProbePlan &plan,
                                                    const SljitNativeRegularHashJoinProbeInput &input, bool selected) {
	if (plan.residual_predicate ||
	    (plan.output_mode != ExecutionHashJoinProbeOutputMode::MATCHED_PROBE_AND_BUILD &&
	     plan.output_mode != ExecutionHashJoinProbeOutputMode::LEFT_PROBE_AND_BUILD &&
	     plan.output_mode != ExecutionHashJoinProbeOutputMode::MATCHED_PROBE_ONLY) ||
	    input.source_validity || input.output_capacity == 0) {
		return false;
	}
	return selected ? input.source_sel && input.source_sel[0] : !input.source_sel;
}

static bool SljitHashJoinHasAllValidEqualityKey(const SljitNativeHashJoinProbeKeyPlan &key) {
	return key.equality_key && (key.comparison_type == ExecutionRegionComparisonType::EQUAL ||
	                            key.comparison_type == ExecutionRegionComparisonType::NOT_DISTINCT_FROM);
}

static bool SljitHashJoinCanUseSingleKeyProbe(const SljitNativeHashJoinProbePlan &plan) {
	if (plan.keys.size() != 1 || plan.equality_key_count != 1) {
		return false;
	}
	return SljitHashJoinHasAllValidEqualityKey(plan.keys[0]);
}

static bool SljitHashJoinCanUseAllValidNoChainProbe(const SljitNativeHashJoinProbePlan &plan,
                                                    const SljitNativeRegularHashJoinProbeInput &input, bool selected) {
	return SljitHashJoinCanUseAllValidMatchedProbe(plan, input, selected) &&
	       !SljitHashJoinProbeLayoutChainsLongerThanOne(input.layout_kind) && !input.resume_row_pointer;
}

static bool SljitHashJoinCanUseAllValidEqualityChainProbe(const SljitNativeHashJoinProbePlan &plan,
                                                          const SljitNativeRegularHashJoinProbeInput &input,
                                                          bool selected, bool can_use_equality_chain_input) {
	return SljitHashJoinCanUseAllValidMatchedProbe(plan, input, selected) && can_use_equality_chain_input;
}

template <bool DICTIONARY_EMISSION>
static inline data_ptr_t SljitHashJoinNextChainPointer(const SljitNativeRegularHashJoinProbeInput &input,
                                                       data_ptr_t row_location) {
	if constexpr (DICTIONARY_EMISSION) {
		const auto dict_index = Load<uint32_t>(row_location + input.pointer_offset);
		return input.aux_next_ptrs[dict_index];
	}
	return cast_uint64_to_pointer(Load<uint64_t>(row_location + input.pointer_offset));
}

template <bool USE_SALT, bool HAS_BLOOM, class MATCH>
static inline data_ptr_t SljitHashJoinFindFirstChainPointer(const SljitNativeRegularHashJoinProbeInput &input,
                                                            const SljitHashJoinEntryDecoder &entry_decoder,
                                                            const uint64_t *entries, hash_t hash, idx_t ht_offset,
                                                            idx_t prefetch_offset, MATCH match) {
	if (!SljitBloomFilterMayContainTemplated<HAS_BLOOM>(input, hash)) {
		return nullptr;
	}
	hash_t salt = 0;
	if constexpr (USE_SALT) {
		salt = entry_decoder.Salt(hash);
	}
	while (true) {
		const auto entry = entries[ht_offset];
		if (!entry) {
			return nullptr;
		}
		if constexpr (USE_SALT) {
			if (!entry_decoder.SaltMatches(entry, salt)) {
				ht_offset = UnsafeNumericCast<idx_t>((ht_offset + 1) & input.bitmask);
				continue;
			}
		}
		auto row_location = entry_decoder.Pointer(entry);
		SljitPrefetchHashJoinRow(row_location, prefetch_offset);
		if (match(row_location)) {
			return row_location;
		}
		ht_offset = UnsafeNumericCast<idx_t>((ht_offset + 1) & input.bitmask);
	}
}

//! How many listed rows ahead a probe pass prefetches the memory a row will read: enough to cover a load from memory
//! while the rows between run, mispredicted steps along a bucket's probe sequence included
static constexpr idx_t SLJIT_HASH_JOIN_PROBE_PREFETCH_DISTANCE = 64;
//! A table below this size stays in the caches near the core, where a prefetch costs more than the load it speeds up
static constexpr idx_t SLJIT_HASH_JOIN_PREFETCH_BYTES = 1 << 20;

//! Looks keys up in a direct table (ExecutionHashJoinLookup::ROWS or BITMAP) without a branch
struct SljitHashJoinDirectory {
	explicit SljitHashJoinDirectory(const SljitNativeRegularHashJoinProbeInput &input)
	    : words(input.entries), min(input.directory_min), size(input.directory_size) {
	}

	//! ROWS: the key's first build row. BITMAP: 1 where a build row has the key. 0 for no match
	template <bool BITMAP, class T>
	inline uint64_t Find(T key) const {
		const uint64_t position = WidenIntegralBits(key) - min;
		// a key outside the directory reads word 0, which is masked out
		const uint64_t in_range = uint64_t(0) - uint64_t(position < size);
		if constexpr (BITMAP) {
			return (words[(position & in_range) / 64] >> (position % 64)) & in_range & 1;
		}
		return words[position & in_range] & in_range;
	}

	const uint64_t *__restrict words;
	uint64_t min;
	uint64_t size;
};

//! SljitHashJoinListFirstMatches over a direct table: a key's position leads to its rows, so no key is compared. A
//! bitmap finds no build row, which its rows' null pointers say
template <bool SELECTED, bool BITMAP, class MATCHER>
static idx_t SljitHashJoinListDirectoryMatches(const SljitNativeRegularHashJoinProbeInput &input,
                                               const MATCHER &matcher, sel_t *__restrict rows,
                                               data_ptr_t *__restrict pointers) {
	const SljitHashJoinDirectory directory(input);
	const auto key_sel = SELECTED ? input.source_sel[0] : nullptr;
	idx_t matched = 0;
	for (idx_t row_idx = input.input_offset; row_idx < input.count; row_idx++) {
		const auto source_idx = SELECTED ? key_sel[row_idx] : UnsafeNumericCast<sel_t>(row_idx);
		const auto found = directory.template Find<BITMAP>(matcher.Load(source_idx).key);
		rows[matched] = UnsafeNumericCast<sel_t>(row_idx);
		pointers[matched] = BITMAP ? nullptr : cast_uint64_to_pointer(found);
		matched += found != 0;
	}
	return matched;
}

//! Visits the first count listed rows in order. While it visits a row, a pass over a table large enough to leave the
//! caches near the core prefetches what the row SLJIT_HASH_JOIN_PROBE_PREFETCH_DISTANCE further on reads
template <class PREFETCH, class VISIT>
static inline void SljitHashJoinPrefetchingPass(const idx_t count, const idx_t table_bytes, const PREFETCH &prefetch,
                                                const VISIT &visit) {
	constexpr auto distance = SLJIT_HASH_JOIN_PROBE_PREFETCH_DISTANCE;
	idx_t list_idx = 0;
	if (table_bytes >= SLJIT_HASH_JOIN_PREFETCH_BYTES) {
		for (; list_idx + distance < count; list_idx++) {
			prefetch(list_idx + distance);
			visit(list_idx);
		}
	}
	for (; list_idx < count; list_idx++) {
		visit(list_idx);
	}
}

//! Keeps, of the first count rows listed, those whose keys match a build row, each with the first build row it
//! matches, in their order. The rows run in passes, each prefetching what a row further on reads: the rows' hashes,
//! then the bloom filter's verdicts and the entries the rows' buckets lead to, then the keys of the build rows those
//! point at. No pass branches on whether a row finds an entry, which varies at random: a row whose entry holds another
//! salt joins a list, and each round looks the list's rows up one entry further on. A build row whose key differs
//! though its salt matches sends its probe row along its bucket's sequence alone
template <bool SELECTED, bool USE_SALT, bool HAS_BLOOM, class MATCHER>
static idx_t SljitHashJoinKeepFirstMatches(const SljitNativeRegularHashJoinProbeInput &input, const MATCHER &matcher,
                                           sel_t *__restrict rows, data_ptr_t *__restrict pointers, idx_t count) {
	constexpr auto distance = SLJIT_HASH_JOIN_PROBE_PREFETCH_DISTANCE;
	const auto key_sel = SELECTED ? input.source_sel[0] : nullptr;
	const uint64_t *__restrict entries = input.entries;
	const auto bitmask = input.bitmask;
	const auto bucket_shift = input.bucket_shift;
	const SljitHashJoinEntryDecoder entry_decoder(input);
	auto source_index = [&](idx_t row_idx) {
		return SELECTED ? key_sel[row_idx] : UnsafeNumericCast<sel_t>(row_idx);
	};
	auto bucket = [&](hash_t hash) {
		return UnsafeNumericCast<idx_t>((hash >> bucket_shift) & bitmask);
	};

	// a row's hash waits in its pointer slot until its entry replaces it
	for (idx_t list_idx = 0; list_idx < count; list_idx++) {
		pointers[list_idx] = cast_uint64_to_pointer(matcher.SourceHash(source_index(rows[list_idx])));
	}
	// An entry with the row's salt replaces the hash by its build row and an empty one by null; a row whose entry holds
	// another salt keeps the hash and is listed to try the next one
	sel_t next_rows[STANDARD_VECTOR_SIZE];
	auto look_up = [&](idx_t list_idx, hash_t hash, uint64_t entry) -> bool {
		bool other_salt = false;
		if constexpr (USE_SALT) {
			other_salt = (entry != 0) & !entry_decoder.SaltMatches(entry, entry_decoder.Salt(hash));
		}
		pointers[list_idx] =
		    cast_uint64_to_pointer(other_salt ? hash : cast_pointer_to_uint64(entry_decoder.Pointer(entry)));
		return other_salt;
	};
	if constexpr (HAS_BLOOM) {
		// the rows the filter passes move to the front, and those alone read the table
		idx_t passed = 0;
		SljitHashJoinPrefetchingPass(
		    count, (input.bloom_filter_bitmask + 1) * sizeof(uint64_t),
		    [&](idx_t ahead_idx) {
			    const auto ahead = cast_pointer_to_uint64(pointers[ahead_idx]);
			    __builtin_prefetch(input.bloom_filter_bits + HashBloomFilterSector(ahead, input.bloom_filter_bitmask));
		    },
		    [&](idx_t list_idx) {
			    const auto hash = cast_pointer_to_uint64(pointers[list_idx]);
			    rows[passed] = rows[list_idx];
			    pointers[passed] = cast_uint64_to_pointer(hash);
			    passed += SljitBloomFilterMayContainTemplated<true>(input, hash);
		    });
		input.bloom_filter_verdict->Record(count, count - passed);
		count = passed;
	}
	idx_t next_count = 0;
	SljitHashJoinPrefetchingPass(
	    count, (bitmask + 1) * sizeof(uint64_t),
	    [&](idx_t ahead_idx) {
		    SljitPrefetchHashJoinEntry(entries, bucket(cast_pointer_to_uint64(pointers[ahead_idx])));
	    },
	    [&](idx_t list_idx) {
		    const auto hash = cast_pointer_to_uint64(pointers[list_idx]);
		    next_rows[next_count] = UnsafeNumericCast<sel_t>(list_idx);
		    next_count += look_up(list_idx, hash, entries[bucket(hash)]);
	    });
	for (idx_t round = 1; next_count > 0; round++) {
		const auto round_count = next_count;
		next_count = 0;
		for (idx_t next_idx = 0; next_idx < round_count; next_idx++) {
			const auto list_idx = next_rows[next_idx];
			const auto hash = cast_pointer_to_uint64(pointers[list_idx]);
			next_rows[next_count] = list_idx;
			next_count += look_up(list_idx, hash, entries[(bucket(hash) + round) & bitmask]);
		}
	}
	idx_t listed = 0;
	for (idx_t list_idx = 0; list_idx < count; list_idx++) {
		const auto row_location = pointers[list_idx];
		rows[listed] = rows[list_idx];
		pointers[listed] = row_location;
		listed += row_location != nullptr;
	}
	const auto key_offset = matcher.PrefetchOffset();
	idx_t matched = 0;
	for (idx_t list_idx = 0; list_idx < listed; list_idx++) {
		if (list_idx + distance < listed) {
			SljitPrefetchHashJoinRow(pointers[list_idx + distance], key_offset);
		}
		auto row_location = pointers[list_idx];
		const auto row_idx = rows[list_idx];
		const auto source_idx = source_index(row_idx);
		const auto key_row = matcher.Load(source_idx);
		if (!matcher.Matches(key_row, row_location)) {
			const auto hash = matcher.SourceHash(source_idx);
			row_location = SljitHashJoinFindFirstChainPointer<USE_SALT, false>(
			    input, entry_decoder, entries, hash, bucket(hash), key_offset,
			    [&](data_ptr_t candidate) { return matcher.Matches(key_row, candidate); });
			if (!row_location) {
				continue;
			}
		}
		rows[matched] = row_idx;
		pointers[matched] = row_location;
		matched++;
	}
	return matched;
}

//! The first rows of a selected key that decide whether it repeats in runs
static constexpr idx_t SLJIT_HASH_JOIN_KEY_RUN_SAMPLE = 64;

//! Whether a key's selection repeats its entries in runs, by its first rows: a scan hands a run-length encoded or a
//! sorted dictionary column over that way, while the selection of the rows a filter kept never repeats an entry
static bool SljitHashJoinKeySelectionRepeats(const sel_t *__restrict key_sel, const idx_t count) {
	const auto sample = MinValue<idx_t>(count, SLJIT_HASH_JOIN_KEY_RUN_SAMPLE);
	idx_t repeats = 0;
	for (idx_t row_idx = 1; row_idx < sample; row_idx++) {
		repeats += key_sel[row_idx] == key_sel[row_idx - 1];
	}
	return repeats * 2 >= SLJIT_HASH_JOIN_KEY_RUN_SAMPLE;
}

//! Lists the probe rows from the input offset on whose keys match a build row, each with the first build row it
//! matches, in row order. Rows that follow each other with one entry of the key's selection hold one key: such a run
//! is looked up once, at its first row, and every row of it takes what that found.
template <bool SELECTED, bool USE_SALT, bool HAS_BLOOM, class MATCHER>
static idx_t SljitHashJoinListFirstMatches(const SljitNativeRegularHashJoinProbeInput &input, const MATCHER &matcher,
                                           sel_t *__restrict rows, data_ptr_t *__restrict pointers) {
	const auto begin = input.input_offset;
	const auto count = input.count - begin;
	if (!rows || !pointers || count > STANDARD_VECTOR_SIZE || (HAS_BLOOM && !input.bloom_filter_verdict)) {
		throw InternalException("SLJIT hash join probe input exceeds its probe lists");
	}
	if constexpr (MATCHER::SINGLE_INTEGER_KEY) {
		if (input.lookup == ExecutionHashJoinLookup::ROWS) {
			return SljitHashJoinListDirectoryMatches<SELECTED, false>(input, matcher, rows, pointers);
		}
		if (input.lookup == ExecutionHashJoinLookup::BITMAP) {
			return SljitHashJoinListDirectoryMatches<SELECTED, true>(input, matcher, rows, pointers);
		}
	}
	if constexpr (SELECTED) {
		const sel_t *__restrict key_sel = input.source_sel[0] + begin;
		if (SljitHashJoinKeySelectionRepeats(key_sel, count)) {
			// every row lands in the slot of the run it may start, and only a first row moves on to the next slot
			sel_t run_starts[STANDARD_VECTOR_SIZE + 1];
			idx_t run_count = 0;
			for (idx_t row_idx = 0; row_idx < count; row_idx++) {
				run_starts[run_count] = UnsafeNumericCast<sel_t>(begin + row_idx);
				run_count += row_idx == 0 || key_sel[row_idx] != key_sel[row_idx - 1];
			}
			run_starts[run_count] = UnsafeNumericCast<sel_t>(begin + count);
			std::copy_n(run_starts, run_count, rows);
			const auto matched_runs =
			    SljitHashJoinKeepFirstMatches<SELECTED, USE_SALT, HAS_BLOOM>(input, matcher, rows, pointers, run_count);
			sel_t matched_starts[STANDARD_VECTOR_SIZE];
			data_ptr_t matched_pointers[STANDARD_VECTOR_SIZE];
			std::copy_n(rows, matched_runs, matched_starts);
			std::copy_n(pointers, matched_runs, matched_pointers);
			idx_t run_idx = 0;
			idx_t matched = 0;
			for (idx_t matched_idx = 0; matched_idx < matched_runs; matched_idx++) {
				while (run_starts[run_idx] != matched_starts[matched_idx]) {
					run_idx++;
				}
				for (idx_t row_idx = run_starts[run_idx]; row_idx < run_starts[run_idx + 1]; row_idx++) {
					rows[matched] = UnsafeNumericCast<sel_t>(row_idx);
					pointers[matched] = matched_pointers[matched_idx];
					matched++;
				}
			}
			return matched;
		}
	}
	for (idx_t row_idx = 0; row_idx < count; row_idx++) {
		rows[row_idx] = UnsafeNumericCast<sel_t>(begin + row_idx);
	}
	return SljitHashJoinKeepFirstMatches<SELECTED, USE_SALT, HAS_BLOOM>(input, matcher, rows, pointers, count);
}

} // namespace duckdb
