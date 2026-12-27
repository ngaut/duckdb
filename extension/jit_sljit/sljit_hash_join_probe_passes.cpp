//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_hash_join_probe_passes.cpp
//
//
//===----------------------------------------------------------------------===//

#include "sljit_hash_join_probe_passes.hpp"

#include "sljit_hash_join_directory_runtime.hpp"
#include "sljit_hash_join_key_reader_runtime.hpp"
#include "sljit_key_runs.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/hash_bloom_filter.hpp"
#include "duckdb/common/numeric_utils.hpp"
#include "duckdb/common/operator/comparison_operators.hpp"
#include "duckdb/common/types/hash.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"

#include <algorithm>

namespace duckdb {

//===--------------------------------------------------------------------===//
// Probe keys
//===--------------------------------------------------------------------===//

//! A probe key's column: where a row's value sits, and whether it holds one
struct SljitHashJoinKeyColumn {
	SljitHashJoinKeyColumn(const SljitNativeRegularHashJoinProbeInput &input, idx_t key_idx)
	    : sel(input.source_sel ? input.source_sel[key_idx] : nullptr),
	      validity(input.source_validity ? input.source_validity[key_idx] : nullptr) {
	}

	inline sel_t SourceIndex(const idx_t row_idx) const {
		return sel ? sel[row_idx] : UnsafeNumericCast<sel_t>(row_idx);
	}

	inline bool RowIsValid(const idx_t row_idx) const {
		return !validity || SourceIsValid(validity, SourceIndex(row_idx));
	}

	//! Calls visit(position in the list, where the row's value sits, whether it holds one) for every listed row, in a
	//! loop of its own for each shape of the column
	template <class VISIT>
	inline void Visit(const sel_t *__restrict rows, const idx_t count, const VISIT &visit) const {
		if (sel) {
			validity ? Visit<true, true>(rows, count, visit) : Visit<true, false>(rows, count, visit);
		} else {
			validity ? Visit<false, true>(rows, count, visit) : Visit<false, false>(rows, count, visit);
		}
	}

	const sel_t *__restrict sel;
	const validity_t *__restrict validity;

private:
	template <bool SELECTED, bool NULLABLE, class VISIT>
	inline void Visit(const sel_t *__restrict rows, const idx_t count, const VISIT &visit) const {
		const auto column_sel = sel;
		const auto column_validity = validity;
		for (idx_t list_idx = 0; list_idx < count; list_idx++) {
			const auto source_idx = SELECTED ? column_sel[rows[list_idx]] : rows[list_idx];
			visit(list_idx, source_idx, !NULLABLE || SourceIsValid(column_validity, source_idx));
		}
	}

	static inline bool SourceIsValid(const validity_t *validity, const sel_t source_idx) {
		return (validity[source_idx / ValidityMask::BITS_PER_VALUE] >> (source_idx % ValidityMask::BITS_PER_VALUE)) & 1;
	}
};

//! Whether the probe's first key is read through a selection
static bool SljitHashJoinFirstKeyIsSelected(const SljitNativeRegularHashJoinProbeInput &input) {
	return input.source_sel && input.source_sel[0];
}

//! Whether a build row's key holds a value: a row starts with a validity bit per column
static inline bool SljitHashJoinBuildKeyIsValid(const data_ptr_t row_location, const idx_t key_idx) {
	return (row_location[key_idx / 8] >> (key_idx % 8)) & 1;
}

//! Whether a probe row whose key is NULL can match a build row, all of whose NULL keys it equals
static bool SljitHashJoinNullKeyCanMatch(const SljitNativeHashJoinProbeKeyPlan &key,
                                         const SljitNativeRegularHashJoinProbeInput &input) {
	return key.null_equal && input.rhs_keys_have_validity;
}

//! Keeps the listed rows whose equality keys can match: those with a value in every key whose NULLs match nothing
static idx_t SljitHashJoinDropNullRows(const SljitNativeHashJoinProbePlan &plan,
                                       const SljitNativeRegularHashJoinProbeInput &input, sel_t *__restrict rows,
                                       idx_t count) {
	for (idx_t key_idx = 0; key_idx < plan.equality_key_count; key_idx++) {
		const SljitHashJoinKeyColumn column(input, key_idx);
		if (!column.validity || SljitHashJoinNullKeyCanMatch(plan.keys[key_idx], input)) {
			continue;
		}
		idx_t kept = 0;
		for (idx_t list_idx = 0; list_idx < count; list_idx++) {
			const auto row_idx = rows[list_idx];
			rows[kept] = row_idx;
			kept += column.RowIsValid(row_idx);
		}
		count = kept;
	}
	return count;
}

//! Lists, in their order, those of the count rows from the input offset on that can match
static idx_t SljitHashJoinListRows(const SljitNativeHashJoinProbePlan &plan,
                                   const SljitNativeRegularHashJoinProbeInput &input, sel_t *__restrict rows,
                                   const idx_t count) {
	for (idx_t list_idx = 0; list_idx < count; list_idx++) {
		rows[list_idx] = UnsafeNumericCast<sel_t>(input.input_offset + list_idx);
	}
	return SljitHashJoinDropNullRows(plan, input, rows, count);
}

//===--------------------------------------------------------------------===//
// Matchers: the hash and the comparison of a probe row's equality keys
//===--------------------------------------------------------------------===//

//! One key, read at the row itself or (SELECTED) through its selection. No build key is NULL
template <class KEY_READER, bool SELECTED>
struct SljitHashJoinSingleKeyMatcher {
	using T = typename KEY_READER::Key;
	SljitHashJoinSingleKeyMatcher(const SljitNativeHashJoinProbePlan &plan,
	                              const SljitNativeRegularHashJoinProbeInput &input)
	    : key_reader(input), key_sel(SELECTED ? input.source_sel[0] : nullptr),
	      key_offset(plan.keys[0].key_layout_offset), cached_hashes(input.source_key0_hashes) {
	}

	inline sel_t SourceIndex(const idx_t row_idx) const {
		return SELECTED ? key_sel[row_idx] : UnsafeNumericCast<sel_t>(row_idx);
	}

	//! The hash of the row's key: its dictionary entry's cached hash, where the key brings those
	inline hash_t RowHash(const idx_t row_idx) const {
		const auto source_idx = SourceIndex(row_idx);
		return cached_hashes ? cached_hashes[source_idx] : Hash<T>(key_reader.Load(source_idx));
	}

	inline void HashRows(const sel_t *__restrict rows, const idx_t count, data_ptr_t *__restrict hashes) const {
		for (idx_t list_idx = 0; list_idx < count; list_idx++) {
			hashes[list_idx] = cast_uint64_to_pointer(RowHash(rows[list_idx]));
		}
	}

	inline bool Matches(const idx_t row_idx, const data_ptr_t row_location) const {
		return Load<T>(row_location + key_offset) == key_reader.Load(SourceIndex(row_idx));
	}

	const KEY_READER key_reader;
	const sel_t *__restrict key_sel;
	const idx_t key_offset;
	const hash_t *__restrict cached_hashes;
};

//! Two integer keys of 32 or 64 bits, read under the unsigned type of their width: DuckDB hashes a 32-bit integer by
//! its 32 bits whatever its sign, and compares keys by their bits. No build key is NULL
template <class T0, class T1, bool SELECTED>
struct SljitHashJoinIntegerPairMatcher {
	SljitHashJoinIntegerPairMatcher(const SljitNativeHashJoinProbePlan &plan,
	                                const SljitNativeRegularHashJoinProbeInput &input)
	    : key0_data(reinterpret_cast<const T0 *>(input.source_data[0])),
	      key1_data(reinterpret_cast<const T1 *>(input.source_data[1])),
	      key_sel(SELECTED ? input.source_sel[0] : nullptr), key0_offset(plan.keys[0].key_layout_offset),
	      key1_offset(plan.keys[1].key_layout_offset) {
	}

	inline sel_t SourceIndex(const idx_t row_idx) const {
		return SELECTED ? key_sel[row_idx] : UnsafeNumericCast<sel_t>(row_idx);
	}

	inline hash_t RowHash(const idx_t row_idx) const {
		const auto source_idx = SourceIndex(row_idx);
		return CombineHashScalar(Hash<T0>(key0_data[source_idx]), Hash<T1>(key1_data[source_idx]));
	}

	inline void HashRows(const sel_t *__restrict rows, const idx_t count, data_ptr_t *__restrict hashes) const {
		for (idx_t list_idx = 0; list_idx < count; list_idx++) {
			hashes[list_idx] = cast_uint64_to_pointer(RowHash(rows[list_idx]));
		}
	}

	inline bool Matches(const idx_t row_idx, const data_ptr_t row_location) const {
		const auto source_idx = SourceIndex(row_idx);
		return Load<T0>(row_location + key0_offset) == key0_data[source_idx] &&
		       Load<T1>(row_location + key1_offset) == key1_data[source_idx];
	}

	const T0 *__restrict key0_data;
	const T1 *__restrict key1_data;
	const sel_t *__restrict key_sel;
	const idx_t key0_offset;
	const idx_t key1_offset;
};

//! Any keys, each through its own selection, NULL keys on either side included. Works a list of rows off one key column
//! at a time
struct SljitHashJoinKeyColumnsMatcher {
	SljitHashJoinKeyColumnsMatcher(const SljitNativeHashJoinProbePlan &plan,
	                               const SljitNativeRegularHashJoinProbeInput &input)
	    : plan(plan), input(input) {
	}

	//! Replaces the first key's hash of every row, or combines a further key's with the hash so far
	struct HashRowsDispatch {
		const SljitNativeRegularHashJoinProbeInput &input;
		const idx_t key_idx;
		const sel_t *__restrict rows;
		const idx_t count;
		data_ptr_t *__restrict hashes;

		template <class KEY_READER>
		void Execute() {
			const KEY_READER reader(input, key_idx);
			const SljitHashJoinKeyColumn column(input, key_idx);
			const auto cached_hashes = key_idx == 0 ? input.source_key0_hashes : nullptr;
			data_ptr_t *__restrict row_hashes = hashes;
			auto hash = [&](sel_t source_idx, bool valid) {
				return !valid ? VectorOperations::NULL_HASH : Hash(reader.Load(source_idx));
			};
			if (cached_hashes) {
				column.Visit(rows, count, [&](idx_t list_idx, sel_t source_idx, bool valid) {
					row_hashes[list_idx] =
					    cast_uint64_to_pointer(valid ? cached_hashes[source_idx] : VectorOperations::NULL_HASH);
				});
			} else if (key_idx == 0) {
				column.Visit(rows, count, [&](idx_t list_idx, sel_t source_idx, bool valid) {
					row_hashes[list_idx] = cast_uint64_to_pointer(hash(source_idx, valid));
				});
			} else {
				column.Visit(rows, count, [&](idx_t list_idx, sel_t source_idx, bool valid) {
					row_hashes[list_idx] = cast_uint64_to_pointer(
					    CombineHashScalar(cast_pointer_to_uint64(row_hashes[list_idx]), hash(source_idx, valid)));
				});
			}
		}
	};

	void HashRows(const sel_t *rows, const idx_t count, data_ptr_t *hashes) const {
		for (idx_t key_idx = 0; key_idx < plan.equality_key_count; key_idx++) {
			HashRowsDispatch dispatch {input, key_idx, rows, count, hashes};
			SljitDispatchHashJoinKeyReader(plan, input, key_idx, dispatch);
		}
	}

	hash_t RowHash(const idx_t row_idx) const {
		const auto row = UnsafeNumericCast<sel_t>(row_idx);
		data_ptr_t hash;
		HashRows(&row, 1, &hash);
		return cast_pointer_to_uint64(hash);
	}

	//! Clears the outcome of every row whose key differs from its build row's
	struct CompareRowsDispatch {
		const SljitNativeRegularHashJoinProbeInput &input;
		const idx_t key_idx;
		const idx_t key_offset;
		const sel_t *__restrict rows;
		data_ptr_t const *__restrict pointers;
		const idx_t count;
		bool *__restrict equal;

		template <class KEY_READER>
		void Execute() {
			const KEY_READER reader(input, key_idx);
			const SljitHashJoinKeyColumn column(input, key_idx);
			data_ptr_t const *__restrict row_locations = pointers;
			bool *__restrict outcomes = equal;
			const auto offset = key_offset;
			if (!input.rhs_keys_have_validity) {
				// no listed row holds a NULL: it would have no build row to match
				column.Visit(rows, count, [&](idx_t list_idx, sel_t source_idx, bool) {
					outcomes[list_idx] &=
					    Load<typename KEY_READER::Key>(row_locations[list_idx] + offset) == reader.Load(source_idx);
				});
				return;
			}
			column.Visit(rows, count, [&](idx_t list_idx, sel_t source_idx, bool probe_valid) {
				const auto row_location = row_locations[list_idx];
				const bool build_valid = SljitHashJoinBuildKeyIsValid(row_location, key_idx);
				// a listed row holds a NULL only in a key whose NULLs are equal; a NULL's value is not read
				outcomes[list_idx] &=
				    probe_valid && build_valid
				        ? Load<typename KEY_READER::Key>(row_location + offset) == reader.Load(source_idx)
				        : probe_valid == build_valid;
			});
		}
	};

	//! Sets, per listed row, whether its keys equal those of the build row beside it
	void CompareRows(const sel_t *rows, data_ptr_t const *pointers, const idx_t count, bool *equal) const {
		std::fill_n(equal, count, true);
		for (idx_t key_idx = 0; key_idx < plan.equality_key_count; key_idx++) {
			CompareRowsDispatch dispatch {input, key_idx, plan.keys[key_idx].key_layout_offset, rows, pointers,
			                              count, equal};
			SljitDispatchHashJoinKeyReader(plan, input, key_idx, dispatch);
		}
	}

	bool Matches(const idx_t row_idx, const data_ptr_t row_location) const {
		const auto row = UnsafeNumericCast<sel_t>(row_idx);
		bool equal;
		CompareRows(&row, &row_location, 1, &equal);
		return equal;
	}

	const SljitNativeHashJoinProbePlan &plan;
	const SljitNativeRegularHashJoinProbeInput &input;
};

//===--------------------------------------------------------------------===//
// The rows' first matches
//===--------------------------------------------------------------------===//

//! The hash table's entry words
struct SljitHashJoinEntries {
	explicit SljitHashJoinEntries(const SljitNativeRegularHashJoinProbeInput &input)
	    : words(input.entries), bitmask(input.bitmask), bucket_shift(input.bucket_shift),
	      pointer_mask(input.pointer_mask) {
	}

	inline idx_t Bucket(const hash_t hash) const {
		return UnsafeNumericCast<idx_t>((hash >> bucket_shift) & bitmask);
	}

	inline data_ptr_t Pointer(const uint64_t entry) const {
		return cast_uint64_to_pointer(entry & pointer_mask);
	}

	inline bool SaltMatches(const uint64_t entry, const hash_t hash) const {
		return ((entry ^ hash) & ~pointer_mask) == 0;
	}

	const uint64_t *__restrict words;
	const uint64_t bitmask;
	const uint64_t bucket_shift;
	const uint64_t pointer_mask;
};

//! How many listed rows ahead a probe pass prefetches the memory a row will read: enough to cover a load from memory
//! while the rows between run, mispredicted steps along a bucket's probe sequence included
static constexpr idx_t SLJIT_HASH_JOIN_PROBE_PREFETCH_DISTANCE = 64;
//! A table below this size stays in the caches near the core, where a prefetch costs more than the load it speeds up
static constexpr idx_t SLJIT_HASH_JOIN_PREFETCH_BYTES = 1 << 20;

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

//! Follows one row's probe sequence to the build row its keys match, or to the empty entry that ends it
template <bool USE_SALT, class MATCHER>
static data_ptr_t SljitHashJoinWalkBucket(const SljitHashJoinEntries &entries, const MATCHER &matcher,
                                          const idx_t row_idx) {
	const auto hash = matcher.RowHash(row_idx);
	for (auto offset = entries.Bucket(hash);; offset = (offset + 1) & entries.bitmask) {
		const auto entry = entries.words[offset];
		if (!entry) {
			return nullptr;
		}
		if (USE_SALT && !entries.SaltMatches(entry, hash)) {
			continue;
		}
		const auto row_location = entries.Pointer(entry);
		if (matcher.Matches(row_idx, row_location)) {
			return row_location;
		}
	}
}

//! Keeps, of the first count rows listed, those whose keys match a build row, each with the first build row it
//! matches, in their order. The rows run in passes, each prefetching what a row further on reads: the rows' hashes,
//! then the bloom filter's verdicts and the entries the rows' buckets lead to, then the keys of the build rows those
//! point at. No pass branches on whether a row finds an entry, which varies at random: a row whose entry holds another
//! salt joins a list, and each round looks the list's rows up one entry further on. A build row whose key differs
//! though its salt matches sends its probe row along its bucket's sequence alone
template <bool USE_SALT, bool HAS_BLOOM, class MATCHER>
static idx_t SljitHashJoinKeepFirstMatches(const SljitNativeRegularHashJoinProbeInput &input, const MATCHER &matcher,
                                           const idx_t key_offset, sel_t *__restrict rows,
                                           data_ptr_t *__restrict pointers, idx_t count) {
	constexpr auto distance = SLJIT_HASH_JOIN_PROBE_PREFETCH_DISTANCE;
	constexpr bool COMPARES_COLUMNS = std::is_same<MATCHER, SljitHashJoinKeyColumnsMatcher>::value;
	const SljitHashJoinEntries entries(input);

	// a row's hash waits in its pointer slot until its entry replaces it
	matcher.HashRows(rows, count, pointers);
	if constexpr (HAS_BLOOM) {
		// the rows the filter passes move to the front, and those alone read the table
		const uint64_t *__restrict bits = input.bloom_filter_bits;
		const auto bits_mask = input.bloom_filter_bitmask;
		idx_t passed = 0;
		SljitHashJoinPrefetchingPass(
		    count, (bits_mask + 1) * sizeof(uint64_t),
		    [&](idx_t ahead_idx) {
			    __builtin_prefetch(bits +
			                       HashBloomFilterSector(cast_pointer_to_uint64(pointers[ahead_idx]), bits_mask));
		    },
		    [&](idx_t list_idx) {
			    const auto hash = cast_pointer_to_uint64(pointers[list_idx]);
			    const auto mask = HashBloomFilterMask(hash);
			    rows[passed] = rows[list_idx];
			    pointers[passed] = cast_uint64_to_pointer(hash);
			    passed += (bits[HashBloomFilterSector(hash, bits_mask)] & mask) == mask;
		    });
		input.bloom_filter_verdict->Record(count, count - passed);
		count = passed;
	}
	// An entry with the row's salt replaces the hash by its build row and an empty one by null; a row whose entry holds
	// another salt keeps the hash and is listed to try the next one
	sel_t next_rows[STANDARD_VECTOR_SIZE];
	auto look_up = [&](idx_t list_idx, hash_t hash, uint64_t entry) -> bool {
		const bool other_salt = USE_SALT && ((entry != 0) & !entries.SaltMatches(entry, hash));
		pointers[list_idx] = cast_uint64_to_pointer(other_salt ? hash : cast_pointer_to_uint64(entries.Pointer(entry)));
		return other_salt;
	};
	idx_t next_count = 0;
	SljitHashJoinPrefetchingPass(
	    count, (entries.bitmask + 1) * sizeof(uint64_t),
	    [&](idx_t ahead_idx) {
		    __builtin_prefetch(entries.words + entries.Bucket(cast_pointer_to_uint64(pointers[ahead_idx])));
	    },
	    [&](idx_t list_idx) {
		    const auto hash = cast_pointer_to_uint64(pointers[list_idx]);
		    next_rows[next_count] = UnsafeNumericCast<sel_t>(list_idx);
		    next_count += look_up(list_idx, hash, entries.words[entries.Bucket(hash)]);
	    });
	for (idx_t round = 1; next_count > 0; round++) {
		const auto round_count = next_count;
		next_count = 0;
		for (idx_t next_idx = 0; next_idx < round_count; next_idx++) {
			const auto list_idx = next_rows[next_idx];
			const auto hash = cast_pointer_to_uint64(pointers[list_idx]);
			next_rows[next_count] = list_idx;
			next_count += look_up(list_idx, hash, entries.words[(entries.Bucket(hash) + round) & entries.bitmask]);
		}
	}
	idx_t listed = 0;
	for (idx_t list_idx = 0; list_idx < count; list_idx++) {
		const auto row_location = pointers[list_idx];
		rows[listed] = rows[list_idx];
		pointers[listed] = row_location;
		listed += row_location != nullptr;
	}
	bool equal[STANDARD_VECTOR_SIZE];
	if constexpr (COMPARES_COLUMNS) {
		for (idx_t list_idx = 0; list_idx < listed; list_idx++) {
			__builtin_prefetch(pointers[list_idx] + key_offset);
		}
		matcher.CompareRows(rows, pointers, listed, equal);
	}
	idx_t matched = 0;
	for (idx_t list_idx = 0; list_idx < listed; list_idx++) {
		if (!COMPARES_COLUMNS && list_idx + distance < listed) {
			__builtin_prefetch(pointers[list_idx + distance] + key_offset);
		}
		auto row_location = pointers[list_idx];
		const auto row_idx = rows[list_idx];
		if (!(COMPARES_COLUMNS ? equal[list_idx] : matcher.Matches(row_idx, row_location))) {
			row_location = SljitHashJoinWalkBucket<USE_SALT>(entries, matcher, row_idx);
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

static PhysicalType SljitHashJoinKeySourceType(const SljitNativeRegularHashJoinProbeInput &input,
                                               const SljitNativeHashJoinProbeKeyPlan &key, idx_t key_idx) {
	if (key_idx == 0 && input.source_key0_int64_to_int32) {
		return PhysicalType::INT64;
	}
	switch (key.key_kind) {
	case SljitNativeHashJoinKeyKind::INT8:
	case SljitNativeHashJoinKeyKind::UINT8:
		return PhysicalType::UINT8;
	case SljitNativeHashJoinKeyKind::INT16:
	case SljitNativeHashJoinKeyKind::UINT16:
		return PhysicalType::UINT16;
	case SljitNativeHashJoinKeyKind::INT32:
	case SljitNativeHashJoinKeyKind::UINT32:
	case SljitNativeHashJoinKeyKind::FLOAT:
		return PhysicalType::UINT32;
	case SljitNativeHashJoinKeyKind::INT64:
	case SljitNativeHashJoinKeyKind::UINT64:
	case SljitNativeHashJoinKeyKind::DOUBLE:
		return PhysicalType::UINT64;
	case SljitNativeHashJoinKeyKind::INT128:
	case SljitNativeHashJoinKeyKind::UINT128:
		return PhysicalType::UINT128;
	case SljitNativeHashJoinKeyKind::STRING:
		return PhysicalType::VARCHAR;
	}
	throw InternalException("SLJIT hash join has an unknown key kind");
}

//! The runs of rows with equal equality keys from the input offset on. A run's rows match together, so only its first
//! row is looked up
struct SljitHashJoinKeyRuns {
	//! Finds the runs, where the first rows repeat their keys
	bool Find(const SljitNativeHashJoinProbePlan &plan, const SljitNativeRegularHashJoinProbeInput &input) {
		vector<SljitKeyRunColumn> columns;
		for (idx_t key_idx = 0; key_idx < plan.equality_key_count; key_idx++) {
			columns.emplace_back(SljitHashJoinKeySourceType(input, plan.keys[key_idx], key_idx),
			                     input.source_data[key_idx], input.source_sel ? input.source_sel[key_idx] : nullptr,
			                     input.source_validity ? input.source_validity[key_idx] : nullptr);
		}
		uint8_t row_starts[STANDARD_VECTOR_SIZE];
		if (!SljitKeysRepeatInRuns(columns, input.input_offset, input.count) ||
		    !SljitMarkKeyTupleRunStarts(columns, input.input_offset, input.count, row_starts)) {
			return false;
		}
		count = SljitListKeyRunStarts(row_starts, input.input_offset, input.count, starts);
		starts[count] = UnsafeNumericCast<sel_t>(input.count);
		return true;
	}

	//! Replaces the listed first rows of matching runs, in row order, by all rows of the runs
	idx_t Expand(sel_t *__restrict rows, data_ptr_t *__restrict pointers, const idx_t matched_runs) const {
		sel_t matched_starts[STANDARD_VECTOR_SIZE];
		data_ptr_t matched_pointers[STANDARD_VECTOR_SIZE];
		std::copy_n(rows, matched_runs, matched_starts);
		std::copy_n(pointers, matched_runs, matched_pointers);
		idx_t run_idx = 0;
		idx_t matched = 0;
		for (idx_t matched_idx = 0; matched_idx < matched_runs; matched_idx++) {
			const auto run_start = matched_starts[matched_idx];
			while (starts[run_idx] != run_start) {
				run_idx++;
			}
			const idx_t run_rows = starts[run_idx + 1] - run_start;
			const auto row_location = matched_pointers[matched_idx];
			for (idx_t offset = 0; offset < run_rows; offset++) {
				rows[matched + offset] = UnsafeNumericCast<sel_t>(run_start + offset);
				pointers[matched + offset] = row_location;
			}
			matched += run_rows;
		}
		return matched;
	}

	idx_t count = 0;
	sel_t starts[STANDARD_VECTOR_SIZE + 1];
};

//! Lists the probe rows from the input offset on whose equality keys match a build row, each with the first build row
//! it matches, in row order
template <bool USE_SALT, bool HAS_BLOOM, class MATCHER>
static idx_t SljitHashJoinListEntryMatches(const SljitNativeHashJoinProbePlan &plan,
                                           const SljitNativeRegularHashJoinProbeInput &input) {
	const MATCHER matcher(plan, input);
	const auto key_offset = plan.keys[0].key_layout_offset;
	SljitHashJoinKeyRuns runs;
	if (runs.Find(plan, input)) {
		std::copy_n(runs.starts, runs.count, input.probe_rows);
		const auto listed = SljitHashJoinDropNullRows(plan, input, input.probe_rows, runs.count);
		return runs.Expand(input.probe_rows, input.probe_pointers,
		                   SljitHashJoinKeepFirstMatches<USE_SALT, HAS_BLOOM>(
		                       input, matcher, key_offset, input.probe_rows, input.probe_pointers, listed));
	}
	const auto listed = SljitHashJoinListRows(plan, input, input.probe_rows, input.count - input.input_offset);
	return SljitHashJoinKeepFirstMatches<USE_SALT, HAS_BLOOM>(input, matcher, key_offset, input.probe_rows,
	                                                          input.probe_pointers, listed);
}

template <class MATCHER>
static idx_t SljitHashJoinListEntryMatches(const SljitNativeHashJoinProbePlan &plan,
                                           const SljitNativeRegularHashJoinProbeInput &input) {
	const bool has_bloom = input.bloom_filter_bits;
	if (SljitHashJoinProbeLayoutUsesSalt(input.layout_kind)) {
		return has_bloom ? SljitHashJoinListEntryMatches<true, true, MATCHER>(plan, input)
		                 : SljitHashJoinListEntryMatches<true, false, MATCHER>(plan, input);
	}
	return has_bloom ? SljitHashJoinListEntryMatches<false, true, MATCHER>(plan, input)
	                 : SljitHashJoinListEntryMatches<false, false, MATCHER>(plan, input);
}

//! What a direct table holds for a row's key. A row's key may be NULL only where it can match
template <class KEY_READER, bool BITMAP>
struct SljitHashJoinDirectoryLookup {
	explicit SljitHashJoinDirectoryLookup(const SljitNativeRegularHashJoinProbeInput &input)
	    : directory(input), reader(input), column(input, 0) {
	}

	template <bool SELECTED, bool NULLABLE>
	inline uint64_t Find(const idx_t row_idx) const {
		if (NULLABLE && !column.RowIsValid(row_idx)) {
			return directory.FindNull<BITMAP>();
		}
		const auto source_idx = SELECTED ? column.sel[row_idx] : UnsafeNumericCast<sel_t>(row_idx);
		return directory.Find<BITMAP>(reader.Load(source_idx));
	}

	const SljitHashJoinDirectory directory;
	const KEY_READER reader;
	const SljitHashJoinKeyColumn column;
};

//! Lists a direct table's matches: a key's position leads to its rows, so no key is compared. A bitmap finds no build
//! row, which its rows' null pointers say
template <bool BITMAP>
struct SljitHashJoinListDirectoryMatchesDispatch {
	const SljitNativeRegularHashJoinProbeInput &input;
	//! the probe rows listed so far; unset, they are the count rows from the input offset on
	const bool listed;
	const idx_t count;
	idx_t matched = 0;

	template <class KEY_READER>
	void Execute() {
		if (listed) {
			SljitHashJoinFirstKeyIsSelected(input) ? Execute<KEY_READER, true, true>()
			                                       : Execute<KEY_READER, false, true>();
		} else {
			SljitHashJoinFirstKeyIsSelected(input) ? Execute<KEY_READER, true, false>()
			                                       : Execute<KEY_READER, false, false>();
		}
	}

	template <class KEY_READER, bool SELECTED, bool LISTED>
	void Execute() {
		const SljitHashJoinDirectoryLookup<KEY_READER, BITMAP> lookup(input);
		sel_t *__restrict rows = input.probe_rows;
		data_ptr_t *__restrict pointers = input.probe_pointers;
		const auto begin = input.input_offset;
		idx_t match_count = 0;
		for (idx_t list_idx = 0; list_idx < count; list_idx++) {
			const auto row_idx = LISTED ? idx_t(rows[list_idx]) : begin + list_idx;
			const auto found = lookup.template Find<SELECTED, LISTED>(row_idx);
			rows[match_count] = UnsafeNumericCast<sel_t>(row_idx);
			pointers[match_count] = BITMAP ? nullptr : cast_uint64_to_pointer(found);
			match_count += found != 0;
		}
		matched = match_count;
	}
};

static idx_t SljitHashJoinListDirectoryMatches(const SljitNativeHashJoinProbePlan &plan,
                                               const SljitNativeRegularHashJoinProbeInput &input) {
	auto count = input.count - input.input_offset;
	const bool listed = input.source_validity;
	if (listed) {
		count = SljitHashJoinListRows(plan, input, input.probe_rows, count);
	}
	auto list_matches = [&](auto dispatch) {
		SljitDispatchHashJoinDirectoryKeyReader(plan, input, dispatch);
		return dispatch.matched;
	};
	if (input.lookup == ExecutionHashJoinLookup::BITMAP) {
		return list_matches(SljitHashJoinListDirectoryMatchesDispatch<true> {input, listed, count});
	}
	return list_matches(SljitHashJoinListDirectoryMatchesDispatch<false> {input, listed, count});
}

//! The keys' shape decides the matcher: one key or a pair of integers read at one place has its own
enum class SljitHashJoinMatcherKind : uint8_t { DIRECTORY, SINGLE_KEY, INTEGER_PAIR, KEY_COLUMNS };

static bool SljitHashJoinKeyIsWide(const SljitNativeHashJoinProbeKeyPlan &key) {
	return key.key_kind == SljitNativeHashJoinKeyKind::INT64 || key.key_kind == SljitNativeHashJoinKeyKind::UINT64;
}

static bool SljitHashJoinKeyIsPairInteger(const SljitNativeHashJoinProbeKeyPlan &key) {
	switch (key.key_kind) {
	case SljitNativeHashJoinKeyKind::INT32:
	case SljitNativeHashJoinKeyKind::UINT32:
	case SljitNativeHashJoinKeyKind::INT64:
	case SljitNativeHashJoinKeyKind::UINT64:
		return true;
	default:
		return false;
	}
}

static SljitHashJoinMatcherKind SljitHashJoinSelectMatcher(const SljitNativeHashJoinProbePlan &plan,
                                                           const SljitNativeRegularHashJoinProbeInput &input) {
	if (input.lookup != ExecutionHashJoinLookup::HASH) {
		return SljitHashJoinMatcherKind::DIRECTORY;
	}
	if (input.rhs_keys_have_validity) {
		return SljitHashJoinMatcherKind::KEY_COLUMNS;
	}
	if (plan.equality_key_count == 1) {
		return SljitHashJoinMatcherKind::SINGLE_KEY;
	}
	if (plan.equality_key_count == 2 && !input.source_key0_int64_to_int32 &&
	    SljitHashJoinKeyIsPairInteger(plan.keys[0]) && SljitHashJoinKeyIsPairInteger(plan.keys[1]) &&
	    (!input.source_sel || input.source_sel[0] == input.source_sel[1])) {
		return SljitHashJoinMatcherKind::INTEGER_PAIR;
	}
	return SljitHashJoinMatcherKind::KEY_COLUMNS;
}

struct SljitHashJoinListSingleKeyMatchesDispatch {
	const SljitNativeHashJoinProbePlan &plan;
	const SljitNativeRegularHashJoinProbeInput &input;
	idx_t matched = 0;

	template <class KEY_READER>
	void Execute() {
		matched = SljitHashJoinFirstKeyIsSelected(input)
		              ? SljitHashJoinListEntryMatches<SljitHashJoinSingleKeyMatcher<KEY_READER, true>>(plan, input)
		              : SljitHashJoinListEntryMatches<SljitHashJoinSingleKeyMatcher<KEY_READER, false>>(plan, input);
	}
};

template <class T0, class T1>
static idx_t SljitHashJoinListIntegerPairMatches(const SljitNativeHashJoinProbePlan &plan,
                                                 const SljitNativeRegularHashJoinProbeInput &input) {
	return SljitHashJoinFirstKeyIsSelected(input)
	           ? SljitHashJoinListEntryMatches<SljitHashJoinIntegerPairMatcher<T0, T1, true>>(plan, input)
	           : SljitHashJoinListEntryMatches<SljitHashJoinIntegerPairMatcher<T0, T1, false>>(plan, input);
}

//! Lists the rows from the input offset on whose equality keys match, each with its first build row
static idx_t SljitHashJoinListFirstMatches(const SljitNativeHashJoinProbePlan &plan,
                                           const SljitNativeRegularHashJoinProbeInput &input,
                                           SljitHashJoinMatcherKind matcher) {
	if (!input.probe_rows || !input.probe_pointers || input.count - input.input_offset > STANDARD_VECTOR_SIZE ||
	    (input.bloom_filter_bits && !input.bloom_filter_verdict)) {
		throw InternalException("SLJIT hash join probe input exceeds its probe lists");
	}
	switch (matcher) {
	case SljitHashJoinMatcherKind::DIRECTORY:
		return SljitHashJoinListDirectoryMatches(plan, input);
	case SljitHashJoinMatcherKind::SINGLE_KEY: {
		SljitHashJoinListSingleKeyMatchesDispatch dispatch {plan, input};
		SljitDispatchHashJoinKeyReader(plan, input, 0, dispatch);
		return dispatch.matched;
	}
	case SljitHashJoinMatcherKind::INTEGER_PAIR: {
		const bool wide0 = SljitHashJoinKeyIsWide(plan.keys[0]);
		const bool wide1 = SljitHashJoinKeyIsWide(plan.keys[1]);
		if (wide0) {
			return wide1 ? SljitHashJoinListIntegerPairMatches<uint64_t, uint64_t>(plan, input)
			             : SljitHashJoinListIntegerPairMatches<uint64_t, uint32_t>(plan, input);
		}
		return wide1 ? SljitHashJoinListIntegerPairMatches<uint32_t, uint64_t>(plan, input)
		             : SljitHashJoinListIntegerPairMatches<uint32_t, uint32_t>(plan, input);
	}
	case SljitHashJoinMatcherKind::KEY_COLUMNS:
		return SljitHashJoinListEntryMatches<SljitHashJoinKeyColumnsMatcher>(plan, input);
	}
	throw InternalException("Unknown SLJIT hash join matcher");
}

//===--------------------------------------------------------------------===//
// Joins that emit matches
//===--------------------------------------------------------------------===//

//! The conditions of a join beyond its equality keys, tested on count rows and the build row beside each: a NULL on
//! either side fails its condition
struct SljitHashJoinConditionDispatch {
	const SljitNativeHashJoinProbePlan &plan;
	const SljitNativeRegularHashJoinProbeInput &input;
	const idx_t key_idx;
	const sel_t *__restrict rows;
	data_ptr_t const *__restrict pointers;
	const idx_t count;
	bool *__restrict passes;

	template <class T>
	void Execute() {
		switch (plan.keys[key_idx].comparison_type) {
		case ExecutionRegionComparisonType::NOT_EQUAL:
			return Compare<T, NotEquals>();
		case ExecutionRegionComparisonType::LESS_THAN:
			return Compare<T, LessThan>();
		case ExecutionRegionComparisonType::GREATER_THAN:
			return Compare<T, GreaterThan>();
		case ExecutionRegionComparisonType::LESS_THAN_OR_EQUAL:
			return Compare<T, LessThanEquals>();
		case ExecutionRegionComparisonType::GREATER_THAN_OR_EQUAL:
			return Compare<T, GreaterThanEquals>();
		default:
			throw InternalException("Unknown SLJIT hash join condition");
		}
	}

	template <class T, class OP>
	void Compare() {
		const auto data = reinterpret_cast<const T *>(input.source_data[key_idx]);
		const SljitHashJoinKeyColumn column(input, key_idx);
		const auto key_offset = plan.keys[key_idx].key_layout_offset;
		for (idx_t list_idx = 0; list_idx < count; list_idx++) {
			const auto row_location = pointers[list_idx];
			const bool build_valid =
			    !input.rhs_keys_have_validity || SljitHashJoinBuildKeyIsValid(row_location, key_idx);
			passes[list_idx] &=
			    column.RowIsValid(rows[list_idx]) & build_valid &
			    OP::Operation(data[column.SourceIndex(rows[list_idx])], Load<T>(row_location + key_offset));
		}
	}
};

//! Where a build row's chain goes on
enum class SljitHashJoinChainLink : uint8_t { NONE, POINTER, DICTIONARY };

static SljitHashJoinChainLink SljitHashJoinLayoutChainLink(const SljitNativeRegularHashJoinProbeInput &input) {
	if (!SljitHashJoinProbeLayoutChainsLongerThanOne(input.layout_kind)) {
		return SljitHashJoinChainLink::NONE;
	}
	if (!SljitHashJoinProbeLayoutUsesDictionaryEmission(input.layout_kind)) {
		return SljitHashJoinChainLink::POINTER;
	}
	if (!input.aux_next_ptrs) {
		throw InternalException("SLJIT hash join probe requires the dictionary table's chain pointers");
	}
	return SljitHashJoinChainLink::DICTIONARY;
}

template <SljitHashJoinChainLink LINK>
static inline data_ptr_t SljitHashJoinNextBuildRow(const SljitNativeRegularHashJoinProbeInput &input,
                                                   const data_ptr_t row_location) {
	switch (LINK) {
	case SljitHashJoinChainLink::NONE:
		return nullptr;
	case SljitHashJoinChainLink::POINTER:
		return cast_uint64_to_pointer(Load<uint64_t>(row_location + input.pointer_offset));
	case SljitHashJoinChainLink::DICTIONARY:
		return input.aux_next_ptrs[Load<uint32_t>(row_location + input.pointer_offset)];
	}
}

//! A row is matched by whichever of the threads' probes finds it: each only ever stores a 1
static inline void SljitHashJoinMarkBuildRow(const SljitNativeHashJoinProbePlan &plan, const data_ptr_t row_location) {
	row_location[plan.found_match_offset] = 1;
}

//! Emits the listed rows' build rows, pass by pass along their chains. CONDITIONS: a match also passes the join's
//! conditions. ONE_MATCH: a row's first match is its last
template <SljitHashJoinChainLink LINK, bool CONDITIONS, bool ONE_MATCH, bool MARK_BUILD_MATCH>
static void SljitHashJoinEmitMatches(const SljitNativeHashJoinProbePlan &plan,
                                     SljitNativeRegularHashJoinProbeInput &input) {
	sel_t *__restrict rows = input.probe_rows;
	data_ptr_t *__restrict pointers = input.probe_pointers;
	data_ptr_t *__restrict row_pointers = input.row_pointers;
	sel_t *__restrict match_sel = input.match_sel;
	bool passes[STANDARD_VECTOR_SIZE];
	auto &walk = input.chain_walk;
	auto emitted = input.selected_count;
	while (walk.count != 0 && emitted < input.output_capacity) {
		const auto begin = walk.position;
		const auto end = MinValue<idx_t>(walk.count, begin + (input.output_capacity - emitted));
		if constexpr (CONDITIONS) {
			std::fill_n(passes, end - begin, true);
			for (idx_t key_idx = plan.equality_key_count; key_idx < plan.keys.size(); key_idx++) {
				SljitHashJoinConditionDispatch dispatch {plan,        input, key_idx, rows + begin, pointers + begin,
				                                         end - begin, passes};
				SljitDispatchHashJoinKeyKind(plan.keys[key_idx].key_kind, dispatch);
			}
		}
		auto kept = walk.kept;
		for (idx_t list_idx = begin; list_idx < end; list_idx++) {
			const auto row_idx = rows[list_idx];
			const auto row_location = pointers[list_idx];
			const bool pass = !CONDITIONS || passes[list_idx - begin];
			if (MARK_BUILD_MATCH && pass) {
				SljitHashJoinMarkBuildRow(plan, row_location);
			}
			row_pointers[emitted] = row_location;
			match_sel[emitted] = row_idx;
			emitted += pass;
			if constexpr (LINK != SljitHashJoinChainLink::NONE) {
				const auto next_row_location = SljitHashJoinNextBuildRow<LINK>(input, row_location);
				rows[kept] = row_idx;
				pointers[kept] = next_row_location;
				kept += (next_row_location != nullptr) & !(ONE_MATCH && pass);
			}
		}
		if (end == walk.count) {
			walk = {kept, 0, 0};
		} else {
			walk.position = end;
			walk.kept = kept;
		}
	}
	input.selected_count = emitted;
	input.finished = walk.count == 0;
}

template <SljitHashJoinChainLink LINK, bool CONDITIONS, bool ONE_MATCH>
static void SljitHashJoinEmitMatches(const SljitNativeHashJoinProbePlan &plan,
                                     SljitNativeRegularHashJoinProbeInput &input) {
	if (plan.mark_build_match) {
		SljitHashJoinEmitMatches<LINK, CONDITIONS, ONE_MATCH, true>(plan, input);
	} else {
		SljitHashJoinEmitMatches<LINK, CONDITIONS, ONE_MATCH, false>(plan, input);
	}
}

template <SljitHashJoinChainLink LINK>
static void SljitHashJoinEmitConditionalMatches(const SljitNativeHashJoinProbePlan &plan,
                                                SljitNativeRegularHashJoinProbeInput &input, bool one_match) {
	if (one_match) {
		SljitHashJoinEmitMatches<LINK, true, true>(plan, input);
	} else {
		SljitHashJoinEmitMatches<LINK, true, false>(plan, input);
	}
}

static void SljitHashJoinEmitMatches(const SljitNativeHashJoinProbePlan &plan,
                                     SljitNativeRegularHashJoinProbeInput &input) {
	const bool one_match =
	    plan.output_mode == ExecutionHashJoinProbeOutputMode::MATCHED_PROBE_ONLY && !plan.ResidualDecidesProbeRows();
	const bool conditions = plan.keys.size() > plan.equality_key_count;
	auto link = SljitHashJoinLayoutChainLink(input);
	if (one_match && !conditions) {
		// the first build row decides the probe row
		link = SljitHashJoinChainLink::NONE;
	}
	switch (link) {
	case SljitHashJoinChainLink::NONE:
		return conditions ? SljitHashJoinEmitConditionalMatches<SljitHashJoinChainLink::NONE>(plan, input, one_match)
		                  : SljitHashJoinEmitMatches<SljitHashJoinChainLink::NONE, false, false>(plan, input);
	case SljitHashJoinChainLink::POINTER:
		return conditions ? SljitHashJoinEmitConditionalMatches<SljitHashJoinChainLink::POINTER>(plan, input, one_match)
		                  : SljitHashJoinEmitMatches<SljitHashJoinChainLink::POINTER, false, false>(plan, input);
	case SljitHashJoinChainLink::DICTIONARY:
		return conditions
		           ? SljitHashJoinEmitConditionalMatches<SljitHashJoinChainLink::DICTIONARY>(plan, input, one_match)
		           : SljitHashJoinEmitMatches<SljitHashJoinChainLink::DICTIONARY, false, false>(plan, input);
	}
}

//===--------------------------------------------------------------------===//
// Joins that decide each probe row by whether it has a match
//===--------------------------------------------------------------------===//

//! What a probe makes of its rows' outcomes: the selection of the rows that matched (MATCHES) or of those that did not
//! (NON_MATCHES), or every row's mark, 1 or 0, at the row's place in the selection's storage (NONE: the join's mark is
//! a column)
template <SljitHashJoinMarkSelectionMode MODE>
struct SljitHashJoinOutcomeWriter {
	explicit SljitHashJoinOutcomeWriter(SljitNativeRegularHashJoinProbeInput &input)
	    : match_sel(input.match_sel), selected_count(input.selected_count) {
	}

	//! Emits a row, without a branch on whether the probe matched it
	inline void Write(const idx_t row_idx, const bool matched) {
		if constexpr (MODE == SljitHashJoinMarkSelectionMode::NONE) {
			match_sel[row_idx] = matched;
			selected_count++;
		} else {
			match_sel[selected_count] = UnsafeNumericCast<sel_t>(row_idx);
			selected_count += matched == (MODE == SljitHashJoinMarkSelectionMode::MATCHES);
		}
	}

	sel_t *__restrict match_sel;
	idx_t selected_count;
};

//! Decides rows by a direct table, whose lookups cost no more than a list of the matches would
template <SljitHashJoinMarkSelectionMode MODE, bool BITMAP>
struct SljitHashJoinDirectoryOutcomesDispatch {
	SljitNativeRegularHashJoinProbeInput &input;

	template <class KEY_READER>
	void Execute() {
		SljitHashJoinFirstKeyIsSelected(input) ? Execute<KEY_READER, true>() : Execute<KEY_READER, false>();
	}

	template <class KEY_READER, bool SELECTED>
	void Execute() {
		const SljitHashJoinDirectoryLookup<KEY_READER, BITMAP> lookup(input);
		SljitHashJoinOutcomeWriter<MODE> writer(input);
		for (idx_t row_idx = input.input_offset; row_idx < input.count; row_idx++) {
			writer.Write(row_idx, lookup.template Find<SELECTED, false>(row_idx) != 0);
		}
		input.selected_count = writer.selected_count;
	}
};

template <SljitHashJoinMarkSelectionMode MODE>
static void SljitHashJoinDecideRows(const SljitNativeHashJoinProbePlan &plan,
                                    SljitNativeRegularHashJoinProbeInput &input, SljitHashJoinMatcherKind matcher) {
	if (matcher == SljitHashJoinMatcherKind::DIRECTORY && !input.source_validity) {
		if (input.lookup == ExecutionHashJoinLookup::BITMAP) {
			SljitHashJoinDirectoryOutcomesDispatch<MODE, true> dispatch {input};
			SljitDispatchHashJoinDirectoryKeyReader(plan, input, dispatch);
		} else {
			SljitHashJoinDirectoryOutcomesDispatch<MODE, false> dispatch {input};
			SljitDispatchHashJoinDirectoryKeyReader(plan, input, dispatch);
		}
		return;
	}
	const auto matched = SljitHashJoinListFirstMatches(plan, input, matcher);
	const sel_t *__restrict rows = input.probe_rows;
	// which rows match is as random as the keys: their outcomes are laid out, then emitted without a branch
	const auto begin = input.input_offset;
	const auto count = input.count - begin;
	bool outcomes[STANDARD_VECTOR_SIZE];
	std::fill_n(outcomes, count, false);
	for (idx_t match_idx = 0; match_idx < matched; match_idx++) {
		outcomes[rows[match_idx] - begin] = true;
	}
	if (MODE == SljitHashJoinMarkSelectionMode::NON_MATCHES &&
	    plan.output_mode == ExecutionHashJoinProbeOutputMode::MARK_PROBE) {
		// a NULL key makes the mark NULL, so the row is no non-match either; an ANTI join emits it
		for (idx_t key_idx = 0; key_idx < plan.equality_key_count; key_idx++) {
			const SljitHashJoinKeyColumn column(input, key_idx);
			for (idx_t idx = 0; column.validity && !plan.keys[key_idx].null_equal && idx < count; idx++) {
				outcomes[idx] |= !column.RowIsValid(begin + idx);
			}
		}
	}
	if constexpr (MODE == SljitHashJoinMarkSelectionMode::NONE) {
		std::copy_n(outcomes, count, input.match_sel + begin);
		input.selected_count += count;
	} else {
		constexpr bool SELECTS_MATCHES = MODE == SljitHashJoinMarkSelectionMode::MATCHES;
		const array_ptr<sel_t> selected(input.match_sel + input.selected_count, count);
		const auto true_count = SELECTS_MATCHES
		                            ? SelectionVector::SelectFromBoolean(outcomes, nullptr, count, selected, {}, begin)
		                            : SelectionVector::SelectFromBoolean(outcomes, nullptr, count, {}, selected, begin);
		input.selected_count += SELECTS_MATCHES ? true_count : count - true_count;
	}
}

//===--------------------------------------------------------------------===//
// Joins that emit no probe row, and mark the build rows with a match
//===--------------------------------------------------------------------===//

template <SljitHashJoinChainLink LINK>
static void SljitHashJoinMarkChains(const SljitNativeHashJoinProbePlan &plan,
                                    const SljitNativeRegularHashJoinProbeInput &input, const idx_t matched) {
	for (idx_t match_idx = 0; match_idx < matched; match_idx++) {
		auto row_location = input.probe_pointers[match_idx];
		// whoever marks a chain's first row marks the rest of it
		if (row_location[plan.found_match_offset]) {
			continue;
		}
		for (; row_location; row_location = SljitHashJoinNextBuildRow<LINK>(input, row_location)) {
			SljitHashJoinMarkBuildRow(plan, row_location);
		}
	}
}

//! Marks the matched rows' positions in a bitmap, which finds no build row. Threads share the words, so setting a bit
//! is atomic; a bit already set is left alone
struct SljitHashJoinMarkPositionsDispatch {
	const SljitNativeRegularHashJoinProbeInput &input;
	const idx_t matched;

	template <class KEY_READER>
	void Execute() {
		const KEY_READER reader(input);
		const SljitHashJoinKeyColumn column(input, 0);
		for (idx_t match_idx = 0; match_idx < matched; match_idx++) {
			const auto row_idx = input.probe_rows[match_idx];
			const uint64_t position =
			    column.RowIsValid(row_idx)
			        ? WidenIntegralBits(reader.Load(column.SourceIndex(row_idx))) - input.directory_min
			        : input.directory_size;
			auto &word = input.directory_matches[position / 64];
			const auto bit = uint64_t(1) << (position % 64);
			if (!(word.load(std::memory_order_relaxed) & bit)) {
				word.fetch_or(bit, std::memory_order_relaxed);
			}
		}
	}
};

static void SljitHashJoinMarkBuildMatches(const SljitNativeHashJoinProbePlan &plan,
                                          const SljitNativeRegularHashJoinProbeInput &input,
                                          SljitHashJoinMatcherKind matcher) {
	const auto matched = SljitHashJoinListFirstMatches(plan, input, matcher);
	if (input.lookup == ExecutionHashJoinLookup::BITMAP) {
		SljitHashJoinMarkPositionsDispatch dispatch {input, matched};
		SljitDispatchHashJoinDirectoryKeyReader(plan, input, dispatch);
		return;
	}
	switch (SljitHashJoinLayoutChainLink(input)) {
	case SljitHashJoinChainLink::NONE:
		return SljitHashJoinMarkChains<SljitHashJoinChainLink::NONE>(plan, input, matched);
	case SljitHashJoinChainLink::POINTER:
		return SljitHashJoinMarkChains<SljitHashJoinChainLink::POINTER>(plan, input, matched);
	case SljitHashJoinChainLink::DICTIONARY:
		return SljitHashJoinMarkChains<SljitHashJoinChainLink::DICTIONARY>(plan, input, matched);
	}
}

//===--------------------------------------------------------------------===//
// The probe
//===--------------------------------------------------------------------===//

static const char *SljitHashJoinMatcherStage(SljitHashJoinMatcherKind matcher) {
	switch (matcher) {
	case SljitHashJoinMatcherKind::DIRECTORY:
		return "regular_probe.directory";
	case SljitHashJoinMatcherKind::SINGLE_KEY:
		return "regular_probe.single_key";
	case SljitHashJoinMatcherKind::INTEGER_PAIR:
		return "regular_probe.integer_pair";
	case SljitHashJoinMatcherKind::KEY_COLUMNS:
		return "regular_probe.key_columns";
	}
	throw InternalException("Unknown SLJIT hash join matcher");
}

const char *SljitExecuteHashJoinProbePasses(const SljitNativeHashJoinProbePlan &plan,
                                            SljitNativeRegularHashJoinProbeInput &input,
                                            SljitHashJoinMarkSelectionMode mark_selection_mode) {
	const auto matcher = SljitHashJoinSelectMatcher(plan, input);
	switch (plan.output_mode) {
	case ExecutionHashJoinProbeOutputMode::MATCHED_PROBE_AND_BUILD:
	case ExecutionHashJoinProbeOutputMode::LEFT_PROBE_AND_BUILD:
	case ExecutionHashJoinProbeOutputMode::MATCHED_PROBE_ONLY:
		if (input.input_offset != input.count) {
			input.chain_walk = {SljitHashJoinListFirstMatches(plan, input, matcher), 0, 0};
			input.input_offset = input.count;
		}
		SljitHashJoinEmitMatches(plan, input);
		break;
	case ExecutionHashJoinProbeOutputMode::UNMATCHED_PROBE_ONLY:
	case ExecutionHashJoinProbeOutputMode::MARK_PROBE:
		if (input.count > input.output_capacity) {
			throw InternalException("SLJIT hash join mark probe input exceeds its output capacity");
		}
		switch (mark_selection_mode) {
		case SljitHashJoinMarkSelectionMode::NONE:
			SljitHashJoinDecideRows<SljitHashJoinMarkSelectionMode::NONE>(plan, input, matcher);
			break;
		case SljitHashJoinMarkSelectionMode::MATCHES:
			SljitHashJoinDecideRows<SljitHashJoinMarkSelectionMode::MATCHES>(plan, input, matcher);
			break;
		case SljitHashJoinMarkSelectionMode::NON_MATCHES:
			SljitHashJoinDecideRows<SljitHashJoinMarkSelectionMode::NON_MATCHES>(plan, input, matcher);
			break;
		}
		input.input_offset = input.count;
		input.finished = true;
		break;
	case ExecutionHashJoinProbeOutputMode::MARK_BUILD_ONLY:
		SljitHashJoinMarkBuildMatches(plan, input, matcher);
		input.input_offset = input.count;
		input.finished = true;
		break;
	default:
		throw InternalException("SLJIT hash join probe has no output mode");
	}
	return SljitHashJoinMatcherStage(matcher);
}

bool SljitTryListHashJoinMatches(const SljitNativeHashJoinProbePlan &plan,
                                 SljitNativeRegularHashJoinProbeInput &input) {
	if (plan.output_mode != ExecutionHashJoinProbeOutputMode::MATCHED_PROBE_AND_BUILD || plan.residual_predicate ||
	    plan.mark_build_match || plan.keys.size() != plan.equality_key_count ||
	    input.lookup == ExecutionHashJoinLookup::BITMAP ||
	    SljitHashJoinProbeLayoutChainsLongerThanOne(input.layout_kind)) {
		return false;
	}
	input.selected_count = SljitHashJoinListFirstMatches(plan, input, SljitHashJoinSelectMatcher(plan, input));
	input.input_offset = input.count;
	input.finished = true;
	return true;
}

} // namespace duckdb
