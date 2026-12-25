//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_hash_join_all_valid_mark_selection_probe_executor_runtime.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_hash_join_all_valid_probe_base_runtime.hpp"
#include "sljit_hash_join_all_valid_probe_consumer_runtime.hpp"

#include <chrono>

namespace duckdb {

template <bool SELECTED, bool USE_SALT, bool HAS_BLOOM, class MATCHER, class CONSUMER>
static void ExecuteAllValidHashJoinChainMarkSelectionExistenceProbe(SljitNativeRegularHashJoinProbeInput &input,
                                                                    MATCHER matcher, CONSUMER &consumer) {
	const auto rows = input.probe_rows;
	const auto pointers = input.probe_pointers;
	const auto matched = SljitHashJoinListFirstMatches<SELECTED, USE_SALT, HAS_BLOOM>(input, matcher, rows, pointers);
	idx_t list_idx = 0;
	for (idx_t row_idx = input.input_offset; row_idx < input.count; row_idx++) {
		if (list_idx < matched && rows[list_idx] == row_idx) {
			consumer.EmitMatch(row_idx, pointers[list_idx++]);
		} else {
			consumer.EmitNoMatch(row_idx);
		}
	}
	consumer.Finish();
}

template <bool SELECTED, class MATCHER, class CONSUMER>
static void ExecuteAllValidHashJoinChainMarkSelectionExistenceProbeForInput(SljitNativeRegularHashJoinProbeInput &input,
                                                                            MATCHER matcher, CONSUMER &consumer) {
	if (SljitHashJoinProbeLayoutUsesSalt(input.layout_kind)) {
		if (input.bloom_filter_bits) {
			ExecuteAllValidHashJoinChainMarkSelectionExistenceProbe<SELECTED, true, true>(input, matcher, consumer);
		} else {
			ExecuteAllValidHashJoinChainMarkSelectionExistenceProbe<SELECTED, true, false>(input, matcher, consumer);
		}
	} else {
		if (input.bloom_filter_bits) {
			ExecuteAllValidHashJoinChainMarkSelectionExistenceProbe<SELECTED, false, true>(input, matcher, consumer);
		} else {
			ExecuteAllValidHashJoinChainMarkSelectionExistenceProbe<SELECTED, false, false>(input, matcher, consumer);
		}
	}
}

//! The probe of a table whose keys are unique (no chains) over a range of rows decides them in rounds over the rows
//! still undecided, with no branch on any row's outcome: a row whose slot is empty has no match; one whose slot holds
//! its salt compares its key with the slot's row; any other row, or one whose key differs, steps to the next slot for
//! the next round. The rows' outcomes then emit them without a branch either
template <bool SELECTED, bool USE_SALT, bool HAS_BLOOM, class MATCHER, class CONSUMER>
static void SljitHashJoinNoChainMarkProbeRounds(SljitNativeRegularHashJoinProbeInput &input, MATCHER &matcher,
                                                CONSUMER &consumer, idx_t begin, idx_t end) {
	const uint64_t *__restrict entries = input.entries;
	const sel_t *__restrict key_sel = SELECTED ? input.source_sel[0] : nullptr;
	const auto bitmask = input.bitmask;
	const auto bucket_shift = input.bucket_shift;
	const SljitHashJoinEntryDecoder entry_decoder(input);
	const auto count = end - begin;
	auto source_index = [&](idx_t list_idx) {
		const auto row_idx = begin + list_idx;
		return SELECTED ? key_sel[row_idx] : UnsafeNumericCast<sel_t>(row_idx);
	};

	sel_t undecided_rows[2][STANDARD_VECTOR_SIZE];
	// the rows the next round visits: visit_slot appends them
	sel_t *undecided = undecided_rows[0];
	bool matched[STANDARD_VECTOR_SIZE];
	memset(matched, 0, count * sizeof(bool));
	sel_t *__restrict candidates = input.probe_rows;
	data_ptr_t *__restrict candidate_rows = input.probe_pointers;
	// a row's slot holds its candidate build row, or sends it to the next slot (the next round), or proves no match
	idx_t candidate_count = 0;
	idx_t undecided_count = 0;
	auto visit_slot = [&](idx_t list_idx, hash_t hash, uint64_t entry) {
		const bool occupied = entry != 0;
		const bool salt_matches = !USE_SALT || entry_decoder.SaltMatches(entry, entry_decoder.Salt(hash));
		candidates[candidate_count] = UnsafeNumericCast<sel_t>(list_idx);
		candidate_rows[candidate_count] = entry_decoder.Pointer(entry);
		candidate_count += occupied & salt_matches;
		undecided[undecided_count] = UnsafeNumericCast<sel_t>(list_idx);
		undecided_count += occupied & !salt_matches;
	};
	auto visit_first_slot = [&](idx_t list_idx) {
		const auto hash = matcher.SourceHash(source_index(list_idx));
		visit_slot(list_idx, hash, entries[UnsafeNumericCast<idx_t>((hash >> bucket_shift) & bitmask)]);
	};
	if constexpr (HAS_BLOOM) {
		// a row the bloom filter rejects has no match: the rows it passes are listed, and those alone read a slot
		sel_t *__restrict passed = undecided_rows[1];
		idx_t passed_count = 0;
		for (idx_t list_idx = 0; list_idx < count; list_idx++) {
			passed[passed_count] = UnsafeNumericCast<sel_t>(list_idx);
			passed_count +=
			    SljitBloomFilterMayContainTemplated<true>(input, matcher.SourceHash(source_index(list_idx)));
		}
		for (idx_t idx = 0; idx < passed_count; idx++) {
			visit_first_slot(passed[idx]);
		}
	} else {
		for (idx_t list_idx = 0; list_idx < count; list_idx++) {
			visit_first_slot(list_idx);
		}
	}
	// every row a round leaves undecided steps one slot on: a row of round r looks r slots past its hash's
	for (idx_t round = 1; candidate_count != 0 || undecided_count != 0; round++) {
		auto *rows = undecided;
		undecided = rows == undecided_rows[0] ? undecided_rows[1] : undecided_rows[0];
		auto pending_count = undecided_count;
		undecided_count = 0;
		// a candidate whose key differs steps on, behind the rows its round already sent on
		for (idx_t idx = 0; idx < candidate_count; idx++) {
			const auto list_idx = candidates[idx];
			const bool key_matches = matcher.Matches(matcher.Load(source_index(list_idx)), candidate_rows[idx]);
			matched[list_idx] = key_matches;
			if (key_matches) {
				consumer.MarkBuildMatch(candidate_rows[idx]);
			}
			rows[pending_count] = list_idx;
			pending_count += !key_matches;
		}
		candidate_count = 0;
		for (idx_t idx = 0; idx < pending_count; idx++) {
			const auto list_idx = rows[idx];
			const auto hash = matcher.SourceHash(source_index(list_idx));
			const auto slot = UnsafeNumericCast<idx_t>(((hash >> bucket_shift) + round) & bitmask);
			visit_slot(list_idx, hash, entries[slot]);
		}
	}
	for (idx_t list_idx = 0; list_idx < count; list_idx++) {
		consumer.EmitOutcome(begin + list_idx, matched[list_idx]);
	}
}

//! The probe of a table whose keys are unique over a range of rows, a row at a time: each row branches on its slot
template <bool SELECTED, bool USE_SALT, bool HAS_BLOOM, class MATCHER, class CONSUMER>
static void SljitHashJoinNoChainMarkProbeRows(SljitNativeRegularHashJoinProbeInput &input, MATCHER &matcher,
                                              CONSUMER &consumer, idx_t begin, idx_t end) {
	using Row = typename MATCHER::Row;
	const uint64_t *__restrict entries = input.entries;
	const sel_t *__restrict key_sel = SELECTED ? input.source_sel[0] : nullptr;
	const auto bitmask = input.bitmask;
	const auto bucket_shift = input.bucket_shift;
	const SljitHashJoinEntryDecoder entry_decoder(input);
	for (idx_t row_idx = begin; row_idx < end; row_idx++) {
		const auto source_idx = SELECTED ? key_sel[row_idx] : UnsafeNumericCast<sel_t>(row_idx);
		const Row key_row = matcher.Load(source_idx);
		const auto hash = matcher.SourceHash(source_idx);
		auto ht_offset = UnsafeNumericCast<idx_t>((hash >> bucket_shift) & bitmask);
		bool matched = false;
		if (SljitBloomFilterMayContainTemplated<HAS_BLOOM>(input, hash)) {
			hash_t salt = 0;
			if constexpr (USE_SALT) {
				salt = entry_decoder.Salt(hash);
			}
			while (true) {
				const auto entry_value = entries[ht_offset];
				if (!entry_value) {
					break;
				}
				if constexpr (USE_SALT) {
					if (!entry_decoder.SaltMatches(entry_value, salt)) {
						ht_offset = UnsafeNumericCast<idx_t>((ht_offset + 1) & bitmask);
						continue;
					}
				}
				auto row_location = entry_decoder.Pointer(entry_value);
				if (matcher.Matches(key_row, row_location)) {
					consumer.EmitMatch(row_idx, row_location);
					matched = true;
					break;
				}
				ht_offset = UnsafeNumericCast<idx_t>((ht_offset + 1) & bitmask);
			}
		}
		if (!matched) {
			consumer.EmitNoMatch(row_idx);
		}
	}
}

//! The probe of a table without chains runs in rounds without a branch on any row's outcome, whose cost the outcomes
//! do not move, or its rows one at a time, which is cheaper where the outcomes predict and far dearer where they do
//! not: the thread times both (SljitNativeRegularHashJoinProbeInput::mark_probe_choice)
template <bool SELECTED, bool USE_SALT, bool HAS_BLOOM, class MATCHER, class CONSUMER>
static void ExecuteAllValidHashJoinNoChainMarkSelectionProbe(SljitNativeRegularHashJoinProbeInput &input,
                                                             MATCHER matcher, CONSUMER &consumer) {
	const auto count = input.count - input.input_offset;
	if (!input.probe_rows || !input.probe_pointers || !input.mark_probe_choice || count > STANDARD_VECTOR_SIZE) {
		throw InternalException("SLJIT hash join probe input exceeds its probe lists");
	}
	auto &choice = *input.mark_probe_choice;
	const bool decided = choice.Decided();
	const auto start = decided ? std::chrono::steady_clock::time_point() : std::chrono::steady_clock::now();
	if (choice.RunsSecond()) {
		SljitHashJoinNoChainMarkProbeRows<SELECTED, USE_SALT, HAS_BLOOM>(input, matcher, consumer, input.input_offset,
		                                                                 input.count);
	} else {
		SljitHashJoinNoChainMarkProbeRounds<SELECTED, USE_SALT, HAS_BLOOM>(input, matcher, consumer, input.input_offset,
		                                                                   input.count);
	}
	if (!decided) {
		const auto nanos =
		    std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now() - start);
		choice.Record(nanos.count(), count);
	}
	consumer.Finish();
}

template <bool SELECTED, class MATCHER, class CONSUMER>
static void ExecuteAllValidHashJoinNoChainMarkSelectionProbeForInput(SljitNativeRegularHashJoinProbeInput &input,
                                                                     MATCHER matcher, CONSUMER &consumer) {
	if (SljitHashJoinProbeLayoutUsesSalt(input.layout_kind)) {
		if (input.bloom_filter_bits) {
			ExecuteAllValidHashJoinNoChainMarkSelectionProbe<SELECTED, true, true>(input, matcher, consumer);
		} else {
			ExecuteAllValidHashJoinNoChainMarkSelectionProbe<SELECTED, true, false>(input, matcher, consumer);
		}
	} else {
		if (input.bloom_filter_bits) {
			ExecuteAllValidHashJoinNoChainMarkSelectionProbe<SELECTED, false, true>(input, matcher, consumer);
		} else {
			ExecuteAllValidHashJoinNoChainMarkSelectionProbe<SELECTED, false, false>(input, matcher, consumer);
		}
	}
}

//! A direct table decides each row by one lookup, whatever its chains
template <bool SELECTED, bool BITMAP, bool MARK_BUILD_MATCH, class MATCHER, class CONSUMER>
static void SljitHashJoinDirectoryMarkProbe(SljitNativeRegularHashJoinProbeInput &input, const MATCHER &matcher,
                                            CONSUMER &consumer) {
	static_assert(!BITMAP || !MARK_BUILD_MATCH, "a bitmap finds no build row to mark");
	const SljitHashJoinDirectory directory(input);
	const auto key_sel = SELECTED ? input.source_sel[0] : nullptr;
	for (idx_t row_idx = input.input_offset; row_idx < input.count; row_idx++) {
		const auto source_idx = SELECTED ? key_sel[row_idx] : UnsafeNumericCast<sel_t>(row_idx);
		const auto found = directory.template Find<BITMAP>(matcher.Load(source_idx).key);
		if (MARK_BUILD_MATCH && found) {
			consumer.MarkBuildMatch(cast_uint64_to_pointer(found));
		}
		consumer.EmitOutcome(row_idx, found != 0);
	}
	consumer.Finish();
}

template <bool SELECTED, bool CHAIN, SljitHashJoinMarkSelectionMode MODE, bool MARK_BUILD_MATCH, class MATCHER>
static void ExecuteAllValidHashJoinEqualityMarkSelectionProbeWithMatcherMode(
    const SljitNativeHashJoinProbePlan &plan, SljitNativeRegularHashJoinProbeInput &input, MATCHER matcher) {
	SljitHashJoinMarkSelectionConsumer<MODE, MARK_BUILD_MATCH> consumer(input, plan);
	if constexpr (MATCHER::SINGLE_INTEGER_KEY) {
		if (input.lookup == ExecutionHashJoinLookup::ROWS) {
			return SljitHashJoinDirectoryMarkProbe<SELECTED, false, MARK_BUILD_MATCH>(input, matcher, consumer);
		}
		if (input.lookup == ExecutionHashJoinLookup::BITMAP) {
			if constexpr (MARK_BUILD_MATCH) {
				throw InternalException("SLJIT mark probe of a bitmap has no build row to mark");
			} else {
				return SljitHashJoinDirectoryMarkProbe<SELECTED, true, false>(input, matcher, consumer);
			}
		}
	}
	if constexpr (CHAIN) {
		ExecuteAllValidHashJoinChainMarkSelectionExistenceProbeForInput<SELECTED>(input, matcher, consumer);
	} else {
		ExecuteAllValidHashJoinNoChainMarkSelectionProbeForInput<SELECTED>(input, matcher, consumer);
	}
}

template <bool SELECTED, bool CHAIN, SljitHashJoinMarkSelectionMode MODE, class MATCHER>
static void ExecuteAllValidHashJoinEqualityMarkSelectionProbeWithMatcher(const SljitNativeHashJoinProbePlan &plan,
                                                                         SljitNativeRegularHashJoinProbeInput &input,
                                                                         MATCHER matcher) {
	if (plan.mark_build_match) {
		ExecuteAllValidHashJoinEqualityMarkSelectionProbeWithMatcherMode<SELECTED, CHAIN, MODE, true>(plan, input,
		                                                                                              matcher);
	} else {
		ExecuteAllValidHashJoinEqualityMarkSelectionProbeWithMatcherMode<SELECTED, CHAIN, MODE, false>(plan, input,
		                                                                                               matcher);
	}
}

} // namespace duckdb
