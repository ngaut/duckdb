//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_hash_join_all_valid_probe_executor_runtime.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_hash_join_all_valid_mark_selection_probe_executor_runtime.hpp"
#include "sljit_hash_join_all_valid_probe_base_runtime.hpp"
#include "sljit_hash_join_all_valid_probe_consumer_runtime.hpp"

#include "duckdb/common/exception.hpp"

namespace duckdb {

//! Lists each probe row whose key heads a chain, with that chain's first build row, in row order
template <bool SELECTED, bool USE_SALT, bool HAS_BLOOM, class MATCHER>
static idx_t SljitHashJoinListChainHeads(const SljitNativeRegularHashJoinProbeInput &input, const MATCHER &matcher,
                                         sel_t *__restrict rows, data_ptr_t *__restrict pointers) {
	using Row = typename MATCHER::Row;
	const auto key_sel = SELECTED ? input.source_sel[0] : nullptr;
	const auto entries = input.entries;
	const auto bitmask = input.bitmask;
	const auto bucket_shift = input.bucket_shift;
	const auto count = input.count;
	const auto prefetch_offset = matcher.PrefetchOffset();
	const SljitHashJoinEntryDecoder entry_decoder(input);
	auto load_row = [&](idx_t row_idx) {
		return matcher.Load(SELECTED ? key_sel[row_idx] : UnsafeNumericCast<sel_t>(row_idx));
	};

	idx_t listed = 0;
	if (count == 0) {
		return listed;
	}
	Row key_row = load_row(0);
	hash_t hash = matcher.BuildHash(key_row);
	for (idx_t row_idx = 0; row_idx < count; row_idx++) {
		Row next_key_row {};
		hash_t next_hash = 0;
		if (row_idx + 1 < count) {
			next_key_row = load_row(row_idx + 1);
			next_hash = matcher.BuildHash(next_key_row);
			SljitPrefetchHashJoinEntry(entries, UnsafeNumericCast<idx_t>((next_hash >> bucket_shift) & bitmask));
		}
		const auto head = SljitHashJoinFindFirstChainPointer<USE_SALT, HAS_BLOOM>(
		    input, entry_decoder, entries, hash, UnsafeNumericCast<idx_t>((hash >> bucket_shift) & bitmask),
		    prefetch_offset, [&](data_ptr_t candidate) { return matcher.Matches(key_row, candidate); });
		rows[listed] = UnsafeNumericCast<sel_t>(row_idx);
		pointers[listed] = head;
		listed += head != nullptr;
		key_row = next_key_row;
		hash = next_hash;
	}
	return listed;
}

//! Emits every (probe row, build row) match of the input. A table whose chains hold only equal keys answers the key
//! comparison once per chain, at its head, so walking a chain needs no comparison: the walk lists the rows with a
//! chain head, then passes over the list, emitting each row's current build row and keeping the rows whose chains
//! continue. A pass's chain loads are independent of each other, unlike the loads along one chain. When the output
//! fills, the walk keeps its place for the next call. A semi join emits each row's chain head alone.
template <bool SELECTED, bool DICTIONARY_EMISSION, bool USE_SALT, bool HAS_BLOOM, bool MARK_BUILD_MATCH,
          bool MATCHED_PROBE_ONLY, class MATCHER>
static void ExecuteAllValidHashJoinChainProbe(const SljitNativeHashJoinProbePlan &plan,
                                              SljitNativeRegularHashJoinProbeInput &input, MATCHER matcher) {
	if (input.count > STANDARD_VECTOR_SIZE) {
		throw InternalException("SLJIT chain hash join probe input exceeds its walk lists");
	}
	sel_t *__restrict rows = input.chain_rows;
	data_ptr_t *__restrict pointers = input.chain_pointers;
	auto &walk = input.chain_walk;
	if (input.input_offset != input.count) {
		D_ASSERT(input.input_offset == 0);
		walk = {SljitHashJoinListChainHeads<SELECTED, USE_SALT, HAS_BLOOM>(input, matcher, rows, pointers), 0, 0};
		input.input_offset = input.count;
	}

	const SljitHashJoinBuildMatchMarker<MARK_BUILD_MATCH> build_match_marker(plan);
	data_ptr_t *__restrict row_pointers = input.row_pointers;
	sel_t *__restrict match_sel = input.match_sel;
	auto emitted = input.selected_count;
	while (walk.count != 0) {
		const auto end = MinValue<idx_t>(walk.count, walk.position + (input.output_capacity - emitted));
		auto kept = walk.kept;
		for (idx_t list_idx = walk.position; list_idx < end; list_idx++) {
			const auto row_idx = rows[list_idx];
			const auto row_location = pointers[list_idx];
			build_match_marker.Mark(row_location);
			row_pointers[emitted] = row_location;
			match_sel[emitted] = row_idx;
			emitted++;
			const auto next_row_location =
			    MATCHED_PROBE_ONLY ? nullptr : SljitHashJoinNextChainPointer<DICTIONARY_EMISSION>(input, row_location);
			rows[kept] = row_idx;
			pointers[kept] = next_row_location;
			kept += next_row_location != nullptr;
		}
		walk.position = end;
		walk.kept = kept;
		if (end != walk.count) {
			break;
		}
		walk = {kept, 0, 0};
		if (emitted == input.output_capacity) {
			break;
		}
	}
	input.selected_count = emitted;
	input.resume_row_pointer = nullptr;
	input.finished = walk.count == 0;
}

template <bool SELECTED, bool DICTIONARY_EMISSION, bool MARK_BUILD_MATCH, bool MATCHED_PROBE_ONLY, class MATCHER>
static void ExecuteAllValidHashJoinChainProbeForInput(const SljitNativeHashJoinProbePlan &plan,
                                                      SljitNativeRegularHashJoinProbeInput &input, MATCHER matcher) {
	if (SljitHashJoinProbeLayoutUsesSalt(input.layout_kind)) {
		if (input.bloom_filter_bits) {
			ExecuteAllValidHashJoinChainProbe<SELECTED, DICTIONARY_EMISSION, true, true, MARK_BUILD_MATCH,
			                                  MATCHED_PROBE_ONLY>(plan, input, matcher);
		} else {
			ExecuteAllValidHashJoinChainProbe<SELECTED, DICTIONARY_EMISSION, true, false, MARK_BUILD_MATCH,
			                                  MATCHED_PROBE_ONLY>(plan, input, matcher);
		}
	} else {
		if (input.bloom_filter_bits) {
			ExecuteAllValidHashJoinChainProbe<SELECTED, DICTIONARY_EMISSION, false, true, MARK_BUILD_MATCH,
			                                  MATCHED_PROBE_ONLY>(plan, input, matcher);
		} else {
			ExecuteAllValidHashJoinChainProbe<SELECTED, DICTIONARY_EMISSION, false, false, MARK_BUILD_MATCH,
			                                  MATCHED_PROBE_ONLY>(plan, input, matcher);
		}
	}
}

template <bool SELECTED, bool MARK_BUILD_MATCH, bool MATCHED_PROBE_ONLY, class MATCHER>
static void ExecuteAllValidHashJoinChainProbeForInput(const SljitNativeHashJoinProbePlan &plan,
                                                      SljitNativeRegularHashJoinProbeInput &input, MATCHER matcher) {
	if (SljitHashJoinProbeLayoutUsesDictionaryEmission(input.layout_kind)) {
		ExecuteAllValidHashJoinChainProbeForInput<SELECTED, true, MARK_BUILD_MATCH, MATCHED_PROBE_ONLY>(plan, input,
		                                                                                                matcher);
	} else {
		ExecuteAllValidHashJoinChainProbeForInput<SELECTED, false, MARK_BUILD_MATCH, MATCHED_PROBE_ONLY>(plan, input,
		                                                                                                 matcher);
	}
}

template <bool SELECTED, bool USE_SALT, bool HAS_BLOOM, class MATCHER, class CONSUMER>
static void ExecuteAllValidHashJoinNoChainProbe(SljitNativeRegularHashJoinProbeInput &input, MATCHER matcher,
                                                CONSUMER &consumer) {
	using Row = typename MATCHER::Row;
	const uint64_t *__restrict entries = input.entries;
	const sel_t *__restrict key_sel = nullptr;
	if (SELECTED) {
		key_sel = input.source_sel[0];
	}
	const auto bitmask = input.bitmask;
	const auto bucket_shift = input.bucket_shift;
	const auto count = input.count;
	const SljitHashJoinEntryDecoder entry_decoder(input);

	if (count > input.output_capacity) {
		throw InternalException("SLJIT no-chain hash join probe input exceeds output capacity");
	}

	auto row_idx = input.input_offset;
	if (row_idx < count) {
		auto source_idx = SELECTED ? key_sel[row_idx] : UnsafeNumericCast<sel_t>(row_idx);
		auto key_row = matcher.Load(source_idx);
		auto hash = matcher.BuildHash(key_row);
		auto ht_offset = UnsafeNumericCast<idx_t>((hash >> bucket_shift) & bitmask);

		while (true) {
			const auto next_row_idx = row_idx + 1;
			const bool has_next = next_row_idx < count;
			Row next_key_row {};
			hash_t next_hash = 0;
			idx_t next_ht_offset = 0;
			if (has_next) {
				const auto next_source_idx = SELECTED ? key_sel[next_row_idx] : UnsafeNumericCast<sel_t>(next_row_idx);
				next_key_row = matcher.Load(next_source_idx);
				next_hash = matcher.BuildHash(next_key_row);
				next_ht_offset = UnsafeNumericCast<idx_t>((next_hash >> bucket_shift) & bitmask);
				SljitPrefetchHashJoinEntry(entries, next_ht_offset);
			}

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
						consumer.EmitNoChainMatch(row_idx, row_location);
						break;
					}
					ht_offset = UnsafeNumericCast<idx_t>((ht_offset + 1) & bitmask);
				}
			}
			if (!has_next) {
				break;
			}
			row_idx = next_row_idx;
			key_row = next_key_row;
			hash = next_hash;
			ht_offset = next_ht_offset;
		}
	}

	consumer.Finish();
}

template <bool SELECTED, class MATCHER, class CONSUMER>
static void ExecuteAllValidHashJoinNoChainProbeForInput(SljitNativeRegularHashJoinProbeInput &input, MATCHER matcher,
                                                        CONSUMER &consumer) {
	if (SljitHashJoinProbeLayoutUsesSalt(input.layout_kind)) {
		if (input.bloom_filter_bits) {
			ExecuteAllValidHashJoinNoChainProbe<SELECTED, true, true>(input, matcher, consumer);
		} else {
			ExecuteAllValidHashJoinNoChainProbe<SELECTED, true, false>(input, matcher, consumer);
		}
	} else {
		if (input.bloom_filter_bits) {
			ExecuteAllValidHashJoinNoChainProbe<SELECTED, false, true>(input, matcher, consumer);
		} else {
			ExecuteAllValidHashJoinNoChainProbe<SELECTED, false, false>(input, matcher, consumer);
		}
	}
}

template <bool SELECTED, bool CHAIN, bool MARK_BUILD_MATCH, bool MATCHED_PROBE_ONLY, class MATCHER>
static void ExecuteAllValidHashJoinProbeWithMatcherMode(const SljitNativeHashJoinProbePlan &plan,
                                                        SljitNativeRegularHashJoinProbeInput &input, MATCHER matcher) {
	if constexpr (CHAIN) {
		ExecuteAllValidHashJoinChainProbeForInput<SELECTED, MARK_BUILD_MATCH, MATCHED_PROBE_ONLY>(plan, input, matcher);
	} else {
		SljitHashJoinMatchedRowConsumer<MARK_BUILD_MATCH> consumer(input, plan);
		ExecuteAllValidHashJoinNoChainProbeForInput<SELECTED>(input, matcher, consumer);
	}
}

template <bool SELECTED, bool CHAIN, class MATCHER>
static void ExecuteAllValidHashJoinProbeWithMatcher(const SljitNativeHashJoinProbePlan &plan,
                                                    SljitNativeRegularHashJoinProbeInput &input, MATCHER matcher) {
	if constexpr (CHAIN) {
		const bool matched_probe_only = plan.output_mode == ExecutionHashJoinProbeOutputMode::MATCHED_PROBE_ONLY;
		if (plan.mark_build_match) {
			if (matched_probe_only) {
				ExecuteAllValidHashJoinProbeWithMatcherMode<SELECTED, CHAIN, true, true>(plan, input, matcher);
			} else {
				ExecuteAllValidHashJoinProbeWithMatcherMode<SELECTED, CHAIN, true, false>(plan, input, matcher);
			}
		} else {
			if (matched_probe_only) {
				ExecuteAllValidHashJoinProbeWithMatcherMode<SELECTED, CHAIN, false, true>(plan, input, matcher);
			} else {
				ExecuteAllValidHashJoinProbeWithMatcherMode<SELECTED, CHAIN, false, false>(plan, input, matcher);
			}
		}
	} else if (plan.mark_build_match) {
		ExecuteAllValidHashJoinProbeWithMatcherMode<SELECTED, CHAIN, true, false>(plan, input, matcher);
	} else {
		ExecuteAllValidHashJoinProbeWithMatcherMode<SELECTED, CHAIN, false, false>(plan, input, matcher);
	}
}

} // namespace duckdb
