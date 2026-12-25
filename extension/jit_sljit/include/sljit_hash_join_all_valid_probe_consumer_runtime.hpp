//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_hash_join_all_valid_probe_consumer_runtime.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_hash_join_all_valid_probe_base_runtime.hpp"

namespace duckdb {

template <bool MARK_BUILD_MATCH>
struct SljitHashJoinBuildMatchMarker {
	explicit SljitHashJoinBuildMatchMarker(const SljitNativeHashJoinProbePlan &plan)
	    : found_match_offset(plan.found_match_offset) {
	}

	inline void Mark(data_ptr_t row_location) const {
		row_location[found_match_offset] = 1;
	}

	idx_t found_match_offset;
};

template <>
struct SljitHashJoinBuildMatchMarker<false> {
	explicit SljitHashJoinBuildMatchMarker(const SljitNativeHashJoinProbePlan &) {
	}

	inline void Mark(data_ptr_t) const {
	}
};

//! Emits a no-chain probe's matches, at most one per probe row, so the output never fills before the input ends
template <bool MARK_BUILD_MATCH>
struct SljitHashJoinMatchedRowConsumer {
	SljitHashJoinMatchedRowConsumer(SljitNativeRegularHashJoinProbeInput &input,
	                                const SljitNativeHashJoinProbePlan &plan)
	    : input(input), row_pointers(input.row_pointers), match_sel(input.match_sel),
	      selected_count(input.selected_count), build_match_marker(plan) {
	}

	void Consume(const sel_t *rows, data_ptr_t const *pointers, idx_t count) {
		for (idx_t match_idx = 0; match_idx < count; match_idx++) {
			build_match_marker.Mark(pointers[match_idx]);
			row_pointers[selected_count + match_idx] = pointers[match_idx];
			match_sel[selected_count + match_idx] = rows[match_idx];
		}
		selected_count += count;
	}

	void Finish() {
		input.selected_count = selected_count;
		input.input_offset = input.count;
		input.resume_row_pointer = nullptr;
		input.finished = true;
	}

private:
	SljitNativeRegularHashJoinProbeInput &input;
	data_ptr_t *__restrict row_pointers;
	sel_t *__restrict match_sel;
	idx_t selected_count;
	SljitHashJoinBuildMatchMarker<MARK_BUILD_MATCH> build_match_marker;
};

//! Leaves a no-chain probe's matches in the input's probe lists, as many as its selected count
struct SljitHashJoinMatchListConsumer {
	explicit SljitHashJoinMatchListConsumer(SljitNativeRegularHashJoinProbeInput &input) : input(input) {
	}

	void Consume(const sel_t *, data_ptr_t const *, idx_t count) {
		matched_count = count;
	}

	void Finish() {
		input.selected_count = matched_count;
		input.input_offset = input.count;
		input.resume_row_pointer = nullptr;
		input.finished = true;
	}

private:
	SljitNativeRegularHashJoinProbeInput &input;
	idx_t matched_count = 0;
};

//! What a mark probe makes of its rows' outcomes: the selection of the rows that matched (MATCHES) or of those that
//! did not (NON_MATCHES), or every row's mark, 1 or 0, at the row's place in the selection's storage (NONE: the join's
//! mark is a column)
template <SljitHashJoinMarkSelectionMode MODE, bool MARK_BUILD_MATCH>
struct SljitHashJoinMarkSelectionConsumer {
	static constexpr bool MARKS_ROWS = MODE == SljitHashJoinMarkSelectionMode::NONE;

	SljitHashJoinMarkSelectionConsumer(SljitNativeRegularHashJoinProbeInput &input,
	                                   const SljitNativeHashJoinProbePlan &plan)
	    : input(input), match_sel(input.match_sel), selected_count(input.selected_count), build_match_marker(plan) {
	}

	inline void EmitMatch(const idx_t row_idx, const data_ptr_t row_location) {
		build_match_marker.Mark(row_location);
		if constexpr (MARKS_ROWS) {
			match_sel[row_idx] = 1;
		} else if constexpr (MODE == SljitHashJoinMarkSelectionMode::MATCHES) {
			Emit(row_idx);
		}
	}

	inline void EmitNoMatch(const idx_t row_idx) {
		if constexpr (MARKS_ROWS) {
			match_sel[row_idx] = 0;
		} else if constexpr (MODE == SljitHashJoinMarkSelectionMode::NON_MATCHES) {
			Emit(row_idx);
		}
	}

	//! Emits a row the probe matched or not, without a branch on which
	inline void EmitOutcome(const idx_t row_idx, const bool matched) {
		if constexpr (MARKS_ROWS) {
			match_sel[row_idx] = matched;
		} else {
			match_sel[selected_count] = UnsafeNumericCast<sel_t>(row_idx);
			selected_count += MODE == SljitHashJoinMarkSelectionMode::MATCHES ? matched : !matched;
		}
	}

	inline void MarkBuildMatch(const data_ptr_t row_location) {
		build_match_marker.Mark(row_location);
	}

	void Finish() {
		input.selected_count = MARKS_ROWS ? input.count : selected_count;
		input.input_offset = input.count;
		input.resume_row_pointer = nullptr;
		input.finished = true;
	}

private:
	inline void Emit(const idx_t row_idx) {
		match_sel[selected_count++] = UnsafeNumericCast<sel_t>(row_idx);
	}

	SljitNativeRegularHashJoinProbeInput &input;
	sel_t *__restrict match_sel;
	idx_t selected_count;
	SljitHashJoinBuildMatchMarker<MARK_BUILD_MATCH> build_match_marker;
};

} // namespace duckdb
