#pragma once

#include "duckdb/common/bitpacking.hpp"
#include "duckdb/storage/buffer/buffer_handle.hpp"
#include "duckdb/storage/compression/compression_segment_reader.hpp"
#include "duckdb/storage/compression/dict_fsst/common.hpp"
#include "duckdb/storage/table/scan_state.hpp"

namespace duckdb {

class DictionaryEntry;
class CompressedStringMatcher;
struct ExpressionFilterState;

namespace dict_fsst {

//===--------------------------------------------------------------------===//
// Scan
//===--------------------------------------------------------------------===//
struct CompressedStringScanState : public SegmentScanState {
private:
	struct SegmentLayout {
		//! Compression mode read from disk, validated as mode < DictFSSTMode::COUNT.
		DictFSSTMode mode;
		//! Dictionary entry count read from disk, validated as nonzero.
		//! In FSST_ONLY mode, dict_count - 1 is at least the segment row count.
		//! With zero-width lengths, at most the NULL and empty-string entries are present.
		uint32_t dict_count;
		//! Bit widths read from disk, both validated as at most 32.
		bitpacking_width_t dictionary_indices_width;
		//! String lengths have a nonzero width in FSST modes.
		bitpacking_width_t string_lengths_width;
		//! Dictionary string bytes, FSST-encoded unless mode is DICTIONARY.
		CompressionSegmentReader dictionary;
		//! Serialized FSST symbol table.
		CompressionSegmentReader symbol_table;
		//! Packed per-entry string lengths from disk, decoded lengths are unvalidated.
		unsafe_array_ptr<const uint8_t> string_lengths;
		//! Packed row-to-dictionary indices from disk, decoded indices are unvalidated.
		unsafe_array_ptr<const uint8_t> dictionary_indices;
	};

public:
	CompressedStringScanState(ColumnSegment &segment, BufferHandle &&handle_p)
	    : segment(segment), handle(std::move(handle_p)), layout(ReadLayout(handle, segment)) {
	}

	~CompressedStringScanState() override;

public:
	void Initialize();
	void ScanToFlatVector(Vector &result, idx_t result_offset, idx_t start, idx_t scan_count,
	                      StringScanType string_scan_type = StringScanType::STANDARD);
	void ScanToDictionaryVector(ColumnSegment &segment, Vector &result, idx_t result_offset, idx_t start,
	                            idx_t scan_count);
	void SelectToDictionaryVector(Vector &result, idx_t start, idx_t vector_count, const SelectionVector &sel,
	                              idx_t sel_count);
	const SelectionVector &GetSelVec(idx_t start, idx_t scan_count);
	void Select(Vector &result, idx_t result_offset, idx_t start, const SelectionVector &sel, idx_t sel_count,
	            StringScanType string_scan_type = StringScanType::STANDARD);

	bool AllowDictionaryScan(idx_t scan_count);
	//! Selects the rows that pass a filter whose kernel matches the compressed strings, without decompressing any;
	//! returns false when the kernel needs the strings decompressed
	bool TryFilterCompressed(ExpressionFilterState &filter_state, idx_t start, idx_t scan_count, SelectionVector &sel,
	                         idx_t &sel_count);
	//! Selects the rows whose dictionary entry matches, for a column whose values the scan drops: a few selected rows
	//! read their own dictionary indices, more decode the indices of the whole range
	void SelectDictionaryMatches(array_ptr<const bool> matches, idx_t start, idx_t scan_count, SelectionVector &sel,
	                             idx_t &sel_count);

	//! Returns strings the column's tests decide as they decide the rows' own, without decompressing these; false when
	//! a test needs the strings decompressed
	bool TryScanTested(const ColumnStringTests &tests, Vector &result, idx_t result_offset, idx_t start,
	                   idx_t scan_count, bool allow_dictionary);
	//! TryScanTested for the selected rows of a vector: tests all of its strings, or decompresses the few selected ones
	bool TrySelectTested(const ColumnStringTests &tests, Vector &result, idx_t result_offset, idx_t start,
	                     idx_t vector_count, const SelectionVector &sel, idx_t sel_count, bool entire_vector);

private:
	//! Prepares the tests on first use; false when one needs the strings decompressed
	bool EnsureTestedStrings(const ColumnStringTests &tests);
	//! What the column's tests make of the strings: a string's value is 0 for NULL, else 1 plus a bit for each test it
	//! passes
	struct TestedStrings {
		static constexpr idx_t MAX_VALUES = 1 + (idx_t(1) << ColumnStringTests::MAX_TESTS);

		vector<unique_ptr<CompressedStringMatcher>> matchers;
		//! The value of each dictionary entry
		unsafe_unique_array<sel_t> entry_values;
		//! Per value, the string returned for it
		buffer_ptr<DictionaryEntry> strings;
		bool has_string[MAX_VALUES] = {true};

		idx_t ValueCount() const {
			return 1 + (idx_t(1) << matchers.size());
		}
		//! Sets the values of `count` non-NULL strings stored back to back
		void Match(const_data_ptr_t codes, const uint32_t *lengths, idx_t count, sel_t *values) const;
	};

	//! The rows of the whole range whose dictionary entry matches
	idx_t SelectAllDictionaryMatches(array_ptr<const bool> matches, idx_t start, idx_t scan_count,
	                                 array_ptr<sel_t> result);
	static SegmentLayout ReadLayout(const BufferHandle &handle, const ColumnSegment &segment);
	//! Decompressed strings, and with COPY_STRINGS every string, are owned by the result's string buffer instead of
	//! pointing into the block
	string_t FetchStringFromDict(VectorStringBuffer &result_strings, uint32_t dict_offset, idx_t dict_idx,
	                             StringScanType string_scan_type = StringScanType::STANDARD);
	//! Builds the dictionary on first use, returns false if this scan has no dictionary
	bool EnsureDictionary();
	//! A string's offset from a running sum, restarted on a step back if allowed and cheap, else from all offsets
	uint32_t GetStringOffset(idx_t string_number, bool allow_restart);
	//! Unpacks the length of every string, which scans need; a few fetched strings only unpack the groups they use
	void LoadStringLengths();
	const uint32_t *GetStringLengthGroup(idx_t group_start);
	uint32_t GetStringLength(idx_t dict_idx);
	idx_t SumStringLengths(idx_t start, idx_t end);

public:
	ColumnSegment &segment;
	BufferHandle handle;
	SegmentLayout layout;

	buffer_ptr<SelectionVector> sel_vec;
	idx_t sel_vec_size = 0;

	// decompress offset/position - used for scanning without a dictionary
	uint32_t decompress_offset = 0;
	idx_t decompress_position = 0;

	//! Decoded lengths for layout.dict_count entries, followed by unpacking padding.
	//! The NULL length is zero and the total length does not exceed the dictionary size.
	vector<uint32_t> string_lengths;
	//! The last group of string lengths unpacked without unpacking all of them
	uint32_t string_length_group[BitpackingPrimitives::BITPACKING_ALGORITHM_GROUP_SIZE];
	idx_t string_length_group_start = DConstants::INVALID_INDEX;
	vector<uint32_t> string_offsets;
	//! String lengths summed by GetStringOffset so far
	idx_t summed_lengths = 0;

	buffer_ptr<DictionaryEntry> dictionary;
	void *decoder = nullptr;
	bool all_values_inlined = false;

	unique_ptr<TableFilterCache> filter_cache;
	//! Per dictionary entry, whether it passes the filter whose kernel matches the compressed strings
	unsafe_unique_array<bool> compressed_matches;
	//! The rows SelectDictionaryMatches keeps
	SelectionVector matching_rows;
	//! Matches the segment's compressed strings for the filter of the scan, when its kernel provides a matcher
	unique_ptr<CompressedStringMatcher> compressed_matcher;
	bool compressed_matcher_requested = false;
	unique_ptr<TestedStrings> tested_strings;
};

} // namespace dict_fsst

} // namespace duckdb
