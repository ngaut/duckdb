#include "duckdb/storage/compression/dict_fsst/decompression.hpp"

#include "duckdb/common/fsst.hpp"
#include "duckdb/common/vector/dictionary_vector.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector/string_vector.hpp"
#include "duckdb/planner/table_filter_state.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckdb/storage/table/column_segment.hpp"
#include "fsst.h"

#if defined(__aarch64__) && defined(__ARM_NEON)
#include <arm_neon.h>
#endif

namespace duckdb {
namespace dict_fsst {

[[noreturn]] static void ThrowPackedValuesOutOfBounds(const char *context) {
	throw DataCorruptionException("Corrupted %s: packed values exceed the available space", context);
}

[[noreturn]] static void ThrowInvalidMode(DictFSSTMode mode) {
	throw DataCorruptionException("Corrupted DICT_FSST segment: unrecognized compression mode %d",
	                              static_cast<uint8_t>(mode));
}

[[noreturn]] static void ThrowInvalidDictionaryCount() {
	throw DataCorruptionException("Corrupted DICT_FSST segment: dictionary has no NULL entry");
}

[[noreturn]] static void ThrowZeroWidthDictionaryTooLarge() {
	throw DataCorruptionException(
	    "Corrupted DICT_FSST segment: zero-width lengths allow at most two dictionary entries");
}

[[noreturn]] static void ThrowDictionaryIndexOutOfBounds() {
	throw DataCorruptionException("Corrupted DICT_FSST segment: dictionary index is out of range");
}

[[noreturn]] static void ThrowInvalidNullLength() {
	throw DataCorruptionException("Corrupted DICT_FSST segment: NULL dictionary entry has a nonzero length");
}

[[noreturn]] static void ThrowStringLengthsOutOfBounds() {
	throw DataCorruptionException("Corrupted DICT_FSST segment: string lengths exceed the dictionary size");
}

[[noreturn]] static void ThrowInvalidBitpackingWidth() {
	throw DataCorruptionException("Failed to scan dictionary string - bitpacking width was invalid. Database file "
	                              "appears to be corrupted.");
}

[[noreturn]] static void ThrowInvalidSymbolTable() {
	throw DataCorruptionException("Failed to scan DICT_FSST string segment: invalid FSST symbol table. Database file "
	                              "appears to be corrupted.");
}

static unsafe_array_ptr<const uint8_t> ReadBitpackedValues(CompressionSegmentReader &reader, idx_t count,
                                                           bitpacking_width_t width, const char *context) {
	constexpr auto group_size = BitpackingPrimitives::BITPACKING_ALGORITHM_GROUP_SIZE;
	const auto group_count = count / group_size + (count % group_size != 0);
	const auto group_bytes = group_size * idx_t(width) / 8;
	// Check the number of groups before multiplying, so a stored count cannot overflow the byte size.
	if (group_bytes && group_count > reader.Remaining() / group_bytes) {
		ThrowPackedValuesOutOfBounds(context);
	}
	// The unpacker reads uint32_t words, even when the segment starts at a nonzero block offset.
	return reader.ReadBytesAligned<uint32_t>(group_count * group_bytes);
}

CompressedStringScanState::~CompressedStringScanState() {
	delete reinterpret_cast<duckdb_fsst_decoder_t *>(decoder);
}

string_t CompressedStringScanState::FetchStringFromDict(VectorStringBuffer &result_strings, uint32_t dict_offset,
                                                        idx_t dict_idx, StringScanType string_scan_type) {
	D_ASSERT(dict_idx < layout.dict_count);
	if (dict_idx == 0) {
		return string_t(nullptr, 0);
	}
	uint32_t string_len = GetStringLength(dict_idx);

	// normal string: read string from this block
	auto string_data = layout.dictionary.GetBytes(dict_offset, string_len);

	auto str_ptr = const_char_ptr_cast(string_data.data());
	switch (layout.mode) {
	case DictFSSTMode::FSST_ONLY:
	case DictFSSTMode::DICT_FSST: {
		if (string_len == 0) {
			return string_t(nullptr, 0);
		}
		D_ASSERT(decoder);
		D_ASSERT(string_len <= string_t::MAX_STRING_SIZE / 8);
		if (all_values_inlined) {
			return FSSTPrimitives::DecompressInlinedValue(decoder, str_ptr, string_len);
		} else {
			return FSSTPrimitives::DecompressValue(decoder, result_strings.GetStringAllocator(), str_ptr, string_len);
		}
	}
	default:
		if (string_scan_type == StringScanType::COPY_STRINGS) {
			return result_strings.GetHeap().AddBlob(string_t(str_ptr, string_len));
		}
		// FIXME: the Vector doesn't seem to take ownership of the non-inlined string data???
		return string_t(str_ptr, string_len);
	}
}

CompressedStringScanState::SegmentLayout CompressedStringScanState::ReadLayout(const BufferHandle &handle,
                                                                               const ColumnSegment &segment) {
	auto reader = CompressionSegmentReader::FromSegment(handle, segment, "DICT_FSST segment");

	// Load header values
	const auto header = reader.Read<dict_fsst_compression_header_t>();
	if (header.mode >= DictFSSTMode::COUNT) {
		ThrowInvalidMode(header.mode);
	}
	if (header.dict_count == 0) {
		ThrowInvalidDictionaryCount();
	}
	// FSST_ONLY maps row i to dictionary entry i + 1, skipping the NULL entry.
	if (header.mode == DictFSSTMode::FSST_ONLY && segment.count.load() > header.dict_count - 1) {
		ThrowDictionaryIndexOutOfBounds();
	}
	if (header.dictionary_indices_width > sizeof(uint32_t) * 8 || header.string_lengths_width > sizeof(uint32_t) * 8) {
		ThrowInvalidBitpackingWidth();
	}
	if (header.string_lengths_width == 0) {
		// FSST segments retain nonempty training strings, so their lengths cannot all be zero.
		if (header.mode != DictFSSTMode::DICTIONARY) {
			ThrowInvalidBitpackingWidth();
		}
		// A zero-width dictionary has only NULL and possibly the empty string.
		if (header.dict_count > 2) {
			ThrowZeroWidthDictionaryTooLarge();
		}
	}

	reader.Align(sizeof(idx_t));
	auto dictionary = reader.ReadSubReader(header.dict_size, "DICT_FSST dictionary");
	reader.Align(sizeof(idx_t));
	auto symbol_table = reader.ReadSubReader(header.symbol_table_size, "DICT_FSST symbol table");
	reader.Align(sizeof(idx_t));
	auto lengths = ReadBitpackedValues(reader, header.dict_count, header.string_lengths_width, "DICT_FSST lengths");
	reader.Align(sizeof(idx_t));
	auto indices = ReadBitpackedValues(reader, segment.count.load(), header.dictionary_indices_width,
	                                   "DICT_FSST dictionary indices");
	return {header.mode,
	        header.dict_count,
	        header.dictionary_indices_width,
	        header.string_lengths_width,
	        dictionary,
	        symbol_table,
	        lengths,
	        indices};
}

void CompressedStringScanState::Initialize() {
	switch (layout.mode) {
	case DictFSSTMode::FSST_ONLY:
	case DictFSSTMode::DICT_FSST: {
		decoder = new duckdb_fsst_decoder_t;
		// in FSST_ONLY / DICT_FSST modes a symbol table is always present, so any failure (out-of-bounds or a
		// version mismatch) means the segment is corrupted
		auto symbol_table = layout.symbol_table.GetBytes(0, layout.symbol_table.Size());
		auto ret = duckdb_fsst_import(reinterpret_cast<duckdb_fsst_decoder_t *>(decoder), symbol_table.data(),
		                              symbol_table.size());
		if (ret == DUCKDB_FSST_IMPORT_VERSION_MISMATCH || ret == DUCKDB_FSST_IMPORT_OUT_OF_BOUNDS) {
			ThrowInvalidSymbolTable();
		}
		break;
	}
	default:
		break;
	}
}

void CompressedStringScanState::LoadStringLengths() {
	if (!string_lengths.empty()) {
		return;
	}
	constexpr auto group_size = BitpackingPrimitives::BITPACKING_ALGORITHM_GROUP_SIZE;
	string_lengths.resize(AlignValue<idx_t, group_size>(layout.dict_count));
	BitpackingPrimitives::UnPackBufferWithFrame<uint32_t>(data_ptr_cast(string_lengths.data()),
	                                                      layout.string_lengths.data(), string_lengths.size(),
	                                                      layout.string_lengths_width, 0);

	// Both the entry count and each length fit in uint32_t, so their sum fits in uint64_t.
	uint64_t total_bytes = 0;
	for (idx_t i = 0; i < layout.dict_count; i++) {
		total_bytes += string_lengths[i];
	}
	if (total_bytes > layout.dictionary.Size()) {
		ThrowStringLengthsOutOfBounds();
	}

	// Index 0 represents NULL, so its length must be 0
	if (string_lengths[0] != 0) {
		ThrowInvalidNullLength();
	}
}

const uint32_t *CompressedStringScanState::GetStringLengthGroup(idx_t group_start) {
	D_ASSERT(group_start % BitpackingPrimitives::BITPACKING_ALGORITHM_GROUP_SIZE == 0 &&
	         group_start < layout.dict_count);
	if (string_length_group_start != group_start) {
		BitpackingPrimitives::UnPackBlock<uint32_t>(data_ptr_cast(string_length_group),
		                                            layout.string_lengths.data() +
		                                                (group_start * layout.string_lengths_width) / 8,
		                                            layout.string_lengths_width);
		string_length_group_start = group_start;
	}
	return string_length_group;
}

uint32_t CompressedStringScanState::GetStringLength(idx_t dict_idx) {
	if (!string_lengths.empty()) {
		return string_lengths[dict_idx];
	}
	const auto group_offset = dict_idx % BitpackingPrimitives::BITPACKING_ALGORITHM_GROUP_SIZE;
	return GetStringLengthGroup(dict_idx - group_offset)[group_offset];
}

idx_t CompressedStringScanState::SumStringLengths(idx_t start, idx_t end) {
	idx_t sum = 0;
	if (!string_lengths.empty()) {
		const auto lengths = string_lengths.data();
		for (auto i = start; i < end; i++) {
			sum += lengths[i];
		}
		return sum;
	}
	constexpr idx_t GROUP_SIZE = BitpackingPrimitives::BITPACKING_ALGORITHM_GROUP_SIZE;
	for (auto group_start = start - start % GROUP_SIZE; group_start < end; group_start += GROUP_SIZE) {
		const auto lengths = GetStringLengthGroup(group_start);
		const auto to = MinValue<idx_t>(end - group_start, GROUP_SIZE);
		for (auto i = MaxValue<idx_t>(start, group_start) - group_start; i < to; i++) {
			sum += lengths[i];
		}
	}
	return sum;
}

bool CompressedStringScanState::EnsureDictionary() {
	if (dictionary || layout.mode == DictFSSTMode::FSST_ONLY) {
		return dictionary != nullptr;
	}
	LoadStringLengths();
	dictionary = DictionaryVector::CreateReusableDictionary(segment.GetType(), layout.dict_count);
	auto &dict_data = dictionary->data;
	if (layout.mode == DictFSSTMode::DICTIONARY && !all_values_inlined) {
		// Out-of-line plain strings borrow bytes from the block, and the dictionary can outlive this scan.
		auto &buffer_manager = BufferManager::GetBufferManager(segment.GetDatabase());
		StringVector::AddHandle(dict_data, buffer_manager.Pin(segment.GetBlockHandle()));
	}
	auto dict_child_data = FlatVector::GetDataMutable<string_t>(dict_data);
	auto &validity = FlatVector::ValidityMutable(dict_data);
	D_ASSERT(layout.dict_count >= 1);
	validity.SetInvalid(0);

	auto &dict_strings = StringVector::GetStringBuffer(dict_data);
	uint32_t offset = 0;
	for (uint32_t i = 0; i < layout.dict_count; i++) {
		//! We can uncompress during fetching, we need the length of the string inside the dictionary
		auto string_len = string_lengths[i];
		dict_child_data[i] = FetchStringFromDict(dict_strings, offset, i);
		offset += string_len;
	}
	return true;
}

uint32_t CompressedStringScanState::GetStringOffset(idx_t string_number, bool allow_restart) {
	D_ASSERT(string_number < layout.dict_count);
	if (!string_offsets.empty()) {
		return string_offsets[string_number];
	}
	if (string_number < decompress_position) {
		if (!allow_restart || summed_lengths >= layout.dict_count) {
			LoadStringLengths();
			string_offsets.resize(layout.dict_count);
			uint32_t offset = 0;
			for (uint32_t i = 0; i < layout.dict_count; i++) {
				string_offsets[i] = offset;
				offset += string_lengths[i];
			}
			return string_offsets[string_number];
		}
		decompress_position = 0;
		decompress_offset = 0;
	}
	// lengths read group by group are not validated up front, so bound each offset as LoadStringLengths does
	const auto offset = decompress_offset + SumStringLengths(decompress_position, string_number);
	if (offset > layout.dictionary.Size()) {
		ThrowStringLengthsOutOfBounds();
	}
	decompress_offset = UnsafeNumericCast<uint32_t>(offset);
	summed_lengths += string_number - decompress_position;
	decompress_position = string_number;
	return decompress_offset;
}

const SelectionVector &CompressedStringScanState::GetSelVec(idx_t start, idx_t scan_count) {
	D_ASSERT(start <= segment.count.load());
	D_ASSERT(scan_count <= segment.count.load() - start);
	switch (layout.mode) {
	case DictFSSTMode::FSST_ONLY: {
		return *FlatVector::IncrementalSelectionVector();
	}
	default: {
		// Handling non-bitpacking-group-aligned start values;
		idx_t start_offset = start % BitpackingPrimitives::BITPACKING_ALGORITHM_GROUP_SIZE;

		// We will scan in blocks of BITPACKING_ALGORITHM_GROUP_SIZE, so we may scan some extra values.
		idx_t decompress_count = BitpackingPrimitives::RoundUpToAlgorithmGroupSize(scan_count + start_offset);

		// Start at the group containing start. Its leading values are removed after unpacking.
		const auto group_size = BitpackingPrimitives::BITPACKING_ALGORITHM_GROUP_SIZE;
		const auto group_bytes = group_size * idx_t(layout.dictionary_indices_width) / 8;
		const auto source_offset = (start / group_size) * group_bytes;
		const auto source_size =
		    BitpackingPrimitives::GetRequiredSize(decompress_count, layout.dictionary_indices_width);
		auto indices = layout.dictionary_indices.SubArray(source_offset, source_size);

		if (!sel_vec || sel_vec_size < decompress_count) {
			sel_vec_size = decompress_count;
			sel_vec = make_buffer<SelectionVector>(decompress_count);
		}

		sel_t *sel_vec_ptr = sel_vec->data();
		BitpackingPrimitives::UnPackBufferWithFrame<sel_t>(data_ptr_cast(sel_vec_ptr), indices.data(), decompress_count,
		                                                   layout.dictionary_indices_width, 0);

		sel_vec->ShiftLeft(start_offset, scan_count);

		// Validate the requested rows, not the leading values or final unpacking padding.
		bool has_invalid_index = false;
		for (idx_t i = 0; i < scan_count; i++) {
			has_invalid_index |= sel_vec->get_index_unsafe(i) >= layout.dict_count;
		}
		if (has_invalid_index) {
			ThrowDictionaryIndexOutOfBounds();
		}

		return *sel_vec;
	}
	}
}

void CompressedStringScanState::ScanToFlatVector(Vector &result, idx_t result_offset, idx_t start, idx_t scan_count,
                                                 StringScanType string_scan_type) {
	Select(result, result_offset, start, *FlatVector::IncrementalSelectionVector(), scan_count, string_scan_type);
	result.Verify();
}

void CompressedStringScanState::Select(Vector &result, idx_t result_offset, idx_t start, const SelectionVector &sel,
                                       idx_t sel_count, StringScanType string_scan_type) {
	// The last selected row bounds the unpacked range, so selections must be ordered.
#ifdef DEBUG
	for (idx_t i = 1; i < sel_count; i++) {
		D_ASSERT(sel.get_index(i - 1) <= sel.get_index(i));
	}
#endif
	const auto scan_count = sel_count == 0 ? 0 : sel.get_index(sel_count - 1) + 1;
	auto &selvec = GetSelVec(start, scan_count);

	//! (index 0 is reserved for NULL, which we don't have in this mode)
	const idx_t start_offset = layout.mode == DictFSSTMode::FSST_ONLY ? start + 1 : 0;

	auto result_data = FlatVector::Writer<string_t>(result, sel_count, result_offset);
	if (string_scan_type == StringScanType::COPY_STRINGS) {
		// Resolved once per scan rather than per string, after the writer prepared the result's buffer
		auto &result_strings = StringVector::GetStringBuffer(result);
		// a select of many rows unpacks every length up front and computes all offsets on its first step back
		const bool few_rows = sel_count < BitpackingPrimitives::BITPACKING_ALGORITHM_GROUP_SIZE;
		if (!few_rows) {
			LoadStringLengths();
		}
		for (idx_t i = 0; i < sel_count; i++) {
			auto string_number = selvec.get_index(start_offset + sel.get_index(i));
			if (string_number == 0) {
				result_data.WriteNull();
				continue;
			}
			result_data.WriteStringRef(FetchStringFromDict(result_strings, GetStringOffset(string_number, few_rows),
			                                               string_number, StringScanType::COPY_STRINGS));
		}
	} else if (EnsureDictionary()) {
		// We have prepared the full dictionary, we can reference these strings directly
		auto dictionary_values = FlatVector::GetData<string_t>(dictionary->data);
		for (idx_t i = 0; i < sel_count; i++) {
			// Lookup dict offset in index buffer
			auto string_number = selvec.get_index(start_offset + sel.get_index(i));
			if (string_number == 0) {
				result_data.WriteNull();
				continue;
			}
			result_data.WriteStringRef(dictionary_values[string_number]);
		}
	} else {
		LoadStringLengths();
		auto &result_strings = StringVector::GetStringBuffer(result);
		for (idx_t i = 0; i < sel_count; i++) {
			// Lookup dict offset in index buffer
			auto string_number = selvec.get_index(start_offset + sel.get_index(i));
			if (string_number == 0) {
				result_data.WriteNull();
				continue;
			}
			if (decompress_position > string_number) {
				throw InternalException("DICT_FSST: not performing a sequential scan?");
			}
			for (; decompress_position < string_number; decompress_position++) {
				decompress_offset += string_lengths[decompress_position];
			}
			result_data.WriteStringRef(FetchStringFromDict(result_strings, decompress_offset, string_number));
		}
	}
}

bool CompressedStringScanState::TryFilterCompressed(ExpressionFilterState &filter_state, idx_t start, idx_t scan_count,
                                                    SelectionVector &sel, idx_t &sel_count) {
	if (layout.mode == DictFSSTMode::DICTIONARY || !filter_state.kernel) {
		return false;
	}
	if (!compressed_matcher_requested) {
		compressed_matcher_requested = true;
		auto &symbol_table = *reinterpret_cast<duckdb_fsst_decoder_t *>(decoder);
		compressed_matcher = filter_state.kernel->CreateFSSTMatcher(symbol_table.len, symbol_table.symbol);
	}
	if (!compressed_matcher) {
		return false;
	}
	LoadStringLengths();
	if (layout.mode == DictFSSTMode::FSST_ONLY) {
		// row i is dictionary entry start + i + 1, and the rows are never NULL
		D_ASSERT(scan_count <= STANDARD_VECTOR_SIZE);
		const auto first_entry = start + 1;
		const auto offset = GetStringOffset(first_entry, true);
		const auto codes = layout.dictionary.GetBytes(offset, SumStringLengths(first_entry, first_entry + scan_count));
		bool row_matches[STANDARD_VECTOR_SIZE];
		compressed_matcher->Match(codes.data(), string_lengths.data() + first_entry, scan_count, row_matches);
		if (!matching_rows.IsSet()) {
			matching_rows.Initialize(STANDARD_VECTOR_SIZE);
		}
		const auto result = matching_rows.data();
		idx_t approved_count = 0;
		if (!sel.IsSet()) {
			approved_count = SelectionVector::SelectFromBoolean(row_matches, nullptr, sel_count,
			                                                    array_ptr<sel_t>(result, STANDARD_VECTOR_SIZE));
		} else {
			for (idx_t i = 0; i < sel_count; i++) {
				const auto row = sel.get_index(i);
				result[approved_count] = UnsafeNumericCast<sel_t>(row);
				approved_count += row_matches[row];
			}
		}
		if (approved_count < scan_count) {
			sel.Initialize(matching_rows);
		}
		sel_count = approved_count;
		return true;
	}
	if (!compressed_matches) {
		// every dictionary entry is matched once
		compressed_matches = make_unsafe_uniq_array<bool>(layout.dict_count);
		const auto codes = layout.dictionary.GetBytes(0, SumStringLengths(0, layout.dict_count));
		compressed_matcher->Match(codes.data(), string_lengths.data() + 1, layout.dict_count - 1,
		                          compressed_matches.get() + 1);
		// entry zero is NULL, which the filter decides itself
		Vector null_value(Value(LogicalType::VARCHAR), count_t(1));
		SelectionVector null_sel;
		idx_t null_count = 1;
		ColumnSegment::FilterSelection(null_sel, null_value, filter_state, 1, null_count);
		compressed_matches[0] = null_count == 1;
	}
	SelectDictionaryMatches(array_ptr<const bool>(compressed_matches.get(), layout.dict_count), start, scan_count, sel,
	                        sel_count);
	return true;
}

void CompressedStringScanState::TestedStrings::Match(const_data_ptr_t codes, const uint32_t *lengths, idx_t count,
                                                     sel_t *values) const {
	auto matches = make_unsafe_uniq_array_uninitialized<bool>(count);
	std::fill_n(values, count, 1);
	for (idx_t test = 0; test < matchers.size(); test++) {
		matchers[test]->Match(codes, lengths, count, matches.get());
		for (idx_t i = 0; i < count; i++) {
			values[i] += sel_t(matches[i]) << test;
		}
	}
}

bool CompressedStringScanState::EnsureTestedStrings(const ColumnStringTests &tests) {
	if (layout.mode == DictFSSTMode::DICTIONARY) {
		return false;
	}
	if (!tested_strings) {
		tested_strings = make_uniq<TestedStrings>();
		auto &symbol_table = *reinterpret_cast<duckdb_fsst_decoder_t *>(decoder);
		tested_strings->matchers = tests.CreateFSSTMatchers(symbol_table.len, symbol_table.symbol);
		D_ASSERT(tested_strings->matchers.size() <= ColumnStringTests::MAX_TESTS);
	}
	return !tested_strings->matchers.empty();
}

bool CompressedStringScanState::TrySelectTested(const ColumnStringTests &tests, Vector &result, idx_t result_offset,
                                                idx_t start, idx_t vector_count, const SelectionVector &sel,
                                                idx_t sel_count, bool entire_vector) {
	//! Compressed strings tested in the time one string takes to decompress and test
	static constexpr idx_t TESTS_PER_DECOMPRESSION = 6;
	if (!EnsureTestedStrings(tests)) {
		return false;
	}
	// the segment's vectors share the cost of testing its strings
	const auto segment_rows = segment.count.load();
	if (entire_vector && sel_count * TESTS_PER_DECOMPRESSION * segment_rows >= vector_count * layout.dict_count &&
	    TryScanTested(tests, result, 0, start, vector_count, true)) {
		result.Slice(sel, sel_count);
		return true;
	}
	Select(result, result_offset, start, sel, sel_count, StringScanType::COPY_STRINGS);
	return true;
}

bool CompressedStringScanState::TryScanTested(const ColumnStringTests &tests, Vector &result, idx_t result_offset,
                                              idx_t start, idx_t scan_count, bool allow_dictionary) {
	if (scan_count > STANDARD_VECTOR_SIZE || !EnsureTestedStrings(tests)) {
		return false;
	}
	auto &tested = *tested_strings;
	LoadStringLengths();
	SelectionVector values(STANDARD_VECTOR_SIZE);
	const auto value_data = values.data();
	optional_ptr<const SelectionVector> entries;
	if (layout.mode == DictFSSTMode::FSST_ONLY) {
		const auto first_entry = start + 1;
		const auto offset = GetStringOffset(first_entry, true);
		const auto codes = layout.dictionary.GetBytes(offset, SumStringLengths(first_entry, first_entry + scan_count));
		tested.Match(codes.data(), string_lengths.data() + first_entry, scan_count, value_data);
	} else {
		if (!tested.entry_values) {
			tested.entry_values = make_unsafe_uniq_array_uninitialized<sel_t>(layout.dict_count);
			const auto codes = layout.dictionary.GetBytes(0, SumStringLengths(0, layout.dict_count));
			tested.entry_values[0] = 0;
			tested.Match(codes.data(), string_lengths.data() + 1, layout.dict_count - 1, tested.entry_values.get() + 1);
		}
		entries = GetSelVec(start, scan_count);
		for (idx_t i = 0; i < scan_count; i++) {
			value_data[i] = tested.entry_values[entries->get_index(i)];
		}
	}
	const auto value_count = tested.ValueCount();
	bool present[TestedStrings::MAX_VALUES] = {};
	for (idx_t i = 0; i < scan_count; i++) {
		present[value_data[i]] = true;
	}
	bool new_value = !tested.strings;
	for (idx_t value = 1; value < value_count; value++) {
		new_value |= present[value] && !tested.has_string[value];
	}
	if (new_value) {
		// a dictionary never changes once a vector references it
		auto replaced = std::move(tested.strings);
		tested.strings = DictionaryVector::CreateReusableDictionary(segment.GetType(), value_count);
		auto &dict_data = tested.strings->data;
		auto strings = FlatVector::GetDataMutable<string_t>(dict_data);
		auto &validity = FlatVector::ValidityMutable(dict_data);
		validity.SetInvalid(0);
		strings[0] = string_t();
		for (idx_t value = 1; value < value_count; value++) {
			if (tested.has_string[value]) {
				strings[value] =
				    StringVector::AddStringOrBlob(dict_data, FlatVector::GetData<string_t>(replaced->data)[value]);
			} else if (present[value]) {
				const auto row = NumericCast<idx_t>(std::find(value_data, value_data + scan_count, value) - value_data);
				const auto entry = entries ? entries->get_index(row) : start + 1 + row;
				strings[value] =
				    FetchStringFromDict(StringVector::GetStringBuffer(dict_data), GetStringOffset(entry, true), entry);
				tested.has_string[value] = true;
			} else {
				// no row returns it
				validity.SetInvalid(value);
				strings[value] = string_t();
			}
		}
	}
	if (allow_dictionary && result_offset == 0 && scan_count == STANDARD_VECTOR_SIZE) {
		result.Dictionary(tested.strings, values, scan_count);
		return true;
	}
	StringVector::AddHeapReference(result, tested.strings->data);
	const auto strings = FlatVector::GetData<string_t>(tested.strings->data);
	auto writer = FlatVector::Writer<string_t>(result, scan_count, result_offset);
	for (idx_t i = 0; i < scan_count; i++) {
		if (value_data[i] == 0) {
			writer.WriteNull();
		} else {
			writer.WriteStringRef(strings[value_data[i]]);
		}
	}
	return true;
}

void CompressedStringScanState::SelectDictionaryMatches(array_ptr<const bool> entry_matches, idx_t start,
                                                        idx_t scan_count, SelectionVector &sel, idx_t &sel_count) {
	D_ASSERT(layout.mode != DictFSSTMode::FSST_ONLY && entry_matches.size() == layout.dict_count);
	if (!matching_rows.IsSet()) {
		matching_rows.Initialize(STANDARD_VECTOR_SIZE);
	}
	const auto matches = entry_matches.data();
	const auto result = matching_rows.data();
	const auto group_size = BitpackingPrimitives::BITPACKING_ALGORITHM_GROUP_SIZE;
	const auto width = layout.dictionary_indices_width;
	idx_t approved_count = 0;
	if (sel.IsSet() && sel_count * 4 <= scan_count && width > 0) {
		// a row's dictionary index lies at its own bits of the packed indices
		const auto group_bytes = group_size * idx_t(width) / 8;
		const auto indices = layout.dictionary_indices.data();
		bool has_invalid_index = false;
		for (idx_t i = 0; i < sel_count; i++) {
			const auto row = sel.get_index(i);
			const auto index = start + row;
			const auto entry = BitpackingPrimitives::PackedValue<uint32_t>(indices + (index / group_size) * group_bytes,
			                                                               width, index % group_size);
			has_invalid_index |= entry >= layout.dict_count;
			result[approved_count] = UnsafeNumericCast<sel_t>(row);
			approved_count += matches[MinValue<idx_t>(entry, layout.dict_count - 1)];
		}
		if (has_invalid_index) {
			ThrowDictionaryIndexOutOfBounds();
		}
	} else if (sel.IsSet()) {
		auto &entries = GetSelVec(start, scan_count);
		for (idx_t i = 0; i < sel_count; i++) {
			const auto row = sel.get_index(i);
			result[approved_count] = UnsafeNumericCast<sel_t>(row);
			approved_count += matches[entries.get_index(row)];
		}
	} else {
		approved_count = SelectAllDictionaryMatches(entry_matches, start, scan_count,
		                                            array_ptr<sel_t>(result, STANDARD_VECTOR_SIZE));
	}
	if (approved_count < scan_count) {
		sel.Initialize(matching_rows);
	}
	sel_count = approved_count;
}

idx_t CompressedStringScanState::SelectAllDictionaryMatches(array_ptr<const bool> entry_matches, idx_t start,
                                                            idx_t scan_count, array_ptr<sel_t> result) {
	const auto matches = entry_matches.data();
#if defined(__aarch64__) && defined(__ARM_NEON)
	if (layout.dict_count <= 16) {
		// the indices unpack as bytes, and one table lookup maps sixteen of them to their results laid out by row
		const auto group_size = BitpackingPrimitives::BITPACKING_ALGORITHM_GROUP_SIZE;
		const auto width = layout.dictionary_indices_width;
		const auto start_offset = start % group_size;
		const auto unpack_count = BitpackingPrimitives::RoundUpToAlgorithmGroupSize(start_offset + scan_count);
		const auto packed =
		    layout.dictionary_indices.SubArray((start / group_size) * (group_size * idx_t(width) / 8),
		                                       BitpackingPrimitives::GetRequiredSize(unpack_count, width));
		uint8_t index_bytes[STANDARD_VECTOR_SIZE + 2 * group_size + 16];
		BitpackingPrimitives::UnPackBuffer<uint8_t>(index_bytes, packed.data(), unpack_count, width);
		// the last lookup reads up to fifteen bytes past the unpacked indices
		memset(index_bytes + unpack_count, 0, 16);
		uint8_t table_bytes[16] = {};
		for (idx_t entry = 0; entry < layout.dict_count; entry++) {
			table_bytes[entry] = matches[entry];
		}
		const auto table = vld1q_u8(table_bytes);
		const auto lanes = vcombine_u8(vcreate_u8(0x0706050403020100), vcreate_u8(0x0f0e0d0c0b0a0908));
		const auto entries = vdupq_n_u8(static_cast<uint8_t>(layout.dict_count));
		auto invalid = vdupq_n_u8(0);
		// the last lookup's lanes past the range are not checked, and nothing reads their results
		bool row_matches[STANDARD_VECTOR_SIZE];
		const auto indices = index_bytes + start_offset;
		for (idx_t row = 0; row < scan_count; row += 16) {
			const auto index = vld1q_u8(indices + row);
			const auto in_range =
			    vcltq_u8(lanes, vdupq_n_u8(static_cast<uint8_t>(MinValue<idx_t>(scan_count - row, 16))));
			invalid = vorrq_u8(invalid, vandq_u8(vcgeq_u8(index, entries), in_range));
			vst1q_u8(reinterpret_cast<uint8_t *>(row_matches + row), vqtbl1q_u8(table, index));
		}
		if (vmaxvq_u8(invalid)) {
			ThrowDictionaryIndexOutOfBounds();
		}
		return SelectionVector::SelectFromBoolean(row_matches, nullptr, scan_count, result);
	}
#endif
	auto &entries = GetSelVec(start, scan_count);
	return SelectionVector::SelectFromBoolean(matches, &entries, scan_count, result);
}

bool CompressedStringScanState::AllowDictionaryScan(idx_t scan_count) {
	if (layout.mode == DictFSSTMode::FSST_ONLY) {
		return false;
	}
	if (scan_count != STANDARD_VECTOR_SIZE) {
		return false;
	}
	return EnsureDictionary();
}

void CompressedStringScanState::SelectToDictionaryVector(Vector &result, idx_t start, idx_t vector_count,
                                                         const SelectionVector &sel, idx_t sel_count) {
	D_ASSERT(layout.mode != DictFSSTMode::FSST_ONLY);
	D_ASSERT(sel_count <= vector_count / 64);
	EnsureDictionary();
	SelectionVector selected_indices(MaxValue<idx_t>(sel_count, 1));
	constexpr auto group_size = BitpackingPrimitives::BITPACKING_ALGORITHM_GROUP_SIZE;
	uint32_t group[group_size];
	idx_t loaded_group = NumericLimits<idx_t>::Maximum();
	bool invalid_index = false;
	for (idx_t i = 0; i < sel_count; i++) {
		const auto row = start + sel.get_index(i);
		const auto group_start = row - row % group_size;
		if (group_start != loaded_group) {
			const auto byte_offset = (group_start / group_size) * (group_size * layout.dictionary_indices_width / 8);
			const auto byte_count = group_size * layout.dictionary_indices_width / 8;
			auto bytes = layout.dictionary_indices.SubArray(byte_offset, byte_count);
			BitpackingPrimitives::UnPackBlock<uint32_t>(data_ptr_cast(group), bytes.data(),
			                                            layout.dictionary_indices_width);
			loaded_group = group_start;
		}
		const auto index = group[row - group_start];
		invalid_index |= index >= layout.dict_count;
		selected_indices.set_index(i, index);
	}
	if (invalid_index) {
		ThrowDictionaryIndexOutOfBounds();
	}
	result.Dictionary(dictionary, selected_indices, sel_count);
}

void CompressedStringScanState::ScanToDictionaryVector(ColumnSegment &segment, Vector &result, idx_t result_offset,
                                                       idx_t start, idx_t scan_count) {
	D_ASSERT(scan_count == STANDARD_VECTOR_SIZE);
	D_ASSERT(result_offset == 0);

	auto &selvec = GetSelVec(start, scan_count);
	result.Dictionary(dictionary, selvec, scan_count);
	result.Verify();
}

} // namespace dict_fsst
} // namespace duckdb
