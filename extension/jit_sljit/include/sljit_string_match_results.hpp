//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_string_match_results.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_region_executable.hpp"
#include "sljit_region_runtime_source.hpp"
#include "sljit_typed_expression_plan.hpp"

#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/common/vector/dictionary_vector.hpp"
#include "duckdb/common/vector/flat_vector.hpp"

namespace duckdb {

struct SljitStringMatchDictionaryCache {
	const SljitStringMatch *match = nullptr;
	string dictionary_id;
	vector<uint8_t> results;
	//! the results of a batch's rows (SljitReadStringMatchOnlySourcesAsOutcomes)
	vector<uint8_t> outcomes;
};

//! Whether a batch matches a string source once per entry of its dictionary: the source is a dictionary vector whose
//! dictionary is flat, and no larger than the batch or shared by the batches of a storage segment, which has at least
//! as many rows as entries
static bool SljitStringMatchHasDictionary(const Vector &source, idx_t count) {
	if (source.GetVectorType() != VectorType::DICTIONARY_VECTOR) {
		return false;
	}
	auto dictionary_size = DictionaryVector::DictionarySize(source);
	return dictionary_size.IsValid() &&
	       (dictionary_size.GetIndex() <= count || !DictionaryVector::DictionaryId(source).empty()) &&
	       DictionaryVector::Child(source).GetVectorType() == VectorType::FLAT_VECTOR;
}

//! A string match's result for each entry of its source's dictionary in this batch, FALSE for a NULL entry, when the
//! batch matches that source per entry and its dictionary is the data the kernel indexes; nullptr otherwise. A
//! storage dictionary keeps its id across batches: the results computed for it are kept for the next batch
static const uint8_t *SljitStringMatchDictionaryResults(const Vector &source, const_data_ptr_t source_data,
                                                        const SljitStringMatch &match, idx_t count,
                                                        SljitStringMatchDictionaryCache &cache) {
	D_ASSERT(!match.list_has_null);
	if (!SljitStringMatchHasDictionary(source, count)) {
		return nullptr;
	}
	auto &dictionary = DictionaryVector::Child(source);
	auto entries = FlatVector::GetData<string_t>(dictionary);
	if (const_data_ptr_cast(entries) != source_data) {
		return nullptr;
	}
	const auto entry_count = DictionaryVector::DictionarySize(source).GetIndex();
	const auto &dictionary_id = DictionaryVector::DictionaryId(source);
	if (!dictionary_id.empty() && cache.match == &match && cache.dictionary_id == dictionary_id &&
	    cache.results.size() == entry_count) {
		return cache.results.data();
	}
	auto &validity = FlatVector::Validity(dictionary);
	cache.results.resize(entry_count);
	for (idx_t entry_idx = 0; entry_idx < entry_count; entry_idx++) {
		cache.results[entry_idx] = validity.RowIsValid(entry_idx) && match.Matches(entries[entry_idx]) != match.negated;
	}
	cache.match = &match;
	cache.dictionary_id = dictionary_id;
	return cache.results.data();
}

struct SljitStringMatchFormulaCache {
	const SljitStringMatchFormula *formula = nullptr;
	string dictionary_id;
	vector<uint8_t> results;
};

//! Whether each entry of the dictionary of the formula's source passes it, when the batch brings that source as a
//! dictionary whose entries are the data the kernel indexes; nullptr otherwise. Each entry costs an evaluation, as each
//! row would, so a dictionary of this batch alone is evaluated only when it is at most an eighth the batch's size. The
//! results of a storage dictionary are kept for the segment's next batch
static const uint8_t *SljitStringMatchFormulaPassTable(const Vector &source, const_data_ptr_t source_data,
                                                       const SljitStringMatchFormula &formula, idx_t count,
                                                       SljitStringMatchFormulaCache &cache) {
	if (!SljitStringMatchHasDictionary(source, count)) {
		return nullptr;
	}
	auto &dictionary = DictionaryVector::Child(source);
	auto entries = FlatVector::GetData<string_t>(dictionary);
	if (const_data_ptr_cast(entries) != source_data) {
		return nullptr;
	}
	const auto entry_count = DictionaryVector::DictionarySize(source).GetIndex();
	const auto &dictionary_id = DictionaryVector::DictionaryId(source);
	if (!dictionary_id.empty() && cache.formula == &formula && cache.dictionary_id == dictionary_id &&
	    cache.results.size() == entry_count) {
		return cache.results.data();
	}
	if (dictionary_id.empty() && entry_count * 8 > count) {
		return nullptr;
	}
	auto &validity = FlatVector::Validity(dictionary);
	cache.results.resize(entry_count);
	for (idx_t entry_idx = 0; entry_idx < entry_count; entry_idx++) {
		cache.results[entry_idx] = formula.Passes(entries[entry_idx], validity.RowIsValid(entry_idx));
	}
	cache.formula = &formula;
	cache.dictionary_id = dictionary_id;
	return cache.results.data();
}

//! The batch's results of a kernel's string matches, numbered as the kernel numbers them, kept in caches: nullptr for
//! a match whose source is no small dictionary in this batch, and nullptr for a kernel without matches
static const uint8_t *const *SljitBindStringMatchResults(const vector<SljitStringMatch> &matches, DataChunk &input,
                                                         const vector<idx_t> &source_indices,
                                                         const const_data_ptr_t *source_data, idx_t count,
                                                         vector<SljitStringMatchDictionaryCache> &caches,
                                                         vector<const uint8_t *> &results) {
	if (matches.empty()) {
		return nullptr;
	}
	caches.resize(matches.size());
	results.resize(matches.size());
	for (idx_t match_idx = 0; match_idx < matches.size(); match_idx++) {
		auto &match = matches[match_idx];
		results[match_idx] =
		    SljitStringMatchDictionaryResults(input.data[source_indices[match.source_index]],
		                                      source_data[match.source_index], match, count, caches[match_idx]);
	}
	return results.data();
}

//! A source the kernel reads only through string matches whose NULL decides FALSE (SljitCombinedSourceFacts::
//! match_only_sources) is no string in a batch that matches it per dictionary entry: each match's results become a flat
//! column of outcomes, one per row, so that neither the dictionary's selection nor its NULLs keep the batch off the
//! loops for flat rows without NULLs
static void SljitReadStringMatchOnlySourcesAsOutcomes(const SljitCombinedSourceFacts &source_facts, DataChunk &input,
                                                      const vector<idx_t> &source_indices, idx_t count,
                                                      vector<SljitStringMatchDictionaryCache> &caches,
                                                      vector<const uint8_t *> &results,
                                                      SljitSourceVectorScratch &sources) {
	auto &match_only = source_facts.match_only_sources;
	for (idx_t match_idx = 0; match_idx < source_facts.string_matches.size(); match_idx++) {
		const auto source_idx = source_facts.string_matches[match_idx].source_index;
		if (!match_only[source_idx]) {
			continue;
		}
		auto &source = input.data[source_indices[source_idx]];
		if (!SljitStringMatchHasDictionary(source, count)) {
			continue;
		}
		if (!results[match_idx]) {
			// the source was prepared as valid for its results' sake
			throw InternalException("SLJIT aggregate kernel matched a dictionary source without its results");
		}
		auto &entries = DictionaryVector::SelVector(source);
		auto &outcomes = caches[match_idx].outcomes;
		outcomes.resize(input.size());
		for (idx_t row_idx = 0; row_idx < input.size(); row_idx++) {
			outcomes[row_idx] = results[match_idx][entries.get_index(row_idx)];
		}
		results[match_idx] = outcomes.data();
		sources.SetSelection(source_idx, nullptr);
	}
}

} // namespace duckdb
