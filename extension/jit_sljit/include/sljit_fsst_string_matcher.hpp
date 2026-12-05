//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_fsst_string_matcher.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/planner/table_filter_state.hpp"

namespace duckdb {

struct SljitNativePredicate;

//! A deterministic automaton over bytes that accepts the strings a predicate over one string column selects
struct SljitStringPatternAutomaton {
	//! The states a byte's column holds
	static constexpr idx_t COLUMN_STATES = 64;

	//! transitions[state * 256 + byte]
	vector<uint8_t> transitions;
	//! columns[byte * COLUMN_STATES + state], the transitions by byte: one table lookup moves every state over a byte.
	//! Empty when the automaton has more states
	vector<uint8_t> columns;
	vector<bool> accepting;

	idx_t StateCount() const {
		return accepting.size();
	}
};

//! Whether the automaton can express a predicate over one string column
bool SljitStringPatternAutomatonSupports(const SljitNativePredicate &predicate);
//! Builds the automaton of a predicate over one string column, or returns false for a predicate it cannot express
bool TryBuildSljitStringPatternAutomaton(const SljitNativePredicate &predicate,
                                         unique_ptr<SljitStringPatternAutomaton> &result);

//! Runs the automaton over FSST codes: every symbol advances it by the symbol's bytes at once
unique_ptr<CompressedStringMatcher> CreateSljitFSSTStringMatcher(const SljitStringPatternAutomaton &automaton,
                                                                 const uint8_t *symbol_lengths,
                                                                 const uint64_t *symbols);

} // namespace duckdb
