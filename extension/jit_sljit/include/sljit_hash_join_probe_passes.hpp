//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_hash_join_probe_passes.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_region_plan.hpp"

namespace duckdb {

//! Probes a hash table that is not a perfect hash table's dictionaries, whatever the join's keys, conditions and
//! output: lists the chunk's rows whose keys have a build row, then makes the join's output of the list. A chunk whose
//! matches exceed the output's capacity leaves the input unfinished, and the next call goes on. A residual predicate is
//! the caller's to evaluate, on every match. Returns the probe's stage
const char *SljitExecuteHashJoinProbePasses(const SljitNativeHashJoinProbePlan &plan,
                                            SljitNativeRegularHashJoinProbeInput &input,
                                            SljitHashJoinMarkSelectionMode mark_selection_mode);

//! For a consumer that folds an inner join's matches itself: leaves them in the input's probe lists, as many as its
//! selected count. False, with nothing done, where a row can have several matches, a match can still be
//! rejected or the table finds no build row
bool SljitTryListHashJoinMatches(const SljitNativeHashJoinProbePlan &plan, SljitNativeRegularHashJoinProbeInput &input);

} // namespace duckdb
