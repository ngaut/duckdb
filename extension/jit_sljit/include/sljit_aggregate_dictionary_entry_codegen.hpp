//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_aggregate_dictionary_entry_codegen.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_region_executable.hpp"

namespace duckdb {

//! The aggregates by dictionary entry (SljitDictionaryEntryAggregate) of an ungrouped kernel that adds the payloads of
//! the rows `predicate` keeps, over the kernel's sources; nothing where no source is read only through CASE conditions
//! or the entry kernel does not compile. False only on an error
bool SljitTryBuildDictionaryEntryAggregate(const ExecutionExpressionIR &predicate,
                                           const vector<SljitNativeRegionExpressionPlan> &payloads,
                                           const vector<ExecutionRegionAggregateInput> &aggregates,
                                           const vector<bool> &source_not_null,
                                           shared_ptr<SljitDictionaryEntryAggregate> &result, string &error);

} // namespace duckdb
