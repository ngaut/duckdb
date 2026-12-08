//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_hash_join_all_valid_probe_api.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_hash_join_runtime.hpp"

namespace duckdb {

//! Probes a no-chain table on a single key, leaving the matching probe rows and their build rows in the input's probe
//! lists, in row order, as many as its selected count. False when the probe does not take the input
bool SljitTryListAllValidSingleKeyNoChainMatches(bool selected, const SljitNativeHashJoinProbePlan &plan,
                                                 SljitNativeRegularHashJoinProbeInput &input);

} // namespace duckdb
