//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_aggregate_preaggregation_common.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/common/vector/flat_vector.hpp"

namespace duckdb {

template <class T>
static T *PrepareFlatPreaggregatedGroupTarget(DataChunk &compact_groups) {
	compact_groups.Reset();
	auto &target = compact_groups.data[0];
	target.SetVectorType(VectorType::FLAT_VECTOR);
	return FlatVector::GetDataMutable<T>(target);
}

} // namespace duckdb
