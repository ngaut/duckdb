//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_aggregate_preaggregation.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_aggregate_primitive_preaggregation_runtime.hpp"
#include "sljit_aggregate_preaggregation_common.hpp"

#include "duckdb/common/operator/cast_operators.hpp"
#include "duckdb/common/operator/subtract.hpp"
#include "duckdb/common/types/hugeint.hpp"
#include "duckdb/common/types/uhugeint.hpp"
#include "duckdb/common/vector/unified_vector_format.hpp"
#include <array>
#include <type_traits>

namespace duckdb {

template <class TARGET_DISPATCH>
static bool SljitDispatchPreaggregatedInputVectorGroupTargetType(PhysicalType target_type, TARGET_DISPATCH &dispatch) {
	switch (target_type) {
	case PhysicalType::INT8:
		return dispatch.template Execute<int8_t>();
	case PhysicalType::INT16:
		return dispatch.template Execute<int16_t>();
	case PhysicalType::INT32:
		return dispatch.template Execute<int32_t>();
	case PhysicalType::INT64:
		return dispatch.template Execute<int64_t>();
	case PhysicalType::UINT8:
		return dispatch.template Execute<uint8_t>();
	case PhysicalType::UINT16:
		return dispatch.template Execute<uint16_t>();
	case PhysicalType::UINT32:
		return dispatch.template Execute<uint32_t>();
	case PhysicalType::UINT64:
		return dispatch.template Execute<uint64_t>();
	case PhysicalType::INT128:
		return dispatch.template Execute<hugeint_t>();
	case PhysicalType::UINT128:
		return dispatch.template Execute<uhugeint_t>();
	default:
		return false;
	}
}

struct SljitPreaggregatedInputVectorGroupKeySource {
	const ExecutionRowPointerGroupKeySource *source = nullptr;
	UnifiedVectorFormat format;
	idx_t count = 0;
	//! Proven when the source or its validity mask cannot hold NULL; the full-batch proof is only taken on demand,
	//! because run sampling rejects most batches after a few rows
	bool rows_all_valid = false;
};

template <class TARGET_TYPE, class SOURCE_TYPE>
static bool SljitLoadIntegralCompressedPreaggregatedGroupKey(const UnifiedVectorFormat &format, idx_t source_idx,
                                                             int64_t minimum, TARGET_TYPE &key) {
	if constexpr (!std::is_unsigned<TARGET_TYPE>::value || !std::is_signed<SOURCE_TYPE>::value) {
		return false;
	} else {
		SOURCE_TYPE typed_minimum;
		SOURCE_TYPE compressed;
		return TryCast::Operation<int64_t, SOURCE_TYPE>(minimum, typed_minimum, false) &&
		       TrySubtractOperator::Operation<SOURCE_TYPE, SOURCE_TYPE, SOURCE_TYPE>(
		           UnifiedVectorFormat::GetData<SOURCE_TYPE>(format)[source_idx], typed_minimum, compressed) &&
		       TryCast::Operation<SOURCE_TYPE, TARGET_TYPE>(compressed, key, false);
	}
}

static bool SljitPreparePreaggregatedInputVectorGroupKeySource(DataChunk &input,
                                                               const ExecutionRowPointerGroupKeySource &source,
                                                               SljitPreaggregatedInputVectorGroupKeySource &prepared) {
	prepared = SljitPreaggregatedInputVectorGroupKeySource();
	if (!source.ready || source.source_kind != ExecutionRowPointerGroupKeySourceKind::INPUT_VECTOR ||
	    source.input_vector_index >= input.ColumnCount() ||
	    input.data[source.input_vector_index].GetType() != source.source_type ||
	    !SljitPreaggregationInputVectorGroupCastSupported(source)) {
		return false;
	}
	prepared.source = &source;
	input.data[source.input_vector_index].ToUnifiedFormat(prepared.format);
	prepared.count = input.size();
	prepared.rows_all_valid = source.all_valid || prepared.format.validity.CannotHaveNull();
	if (source.HasOutputTransform()) {
		if (source.output_transform_kind != ExecutionGroupKeyOutputTransformKind::ADD_CONSTANT) {
			return false;
		}
		const auto guard_idx = source.output_transform_validity_guard_index;
		if (guard_idx != DConstants::INVALID_INDEX) {
			if (guard_idx >= input.ColumnCount()) {
				return false;
			}
			UnifiedVectorFormat guard_format;
			input.data[guard_idx].ToUnifiedFormat(guard_format);
			if (!SljitPreaggregatedFormatRowsAllValid(guard_format, input.size())) {
				return false;
			}
		}
	}
	return true;
}

template <class TARGET_TYPE>
static bool SljitLoadPreaggregatedInputVectorGroupKey(SljitPreaggregatedInputVectorGroupKeySource &prepared,
                                                      idx_t row_idx, TARGET_TYPE &key) {
	auto &source = *prepared.source;
	const auto source_idx = prepared.format.sel->get_index(row_idx);
	if (!prepared.rows_all_valid && !prepared.format.validity.RowIsValid(source_idx)) {
		return false;
	}
	switch (source.cast_kind) {
	case ExecutionRowPointerGroupKeyCastKind::NONE:
		if (!source.HasOutputTransform() && source.source_physical_type != source.target_physical_type) {
			return false;
		}
		key = UnifiedVectorFormat::GetData<TARGET_TYPE>(prepared.format)[source_idx];
		return true;
	case ExecutionRowPointerGroupKeyCastKind::INT64_TO_INT32:
		if constexpr (std::is_same<TARGET_TYPE, int32_t>::value) {
			const auto value = UnifiedVectorFormat::GetData<int64_t>(prepared.format)[source_idx];
			if (source.unchecked_integral_cast) {
				key = static_cast<int32_t>(value);
				return true;
			}
			return TryCast::Operation<int64_t, int32_t>(value, key, false);
		}
		return false;
	case ExecutionRowPointerGroupKeyCastKind::INT64_TO_INT16:
		if constexpr (std::is_same<TARGET_TYPE, int16_t>::value) {
			const auto value = UnifiedVectorFormat::GetData<int64_t>(prepared.format)[source_idx];
			if (source.unchecked_integral_cast) {
				key = static_cast<int16_t>(value);
				return true;
			}
			return TryCast::Operation<int64_t, int16_t>(value, key, false);
		}
		return false;
	case ExecutionRowPointerGroupKeyCastKind::INT32_TO_INT8:
		if constexpr (std::is_same<TARGET_TYPE, int8_t>::value) {
			const auto value = UnifiedVectorFormat::GetData<int32_t>(prepared.format)[source_idx];
			if (source.unchecked_integral_cast) {
				key = static_cast<int8_t>(value);
				return true;
			}
			return TryCast::Operation<int32_t, int8_t>(value, key, false);
		}
		return false;
	case ExecutionRowPointerGroupKeyCastKind::INTEGRAL_COMPRESS:
		switch (source.source_physical_type) {
		case PhysicalType::INT8:
			return SljitLoadIntegralCompressedPreaggregatedGroupKey<TARGET_TYPE, int8_t>(prepared.format, source_idx,
			                                                                             source.cast_constant, key);
		case PhysicalType::INT16:
			return SljitLoadIntegralCompressedPreaggregatedGroupKey<TARGET_TYPE, int16_t>(prepared.format, source_idx,
			                                                                              source.cast_constant, key);
		case PhysicalType::INT32:
			return SljitLoadIntegralCompressedPreaggregatedGroupKey<TARGET_TYPE, int32_t>(prepared.format, source_idx,
			                                                                              source.cast_constant, key);
		case PhysicalType::INT64:
			return SljitLoadIntegralCompressedPreaggregatedGroupKey<TARGET_TYPE, int64_t>(prepared.format, source_idx,
			                                                                              source.cast_constant, key);
		default:
			return false;
		}
	default:
		return false;
	}
}

} // namespace duckdb
