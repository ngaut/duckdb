#include "sljit_native_runtime.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/vector/dictionary_vector.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector/unified_vector_format.hpp"

namespace duckdb {

const_data_ptr_t NativeIntegerSourceData(UnifiedVectorFormat &format, SljitNativeIntegerKind kind) {
	switch (kind) {
	case SljitNativeIntegerKind::INT8:
		return reinterpret_cast<const_data_ptr_t>(UnifiedVectorFormat::GetData<int8_t>(format));
	case SljitNativeIntegerKind::UINT8:
		return reinterpret_cast<const_data_ptr_t>(UnifiedVectorFormat::GetData<uint8_t>(format));
	case SljitNativeIntegerKind::INT16:
		return reinterpret_cast<const_data_ptr_t>(UnifiedVectorFormat::GetData<int16_t>(format));
	case SljitNativeIntegerKind::UINT16:
		return reinterpret_cast<const_data_ptr_t>(UnifiedVectorFormat::GetData<uint16_t>(format));
	case SljitNativeIntegerKind::UINT32:
		return reinterpret_cast<const_data_ptr_t>(UnifiedVectorFormat::GetData<uint32_t>(format));
	case SljitNativeIntegerKind::UINT64:
		return reinterpret_cast<const_data_ptr_t>(UnifiedVectorFormat::GetData<uint64_t>(format));
	case SljitNativeIntegerKind::INT32:
	case SljitNativeIntegerKind::DATE:
		return reinterpret_cast<const_data_ptr_t>(UnifiedVectorFormat::GetData<int32_t>(format));
	case SljitNativeIntegerKind::INT64:
	case SljitNativeIntegerKind::DECIMAL64:
		return reinterpret_cast<const_data_ptr_t>(UnifiedVectorFormat::GetData<int64_t>(format));
	default:
		throw InternalException("Unknown SLJIT native integer kind");
	}
}

data_ptr_t NativeIntegerResultData(Vector &result, SljitNativeIntegerKind kind) {
	switch (kind) {
	case SljitNativeIntegerKind::INT8:
		return reinterpret_cast<data_ptr_t>(FlatVector::GetDataMutable<int8_t>(result));
	case SljitNativeIntegerKind::UINT8:
		return reinterpret_cast<data_ptr_t>(FlatVector::GetDataMutable<uint8_t>(result));
	case SljitNativeIntegerKind::INT16:
		return reinterpret_cast<data_ptr_t>(FlatVector::GetDataMutable<int16_t>(result));
	case SljitNativeIntegerKind::UINT16:
		return reinterpret_cast<data_ptr_t>(FlatVector::GetDataMutable<uint16_t>(result));
	case SljitNativeIntegerKind::UINT32:
		return reinterpret_cast<data_ptr_t>(FlatVector::GetDataMutable<uint32_t>(result));
	case SljitNativeIntegerKind::UINT64:
		return reinterpret_cast<data_ptr_t>(FlatVector::GetDataMutable<uint64_t>(result));
	case SljitNativeIntegerKind::INT32:
	case SljitNativeIntegerKind::DATE:
		return reinterpret_cast<data_ptr_t>(FlatVector::GetDataMutable<int32_t>(result));
	case SljitNativeIntegerKind::INT64:
	case SljitNativeIntegerKind::DECIMAL64:
		return reinterpret_cast<data_ptr_t>(FlatVector::GetDataMutable<int64_t>(result));
	default:
		throw InternalException("Unknown SLJIT native integer kind");
	}
}

const_data_ptr_t NativeSignedIntegerSourceData(UnifiedVectorFormat &format, SljitNativeSignedIntegerWidth width) {
	switch (width) {
	case SljitNativeSignedIntegerWidth::INT8:
		return reinterpret_cast<const_data_ptr_t>(UnifiedVectorFormat::GetData<int8_t>(format));
	case SljitNativeSignedIntegerWidth::INT16:
		return reinterpret_cast<const_data_ptr_t>(UnifiedVectorFormat::GetData<int16_t>(format));
	case SljitNativeSignedIntegerWidth::INT32:
		return reinterpret_cast<const_data_ptr_t>(UnifiedVectorFormat::GetData<int32_t>(format));
	case SljitNativeSignedIntegerWidth::INT64:
		return reinterpret_cast<const_data_ptr_t>(UnifiedVectorFormat::GetData<int64_t>(format));
	default:
		throw InternalException("Unknown SLJIT native signed integer width");
	}
}

} // namespace duckdb
