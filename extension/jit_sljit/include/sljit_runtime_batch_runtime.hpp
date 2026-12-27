//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_runtime_batch_runtime.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_runtime_batch_state.hpp"
#include "sljit_region_executable.hpp"
#include "sljit_region_runtime_trace.hpp"

#include "duckdb/common/types.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector/dictionary_vector.hpp"
#include "duckdb/common/vector/unified_vector_format.hpp"
#include "duckdb/execution/execution_chunk_coalescer.hpp"
#include "duckdb/execution/execution_region_runtime.hpp"

#include <chrono>
#include <cstring>

namespace duckdb {

static bool SljitSourceVectorKnownAllValid(Vector &source) {
	switch (source.GetVectorType()) {
	case VectorType::FLAT_VECTOR:
		return FlatVector::Validity(source).CannotHaveNull();
	case VectorType::CONSTANT_VECTOR:
		return !ConstantVector::IsNull(source);
	case VectorType::DICTIONARY_VECTOR: {
		auto &child = DictionaryVector::Child(source);
		return child.GetVectorType() == VectorType::FLAT_VECTOR && FlatVector::Validity(child).CannotHaveNull();
	}
	default:
		return false;
	}
}

static bool SljitVectorCanFastAppendFixedAllValid(Vector &target, Vector &source, idx_t new_count) {
	if (target.GetType() != source.GetType()) {
		return false;
	}
	if (target.GetVectorType() != VectorType::FLAT_VECTOR) {
		return false;
	}
	if (FlatVector::GetCapacity(target) < new_count) {
		return false;
	}
	if (FlatVector::Validity(target).CanHaveNull() || !SljitSourceVectorKnownAllValid(source)) {
		return false;
	}
	const auto physical_type = target.GetType().InternalType();
	return TypeIsConstantSize(physical_type);
}

template <class T>
static void SljitCopyFixedWidthSelectedAllValid(const UnifiedVectorFormat &source_format, data_ptr_t target_data,
                                                idx_t append_count) {
	auto source_data = reinterpret_cast<const T *>(source_format.data);
	auto target = reinterpret_cast<T *>(target_data);
	for (idx_t row_idx = 0; row_idx < append_count; row_idx++) {
		target[row_idx] = source_data[source_format.sel->get_index(row_idx)];
	}
}

static void SljitCopyFixedWidthUnifiedAllValid(const UnifiedVectorFormat &source_format, data_ptr_t target_data,
                                               idx_t append_count, idx_t type_size) {
	if (source_format.sel == FlatVector::IncrementalSelectionVector()) {
		memcpy(target_data, source_format.data, append_count * type_size);
		return;
	}
	switch (type_size) {
	case sizeof(uint8_t):
		SljitCopyFixedWidthSelectedAllValid<uint8_t>(source_format, target_data, append_count);
		return;
	case sizeof(uint16_t):
		SljitCopyFixedWidthSelectedAllValid<uint16_t>(source_format, target_data, append_count);
		return;
	case sizeof(uint32_t):
		SljitCopyFixedWidthSelectedAllValid<uint32_t>(source_format, target_data, append_count);
		return;
	case sizeof(uint64_t):
		SljitCopyFixedWidthSelectedAllValid<uint64_t>(source_format, target_data, append_count);
		return;
	default:
		break;
	}
	for (idx_t row_idx = 0; row_idx < append_count; row_idx++) {
		const auto source_idx = source_format.sel->get_index(row_idx);
		memcpy(target_data + row_idx * type_size, source_format.data + source_idx * type_size, type_size);
	}
}

static void SljitFastAppendFixedAllValidVector(Vector &target, Vector &source, idx_t target_count, idx_t append_count,
                                               idx_t new_count) {
	const auto physical_type = target.GetType().InternalType();
	const auto type_size = GetTypeIdSize(physical_type);
	auto target_data = FlatVector::GetDataMutable(target) + target_count * type_size;
	if (source.GetVectorType() == VectorType::FLAT_VECTOR) {
		// scans hand over flat vectors, whose rows are contiguous
		memcpy(target_data, FlatVector::GetData(source), append_count * type_size);
	} else {
		UnifiedVectorFormat source_format;
		source.ToUnifiedFormat(source_format);
		SljitCopyFixedWidthUnifiedAllValid(source_format, target_data, append_count, type_size);
	}
	FlatVector::SetSize(target, new_count);
}

static bool SljitTryFastAppendFixedAllValid(DataChunk &target, DataChunk &source) {
	const auto append_count = source.size();
	if (append_count == 0) {
		return true;
	}
	if (target.ColumnCount() != source.ColumnCount()) {
		return false;
	}
	const auto target_count = target.size();
	const auto new_count = target_count + append_count;
	if (new_count > STANDARD_VECTOR_SIZE) {
		return false;
	}
	for (idx_t col_idx = 0; col_idx < target.ColumnCount(); col_idx++) {
		if (!SljitVectorCanFastAppendFixedAllValid(target.data[col_idx], source.data[col_idx], new_count)) {
			return false;
		}
	}
	for (idx_t col_idx = 0; col_idx < target.ColumnCount(); col_idx++) {
		SljitFastAppendFixedAllValidVector(target.data[col_idx], source.data[col_idx], target_count, append_count,
		                                   new_count);
	}
	target.CheckCardinality(new_count);
	return true;
}

static bool SljitChunkCarriesGlobalDictionary(const DataChunk &chunk) {
	for (idx_t col_idx = 0; col_idx < chunk.ColumnCount(); col_idx++) {
		if (DictionaryVector::IsGlobalDictionary(chunk.data[col_idx])) {
			return true;
		}
	}
	return false;
}

//! The fewest rows of a chunk, of the source or of a step's output, that the region's next step takes uncopied. An
//! ungrouped aggregate, generated or DuckDB's own, costs about as much per call as copying a few hundred rows; any
//! other sink pays a cost per call that batching saves up to half a vector
static idx_t SljitMinPassthroughRows(const vector<SljitExecutableRegionOp> &ops) {
	if (!ops.empty() && ops.back().Kind() == SljitNativeRegionOpKind::AGGREGATE_UPDATE &&
	    ops.back().AggregateUpdate().plan.sink_info.Kind() == ExecutionRegionSinkKind::UNGROUPED_AGGREGATE_UPDATE) {
		return STANDARD_VECTOR_SIZE / 4;
	}
	return ExecutionChunkCoalescer::MIN_PASSTHROUGH_ROWS;
}

template <class FLUSH_BATCH, class EXECUTE_BATCH>
static bool SljitAppendChunkToInitializedBatch(ExecutionRegionRuntime &runtime, DataChunk &batch, DataChunk &chunk,
                                               idx_t min_passthrough_rows, idx_t trace_op_idx,
                                               optional_ptr<const SljitExecutableRegionOp> trace_op,
                                               const char *append_phase, FLUSH_BATCH flush_batch,
                                               EXECUTE_BATCH execute_batch) {
	if (chunk.size() == 0) {
		return false;
	}
	// Appending flattens: a column carrying a global dictionary keeps it for a dictionary-narrowing hash join build
	if (batch.ColumnCount() != chunk.ColumnCount() || SljitChunkCarriesGlobalDictionary(chunk)) {
		if (flush_batch()) {
			return true;
		}
		return execute_batch(chunk);
	}
	if (batch.size() + chunk.size() > STANDARD_VECTOR_SIZE) {
		if (flush_batch()) {
			return true;
		}
	}
	if (chunk.size() >= min_passthrough_rows && batch.size() == 0) {
		return execute_batch(chunk);
	}
	const bool trace_append = trace_op && append_phase;
	std::chrono::steady_clock::time_point append_stage_start;
	if (trace_append) {
		append_stage_start = SljitRegionStageStart(runtime);
	}
	ExecutionChunkCoalescer::Append(batch, chunk);
	if (trace_append) {
		RecordSljitRegionStageRuntime(runtime, trace_op_idx, trace_op->Kind(), append_phase, append_stage_start);
	}
	if (batch.size() == STANDARD_VECTOR_SIZE) {
		if (flush_batch()) {
			return true;
		}
	}
	return false;
}

template <class EXECUTE_BATCH>
static bool SljitFlushDataChunkBatch(DataChunk &batch, EXECUTE_BATCH execute_batch) {
	if (batch.size() == 0) {
		return false;
	}
	if (execute_batch(batch)) {
		return true;
	}
	batch.Reset();
	return false;
}

} // namespace duckdb
