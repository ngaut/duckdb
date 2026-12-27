//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/execution_chunk_coalescer.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/execution/execution_region_kernel.hpp"

namespace duckdb {

//! Core-owned compaction policy. Encodings useful to consumers pass through unchanged.
struct ExecutionChunkCoalescer {
	//! The fewest rows of a chunk a region takes as it is: smaller chunks are copied into batches. A region costs about
	//! as much per call, its own sink or DuckDB's, as copying a few hundred rows
	static constexpr idx_t MIN_PASSTHROUGH_ROWS = STANDARD_VECTOR_SIZE / 4;
	//! ... of a chunk whose copy costs more than its bytes: strings of a storage dictionary, which consumers handle
	//! once per entry, or columns still to be read, of which a filter may keep few rows
	static constexpr idx_t MIN_ENCODED_PASSTHROUGH_ROWS = STANDARD_VECTOR_SIZE / 8;
	//! Whether a chunk goes on as it is, after the rows batched before it; other chunks are copied into a batch
	DUCKDB_API static bool PassesThrough(const DataChunk &input, bool defers_columns);
	DUCKDB_API static void Append(DataChunk &target, DataChunk &input);

private:
	static bool CanAppend(const DataChunk &input);
};

//! Buffers within the executor's partition boundary; it never owns source cursors or sink backpressure.
class DUCKDB_API ExecutionCoalescingChunkStep final : public ExecutionRegionChunkStep {
public:
	ExecutionCoalescingChunkStep(Allocator &allocator, unique_ptr<ExecutionRegionChunkStep> consumer);
	SinkResultType ExecuteChunk(DataChunk &input, ExecutionSourceChunkProof proof) override;
	SinkResultType FlushChunks() override;
	SinkResultType FinishChunks() override;
	optional_ptr<DataChunk> ContinuesNatively(DataChunk &input, ExecutionSourceChunkProof proof) override;
	optional_ptr<ExecutionSourceReadChoice> SourceReadChoice() override;

private:
	SinkResultType FlushBuffered();

private:
	Allocator &allocator;
	unique_ptr<ExecutionRegionChunkStep> consumer;
	DataChunk buffered;
	//! What the sources prove about every buffered row
	ExecutionSourceChunkProof buffered_proof;
	bool initialized = false;
	bool finished = false;
};

} // namespace duckdb
