//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_runtime_batch_state.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_batch_layout.hpp"

#include "duckdb/common/allocator.hpp"
#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/common/types/sel_cache.hpp"

namespace duckdb {

//! Rows of a batch, as a chunk that refers to the batch's columns: it owns no vectors of its own
struct SljitSlicedChunk {
	DataChunk &Slice(DataChunk &input, const SelectionVector &selection, idx_t count) {
		return Slice(input, selection, count, [](idx_t) { return true; });
	}

	//! The other columns hold no rows: a caller slices the same columns of every batch
	template <class READS_COLUMN>
	DataChunk &Slice(DataChunk &input, const SelectionVector &selection, idx_t count,
	                 const READS_COLUMN &reads_column) {
		bool matches = chunk.ColumnCount() == input.ColumnCount();
		for (idx_t column = 0; matches && column < input.ColumnCount(); column++) {
			matches = chunk.data[column].GetType() == input.data[column].GetType();
		}
		if (!matches) {
			chunk.Destroy();
			chunk.InitializeEmpty(input.GetTypes());
		}
		SelCache merge_cache;
		for (idx_t column = 0; column < input.ColumnCount(); column++) {
			if (reads_column(column)) {
				chunk.data[column].Reference(input.data[column]);
				chunk.data[column].Slice(selection, count, merge_cache);
			}
		}
		chunk.SetChildCardinality(count);
		return chunk;
	}

	DataChunk chunk;
};

struct SljitDataChunkBatch {
	idx_t Count() const {
		return initialized ? chunk.size() : 0;
	}

	bool Empty() const {
		return Count() == 0;
	}

	bool Initialized() const {
		return initialized;
	}

	idx_t ColumnCount() const {
		return initialized ? chunk.ColumnCount() : 0;
	}

	void Ensure(Allocator &allocator, const vector<LogicalType> &types) {
		if (initialized) {
			return;
		}
		chunk.Initialize(allocator, types);
		initialized = true;
	}

	void EnsureFromChunk(Allocator &allocator, DataChunk &source) {
		if (initialized) {
			return;
		}
		chunk.Initialize(allocator, source.GetTypes());
		initialized = true;
	}

	void Ensure(Allocator &allocator, const SljitBatchLayout &layout) {
		if (!initialized) {
			Ensure(allocator, layout.Types());
		}
	}

	void Reset() {
		if (initialized) {
			chunk.Reset();
		}
	}

	DataChunk chunk;
	bool initialized = false;
};

struct SljitDeferredBuildState {
	enum class Status : uint8_t { UNBUILT, READY, BLOCKED };

	bool Built() const {
		return status != Status::UNBUILT;
	}

	bool Ready() const {
		return status == Status::READY;
	}

	void MarkReady() {
		status = Status::READY;
		blocker.clear();
	}

	bool Block(const char *blocker_p) {
		status = Status::BLOCKED;
		blocker = blocker_p;
		return false;
	}

	Status status = Status::UNBUILT;
	string blocker;
};

} // namespace duckdb
