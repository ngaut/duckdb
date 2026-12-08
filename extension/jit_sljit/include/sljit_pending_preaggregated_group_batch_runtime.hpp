//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_pending_preaggregated_group_batch_runtime.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_grouped_aggregate_input_vector_groups.hpp"
#include "sljit_grouped_aggregate_preaggregated_update_runtime.hpp"
#include "sljit_grouped_aggregate_preaggregation_common_runtime.hpp"
#include "sljit_region_runtime_trace.hpp"
#include "sljit_runtime_batch_runtime.hpp"

#include <array>
#include <type_traits>

namespace duckdb {

enum class SljitPendingRunStrategy : uint8_t { UNDECIDED, BUFFERED, STREAMING };

// Keep one compact group unpublished between source chunks. If an input run crosses a
// vector boundary, its next delta merges into this carry before any hash-table append.
static constexpr idx_t SLJIT_PENDING_PREAGGREGATED_GROUP_CAPACITY = STANDARD_VECTOR_SIZE - 1;

struct SljitPendingPreaggregatedPrimitiveGroupBatch {
	idx_t Count() const {
		return count;
	}

	bool Empty() const {
		return count == 0;
	}

	bool HasPending() const {
		return !Empty();
	}

	void Reset() {
		groups.Reset();
		published_groups.Reset();
		represented_row_count = 0;
		count = 0;
		InvalidateGeneratedAppendProof();
	}

	bool ConfigureGroupOutputTransform(const ExecutionRowPointerGroupKeySource &source) {
		if (!source.HasOutputTransform()) {
			return ClearGroupOutputTransform();
		}
		if (source.output_transform_kind != ExecutionGroupKeyOutputTransformKind::ADD_CONSTANT ||
		    source.cast_kind != ExecutionRowPointerGroupKeyCastKind::NONE ||
		    !SljitSignedAffineGroupPhysicalType(source.source_physical_type) ||
		    !SljitSignedAffineGroupPhysicalType(source.target_physical_type)) {
			return false;
		}
		if (HasGroupOutputTransform()) {
			return group_output_transform_kind == source.output_transform_kind &&
			       group_output_transform_source_type == source.source_type &&
			       group_output_transform_target_type == source.target_type &&
			       group_output_transform_constant == source.output_transform_constant;
		}
		if (HasPending()) {
			return false;
		}
		group_output_transform_kind = source.output_transform_kind;
		group_output_transform_source_type = source.source_type;
		group_output_transform_target_type = source.target_type;
		group_output_transform_constant = source.output_transform_constant;
		return true;
	}

	bool ClearGroupOutputTransform() {
		if (HasGroupOutputTransform() && HasPending()) {
			return false;
		}
		group_output_transform_kind = ExecutionGroupKeyOutputTransformKind::NONE;
		group_output_transform_source_type = LogicalType();
		group_output_transform_target_type = LogicalType();
		group_output_transform_constant = 0;
		published_groups.Reset();
		return true;
	}

	bool HasGroupOutputTransform() const {
		return group_output_transform_kind != ExecutionGroupKeyOutputTransformKind::NONE;
	}

	void BeginGeneratedAppendProof() {
		if (!Empty()) {
			return;
		}
		generated_append_proof_available = true;
		generated_groups_strictly_increasing = true;
	}

	void UpdateGeneratedAppendProof(bool groups_strictly_increasing) {
		generated_groups_strictly_increasing = generated_append_proof_available && groups_strictly_increasing;
	}

	void InvalidateGeneratedAppendProof() {
		generated_append_proof_available = false;
		generated_groups_strictly_increasing = false;
	}

	ExecutionGroupedAggregateAppendProof GeneratedAppendProof() const {
		ExecutionGroupedAggregateAppendProof result;
		result.groups_strictly_increasing = generated_append_proof_available && generated_groups_strictly_increasing;
		return result;
	}

	bool EnsureFixedScratch(
	    const vector<const ExecutionPrimitiveAggregateUpdateLane *> &new_lanes,
	    SljitPreaggregatedPrimitivePayloadLayout payload_layout = SljitPreaggregatedPrimitivePayloadLayout::PER_LANE) {
		const bool fixed_capacity =
		    payload_layout == SljitPreaggregatedPrimitivePayloadLayout::SHARED_AFFINE
		        ? scratch.HasFixedSharedAffineCapacity(lanes, SLJIT_PENDING_PREAGGREGATED_GROUP_CAPACITY)
		        : scratch.payload_layout == SljitPreaggregatedPrimitivePayloadLayout::PER_LANE &&
		              scratch.HasFixedCapacity(lanes, SLJIT_PENDING_PREAGGREGATED_GROUP_CAPACITY);
		if (lanes == new_lanes && fixed_capacity && generated_run_lane_inputs.size() == lanes.size()) {
			return true;
		}
		if (HasPending()) {
			return false;
		}
		lanes = new_lanes;
		const bool prepared = payload_layout == SljitPreaggregatedPrimitivePayloadLayout::SHARED_AFFINE
		                          ? scratch.PrepareFixedSharedAffine(lanes, SLJIT_PENDING_PREAGGREGATED_GROUP_CAPACITY)
		                          : scratch.PrepareFixed(lanes, SLJIT_PENDING_PREAGGREGATED_GROUP_CAPACITY);
		if (!prepared) {
			return false;
		}
		generated_run_lane_inputs.resize(lanes.size());
		return true;
	}

	SljitDataChunkBatch groups;
	// Equivalence keys stay immutable. SQL-visible transformed keys are built in
	// this separate batch only for publication, so a failed update is retry-safe.
	SljitDataChunkBatch published_groups;
	SljitPreaggregatedPrimitiveAggregateScratch scratch;
	// Descriptors are rebound per chunk, but their storage belongs to the pipeline-local pending state.
	SljitPreaggregatedPrimitivePayloadSources payload_sources;
	vector<const ExecutionPrimitiveAggregateUpdateLane *> lanes;
	vector<SljitNativePrimitiveRunLaneInput> generated_run_lane_inputs;
	idx_t represented_row_count = 0;
	idx_t count = 0;

	bool proven_unique_append_active = false;
	bool proven_unique_append_failed = false;
	SljitPendingRunStrategy run_strategy = SljitPendingRunStrategy::UNDECIDED;
	bool generated_append_proof_available = false;
	bool generated_groups_strictly_increasing = false;
	ExecutionGroupKeyOutputTransformKind group_output_transform_kind = ExecutionGroupKeyOutputTransformKind::NONE;
	LogicalType group_output_transform_source_type;
	LogicalType group_output_transform_target_type;
	int64_t group_output_transform_constant = 0;
};

static bool SljitPreparePendingPublishedGroups(ExecutionRegionRuntime &runtime,
                                               SljitPendingPreaggregatedPrimitiveGroupBatch &pending,
                                               DataChunk *&published_groups) {
	published_groups = &pending.groups.chunk;
	if (!pending.HasGroupOutputTransform()) {
		return true;
	}
	if (pending.group_output_transform_kind != ExecutionGroupKeyOutputTransformKind::ADD_CONSTANT ||
	    pending.groups.chunk.ColumnCount() != 1 ||
	    pending.groups.chunk.data[0].GetType() != pending.group_output_transform_source_type) {
		return false;
	}
	pending.published_groups.Ensure(runtime.GetAllocator(),
	                                vector<LogicalType> {pending.group_output_transform_target_type});
	auto &target = pending.published_groups.chunk;
	target.Reset();
	ExecutionRowPointerGroupKeySource source;
	SljitInitializeInputVectorGroupKeySource(0, pending.group_output_transform_source_type,
	                                         pending.group_output_transform_target_type, source);
	source.ready = true;
	source.cast_kind = ExecutionRowPointerGroupKeyCastKind::NONE;
	source.output_transform_kind = pending.group_output_transform_kind;
	source.output_transform_constant = pending.group_output_transform_constant;
	if (!SljitTryMaterializeInputVectorGroupSource(pending.groups.chunk, source, target.data[0], pending.Count(),
	                                               false)) {
		return false;
	}
	target.SetChildCardinality(pending.Count());
	published_groups = &target;
	return true;
}

//! Appending proven-unique groups skips the hash table's lookups, which pays only while the update keeps appending
//! runs: once rows look their groups up (the key showed no runs), the skipped groups cost a final rehash of every group
static void SljitUpdateProvenUniqueAppendContract(ExecutionRegionRuntime &runtime, SljitExecutableRegionOp &op,
                                                  SljitPendingPreaggregatedPrimitiveGroupBatch &pending,
                                                  DataChunk &groups,
                                                  ExecutionGroupedAggregateStateAddressBinding &grouped_state) {
	if (pending.proven_unique_append_failed || pending.run_strategy != SljitPendingRunStrategy::STREAMING) {
		return;
	}
	const auto append_proof = pending.GeneratedAppendProof();
	if (!grouped_state.state->TryEnableProvenUniqueAppend(groups, append_proof)) {
		if (pending.proven_unique_append_active) {
			RecordSljitRegionRuntimePath(runtime, op.Kind(), "proven_unique_append.final_combine_required");
		}
		pending.proven_unique_append_active = false;
		pending.proven_unique_append_failed = true;
		return;
	}
	if (!pending.proven_unique_append_active) {
		RecordSljitRegionRuntimePath(runtime, op.Kind(), "proven_unique_append.enabled");
	}
	if (append_proof.groups_strictly_increasing) {
		RecordSljitRegionRuntimePath(runtime, op.Kind(), "proven_unique_append.producer_order_proof", groups.size());
	}
	pending.proven_unique_append_active = true;
}

static void SljitInvalidateProvenUniqueAppendContract(ExecutionRegionRuntime &runtime, SljitExecutableRegionOp &op,
                                                      SljitPendingPreaggregatedPrimitiveGroupBatch &pending,
                                                      ExecutionGroupedAggregateStateAddressBinding &grouped_state) {
	grouped_state.state->RequireAppendFinalCombine();
	if (pending.proven_unique_append_active) {
		RecordSljitRegionRuntimePath(runtime, op.Kind(), "proven_unique_append.final_combine_required");
	}
	pending.proven_unique_append_active = false;
	pending.proven_unique_append_failed = true;
}

static bool SljitPreaggregatedPrimitiveSingleGroupKeysMatch(DataChunk &left, idx_t left_idx, DataChunk &right,
                                                            idx_t right_idx) {
	if (left.ColumnCount() != 1 || right.ColumnCount() != 1 || left_idx >= left.size() || right_idx >= right.size() ||
	    left.data[0].GetType() != right.data[0].GetType()) {
		return false;
	}
	const auto physical_type = left.data[0].GetType().InternalType();
	if (!TypeIsConstantSize(physical_type)) {
		return false;
	}
	const auto type_size = GetTypeIdSize(physical_type);
	UnifiedVectorFormat left_format;
	UnifiedVectorFormat right_format;
	left.data[0].ToUnifiedFormat(left_format);
	right.data[0].ToUnifiedFormat(right_format);
	const auto left_source_idx = left_format.sel->get_index(left_idx);
	const auto right_source_idx = right_format.sel->get_index(right_idx);
	if (!left_format.validity.RowIsValid(left_source_idx) || !right_format.validity.RowIsValid(right_source_idx)) {
		return false;
	}
	return memcmp(left_format.data + left_source_idx * type_size, right_format.data + right_source_idx * type_size,
	              type_size) == 0;
}

static bool
SljitAppendPreaggregatedPrimitiveGroupRange(ExecutionRegionRuntime &runtime, SljitRegionExecutionScratch &scratch,
                                            idx_t op_idx, SljitExecutableRegionOp &op,
                                            SljitPendingPreaggregatedPrimitiveGroupBatch &pending, DataChunk &groups,
                                            SljitPreaggregatedPrimitiveAggregateScratch &source_scratch,
                                            const vector<const ExecutionPrimitiveAggregateUpdateLane *> &payload_lanes,
                                            idx_t offset, idx_t count, idx_t represented_row_count) {
	if (count == 0) {
		return true;
	}
	if (!pending.groups.Initialized()) {
		pending.groups.EnsureFromChunk(runtime.GetAllocator(), groups);
	}
	if (!pending.EnsureFixedScratch(payload_lanes, source_scratch.payload_layout)) {
		return false;
	}
	if (pending.groups.chunk.ColumnCount() != groups.ColumnCount() || pending.lanes.size() != payload_lanes.size()) {
		return false;
	}
	if (!CanSlicePreaggregatedPrimitiveScratch(source_scratch, payload_lanes, offset, count) ||
	    pending.scratch.payloads.size() != payload_lanes.size() ||
	    pending.Count() + count > SLJIT_PENDING_PREAGGREGATED_GROUP_CAPACITY) {
		return false;
	}
	for (idx_t payload_idx = 0; payload_idx < payload_lanes.size(); payload_idx++) {
		if (pending.scratch.payloads[payload_idx].kind != source_scratch.payloads[payload_idx].kind) {
			return false;
		}
	}
	pending.InvalidateGeneratedAppendProof();
	DataChunk *source_groups = &groups;
	auto &group_slice = scratch.AggregatePreaggregatedGroupSlice(op_idx);
	if (offset != 0 || count != groups.size()) {
		group_slice.Reset();
		group_slice.Slice(groups, offset, offset + count);
		source_groups = &group_slice;
	}
	const auto target_offset = pending.Count();
	if (!CopyPreaggregatedPrimitiveScratchRangeToFixed(source_scratch, payload_lanes, offset, count, pending.scratch,
	                                                   target_offset)) {
		return false;
	}
	auto append_start = SljitRegionStageStart(runtime);
	if (!SljitTryFastAppendFixedAllValid(pending.groups.chunk, *source_groups)) {
		pending.groups.chunk.Append(*source_groups);
	}
	pending.count += count;
	RecordSljitRegionStageRuntime(runtime, op_idx, op.Kind(), "pending_preaggregated_group_append", append_start);
	pending.represented_row_count += represented_row_count;
	return true;
}

static bool SljitFlushPendingPreaggregatedPrimitiveGroups(ExecutionRegionRuntime &runtime,
                                                          SljitRegionExecutionScratch &scratch, idx_t op_idx,
                                                          SljitExecutableRegionOp &op,
                                                          SljitPendingPreaggregatedPrimitiveGroupBatch &pending,
                                                          ExecutionGroupedAggregateStateAddressBinding &grouped_state) {
	if (pending.Empty()) {
		return true;
	}
	pending.groups.chunk.SetChildCardinality(pending.Count());
	if (pending.Count() > pending.scratch.group_row_counts.size()) {
		return false;
	}
	DataChunk *published_groups;
	if (!SljitPreparePendingPublishedGroups(runtime, pending, published_groups)) {
		return false;
	}
	SljitUpdateProvenUniqueAppendContract(runtime, op, pending, *published_groups, grouped_state);
	if (!pending.proven_unique_append_active) {
		SljitTryReserveGroupedAggregateGroups(runtime, scratch, op_idx, op, grouped_state, pending.Count());
	}
	if (!TryExecutePreaggregatedGroupedPrimitiveAggregateUpdateBatches(runtime, scratch, op_idx, op, *published_groups,
	                                                                   pending.scratch, pending.lanes, grouped_state,
	                                                                   pending.represented_row_count, false)) {
		return false;
	}
	if (pending.HasGroupOutputTransform()) {
		RecordSljitRegionRuntimePath(runtime, op.Kind(), "pending_group_output_transform.add_constant",
		                             pending.Count());
	}
	RecordSljitRegionMaterializationElision(runtime, op.Kind(), "pending_preaggregated_grouped_update_flush",
	                                        pending.represented_row_count);
	pending.Reset();
	return true;
}

static bool SljitBufferPreaggregatedPrimitiveGroups(
    ExecutionRegionRuntime &runtime, SljitRegionExecutionScratch &scratch, idx_t op_idx, SljitExecutableRegionOp &op,
    DataChunk &groups, SljitPreaggregatedPrimitiveAggregateScratch &source_scratch,
    const vector<const ExecutionPrimitiveAggregateUpdateLane *> &payload_lanes,
    ExecutionGroupedAggregateStateAddressBinding &grouped_state, idx_t preaggregated_row_count,
    SljitPendingPreaggregatedPrimitiveGroupBatch &pending, bool finish) {
	if (groups.size() == 0 || groups.ColumnCount() != 1 ||
	    !TypeIsConstantSize(groups.data[0].GetType().InternalType()) ||
	    !CanSlicePreaggregatedPrimitiveScratch(source_scratch, payload_lanes, 0, groups.size())) {
		return false;
	}
	if (!pending.EnsureFixedScratch(payload_lanes, source_scratch.payload_layout)) {
		return false;
	}
	pending.InvalidateGeneratedAppendProof();
	idx_t offset = 0;
	if (!pending.Empty() &&
	    SljitPreaggregatedPrimitiveSingleGroupKeysMatch(pending.groups.chunk, pending.Count() - 1, groups, 0)) {
		idx_t merged_row_count;
		if (!PreaggregatedPrimitiveRepresentedRowCount(source_scratch, 0, 1, merged_row_count) ||
		    !MergePreaggregatedPrimitiveScratchGroup(source_scratch, payload_lanes, 0, pending.scratch,
		                                             pending.Count() - 1)) {
			return false;
		}
		pending.represented_row_count += merged_row_count;
		offset = 1;
		RecordSljitRegionRuntimePath(runtime, op.Kind(), "pending_preaggregated_group_boundary_merge");
	}
	auto append_count = groups.size() - offset;
	if (append_count > 0 && pending.Count() + append_count > SLJIT_PENDING_PREAGGREGATED_GROUP_CAPACITY) {
		const auto fill_count = SLJIT_PENDING_PREAGGREGATED_GROUP_CAPACITY - pending.Count();
		if (fill_count > 0) {
			idx_t fill_row_count;
			if (!PreaggregatedPrimitiveRepresentedRowCount(source_scratch, offset, fill_count, fill_row_count) ||
			    !SljitAppendPreaggregatedPrimitiveGroupRange(runtime, scratch, op_idx, op, pending, groups,
			                                                 source_scratch, payload_lanes, offset, fill_count,
			                                                 fill_row_count)) {
				return false;
			}
			offset += fill_count;
			append_count -= fill_count;
		}
		if (!SljitFlushPendingPreaggregatedPrimitiveGroups(runtime, scratch, op_idx, op, pending, grouped_state)) {
			return false;
		}
	}
	if (append_count > 0) {
		idx_t append_row_count;
		if (!PreaggregatedPrimitiveRepresentedRowCount(source_scratch, offset, append_count, append_row_count) ||
		    !SljitAppendPreaggregatedPrimitiveGroupRange(runtime, scratch, op_idx, op, pending, groups, source_scratch,
		                                                 payload_lanes, offset, append_count, append_row_count)) {
			return false;
		}
	}
	if (finish) {
		if (!SljitFlushPendingPreaggregatedPrimitiveGroups(runtime, scratch, op_idx, op, pending, grouped_state)) {
			return false;
		}
	}
	return true;
}

} // namespace duckdb
