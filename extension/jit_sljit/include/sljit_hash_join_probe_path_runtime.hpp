//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_hash_join_probe_path_runtime.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_filter_runtime.hpp"
#include "sljit_hash_join_probe_runtime.hpp"
#include "sljit_hash_join_runtime.hpp"
#include "sljit_native_function_runtime.hpp"
#include "sljit_region_adapter_scratch.hpp"
#include "sljit_region_runtime_trace.hpp"

namespace duckdb {

static idx_t SljitApplyNativeHashJoinResidualPredicate(
    SljitExecutableRegionOp &op, const ExecutionHashJoinProbeBinding &probe, DataChunk &input, Vector &row_pointers,
    SelectionVector &match_selection, idx_t count, DataChunk *residual_chunk, SelectionVector *residual_selection,
    SelectionVector *compact_match_selection, Vector *compact_row_pointers,
    SljitExpressionAdapterScratch *adapter_scratch, optional_ptr<ExecutionOperatorStageRecorder> recorder) {
	if (!op.HashJoinProbe().plan.residual_predicate) {
		return count;
	}
	if (!residual_chunk || !residual_selection || !compact_match_selection || !compact_row_pointers ||
	    !adapter_scratch) {
		throw InternalException("SLJIT native hash join residual predicate requires residual scratch state");
	}
	auto &residual_filter = op.HashJoinProbe().residual_filter;
	if (count == 0) {
		return 0;
	}

	residual_chunk->Reset();
	ExecutionMaterializeHashJoinResidualSources(probe, input, row_pointers, match_selection, count, *residual_chunk,
	                                            recorder);

	const auto selected_count =
	    SljitSelectExpression(residual_filter, *residual_chunk, *residual_selection, *adapter_scratch);
	compact_row_pointers->SetVectorType(VectorType::FLAT_VECTOR);
	auto row_pointer_data = FlatVector::GetDataMutable<data_ptr_t>(row_pointers);
	auto compact_row_pointer_data = FlatVector::GetDataMutable<data_ptr_t>(*compact_row_pointers);
	for (idx_t out_idx = 0; out_idx < selected_count; out_idx++) {
		auto dense_idx = residual_selection->get_index(out_idx);
		if (dense_idx >= count) {
			throw InternalException("SLJIT native hash join residual predicate selected row out of range");
		}
		compact_match_selection->set_index(out_idx, match_selection.get_index(dense_idx));
		compact_row_pointer_data[out_idx] = row_pointer_data[dense_idx];
	}
	for (idx_t out_idx = 0; out_idx < selected_count; out_idx++) {
		match_selection.set_index(out_idx, compact_match_selection->get_index(out_idx));
		row_pointer_data[out_idx] = compact_row_pointer_data[out_idx];
	}
	FlatVector::SetSize(row_pointers, count_t(selected_count));
	return selected_count;
}

static SljitNativeRegularHashJoinProbeInput SljitPrepareRegularHashJoinProbeInput(
    ExecutionRegionRuntime &runtime, idx_t op_idx, SljitNativeRegionOpKind op_kind,
    const SljitNativeHashJoinProbePlan &plan, const ExecutionHashJoinTableLayout &layout, DataChunk &input,
    SelectionVector &match_selection, Vector &row_pointers, SljitHashJoinProbeSourceScratch &source_scratch,
    SljitHashJoinProbeDrainState &state, SljitHashJoinProbeLayoutKind table_layout_kind,
    bool allow_unchecked_int64_to_int32, bool rhs_keys_have_null, bool use_bloom_filter) {
	auto vector_setup_stage_start = SljitRegionStageStart(runtime);
	auto source_key0_int64_to_int32 = source_scratch.Prepare(input, plan);
	row_pointers.SetVectorType(VectorType::FLAT_VECTOR);
	auto row_pointer_data = FlatVector::GetDataMutable<data_ptr_t>(row_pointers);
	RecordSljitRegionStageRuntime(runtime, op_idx, op_kind, "vector_setup", vector_setup_stage_start);

	auto source_sel_array = source_scratch.SelectionArrayOrNull();
	auto source_validity_array = source_scratch.ValidityArrayOrNull();

	SljitNativeRegularHashJoinProbeInput native_input;
	native_input.source_data = source_scratch.DataArray();
	native_input.source_sel = source_sel_array;
	native_input.source_validity = source_validity_array;
	native_input.source_key0_int64_to_int32 = source_key0_int64_to_int32;
	native_input.source_key0_int64_to_int32_unchecked = source_key0_int64_to_int32 && allow_unchecked_int64_to_int32;
	if (native_input.source_key0_int64_to_int32_unchecked) {
		runtime.RecordJitRuntimePath("hash_join_probe.unchecked_key_cast");
	}
	native_input.source_key0_cast = {source_key0_int64_to_int32 ? &plan.keys[0].source_cast : nullptr, &runtime};
	native_input.source_key0_hashes = source_scratch.Key0Hashes();
	native_input.count = input.size();
	native_input.lookup = layout.lookup;
	native_input.entries =
	    layout.lookup == ExecutionHashJoinLookup::HASH ? layout.entries.words : layout.directory.words;
	native_input.directory_min = layout.directory.min;
	native_input.directory_size = layout.directory.domain_size;
	native_input.directory_matches = layout.directory.match_words;
	native_input.bitmask = layout.entries.bitmask;
	native_input.bucket_shift = layout.entries.bucket_shift;
	native_input.pointer_mask = layout.entries.pointer_mask;
	native_input.layout_kind = table_layout_kind;
	native_input.rhs_keys_have_validity = rhs_keys_have_null;
	native_input.pointer_offset = layout.pointer_offset;
	native_input.aux_next_ptrs = layout.entries.aux_next_ptrs;
	auto &bloom_filter_verdict = source_scratch.BloomFilterVerdict();
	const bool tests_bloom_filter = use_bloom_filter && bloom_filter_verdict.TestsNextChunk();
	if (use_bloom_filter) {
		runtime.RecordJitRuntimePath(tests_bloom_filter ? "hash_join_probe.bloom_filter.tested_chunk"
		                                                : "hash_join_probe.bloom_filter.untested_chunk");
	}
	native_input.bloom_filter_bits = tests_bloom_filter ? layout.bloom_filter.words : nullptr;
	native_input.bloom_filter_bitmask = tests_bloom_filter ? layout.bloom_filter.bitmask : 0;
	native_input.bloom_filter_verdict = &bloom_filter_verdict;
	native_input.match_sel = match_selection.data();
	native_input.row_pointers = row_pointer_data;
	native_input.output_capacity = STANDARD_VECTOR_SIZE;
	native_input.selected_count = 0;
	native_input.input_offset = state.input_offset;
	source_scratch.PrepareProbeLists(native_input);
	native_input.chain_walk = state.chain_walk;
	native_input.finished = false;
	return native_input;
}

} // namespace duckdb
