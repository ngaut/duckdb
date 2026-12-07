//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_mark_probe_filter_boundary.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_mark_probe_filter_mode.hpp"
#include "sljit_region_executable.hpp"
#include "sljit_region_runtime_trace.hpp"
#include "sljit_runtime_batch_view.hpp"

#include "duckdb/execution/execution_hash_join_runtime.hpp"
#include "duckdb/execution/execution_operator_runtime.hpp"

namespace duckdb {

struct SljitMarkProbeFilterBoundary {
	SljitRuntimeBatchView input;
	DataChunk *output = nullptr;
	const SelectionVector *mark_flags = nullptr;
	idx_t count = 0;
};

struct SljitMarkProbeFilterBoundaryResult {
	SljitRuntimeBatchView output;
	const SelectionVector *selection = nullptr;
	idx_t selected_count = 0;

	DataChunk &OutputChunk() const {
		return output.Chunk();
	}

	const SelectionVector *ExecuteSelection() const {
		return selection;
	}
};

struct SljitBuiltMarkProbeFilterBoundary {
	SljitMarkProbeFilterBoundary boundary;
	SljitMarkProbeFilterBoundaryResult result;

	DataChunk &OutputChunk() const {
		return result.OutputChunk();
	}

	const SelectionVector *ExecuteSelection() const {
		return result.ExecuteSelection();
	}

	idx_t SelectedCount() const {
		return result.selected_count;
	}
};

static idx_t SljitSelectMarkProbeMatches(const SelectionVector &mark_flags, idx_t count, SelectionVector &selection) {
	idx_t selected_count = 0;
	for (idx_t row_idx = 0; row_idx < count; row_idx++) {
		if (mark_flags.get_index(row_idx) != 0) {
			selection.set_index(selected_count++, row_idx);
		}
	}
	return selected_count;
}

static idx_t SljitSelectMarkProbeNonMatches(const ExecutionHashJoinProbeBinding &binding,
                                            const SljitRuntimeBatchView &input, const SelectionVector &mark_flags,
                                            idx_t count, SelectionVector &selection) {
	if (!binding.ready || !binding.hash_table) {
		throw InternalException("SLJIT MARK probe non-match selection requires a bound hash join table");
	}
	if (!input.HasChunk()) {
		throw InternalException("SLJIT MARK probe non-match selection requires an input chunk");
	}
	auto &input_chunk = input.Chunk();
	if (count > input.count || count > input_chunk.size()) {
		throw InternalException("SLJIT MARK probe non-match selection count exceeds input size");
	}
	if (binding.build_side_has_filtered_null) {
		return 0;
	}

	// A NULL key marks NULL against a build side with rows; against an empty build side every row is a non-match
	// marked false, a NULL key included
	vector<UnifiedVectorFormat> nullable_key_formats;
	for (idx_t key_idx = 0; !binding.empty_build_side && key_idx < binding.probe_key_input_indices.size(); key_idx++) {
		if (key_idx >= binding.condition_null_values_are_equal.size()) {
			throw InternalException("SLJIT MARK probe key NULL contract is incomplete");
		}
		if (binding.condition_null_values_are_equal[key_idx]) {
			continue;
		}
		auto input_col = binding.probe_key_input_indices[key_idx];
		if (input_col >= input_chunk.ColumnCount()) {
			throw InternalException("SLJIT MARK probe key column index out of range");
		}
		UnifiedVectorFormat key_format;
		input_chunk.data[input_col].ToUnifiedFormat(key_format);
		if (key_format.validity.CanHaveNull()) {
			nullable_key_formats.push_back(std::move(key_format));
		}
	}

	idx_t selected_count = 0;
	for (idx_t row_idx = 0; row_idx < count; row_idx++) {
		if (mark_flags.get_index(row_idx) != 0) {
			continue;
		}
		bool key_has_null = false;
		for (auto &key_format : nullable_key_formats) {
			auto key_row = key_format.sel->get_index(row_idx);
			if (!key_format.validity.RowIsValidUnsafe(key_row)) {
				key_has_null = true;
				break;
			}
		}
		if (!key_has_null) {
			selection.set_index(selected_count++, row_idx);
		}
	}
	return selected_count;
}

static void SljitSelectMarkProbeFilterBoundaryRows(const ExecutionHashJoinProbeBinding &binding,
                                                   const SljitMarkProbeFilterBoundary &boundary,
                                                   SljitMarkProbeFilterMode mode, SelectionVector &selection,
                                                   SljitMarkProbeFilterBoundaryResult &result) {
	if (!boundary.mark_flags) {
		throw InternalException("SLJIT MARK probe filter boundary selection requires mark flags");
	}
	idx_t selected_count;
	switch (mode) {
	case SljitMarkProbeFilterMode::MATCHES:
		selected_count = SljitSelectMarkProbeMatches(*boundary.mark_flags, boundary.count, selection);
		break;
	case SljitMarkProbeFilterMode::NON_MATCHES:
		selected_count =
		    SljitSelectMarkProbeNonMatches(binding, boundary.input, *boundary.mark_flags, boundary.count, selection);
		break;
	default:
		throw InternalException("SLJIT MARK probe filter has no direct selection mode");
	}
	result.selected_count = selected_count;
	result.selection = selected_count == 0 || selected_count == boundary.count ? nullptr : &selection;
}

static const char *SljitMarkProbeFilterSelectionPath(SljitMarkProbeFilterMode mode) {
	switch (mode) {
	case SljitMarkProbeFilterMode::MATCHES:
		return "mark_probe_match_selection";
	case SljitMarkProbeFilterMode::NON_MATCHES:
		return "mark_probe_nonmatch_selection";
	default:
		return "mark_probe_unknown_selection";
	}
}

static bool SljitCanBindMarkProbeFilterBoundary(const ExecutionHashJoinProbeBinding &binding,
                                                const SljitMarkProbeFilterBoundary &boundary) {
	return binding.ready && binding.output_mode == ExecutionHashJoinProbeOutputMode::MARK_PROBE &&
	       !binding.correlated_mark_counts_required && boundary.input.HasChunk() && !boundary.input.selection &&
	       boundary.output && boundary.count <= boundary.input.count &&
	       boundary.count <= boundary.input.Chunk().size() &&
	       boundary.output->ColumnCount() == binding.lhs_output_column_indices.size() + 1;
}

static bool SljitTryReferenceMarkProbeBoundaryLHS(const ExecutionHashJoinProbeBinding &binding, DataChunk &input,
                                                  DataChunk &output) {
	output.Reset();
	for (idx_t col_idx = 0; col_idx < binding.lhs_output_column_indices.size(); col_idx++) {
		auto input_col = binding.lhs_output_column_indices[col_idx];
		if (input_col >= input.ColumnCount() || input.data[input_col].GetType() != output.data[col_idx].GetType()) {
			return false;
		}
		output.data[col_idx].Reference(input.data[input_col]);
	}
	return true;
}

//! The marker of the rows the filter keeps: TRUE for matches, FALSE for non-matches (a NULL marker keeps no row)
static bool SljitReferenceMarkProbeBoundaryMarker(DataChunk &output, idx_t count, SljitMarkProbeFilterMode mode) {
	auto &mark_vector = output.data.back();
	if (mark_vector.GetType().id() != LogicalTypeId::BOOLEAN) {
		return false;
	}
	mark_vector.Reference(Value::BOOLEAN(mode == SljitMarkProbeFilterMode::MATCHES), count_t(count));
	return true;
}

static void SljitFinishMarkProbeFilterBoundaryOutput(DataChunk &output, idx_t count,
                                                     SljitMarkProbeFilterBoundaryResult &result) {
	output.SetChildCardinality(count);
	result.output = SljitRuntimeBatchViewFromChunk(output, nullptr, count);
}

static bool SljitTryBuildMarkProbeFilterBoundary(const ExecutionHashJoinProbeBinding &binding,
                                                 SljitMarkProbeFilterBoundary &boundary, SljitMarkProbeFilterMode mode,
                                                 SljitMarkProbeFilterBoundaryResult &result) {
	if (!SljitCanBindMarkProbeFilterBoundary(binding, boundary)) {
		return false;
	}
	auto &output = *boundary.output;
	if (!SljitTryReferenceMarkProbeBoundaryLHS(binding, boundary.input.Chunk(), output) ||
	    !SljitReferenceMarkProbeBoundaryMarker(output, boundary.count, mode)) {
		return false;
	}
	SljitFinishMarkProbeFilterBoundaryOutput(output, boundary.count, result);
	return true;
}

static bool SljitTryBuildSelectedMarkProbeFilterBoundary(const ExecutionHashJoinProbeBinding &binding,
                                                         SljitMarkProbeFilterBoundary &boundary,
                                                         const SelectionVector &selection, idx_t selected_count,
                                                         SljitMarkProbeFilterMode mode,
                                                         SljitMarkProbeFilterBoundaryResult &result) {
	if (!SljitCanBindMarkProbeFilterBoundary(binding, boundary)) {
		return false;
	}
	auto &input = boundary.input.Chunk();
	auto &output = *boundary.output;
	output.Reset();
	for (idx_t col_idx = 0; col_idx < binding.lhs_output_column_indices.size(); col_idx++) {
		auto input_col = binding.lhs_output_column_indices[col_idx];
		if (input_col >= input.ColumnCount() || input.data[input_col].GetType() != output.data[col_idx].GetType()) {
			return false;
		}
		output.data[col_idx].Slice(input.data[input_col], selection, selected_count);
	}
	if (!SljitReferenceMarkProbeBoundaryMarker(output, selected_count, mode)) {
		return false;
	}
	SljitFinishMarkProbeFilterBoundaryOutput(output, selected_count, result);
	return true;
}

template <class SCRATCH>
static bool SljitTryBuildMarkProbeFilterBoundaryFromInput(SCRATCH &scratch, idx_t hash_join_idx, DataChunk &input,
                                                          DataChunk &join_output, idx_t mark_count,
                                                          SljitMarkProbeFilterMode mode,
                                                          SljitBuiltMarkProbeFilterBoundary &built_boundary) {
	built_boundary = SljitBuiltMarkProbeFilterBoundary();
	auto input_view = SljitRuntimeBatchViewFromChunk(input, nullptr, mark_count);
	built_boundary.boundary =
	    SljitMarkProbeFilterBoundary {input_view, &join_output, &scratch.FilterSelection(hash_join_idx), mark_count};
	if (!scratch.HasOperatorBinding(hash_join_idx)) {
		return false;
	}
	return SljitTryBuildMarkProbeFilterBoundary(scratch.OperatorBinding(hash_join_idx).hash_join_probe,
	                                            built_boundary.boundary, mode, built_boundary.result);
}

template <class SCRATCH>
static void SljitSelectMarkProbeFilterProjectionBoundaryRows(ExecutionRegionRuntime &runtime, SCRATCH &scratch,
                                                             idx_t hash_join_idx, idx_t filter_idx,
                                                             SljitExecutableRegionOp &filter_op,
                                                             SljitMarkProbeFilterMode mark_filter_mode,
                                                             SljitBuiltMarkProbeFilterBoundary &built_boundary) {
	auto selection_stage_start = SljitRegionStageStart(runtime);
	auto &mark_selection = scratch.FilterSelection(filter_idx);
	SljitSelectMarkProbeFilterBoundaryRows(scratch.OperatorBinding(hash_join_idx).hash_join_probe,
	                                       built_boundary.boundary, mark_filter_mode, mark_selection,
	                                       built_boundary.result);
	RecordSljitRegionStageRuntimePath(runtime, filter_idx, filter_op.Kind(),
	                                  SljitMarkProbeFilterSelectionPath(mark_filter_mode), selection_stage_start);
}

} // namespace duckdb
