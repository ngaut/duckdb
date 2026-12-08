//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_direct_join_output_aggregate_batch_runtime.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_join_input_complementary_sum_api.hpp"

#include "sljit_dense_group_domain.hpp"
#include "sljit_direct_join_output_aggregate_state.hpp"
#include "sljit_grouped_aggregate_input_vector_groups.hpp"
#include "sljit_grouped_aggregate_input_vector_update_runtime.hpp"
#include "sljit_direct_join_output_grouped_update.hpp"
#include "sljit_projection_aggregate_descriptor.hpp"
#include "sljit_region_runtime_state.hpp"
#include "sljit_region_runtime_trace.hpp"
#include "sljit_row_pointer_grouped_aggregate_update_runtime.hpp"
#include "sljit_string_set_complementary_sum_runtime.hpp"

namespace duckdb {

static bool SljitExecutePendingRowPointerBatchUpdate(ExecutionRegionRuntime &runtime, idx_t aggregate_idx,
                                                     SljitExecutableRegionOp &aggregate_op,
                                                     SljitJoinProjectionAggregateDescriptor &descriptor,
                                                     SljitPendingRowPointerPayloadBatch &batch,
                                                     const vector<ExecutionRowPointerGroupKeySource> &group_sources) {
	return SljitTryExecuteNativeRowPointerGroupedAggregateUpdate(
	    runtime, runtime.ExecutionOperators(), *batch.scratch, aggregate_idx, aggregate_op, batch.columns,
	    batch.row_pointers, group_sources, descriptor.payload_source_indices, descriptor.payload_source_layout, true,
	    batch.source_key0_int64_to_int32_unchecked);
}

static bool SljitExecutePendingRowPointerBatchUpdate(ExecutionRegionRuntime &runtime, idx_t aggregate_idx,
                                                     SljitExecutableRegionOp &aggregate_op,
                                                     SljitJoinProjectionAggregateDescriptor &descriptor,
                                                     SljitPendingRowPointerClassBatch &batch,
                                                     const vector<ExecutionRowPointerGroupKeySource> &group_sources) {
	return SljitTryExecuteNativeRowPointerStringSetClassUpdate(
	    runtime, runtime.ExecutionOperators(), *batch.scratch, aggregate_idx, aggregate_op, batch.columns,
	    batch.row_pointers, group_sources, descriptor.payload_source_indices, true);
}

template <class LAYOUT>
static void SljitFlushPendingRowPointerBatch(ExecutionRegionRuntime &runtime, idx_t aggregate_idx,
                                             SljitExecutableRegionOp &aggregate_op,
                                             SljitJoinProjectionAggregateDescriptor &descriptor,
                                             SljitPendingRowPointerBatch<LAYOUT> &batch) {
	const auto pending_count = batch.Count();
	if (pending_count == 0) {
		return;
	}
	if (!batch.scratch) {
		throw InternalException("SLJIT batched direct row-pointer aggregate has no scratch state");
	}
	SljitApplyJoinProjectionGroupCastProofs(descriptor.group_sources, batch.source_key0_int64_to_int32_unchecked);
	auto batch_group_sources = descriptor.group_sources;
	SljitApplyInputVectorGroupBatchCastProofs(batch.columns, batch_group_sources, pending_count);
	SljitApplyRowPointerGroupBatchCastProofs(batch.row_pointers, batch_group_sources, pending_count);
	if (!SljitExecutePendingRowPointerBatchUpdate(runtime, aggregate_idx, aggregate_op, descriptor, batch,
	                                              batch_group_sources)) {
		throw InternalException("SLJIT batched direct row-pointer aggregate update failed");
	}
	RecordSljitRegionMaterializationElision(runtime, aggregate_op.Kind(),
	                                        "projection_aggregate.row_pointer_grouped_update", pending_count);
	batch.Reset();
}

static void SljitFlushPendingRowPointerAggregateBatch(ExecutionRegionRuntime &runtime, idx_t aggregate_idx,
                                                      SljitExecutableRegionOp &aggregate_op,
                                                      SljitJoinProjectionAggregateDescriptor &descriptor,
                                                      SljitPendingRowPointerAggregateBatches &batches) {
	SljitFlushPendingRowPointerBatch(runtime, aggregate_idx, aggregate_op, descriptor, batches.payload);
	SljitFlushPendingRowPointerBatch(runtime, aggregate_idx, aggregate_op, descriptor, batches.classes);
}

static optional_ptr<const SljitStringSetComplementarySumDescriptor>
SljitGetDirectJoinOutputStringSetClassification(SljitDirectJoinOutputAggregateStrategy &strategy,
                                                SljitExecutableRegionOp &aggregate_op, DataChunk &aggregate_input) {
	auto &descriptor = strategy.descriptor;
	if (!strategy.string_set_classification_checked ||
	    strategy.string_set_classification_payload_sources != descriptor.payload_source_indices) {
		strategy.string_set_classification_checked = true;
		strategy.string_set_classification_payload_sources = descriptor.payload_source_indices;
		strategy.string_set_classification_ready = SljitTryBindStringSetComplementarySumDescriptor(
		    aggregate_op, descriptor.payload_source_indices, strategy.string_set_classification);
	}
	if (!strategy.string_set_classification_ready ||
	    !ExecutionRowPointerGroupKeySourcesAreRowPointerFields(descriptor.group_sources) ||
	    !SljitStringSetComplementarySumInputIsVarchar(aggregate_input, strategy.string_set_classification)) {
		return nullptr;
	}
	return &strategy.string_set_classification;
}

static void SljitAppendStringSetClasses(SljitPendingRowPointerClassBatch &batch,
                                        const SljitStringSetComplementarySumDescriptor &classification,
                                        DataChunk &aggregate_input) {
	auto &classes = batch.columns;
	auto &target = classes.data[0];
	const auto old_count = classes.size();
	const auto append_count = aggregate_input.size();
	auto target_data = FlatVector::GetDataMutable<uint8_t>(target);
	auto &target_validity = FlatVector::ValidityMutable(target);
	UnifiedVectorFormat predicate_format;
	aggregate_input.data[classification.predicate_source_idx].ToUnifiedFormat(predicate_format);
	auto predicate_data = UnifiedVectorFormat::GetData<string_t>(predicate_format);
	auto predicate_sel = predicate_format.sel;
	auto &predicate_validity = predicate_format.validity;
	for (idx_t idx = 0; idx < append_count; idx++) {
		const auto target_idx = old_count + idx;
		const auto predicate_idx = predicate_sel->get_index(idx);
		if (!predicate_validity.RowIsValid(predicate_idx)) {
			target_validity.SetInvalid(target_idx);
			target_data[target_idx] = 0;
			continue;
		}
		target_validity.SetValid(target_idx);
		auto predicate = predicate_data[predicate_idx];
		target_data[target_idx] =
		    SljitStringEqualsConstant(predicate, classification.constants[0], classification.signatures[0]) ||
		            SljitStringEqualsConstant(predicate, classification.constants[1], classification.signatures[1])
		        ? 1
		        : 0;
	}
	classes.SetChildCardinality(old_count + append_count);
}

static void SljitAppendPayloadSources(SljitPendingRowPointerPayloadBatch &batch, DataChunk &aggregate_input) {
	if (batch.columns.ColumnCount() == 0) {
		batch.columns.SetChildCardinality(batch.Count() + aggregate_input.size());
		return;
	}
	batch.columns.Append(aggregate_input, VectorAppendMode::ERROR_ON_NO_SPACE);
}

static void SljitConsumeDirectInputVectorAggregateBatch(ExecutionRegionRuntime &runtime, idx_t aggregate_idx,
                                                        SljitExecutableRegionOp &aggregate_op,
                                                        SljitDirectJoinOutputAggregateStrategy &strategy,
                                                        SljitRegionExecutionScratch &scratch,
                                                        DataChunk &aggregate_input,
                                                        bool source_key0_int64_to_int32_unchecked) {
	string failure;
	if (!SljitDirectJoinOutputGroupedUpdate(strategy).Consume(runtime, scratch, aggregate_idx, aggregate_op,
	                                                          aggregate_input, strategy.grouped_update_sources,
	                                                          source_key0_int64_to_int32_unchecked, failure)) {
		throw InternalException("SLJIT batched direct input-vector aggregate update failed: %s", failure.c_str());
	}
}

template <class LAYOUT, class APPEND_COLUMNS>
static void SljitAppendPendingRowPointerBatch(ExecutionRegionRuntime &runtime, idx_t aggregate_idx,
                                              SljitExecutableRegionOp &aggregate_op,
                                              SljitJoinProjectionAggregateDescriptor &descriptor,
                                              SljitPendingRowPointerBatch<LAYOUT> &batch,
                                              SljitRegionExecutionScratch &scratch, idx_t append_count,
                                              Vector &row_pointers, bool source_key0_int64_to_int32_unchecked,
                                              APPEND_COLUMNS append_columns) {
	batch.scratch = &scratch;
	batch.Ensure(runtime.GetAllocator(), descriptor);
	if (batch.Count() != 0 && (batch.source_key0_int64_to_int32_unchecked != source_key0_int64_to_int32_unchecked ||
	                           batch.Count() + append_count > STANDARD_VECTOR_SIZE)) {
		SljitFlushPendingRowPointerBatch(runtime, aggregate_idx, aggregate_op, descriptor, batch);
	}
	batch.source_key0_int64_to_int32_unchecked = source_key0_int64_to_int32_unchecked;
	append_columns(batch);
	batch.row_pointers.Append(row_pointers, append_count, VectorAppendMode::ERROR_ON_NO_SPACE);
}

static void SljitAppendPendingRowPointerAggregateBatch(
    ExecutionRegionRuntime &runtime, idx_t aggregate_idx, SljitExecutableRegionOp &aggregate_op,
    SljitJoinProjectionAggregateDescriptor &descriptor, SljitPendingRowPointerAggregateBatches &batches,
    SljitRegionExecutionScratch &scratch, DataChunk &aggregate_input, Vector &row_pointers,
    bool source_key0_int64_to_int32_unchecked,
    optional_ptr<const SljitStringSetComplementarySumDescriptor> classification) {
	const auto append_count = aggregate_input.size();
	if (classification) {
		SljitFlushPendingRowPointerBatch(runtime, aggregate_idx, aggregate_op, descriptor, batches.payload);
		SljitAppendPendingRowPointerBatch(runtime, aggregate_idx, aggregate_op, descriptor, batches.classes, scratch,
		                                  append_count, row_pointers, source_key0_int64_to_int32_unchecked,
		                                  [&](SljitPendingRowPointerClassBatch &batch) {
			                                  SljitAppendStringSetClasses(batch, *classification, aggregate_input);
		                                  });
		return;
	}
	SljitFlushPendingRowPointerBatch(runtime, aggregate_idx, aggregate_op, descriptor, batches.classes);
	SljitAppendPendingRowPointerBatch(
	    runtime, aggregate_idx, aggregate_op, descriptor, batches.payload, scratch, append_count, row_pointers,
	    source_key0_int64_to_int32_unchecked,
	    [&](SljitPendingRowPointerPayloadBatch &batch) { SljitAppendPayloadSources(batch, aggregate_input); });
}

static void SljitFlushPendingDirectInputVectorAggregate(ExecutionRegionRuntime &runtime,
                                                        SljitExecutableRegionOp &aggregate_op,
                                                        SljitDirectJoinOutputAggregateStrategy &strategy) {
	if (!strategy.grouped_update) {
		return;
	}
	string failure;
	if (!strategy.grouped_update->Flush(runtime, strategy.aggregate_idx, aggregate_op, strategy.grouped_update_sources,
	                                    failure)) {
		throw InternalException("SLJIT batched direct input-vector aggregate update failed: %s", failure.c_str());
	}
}

static void SljitFlushDirectJoinOutputAggregate(ExecutionRegionRuntime &runtime, vector<SljitExecutableRegionOp> &ops,
                                                optional_ptr<SljitDirectJoinOutputAggregateStrategy> strategy_ptr) {
	if (!strategy_ptr) {
		return;
	}
	auto &strategy = *strategy_ptr;
	if (strategy.aggregate_idx >= ops.size()) {
		throw InternalException("SLJIT direct join-output aggregate index is out of range");
	}
	auto &aggregate_op = ops[strategy.aggregate_idx];
	if (!SljitFlushJoinInputComplementarySumAccumulator(runtime, aggregate_op, strategy)) {
		throw InternalException("SLJIT join-input complementary accumulator flush failed");
	}
	SljitFlushPendingDirectInputVectorAggregate(runtime, aggregate_op, strategy);
	SljitFlushPendingRowPointerAggregateBatch(runtime, strategy.aggregate_idx, aggregate_op, strategy.descriptor,
	                                          strategy.pending_batch);
}

} // namespace duckdb
