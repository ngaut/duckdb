//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_region_runtime.cpp
//
//
//===----------------------------------------------------------------------===//

#include "sljit_region_kernel.hpp"

#include "sljit_filter_runtime.hpp"
#include "sljit_fsst_string_matcher.hpp"
#include "sljit_full_pipeline_primitive_contract.hpp"

#include "duckdb/common/allocator.hpp"
#include "duckdb/execution/execution_region_backend.hpp"

#include <utility>

namespace duckdb {

class SljitTableFilterKernelState : public TableFilterKernelState {
public:
	SljitTableFilterKernelState(const SljitExecutableScanFilter &scan_filter_p,
	                            const vector<SljitCastErrorIdentity> &cast_errors_p, atomic<idx_t> &executed_rows_p,
	                            atomic<idx_t> &compressed_segments_p)
	    : scan_filter(scan_filter_p), cast_errors(cast_errors_p), executed_rows(executed_rows_p),
	      compressed_segments(compressed_segments_p), filter_selection(STANDARD_VECTOR_SIZE),
	      alternate_selection(STANDARD_VECTOR_SIZE) {
		input.InitializeEmpty({scan_filter.input_type});
	}

	bool TrySelect(Vector &vector, UnifiedVectorFormat &format, SelectionVector &selection, idx_t scan_count,
	               idx_t &approved_tuple_count) override {
		(void)format;
		if (!scan_filter.filter || scan_count > STANDARD_VECTOR_SIZE || approved_tuple_count > scan_count) {
			return false;
		}
		if (approved_tuple_count == 0) {
			return true;
		}
		SljitCastErrorScope cast_error_scope(cast_errors);
		input.data[0].Reference(vector);
		input.SetChildCardinality(scan_count);
		auto input_count = approved_tuple_count;
		const SelectionVector *execute_selection = input_count == scan_count ? nullptr : &selection;
		auto output_selection = &filter_selection;
		if (execute_selection && execute_selection->data() == output_selection->data()) {
			output_selection = &alternate_selection;
		}
		idx_t selected_count;
		auto &filter = *scan_filter.filter;
		selected_count = SljitSelectExpression(filter.expression, input, *output_selection, expression_scratch,
		                                       execute_selection, input_count, false);
		if (selected_count < input_count) {
			selection.Initialize(*output_selection);
		}
		approved_tuple_count = selected_count;
		executed_rows.fetch_add(input_count, std::memory_order_relaxed);
		return true;
	}

	unique_ptr<CompressedStringMatcher> CreateFSSTMatcher(const uint8_t *symbol_lengths,
	                                                      const uint64_t *symbols) const override {
		if (!scan_filter.string_pattern) {
			return nullptr;
		}
		auto matcher = CreateSljitFSSTStringMatcher(*scan_filter.string_pattern, symbol_lengths, symbols);
		if (matcher) {
			compressed_segments.fetch_add(1, std::memory_order_relaxed);
		}
		return matcher;
	}

private:
	const SljitExecutableScanFilter &scan_filter;
	const vector<SljitCastErrorIdentity> &cast_errors;
	atomic<idx_t> &executed_rows;
	atomic<idx_t> &compressed_segments;
	DataChunk input;
	SelectionVector filter_selection;
	SelectionVector alternate_selection;
	SljitExpressionAdapterScratch expression_scratch;
};

class SljitColumnStringTests : public ColumnStringTests {
public:
	SljitColumnStringTests(const vector<unique_ptr<SljitStringPatternAutomaton>> &patterns_p, atomic<idx_t> &segments_p)
	    : patterns(patterns_p), segments(segments_p) {
	}

	vector<unique_ptr<CompressedStringMatcher>> CreateFSSTMatchers(const uint8_t *symbol_lengths,
	                                                               const uint64_t *symbols) const override {
		vector<unique_ptr<CompressedStringMatcher>> matchers;
		for (auto &pattern : patterns) {
			auto matcher = CreateSljitFSSTStringMatcher(*pattern, symbol_lengths, symbols);
			if (!matcher) {
				return {};
			}
			matchers.push_back(std::move(matcher));
		}
		segments.fetch_add(1, std::memory_order_relaxed);
		return matchers;
	}

private:
	const vector<unique_ptr<SljitStringPatternAutomaton>> &patterns;
	atomic<idx_t> &segments;
};

SljitNativeRegionArtifact::SljitNativeRegionArtifact(
    string backend_name_p, vector<SljitExecutableRegionOp> ops_p, vector<SljitExecutableScanFilter> scan_filters_p,
    ExecutionRegionScanFilterMode scan_filter_mode_p, SljitFullPipelineRecipePlan recipe_plan_p,
    unique_ptr<SljitExecutableNativeContinuation> native_continuation_p)
    : backend_name(std::move(backend_name_p)), ops(std::move(ops_p)), scan_filters(std::move(scan_filters_p)),
      scan_filter_mode(scan_filter_mode_p), full_pipeline_recipe_plan(std::move(recipe_plan_p)),
      native_continuation(std::move(native_continuation_p)) {
}

SljitNativeRegionKernel::SljitNativeRegionKernel(shared_ptr<const SljitNativeRegionArtifact> artifact_p,
                                                 SljitRegionInstanceBindings bindings_p)
    : artifact(std::move(artifact_p)), bindings(std::move(bindings_p)),
      shared_predicate_classifications(artifact->ops.size()) {
	for (auto &test : artifact->string_tests) {
		string_tests.push_back(make_uniq<SljitColumnStringTests>(test.patterns, compressed_string_test_segments));
	}
}

SljitNativeRegionKernel::~SljitNativeRegionKernel() = default;

const string &SljitNativeRegionKernel::BackendName() const {
	return artifact->backend_name;
}

idx_t SljitNativeRegionKernel::CodeSize() const {
	idx_t result = 0;
	for (auto &op : artifact->ops) {
		result += op.CodeSize();
	}
	for (auto &scan_filter : artifact->scan_filters) {
		result += scan_filter.CodeSize();
	}
	if (artifact->full_pipeline_recipe_plan.HasRecipe()) {
		const auto &sequence = artifact->full_pipeline_recipe_plan.Recipe().primitive_sequence;
		for (idx_t idx = 0; idx < sequence.Count(); idx++) {
			const auto &step = sequence.Step(idx);
			if (step.kind == SljitFullPipelinePrimitiveKind::POST_JOIN_PROJECTION_AGGREGATE_UPDATE &&
			    step.post_join_projection_aggregate.projection) {
				result += step.post_join_projection_aggregate.projection->owned_code_size;
			}
		}
	}
	return result;
}

bool SljitNativeRegionKernel::HasTableFilterKernels() const {
	return !artifact->scan_filters.empty() || !artifact->string_tests.empty();
}

optional_ptr<const ColumnStringTests> SljitNativeRegionKernel::GetColumnStringTests(idx_t scan_column) const {
	for (idx_t test_idx = 0; test_idx < string_tests.size(); test_idx++) {
		if (artifact->string_tests[test_idx].scan_column == scan_column) {
			return *string_tests[test_idx];
		}
	}
	return nullptr;
}

bool SljitNativeRegionKernel::HasTableFilterKernel(idx_t filter_index) const {
	for (auto &scan_filter : artifact->scan_filters) {
		if (scan_filter.filter_index == filter_index) {
			return true;
		}
	}
	return false;
}

unique_ptr<TableFilterKernelState> SljitNativeRegionKernel::CreateTableFilterKernelState(idx_t filter_index) const {
	for (auto &scan_filter : artifact->scan_filters) {
		if (scan_filter.filter_index == filter_index) {
			return make_uniq<SljitTableFilterKernelState>(scan_filter, bindings.cast_errors, executed_filter_rows,
			                                              compressed_string_match_segments);
		}
	}
	return nullptr;
}

bool SljitNativeRegionKernel::HasExecutableBody() const {
	return artifact->full_pipeline_recipe_plan.HasRecipe() &&
	       SljitRegionRunsGeneratedCode(artifact->ops, artifact->full_pipeline_recipe_plan.Recipe(),
	                                    artifact->scan_filters);
}

const shared_ptr<ExecutionRuntimeFilterIdentity> &
SljitNativeRegionKernel::ExactSourceFilterIdentity(idx_t binding) const {
	return SljitExactSourceFilterIdentity(bindings.exact_source_filters, binding);
}

shared_ptr<const ExecutionRegionArtifact> CreateSljitNativeRegionArtifact(string backend_name,
                                                                          SljitExecutableRegion &&region,
                                                                          SljitFullPipelineRecipePlan recipe_plan) {
	auto artifact = make_shared_ptr<SljitNativeRegionArtifact>(
	    std::move(backend_name), std::move(region.ops), std::move(region.scan_filters), region.scan_filter_mode,
	    std::move(recipe_plan), std::move(region.native_continuation));
	artifact->string_tests = std::move(region.string_tests);
	return std::move(artifact);
}

unique_ptr<ExecutionRegionKernel>
InstantiateSljitNativeRegionArtifact(const shared_ptr<const ExecutionRegionArtifact> &artifact,
                                     const ExecutionRegionCompilationInput &input) {
	auto sljit_artifact_ptr = dynamic_cast<const SljitNativeRegionArtifact *>(artifact.get());
	if (!sljit_artifact_ptr || !input.lowering_plan || !input.lowering_plan->backend_plan) {
		return nullptr;
	}
	shared_ptr<const SljitNativeRegionArtifact> sljit_artifact(artifact, sljit_artifact_ptr);
	auto sljit_plan = dynamic_cast<const SljitRegionBackendPlan *>(input.lowering_plan->backend_plan.get());
	if (!sljit_plan || !sljit_plan->native_region) {
		return nullptr;
	}
	SljitRegionInstanceBindings bindings;
	bindings.aggregate_parameters = BuildSljitAggregateInstanceParameters(*sljit_plan->native_region);
	bindings.cast_errors = sljit_plan->native_region->cast_errors;
	bindings.exact_source_filters.resize(sljit_artifact->ops.size());
	bindings.source_distinct_counts = sljit_plan->native_region->source_distinct_counts;
	bindings.source_min_values = sljit_plan->native_region->source_min_values;
	bindings.source_max_values = sljit_plan->native_region->source_max_values;
	for (auto &current_op : sljit_plan->native_region->ops) {
		if (current_op.Kind() != SljitNativeRegionOpKind::HASH_JOIN_PROBE) {
			continue;
		}
		auto binding = current_op.HashJoinProbe().exact_source_filter_binding;
		if (binding == DConstants::INVALID_INDEX) {
			continue;
		}
		if (binding >= bindings.exact_source_filters.size() ||
		    !current_op.HashJoinProbe().exact_source_filter_identity) {
			return nullptr;
		}
		bindings.exact_source_filters[binding] = current_op.HashJoinProbe().exact_source_filter_identity;
	}
	return make_uniq<SljitNativeRegionKernel>(std::move(sljit_artifact), std::move(bindings));
}

} // namespace duckdb
