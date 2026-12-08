cmake_minimum_required(VERSION 2.8.12...3.29)

project(JitSljitExtension)

include_directories(include)

add_third_party(sljit)

set(JIT_SLJIT_EXTENSION_FILES
    jit_sljit_extension.cpp
    sljit_aggregate_fused_codegen.cpp
    sljit_aggregate_grouped_codegen.cpp
    sljit_aggregate_grouped_primitive_codegen.cpp
    sljit_aggregate_grouped_reference_codegen.cpp
    sljit_aggregate_grouped_typed_codegen.cpp
    sljit_aggregate_perfect_hash_commit_codegen.cpp
    sljit_aggregate_perfect_hash_codegen.cpp
    sljit_aggregate_perfect_hash_group_codegen.cpp
    sljit_aggregate_perfect_hash_group_plan.cpp
    sljit_aggregate_perfect_hash_plan.cpp
    sljit_aggregate_perfect_hash_primitive_update_codegen.cpp
    sljit_aggregate_perfect_hash_range_plan.cpp
    sljit_aggregate_perfect_hash_update_plan.cpp
    sljit_aggregate_perfect_hash_update_codegen.cpp
    sljit_aggregate_dictionary_entry_codegen.cpp
    sljit_aggregate_perfect_hash_update_emitters.cpp
    sljit_aggregate_perfect_hash_update_loops.cpp
    sljit_aggregate_primitive_codegen.cpp
    sljit_aggregate_reference_codegen.cpp
    sljit_aggregate_run_codegen.cpp
    sljit_aggregate_source_hoist_codegen.cpp
    sljit_aggregate_typed_payload_codegen.cpp
    sljit_aggregate_ungrouped_codegen.cpp
    sljit_aggregate_ungrouped_filtered_codegen.cpp
    sljit_aggregate_ungrouped_shared_codegen.cpp
    sljit_arithmetic_overflow_codegen.cpp
    sljit_artifact_key.cpp
    sljit_fsst_string_matcher.cpp
    sljit_kernel_frame.cpp
    sljit_region_instance_slots.cpp
    sljit_backend.cpp
    sljit_codegen_util.cpp
    sljit_dense_group_preaggregation.cpp
    sljit_direct_join_output_aggregate_runtime.cpp
    sljit_executable_aggregate_codegen.cpp
    sljit_executable_aggregate_filtered_codegen.cpp
    sljit_executable_aggregate_payload_codegen.cpp
    sljit_executable_expression_codegen.cpp
    sljit_executable_expression_inputs.cpp
    sljit_executable_projection_codegen.cpp
    sljit_executable_range_analysis.cpp
    sljit_executable_range_stats.cpp
    sljit_executable_stats.cpp
    sljit_expression_tree_source_codegen.cpp
    sljit_hash_join_runtime.cpp
    sljit_hash_join_aggregate_consumer_runtime.cpp
    sljit_hash_join_all_valid_probe_fast_path_runtime.cpp
    sljit_hash_join_probe_codegen_validation.cpp
    sljit_hash_join_probe_perfect_codegen.cpp
    sljit_hash_join_probe_regular_codegen.cpp
    sljit_grouped_aggregate_preaggregation_runtime.cpp
    sljit_native_codegen.cpp
    sljit_native_decimal128_multiply_codegen.cpp
    sljit_native_integer_plan.cpp
    sljit_native_scalar_utility_codegen.cpp
    sljit_native_runtime.cpp
    sljit_native_string_compression_codegen.cpp
    sljit_native_string_plan.cpp
    sljit_native_util.cpp
    sljit_platform.cpp
    sljit_register_layout.cpp
    sljit_string_formula_runtime.cpp
    sljit_string_test_runtime.cpp
    sljit_full_pipeline_primitive_contract.cpp
    sljit_full_pipeline_primitive_sequence.cpp
    sljit_full_pipeline_recipe.cpp
    sljit_full_pipeline_recipe_sequence_builder.cpp
    sljit_generated_source_filter_plan.cpp
    sljit_region_description.cpp
    sljit_region_aggregate_sink_plan.cpp
    sljit_region_aggregate_fusion.cpp
    sljit_region_aggregate_partial_fusion.cpp
    sljit_region_aggregate_projection_fusion.cpp
    sljit_region_executable.cpp
    sljit_region_expression_description.cpp
    sljit_region_filter_projection_plan.cpp
    sljit_region_expression_plan.cpp
    sljit_region_expression_projection_graph.cpp
    sljit_region_expression_tree_plan.cpp
    sljit_region_join_plan.cpp
    sljit_region_join_sink_plan.cpp
    sljit_region_node_plan.cpp
    sljit_region_plan_facts.cpp
    sljit_region_plan_copy.cpp
    sljit_region_plan.cpp
    sljit_region_string_formula_plan.cpp
    sljit_region_projection_fusion.cpp
    sljit_region_projection_sources.cpp
    sljit_region_pipeline_runtime.cpp
    sljit_region_runtime.cpp
    sljit_region_runtime_source.cpp
    sljit_region_runtime_trace.cpp
    sljit_region_scalar_expression_plan.cpp
    sljit_region_sink_plan.cpp
    sljit_region_source_plan.cpp
    sljit_typed_expression_codegen.cpp
    sljit_typed_expression_facts_plan.cpp
    sljit_typed_expression_fast_codegen.cpp
    sljit_typed_expression_string_codegen.cpp
    sljit_typed_expression_aggregate_codegen.cpp
    sljit_row_shape_loops.cpp
    sljit_typed_expression_select_codegen.cpp
    sljit_typed_expression_simd_codegen.cpp
    sljit_typed_expression_type_plan.cpp
    sljit_typed_expression_plan.cpp
    sljit_typed_expression_utility_codegen.cpp
    sljit_typed_expression_vector_codegen.cpp
    sljit_typed_expression_projection_codegen.cpp
    sljit_region.cpp)

build_static_extension(jit_sljit ${JIT_SLJIT_EXTENSION_FILES})
target_link_libraries(jit_sljit_extension duckdb_sljit)

install(
  TARGETS jit_sljit_extension
  EXPORT "${DUCKDB_EXPORT_SET}"
  LIBRARY DESTINATION "${INSTALL_LIB_DIR}"
  ARCHIVE DESTINATION "${INSTALL_LIB_DIR}")
