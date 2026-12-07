//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_region_plan_copy.cpp
//
//
//===----------------------------------------------------------------------===//

#include "sljit_region_plan.hpp"

namespace duckdb {

SljitNativeRegionExpressionPlan SljitNativeRegionExpressionPlan::Copy(bool copy_auxiliary_expression_tree,
                                                                      bool copy_ir) const {
	SljitNativeRegionExpressionPlan result;
	result.kind = kind;
	result.integer_kind = integer_kind;
	result.return_type = return_type;
	result.constant_value = constant_value;
	result.source_index = source_index;
	result.right_source_index = right_source_index;
	result.constant = constant;
	result.cast_source_width = cast_source_width;
	result.right_cast_source_width = right_cast_source_width;
	result.string_compress_target_size = string_compress_target_size;
	result.string_decompress_source_size = string_decompress_source_size;
	result.string_substring_length = string_substring_length;
	result.guard_source_index = guard_source_index;
	result.guard_compare_op = guard_compare_op;
	result.guard_constant = guard_constant;
	result.guard_constant_on_left = guard_constant_on_left;
	result.guarded_value_size = guarded_value_size;
	result.error_message = error_message;
	result.string_formulas = string_formulas;
	result.string_formula_tree = string_formula_tree ? string_formula_tree->Copy() : nullptr;
	const bool copy_expression_tree =
	    expression_tree &&
	    (copy_auxiliary_expression_tree || kind == SljitNativeRegionExpressionKind::TYPED_EXPRESSION_TREE ||
	     kind == SljitNativeRegionExpressionKind::STRING_FORMULA);
	if (copy_expression_tree) {
		result.expression_tree = expression_tree->Copy();
		result.expression_tree_source_indices = expression_tree_source_indices;
	}
	result.references_region_input = references_region_input;
	result.emit_flat_nullable_fast_path = emit_flat_nullable_fast_path;
	result.cannot_throw = cannot_throw;
	if (copy_ir) {
		result.ir = ir;
	}
	return result;
}

SljitNativeHashJoinProbePlan SljitNativeHashJoinProbePlan::Copy(bool copy_ir) const {
	SljitNativeHashJoinProbePlan result;
	result.operator_index = operator_index;
	result.keys = keys;
	result.equality_key_count = equality_key_count;
	result.mark_build_match = mark_build_match;
	result.mark_build_match_after_residual = mark_build_match_after_residual;
	result.residual_predicate = residual_predicate;
	result.perfect_hash_probe = perfect_hash_probe;
	result.exact_source_filter_binding = exact_source_filter_binding;
	result.found_match_offset = found_match_offset;
	result.pointer_offset = pointer_offset;
	result.output_mode = output_mode;
	result.input_types = input_types;
	result.residual_source_types = residual_source_types;
	result.residual_source_not_null = residual_source_not_null;
	result.residual_filter = residual_filter.Copy(false, copy_ir);
	result.operator_info = operator_info;
	return result;
}

} // namespace duckdb
