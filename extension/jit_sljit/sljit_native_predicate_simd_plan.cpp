//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_native_predicate_simd_plan.cpp
//
//
//===----------------------------------------------------------------------===//

#include "sljit_native_predicate_simd_plan.hpp"

#include "sljit_native_codegen.hpp"
#include "sljit_native_plan.hpp"
#include "sljit_region_plan.hpp"
#include "sljit_register_layout.hpp"

#include <cstdlib>

namespace duckdb {

SljitNativePredicatePartialSimdPlan TryPlanSljitNativePredicatePartialSimd(const ExecutionExpressionIR &root,
                                                                           const vector<bool> &source_not_null) {
	SljitNativePredicatePartialSimdPlan result;
	if (getenv("DUCKDB_JIT_NO_PARTIAL_PREDICATE_SIMD")) {
		return result; // focused A/B toggle; the complete native predicate remains canonical
	}
	auto prefix = TryPlanSljitTypedExpressionTreePackedPrefix(root);
	if (!prefix.supported) {
		return result;
	}
	auto residual_ir = CopySljitConjunctionRange(root, prefix.residual_begin, root.children.size());
	unique_ptr<SljitNativePredicate> residual;
	if (!TryBuildNativePredicate(*residual_ir, residual)) {
		return result;
	}
	residual->source_not_null = source_not_null;
	SljitPredicatePartialSimdRegisters registers;
	sljit_s32 saved_register_count;
	if (!TryPlanSljitPredicatePartialSimdRegisters(false, registers, saved_register_count)) {
		return result;
	}
	if (residual->source_indices.size() == 1 &&
	    TryPlanSljitPredicatePartialSimdRegisters(true, registers, saved_register_count)) {
		result.residual_dictionary_source = residual->source_indices[0];
	}

	result.supported = true;
	result.packed_prefix = std::move(prefix.packed_prefix);
	result.residual = std::move(residual);
	result.simd = std::move(prefix.simd);
	return result;
}

bool SljitStringFilterHasPackedPrefix(const SljitNativeRegionExpressionPlan &filter) {
	if (!GetSljitNativeVectorRegisterLayout().HasOptionalInvariant() || !filter.expression_tree) {
		return false;
	}
	switch (filter.kind) {
	case SljitNativeRegionExpressionKind::PREDICATE:
		return filter.predicate &&
		       TryPlanSljitNativePredicatePartialSimd(*filter.expression_tree, filter.predicate->source_not_null)
		           .supported;
	case SljitNativeRegionExpressionKind::TYPED_EXPRESSION_TREE:
		return SljitTypedExpressionTreeReadsStrings(*filter.expression_tree) &&
		       GetSljitTypedExpressionTreeSelectFacts(*filter.expression_tree).packed_prefix;
	default:
		return false;
	}
}

} // namespace duckdb
