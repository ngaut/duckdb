//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_region_predicate_expression_plan.cpp
//
//
//===----------------------------------------------------------------------===//

#include "sljit_region_plan_internal.hpp"

#include "sljit_native_plan.hpp"

namespace duckdb {

bool TryReadNativeRegionPredicateExpression(const ExecutionExpressionIR &root, SljitNativeRegionExpressionPlan &expr) {
	if (ShouldTryNativePredicateRoot(root)) {
		unique_ptr<SljitNativePredicate> predicate;
		if (TryBuildNativePredicate(root, predicate)) {
			expr.kind = SljitNativeRegionExpressionKind::PREDICATE;
			expr.return_type = root.return_type;
			expr.predicate = std::move(predicate);
			return true;
		}
	}
	return false;
}

} // namespace duckdb
