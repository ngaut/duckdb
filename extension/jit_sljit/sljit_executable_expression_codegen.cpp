//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_executable_expression_codegen.cpp
//
//
//===----------------------------------------------------------------------===//

#include "sljit_executable_expression_codegen.hpp"

#include "sljit_codegen_internal.hpp"
#include "sljit_native_codegen.hpp"
#include "sljit_native_util.hpp"

namespace duckdb {

//! What the select of a boolean tree reads that its runtime provides: the string matches' results per dictionary
//! entry, the sources it reads only through them, and its packed prefix's residual per dictionary entry
static void BindSljitTreeSelectFacts(const ExecutionExpressionIR &tree, SljitExecutableRegionExpression &expr) {
	auto select_facts = GetSljitTypedExpressionTreeSelectFacts(tree);
	expr.select_packed_prefix = select_facts.packed_prefix;
	expr.select_residual = std::move(select_facts.residual);
	expr.select_string_matches.clear();
	for (auto &node : CollectSljitTypedExpressionTreeStringMatches({tree})) {
		SljitStringMatch match;
		TryReadSljitStringMatch(node.get(), match);
		expr.select_string_matches.push_back(std::move(match));
	}
	expr.select_match_only_sources = CollectSljitTypedExpressionTreeStringMatchOnlySources(&tree, {});
	std::sort(expr.select_match_only_sources.begin(), expr.select_match_only_sources.end());
}

bool SljitCompilePreparedExecutableRegionExpression(SljitExecutableRegionExpression &expr, bool require_boolean,
                                                    string &error) {
	auto &semantic = expr.plan;
	auto build_vector = [&](auto build) {
		SljitNativeVectorFunction function = nullptr;
		auto code = build(function);
		auto compiled = SljitCompiledFunction<SljitNativeVectorFunction>::TryCreate(std::move(code), function);
		if (!compiled.IsExecutable()) {
			return false;
		}
		expr.vector = std::move(compiled);
		return true;
	};
	auto build_select = [&](auto build) {
		SljitNativeVectorFunction function = nullptr;
		auto code = build(function);
		auto compiled = SljitCompiledFunction<SljitNativeVectorFunction>::TryCreate(std::move(code), function);
		if (!compiled.IsExecutable()) {
			return false;
		}
		expr.select = std::move(compiled);
		return true;
	};
	switch (semantic.kind) {
	case SljitNativeRegionExpressionKind::REFERENCE:
		return true;
	case SljitNativeRegionExpressionKind::CONSTANT:
		if (require_boolean) {
			error = "SLJIT constant projection cannot lower as a predicate";
			return false;
		}
		return true;
	case SljitNativeRegionExpressionKind::DECIMAL128_WIDENING_MULTIPLY:
		if (require_boolean) {
			error = "SLJIT decimal128 widening multiply cannot lower as a predicate";
			return false;
		}
		return build_vector([&](SljitNativeVectorFunction &function) {
			return BuildSljitNativeDecimal128WideningMultiply(semantic.cast_source_width,
			                                                  semantic.right_cast_source_width, function, error);
		});
	case SljitNativeRegionExpressionKind::STRING_COMPRESS:
		if (require_boolean) {
			error = "SLJIT string compression cannot lower as a predicate";
			return false;
		}
		return build_vector([&](SljitNativeVectorFunction &function) {
			return BuildSljitNativeStringCompress(semantic.string_compress_target_size, function, error);
		});
	case SljitNativeRegionExpressionKind::STRING_DECOMPRESS:
		if (require_boolean) {
			error = "SLJIT string decompression cannot lower as a predicate";
			return false;
		}
		return build_vector([&](SljitNativeVectorFunction &function) {
			return BuildSljitNativeStringDecompress(semantic.string_decompress_source_size, function, error);
		});
	case SljitNativeRegionExpressionKind::STRING_SUBSTRING:
		if (require_boolean) {
			error = "SLJIT string substring cannot lower as a predicate";
			return false;
		}
		return true;
	case SljitNativeRegionExpressionKind::ERROR_GUARDED_REFERENCE:
		if (require_boolean) {
			error = "SLJIT error-guarded reference cannot lower as a predicate";
			return false;
		}
		return build_vector([&](SljitNativeVectorFunction &function) {
			return BuildSljitNativeErrorGuardedReference(semantic.guarded_value_size, semantic.guard_compare_op,
			                                             semantic.guard_constant_on_left, function, error);
		});
	case SljitNativeRegionExpressionKind::STRING_FORMULA:
		// the formulas run in C++; a filter's conjuncts the trees evaluate select first
		if (!require_boolean || !semantic.string_formula_tree) {
			return true;
		}
		BindSljitTreeSelectFacts(*semantic.string_formula_tree, expr);
		return build_select([&](SljitNativeVectorFunction &function) {
			return BuildSljitNativeTypedExpressionTreeSelect(*semantic.string_formula_tree, function, error,
			                                                 semantic.emit_flat_nullable_fast_path);
		});
	case SljitNativeRegionExpressionKind::TYPED_EXPRESSION_TREE:
		if (require_boolean && semantic.return_type.id() != LogicalTypeId::BOOLEAN) {
			error = "SLJIT typed expression tree predicate must return BOOLEAN";
			return false;
		}
		if (!semantic.expression_tree) {
			error = "SLJIT typed expression tree plan is missing its typed expression IR";
			return false;
		}
		if (require_boolean) {
			BindSljitTreeSelectFacts(*semantic.expression_tree, expr);
			return build_select([&](SljitNativeVectorFunction &function) {
				return BuildSljitNativeTypedExpressionTreeSelect(*semantic.expression_tree, function, error,
				                                                 semantic.emit_flat_nullable_fast_path);
			});
		}
		return build_vector([&](SljitNativeVectorFunction &function) {
			return BuildSljitNativeTypedExpressionTree(*semantic.expression_tree, semantic.integer_kind, function,
			                                           error, semantic.emit_flat_nullable_fast_path);
		});
	default:
		throw InternalException("Unknown SLJIT native region expression kind");
	}
}

bool SljitPrepareAndCompileExecutableRegionExpression(const SljitNativeRegionExpressionPlan &plan, bool require_boolean,
                                                      SljitExecutableRegionExpression &expr, string &error,
                                                      const vector<bool> *input_not_null) {
	SljitPrepareExecutableRegionExpression(plan, expr, input_not_null);
	return SljitCompilePreparedExecutableRegionExpression(expr, require_boolean, error);
}

void SljitPrepareExecutableFilter(const SljitNativeRegionExpressionPlan &plan, SljitExecutableRegionOp &filter_op,
                                  const vector<bool> *input_not_null, bool copy_auxiliary_expression_tree) {
	D_ASSERT(filter_op.Kind() == SljitNativeRegionOpKind::FILTER);
	auto executable_filter = make_uniq<SljitExecutableFilter>();
	SljitPrepareExecutableRegionExpression(plan, executable_filter->expression, input_not_null,
	                                       copy_auxiliary_expression_tree);
	filter_op.Filter() = std::move(executable_filter);
}

bool SljitCompilePreparedExecutableFilter(SljitExecutableRegionOp &filter_op, string &error) {
	D_ASSERT(filter_op.Kind() == SljitNativeRegionOpKind::FILTER);
	D_ASSERT(filter_op.Filter());
	return SljitCompilePreparedExecutableRegionExpression(filter_op.Filter()->expression, true, error);
}

bool SljitPrepareAndCompileExecutableFilter(const SljitNativeRegionExpressionPlan &plan,
                                            SljitExecutableRegionOp &filter_op, string &error,
                                            const vector<bool> *input_not_null, bool copy_auxiliary_expression_tree) {
	SljitPrepareExecutableFilter(plan, filter_op, input_not_null, copy_auxiliary_expression_tree);
	return SljitCompilePreparedExecutableFilter(filter_op, error);
}

} // namespace duckdb
