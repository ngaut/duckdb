//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_executable_aggregate_filtered_codegen.cpp
//
//
//===----------------------------------------------------------------------===//

#include "sljit_executable_aggregate_codegen.hpp"

#include "sljit_aggregate_dictionary_entry_codegen.hpp"
#include "sljit_executable_aggregate_payload_sources.hpp"
#include "sljit_native_codegen.hpp"
#include "sljit_native_util.hpp"
#include "sljit_codegen_internal.hpp"
#include "sljit_typed_expression_plan.hpp"

namespace duckdb {

static unique_ptr<ExecutionExpressionIR>
SljitPayloadReferenceExpressionTree(const SljitNativeRegionExpressionPlan &plan) {
	auto result = make_uniq<ExecutionExpressionIR>();
	result->kind = ExecutionExpressionIRKind::REFERENCE;
	result->return_type = plan.return_type;
	result->physical_type = plan.return_type.InternalType();
	result->validity = ExecutionExpressionValidityKind::SOURCE;
	result->source = ExecutionExpressionSourceKind::VECTOR;
	result->exception_behavior = ExecutionExpressionExceptionKind::NONE;
	result->ref_index = 0;
	return result;
}

static bool NormalizeSljitFilteredAggregatePayloadExpression(SljitExecutableRegionExpression &payload,
                                                             vector<idx_t> &local_sources) {
	if (payload.plan.expression_tree) {
		payload.plan.kind = SljitNativeRegionExpressionKind::TYPED_EXPRESSION_TREE;
		local_sources = payload.input_source_indices;
		return true;
	}
	if (payload.plan.kind != SljitNativeRegionExpressionKind::REFERENCE ||
	    payload.plan.source_index >= payload.input_source_indices.size()) {
		return false;
	}
	const auto source_column = payload.InputColumn(payload.plan.source_index);
	payload.plan.expression_tree = SljitPayloadReferenceExpressionTree(payload.plan);
	payload.plan.kind = SljitNativeRegionExpressionKind::TYPED_EXPRESSION_TREE;
	local_sources.clear();
	local_sources.push_back(source_column);
	payload.plan.expression_tree_source_indices = local_sources;
	payload.input_source_indices = local_sources;
	return true;
}

//! SljitCombinedSourceFacts::validity_only_sources of a kernel whose predicate, payloads and typed group expressions
//! read the combined sources. A COUNT(*) payload reads none; a payload that is no typed tree reads its source's values;
//! a group expression that is no typed tree reads the group sources, numbered apart
static vector<bool> SljitCollectValidityOnlySources(const ExecutionExpressionIR *predicate,
                                                    const vector<SljitNativeRegionExpressionPlan> &payloads,
                                                    const vector<ExecutionRegionAggregateInput> &aggregates,
                                                    const vector<SljitNativeRegionExpressionPlan> &group_expressions,
                                                    idx_t source_count) {
	D_ASSERT(payloads.size() == aggregates.size());
	vector<reference<const ExecutionExpressionIR>> expressions;
	vector<idx_t> value_sources;
	if (predicate) {
		expressions.push_back(*predicate);
	}
	for (idx_t payload_idx = 0; payload_idx < payloads.size(); payload_idx++) {
		auto &payload = payloads[payload_idx];
		if (aggregates[payload_idx].primitive_update_kind == AggregatePrimitiveUpdateKind::COUNT_STAR) {
			continue;
		}
		if (payload.kind == SljitNativeRegionExpressionKind::TYPED_EXPRESSION_TREE && payload.expression_tree) {
			expressions.push_back(*payload.expression_tree);
		} else {
			value_sources.push_back(payload.source_index);
		}
	}
	for (auto &group_expression : group_expressions) {
		if (group_expression.kind == SljitNativeRegionExpressionKind::TYPED_EXPRESSION_TREE &&
		    group_expression.expression_tree) {
			expressions.push_back(*group_expression.expression_tree);
		}
	}
	auto result = CollectSljitTypedExpressionTreeValidityOnlySources(expressions, source_count);
	for (auto source_index : value_sources) {
		if (source_index < source_count) {
			result[source_index] = false;
		}
	}
	return result;
}

static bool NormalizeSljitFilteredPerfectHashAggregatePayloadExpression(SljitExecutableRegionExpression &payload,
                                                                        vector<idx_t> &local_sources) {
	if (payload.plan.kind == SljitNativeRegionExpressionKind::TYPED_EXPRESSION_TREE && payload.plan.expression_tree) {
		local_sources = payload.input_source_indices;
		return true;
	}
	if (payload.plan.kind != SljitNativeRegionExpressionKind::REFERENCE ||
	    payload.plan.source_index >= payload.input_source_indices.size()) {
		return false;
	}
	const auto source_index = payload.InputColumn(payload.plan.source_index);
	payload.plan.expression_tree = SljitPayloadReferenceExpressionTree(payload.plan);
	payload.plan.kind = SljitNativeRegionExpressionKind::TYPED_EXPRESSION_TREE;
	local_sources.clear();
	local_sources.push_back(source_index);
	payload.plan.expression_tree_source_indices = local_sources;
	payload.input_source_indices = local_sources;
	return true;
}

//! The guard every payload shares, CASE WHEN g THEN v END (an aggregate FILTER), joins the predicate and leaves v as
//! the payload: a row g does not keep adds to no aggregate either way, and the predicate's loops (packed lanes, sampled
//! branches) decide it for all of them at once. A COUNT(*), which counts every row, keeps the guard where it is
static void SljitHoistSharedAggregateGuard(unique_ptr<ExecutionExpressionIR> &predicate,
                                           vector<SljitNativeRegionExpressionPlan> &payloads,
                                           const vector<ExecutionRegionAggregateInput> &aggregates) {
	optional_ptr<const ExecutionExpressionIR> guard;
	for (idx_t payload_idx = 0; payload_idx < payloads.size(); payload_idx++) {
		auto &tree = payloads[payload_idx].expression_tree;
		if (aggregates[payload_idx].primitive_update_kind == AggregatePrimitiveUpdateKind::COUNT_STAR || !tree ||
		    tree->kind != ExecutionExpressionIRKind::CASE || tree->children.size() != 2 || !tree->else_node ||
		    tree->else_node->kind != ExecutionExpressionIRKind::CONSTANT || !tree->else_node->constant.IsNull()) {
			return;
		}
		if (guard && !ExecutionExpressionIREquals(*guard, *tree->children[0])) {
			return;
		}
		guard = tree->children[0].get();
	}
	if (!guard) {
		return;
	}
	auto hoisted = guard->Copy();
	for (auto &payload : payloads) {
		payload.expression_tree = std::move(payload.expression_tree->children[1]);
	}
	if (predicate->kind == ExecutionExpressionIRKind::CONSTANT && !predicate->constant.IsNull() &&
	    predicate->constant.GetValue<bool>()) {
		predicate = std::move(hoisted);
		return;
	}
	if (predicate->kind != ExecutionExpressionIRKind::CONJUNCTION ||
	    predicate->conjunction_op != ExecutionExpressionConjunctionOp::AND) {
		auto conjunction = make_uniq<ExecutionExpressionIR>();
		conjunction->kind = ExecutionExpressionIRKind::CONJUNCTION;
		conjunction->conjunction_op = ExecutionExpressionConjunctionOp::AND;
		conjunction->return_type = LogicalType::BOOLEAN;
		conjunction->physical_type = PhysicalType::BOOL;
		conjunction->validity = ExecutionExpressionValidityKind::THREE_VALUED_BOOLEAN;
		conjunction->source = ExecutionExpressionSourceKind::DERIVED;
		conjunction->exception_behavior = ExecutionExpressionExceptionKind::NONE;
		conjunction->children.push_back(std::move(predicate));
		predicate = std::move(conjunction);
	}
	predicate->children.push_back(std::move(hoisted));
}

//! Compiles the kernel that adds the payloads of each row `filter` accepts to an ungrouped aggregate's states, over the
//! input sources the filter and the payloads read. `kernel` holds no code for a shape the kernel does not compile.
static bool SljitTryBuildUngroupedFilteredAggregateKernel(const SljitExecutableRegionExpression &filter,
                                                          const SljitExecutableAggregateUpdate &aggregate_update,
                                                          const vector<bool> &input_not_null,
                                                          SljitExecutableFilteredAggregateUpdate &kernel,
                                                          string &error) {
	if (!aggregate_update.plan.UsesPrimitivePayloads() || aggregate_update.plan.use_grouped_state_addresses ||
	    aggregate_update.plan.sink_info.Kind() != ExecutionRegionSinkKind::UNGROUPED_AGGREGATE_UPDATE ||
	    aggregate_update.payloads.empty() ||
	    aggregate_update.payloads.size() != aggregate_update.plan.sink_info.aggregates.size() ||
	    !filter.plan.expression_tree) {
		return true;
	}
	for (idx_t payload_idx = 0; payload_idx < aggregate_update.payloads.size(); payload_idx++) {
		auto primitive_kind = aggregate_update.plan.sink_info.aggregates[payload_idx].primitive_update_kind;
		if (!SljitFilteredAggregateKindCanGenerate(primitive_kind)) {
			return true;
		}
	}

	kernel.filter.plan = filter.plan.Copy(true, false);
	kernel.payloads.reserve(aggregate_update.payloads.size());
	for (auto &payload : aggregate_update.payloads) {
		SljitExecutableRegionExpression filtered_payload;
		filtered_payload.plan = payload.plan.Copy(true, false);
		filtered_payload.input_source_indices = payload.input_source_indices;
		filtered_payload.input_source_not_null = payload.input_source_not_null;
		kernel.payloads.push_back(std::move(filtered_payload));
	}

	vector<idx_t> combined_sources;
	vector<bool> combined_source_not_null;
	auto &filter_sources =
	    filter.input_source_indices.empty() ? filter.plan.expression_tree_source_indices : filter.input_source_indices;
	RemapSljitExpressionTreeToCombinedInputs(*kernel.filter.plan.expression_tree, filter_sources, combined_sources,
	                                         &combined_source_not_null, &input_not_null);
	for (idx_t payload_idx = 0; payload_idx < aggregate_update.payloads.size(); payload_idx++) {
		auto primitive_kind = aggregate_update.plan.sink_info.aggregates[payload_idx].primitive_update_kind;
		if (!SljitFilteredAggregateUsesPayloadExpression(primitive_kind)) {
			continue;
		}
		vector<idx_t> payload_sources;
		if (!NormalizeSljitFilteredAggregatePayloadExpression(kernel.payloads[payload_idx], payload_sources)) {
			return true;
		}
		RemapSljitExpressionTreeToCombinedInputs(*kernel.payloads[payload_idx].plan.expression_tree, payload_sources,
		                                         combined_sources, &combined_source_not_null, &input_not_null);
	}
	kernel.input_source_indices = combined_sources;
	kernel.input_source_not_null = combined_source_not_null;
	kernel.filter.input_source_indices = combined_sources;
	kernel.filter.input_source_not_null = combined_source_not_null;
	kernel.filter.plan.expression_tree_source_indices = combined_sources;
	vector<SljitNativeRegionExpressionPlan> codegen_payloads;
	codegen_payloads.reserve(kernel.payloads.size());
	for (auto &payload : kernel.payloads) {
		payload.input_source_indices = combined_sources;
		payload.input_source_not_null = combined_source_not_null;
		payload.plan.expression_tree_source_indices = combined_sources;
		codegen_payloads.push_back(payload.plan.Copy(true, false));
	}
	// the aggregates by dictionary entry read the payloads' CASEs, which hoisting the shared guard takes apart
	if (!SljitTryBuildDictionaryEntryAggregate(*kernel.filter.plan.expression_tree, codegen_payloads,
	                                           aggregate_update.plan.sink_info.aggregates, combined_source_not_null,
	                                           kernel.source_facts.dictionary_entry_aggregate, error)) {
		return false;
	}
	// the kernel's code reads the hoisted trees; the payloads keep what the aggregates compute, which other paths run
	auto codegen_predicate = kernel.filter.plan.expression_tree->Copy();
	SljitHoistSharedAggregateGuard(codegen_predicate, codegen_payloads, aggregate_update.plan.sink_info.aggregates);

	{
		vector<reference<const ExecutionExpressionIR>> expressions {*codegen_predicate};
		for (auto &payload : codegen_payloads) {
			if (payload.expression_tree) {
				expressions.push_back(*payload.expression_tree);
			}
		}
		for (auto &node : CollectSljitTypedExpressionTreeStringMatches(expressions)) {
			SljitStringMatch match;
			TryReadSljitStringMatch(node.get(), match);
			kernel.source_facts.string_matches.push_back(std::move(match));
		}
		kernel.source_facts.match_only_sources.assign(combined_sources.size(), false);
		vector<reference<const ExecutionExpressionIR>> payload_expressions(expressions.begin() + 1, expressions.end());
		for (auto source_index :
		     CollectSljitTypedExpressionTreeStringMatchOnlySources(codegen_predicate.get(), payload_expressions)) {
			kernel.source_facts.match_only_sources[source_index] = true;
		}
		kernel.source_facts.validity_only_sources =
		    SljitCollectValidityOnlySources(codegen_predicate.get(), codegen_payloads,
		                                    aggregate_update.plan.sink_info.aggregates, {}, combined_sources.size());
	}
	SljitNativeAggregateUpdateFunction function = nullptr;
	string filtered_error;
	auto code = BuildSljitNativeFilteredUngroupedFusedPrimitiveAggregateUpdate(
	    *codegen_predicate, codegen_payloads, aggregate_update.plan.sink_info.aggregates, function,
	    kernel.source_facts.fast_null_rows, filtered_error);
	auto compiled = SljitCompiledFunction<SljitNativeAggregateUpdateFunction>::TryCreate(std::move(code), function);
	if (compiled.IsExecutable()) {
		kernel.compiled = std::move(compiled);
		kernel.kind = SljitFilteredAggregateKernelKind::UNGROUPED_PAYLOAD;
		kernel.payload_source_layout = SljitAggregatePayloadSourceLayout::FUSED_COMBINED;
		return true;
	}
	if (!filtered_error.empty() && filtered_error.rfind("unsupported", 0) != 0) {
		error = filtered_error;
		return false;
	}
	return true;
}

bool SljitTryBuildFilteredAggregateUpdate(SljitExecutableRegionOp &filter_op, SljitExecutableRegionOp &aggregate_op,
                                          string &error, const vector<bool> &input_not_null,
                                          const vector<Value> &input_min_values,
                                          const vector<Value> &input_max_values) {
	if (filter_op.Kind() != SljitNativeRegionOpKind::FILTER ||
	    aggregate_op.Kind() != SljitNativeRegionOpKind::AGGREGATE_UPDATE) {
		return true;
	}
	D_ASSERT(filter_op.Filter());
	auto &filter = filter_op.Filter()->expression;
	auto &aggregate_update = aggregate_op.AggregateUpdate();
	if (aggregate_update.filtered_update.IsExecutable() || !aggregate_update.plan.UsesPrimitivePayloads() ||
	    aggregate_update.payloads.empty() ||
	    aggregate_update.payloads.size() != aggregate_update.plan.sink_info.aggregates.size()) {
		return true;
	}
	// a string filter that runs behind a packed prefix stays a filter: it rejects most rows a lane group at a time,
	// and the scan reads the other columns only for the rows it keeps (the fused kernel reads every row)
	if (!filter.plan.expression_tree || SljitStringFilterHasPackedPrefix(filter.plan)) {
		return true;
	}

	if (aggregate_update.plan.use_perfect_hash_group_lookup &&
	    aggregate_update.plan.sink_info.Kind() == ExecutionRegionSinkKind::PERFECT_HASH_AGGREGATE_UPDATE) {
		SljitExecutableFilteredAggregateUpdate filtered_update;
		filtered_update.filter.plan = filter.plan.Copy(true, false);
		filtered_update.payloads.reserve(aggregate_update.payloads.size());
		for (auto &payload : aggregate_update.payloads) {
			SljitExecutableRegionExpression filtered_payload;
			filtered_payload.plan = payload.plan.Copy(true, false);
			filtered_payload.input_source_indices = payload.input_source_indices;
			filtered_payload.input_source_not_null = payload.input_source_not_null;
			filtered_update.payloads.push_back(std::move(filtered_payload));
		}
		if (!filtered_update.filter.plan.expression_tree) {
			return true;
		}

		vector<idx_t> combined_sources;
		vector<bool> combined_source_not_null;
		vector<Value> combined_source_min_values;
		vector<Value> combined_source_max_values;
		auto &filter_sources = filter.input_source_indices.empty() ? filter.plan.expression_tree_source_indices
		                                                           : filter.input_source_indices;
		RemapSljitExpressionTreeToCombinedInputs(*filtered_update.filter.plan.expression_tree, filter_sources,
		                                         combined_sources, &combined_source_not_null, &input_not_null,
		                                         &combined_source_min_values, &combined_source_max_values,
		                                         &input_min_values, &input_max_values);

		for (idx_t payload_idx = 0; payload_idx < aggregate_update.payloads.size(); payload_idx++) {
			auto &aggregate = aggregate_update.plan.sink_info.aggregates[payload_idx];
			auto &payload = filtered_update.payloads[payload_idx];
			if (aggregate.primitive_update_kind == AggregatePrimitiveUpdateKind::COUNT_STAR) {
				continue;
			}
			vector<idx_t> local_sources;
			if (!NormalizeSljitFilteredPerfectHashAggregatePayloadExpression(payload, local_sources)) {
				return true;
			}
			if (local_sources.empty()) {
				return true;
			}
			RemapSljitExpressionTreeToCombinedInputs(*payload.plan.expression_tree, local_sources, combined_sources,
			                                         &combined_source_not_null, &input_not_null,
			                                         &combined_source_min_values, &combined_source_max_values,
			                                         &input_min_values, &input_max_values);
		}
		vector<SljitNativeRegionExpressionPlan> codegen_group_expressions;
		if (!SljitRemapGroupExpressionsToCombinedInputs(
		        aggregate_update.plan.group_expressions, combined_sources, codegen_group_expressions,
		        &combined_source_not_null, &input_not_null, &combined_source_min_values, &combined_source_max_values,
		        &input_min_values, &input_max_values)) {
			return true;
		}

		filtered_update.input_source_indices = combined_sources;
		filtered_update.input_source_not_null = combined_source_not_null;
		filtered_update.filter.input_source_indices = combined_sources;
		filtered_update.filter.input_source_not_null = combined_source_not_null;
		filtered_update.filter.plan.expression_tree_source_indices = combined_sources;
		vector<SljitNativeRegionExpressionPlan> codegen_payloads;
		codegen_payloads.reserve(filtered_update.payloads.size());
		for (auto &payload : filtered_update.payloads) {
			payload.input_source_indices = combined_sources;
			payload.input_source_not_null = combined_source_not_null;
			payload.plan.expression_tree_source_indices = combined_sources;
			codegen_payloads.push_back(payload.plan.Copy(true, false));
		}
		for (auto &group_expression : codegen_group_expressions) {
			if (group_expression.kind == SljitNativeRegionExpressionKind::TYPED_EXPRESSION_TREE) {
				group_expression.expression_tree_source_indices = combined_sources;
			}
		}

		filtered_update.source_facts.validity_only_sources = SljitCollectValidityOnlySources(
		    filtered_update.filter.plan.expression_tree.get(), codegen_payloads,
		    aggregate_update.plan.sink_info.aggregates, codegen_group_expressions, combined_sources.size());

		SljitNativeAggregateUpdateFunction function = nullptr;
		SljitPerfectHashGroupWitness group_witness;
		SljitCombinedSourceFacts string_match_facts;
		string filtered_error;
		auto code = BuildSljitNativeFilteredPerfectHashGroupedFusedAggregateUpdate(
		    *filtered_update.filter.plan.expression_tree, codegen_payloads, aggregate_update.plan.sink_info.aggregates,
		    aggregate_update.plan.sink_info.groups, codegen_group_expressions, aggregate_update.plan.sink_info.contract,
		    combined_source_not_null, combined_source_min_values, combined_source_max_values, function, group_witness,
		    string_match_facts, filtered_error);
		auto compiled = SljitCompiledFunction<SljitNativeAggregateUpdateFunction>::TryCreate(std::move(code), function);
		if (compiled.IsExecutable()) {
			filtered_update.compiled = std::move(compiled);
			filtered_update.group_witness = group_witness;
			filtered_update.source_facts.string_matches = std::move(string_match_facts.string_matches);
			filtered_update.source_facts.match_only_sources = std::move(string_match_facts.match_only_sources);
			filtered_update.kind = SljitFilteredAggregateKernelKind::PERFECT_HASH_GROUPED;
			filtered_update.payload_source_layout = SljitAggregatePayloadSourceLayout::FUSED_COMBINED;
			aggregate_update.filtered_update = std::move(filtered_update);
			return true;
		}
		if (!filtered_error.empty() && filtered_error.rfind("unsupported", 0) != 0) {
			error = filtered_error;
			return false;
		}
	}

	SljitExecutableFilteredAggregateUpdate filtered_update;
	if (!SljitTryBuildUngroupedFilteredAggregateKernel(filter, aggregate_update, input_not_null, filtered_update,
	                                                   error)) {
		return false;
	}
	if (filtered_update.IsExecutable()) {
		aggregate_update.filtered_update = std::move(filtered_update);
	}
	return true;
}

bool SljitTryBuildUngroupedAggregateKernel(SljitExecutableAggregateUpdate &aggregate_update, string &error,
                                           const vector<bool> &input_not_null) {
	// the kernel of a filter every row passes
	SljitExecutableRegionExpression every_row;
	every_row.plan.kind = SljitNativeRegionExpressionKind::TYPED_EXPRESSION_TREE;
	every_row.plan.return_type = LogicalType::BOOLEAN;
	every_row.plan.expression_tree = make_uniq<ExecutionExpressionIR>();
	auto &constant = *every_row.plan.expression_tree;
	constant.kind = ExecutionExpressionIRKind::CONSTANT;
	constant.return_type = LogicalType::BOOLEAN;
	constant.physical_type = PhysicalType::BOOL;
	constant.validity = ExecutionExpressionValidityKind::CONSTANT_VALID;
	constant.source = ExecutionExpressionSourceKind::CONSTANT;
	constant.exception_behavior = ExecutionExpressionExceptionKind::NONE;
	constant.constant = Value::BOOLEAN(true);

	SljitExecutableFilteredAggregateUpdate kernel;
	if (!SljitTryBuildUngroupedFilteredAggregateKernel(every_row, aggregate_update, input_not_null, kernel, error)) {
		return false;
	}
	if (!kernel.IsExecutable()) {
		return true;
	}
	aggregate_update.payloads = std::move(kernel.payloads);
	aggregate_update.fused_payload_update = std::move(kernel.compiled);
	aggregate_update.payload_source_layout = SljitAggregatePayloadSourceLayout::FUSED_COMBINED;
	aggregate_update.combined_payload_source_indices = std::move(kernel.input_source_indices);
	aggregate_update.combined_payload_source_not_null = std::move(kernel.input_source_not_null);
	aggregate_update.combined_payload_source_facts = std::move(kernel.source_facts);
	return true;
}

} // namespace duckdb
