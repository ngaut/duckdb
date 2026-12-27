//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_executable_aggregate_filtered_codegen.cpp
//
//
//===----------------------------------------------------------------------===//

#include "sljit_executable_aggregate_codegen.hpp"
#include "sljit_aggregate_payload_descriptor.hpp"

#include "sljit_aggregate_dictionary_entry_codegen.hpp"
#include "sljit_aggregate_typed_payload_codegen.hpp"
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
//! a group expression that is not computed reads the group sources, numbered apart
static vector<bool> SljitCollectValidityOnlySources(const ExecutionExpressionIR *predicate,
                                                    const vector<SljitNativeRegionExpressionPlan> &payloads,
                                                    const vector<ExecutionRegionAggregateInput> &aggregates,
                                                    const vector<SljitNativeRegionExpressionPlan> &group_expressions,
                                                    const vector<ExecutionRegionGroupInput> &groups,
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
	for (idx_t group_idx = 0; group_idx < group_expressions.size(); group_idx++) {
		if (SljitGroupExpressionIsComputed(group_expressions[group_idx], groups[group_idx])) {
			expressions.push_back(*group_expressions[group_idx].expression_tree);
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

void SljitCollectStringMatchFacts(optional_ptr<const ExecutionExpressionIR> predicate,
                                  const vector<SljitNativeRegionExpressionPlan> &payloads, idx_t source_count,
                                  SljitCombinedSourceFacts &facts) {
	for (auto &node : CollectSljitTypedExpressionTreeStringMatches(SljitUpdateRowExpressions(predicate, payloads))) {
		SljitStringMatch match;
		TryReadSljitStringMatch(node.get(), match);
		facts.string_matches.push_back(std::move(match));
	}
	facts.match_only_sources =
	    SljitStringMatchOnlySources(predicate, SljitUpdateRowExpressions(nullptr, payloads), payloads, source_count);
}

//! A sum of a DECIMAL column stored in 32 bits adds its raw integers, which share one scale: the kernel reads the
//! column as the INTEGER it is stored as
static void SljitReadNarrowDecimalPayloadAsInteger(SljitNativeRegionExpressionPlan &payload,
                                                   AggregatePrimitiveUpdateKind kind) {
	auto &tree = payload.expression_tree;
	if (!AggregatePrimitiveFacts(kind).IsIntegerSum() || !tree || tree->kind != ExecutionExpressionIRKind::REFERENCE ||
	    tree->return_type.id() != LogicalTypeId::DECIMAL || tree->physical_type != PhysicalType::INT32) {
		return;
	}
	tree->return_type = LogicalType::INTEGER;
}

unique_ptr<ExecutionExpressionIR>
SljitTakeSharedAggregateGuard(vector<SljitNativeRegionExpressionPlan> &payloads,
                              const vector<ExecutionRegionAggregateInput> &aggregates) {
	optional_ptr<const ExecutionExpressionIR> guard;
	for (idx_t payload_idx = 0; payload_idx < payloads.size(); payload_idx++) {
		auto &tree = payloads[payload_idx].expression_tree;
		if (aggregates[payload_idx].primitive_update_kind == AggregatePrimitiveUpdateKind::COUNT_STAR || !tree ||
		    tree->kind != ExecutionExpressionIRKind::CASE || tree->children.size() != 2 || !tree->else_node ||
		    tree->else_node->kind != ExecutionExpressionIRKind::CONSTANT || !tree->else_node->constant.IsNull()) {
			return nullptr;
		}
		if (guard && !ExecutionExpressionIREquals(*guard, *tree->children[0])) {
			return nullptr;
		}
		guard = tree->children[0].get();
	}
	if (!guard) {
		return nullptr;
	}
	auto result = guard->Copy();
	for (idx_t payload_idx = 0; payload_idx < payloads.size(); payload_idx++) {
		auto &tree = payloads[payload_idx].expression_tree;
		tree = std::move(tree->children[1]);
		SljitReadNarrowDecimalPayloadAsInteger(payloads[payload_idx], aggregates[payload_idx].primitive_update_kind);
	}
	return result;
}

//! The guard the payloads share joins the predicate, whose loops (packed lanes, sampled branches) then decide it for
//! all of them at once
static void SljitHoistSharedAggregateGuard(unique_ptr<ExecutionExpressionIR> &predicate,
                                           vector<SljitNativeRegionExpressionPlan> &payloads,
                                           const vector<ExecutionRegionAggregateInput> &aggregates) {
	auto hoisted = SljitTakeSharedAggregateGuard(payloads, aggregates);
	if (!hoisted) {
		return;
	}
	if (SljitExpressionIRIsTrue(*predicate)) {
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

bool SljitUngroupedRegionRunsPacked(const SljitNativeRegionExpressionPlan &filter,
                                    const SljitNativeAggregateUpdatePlan &aggregate) {
	auto &aggregates = aggregate.sink_info.aggregates;
	if (!aggregate.GeneratesUpdate(ExecutionRegionSinkKind::UNGROUPED_AGGREGATE_UPDATE) || !filter.expression_tree ||
	    aggregate.payloads.size() != aggregates.size()) {
		return false;
	}
	// the kernel's trees, each in its own source numbering: packing depends on what they compute, not on the sources
	auto predicate = filter.expression_tree->Copy();
	vector<SljitNativeRegionExpressionPlan> payloads;
	for (idx_t payload_idx = 0; payload_idx < aggregates.size(); payload_idx++) {
		const auto kind = aggregates[payload_idx].primitive_update_kind;
		auto payload = aggregate.payloads[payload_idx].Copy(true, false);
		if (AggregatePrimitiveFacts(kind).ReadsPayload() && !payload.expression_tree) {
			if (payload.kind != SljitNativeRegionExpressionKind::REFERENCE) {
				return false;
			}
			payload.expression_tree = SljitPayloadReferenceExpressionTree(payload);
			payload.kind = SljitNativeRegionExpressionKind::TYPED_EXPRESSION_TREE;
		}
		SljitReadNarrowDecimalPayloadAsInteger(payload, kind);
		payloads.push_back(std::move(payload));
	}
	SljitHoistSharedAggregateGuard(predicate, payloads, aggregates);
	return SljitUngroupedUpdateRunsPacked(*predicate, payloads, aggregates);
}

//! The kernel that adds the payloads of each row `filter` accepts to an ungrouped aggregate's states, planned and
//! compiled together (SljitUngroupedUpdateKernel). `kernel` holds no code for a shape the kernel does not compile.
static bool SljitTryBuildUngroupedUpdateKernel(const SljitExecutableRegionExpression &filter,
                                               const SljitExecutableAggregateUpdate &aggregate_update,
                                               const vector<bool> &input_not_null, SljitUngroupedUpdateKernel &kernel,
                                               string &error) {
	auto &aggregates = aggregate_update.plan.sink_info.aggregates;
	if (!aggregate_update.plan.GeneratesUpdate(ExecutionRegionSinkKind::UNGROUPED_AGGREGATE_UPDATE) ||
	    aggregate_update.payloads.empty() || aggregate_update.payloads.size() != aggregates.size() ||
	    !filter.plan.expression_tree) {
		return true;
	}
	for (auto &aggregate : aggregates) {
		if (!AggregatePrimitiveFacts(aggregate.primitive_update_kind).IsAccumulation()) {
			return true;
		}
	}

	// the filter's and the payloads' trees, read over the sources they share in one numbering
	vector<idx_t> combined_sources;
	vector<bool> combined_source_not_null;
	auto predicate = filter.plan.expression_tree->Copy();
	auto &filter_sources =
	    filter.input_source_indices.empty() ? filter.plan.expression_tree_source_indices : filter.input_source_indices;
	RemapSljitExpressionTreeToCombinedInputs(*predicate, filter_sources, combined_sources, &combined_source_not_null,
	                                         &input_not_null);
	vector<SljitNativeRegionExpressionPlan> payloads;
	payloads.reserve(aggregates.size());
	for (idx_t payload_idx = 0; payload_idx < aggregates.size(); payload_idx++) {
		auto &source = aggregate_update.payloads[payload_idx];
		SljitExecutableRegionExpression payload;
		payload.plan = source.plan.Copy(true, false);
		payload.input_source_indices = source.input_source_indices;
		payload.input_source_not_null = source.input_source_not_null;
		if (AggregatePrimitiveFacts(aggregates[payload_idx].primitive_update_kind).ReadsPayload()) {
			vector<idx_t> payload_sources;
			if (!NormalizeSljitFilteredAggregatePayloadExpression(payload, payload_sources)) {
				return true;
			}
			RemapSljitExpressionTreeToCombinedInputs(*payload.plan.expression_tree, payload_sources, combined_sources,
			                                         &combined_source_not_null, &input_not_null);
		}
		payloads.push_back(std::move(payload.plan));
	}
	for (idx_t payload_idx = 0; payload_idx < payloads.size(); payload_idx++) {
		payloads[payload_idx].expression_tree_source_indices = combined_sources;
		SljitReadNarrowDecimalPayloadAsInteger(payloads[payload_idx], aggregates[payload_idx].primitive_update_kind);
	}
	// the aggregates by dictionary entry read the payloads' CASEs, which hoisting the shared guard takes apart
	if (!SljitTryBuildDictionaryEntryAggregate(*predicate, payloads, aggregates, combined_source_not_null,
	                                           kernel.dictionary_entry, error)) {
		return false;
	}
	SljitHoistSharedAggregateGuard(predicate, payloads, aggregates);

	SljitCollectStringMatchFacts(predicate.get(), payloads, combined_sources.size(), kernel.source_facts);
	kernel.source_facts.validity_only_sources =
	    SljitCollectValidityOnlySources(predicate.get(), payloads, aggregates, {}, {}, combined_sources.size());
	SljitNativeAggregateUpdateFunction function = nullptr;
	string kernel_error;
	auto code = BuildSljitNativeFilteredUngroupedFusedPrimitiveAggregateUpdate(
	    *predicate, payloads, aggregates, function, kernel.source_facts.fast_null_rows, kernel_error);
	auto compiled = SljitCompiledFunction<SljitNativeAggregateUpdateFunction>::TryCreate(std::move(code), function);
	if (!compiled.IsExecutable()) {
		kernel = SljitUngroupedUpdateKernel();
		if (!kernel_error.empty() && kernel_error.rfind("unsupported", 0) != 0) {
			error = kernel_error;
			return false;
		}
		return true;
	}
	kernel.predicate = std::move(predicate);
	for (auto &payload : payloads) {
		kernel.payloads.push_back(std::move(payload.expression_tree));
	}
	kernel.source_indices = std::move(combined_sources);
	kernel.source_not_null = std::move(combined_source_not_null);
	kernel.compiled = std::move(compiled);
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
	if (aggregate_update.filtered_update.IsExecutable() || aggregate_update.filtered_ungrouped_kernel.IsExecutable()) {
		return true;
	}
	// the plan placed the filter in this aggregate's kernel (SljitFilterPlacement::AGGREGATE_KERNEL)
	D_ASSERT(filter.plan.expression_tree && aggregate_update.plan.generated_update);
	D_ASSERT(aggregate_update.payloads.size() == aggregate_update.plan.sink_info.aggregates.size());

	if (aggregate_update.plan.GeneratesUpdate(ExecutionRegionSinkKind::PERFECT_HASH_AGGREGATE_UPDATE)) {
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
		        aggregate_update.plan.group_expressions, aggregate_update.plan.sink_info.groups, combined_sources,
		        codegen_group_expressions, &combined_source_not_null, &input_not_null, &combined_source_min_values,
		        &combined_source_max_values, &input_min_values, &input_max_values)) {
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

		filtered_update.source_facts.validity_only_sources =
		    SljitCollectValidityOnlySources(filtered_update.filter.plan.expression_tree.get(), codegen_payloads,
		                                    aggregate_update.plan.sink_info.aggregates, codegen_group_expressions,
		                                    aggregate_update.plan.sink_info.groups, combined_sources.size());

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
			aggregate_update.filtered_update = std::move(filtered_update);
			return true;
		}
		if (!filtered_error.empty() && filtered_error.rfind("unsupported", 0) != 0) {
			error = filtered_error;
			return false;
		}
	}

	return SljitTryBuildUngroupedUpdateKernel(filter, aggregate_update, input_not_null,
	                                          aggregate_update.filtered_ungrouped_kernel, error);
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

	return SljitTryBuildUngroupedUpdateKernel(every_row, aggregate_update, input_not_null,
	                                          aggregate_update.ungrouped_kernel, error);
}

} // namespace duckdb
