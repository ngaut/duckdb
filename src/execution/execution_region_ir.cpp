#include "duckdb/execution/execution_region_lowering.hpp"

#include "execution_region_description.hpp"
#include "execution_region_signature.hpp"
#include "execution_region_stage_plan.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/execution/execution_contract.hpp"

#include <algorithm>

namespace duckdb {

static bool ExecutionRegionExpressionReferencesOnlyLocalSourceFilterInput(const ExecutionExpressionIR &expression) {
	if (expression.kind == ExecutionExpressionIRKind::REFERENCE && expression.ref_index != 0) {
		return false;
	}
	if (expression.left && !ExecutionRegionExpressionReferencesOnlyLocalSourceFilterInput(*expression.left)) {
		return false;
	}
	if (expression.right && !ExecutionRegionExpressionReferencesOnlyLocalSourceFilterInput(*expression.right)) {
		return false;
	}
	if (expression.else_node && !ExecutionRegionExpressionReferencesOnlyLocalSourceFilterInput(*expression.else_node)) {
		return false;
	}
	for (auto &child : expression.children) {
		if (child && !ExecutionRegionExpressionReferencesOnlyLocalSourceFilterInput(*child)) {
			return false;
		}
	}
	return true;
}

static bool ExecutionRegionConstantIsSafeIntegralDivisor(const ExecutionExpressionIR &expression) {
	if (expression.kind != ExecutionExpressionIRKind::BINARY ||
	    (expression.binary_op != ExecutionExpressionBinaryOp::MODULO &&
	     expression.binary_op != ExecutionExpressionBinaryOp::INTEGER_DIVIDE) ||
	    !expression.right || expression.right->kind != ExecutionExpressionIRKind::CONSTANT ||
	    expression.right->constant.IsNull()) {
		return false;
	}

	// Division and modulo carry a conservative arithmetic-exception annotation. A
	// non-zero divisor is sufficient for unsigned inputs; signed inputs additionally
	// exclude -1 because MIN / -1 can overflow. This is an execution-contract proof,
	// not a backend capability claim: the backend still lowers the admitted IR itself.
	switch (expression.right->return_type.InternalType()) {
	case PhysicalType::INT8: {
		auto divisor = expression.right->constant.GetValueUnsafe<int8_t>();
		return divisor != 0 && divisor != -1;
	}
	case PhysicalType::INT16: {
		auto divisor = expression.right->constant.GetValueUnsafe<int16_t>();
		return divisor != 0 && divisor != -1;
	}
	case PhysicalType::INT32: {
		auto divisor = expression.right->constant.GetValueUnsafe<int32_t>();
		return divisor != 0 && divisor != -1;
	}
	case PhysicalType::INT64: {
		auto divisor = expression.right->constant.GetValueUnsafe<int64_t>();
		return divisor != 0 && divisor != -1;
	}
	case PhysicalType::UINT8:
		return expression.right->constant.GetValueUnsafe<uint8_t>() != 0;
	case PhysicalType::UINT16:
		return expression.right->constant.GetValueUnsafe<uint16_t>() != 0;
	case PhysicalType::UINT32:
		return expression.right->constant.GetValueUnsafe<uint32_t>() != 0;
	case PhysicalType::UINT64:
		return expression.right->constant.GetValueUnsafe<uint64_t>() != 0;
	default:
		return false;
	}
}

static bool ExecutionRegionExpressionIsExceptionFree(const ExecutionExpressionIR &expression) {
	if (expression.exception_behavior != ExecutionExpressionExceptionKind::NONE &&
	    !ExecutionRegionConstantIsSafeIntegralDivisor(expression)) {
		return false;
	}
	if (expression.left && !ExecutionRegionExpressionIsExceptionFree(*expression.left)) {
		return false;
	}
	if (expression.right && !ExecutionRegionExpressionIsExceptionFree(*expression.right)) {
		return false;
	}
	if (expression.else_node && !ExecutionRegionExpressionIsExceptionFree(*expression.else_node)) {
		return false;
	}
	for (auto &child : expression.children) {
		if (child && !ExecutionRegionExpressionIsExceptionFree(*child)) {
			return false;
		}
	}
	return true;
}

static bool ExecutionRegionTypeCanUseGeneratedSourceStage(const LogicalType &type) {
	switch (type.InternalType()) {
	case PhysicalType::BOOL:
	case PhysicalType::INT8:
	case PhysicalType::INT16:
	case PhysicalType::INT32:
	case PhysicalType::INT64:
	case PhysicalType::INT128:
	case PhysicalType::UINT8:
	case PhysicalType::UINT16:
	case PhysicalType::UINT32:
	case PhysicalType::UINT64:
	case PhysicalType::FLOAT:
	case PhysicalType::DOUBLE:
	case PhysicalType::VARCHAR:
		return true;
	default:
		return false;
	}
}

ExecutionRegionGeneratedSourceFilterCapability
GetExecutionRegionGeneratedSourceFilterCapability(const ExecutionExpressionFragment &expression,
                                                  const LogicalType &source_type) {
	ExecutionRegionGeneratedSourceFilterCapability result;
	if (!expression.root) {
		result.blocker = "source filter expression lowering unavailable";
		return result;
	}
	if (!ExecutionRegionExpressionReferencesOnlyLocalSourceFilterInput(*expression.root)) {
		result.blocker = "source filter expression references non-local input";
		return result;
	}
	if (!ExecutionRegionExpressionIsExceptionFree(*expression.root)) {
		result.blocker = "source filter expression can raise an exception";
		return result;
	}
	if (!ExecutionRegionTypeCanUseGeneratedSourceStage(source_type)) {
		result.blocker = "source filter type is unsupported";
		return result;
	}
	result.can_generate = true;
	return result;
}

static bool ExecutionRegionSourceFilterCanUseGeneratedSourceStage(const ExecutionSourceContract &descriptor,
                                                                  const ExecutionRegionSourceFilter &filter) {
	if (!filter.expression) {
		return false;
	}
	auto &input_types = descriptor.table_scan_contract.source_contract_input_types;
	if (filter.scan_column_index >= input_types.size()) {
		return false;
	}
	return GetExecutionRegionGeneratedSourceFilterCapability(*filter.expression, input_types[filter.scan_column_index])
	    .can_generate;
}

static void AddExecutionRegionSourceFilters(const ExecutionSourceContract &descriptor,
                                            ExecutionRegionSourceInfo &source,
                                            ExecutionExpressionIRMode expression_mode,
                                            ExecutionExpressionAnalysisCache *expression_cache) {
	for (auto &entry : descriptor.filters) {
		ExecutionRegionSourceFilter filter;
		filter.filter_index = entry.filter_index;
		filter.scan_column_index = entry.scan_column_index;
		filter.table_column_index = entry.table_column_index;
		if (!entry.expression) {
			filter.reason = entry.reason.empty() ? "source filter has no expression descriptor" : entry.reason;
			source.filters.push_back(std::move(filter));
			continue;
		}
		filter.expression = expression_cache
		                        ? expression_cache->Copy(*entry.expression, filter.filter_index, expression_mode)
		                        : TryLowerExecutionExpression(*entry.expression, filter.filter_index, expression_mode);
		if (!filter.expression) {
			filter.reason = DescribeExecutionExpressionLoweringFailure(*entry.expression);
		} else {
			filter.generated_source_stage_candidate =
			    ExecutionRegionSourceFilterCanUseGeneratedSourceStage(descriptor, filter);
			if (!filter.generated_source_stage_candidate) {
				auto &input_types = descriptor.table_scan_contract.source_contract_input_types;
				filter.reason = filter.scan_column_index < input_types.size()
				                    ? GetExecutionRegionGeneratedSourceFilterCapability(
				                          *filter.expression, input_types[filter.scan_column_index])
				                          .blocker
				                    : "source filter scan column is outside source input layout";
			}
		}
		source.filters.push_back(std::move(filter));
	}
}

static unique_ptr<ExecutionRegionSourceInfo>
BuildExecutionRegionSourceInfo(const ExecutionSourceContract &descriptor, ExecutionExpressionIRMode expression_mode,
                               ExecutionRegionIRMode mode, ExecutionExpressionAnalysisCache *expression_cache) {
	auto result = make_uniq<ExecutionRegionSourceInfo>();
	result->kind = descriptor.kind;
	result->execution = descriptor.execution;
	result->function_name = descriptor.function_name;
	result->estimated_source_cardinality = descriptor.estimated_source_cardinality;
	result->estimated_source_cardinality_exact = descriptor.estimated_source_cardinality_exact;
	result->finalized_source_cardinality_required = descriptor.finalized_source_cardinality_required;
	result->output_column_count = descriptor.output_column_count;
	result->returned_column_count = descriptor.returned_column_count;
	result->column_ids = descriptor.column_ids;
	result->projection_ids = descriptor.projection_ids;
	result->projection_pushdown = descriptor.projection_pushdown;
	result->filter_pushdown = descriptor.filter_pushdown;
	result->filter_prune = descriptor.filter_prune;
	result->dynamic_filters = descriptor.dynamic_filters;
	result->exact_filter_proofs = descriptor.exact_filter_proofs;
	result->in_out_function = descriptor.in_out_function;
	result->table_scan_contract = descriptor.table_scan_contract;
	result->hash_join_contract = descriptor.hash_join_contract;
	result->nested_loop_join_contract = descriptor.nested_loop_join_contract;
	result->order_contract = descriptor.order_contract;
	result->hash_join_keys = descriptor.hash_join_keys;
	result->source_contract = descriptor.source_contract;
	result->native_state_scan_contract = descriptor.native_state_scan_contract;
	result->reason = descriptor.reason;
	AddExecutionRegionSourceFilters(descriptor, *result, expression_mode, expression_cache);
	result->fields = descriptor.fields;
	FinalizeExecutionRegionSourceInfo(*result, mode);
	return result;
}

static unique_ptr<ExecutionRegionOperatorInfo>
BuildExecutionRegionOperatorInfo(const ExecutionRegionOperatorInfo &descriptor, ExecutionRegionIRMode mode) {
	auto result = make_uniq<ExecutionRegionOperatorInfo>(descriptor);
	FinalizeExecutionRegionOperatorInfo(*result, mode);
	return result;
}

static unique_ptr<ExecutionRegionSourceInfo>
BuildExecutionRegionGenericScanSourceInfo(const ExecutionRegionOperatorEntry &entry, const string &reason,
                                          ExecutionRegionIRMode mode) {
	auto result = make_uniq<ExecutionRegionSourceInfo>();
	result->kind = ExecutionRegionSourceKind::GENERIC_SCAN;
	result->execution = ExecutionRegionSourceExecutionKind::DUCKDB_SOURCE_BOUNDARY;
	result->function_name = StringUtil::Lower(entry.operator_name);
	result->output_column_count = entry.output_types.size();
	result->returned_column_count = entry.output_types.size();
	result->source_contract.status = ExecutionRegionSourceContractStatus::BLOCKED;
	result->source_contract.required_capability = "generic-scan-source-contract";
	result->source_contract.contract_version = "v1";
	result->source_contract.blocker = "generic-scan-source-boundary";
	result->reason = reason;
	FinalizeExecutionRegionSourceInfo(*result, mode);
	return result;
}

static unique_ptr<ExecutionRegionSourceInfo>
BuildExecutionRegionStatefulSourceInfo(const ExecutionRegionOperatorEntry &entry, const string &reason,
                                       ExecutionRegionIRMode mode) {
	auto result = make_uniq<ExecutionRegionSourceInfo>();
	result->kind = ExecutionRegionSourceKind::STATEFUL_OPERATOR;
	result->execution = ExecutionRegionSourceExecutionKind::DUCKDB_SOURCE_BOUNDARY;
	result->function_name = StringUtil::Lower(entry.operator_name);
	result->output_column_count = entry.output_types.size();
	result->returned_column_count = entry.output_types.size();
	result->source_contract.status = ExecutionRegionSourceContractStatus::BLOCKED;
	result->source_contract.required_capability = "stateful-operator-source-contract";
	result->source_contract.contract_version = "v1";
	result->source_contract.blocker = "stateful-source-contract-boundary";
	result->reason = reason;
	FinalizeExecutionRegionSourceInfo(*result, mode);
	return result;
}

static string BuildExecutionRegionGenericSinkContractReason(const ExecutionRegionOperatorEntry &entry) {
	if (entry.IsSortSink()) {
		return "DuckDB ordered sink contract missing;operator=" + entry.operator_name;
	}
	if (entry.IsMaterializationSink()) {
		return "DuckDB materialization sink contract missing;operator=" + entry.operator_name;
	}
	return "DuckDB sink operator missing;operator=" + entry.operator_name;
}

static unique_ptr<ExecutionRegionSinkInfo> BuildExecutionRegionSinkInfo(const ExecutionRegionOperatorEntry &entry,
                                                                        const ExecutionRegionSinkInfo &sink_payload,
                                                                        bool has_sink_contract,
                                                                        ExecutionRegionIRMode mode) {
	auto result =
	    has_sink_contract ? make_uniq<ExecutionRegionSinkInfo>(sink_payload) : make_uniq<ExecutionRegionSinkInfo>();
	if (!has_sink_contract) {
		result->reason = BuildExecutionRegionGenericSinkContractReason(entry);
	}
	FinalizeExecutionRegionSinkInfo(*result, mode);
	return result;
}

static string BuildExecutionRegionSourceBoundaryReason(const ExecutionRegionOperatorEntry &entry) {
	if (!entry.source_boundary_reason.empty()) {
		return entry.source_boundary_reason;
	}
	if (entry.IsScanSource()) {
		return "DuckDB scan source boundary;operator=" + entry.operator_name;
	}
	return "DuckDB stateful source boundary;operator=" + entry.operator_name;
}

static string BuildExecutionRegionSinkBoundaryReason(const ExecutionRegionOperatorEntry &entry) {
	if (entry.HasSinkContract() && !entry.sink_payload.reason.empty()) {
		return entry.sink_payload.reason;
	}
	return BuildExecutionRegionGenericSinkContractReason(entry);
}

static ExecutionRegionNode BuildExecutionRegionBoundaryNode(string label, const ExecutionRegionOperatorEntry &entry,
                                                            ExecutionRegionNodeKind kind, string blocker_reason) {
	ExecutionRegionNode node;
	node.label = std::move(label);
	node.operator_name = entry.operator_name;
	node.operator_kind = entry.operator_kind;
	node.operator_index = entry.operator_index;
	node.kind = kind;
	node.output_types = entry.output_types;
	node.estimated_cardinality = entry.estimated_cardinality;
	node.estimated_cardinality_exact =
	    entry.slot == ExecutionRegionOperatorSlot::SOURCE && entry.source_payload.estimated_source_cardinality_exact;
	node.input_format = ExecutionRegionVectorFormatKind::BOUNDARY;
	node.output_format = ExecutionRegionVectorFormatKind::BOUNDARY;
	node.vector_source = ExecutionRegionVectorSourceKind::BOUNDARY;
	node.selection_source = ExecutionRegionSelectionSourceKind::BOUNDARY;
	switch (kind) {
	case ExecutionRegionNodeKind::SOURCE:
		node.boundary =
		    entry.IsScanSource() ? ExecutionRegionBoundaryKind::SCAN : ExecutionRegionBoundaryKind::OPERATOR_MISSING;
		break;
	case ExecutionRegionNodeKind::SINK:
		node.boundary = ExecutionRegionBoundaryKind::SINK;
		break;
	default:
		node.boundary = ExecutionRegionBoundaryKind::OPERATOR_MISSING;
		break;
	}
	node.blocker_reason = std::move(blocker_reason);
	return node;
}

struct ExecutionRegionDataflowState {
	ExecutionRegionVectorSourceKind vector_source = ExecutionRegionVectorSourceKind::REGION_INPUT;
	ExecutionRegionSelectionSourceKind selection_source = ExecutionRegionSelectionSourceKind::INPUT_SELECTION;
};

static void SetExecutionRegionInputDataflow(ExecutionRegionNode &node, const ExecutionRegionDataflowState &state) {
	node.vector_source = state.vector_source;
	node.selection_source = state.selection_source;
}

static void SetExecutionRegionBoundaryDataflow(ExecutionRegionDataflowState &state) {
	state.vector_source = ExecutionRegionVectorSourceKind::BOUNDARY;
	state.selection_source = ExecutionRegionSelectionSourceKind::BOUNDARY;
}

static ExecutionRegionNode BuildExecutionRegionOperatorNode(string label, const ExecutionRegionOperatorEntry &entry,
                                                            ExecutionRegionDataflowState &state,
                                                            ExecutionExpressionIRMode expression_mode,
                                                            ExecutionRegionIRMode mode,
                                                            ExecutionExpressionAnalysisCache *expression_cache) {
	if (entry.IsFilter()) {
		if (!entry.filter_expression) {
			throw InternalException("Execution region filter descriptor missing expression");
		}
		auto &filter_expression = *entry.filter_expression;
		ExecutionRegionNode node;
		node.label = std::move(label);
		node.operator_name = entry.operator_name;
		node.operator_kind = entry.operator_kind;
		node.operator_index = entry.operator_index;
		node.kind = ExecutionRegionNodeKind::FILTER;
		node.output_types = entry.output_types;
		node.estimated_cardinality = entry.estimated_cardinality;
		node.input_format = ExecutionRegionVectorFormatKind::UNIFIED_VECTOR;
		node.output_format = ExecutionRegionVectorFormatKind::SELECTION_VECTOR;
		SetExecutionRegionInputDataflow(node, state);
		node.filter = expression_cache ? expression_cache->Copy(filter_expression, 0, expression_mode)
		                               : TryLowerExecutionExpression(filter_expression, 0, expression_mode);
		if (!node.filter) {
			node.boundary = ExecutionRegionBoundaryKind::EXPRESSION_MISSING;
			node.blocker_reason = "core filter expression lowering unsupported;" +
			                      DescribeExecutionExpressionLoweringFailure(filter_expression);
			SetExecutionRegionBoundaryDataflow(state);
			return node;
		}
		state.vector_source = ExecutionRegionVectorSourceKind::OPERATOR_OUTPUT;
		state.selection_source = ExecutionRegionSelectionSourceKind::FILTER_SELECTION;
		return node;
	}
	if (entry.IsProjection()) {
		ExecutionRegionNode node;
		node.label = std::move(label);
		node.operator_name = entry.operator_name;
		node.operator_kind = entry.operator_kind;
		node.operator_index = entry.operator_index;
		node.kind = ExecutionRegionNodeKind::PROJECTION;
		node.output_types = entry.output_types;
		node.estimated_cardinality = entry.estimated_cardinality;
		node.input_format = ExecutionRegionVectorFormatKind::UNIFIED_VECTOR;
		node.output_format = ExecutionRegionVectorFormatKind::FLAT_VECTOR;
		SetExecutionRegionInputDataflow(node, state);
		for (idx_t expr_idx = 0; expr_idx < entry.projection_expressions.size(); expr_idx++) {
			auto &projection_expression = *entry.projection_expressions[expr_idx];
			auto fragment = expression_cache
			                    ? expression_cache->Copy(projection_expression, expr_idx, expression_mode)
			                    : TryLowerExecutionExpression(projection_expression, expr_idx, expression_mode);
			if (!fragment) {
				node.projections.clear();
				node.boundary = ExecutionRegionBoundaryKind::EXPRESSION_MISSING;
				node.blocker_reason =
				    "core projection expression lowering unsupported;expression_index=" + std::to_string(expr_idx) +
				    ";" + DescribeExecutionExpressionLoweringFailure(projection_expression);
				SetExecutionRegionBoundaryDataflow(state);
				return node;
			}
			node.projections.push_back(std::move(fragment));
		}
		state.vector_source = ExecutionRegionVectorSourceKind::OPERATOR_OUTPUT;
		state.selection_source = ExecutionRegionSelectionSourceKind::NONE;
		return node;
	}
	if (entry.HasOperatorContract()) {
		ExecutionRegionNode node;
		node.label = std::move(label);
		node.operator_name = entry.operator_name;
		node.operator_kind = entry.operator_kind;
		node.operator_index = entry.operator_index;
		node.compiled_contract = entry.operator_contract;
		node.kind = ExecutionRegionNodeKind::OPERATOR;
		node.output_types = entry.output_types;
		node.estimated_cardinality = entry.estimated_cardinality;
		node.input_format = ExecutionRegionVectorFormatKind::DATA_CHUNK;
		node.output_format = ExecutionRegionVectorFormatKind::DATA_CHUNK;
		SetExecutionRegionInputDataflow(node, state);
		node.operator_info = BuildExecutionRegionOperatorInfo(entry.operator_payload, mode);
		if (entry.HasNativeOperator()) {
			node.boundary = ExecutionRegionBoundaryKind::OPERATOR_NATIVE;
		} else {
			node.boundary = ExecutionRegionBoundaryKind::OPERATOR_CONTRACT_BOUNDARY;
		}
		state.vector_source = ExecutionRegionVectorSourceKind::OPERATOR_OUTPUT;
		state.selection_source = ExecutionRegionSelectionSourceKind::NONE;
		return node;
	}
	auto node = BuildExecutionRegionBoundaryNode(std::move(label), entry, ExecutionRegionNodeKind::OPERATOR,
	                                             "DuckDB physical operator outside generated execution region");
	SetExecutionRegionBoundaryDataflow(state);
	return node;
}

//! Whether the sink promises the aggregate its input in pipeline order. Only the ungrouped aggregate sink does
//! (PhysicalUngroupedAggregate::SinkOrderDependent); the grouped sinks take their input in any order. A primitive
//! double sum owns its rounding.
static bool ExecutionRegionAggregateRequiresInputOrder(const ExecutionRegionAggregateContract &contract,
                                                       const ExecutionRegionAggregateInput &aggregate) {
	if (contract.kind != ExecutionRegionAggregateOperatorKind::UNGROUPED || !aggregate.order_dependent) {
		return false;
	}
	return !aggregate.primitive_update_ready ||
	       aggregate.primitive_update_kind != AggregatePrimitiveUpdateKind::SUM_DOUBLE;
}

string ExecutionRegionAggregateNativeStateUpdateBlocker(const ExecutionRegionAggregateContract &contract,
                                                        const vector<ExecutionRegionAggregateInput> &aggregates,
                                                        const vector<ExecutionRegionGroupInput> &groups) {
	if (!contract.present) {
		return "aggregate-state-update-contract-missing";
	}
	const bool has_distinct_state = contract.distinct_aggregate_count != 0 || contract.distinct_table_count != 0 ||
	                                contract.distinct_child_count != 0 || contract.distinct_filter_count != 0;
	const bool has_regular_hash_distinct_state =
	    has_distinct_state && contract.kind == ExecutionRegionAggregateOperatorKind::HASH;
	if (has_distinct_state && !has_regular_hash_distinct_state) {
		return "aggregate-state-update-distinct-state";
	}
	if (contract.aggregate_order_count != 0) {
		return "aggregate-state-update-ordered-aggregate";
	}

	switch (contract.kind) {
	case ExecutionRegionAggregateOperatorKind::HASH:
	case ExecutionRegionAggregateOperatorKind::PERFECT_HASH:
		if (groups.size() != contract.group_count) {
			return "aggregate-state-update-group-binding-count";
		}
		if (!has_regular_hash_distinct_state &&
		    contract.native_grouped_state_contract.status != ExecutionRegionStateContractStatus::READY) {
			return contract.native_grouped_state_contract.blocker.empty()
			           ? "aggregate-state-update-grouped-state-contract"
			           : contract.native_grouped_state_contract.blocker;
		}
		for (auto &group : groups) {
			if (!group.supported_reference) {
				return group.reason.empty() ? "aggregate-state-update-group-reference" : group.reason;
			}
		}
		break;
	case ExecutionRegionAggregateOperatorKind::UNGROUPED:
		if (!groups.empty()) {
			return "ungrouped-aggregate-state-update-unexpected-groups";
		}
		break;
	default:
		return "aggregate-state-update-operator-kind";
	}

	for (auto &aggregate : aggregates) {
		if (!aggregate.reason.empty()) {
			return aggregate.reason;
		}
		if (aggregate.distinct && !has_regular_hash_distinct_state) {
			return "aggregate-state-update-distinct-aggregate";
		}
		if (aggregate.has_order_bys || ExecutionRegionAggregateRequiresInputOrder(contract, aggregate)) {
			return "aggregate-state-update-ordered-aggregate";
		}
		if (!aggregate.has_state_update) {
			return "aggregate-state-update-callback-missing";
		}
		if (!aggregate.payload_expressions_ready) {
			return aggregate.payload_expression_blocker.empty() ? "aggregate-state-update-payload-expression"
			                                                    : aggregate.payload_expression_blocker;
		}
		// A filtered aggregate's payload is its CASE expression, every other aggregate's its child columns
		if (!aggregate.has_filter && !aggregate.supported_payload_references) {
			return "aggregate-state-update-payload-reference";
		}
	}
	return string();
}

static bool ExecutionRegionSinkIsAggregateUpdate(const ExecutionRegionSinkInfo &sink) {
	return sink.Kind() == ExecutionRegionSinkKind::HASH_AGGREGATE_UPDATE ||
	       sink.Kind() == ExecutionRegionSinkKind::PERFECT_HASH_AGGREGATE_UPDATE ||
	       sink.Kind() == ExecutionRegionSinkKind::UNGROUPED_AGGREGATE_UPDATE;
}

bool ExecutionRegionAggregateUpdateGeneratesBody(const ExecutionRegionSinkInfo &sink) {
	if (!ExecutionRegionSinkIsAggregateUpdate(sink)) {
		return false;
	}
	auto &contract = sink.Aggregate().contract;
	if (contract.distinct_aggregate_count != 0 || contract.distinct_table_count != 0 ||
	    contract.distinct_child_count != 0 || contract.distinct_filter_count != 0) {
		return false;
	}
	if (contract.native_state_update_contract.status != ExecutionRegionStateContractStatus::READY) {
		return false;
	}
	if (!ExecutionRegionAggregateNativeStateUpdateBlocker(contract, sink.Aggregate().aggregates,
	                                                      sink.Aggregate().groups)
	         .empty()) {
		return false;
	}
	// without aggregates the update is the perfect hash lookup's group marking
	if (sink.Aggregate().aggregates.empty() && sink.Kind() != ExecutionRegionSinkKind::PERFECT_HASH_AGGREGATE_UPDATE) {
		return false;
	}
	for (auto &aggregate : sink.Aggregate().aggregates) {
		if (!aggregate.primitive_update_ready) {
			return false;
		}
	}
	return true;
}

bool ExecutionRegionAggregateLookupGeneratesBody(const ExecutionRegionSinkInfo &sink) {
	// the generated lookup addresses the states the generated update writes; a native update does its own lookup
	return sink.Kind() == ExecutionRegionSinkKind::PERFECT_HASH_AGGREGATE_UPDATE &&
	       ExecutionRegionAggregateUpdateGeneratesBody(sink);
}

idx_t ExecutionRegionAggregateFilterCount(const ExecutionRegionSinkInfo &sink) {
	idx_t result = 0;
	for (auto &aggregate : sink.Aggregate().aggregates) {
		result += aggregate.has_filter;
	}
	return result;
}

static ExecutionRegionSourceKind InferExecutionRegionSourceKind(const ExecutionRegionNode &node) {
	if (node.source) {
		return node.source->kind;
	}
	if (node.operator_kind == ExecutionRegionOperatorKind::TABLE_SCAN) {
		return ExecutionRegionSourceKind::DUCKDB_TABLE_SCAN;
	}
	if (node.boundary == ExecutionRegionBoundaryKind::SCAN ||
	    node.boundary == ExecutionRegionBoundaryKind::SOURCE_CONTRACT) {
		return ExecutionRegionSourceKind::TABLE_FUNCTION_SCAN;
	}
	if (node.kind == ExecutionRegionNodeKind::SOURCE) {
		return ExecutionRegionSourceKind::STATEFUL_OPERATOR;
	}
	return ExecutionRegionSourceKind::NONE;
}

static void AccumulateExecutionRegionExpressionTraits(const ExecutionExpressionTraits &expression_traits,
                                                      ExecutionRegionCandidateTraits &traits) {
	traits.predicate_expression_count += expression_traits.predicate_expression_count;
	traits.control_expression_count += expression_traits.control_expression_count;
	traits.expression_cost += expression_traits.expression_cost;
}

static void AccumulateExecutionRegionSourceTraits(const ExecutionRegionNode &node,
                                                  ExecutionRegionSourceExecutionKind execution,
                                                  ExecutionRegionCandidateTraits &traits) {
	traits.source_kind = InferExecutionRegionSourceKind(node);
	traits.source_execution = execution;
	if (!node.source) {
		return;
	}

	if (execution == ExecutionRegionSourceExecutionKind::SOURCE_CONTRACT) {
		auto source_cardinality = node.source->table_scan_contract.present
		                              ? node.source->table_scan_contract.estimated_source_cardinality
		                              : node.source->estimated_source_cardinality;
		if (source_cardinality == 0) {
			source_cardinality = node.estimated_cardinality;
		}
		traits.source_contract_input_cardinality = source_cardinality;
		traits.finalized_dynamic_filter_cardinality_estimate =
		    node.source->table_scan_contract.finalized_dynamic_filter_cardinality_estimate;
		const bool stateful_hash_join_output_unknown =
		    node.source->kind == ExecutionRegionSourceKind::STATEFUL_OPERATOR &&
		    node.source->hash_join_contract.present && !node.source->estimated_source_cardinality_exact;
		traits.source_contract_output_cardinality_unknown =
		    node.source->dynamic_filters || source_cardinality == 0 || stateful_hash_join_output_unknown;
	}
	traits.source_filter_count = node.source->filters.size();
	for (auto &filter : node.source->filters) {
		if (!filter.expression || !filter.expression->root) {
			continue;
		}
		traits.source_filter_expression_count++;
	}
}

static bool ExecutionRegionNodeIsMarkHashJoinProbe(const ExecutionRegionNode &node) {
	return node.kind == ExecutionRegionNodeKind::OPERATOR && node.operator_info &&
	       node.operator_info->Kind() == ExecutionRegionOperatorContractKind::HASH_JOIN_PROBE &&
	       node.operator_info->HashJoin().contract.present &&
	       node.operator_info->HashJoin().contract.native_probe_output_mode ==
	           ExecutionHashJoinProbeOutputMode::MARK_PROBE;
}

static bool ExecutionRegionNodeProducesMatchedHashJoinSelection(const ExecutionRegionNode &node) {
	return node.kind == ExecutionRegionNodeKind::OPERATOR && node.operator_info &&
	       node.operator_info->Kind() == ExecutionRegionOperatorContractKind::HASH_JOIN_PROBE &&
	       node.operator_info->HashJoin().contract.present &&
	       node.operator_info->HashJoin().contract.native_probe_output_mode ==
	           ExecutionHashJoinProbeOutputMode::MATCHED_PROBE_AND_BUILD;
}

static bool PreviousExecutionRegionNodeProducesMatchedHashJoinSelection(const ExecutionRegionIR &region_ir,
                                                                        idx_t node_idx) {
	if (node_idx == 0) {
		return false;
	}
	return ExecutionRegionNodeProducesMatchedHashJoinSelection(region_ir.nodes[node_idx - 1]);
}

static bool ExecutionRegionExpressionReadsColumn(const ExecutionExpressionIR &node, idx_t column_index) {
	if (node.kind == ExecutionExpressionIRKind::REFERENCE) {
		return node.ref_index == column_index;
	}
	if (node.kind == ExecutionExpressionIRKind::UNARY && node.unary_op == ExecutionExpressionUnaryOp::NOT &&
	    node.left) {
		return ExecutionRegionExpressionReadsColumn(*node.left, column_index);
	}
	return false;
}

static bool ExecutionRegionFilterReadsMarkProbeMarker(const ExecutionRegionNode &previous_node,
                                                      const ExecutionRegionNode &filter_node) {
	if (!ExecutionRegionNodeIsMarkHashJoinProbe(previous_node) || previous_node.output_types.empty() ||
	    !filter_node.filter || !filter_node.filter->root) {
		return false;
	}
	const auto marker_index = previous_node.output_types.size() - 1;
	if (previous_node.output_types[marker_index].id() != LogicalTypeId::BOOLEAN ||
	    filter_node.filter->return_type.id() != LogicalTypeId::BOOLEAN) {
		return false;
	}
	return ExecutionRegionExpressionReadsColumn(*filter_node.filter->root, marker_index);
}

static ExecutionRegionCandidateTraits BuildExecutionRegionCandidateTraits(const ExecutionRegionIR &region_ir,
                                                                          const ExecutionRegionStagePlan &stage_plan) {
	ExecutionRegionCandidateTraits traits;
	for (idx_t node_idx = 0; node_idx < region_ir.nodes.size(); node_idx++) {
		auto &node = region_ir.nodes[node_idx];
		switch (node.kind) {
		case ExecutionRegionNodeKind::SOURCE:
			AccumulateExecutionRegionSourceTraits(
			    node, node.source ? node.source->execution : ExecutionRegionSourceExecutionKind::NONE, traits);
			break;
		case ExecutionRegionNodeKind::SINK:
			traits.sink_present = true;
			traits.sink_kind = node.sink ? node.sink->Kind() : ExecutionRegionSinkKind::NONE;
			if (traits.sink_kind == ExecutionRegionSinkKind::HASH_AGGREGATE_UPDATE ||
			    traits.sink_kind == ExecutionRegionSinkKind::PERFECT_HASH_AGGREGATE_UPDATE) {
				traits.grouped_aggregate_estimated_cardinality = node.estimated_cardinality;
				traits.grouped_aggregate_key_count = node.sink->Aggregate().groups.size();
			}
			if (node.sink) {
				if (ExecutionRegionAggregateUpdateGeneratesBody(*node.sink)) {
					traits.generated_aggregate_update_count++;
					traits.generated_aggregate_filter_count += ExecutionRegionAggregateFilterCount(*node.sink);
					traits.filter_count += ExecutionRegionAggregateFilterCount(*node.sink);
				}
				if (ExecutionRegionAggregateLookupGeneratesBody(*node.sink)) {
					traits.generated_aggregate_lookup_count++;
				}
			}
			break;
		case ExecutionRegionNodeKind::FILTER:
			traits.filter_count++;
			if (node_idx > 0) {
				auto &previous_node = region_ir.nodes[node_idx - 1];
				if (ExecutionRegionFilterReadsMarkProbeMarker(previous_node, node)) {
					traits.mark_probe_filter_count++;
				} else if (ExecutionRegionNodeProducesMatchedHashJoinSelection(previous_node)) {
					traits.selected_hash_join_filter_materialization_count++;
				}
			}
			if (node.filter && node.filter->root) {
				AccumulateExecutionRegionExpressionTraits(node.filter->traits, traits);
			}
			break;
		case ExecutionRegionNodeKind::PROJECTION:
			traits.projection_count++;
			if (PreviousExecutionRegionNodeProducesMatchedHashJoinSelection(region_ir, node_idx)) {
				traits.selected_hash_join_view_materialization_count++;
			}
			if (node.projections.empty()) {
				break;
			}
			for (auto &projection : node.projections) {
				if (!projection || !projection->root) {
					continue;
				}
				AccumulateExecutionRegionExpressionTraits(projection->traits, traits);
				if (projection->traits.root_is_reference) {
					traits.reference_projection_count++;
				}
				if (projection->traits.has_arithmetic_binary) {
					traits.arithmetic_projection_count++;
				}
				if (projection->traits.expression_cost >= HIGH_COST_GENERATED_PROJECTION_EXPRESSION_COST) {
					traits.high_cost_projection_count++;
				}
			}
			break;
		case ExecutionRegionNodeKind::OPERATOR:
			traits.operator_count++;
			if (PreviousExecutionRegionNodeProducesMatchedHashJoinSelection(region_ir, node_idx)) {
				traits.selected_hash_join_view_materialization_count++;
			}
			if (node.operator_info &&
			    node.operator_info->Kind() == ExecutionRegionOperatorContractKind::HASH_JOIN_PROBE &&
			    node.operator_info->HashJoin().contract.present) {
				traits.hash_join_operator_count++;
				if (node.operator_info->HashJoin().contract.native_probe_output_mode ==
				    ExecutionHashJoinProbeOutputMode::LEFT_PROBE_AND_BUILD) {
					traits.materialized_hash_join_output_count++;
				}
			}
			break;
		default:
			traits.operator_count++;
			break;
		}
	}
	return traits;
}

static bool ExecutionRegionNodeCannotExpandInput(const ExecutionRegionNode &node) {
	if (node.kind == ExecutionRegionNodeKind::FILTER || node.kind == ExecutionRegionNodeKind::PROJECTION ||
	    node.kind == ExecutionRegionNodeKind::SINK) {
		return true;
	}
	if (node.kind != ExecutionRegionNodeKind::OPERATOR || !node.operator_info ||
	    node.operator_info->Kind() != ExecutionRegionOperatorContractKind::HASH_JOIN_PROBE ||
	    !node.operator_info->HashJoin().contract.present) {
		return false;
	}
	auto &join = node.operator_info->HashJoin().contract;
	return join.perfect_hash_probe_shape_ready || join.join_type == ExecutionRegionJoinType::SEMI ||
	       join.join_type == ExecutionRegionJoinType::ANTI || join.join_type == ExecutionRegionJoinType::MARK;
}

//! The most rows any node hands on: a sink's estimate is what it produces after the pipeline (a hash join build's is
//! the join's output), never rows that flow through the pipeline
static idx_t EstimateExecutionRegionPipelineRows(const ExecutionRegionIR &region_ir) {
	idx_t result = 0;
	for (auto &node : region_ir.nodes) {
		if (node.kind != ExecutionRegionNodeKind::SINK) {
			result = MaxValue(result, node.estimated_cardinality);
		}
	}
	return result;
}

static idx_t EstimateExecutionRegionCandidateCardinality(const ExecutionRegionIR &region_ir) {
	if (!region_ir.nodes.empty()) {
		auto &source = region_ir.nodes[0];
		const bool has_finalized_dynamic_filter_estimate =
		    source.kind == ExecutionRegionNodeKind::SOURCE && source.source &&
		    source.source->table_scan_contract.present &&
		    source.source->table_scan_contract.finalized_dynamic_filter_cardinality_estimate;
		if (has_finalized_dynamic_filter_estimate && source.estimated_cardinality == 0) {
			return 0;
		}
		if (has_finalized_dynamic_filter_estimate &&
		    source.estimated_cardinality < source.source->table_scan_contract.estimated_source_cardinality) {
			bool source_estimate_caps_candidate = true;
			for (idx_t node_idx = 1; node_idx < region_ir.nodes.size(); node_idx++) {
				auto &node = region_ir.nodes[node_idx];
				if (!ExecutionRegionNodeCannotExpandInput(node)) {
					source_estimate_caps_candidate = false;
					break;
				}
			}
			if (source_estimate_caps_candidate) {
				return source.estimated_cardinality;
			}
		}
		if (source.kind == ExecutionRegionNodeKind::SOURCE && source.estimated_cardinality_exact) {
			// Candidate admission is paid per source batch. Downstream physical estimates can be stale for state scans
			// after finalization, so exact source cardinality must cap the runner cost model.
			if (source.estimated_cardinality == 0) {
				return 0;
			}
			bool row_preserving_or_reducing = true;
			for (idx_t node_idx = 1; node_idx < region_ir.nodes.size(); node_idx++) {
				auto &node = region_ir.nodes[node_idx];
				if (node.kind != ExecutionRegionNodeKind::FILTER && node.kind != ExecutionRegionNodeKind::PROJECTION &&
				    node.kind != ExecutionRegionNodeKind::SINK) {
					row_preserving_or_reducing = false;
					break;
				}
			}
			if (row_preserving_or_reducing) {
				return source.estimated_cardinality;
			}
			return MinValue(source.estimated_cardinality, EstimateExecutionRegionPipelineRows(region_ir));
		}
	}
	return EstimateExecutionRegionPipelineRows(region_ir);
}

static string AppendExecutionRegionCandidateDiagnostic(string reason, const string &diagnostic) {
	if (diagnostic.empty()) {
		return reason;
	}
	return std::move(reason) + ";" + diagnostic;
}

static unique_ptr<ExecutionRegionCandidate> BuildExecutionRegionCandidate(const ExecutionRegionIR &region_ir,
                                                                          ExecutionRegionIRMode mode, string &blocker) {
	auto result = make_uniq<ExecutionRegionCandidate>();
	auto &candidate = *result;
	candidate.estimated_cardinality = EstimateExecutionRegionCandidateCardinality(region_ir);
	candidate.shape = DescribeExecutionRegionCandidateShape(region_ir);
	candidate.stage_plan = BuildExecutionRegionStagePlan(region_ir, candidate.shape, mode);
	if (!candidate.stage_plan.HasExecutableWork()) {
		blocker = AppendExecutionRegionCandidateDiagnostic(
		    "candidate-builder-blocked:no-executable-work;region=full-pipeline", candidate.stage_plan.ir);
		return nullptr;
	}
	candidate.traits = BuildExecutionRegionCandidateTraits(region_ir, candidate.stage_plan);
	candidate.signature = BuildExecutionRegionSignature(region_ir);
	return result;
}

static void BuildExecutionRegionCandidate(ExecutionRegionIR &region_ir, ExecutionRegionIRMode mode) {
	if (region_ir.nodes.empty()) {
		return;
	}
	if (region_ir.nodes[0].kind != ExecutionRegionNodeKind::SOURCE) {
		region_ir.candidate_blocker = "candidate-builder-blocked:region-does-not-start-at-source;region=full-pipeline";
		return;
	}
	if (region_ir.nodes.back().kind != ExecutionRegionNodeKind::SINK) {
		region_ir.candidate_blocker = "candidate-builder-blocked:region-does-not-end-at-sink;region=full-pipeline";
		return;
	}
	region_ir.candidate = BuildExecutionRegionCandidate(region_ir, mode, region_ir.candidate_blocker);
}

static ExecutionExpressionIRMode ExecutionExpressionModeFromRegionMode(ExecutionRegionIRMode mode) {
	return mode == ExecutionRegionIRMode::TRACE ? ExecutionExpressionIRMode::TRACE : ExecutionExpressionIRMode::COMPACT;
}

static unique_ptr<ExecutionRegionIR> TryBuildExecutionRegion(const ExecutionRegionGraph &descriptor,
                                                             ExecutionRegionIRMode mode,
                                                             ExecutionExpressionAnalysisCache *expression_cache) {
	auto expression_mode = ExecutionExpressionModeFromRegionMode(mode);
	auto result = make_uniq<ExecutionRegionIR>();
	if (descriptor.HasSource()) {
		auto &source = descriptor.source;
		auto source_node = BuildExecutionRegionBoundaryNode("source", source, ExecutionRegionNodeKind::SOURCE,
		                                                    BuildExecutionRegionSourceBoundaryReason(source));
		source_node.compiled_contract = source.source_contract;
		if (source.HasSourceContract()) {
			source_node.source =
			    BuildExecutionRegionSourceInfo(source.source_payload, expression_mode, mode, expression_cache);
			if (source.UsesSourceContract()) {
				source_node.boundary = ExecutionRegionBoundaryKind::SOURCE_CONTRACT;
			}
		} else if (source.IsScanSource()) {
			source_node.source = BuildExecutionRegionGenericScanSourceInfo(source, source_node.blocker_reason, mode);
		} else {
			source_node.source = BuildExecutionRegionStatefulSourceInfo(source, source_node.blocker_reason, mode);
		}
		result->nodes.push_back(std::move(source_node));
	}
	ExecutionRegionDataflowState state;
	for (idx_t op_idx = 0; op_idx < descriptor.operators.size(); op_idx++) {
		result->nodes.push_back(BuildExecutionRegionOperatorNode("op" + std::to_string(op_idx),
		                                                         descriptor.operators[op_idx], state, expression_mode,
		                                                         mode, expression_cache));
	}
	if (descriptor.HasSink()) {
		auto &sink = descriptor.sink;
		auto sink_reason = BuildExecutionRegionSinkBoundaryReason(sink);
		auto sink_node =
		    BuildExecutionRegionBoundaryNode("sink", sink, ExecutionRegionNodeKind::SINK, std::move(sink_reason));
		sink_node.compiled_contract = sink.sink_contract;
		sink_node.sink = BuildExecutionRegionSinkInfo(sink, sink.sink_payload, sink.HasSinkContract(), mode);
		if (sink_node.sink) {
			sink_node.blocker_reason = sink_node.sink->reason;
			if (sink.HasNativeSink()) {
				sink_node.boundary = ExecutionRegionBoundaryKind::SINK_NATIVE;
			}
		}
		result->nodes.push_back(std::move(sink_node));
	}
	if (result->nodes.empty()) {
		return nullptr;
	}
	result->pipeline_shape = DescribeExecutionRegionPipelineShape(*result);
	BuildExecutionRegionCandidate(*result, mode);
	FinalizeExecutionRegionIR(*result, mode);
	return result;
}

unique_ptr<ExecutionRegionIR> TryLowerExecutionRegion(const ExecutionRegionGraph &descriptor,
                                                      ExecutionRegionIRMode mode,
                                                      ExecutionExpressionAnalysisCache *expression_cache) {
	return TryBuildExecutionRegion(descriptor, mode, expression_cache);
}

} // namespace duckdb
