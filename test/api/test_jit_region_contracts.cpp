#include "test_jit_helpers.hpp"
#include "sljit_full_pipeline_primitive_contract.hpp"
#include "sljit_full_pipeline_recipe_sequence_builder.hpp"
#include "sljit_hash_join_probe_execution_contract.hpp"
#include "sljit_pre_join_projection_descriptor.hpp"
#include "sljit_join_projection_aggregate_state.hpp"
#include "sljit_join_projection_aggregate_input_binding.hpp"
#include "sljit_native_codegen.hpp"
#include "sljit_projection_perfect_hash_aggregate_descriptor.hpp"
#include "sljit_region_kernel.hpp"
#include "sljit_region_plan_internal.hpp"
#include "sljit_typed_expression_plan.hpp"
#include "duckdb/execution/execution_region_telemetry.hpp"
#include "duckdb/execution/execution_contract.hpp"
#include "duckdb/execution/operator/aggregate/physical_hash_aggregate.hpp"
#include "duckdb/execution/operator/join/physical_delim_join.hpp"
#include "duckdb/execution/operator/join/physical_hash_join.hpp"
#include "duckdb/execution/operator/scan/physical_dummy_scan.hpp"
#include "duckdb/execution/join_hashtable.hpp"
#include "duckdb/common/radix_partitioning.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"

using namespace duckdb;

namespace {
class JitSinkKindTestOperator : public PhysicalOperator {
public:
	JitSinkKindTestOperator(PhysicalPlan &plan, ExecutionRegionSinkKind kind_p)
	    : PhysicalOperator(plan, PhysicalOperatorType::NESTED_LOOP_JOIN, {LogicalType::BIGINT}, 1), kind(kind_p) {
	}

	ExecutionContract GetExecutionContract(ExecutionRegionOperatorSlot, bool) const override {
		ExecutionContract result;
		result.sink.SetKind(kind);
		return result;
	}

private:
	ExecutionRegionSinkKind kind;
};

class JitProofTestRuntime : public ExecutionRegionRuntime {
public:
	idx_t MaxChunks() const override {
		return 1;
	}
	idx_t MaxThreads() const override {
		return 1;
	}
	Allocator &GetAllocator() override {
		return Allocator::DefaultAllocator();
	}
	ExecutionRegionLocalState &LocalState() override {
		if (local_state) {
			return *local_state;
		}
		throw InternalException("unused proof-test local state");
	}
	SourceResultType FetchSourceContract(DataChunk *&) override {
		throw InternalException("unused proof-test source");
	}
	SourceResultType FetchPrimitiveAggregateStateSourceContract(ExecutionAggregateStateScanBatch *&) override {
		throw InternalException("unused proof-test aggregate source");
	}
	ExecutionOperatorRuntime &ExecutionOperators() override {
		throw InternalException("unused proof-test operators");
	}
	bool MeasureNativeLegs() const override {
		return false;
	}
	bool TraceRuntime() const override {
		return true;
	}
	void RecordGeneratedStageRuntime(ExecutionRegionStageId, int64_t, idx_t) override {
		timings++;
	}
	void RecordJitRuntimeProof(ExecutionRegionJitRuntimeProof proof, idx_t count) override {
		if (count > 0) {
			proofs |= ExecutionRegionJitRuntimeProofBit(proof);
		}
	}
	bool Has(ExecutionRegionJitRuntimeProof proof) const {
		return ExecutionRegionJitRuntimeProofRequired(proofs, proof);
	}

	idx_t timings = 0;
	ExecutionRegionJitRuntimeProofMask proofs = 0;
	optional_ptr<ExecutionRegionLocalState> local_state;
};
} // namespace

TEST_CASE("Hash join repartition respects workspace and radix limits", "[api][jit]") {
	JitTestDatabase test;
	PhysicalPlan plan(Allocator::Get(test.context));
	PhysicalDummyScan left(plan, {LogicalType::BIGINT}, 1);
	PhysicalDummyScan right(plan, {LogicalType::BIGINT}, 1);
	LogicalComparisonJoin logical(JoinType::INNER);
	logical.types = {LogicalType::BIGINT, LogicalType::BIGINT};
	vector<JoinCondition> conditions;
	conditions.emplace_back(make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 0),
	                        make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 0), ExpressionType::COMPARE_EQUAL);
	PhysicalHashJoin join(plan, logical, left, right, std::move(conditions), JoinType::INNER, 1);
	constexpr idx_t MB = 1024 * 1024;
	for (idx_t initial_bits : {idx_t(0), idx_t(4), RadixPartitioning::MAX_RADIX_BITS}) {
		auto table = join.InitializeHashTable(test.context, initial_bits);
		table->FinishInitWithLayout(
		    JoinHashTable::BuildRowLayout(join.condition_types, join.payload_columns.col_types, JoinType::INNER, {}));
		REQUIRE_FALSE(table->SetRepartitionRadixBits(0, 1024 * MB, 1000000, MB));
		REQUIRE(table->GetRadixBits() == initial_bits);
		// Even a single two-way split must fit before the layout is changed.
		REQUIRE_FALSE(table->SetRepartitionRadixBits(MB, 1024 * MB, 1000000, MB));
		REQUIRE(table->GetRadixBits() == initial_bits);
		const auto changed = table->SetRepartitionRadixBits(16 * MB, 1024 * MB, 1000000, 2 * MB);
		if (initial_bits == RadixPartitioning::MAX_RADIX_BITS) {
			REQUIRE_FALSE(changed);
			REQUIRE(table->GetRadixBits() == initial_bits);
		} else {
			REQUIRE(changed);
			const auto fanout = RadixPartitioning::NumberOfPartitions(table->GetRadixBits() - initial_bits);
			REQUIRE(fanout == 8);
			REQUIRE(fanout * 2 * MB <= 16 * MB);
		}
	}
}

TEST_CASE("Delimiter contracts preserve blocked non-hash build sinks", "[api][jit]") {
	JitTestDatabase test;
	PhysicalPlan plan(Allocator::Get(test.context));
	vector<unique_ptr<Expression>> groups;
	groups.push_back(make_uniq<BoundReferenceExpression>(LogicalType::BIGINT, 0));
	PhysicalHashAggregate distinct(plan, test.context, {LogicalType::BIGINT}, {}, std::move(groups), 1);
	for (auto kind : {ExecutionRegionSinkKind::NONE, ExecutionRegionSinkKind::NESTED_LOOP_JOIN_BUILD,
	                  ExecutionRegionSinkKind::SORT}) {
		JitSinkKindTestOperator child(plan, kind);
		PhysicalDelimJoin delim(plan, PhysicalOperatorType::RIGHT_DELIM_JOIN, {LogicalType::BIGINT}, child, distinct,
		                        {}, 1, optional_idx(1));
		for (bool diagnostics : {false, true}) {
			auto contract = delim.GetExecutionContract(ExecutionRegionOperatorSlot::SINK, diagnostics);
			REQUIRE(contract.sink.Kind() == ExecutionRegionSinkKind::DELIM_JOIN_SINK);
			REQUIRE(contract.sink.Native().status == ExecutionRegionStateContractStatus::BLOCKED);
			REQUIRE(StringUtil::Contains(contract.sink.Native().blocker, "right-build-contract-kind-mismatch"));
			REQUIRE_FALSE(contract.sink.DelimJoin().build.contract.present);
			REQUIRE(contract.sink.DelimJoin().distinct.contract.present);
		}
	}
}

TEST_CASE("JIT timers and delegation cannot manufacture execution proof", "[api][jit]") {
	JitProofTestRuntime runtime;
	auto start = SljitRegionStageStart(runtime);
	RecordSljitRegionStageRuntimePath(runtime, 0, SljitNativeRegionOpKind::AGGREGATE_UPDATE, "native_sink_update",
	                                  start);
	RecordSljitRegionRuntimeDelegation(runtime, SljitNativeRegionOpKind::AGGREGATE_UPDATE, "native_sink_update", 10);
	REQUIRE(runtime.timings == 1);
	REQUIRE(runtime.Has(ExecutionRegionJitRuntimeProof::DELEGATED_RUNTIME_WORK));
	REQUIRE_FALSE(runtime.Has(ExecutionRegionJitRuntimeProof::ACCELERATED_STAGE_WORK));
	REQUIRE_FALSE(runtime.Has(ExecutionRegionJitRuntimeProof::BACKEND_OWNED_WORK));
	REQUIRE_FALSE(runtime.Has(ExecutionRegionJitRuntimeProof::GENERATED_STAGE_WORK));
	RecordSljitRegionMaterializationElision(runtime, SljitNativeRegionOpKind::HASH_JOIN_PROBE, "selected_view", 10);
	REQUIRE(runtime.Has(ExecutionRegionJitRuntimeProof::ACCELERATED_STAGE_WORK));
	REQUIRE(runtime.Has(ExecutionRegionJitRuntimeProof::BACKEND_OWNED_WORK));
	REQUIRE(runtime.Has(ExecutionRegionJitRuntimeProof::MATERIALIZATION_ELISION));
	REQUIRE_FALSE(runtime.Has(ExecutionRegionJitRuntimeProof::GENERATED_STAGE_WORK));
	RecordSljitRegionGeneratedWork(runtime, SljitNativeRegionOpKind::HASH_JOIN_PROBE, 0);
	REQUIRE_FALSE(runtime.Has(ExecutionRegionJitRuntimeProof::GENERATED_STAGE_WORK));
}

//! A typed tree casting column source_index from BIGINT to INTEGER, whose error identity (alias) errors binds
static SljitNativeRegionExpressionPlan MakeBoundBigintToIntegerCast(idx_t source_index, const string &alias,
                                                                    vector<SljitCastErrorIdentity> &errors) {
	auto column = make_uniq<ExecutionExpressionIR>();
	column->kind = ExecutionExpressionIRKind::REFERENCE;
	column->return_type = LogicalType::BIGINT;
	column->physical_type = PhysicalType::INT64;
	column->validity = ExecutionExpressionValidityKind::SOURCE;
	column->source = ExecutionExpressionSourceKind::VECTOR;
	column->exception_behavior = ExecutionExpressionExceptionKind::NONE;
	column->ref_index = source_index;
	ExecutionExpressionIR cast;
	cast.kind = ExecutionExpressionIRKind::CAST;
	cast.return_type = LogicalType::INTEGER;
	cast.physical_type = PhysicalType::INT32;
	cast.validity = ExecutionExpressionValidityKind::CHILD;
	cast.source = ExecutionExpressionSourceKind::DERIVED;
	cast.exception_behavior = ExecutionExpressionExceptionKind::CAST;
	cast.cast_error_binding = errors.size();
	cast.left = std::move(column);
	errors.push_back({QueryLocation(), alias, LogicalType::BIGINT, LogicalType::INTEGER});
	SljitNativeRegionExpressionPlan plan;
	REQUIRE(TryBuildSljitNativeTypedExpressionTreePlan(cast, plan));
	return plan;
}

//! source_index::DOUBLE / right_source_index::DOUBLE over BIGINT columns
static SljitNativeRegionExpressionPlan MakeBigintRatio(idx_t source_index, idx_t right_source_index) {
	auto as_double = [](idx_t ref_index) {
		auto column = make_uniq<ExecutionExpressionIR>();
		column->kind = ExecutionExpressionIRKind::REFERENCE;
		column->return_type = LogicalType::BIGINT;
		column->physical_type = PhysicalType::INT64;
		column->validity = ExecutionExpressionValidityKind::SOURCE;
		column->source = ExecutionExpressionSourceKind::VECTOR;
		column->exception_behavior = ExecutionExpressionExceptionKind::NONE;
		column->ref_index = ref_index;
		auto cast = make_uniq<ExecutionExpressionIR>();
		cast->kind = ExecutionExpressionIRKind::CAST;
		cast->return_type = LogicalType::DOUBLE;
		cast->physical_type = PhysicalType::DOUBLE;
		cast->validity = ExecutionExpressionValidityKind::CHILD;
		cast->source = ExecutionExpressionSourceKind::DERIVED;
		cast->exception_behavior = ExecutionExpressionExceptionKind::NONE;
		cast->left = std::move(column);
		return cast;
	};
	ExecutionExpressionIR ratio;
	ratio.kind = ExecutionExpressionIRKind::BINARY;
	ratio.binary_op = ExecutionExpressionBinaryOp::DIVIDE;
	ratio.return_type = LogicalType::DOUBLE;
	ratio.physical_type = PhysicalType::DOUBLE;
	ratio.validity = ExecutionExpressionValidityKind::CHILD;
	ratio.source = ExecutionExpressionSourceKind::DERIVED;
	ratio.exception_behavior = ExecutionExpressionExceptionKind::NONE;
	ratio.arithmetic_overflow_check = false;
	ratio.left = as_double(source_index);
	ratio.right = as_double(right_source_index);
	SljitNativeRegionExpressionPlan plan;
	REQUIRE(TryBuildSljitNativeTypedExpressionTreePlan(ratio, plan));
	return plan;
}

TEST_CASE("JIT join aggregate inputs own their schema and bound access", "[api][jit]") {
	SljitExecutableRegionOp projection;
	projection.SetKind(SljitNativeRegionOpKind::PROJECTION);
	projection.output_types = {LogicalType::BIGINT, LogicalType::VARCHAR, LogicalType::INTEGER, LogicalType::BIGINT,
	                           LogicalType::DOUBLE};
	projection.Projections().resize(5);
	for (idx_t idx = 0; idx < 5; idx++) {
		auto &plan = projection.Projections()[idx].plan;
		plan.kind = SljitNativeRegionExpressionKind::REFERENCE;
		plan.return_type = projection.output_types[idx];
		plan.source_index = idx == 1 ? 1 : 0;
	}
	vector<SljitCastErrorIdentity> errors;
	auto &cast = projection.Projections()[2].plan;
	cast = MakeBoundBigintToIntegerCast(0, "join_payload", errors);
	projection.Projections()[3].plan.source_index = 2;
	projection.Projections()[4].plan = MakeBigintRatio(0, 2);

	ExecutionHashJoinProbeBinding binding;
	binding.layout_kind = ExecutionHashJoinProbeLayoutKind::REGULAR_HASH_TABLE;
	binding.lhs_output_column_indices = {1, 0};
	binding.rhs_output_column_count = 1;
	binding.output_types = {LogicalType::BIGINT, LogicalType::VARCHAR, LogicalType::BIGINT};
	const vector<LogicalType> input_types {LogicalType::VARCHAR, LogicalType::BIGINT};
	vector<SljitExecutableRegionExpression> prepared;
	idx_t owned_code_size = 0;
	REQUIRE(SljitTryPrepareJoinAggregateInputs(binding.lhs_output_column_indices, binding.output_types, input_types,
	                                           projection, nullptr, nullptr, prepared, owned_code_size));
	SljitJoinProjectionAggregateDescriptor descriptor;
	descriptor.BorrowProjection(projection);
	for (idx_t idx = 0; idx < 5; idx++) {
		SljitJoinProjectionAggregateInputSource source;
		source.projection_idx = idx;
		source.type = projection.output_types[idx];
		descriptor.input_sources.push_back(std::move(source));
	}
	REQUIRE(SljitTryBindJoinProjectionAggregateInputs(binding, input_types, descriptor, prepared));
	REQUIRE(descriptor.InputTypes() == projection.output_types);
	REQUIRE(descriptor.input_sources[0].kind == SljitJoinProjectionAggregateInputKind::HASH_JOIN_LHS_INPUT);
	REQUIRE(descriptor.input_sources[0].input_idx == 1);
	REQUIRE(descriptor.input_sources[1].input_idx == 0);
	REQUIRE(descriptor.input_sources[2].kind == SljitJoinProjectionAggregateInputKind::HASH_JOIN_LHS_EXPRESSION);
	REQUIRE(descriptor.input_sources[3].kind == SljitJoinProjectionAggregateInputKind::HASH_JOIN_RHS_INPUT);
	REQUIRE(descriptor.input_sources[3].input_idx == 0);
	REQUIRE(descriptor.input_sources[4].kind == SljitJoinProjectionAggregateInputKind::HASH_JOIN_MIXED_EXPRESSION);
	REQUIRE(descriptor.input_sources[4].expression_sources.size() == 2);
	REQUIRE(descriptor.input_sources[4].expression_sources[0].input_idx == 1);
	REQUIRE(descriptor.input_sources[4].expression_sources[1].IsBuildInput());
	REQUIRE(descriptor.input_sources[4].expression->plan.expression_tree_source_indices == vector<idx_t> {0, 1});
	// the prepared expression owns its cast, whose error identity stays this execution's
	cast.expression_tree.reset();
	SljitColumnCast preserved_cast;
	REQUIRE(SljitTryReadColumnCast(descriptor.input_sources[2].expression->plan, preserved_cast));
	REQUIRE(preserved_cast.source_index == 1);
	REQUIRE(preserved_cast.chain.steps[0].source_alias.empty());
	REQUIRE(preserved_cast.chain.steps[0].error_binding == 0);
	REQUIRE(errors[0].source_alias == "join_payload");
	REQUIRE_THROWS(preserved_cast.chain.ThrowCastError(3000000000, errors));
	descriptor.EnsureInput(Allocator::DefaultAllocator());
	REQUIRE(descriptor.input.chunk.GetTypes() == projection.output_types);

	SljitJoinProjectionAggregateDescriptor sparse;
	SljitJoinProjectionAggregateInputSource source;
	source.kind = SljitJoinProjectionAggregateInputKind::HASH_JOIN_LHS_INPUT;
	source.input_idx = 1;
	source.type = LogicalType::BIGINT;
	REQUIRE(SljitTryAssignJoinProjectionAggregateInputAt(sparse, projection, 3, std::move(source)));
	REQUIRE(sparse.input_sources[0].kind == SljitJoinProjectionAggregateInputKind::UNUSED);
	REQUIRE(sparse.InputTypes() ==
	        vector<LogicalType> {LogicalType::BIGINT, LogicalType::VARCHAR, LogicalType::INTEGER, LogicalType::BIGINT});
	SljitJoinProjectionAggregateInputSource conflict;
	conflict.kind = SljitJoinProjectionAggregateInputKind::HASH_JOIN_LHS_INPUT;
	conflict.input_idx = 1;
	conflict.type = LogicalType::VARCHAR;
	REQUIRE_FALSE(SljitTryAssignJoinProjectionAggregateInputAt(sparse, projection, 3, std::move(conflict)));
	REQUIRE_FALSE(SljitTryBindJoinProjectionAggregateInputs(binding, {LogicalType::VARCHAR, LogicalType::INTEGER},
	                                                        sparse, prepared));
	REQUIRE(sparse.input_sources.empty());
	REQUIRE_FALSE(sparse.Ready());
	SljitJoinProjectionAggregateDescriptor count_star;
	REQUIRE(SljitTryBindJoinProjectionAggregateInputs(binding, input_types, count_star, prepared));
	count_star.EnsureInput(Allocator::DefaultAllocator());
	REQUIRE(count_star.input.ColumnCount() == 0);
	SljitJoinProjectionAggregateDescriptor unsupported_mixed;
	unsupported_mixed.BorrowProjection(projection);
	SljitJoinProjectionAggregateInputSource mixed_source;
	mixed_source.projection_idx = 4;
	mixed_source.type = LogicalType::DOUBLE;
	unsupported_mixed.input_sources.push_back(std::move(mixed_source));
	binding.layout_kind = ExecutionHashJoinProbeLayoutKind::PERFECT_HASH_TABLE;
	REQUIRE_FALSE(SljitTryBindJoinProjectionAggregateInputs(binding, input_types, unsupported_mixed, prepared));
	REQUIRE(unsupported_mixed.Blocker() == "input_layout_mixed_storage");
	REQUIRE(unsupported_mixed.input_sources.empty());
}

TEST_CASE("JIT join aggregate layout preserves reordered producer casts and aliases", "[api][jit]") {
	const vector<LogicalType> input_types {LogicalType::BIGINT, LogicalType::VARCHAR};
	SljitExecutableRegionOp producer;
	producer.SetKind(SljitNativeRegionOpKind::PROJECTION);
	producer.input_types = input_types;
	producer.output_types = {LogicalType::VARCHAR, LogicalType::INTEGER, LogicalType::BIGINT};
	producer.Projections().resize(3);
	for (idx_t idx = 0; idx < 3; idx++) {
		auto &plan = producer.Projections()[idx].plan;
		plan.kind = SljitNativeRegionExpressionKind::REFERENCE;
		plan.return_type = producer.output_types[idx];
		plan.source_index = idx == 0 ? 1 : 0;
	}
	SljitRegionInstanceBindings instance_bindings;
	producer.Projections()[1].plan = MakeBoundBigintToIntegerCast(0, "producer_key", instance_bindings.cast_errors);
	SljitBatchLayout layout(0, input_types,
	                        {{1, LogicalType::VARCHAR, LogicalType::VARCHAR},
	                         {0, LogicalType::BIGINT, LogicalType::INTEGER},
	                         {0, LogicalType::BIGINT, LogicalType::BIGINT}});
	ExecutionHashJoinProbeBinding binding;
	binding.lhs_output_column_indices = {2, 1, 0};
	binding.rhs_output_column_count = 1;
	binding.output_types = {LogicalType::BIGINT, LogicalType::INTEGER, LogicalType::VARCHAR, LogicalType::BIGINT};
	SljitExecutableRegionOp projection;
	projection.SetKind(SljitNativeRegionOpKind::PROJECTION);
	projection.output_types = binding.output_types;
	projection.Projections().resize(4);
	SljitJoinProjectionAggregateDescriptor descriptor;
	descriptor.producer_layout = &layout;
	descriptor.BorrowProjection(projection);
	for (idx_t idx = 0; idx < 4; idx++) {
		auto &plan = projection.Projections()[idx].plan;
		plan.kind = SljitNativeRegionExpressionKind::REFERENCE;
		plan.source_index = idx;
		plan.return_type = binding.output_types[idx];
		SljitJoinProjectionAggregateInputSource source;
		source.projection_idx = idx;
		source.type = plan.return_type;
		descriptor.input_sources.push_back(std::move(source));
	}
	vector<SljitExecutableRegionExpression> prepared;
	idx_t owned_code_size = 0;
	REQUIRE(SljitTryPrepareJoinAggregateInputs(binding.lhs_output_column_indices, binding.output_types, input_types,
	                                           projection, &layout, &producer, prepared, owned_code_size));
	REQUIRE(owned_code_size > 0);
	REQUIRE(SljitTryBindJoinProjectionAggregateInputs(binding, input_types, descriptor, prepared));
	REQUIRE(descriptor.input_sources[1].expression->vector.Function() == prepared[1].vector.Function());
	SljitJoinProjectionAggregateDescriptor second;
	SljitJoinProjectionAggregateInputSource second_cast;
	second_cast.projection_idx = 1;
	second_cast.type = LogicalType::INTEGER;
	second.input_sources.push_back(std::move(second_cast));
	REQUIRE(SljitTryBindJoinProjectionAggregateInputs(binding, input_types, second, prepared));
	REQUIRE(second.input_sources[0].expression->vector.Function() == prepared[1].vector.Function());
	REQUIRE(second.input_sources[0].adapter.get() != descriptor.input_sources[1].adapter.get());
	REQUIRE(descriptor.input_sources[0].kind == SljitJoinProjectionAggregateInputKind::HASH_JOIN_LHS_INPUT);
	REQUIRE(descriptor.input_sources[0].input_idx == 0);
	REQUIRE_FALSE(descriptor.input_sources[0].adapter);
	REQUIRE(descriptor.input_sources[1].kind == SljitJoinProjectionAggregateInputKind::HASH_JOIN_LHS_EXPRESSION);
	REQUIRE(descriptor.input_sources[1].adapter);
	REQUIRE(descriptor.input_sources[2].input_idx == 1);
	REQUIRE(descriptor.input_sources[3].kind == SljitJoinProjectionAggregateInputKind::HASH_JOIN_RHS_INPUT);
	REQUIRE(descriptor.input_sources[3].input_idx == 0);
	REQUIRE_FALSE(descriptor.input_sources[3].adapter);
	idx_t input_idx;
	const LogicalType *source_type = nullptr;
	SljitExecutableRegionExpression resolved;
	REQUIRE(SljitTryResolveProducerProbeInput(descriptor, &producer, 2, input_idx, source_type, resolved));
	REQUIRE(input_idx == 0);
	REQUIRE(SljitProjectionIsSingleSourceReferenceLike(resolved.plan));
	REQUIRE(SljitTryResolveProducerProbeInput(descriptor, &producer, 1, input_idx, source_type, resolved));
	SljitColumnCast resolved_cast;
	REQUIRE(SljitTryReadColumnCast(resolved.plan, resolved_cast));

	DataChunk input;
	input.Initialize(Allocator::DefaultAllocator(), input_types);
	input.data[0].SetValue(0, Value::BIGINT(42));
	input.data[0].SetValue(1, Value(LogicalType::BIGINT));
	input.SetChildCardinality(2);
	Vector result(LogicalType::INTEGER);
	auto &bound_cast = descriptor.input_sources[1];
	auto artifact = make_shared_ptr<SljitNativeRegionArtifact>(
	    "sljit", vector<SljitExecutableRegionOp>(), vector<SljitExecutableScanFilter>(),
	    ExecutionRegionScanFilterMode::NONE, SljitFullPipelineRecipePlan(), nullptr);
	SljitNativeRegionKernel kernel(std::move(artifact), std::move(instance_bindings));
	auto local_state = kernel.CreateLocalState(Allocator::DefaultAllocator());
	JitProofTestRuntime runtime;
	runtime.local_state = local_state.get();
	SljitCastErrorScope cast_errors(SljitCastErrorBindings(runtime));
	REQUIRE(SljitTryExecuteProjectionExpressionToBatch(*bound_cast.expression, input, result, 0, 2, nullptr,
	                                                   *bound_cast.adapter, &runtime));
	REQUIRE(runtime.Has(ExecutionRegionJitRuntimeProof::GENERATED_STAGE_WORK));
	REQUIRE(runtime.Has(ExecutionRegionJitRuntimeProof::ACCELERATED_STAGE_WORK));
	REQUIRE(result.GetValue(0) == Value::INTEGER(42));
	REQUIRE(result.GetValue(1).IsNull());
	input.data[0].SetValue(0, Value::BIGINT(3000000000));
	REQUIRE_THROWS_MATCHES(SljitTryExecuteProjectionExpressionToBatch(*bound_cast.expression, input, result, 0, 1,
	                                                                  nullptr, *bound_cast.adapter, &runtime),
	                       std::exception, ExceptionMatches(ExceptionType::CONVERSION, Catch::Contains("3000000000")));
	DuckDB db(nullptr);
	Connection con(db);
	REQUIRE_NO_FAIL(con.Query("SET jit_policy='off'"));
	auto native = con.Query("SELECT CAST(x AS INTEGER) FROM (VALUES (42::BIGINT), (NULL::BIGINT)) t(x)");
	REQUIRE(CHECK_COLUMN(native, 0, {Value::INTEGER(42), Value(LogicalType::INTEGER)}));
	REQUIRE(con.Query("SELECT CAST(3000000000::BIGINT AS INTEGER)")->HasError());
}

//! A BOOLEAN node of the given kind over children
static unique_ptr<ExecutionExpressionIR> MakeStringFormulaBoolean(ExecutionExpressionIRKind kind) {
	auto node = make_uniq<ExecutionExpressionIR>();
	node->kind = kind;
	node->return_type = LogicalType::BOOLEAN;
	node->physical_type = PhysicalType::BOOL;
	node->validity = ExecutionExpressionValidityKind::THREE_VALUED_BOOLEAN;
	node->source = ExecutionExpressionSourceKind::DERIVED;
	node->exception_behavior = ExecutionExpressionExceptionKind::NONE;
	return node;
}

static unique_ptr<ExecutionExpressionIR> MakeStringFormulaLeaf(const Value &value) {
	auto node = make_uniq<ExecutionExpressionIR>();
	if (value.type().id() == LogicalTypeId::SQLNULL || !value.IsNull()) {
		node->kind = ExecutionExpressionIRKind::CONSTANT;
		node->source = ExecutionExpressionSourceKind::CONSTANT;
		node->constant = value;
	}
	node->return_type = LogicalType::VARCHAR;
	node->physical_type = PhysicalType::VARCHAR;
	node->validity = ExecutionExpressionValidityKind::SOURCE;
	node->exception_behavior = ExecutionExpressionExceptionKind::NONE;
	return node;
}

static unique_ptr<ExecutionExpressionIR> MakeStringFormulaColumn() {
	auto node = MakeStringFormulaLeaf(Value());
	node->kind = ExecutionExpressionIRKind::REFERENCE;
	node->source = ExecutionExpressionSourceKind::VECTOR;
	node->ref_index = 0;
	return node;
}

TEST_CASE("JIT MARK boundary binds its strategy once", "[api][jit]") {
	vector<SljitExecutableRegionOp> ops(2);
	auto &join = ops[0];
	join.SetKind(SljitNativeRegionOpKind::HASH_JOIN_PROBE);
	join.HashJoinProbe().plan.output_mode = ExecutionHashJoinProbeOutputMode::MARK_PROBE;
	// Hash joins own their input schema in the probe plan, not the generic operator field.
	join.HashJoinProbe().plan.input_types = {LogicalType::VARCHAR, LogicalType::BIGINT};
	join.output_types = {LogicalType::BIGINT, LogicalType::VARCHAR, LogicalType::BOOLEAN};
	join.HashJoinProbe().plan.operator_info.HashJoin().contract.lhs_output_column_indices = {1, 0};
	ops[1].SetKind(SljitNativeRegionOpKind::FILTER);
	ops[1].Filter() = make_uniq<SljitExecutableFilter>();
	auto &filter = ops[1].Filter()->expression;
	filter.plan.kind = SljitNativeRegionExpressionKind::TYPED_EXPRESSION_TREE;
	filter.plan.return_type = LogicalType::BOOLEAN;
	filter.plan.expression_tree_source_indices = {2};
	filter.input_source_indices = {2};
	for (bool invert : {false, true}) {
		auto marker = MakeStringFormulaBoolean(ExecutionExpressionIRKind::REFERENCE);
		marker->source = ExecutionExpressionSourceKind::VECTOR;
		marker->validity = ExecutionExpressionValidityKind::SOURCE;
		marker->ref_index = 0;
		if (invert) {
			filter.plan.expression_tree = MakeStringFormulaBoolean(ExecutionExpressionIRKind::UNARY);
			filter.plan.expression_tree->unary_op = ExecutionExpressionUnaryOp::NOT;
			filter.plan.expression_tree->left = std::move(marker);
		} else {
			filter.plan.expression_tree = std::move(marker);
		}
		for (bool materialize : {false, true}) {
			for (bool perfect : {false, true}) {
				join.HashJoinProbe().plan.perfect_hash_probe = perfect;
				for (bool residual : {false, true}) {
					join.HashJoinProbe().plan.residual_predicate = residual;
					SljitMarkProbeFilterBoundaryPrimitive bound;
					REQUIRE(SljitTryBindMarkProbeFilterBoundaryPrimitive(ops, 0, 1, materialize, bound));
					REQUIRE(bound.filter_mode ==
					        (invert ? SljitMarkProbeFilterMode::NON_MATCHES : SljitMarkProbeFilterMode::MATCHES));
					REQUIRE(bound.strategy == (perfect || residual ? SljitMarkProbeFilterBoundaryStrategy::MATERIALIZE
					                           : materialize
					                               ? SljitMarkProbeFilterBoundaryStrategy::FILTERED_MATERIALIZED
					                               : SljitMarkProbeFilterBoundaryStrategy::FILTERED_SELECTION));
				}
			}
		}
	}
	join.HashJoinProbe().plan.perfect_hash_probe = false;
	join.HashJoinProbe().plan.residual_predicate = false;
	SljitMarkProbeFilterBoundaryPrimitive bound;
	join.output_types.back() = LogicalType::BIGINT;
	REQUIRE_FALSE(SljitTryBindMarkProbeFilterBoundaryPrimitive(ops, 0, 1, false, bound));
	join.output_types.back() = LogicalType::BOOLEAN;
	join.HashJoinProbe().plan.input_types[1] = LogicalType::VARCHAR;
	REQUIRE_FALSE(SljitTryBindMarkProbeFilterBoundaryPrimitive(ops, 0, 1, false, bound));
	join.HashJoinProbe().plan.input_types[1] = LogicalType::BIGINT;
	join.HashJoinProbe().plan.operator_info.HashJoin().contract.lhs_output_column_indices[0] = 9;
	REQUIRE_FALSE(SljitTryBindMarkProbeFilterBoundaryPrimitive(ops, 0, 1, false, bound));
	join.HashJoinProbe().plan.operator_info.HashJoin().contract.lhs_output_column_indices[0] = 1;
	// a filter that does not read the marker
	filter.plan.expression_tree_source_indices[0] = 0;
	filter.input_source_indices[0] = 0;
	REQUIRE_FALSE(SljitTryBindMarkProbeFilterBoundaryPrimitive(ops, 0, 1, false, bound));
}

TEST_CASE("JIT batch layouts validate types and retain producer identity", "[api][jit]") {
	const vector<LogicalType> types {LogicalType::INTEGER, LogicalType::VARCHAR};
	vector<SljitBatchLayoutColumn> columns {{1, LogicalType::VARCHAR, LogicalType::VARCHAR},
	                                        {0, LogicalType::INTEGER, LogicalType::BIGINT},
	                                        {1, LogicalType::VARCHAR, LogicalType::VARCHAR}};
	auto layout = make_shared_ptr<SljitBatchLayout>(3, types, columns);
	REQUIRE(layout->ProducerIndex() == 3);
	REQUIRE(layout->ColumnCount() == 3);
	REQUIRE(layout->SourceColumns() == vector<idx_t> {1, 0, 1});
	REQUIRE(layout->Types() == vector<LogicalType> {LogicalType::VARCHAR, LogicalType::BIGINT, LogicalType::VARCHAR});
	REQUIRE_FALSE(layout->PreservesSourceColumnOrdinals());
	columns[0].source_index = 0;
	REQUIRE(layout->Column(0).source_index == 1);
	REQUIRE_THROWS(SljitBatchLayout(3, types, columns));
	columns[0].source_index = 2;
	REQUIRE_THROWS(SljitBatchLayout(3, types, columns));
	columns[0] = {0, LogicalType::DATE, LogicalType::DATE};
	REQUIRE_THROWS(SljitBatchLayout(3, types, columns));
	REQUIRE_THROWS(SljitBatchLayout(DConstants::INVALID_INDEX, types, {}));
	SljitBatchLayout computed(4, types, {{DConstants::INVALID_INDEX, LogicalType(), LogicalType::BOOLEAN}});
	REQUIRE_FALSE(computed.Column(0).HasSource());
	REQUIRE(computed.Types() == vector<LogicalType> {LogicalType::BOOLEAN});
	REQUIRE_THROWS(computed.SourceColumns());

	SljitJoinProjectionAggregateDescriptor descriptor;
	REQUIRE(descriptor.ProducerLayoutMatches(nullptr));
	descriptor.producer_layout = layout.get();
	REQUIRE(descriptor.ProducerLayoutMatches(layout.get()));
	REQUIRE_FALSE(descriptor.ProducerLayoutMatches(nullptr));
	const auto another_producer = make_shared_ptr<SljitBatchLayout>(
	    4, types,
	    vector<SljitBatchLayoutColumn> {{1, LogicalType::VARCHAR, LogicalType::VARCHAR},
	                                    {0, LogicalType::INTEGER, LogicalType::BIGINT},
	                                    {1, LogicalType::VARCHAR, LogicalType::VARCHAR}});
	REQUIRE_FALSE(descriptor.ProducerLayoutMatches(another_producer.get()));
	descriptor.ClearBuiltState();
	REQUIRE(descriptor.ProducerLayoutMatches(nullptr));
}

TEST_CASE("JIT elided probes bind one typed layout and immutable input plan", "[api][jit]") {
	vector<SljitExecutableRegionOp> ops(2);
	auto &projection = ops[0];
	projection.SetKind(SljitNativeRegionOpKind::PROJECTION);
	projection.input_types = {LogicalType::VARCHAR, LogicalType::BIGINT};
	projection.output_types = {LogicalType::INTEGER, LogicalType::VARCHAR};
	projection.Projections().resize(2);
	vector<SljitCastErrorIdentity> errors;
	auto &cast = projection.Projections()[0].plan;
	cast = MakeBoundBigintToIntegerCast(1, "probe_key", errors);
	auto &reference = projection.Projections()[1].plan;
	reference.kind = SljitNativeRegionExpressionKind::REFERENCE;
	reference.source_index = 0;
	reference.return_type = LogicalType::VARCHAR;

	ops[1].SetKind(SljitNativeRegionOpKind::HASH_JOIN_PROBE);
	auto &plan = ops[1].HashJoinProbe().plan;
	plan.output_mode = ExecutionHashJoinProbeOutputMode::MATCHED_PROBE_ONLY;
	plan.input_types = projection.output_types;
	plan.keys.emplace_back();
	plan.keys[0].key_kind = SljitNativeHashJoinKeyKind::INT32;
	plan.keys[0].key_type = LogicalType::INTEGER;
	plan.keys[0].key_input_index = 0;
	plan.operator_info.HashJoin().keys.emplace_back();
	plan.operator_info.HashJoin().keys[0].input_index = 0;
	plan.residual_predicate = true;
	auto &sources = plan.operator_info.HashJoin().contract.residual_sources;
	sources.emplace_back();
	sources[0].type = LogicalType::VARCHAR;
	sources[0].input_index = 1;
	sources.emplace_back();
	sources[1].kind = ExecutionHashJoinResidualSourceKind::BUILD;
	sources[1].source_index = 1;
	sources[1].input_index = 3;
	sources[1].type = LogicalType::INTEGER;

	SljitHashJoinProbeSelectionPrimitive primitive;
	REQUIRE_FALSE(SljitTryBindElidedHashJoinProbeSelection(ops, 0, 1, {}, {}, primitive));
	REQUIRE_FALSE(SljitTryBindElidedHashJoinProbeSelection(ops, 0, 1, {Value(), Value::BIGINT(0)},
	                                                       {Value(), Value::BIGINT(3000000000)}, primitive));
	REQUIRE(SljitTryBindElidedHashJoinProbeSelection(ops, 0, 1, {Value(), Value::BIGINT(0)},
	                                                 {Value(), Value::BIGINT(40)}, primitive));
	REQUIRE(primitive.input_plan);
	REQUIRE(primitive.output_layout->ProducerIndex() == 0);
	REQUIRE(primitive.output_layout->SourceColumns() == vector<idx_t> {1, 0});
	REQUIRE(primitive.source_key0_int64_to_int32_unchecked);
	auto copy = primitive;
	REQUIRE(copy.input_plan.get() == primitive.input_plan.get());
	REQUIRE(copy.output_layout.get() == primitive.output_layout.get());
	primitive.input_plan.reset();
	primitive.output_layout.reset();
	cast.expression_tree.reset();
	plan.keys[0].key_input_index = 7;
	sources[0].input_index = 9;
	auto &bound = SljitBindHashJoinProbeExecutionPlan(ops[1], copy.input_plan.get(),
	                                                  SljitHashJoinProbeOutputContract::SELECTED_VIEW);
	REQUIRE(bound.input_types == projection.input_types);
	REQUIRE(bound.keys[0].key_input_index == 1);
	REQUIRE(bound.operator_info.HashJoin().keys[0].input_index == 1);
	REQUIRE(bound.operator_info.HashJoin().contract.residual_sources[0].input_index == 0);
	REQUIRE(bound.operator_info.HashJoin().contract.residual_sources[1].input_index == 3);
	REQUIRE(bound.keys[0].source_cast.steps[0].source_alias.empty());
	REQUIRE(bound.keys[0].source_cast.steps[0].error_binding == 0);
	auto preserved_cast = bound.keys[0].source_cast;
	BindSljitCastErrorSlots(preserved_cast, errors);
	REQUIRE(errors[0].source_alias == "probe_key");
	REQUIRE_THROWS(preserved_cast.ThrowCastError(3000000000, errors));
	REQUIRE_THROWS(SljitBindHashJoinProbeExecutionPlan(ops[1], copy.input_plan.get(),
	                                                   SljitHashJoinProbeOutputContract::MATERIALIZED_OUTPUT));
	auto published_layout = copy.output_layout.get();
	REQUIRE_FALSE(SljitTryBindElidedHashJoinProbeSelection(ops, 0, 1, {}, {}, copy));
	REQUIRE(copy.output_layout.get() == published_layout);

	cast = MakeBoundBigintToIntegerCast(1, "probe_key", errors);
	plan.keys[0].key_input_index = 0;
	sources[0].input_index = 0; // A residual cannot read the unexecuted narrowing as a VARCHAR.
	REQUIRE_FALSE(SljitTryBindElidedHashJoinProbeSelection(ops, 0, 1, {}, {}, copy));
	REQUIRE(copy.output_layout.get() == published_layout);
	sources[0].input_index = 1;
	REQUIRE(SljitTryBindElidedHashJoinProbeSelection(ops, 0, 1, {Value(), Value::BIGINT(0)},
	                                                 {Value(), Value::BIGINT(40)}, copy));
	REQUIRE(copy.source_key0_int64_to_int32_unchecked);
	projection.output_types[1] = LogicalType::BIGINT;
	REQUIRE_FALSE(SljitTryBindElidedHashJoinProbeSelection(ops, 0, 1, {}, {}, primitive));

	projection.input_types = {LogicalType::INTEGER, LogicalType::VARCHAR};
	projection.output_types[1] = LogicalType::VARCHAR;
	cast.kind = SljitNativeRegionExpressionKind::REFERENCE;
	cast.source_index = 0;
	reference.source_index = 1;
	plan.residual_predicate = false;
	REQUIRE(SljitTryBindElidedHashJoinProbeSelection(ops, 0, 1, {}, {}, primitive));
	REQUIRE(primitive.output_layout->PreservesSourceColumnOrdinals());
	REQUIRE_FALSE(primitive.input_plan);
	REQUIRE_FALSE(primitive.source_key0_int64_to_int32_unchecked);
}

TEST_CASE("JIT execution suppression follows nested context scopes", "[api][jit]") {
	DuckDB db;
	Connection first(db);
	Connection second(db);

	REQUIRE_FALSE(first.context->IsCompiledExecutionSuppressed());
	REQUIRE_FALSE(second.context->IsCompiledExecutionSuppressed());
	{
		ExecutionRegionSuppressionGuard first_guard(*first.context);
		REQUIRE(first.context->IsCompiledExecutionSuppressed());
		REQUIRE_FALSE(second.context->IsCompiledExecutionSuppressed());
		{
			ExecutionRegionSuppressionGuard second_guard(*second.context);
			REQUIRE(first.context->IsCompiledExecutionSuppressed());
			REQUIRE(second.context->IsCompiledExecutionSuppressed());
		}
		REQUIRE(first.context->IsCompiledExecutionSuppressed());
		REQUIRE_FALSE(second.context->IsCompiledExecutionSuppressed());
	}
	REQUIRE_FALSE(first.context->IsCompiledExecutionSuppressed());
	REQUIRE_FALSE(second.context->IsCompiledExecutionSuppressed());
}

TEST_CASE("JIT recipe walker preserves the output recipe on admission failure", "[api][jit]") {
	vector<SljitExecutableRegionOp> ops;
	vector<LogicalType> source_output_types;
	vector<Value> source_min_values;
	vector<Value> source_max_values;
	SljitFullPipelineRecipeSequenceBuilder walker(ops, source_output_types, source_min_values, source_max_values);

	SljitFullPipelineRecipe recipe;
	recipe.direct_aggregate_consumer.probe_step_idx = 17;
	recipe.direct_aggregate_consumer.terminal_step_idx = 23;
	recipe.direct_aggregate_consumer.probe_input_filter_idx = 29;
	recipe.direct_aggregate_consumer.hash_join_idx = 31;
	recipe.direct_aggregate_consumer.aggregate_idx = 37;

	auto require_unchanged = [&]() {
		REQUIRE(recipe.primitive_sequence.Count() == 0);
		REQUIRE(recipe.direct_aggregate_consumer.probe_step_idx == 17);
		REQUIRE(recipe.direct_aggregate_consumer.terminal_step_idx == 23);
		REQUIRE(recipe.direct_aggregate_consumer.probe_input_filter_idx == 29);
		REQUIRE(recipe.direct_aggregate_consumer.hash_join_idx == 31);
		REQUIRE(recipe.direct_aggregate_consumer.aggregate_idx == 37);
	};

	REQUIRE_FALSE(walker.TryMakeRecipe(recipe));
	require_unchanged();
}

TEST_CASE("JIT recipe publication validates explicit direct terminal ownership", "[api][jit]") {
	vector<SljitExecutableRegionOp> ops;
	ops.resize(6);
	ops[3].SetKind(SljitNativeRegionOpKind::HASH_JOIN_PROBE);
	ops[5].SetKind(SljitNativeRegionOpKind::AGGREGATE_UPDATE);
	SljitFullPipelinePrimitiveSequence sequence;
	sequence.Add(SljitFullPipelinePrimitiveStep::SourceFetch());
	SljitHashJoinProbeSelectionPrimitive probe;
	probe.hash_join_idx = 3;
	sequence.Add(SljitFullPipelinePrimitiveStep::HashJoinProbeSelection(probe));
	SljitPostJoinProjectionAggregatePrimitive terminal;
	terminal.post_join_projection.hash_join_idx = 3;
	terminal.aggregate_idx = 5;
	sequence.Add(SljitFullPipelinePrimitiveStep::PostJoinProjectionAggregateUpdate(terminal));

	auto contract = SljitMakeHashJoinDirectAggregateConsumerContract(1, 2, 3, 5);
	auto recipe = SljitFinalizeFullPipelinePrimitiveRecipe(ops, sequence, contract);
	auto recipe_plan = SljitMakeFullPipelinePrimitiveRecipePlan(std::move(recipe));
	REQUIRE(recipe_plan.Kind() == SljitFullPipelineRecipePlanKind::PRIMITIVE_RECIPE);
	REQUIRE(recipe_plan.HasRecipe());

	contract.aggregate_idx = 7;
	REQUIRE_THROWS(SljitFinalizeFullPipelinePrimitiveRecipe(ops, sequence, contract));

	SljitHashJoinDirectAggregateConsumerContract partial_contract;
	partial_contract.probe_step_idx = 1;
	REQUIRE_THROWS(SljitFinalizeFullPipelinePrimitiveRecipe(ops, sequence, partial_contract));

	SljitFullPipelineRecipePlan unbound_plan;
	REQUIRE(unbound_plan.Kind() == SljitFullPipelineRecipePlanKind::INVALID);
	REQUIRE_FALSE(unbound_plan.HasRecipe());
	REQUIRE_FALSE(unbound_plan.SupportsChunkStep());
}

TEST_CASE("JIT primitive steps keep operator ownership in typed payloads", "[api][jit]") {
	auto native_tail = SljitFullPipelinePrimitiveStep::NativeTailDelegation(7);
	REQUIRE(native_tail.kind == SljitFullPipelinePrimitiveKind::NATIVE_TAIL_DELEGATION);
	REQUIRE(native_tail.native_tail_start_idx == 7);

	SljitHashJoinProbeSelectionPrimitive selection;
	selection.hash_join_idx = 11;
	auto probe = SljitFullPipelinePrimitiveStep::HashJoinProbeSelection(selection);
	REQUIRE(probe.kind == SljitFullPipelinePrimitiveKind::HASH_JOIN_PROBE_SELECTION);
	REQUIRE(probe.hash_join_probe_selection.hash_join_idx == 11);
}

TEST_CASE("JIT table-function sources use the generic source contract", "[api][jit]") {
	DuckDB db;
	Connection con(db);
	auto &manager = ExecutionRegionManager::Get(*con.context);

	ConfigureSljitForCoverage(con, true, true, 10000);
	ClearJitTrace(manager);
	auto result = con.Query("SELECT sum(i * 31 + (i % 97)) FROM range(100000) AS t(i)");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->Collection().GetValue(0, 0).ToString() == "155003249685");

	bool found_source_contract = false;
	bool found_runtime = false;
	for (auto &event : manager.GetEvents()) {
		if (!IsSljitRegionEvent(event)) {
			continue;
		}
		if (IsCompiledSljitRegionEvent(event) && event.has_candidate &&
		    event.candidate_traits.source_kind == ExecutionRegionSourceKind::TABLE_FUNCTION_SCAN &&
		    event.selected_source_execution == ExecutionRegionSourceExecutionKind::SOURCE_CONTRACT) {
			found_source_contract = true;
			RequireGeneratedMachineCodeRegion(event);
			REQUIRE(event.runner_cost.source_contract_input_rows == 100000);
			REQUIRE_FALSE(event.runner_cost.source_contract_output_cardinality_unknown);
			REQUIRE(StringUtil::Contains(event.ir, "table_scan_contract<function=range"));
			REQUIRE(StringUtil::Contains(event.ir, "in_out_function=true"));
			REQUIRE(StringUtil::Contains(event.reason, "table-function source contract"));
		}
		if (EventPhase(event) == "runtime" && EventStatus(event) == "executed" &&
		    EventExecutionMode(event) == "native" &&
		    event.selected_source_execution == ExecutionRegionSourceExecutionKind::SOURCE_CONTRACT &&
		    event.source_contract_output_rows > 0) {
			found_runtime = true;
			RequireNativeGeneratedRuntimeWork(event);
		}
	}
	REQUIRE(found_source_contract);
	REQUIRE(found_runtime);
}

TEST_CASE("JIT table scan source contract fuses with generated projection and append sink", "[api][jit]") {
	DuckDB db;
	Connection con(db);
	auto &manager = ExecutionRegionManager::Get(*con.context);

	ConfigureSljitForCoverage(con, true, true, 10000);
	REQUIRE_NO_FAIL(con.Query("CREATE TABLE jit_scan_contract(i BIGINT, j BIGINT, p DECIMAL(15,2), d DECIMAL(15,2))"));
	REQUIRE_NO_FAIL(con.Query("INSERT INTO jit_scan_contract SELECT i, i % 3, i::DECIMAL(15,2), "
	                          "(i % 10)::DECIMAL(15,2) / 100 FROM range(1000) AS t(i)"));

	ClearJitTrace(manager);
	auto result = con.Query("SELECT p * d AS revenue FROM jit_scan_contract WHERE j=1 AND i>=10 AND i<20");
	REQUIRE_NO_FAIL(*result);
	REQUIRE(result->RowCount() == 4);

	bool found_source_contract = false;
	bool found_runtime = false;
	for (auto &event : manager.GetEvents()) {
		if (!IsSljitRegionEvent(event)) {
			continue;
		}
		if (EventStatus(event) == "compiled" &&
		    event.selected_source_execution == ExecutionRegionSourceExecutionKind::SOURCE_CONTRACT &&
		    StringUtil::Contains(event.ir, "table_scan_contract<function=seq_scan")) {
			found_source_contract = true;
			RequireGeneratedMachineCodeRegion(event);
			RequireGeneratedSourceFilterContract(event);
			REQUIRE(StringUtil::Contains(event.ir, "source_contract<status=ready"));
			REQUIRE(StringUtil::Contains(event.reason, "append sink contract"));
			REQUIRE(StringUtil::Contains(event.reason, "sink_contract_status=ready"));
		}
		if (EventPhase(event) == "runtime" && EventStatus(event) == "executed" &&
		    EventExecutionMode(event) == "native" &&
		    event.selected_source_execution == ExecutionRegionSourceExecutionKind::SOURCE_CONTRACT &&
		    event.source_contract_output_rows > 0) {
			found_runtime = true;
		}
	}
	REQUIRE(found_source_contract);
	REQUIRE(found_runtime);
}

TEST_CASE("JIT aggregate state scans are native source contracts", "[api][jit]") {
	DuckDB db;
	Connection con(db);
	auto &manager = ExecutionRegionManager::Get(*con.context);

	ConfigureSljitForCoverage(con, true, true, 10000);
	REQUIRE_NO_FAIL(con.Query("CREATE TEMP TABLE jit_stateful_perfect_hash AS "
	                          "SELECT (i % 4)::INTEGER AS k, i::BIGINT AS v FROM range(1000) tbl(i)"));

	ClearJitTrace(manager);
	auto perfect = con.Query("SELECT k, s FROM (SELECT k, sum(v) AS s FROM jit_stateful_perfect_hash GROUP BY k) g "
	                         "WHERE s >= 0 ORDER BY k");
	REQUIRE_NO_FAIL(*perfect);
	REQUIRE(perfect->RowCount() == 4);

	bool found_perfect_scan = false;
	for (auto &event : manager.GetEvents()) {
		if (!IsSljitRegionEvent(event) || event.ir.empty() ||
		    event.candidate_traits.source_kind != ExecutionRegionSourceKind::STATEFUL_OPERATOR ||
		    !StringUtil::Contains(event.ir, "function=perfect_hash_aggregate_scan")) {
			continue;
		}
		found_perfect_scan = true;
		REQUIRE(StringUtil::Contains(event.ir, "native_state_scan_contract_status=ready"));
		REQUIRE(StringUtil::Contains(event.ir, "native_state_scan_required_capability="
		                                       "perfect-hash-aggregate-native-state-scan"));
		REQUIRE(event.selected_source_execution == ExecutionRegionSourceExecutionKind::SOURCE_CONTRACT);
	}
	REQUIRE(found_perfect_scan);

	ClearJitTrace(manager);
	auto ungrouped = con.Query("SELECT s FROM (SELECT count(*) AS s FROM range(1000) AS t(i)) g WHERE s >= 0");
	REQUIRE_NO_FAIL(*ungrouped);
	REQUIRE(ungrouped->Collection().GetValue(0, 0).ToString() == "1000");

	bool found_ungrouped_scan = false;
	for (auto &event : manager.GetEvents()) {
		if (!IsSljitRegionEvent(event) || event.ir.empty() ||
		    event.candidate_traits.source_kind != ExecutionRegionSourceKind::STATEFUL_OPERATOR ||
		    !StringUtil::Contains(event.ir, "function=ungrouped_aggregate_scan")) {
			continue;
		}
		found_ungrouped_scan = true;
		REQUIRE(StringUtil::Contains(event.ir, "native_state_scan_contract_status=ready"));
		REQUIRE(StringUtil::Contains(event.ir, "native_state_scan_required_capability="
		                                       "ungrouped-aggregate-native-state-scan"));
		REQUIRE(event.selected_source_execution == ExecutionRegionSourceExecutionKind::SOURCE_CONTRACT);
	}
	REQUIRE(found_ungrouped_scan);
}

TEST_CASE("JIT sort and top-n state scans are source contracts", "[api][jit]") {
	DuckDB db;
	Connection con(db);
	auto &manager = ExecutionRegionManager::Get(*con.context);

	ConfigureSljitForCoverage(con, true, true, 10000);

	auto require_sort_source = [&](const string &query, const string &function_name, const string &capability) {
		ClearJitTrace(manager);
		auto result = con.Query(query);
		REQUIRE_NO_FAIL(*result);
		REQUIRE(result->RowCount() > 0);

		bool found_contract = false;
		for (auto &event : manager.GetEvents()) {
			if (!IsSljitRegionEvent(event) || event.ir.empty() ||
			    !StringUtil::Contains(event.ir, "function=" + function_name)) {
				continue;
			}
			found_contract = true;
			REQUIRE(StringUtil::Contains(event.ir, "source<kind=stateful-operator"));
			REQUIRE(StringUtil::Contains(event.ir, "native_state_scan_contract_status=ready"));
			REQUIRE(StringUtil::Contains(event.ir, "native_state_scan_required_capability=" + capability));
			REQUIRE(event.selected_source_execution == ExecutionRegionSourceExecutionKind::SOURCE_CONTRACT);
		}
		REQUIRE(found_contract);
	};

	require_sort_source("SELECT i + 1 FROM (SELECT i FROM range(1000) t(i) ORDER BY i DESC) s WHERE i >= 998",
	                    "order_by_scan", "order-by-native-state-scan");
	require_sort_source("SELECT i + 1 FROM (SELECT i FROM range(1000) t(i) ORDER BY i LIMIT 10) s WHERE i >= 8",
	                    "top_n_scan", "top-n-native-state-scan");
}

TEST_CASE("JIT aggregate sinks expose ready native state-update contracts", "[api][jit]") {
	DuckDB db;
	Connection con(db);
	auto &manager = ExecutionRegionManager::Get(*con.context);

	ConfigureSljitForCoverage(con, true, true, 10000);
	REQUIRE_NO_FAIL(con.Query("CREATE TEMP TABLE jit_region_aggregate_boundary AS "
	                          "SELECT i::BIGINT AS i FROM range(1000) tbl(i)"));

	// the computed lane is the generated work the reference lane fuses with
	ClearJitTrace(manager);
	auto result = con.Query("SELECT sum(i), sum(i * 3) FROM jit_region_aggregate_boundary");
	REQUIRE_NO_FAIL(*result);

	bool found_aggregate_update = false;
	for (auto &event : manager.GetEvents()) {
		if (!IsCompiledSljitRegionEvent(event) || !event.has_candidate ||
		    event.candidate_traits.sink_kind != ExecutionRegionSinkKind::UNGROUPED_AGGREGATE_UPDATE) {
			continue;
		}
		found_aggregate_update = true;
		RequireGeneratedMachineCodeRegion(event);
		REQUIRE(StringUtil::Contains(event.reason, "native aggregate update sink contract"));
		REQUIRE(StringUtil::Contains(event.reason, "aggregate_state_update_contract_status=ready"));
		REQUIRE(StringUtil::Contains(event.reason, "execution:native-sljit-region-aggregate-update"));
		REQUIRE(StringUtil::Contains(event.ir, "native_aggregate_state_update_contract_status=ready"));
		REQUIRE(StringUtil::Contains(event.ir, "primitive_payloads=native:reference"));
	}
	REQUIRE(found_aggregate_update);
}

TEST_CASE("JIT string order filters read nothing through a NULL row's string", "[api][jit]") {
	auto compare = [](ExecutionExpressionBinaryOp op, const string &constant) {
		auto node = MakeStringFormulaBoolean(ExecutionExpressionIRKind::BINARY);
		node->binary_op = op;
		node->left = MakeStringFormulaColumn();
		node->right = MakeStringFormulaLeaf(Value(constant));
		return node;
	};
	// the strings of valid rows: inside the range and above the constant, below both, above both
	const string kept = "abcdefgh";
	const string below = "abcd";
	const string above = "abcz and past the inline length";
	string_t wild(kept.c_str(), 20);
	wild.SetPointer(nullptr);
	const auto count = STANDARD_VECTOR_SIZE;
	vector<string_t> strings;
	ValidityMask validity(count);
	vector<idx_t> in_range;
	vector<idx_t> over;
	for (idx_t row_idx = 0; row_idx < count; row_idx++) {
		switch (row_idx * 7 % 5) {
		case 0:
			strings.emplace_back(kept);
			in_range.push_back(row_idx);
			over.push_back(row_idx);
			break;
		case 1:
			strings.emplace_back(below);
			break;
		case 2:
			strings.emplace_back(above);
			over.push_back(row_idx);
			break;
		case 3:
			// a NULL row that still holds a string both filters keep
			strings.emplace_back(kept);
			validity.SetInvalid(row_idx);
			break;
		default:
			// a NULL row whose string points nowhere
			strings.push_back(wild);
			validity.SetInvalid(row_idx);
			break;
		}
	}
	auto require_selects = [&](const ExecutionExpressionIR &filter, const vector<idx_t> &expected) {
		SljitNativeVectorFunction function = nullptr;
		string error;
		auto code = BuildSljitNativeTypedExpressionTreeSelect(filter, function, error);
		INFO(error);
		REQUIRE(code);
		const_data_ptr_t source = const_data_ptr_cast(strings.data());
		const validity_t *source_validity = validity.GetData();
		SelectionVector selected(count);
		SljitNativeVectorInput input;
		input.source_data_array = &source;
		input.source_validity_array = &source_validity;
		input.true_sel = selected.data();
		input.count = count;
		input.expression_tree_flat_no_selection = true;
		function(&input);
		REQUIRE(input.selected_count == expected.size());
		for (idx_t idx = 0; idx < expected.size(); idx++) {
			REQUIRE(selected.get_index(idx) == expected[idx]);
		}
	};
	auto range = MakeStringFormulaBoolean(ExecutionExpressionIRKind::CONJUNCTION);
	range->conjunction_op = ExecutionExpressionConjunctionOp::AND;
	range->children.push_back(compare(ExecutionExpressionBinaryOp::COMPARE_GREATERTHANOREQUALTO, "abcde"));
	range->children.push_back(compare(ExecutionExpressionBinaryOp::COMPARE_LESSTHANOREQUALTO, "abcdefghijk"));
	require_selects(*range, in_range);
	require_selects(*compare(ExecutionExpressionBinaryOp::COMPARE_GREATERTHAN, "abcde"), over);
	require_selects(*compare(ExecutionExpressionBinaryOp::COMPARE_GREATERTHAN, "abcd and past the inline length"),
	                over);
}

TEST_CASE("JIT string matches read one column's tests and decide entries by three-valued logic", "[api][jit]") {
	// d >= 10 AND NOT (s IN ('MAIL', NULL) AND s <> 'SHIP'): the formula is the AND's children after the first
	auto in_list = MakeStringFormulaBoolean(ExecutionExpressionIRKind::IN_LIST);
	in_list->children.push_back(MakeStringFormulaColumn());
	in_list->children.push_back(MakeStringFormulaLeaf(Value("MAIL")));
	in_list->children.push_back(MakeStringFormulaLeaf(Value(LogicalType::VARCHAR)));
	auto not_ship = MakeStringFormulaBoolean(ExecutionExpressionIRKind::BINARY);
	not_ship->binary_op = ExecutionExpressionBinaryOp::COMPARE_NOTEQUAL;
	not_ship->left = MakeStringFormulaColumn();
	not_ship->right = MakeStringFormulaLeaf(Value("SHIP"));
	auto both = MakeStringFormulaBoolean(ExecutionExpressionIRKind::CONJUNCTION);
	both->conjunction_op = ExecutionExpressionConjunctionOp::AND;
	both->children.push_back(std::move(in_list));
	both->children.push_back(std::move(not_ship));
	auto negated = MakeStringFormulaBoolean(ExecutionExpressionIRKind::UNARY);
	negated->unary_op = ExecutionExpressionUnaryOp::NOT;
	negated->left = std::move(both);
	auto root = MakeStringFormulaBoolean(ExecutionExpressionIRKind::CONJUNCTION);
	root->conjunction_op = ExecutionExpressionConjunctionOp::AND;
	root->children.push_back(MakeStringFormulaBoolean(ExecutionExpressionIRKind::CONSTANT));
	root->children.push_back(std::move(negated));

	SljitStringMatchFormula formula;
	REQUIRE(TryReadSljitStringMatchFormula(*root, 1, 2, formula));
	REQUIRE(formula.source_index == 0);
	// SHIP: NOT (NULL AND FALSE) = TRUE; AIR: NOT (NULL AND TRUE) = NULL; MAIL: NOT (TRUE AND TRUE) = FALSE
	REQUIRE(formula.Passes(string_t("SHIP"), true));
	REQUIRE_FALSE(formula.Passes(string_t("AIR"), true));
	REQUIRE_FALSE(formula.Passes(string_t("MAIL"), true));
	REQUIRE_FALSE(formula.Passes(string_t("SHIP"), false));

	// s IN ('MAIL', NULL) alone: MAIL is TRUE, any other string NULL
	REQUIRE(TryReadSljitStringMatchFormula(*root->children[1]->left, 0, 1, formula));
	REQUIRE(formula.Passes(string_t("MAIL"), true));
	REQUIRE_FALSE(formula.Passes(string_t("SHIP"), true));
	// an OR of equalities on one column is one match of all their constants
	auto any_of = MakeStringFormulaBoolean(ExecutionExpressionIRKind::CONJUNCTION);
	any_of->conjunction_op = ExecutionExpressionConjunctionOp::OR;
	for (auto constant : {"MAIL", "SHIP", "AIR"}) {
		auto equal = MakeStringFormulaBoolean(ExecutionExpressionIRKind::BINARY);
		equal->binary_op = ExecutionExpressionBinaryOp::COMPARE_EQUAL;
		equal->left = MakeStringFormulaColumn();
		equal->right = MakeStringFormulaLeaf(Value(constant));
		any_of->children.push_back(std::move(equal));
	}
	SljitStringMatch match;
	REQUIRE(TryReadSljitStringMatch(*any_of, match));
	REQUIRE(match.constants.size() == 3);
	REQUIRE_FALSE(match.negated);
	// LIKE, contains and ordering tests: s LIKE '%pec%ial%' OR (contains(s, 'xy') AND NOT s >= 'M')
	auto intrinsic = [](ExecutionExpressionIntrinsicKind kind, const char *constant) {
		auto node = MakeStringFormulaBoolean(ExecutionExpressionIRKind::INTRINSIC);
		node->intrinsic = kind;
		node->children.push_back(MakeStringFormulaColumn());
		node->children.push_back(MakeStringFormulaLeaf(Value(constant)));
		return node;
	};
	auto at_least = MakeStringFormulaBoolean(ExecutionExpressionIRKind::BINARY);
	at_least->binary_op = ExecutionExpressionBinaryOp::COMPARE_GREATERTHANOREQUALTO;
	at_least->left = MakeStringFormulaColumn();
	at_least->right = MakeStringFormulaLeaf(Value("M"));
	auto below = MakeStringFormulaBoolean(ExecutionExpressionIRKind::UNARY);
	below->unary_op = ExecutionExpressionUnaryOp::NOT;
	below->left = std::move(at_least);
	auto contains_below = MakeStringFormulaBoolean(ExecutionExpressionIRKind::CONJUNCTION);
	contains_below->conjunction_op = ExecutionExpressionConjunctionOp::AND;
	contains_below->children.push_back(intrinsic(ExecutionExpressionIntrinsicKind::STRING_CONTAINS, "xy"));
	contains_below->children.push_back(std::move(below));
	auto tests = MakeStringFormulaBoolean(ExecutionExpressionIRKind::CONJUNCTION);
	tests->conjunction_op = ExecutionExpressionConjunctionOp::OR;
	tests->children.push_back(intrinsic(ExecutionExpressionIntrinsicKind::STRING_LIKE, "%pec%ial%"));
	tests->children.push_back(std::move(contains_below));
	REQUIRE(TryReadSljitStringMatchFormula(*tests, formula));
	REQUIRE(formula.Passes(string_t("a special one"), true));
	REQUIRE_FALSE(formula.Passes(string_t("a speci al"), true));
	REQUIRE(formula.Passes(string_t("Axy"), true));
	REQUIRE_FALSE(formula.Passes(string_t("Zxy"), true));
	REQUIRE_FALSE(formula.Passes(string_t("Axz"), true));
	REQUIRE_FALSE(formula.Passes(string_t("a special one"), false));
	// a residual over a second column, or a test that is no string match, has no formula
	root->children[1]->left->children[1]->left->ref_index = 1;
	REQUIRE_FALSE(TryReadSljitStringMatchFormula(*root, 1, 2, formula));
	REQUIRE_FALSE(TryReadSljitStringMatchFormula(*root, 0, 1, formula));
}
