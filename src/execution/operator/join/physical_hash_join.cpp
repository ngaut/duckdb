#include "duckdb/execution/operator/join/physical_hash_join.hpp"
#include "duckdb/parallel/parallel_destroy_task.hpp"
#include "duckdb/function/builtin_function_lookup.hpp"
#include "duckdb/logging/log_manager.hpp"

#include "duckdb/common/assert.hpp"
#include "duckdb/common/once_flag.hpp"
#include "duckdb/common/projection_index.hpp"
#include "duckdb/common/radix_partitioning.hpp"
#include "duckdb/common/types.hpp"
#include "duckdb/common/uhugeint.hpp"
#include "duckdb/common/types/uhugeint.hpp"
#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/common/vector/dictionary_vector.hpp"
#include "duckdb/execution/execution_operator_runtime.hpp"
#include "duckdb/common/vector/vector_iterator.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/execution/aggregate_hashtable.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/execution/join_hashtable.hpp"
#include "duckdb/execution/operator/filter/physical_filter.hpp"
#include "duckdb/execution/operator/join/physical_delim_join.hpp"
#include "duckdb/execution/operator/scan/physical_table_scan.hpp"
#include "duckdb/function/aggregate/distributive_function_utils.hpp"
#include "duckdb/function/aggregate/distributive_functions.hpp"
#include "duckdb/function/function_binder.hpp"
#include "duckdb/function/table/table_scan.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/main/query_profiler.hpp"
#include "duckdb/main/settings/debug.hpp"
#include "duckdb/parallel/base_pipeline_event.hpp"
#include "duckdb/parallel/executor_task.hpp"
#include "duckdb/parallel/interrupt.hpp"
#include "duckdb/parallel/pipeline.hpp"
#include "duckdb/parallel/thread_context.hpp"
#include "duckdb/parser/constraints/not_null_constraint.hpp"
#include "duckdb/parallel/task_scheduler.hpp"
#include <thread>
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/execution/operator/projection/physical_projection.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/filter/table_filter_functions.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckdb/storage/temporary_memory_manager.hpp"
#include "duckdb/planner/expression_iterator.hpp"

#include <chrono>
#include <cstring>

namespace duckdb {

static vector<bool> UnknownPhysicalOutputNotNull(const PhysicalOperator &op) {
	return vector<bool>(op.GetTypes().size(), false);
}

static vector<bool> BuildPhysicalOperatorOutputNotNull(const PhysicalOperator &op);

static vector<bool> BuildPhysicalTableScanOutputNotNull(const PhysicalTableScan &scan) {
	vector<bool> input_not_null(scan.column_ids.size(), false);
	if (StringUtil::Lower(scan.function.GetName().GetIdentifierName()) == "seq_scan" && scan.bind_data) {
		auto &bind_data = scan.bind_data->Cast<TableScanBindData>();
		for (auto &constraint : bind_data.table.GetConstraints()) {
			if (constraint->type != ConstraintType::NOT_NULL) {
				continue;
			}
			auto &not_null = constraint->Cast<NotNullConstraint>();
			for (idx_t column_idx = 0; column_idx < scan.column_ids.size(); column_idx++) {
				auto &column_id = scan.column_ids[column_idx];
				if (column_id.HasPrimaryIndex() && column_id.GetPrimaryIndex() == not_null.index.index) {
					input_not_null[column_idx] = true;
				}
			}
		}
	}

	vector<bool> result;
	result.reserve(scan.GetTypes().size());
	if (!scan.projection_ids.empty()) {
		for (auto projection_id : scan.projection_ids) {
			result.push_back(projection_id < input_not_null.size() ? input_not_null[projection_id] : false);
		}
		return result;
	}
	for (idx_t output_idx = 0; output_idx < scan.GetTypes().size(); output_idx++) {
		result.push_back(output_idx < input_not_null.size() ? input_not_null[output_idx] : false);
	}
	return result;
}

static bool PhysicalExpressionResultNotNull(const Expression &expr, const vector<bool> &input_not_null) {
	switch (expr.GetExpressionClass()) {
	case ExpressionClass::BOUND_CONSTANT:
		return !expr.Cast<BoundConstantExpression>().GetValue().IsNull();
	case ExpressionClass::BOUND_REF: {
		auto source_index = expr.Cast<BoundReferenceExpression>().Index();
		return source_index < input_not_null.size() && input_not_null[source_index];
	}
	default:
		return false;
	}
}

static vector<bool> BuildPhysicalProjectionOutputNotNull(const PhysicalProjection &projection) {
	if (projection.children.size() != 1) {
		return UnknownPhysicalOutputNotNull(projection);
	}
	auto input_not_null = BuildPhysicalOperatorOutputNotNull(projection.children[0].get());
	vector<bool> result;
	result.reserve(projection.select_list.size());
	for (auto &expr : projection.select_list) {
		result.push_back(PhysicalExpressionResultNotNull(*expr, input_not_null));
	}
	return result;
}

static vector<bool> BuildPhysicalOperatorOutputNotNull(const PhysicalOperator &op) {
	switch (op.type) {
	case PhysicalOperatorType::TABLE_SCAN:
		return BuildPhysicalTableScanOutputNotNull(op.Cast<PhysicalTableScan>());
	case PhysicalOperatorType::FILTER:
		if (op.children.size() == 1) {
			return BuildPhysicalOperatorOutputNotNull(op.children[0].get());
		}
		return UnknownPhysicalOutputNotNull(op);
	case PhysicalOperatorType::PROJECTION:
		return BuildPhysicalProjectionOutputNotNull(op.Cast<PhysicalProjection>());
	default:
		return UnknownPhysicalOutputNotNull(op);
	}
}

PhysicalHashJoin::PhysicalHashJoin(PhysicalPlan &physical_plan, LogicalOperator &op, PhysicalOperator &left,
                                   PhysicalOperator &right, vector<JoinCondition> conds, JoinType join_type,
                                   const vector<ProjectionIndex> &left_projection_map,
                                   const vector<ProjectionIndex> &right_projection_map, vector<LogicalType> delim_types,
                                   idx_t estimated_cardinality, unique_ptr<JoinFilterPushdownInfo> pushdown_info_p)
    : PhysicalComparisonJoin(physical_plan, op, PhysicalOperatorType::HASH_JOIN, std::move(conds), join_type,
                             estimated_cardinality),
      delim_types(std::move(delim_types)) {
	D_ASSERT(join_type != JoinType::MARK || !predicate);
	filter_pushdown = std::move(pushdown_info_p);

	children.push_back(left);
	children.push_back(right);

	auto &lhs_input_types = children[0].get().GetTypes();
	auto &rhs_input_types = children[1].get().GetTypes();
	auto lhs_input_not_null = BuildPhysicalOperatorOutputNotNull(children[0].get());
	auto rhs_input_not_null = BuildPhysicalOperatorOutputNotNull(children[1].get());

	for (auto &condition : conditions) {
		D_ASSERT(condition.IsComparison());
		condition_types.push_back(condition.GetLHS().GetReturnType());
	}

	vector<idx_t> probe_cols;
	vector<idx_t> build_cols;

	if (predicate) {
		ExtractResidualPredicateColumns(predicate, lhs_input_types.size(), probe_cols, build_cols);
		residual_info = make_uniq<ResidualPredicateInfo>();
	}

	// build lhs_output_columns
	lhs_output_columns.col_idxs = FillProjectionMap(left, left_projection_map);
	for (auto &lhs_col : lhs_output_columns.col_idxs) {
		lhs_output_columns.col_types.push_back(lhs_input_types[lhs_col]);
	}

	// initialize residual predicate structures if present
	if (residual_info) {
		InitializeResidualPredicate(lhs_input_types, lhs_input_not_null, probe_cols);
	} else {
		// lhs_probe_columns = lhs_output_columns
		lhs_probe_columns = lhs_output_columns;
		lhs_output_in_probe.reserve(lhs_output_columns.col_idxs.size());
		for (idx_t i = 0; i < lhs_output_columns.col_idxs.size(); i++) {
			lhs_output_in_probe.push_back(i);
		}
	}

	// store probe types
	if (residual_info) {
		residual_info->probe_types = lhs_probe_columns.col_types;
	}

	// handle build side (RHS)
	InitializeBuildSide(lhs_input_types, rhs_input_types, rhs_input_not_null, right_projection_map, build_cols);
}

PhysicalHashJoin::PhysicalHashJoin(PhysicalPlan &physical_plan, LogicalOperator &op, PhysicalOperator &left,
                                   PhysicalOperator &right, vector<JoinCondition> cond, JoinType join_type,
                                   idx_t estimated_cardinality)
    : PhysicalHashJoin(physical_plan, op, left, right, std::move(cond), join_type, {}, {}, {}, estimated_cardinality,
                       nullptr) {
}

void PhysicalHashJoin::ExtractResidualPredicateColumns(unique_ptr<Expression> &predicate, idx_t probe_column_count,
                                                       vector<idx_t> &probe_column_ids,
                                                       vector<idx_t> &build_column_ids) {
	unordered_set<idx_t> probe_cols;
	unordered_set<idx_t> build_cols;

	ExpressionIterator::EnumerateExpression(predicate, [&](unique_ptr<Expression> &expr) {
		if (expr->GetExpressionClass() == ExpressionClass::BOUND_REF) {
			auto &ref = expr->Cast<BoundReferenceExpression>();
			idx_t col_idx = ref.Index();

			if (col_idx < probe_column_count) {
				// Probe (LHS) column
				probe_cols.insert(col_idx);
			} else {
				// Build (RHS) column
				build_cols.insert(col_idx);
			}
		}
	});

	probe_column_ids.assign(probe_cols.begin(), probe_cols.end());
	build_column_ids.assign(build_cols.begin(), build_cols.end());
}

void PhysicalHashJoin::InitializeResidualPredicate(const vector<LogicalType> &lhs_input_types,
                                                   const vector<bool> &lhs_input_not_null,
                                                   const vector<idx_t> &probe_cols) {
	D_ASSERT(residual_info);
	// build lhs_probe_columns (output + predicate columns)
	unordered_set<idx_t> required_probe_cols;
	for (auto col : lhs_output_columns.col_idxs) {
		required_probe_cols.insert(col);
	}
	for (auto col : probe_cols) {
		required_probe_cols.insert(col);
	}

	lhs_probe_columns.col_idxs.assign(required_probe_cols.begin(), required_probe_cols.end());
	std::sort(lhs_probe_columns.col_idxs.begin(), lhs_probe_columns.col_idxs.end());

	for (auto col_idx : lhs_probe_columns.col_idxs) {
		lhs_probe_columns.col_types.push_back(lhs_input_types[col_idx]);
	}

	// build mapping for predicate probe columns
	for (auto predicate_col_idx : probe_cols) {
		for (idx_t i = 0; i < lhs_probe_columns.col_idxs.size(); i++) {
			if (lhs_probe_columns.col_idxs[i] == predicate_col_idx) {
				residual_info->probe_input_to_probe_map[predicate_col_idx] = i;
				residual_info->probe_input_not_null_map[predicate_col_idx] =
				    predicate_col_idx < lhs_input_not_null.size() && lhs_input_not_null[predicate_col_idx];
				break;
			}
		}
	}

	// build lhs_output_in_probe mapping
	lhs_output_in_probe.reserve(lhs_output_columns.col_idxs.size());
	for (auto output_col_idx : lhs_output_columns.col_idxs) {
		for (idx_t i = 0; i < lhs_probe_columns.col_idxs.size(); i++) {
			if (lhs_probe_columns.col_idxs[i] == output_col_idx) {
				lhs_output_in_probe.push_back(i);
				break;
			}
		}
	}
}

void PhysicalHashJoin::InitializeBuildSide(const vector<LogicalType> &lhs_input_types,
                                           const vector<LogicalType> &rhs_input_types,
                                           const vector<bool> &rhs_input_not_null,
                                           const vector<ProjectionIndex> &right_projection_map,
                                           const vector<idx_t> &build_cols) {
	unordered_map<idx_t, idx_t> build_columns_in_conditions;
	unordered_map<idx_t, idx_t> build_input_to_layout;

	// Only consider comparison conditions for the hash join conditions
	idx_t cond_idx = 0;
	for (auto &condition : conditions) {
		if (condition.GetRHS().GetExpressionClass() == ExpressionClass::BOUND_REF) {
			auto build_input_idx = condition.GetRHS().Cast<BoundReferenceExpression>().Index();
			build_columns_in_conditions.emplace(build_input_idx, cond_idx);
		}
		cond_idx++;
	}

	// handle SEMI/ANTI/MARK joins
	if (join_type == JoinType::ANTI || join_type == JoinType::SEMI || join_type == JoinType::MARK) {
		MapResidualBuildColumns(lhs_input_types, rhs_input_types, rhs_input_not_null, build_cols,
		                        build_columns_in_conditions, build_input_to_layout);

		if (residual_info) {
			residual_info->build_input_to_layout_map = std::move(build_input_to_layout);
		}
		return;
	}

	// for other join types
	auto right_projection_map_copy = FillProjectionMap(children[1].get(), right_projection_map);

	// map ALL predicate columns (both in conditions and not)
	MapResidualBuildColumns(lhs_input_types, rhs_input_types, rhs_input_not_null, build_cols,
	                        build_columns_in_conditions, build_input_to_layout);

	// build rhs_output_columns
	for (auto &rhs_col : right_projection_map_copy) {
		auto &rhs_col_type = rhs_input_types[rhs_col];
		idx_t rhs_col_with_offset = lhs_input_types.size() + rhs_col;

		auto it = build_columns_in_conditions.find(rhs_col);
		if (it != build_columns_in_conditions.end()) {
			// it's in join conditions
			rhs_output_columns.col_idxs.push_back(it->second);
		} else {
			// check if already in payload (from predicate)
			auto layout_it = build_input_to_layout.find(rhs_col_with_offset);
			if (layout_it != build_input_to_layout.end()) {
				rhs_output_columns.col_idxs.push_back(layout_it->second);
			} else {
				// new column - add to payload
				idx_t layout_pos = condition_types.size() + payload_columns.col_idxs.size();
				payload_columns.col_idxs.push_back(rhs_col);
				payload_columns.col_types.push_back(rhs_col_type);
				rhs_output_columns.col_idxs.push_back(layout_pos);
			}
		}
		rhs_output_columns.col_types.push_back(rhs_col_type);
	}

	if (residual_info) {
		residual_info->build_input_to_layout_map = std::move(build_input_to_layout);
	}
}

void PhysicalHashJoin::MapResidualBuildColumns(const vector<LogicalType> &lhs_input_types,
                                               const vector<LogicalType> &rhs_input_types,
                                               const vector<bool> &rhs_input_not_null, const vector<idx_t> &build_cols,
                                               const unordered_map<idx_t, idx_t> &build_columns_in_conditions,
                                               unordered_map<idx_t, idx_t> &build_input_to_layout) {
	if (!residual_info) {
		return;
	}

	for (auto rhs_idx_with_offset : build_cols) {
		idx_t rhs_idx = rhs_idx_with_offset - lhs_input_types.size();
		residual_info->build_input_not_null_map[rhs_idx_with_offset] =
		    rhs_idx < rhs_input_not_null.size() && rhs_input_not_null[rhs_idx];
		auto it = build_columns_in_conditions.find(rhs_idx);

		if (it != build_columns_in_conditions.end()) {
			// column IS in conditions
			build_input_to_layout[rhs_idx_with_offset] = it->second;
		} else {
			// column NOT in conditions - add to payload
			idx_t layout_pos = condition_types.size() + payload_columns.col_idxs.size();
			build_input_to_layout[rhs_idx_with_offset] = layout_pos;
			payload_columns.col_idxs.push_back(rhs_idx);
			payload_columns.col_types.push_back(rhs_input_types[rhs_idx]);
		}
	}
}

//===--------------------------------------------------------------------===//
// Sink
//===--------------------------------------------------------------------===//

//! Synchronisation state for the first-chunk publication of the TupleDataLayout: the canonical layout
//! shared by all per-thread JHTs, plus the per-column decision on whether to narrow the row-store slot.
struct LayoutGate {
	//! Recreated by Reset(): the flag must be re-armed for the next recursive CTE iteration
	unique_ptr<OnceFlag> publish_once = make_uniq<OnceFlag>();
	//! Set once layout_ptr and dict_info are published, for readers outside the publishing CallOnce (the execution
	//! contract plans against the published layout)
	atomic<bool> published {false};
	shared_ptr<TupleDataLayout> layout_ptr;
	//! Per narrowed build column: slot width, owned dictionary (+ NULL slot) and upstream dictionary id; shared by all
	//! threads, nullptr when no column is narrowed
	shared_ptr<const DictSurvivingInfo> dict_info;

	void Reset() {
		publish_once = make_uniq<OnceFlag>();
		published.store(false, std::memory_order_release);
		layout_ptr.reset();
		dict_info.reset();
	}
};

static idx_t GetBuildSpaceRequirement(ClientContext &context, const JoinHashTable &ht, idx_t num_threads);

class HashJoinGlobalSinkState : public GlobalSinkState {
public:
	HashJoinGlobalSinkState(const PhysicalHashJoin &op_p, ClientContext &context_p)
	    : context(context_p), op(op_p), num_threads(TaskScheduler::GetScheduler(context).NumberOfThreads()),
	      temporary_memory_state(TemporaryMemoryManager::Get(context.GetContext()).Register(context.GetContext())),
	      finalized(false), active_local_states(0), total_size(0), max_partition_size(0), max_partition_count(0),
	      probe_side_requirement(0), scanned_data(false) {
		// Start with sixteen partitions; a repartition derives its fanout from the local tables' radix bits
		hash_table = op.InitializeHashTable(context, 4);
		// Reserve the initial partition buffers before upstream hash tables are finalized.
		auto minimum_reservation = MinValue(temporary_memory_state->GetMinimumReservation(),
		                                    GetBuildSpaceRequirement(context, *hash_table, num_threads));
		temporary_memory_state->SetMinimumReservation(minimum_reservation);
		temporary_memory_state->SetRemainingSize(minimum_reservation);
		temporary_memory_state->UpdateReservation(context.GetContext());

		// Set probe types
		probe_types = op.children[0].get().GetTypes();
		probe_types.emplace_back(LogicalType::HASH);

		InitializePerExecutionState(context);
	}

	//! Establishes the per-execution decisions, both at construction and at a recursive iteration reset:
	//! filter-pushdown participation and the sink bloom filter.
	void InitializePerExecutionState(ClientContext &context, shared_ptr<BloomFilter> recycled_filter = nullptr) {
		external = Settings::Get<DebugForceExternalSetting>(context);
		global_filter_state.reset();
		if (op.filter_pushdown) {
			global_filter_state = op.filter_pushdown->GetGlobalState(context, op);
		}
		JoinFilterPushdownInfo::InitializeBloomFilters(context, op, *hash_table, std::move(recycled_filter));
	}

	~HashJoinGlobalSinkState() override {
		DUCKDB_LOG(context, PhysicalOperatorLogType, op, "PhysicalHashJoin", "GetData",
		           {{"total_probe_matches", to_string(hash_table->GetTotalProbeMatches())}});
	}

	void ScheduleFinalize(Pipeline &pipeline, Event &event);
	void InitializeProbeSpill();
	void UpdateProbeSideRequirement();
	//! First-chunk election: build the canonical layout (with per-column slot narrowing) and publish it.
	//! Idempotent and safe to call concurrently; only the first thread runs the slow path.
	void PublishLayoutIfFirst(class HashJoinLocalSinkState &lstate, DataChunk &payload_chunk);

	bool SupportsReuse() const override {
		return true;
	}

	void Reset(ClientContext &context) override {
		// Keep the previous iteration's bloom filter so its allocation can be reused.
		auto recycled_bloom_filter = hash_table->HasSingleEqualityKey() ? hash_table->GetBloomFilter(0) : nullptr;
		// Use single-partition mode on subsequent iterations to avoid 16-partition overhead for small joins.
		hash_table->ResetForNewIterationSinglePartition();
		finalized = false;
		active_local_states = 0;
		total_size = 0;
		max_partition_size = 0;
		max_partition_count = 0;
		probe_side_requirement = 0;
		local_hash_tables.clear();
		owned_local_hash_tables.clear();
		probe_spill.reset();
		scanned_data = false;
		preserve_build_for_reuse = false;
		temporary_memory_state->SetZero();
		keep_local_hash_tables = true;
		InitializePerExecutionState(context, std::move(recycled_bloom_filter));
		// The next iteration's first chunk publishes the layout afresh: the rerun build may deliver a different
		// dictionary (or none), so neither a narrowed slot nor the dictionary it indexes into can be carried over.
		// ResetForNewIterationSinglePartition returned the global JHT to the unpublished state accordingly.
		layout_gate.Reset();
		GlobalSinkState::Reset(context);
	}

public:
	ClientContext &context;
	const PhysicalHashJoin &op;

	const idx_t num_threads;
	//! Temporary memory state for managing this operator's memory usage
	unique_ptr<TemporaryMemoryState> temporary_memory_state;

	//! Global HT used by the join
	unique_ptr<JoinHashTable> hash_table;
	//! Whether or not the hash table has been finalized
	bool finalized;
	//! The number of active local states
	atomic<idx_t> active_local_states;

	//! The memory available to the hash table: the reservation minus what partitioning the probe side requires.
	//! A capped reservation may be smaller than the spill-buffer estimate; zero streams one partition at a time.
	void UpdateInMemoryBuildSize(idx_t size) {
		total_size = size;
		temporary_memory_state->SetMinimumReservation(size);
		temporary_memory_state->SetRemainingSizeAndUpdateReservation(context.GetContext(), size);
		DUCKDB_LOG(
		    context, PhysicalOperatorLogType, op, "PhysicalHashJoin", "BuildReservation",
		    {{"build_size", to_string(size)}, {"reservation", to_string(temporary_memory_state->GetReservation())}});
	}

	idx_t GetMaxExternalHTSize() const {
		const auto reservation = temporary_memory_state->GetReservation();
		const auto retained_size = probe_side_requirement + hash_table->GetRetainedDictionarySize();
		return reservation > retained_size ? reservation - retained_size : 0;
	}

	idx_t GetMaxInMemoryHTSize() const {
		// The external minimum reservation can exceed the memory limit.
		return MinValue(temporary_memory_state->GetReservation(),
		                BufferManager::GetBufferManager(context).GetMaxMemory());
	}

	//! Whether we are doing an external + some sizes
	bool external;
	idx_t total_size;
	idx_t max_partition_size;
	idx_t max_partition_count;
	idx_t probe_side_requirement;

	//! Hash tables built by each thread (owned by the corresponding local sink states)
	vector<reference<JoinHashTable>> local_hash_tables;
	//! Local hash tables whose ownership has been transferred during the normal one-shot finalize path
	vector<unique_ptr<JoinHashTable>> owned_local_hash_tables;

	//! Excess probe data gathered during Sink
	vector<LogicalType> probe_types;
	unique_ptr<JoinHashTable::ProbeSpill> probe_spill;

	//! Whether or not we have started scanning data using GetData
	atomic<bool> scanned_data;
	//! Preserve the finalized build-side state across recursive CTE iterations
	bool preserve_build_for_reuse = false;

	unique_ptr<JoinFilterGlobalState> global_filter_state;
	bool keep_local_hash_tables = false;

	//! Coordinates first-chunk publication of the TupleDataLayout across parallel sinks.
	LayoutGate layout_gate;
};

//! Prove stability for this output lane, not for unrelated columns or already-materialized ancestors.
static bool OutputPreservesGlobalDictionary(const PhysicalOperator &op, idx_t column) {
	if (column >= op.GetTypes().size()) {
		return false;
	}
	switch (op.type) {
	case PhysicalOperatorType::PROJECTION: {
		const auto &expr = *op.Cast<PhysicalProjection>().select_list[column];
		return expr.GetExpressionClass() == ExpressionClass::BOUND_REF &&
		       OutputPreservesGlobalDictionary(op.children[0], expr.Cast<BoundReferenceExpression>().Index());
	}
	case PhysicalOperatorType::FILTER:
	case PhysicalOperatorType::STREAMING_LIMIT:
	case PhysicalOperatorType::STREAMING_SAMPLE:
		return OutputPreservesGlobalDictionary(op.children[0], column);
	case PhysicalOperatorType::LEFT_DELIM_JOIN:
	case PhysicalOperatorType::RIGHT_DELIM_JOIN:
		return OutputPreservesGlobalDictionary(op.Cast<PhysicalDelimJoin>().join, column);
	case PhysicalOperatorType::HASH_JOIN: {
		const auto &join = op.Cast<PhysicalHashJoin>();
		if (!join.sink_state) {
			return false;
		}
		const auto &state = join.sink_state->Cast<HashJoinGlobalSinkState>();
		if (!state.finalized) {
			return false;
		}
		const auto left_count = join.lhs_output_columns.col_types.size();
		if (column < left_count) {
			// Only probe lanes can become NULL-filled or be replayed flat from spill storage.
			return !IsRightOuterJoin(join.join_type) && !state.external &&
			       OutputPreservesGlobalDictionary(join.children[0], join.lhs_output_columns.col_idxs[column]);
		}
		const auto rhs_column = column - left_count;
		// Finalized RHS producers own their dictionaries independently of their input encodings.
		return rhs_column < join.rhs_output_columns.col_types.size() &&
		       state.hash_table->RHSOutputIsGlobalDictionary(rhs_column);
	}
	case PhysicalOperatorType::NESTED_LOOP_JOIN: {
		const auto &join = op.Cast<PhysicalJoin>();
		return !IsRightOuterJoin(join.join_type) && column < op.children[0].get().GetTypes().size() &&
		       OutputPreservesGlobalDictionary(op.children[0], column);
	}
	default:
		// Materialization, multi-source streams and unknown transformations do not preserve this promise.
		return false;
	}
}

class HashJoinLocalSinkState : public LocalSinkState {
public:
	HashJoinLocalSinkState(const PhysicalHashJoin &op, ClientContext &context, HashJoinGlobalSinkState &gstate)
	    : op(op), join_key_executor(context) {
		auto &allocator = BufferAllocator::Get(context);

		for (auto &cond : op.conditions) {
			join_key_executor.AddExpression(cond.GetRHS());
		}
		join_keys.Initialize(allocator, op.condition_types);

		if (!op.payload_columns.col_types.empty()) {
			payload_chunk.InitializeEmpty(op.payload_columns.col_types);
		}

		hash_table = op.InitializeHashTable(context, gstate.hash_table->GetRadixBits());
		// All threads share these filters; insertion uses atomic updates.
		hash_table->ShareBuildBloomFilters(*gstate.hash_table);
		// sink_collection exists only after the layout is published on the first build chunk, so
		// InitializeAppendState runs lazily inside Sink (or the execution-region build binding).
		keep_hash_table = gstate.keep_local_hash_tables;

		gstate.active_local_states++;

		if (gstate.global_filter_state) {
			local_filter_state = op.filter_pushdown->GetLocalState(*gstate.global_filter_state);
		}
	}

public:
	const PhysicalHashJoin &op;
	PartitionedTupleDataAppendState append_state;
	//! True once InitializeAppendState has been called against the published sink_collection
	bool append_state_initialised = false;

	ExpressionExecutor join_key_executor;
	DataChunk join_keys;

	DataChunk payload_chunk;

	//! Thread-local HT
	unique_ptr<JoinHashTable> hash_table;
	bool keep_hash_table = false;

	unique_ptr<JoinFilterLocalState> local_filter_state;

	bool SupportsReuse() const override {
		return true;
	}

	void Reset(ExecutionContext &context, GlobalSinkState &gstate_p) override {
		auto &gstate = gstate_p.Cast<HashJoinGlobalSinkState>();
		join_keys.Reset();
		payload_chunk.Reset();
		if (hash_table) {
			// Drop the row data and the layout: the next iteration's first chunk republishes it, and Sink then
			// reruns the lazy per-thread setup (FinishInitWithLayout + InitializeAppendState) against it.
			hash_table->ResetForNewIterationSinglePartition();
		} else {
			// HT was moved into gstate during a Combine that did not keep local hash tables. Rebuild against the
			// global radix_bits so partition counts stay consistent in PrepareFinalize.
			hash_table = op.InitializeHashTable(context.client, gstate.hash_table->GetRadixBits());
		}
		append_state_initialised = false;
		// The global state resets before any local one, so these filters belong to the new iteration.
		hash_table->ShareBuildBloomFilters(*gstate.hash_table);
		keep_hash_table = gstate.keep_local_hash_tables;
		gstate.active_local_states++;
		if (gstate.global_filter_state) {
			local_filter_state = op.filter_pushdown->GetLocalState(*gstate.global_filter_state);
		} else {
			local_filter_state.reset();
		}
	}
};

//! Build the row layout [conditions, build payload, (found flag), hash], narrowing a payload column to its
//! dict-index slot when dict_info narrows it. Shared by publisher and empty-input fallback to avoid drift.
static shared_ptr<TupleDataLayout> BuildJoinLayout(const vector<LogicalType> &cond_types,
                                                   const vector<LogicalType> &build_types, JoinType join_type,
                                                   optional_ptr<const DictSurvivingInfo> dict_info) {
	return JoinHashTable::BuildRowLayout(cond_types, build_types, join_type,
	                                     DictSurvivingInfo::IndexWidths(dict_info, build_types.size()));
}

//! Join-level gather compatibility; publication proves dictionary stability separately for each payload column.
static bool CanUseDictSurvivingJoin(const PhysicalHashJoin &op) {
	// external is safe here: the dictionary is an in-memory self-owned copy and the index is a plain row-store
	// column, so a spill/repartition preserves both (unlike the pointer-embedding dict-emission/compressed-probe paths)
	if (op.rhs_output_columns.col_types.empty()) {
		return false;
	}
	return true;
}

vector<uint8_t> PhysicalHashJoin::GetPublishedBuildDictIndexWidths() const {
	if (!sink_state) {
		return {};
	}
	auto &gstate = sink_state->Cast<HashJoinGlobalSinkState>();
	if (!gstate.layout_gate.published.load(std::memory_order_acquire)) {
		return {};
	}
	return DictSurvivingInfo::IndexWidths(gstate.layout_gate.dict_info, gstate.hash_table->build_types.size());
}

void HashJoinGlobalSinkState::PublishLayoutIfFirst(HashJoinLocalSinkState &lstate, DataChunk &payload_chunk) {
	CallOnce(*layout_gate.publish_once, [&] {
		const auto &cond_types = lstate.hash_table->condition_types;
		const auto &build_types = lstate.hash_table->build_types;

		shared_ptr<const DictSurvivingInfo> dict_info;
		if (CanUseDictSurvivingJoin(op)) {
			// Per-column width decision lives on the JHT (GetDictSurvivingIndexWidth); feed it each arriving vector.
			// The dictionary a narrowed slot indexes into is created here, once, and handed to every thread with the
			// layout: a later chunk may carry no dictionary at all (NULL-only), so no thread can pin it lazily.
			// Each narrowed lane must also be proven to keep that dictionary on every chunk.
			DictSurvivingInfo info;
			info.columns.resize(build_types.size());
			for (idx_t col = 0; col < MinValue<idx_t>(build_types.size(), payload_chunk.ColumnCount()); col++) {
				auto &incoming = payload_chunk.data[col];
				const auto index_width = lstate.hash_table->GetDictSurvivingIndexWidth(col, incoming);
				if (index_width != 0 &&
				    OutputPreservesGlobalDictionary(op.children[1], op.payload_columns.col_idxs[col])) {
					info.columns[col] = JoinHashTable::CreateDictSurvivingColumn(incoming, index_width);
				}
			}
			if (info.Any()) {
				dict_info = make_shared_ptr<DictSurvivingInfo>(std::move(info));
			}
		}

		auto layout = BuildJoinLayout(cond_types, build_types, lstate.hash_table->join_type, dict_info.get());
		// global HT receives the same layout so Merge/Combine and finalize-time scans operate against it
		if (hash_table && !hash_table->IsLayoutFinalized()) {
			hash_table->FinishInitWithLayout(layout, dict_info);
		}
		layout_gate.layout_ptr = std::move(layout);
		layout_gate.dict_info = std::move(dict_info);
		layout_gate.published.store(true, std::memory_order_release);
	});
}

//! Lazy per-thread sink setup against the published layout. Shared by the interpreted Sink and the execution-region
//! build binding so both paths publish and attach to the same canonical layout.
static void InitializeHashJoinSinkAppendState(HashJoinGlobalSinkState &gstate, HashJoinLocalSinkState &lstate,
                                              DataChunk &payload_chunk) {
	// first-chunk: publish the canonical layout against the actually-arriving vector types
	gstate.PublishLayoutIfFirst(lstate, payload_chunk);
	if (lstate.append_state_initialised) {
		return;
	}
	lstate.hash_table->FinishInitWithLayout(gstate.layout_gate.layout_ptr, gstate.layout_gate.dict_info);
	lstate.hash_table->GetSinkCollection().InitializeAppendState(lstate.append_state);
	lstate.append_state_initialised = true;
}

unique_ptr<JoinHashTable> PhysicalHashJoin::InitializeHashTable(ClientContext &context,
                                                                const idx_t initial_radix_bits) const {
	auto result =
	    make_uniq<JoinHashTable>(context, *this, conditions, payload_columns.col_types, join_type, initial_radix_bits,
	                             rhs_output_columns.col_idxs, residual_info ? residual_info->Copy() : nullptr,
	                             predicate ? predicate.get() : nullptr, lhs_output_in_probe);

	if (!delim_types.empty() && join_type == JoinType::MARK) {
		// correlated MARK join
		if (delim_types.size() + 1 == conditions.size()) {
			// the correlated MARK join has one more condition than the amount of correlated columns
			// this is the case in a correlated ANY() expression
			// in this case we need to keep track of additional entries, namely:
			// - (1) the total amount of elements per group
			// - (2) the amount of non-null elements per group
			// we need these to correctly deal with the cases of either:
			// - (1) the group being empty [in which case the result is always false, even if the comparison is NULL]
			// - (2) the group containing a NULL value [in which case FALSE becomes NULL]
			auto &info = result->mark_join_info;

			vector<LogicalType> delim_payload_types;
			vector<AggregateObject> correlated_aggregates;
			unique_ptr<BoundAggregateExpression> aggr;

			// jury-rigging the GroupedAggregateHashTable
			// we need a count_star and a count to get counts with and without NULLs

			FunctionBinder function_binder(context);
			aggr = function_binder.BindAggregateFunction(GetBuiltinAggregateFunction(context, CountStarFun::Name, {}),
			                                             {}, nullptr, AggregateType::NON_DISTINCT);
			correlated_aggregates.emplace_back(*aggr);
			delim_payload_types.push_back(aggr->GetReturnType());
			info.correlated_aggregates.push_back(std::move(aggr));

			auto count_fun = GetBuiltinAggregateFunction(context, CountFun::Name, {LogicalType::BIGINT});
			vector<unique_ptr<Expression>> children;
			// this is a dummy but we need it to make the hash table understand whats going on
			children.push_back(make_uniq_base<Expression, BoundReferenceExpression>(count_fun->GetReturnType(), 0U));
			aggr = function_binder.BindAggregateFunction(count_fun, std::move(children), nullptr,
			                                             AggregateType::NON_DISTINCT);
			correlated_aggregates.emplace_back(*aggr);
			delim_payload_types.push_back(aggr->GetReturnType());
			info.correlated_aggregates.push_back(std::move(aggr));

			auto &allocator = BufferAllocator::Get(context);
			info.correlated_counts = make_uniq<GroupedAggregateHashTable>(
			    context, allocator, delim_types, delim_payload_types, std::move(correlated_aggregates));
			info.correlated_types = delim_types;
			info.group_chunk.InitializeEmpty(delim_types);
			info.result_chunk.Initialize(allocator, delim_payload_types);
		}
	}
	const bool has_row_equality =
	    conditions.size() > 1 ||
	    (conditions.size() == 1 && conditions[0].GetLHS().GetReturnType().id() == LogicalTypeId::TUPLE);
	if (delim_types.empty() && join_type == JoinType::MARK && has_row_equality) {
		bool all_equal = true;
		for (auto &condition : conditions) {
			all_equal = all_equal && condition.GetComparisonType() == ExpressionType::COMPARE_EQUAL;
		}
		if (all_equal) {
			result->InitializeUncorrelatedMarkJoin();
		}
	}
	return result;
}

unique_ptr<GlobalSinkState> PhysicalHashJoin::GetGlobalSinkState(ClientContext &context) const {
	return make_uniq<HashJoinGlobalSinkState>(*this, context);
}

unique_ptr<LocalSinkState> PhysicalHashJoin::GetLocalSinkState(ExecutionContext &context) const {
	auto &gstate = sink_state->Cast<HashJoinGlobalSinkState>();
	return make_uniq<HashJoinLocalSinkState>(*this, context.client, gstate);
}

void PhysicalHashJoin::SetPreserveBuildForRecursiveReuse(bool preserve) const {
	if (!sink_state) {
		return;
	}
	auto &state = sink_state->Cast<HashJoinGlobalSinkState>();
	state.preserve_build_for_reuse = preserve;
	if (preserve) {
		state.scanned_data = false;
	}
}

bool PhysicalHashJoin::CanPreserveBuildForRecursiveReuse() const {
	if (!sink_state) {
		return false;
	}
	auto &state = sink_state->Cast<HashJoinGlobalSinkState>();
	return state.preserve_build_for_reuse && !state.external;
}

//! Consumes the referenced key and payload chunks. Shared by the interpreted Sink and the execution-region build sink.
static void SinkHashJoinBuildChunk(HashJoinGlobalSinkState &gstate, HashJoinLocalSinkState &lstate) {
	if (lstate.local_filter_state) {
		lstate.op.filter_pushdown->Sink(lstate.join_keys, *lstate.local_filter_state);
	}
	InitializeHashJoinSinkAppendState(gstate, lstate, lstate.payload_chunk);
	lstate.hash_table->Build(lstate.append_state, lstate.join_keys, lstate.payload_chunk);
}

SinkResultType PhysicalHashJoin::Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const {
	auto &gstate = input.global_state.Cast<HashJoinGlobalSinkState>();
	auto &lstate = input.local_state.Cast<HashJoinLocalSinkState>();

	// resolve the join keys for the right chunk
	lstate.join_keys.Reset();
	lstate.join_key_executor.Execute(chunk, lstate.join_keys);

	if (lstate.local_filter_state) {
		filter_pushdown->Sink(lstate.join_keys, *lstate.local_filter_state);
	}

	if (payload_columns.col_types.empty()) { // there are only keys: place an empty chunk in the payload
		lstate.payload_chunk.SetChildCardinality(chunk.size());
	} else { // there are payload columns
		lstate.payload_chunk.ReferenceColumns(chunk, payload_columns.col_idxs);
	}

	SinkHashJoinBuildChunk(gstate, lstate);
	return SinkResultType::NEED_MORE_INPUT;
}

static bool BindExecutionHashJoinBuildColumns(const ExecutionRegionHashJoinInfo &sink_info, DataChunk &chunk,
                                              ExecutionHashJoinBuildBinding &build, string &blocker) {
	auto &contract = sink_info.contract;
	if (!contract.present) {
		blocker = "hash-join-build-native-runtime-missing-contract";
		return false;
	}
	if (contract.native_build_contract.status != ExecutionRegionStateContractStatus::READY) {
		blocker = contract.native_build_contract.blocker.empty() ? "hash-join-build-native-runtime-contract-not-ready"
		                                                         : contract.native_build_contract.blocker;
		return false;
	}
	if (!contract.build_sink_shape_ready) {
		blocker = contract.build_sink_shape_blocker.empty() ? "hash-join-build-native-runtime-sink-shape-not-ready"
		                                                    : contract.build_sink_shape_blocker;
		return false;
	}
	if (sink_info.keys.size() != contract.condition_count) {
		blocker = "hash-join-build-native-runtime-key-count-mismatch";
		return false;
	}
	for (auto &key : sink_info.keys) {
		if (!key.supported_reference) {
			blocker = key.reason.empty() ? "hash-join-build-native-runtime-key-not-reference" : key.reason;
			return false;
		}
		if (key.input_index >= chunk.ColumnCount()) {
			blocker = "hash-join-build-native-runtime-key-input-out-of-range";
			return false;
		}
		build.key_input_indices.push_back(NumericCast<column_t>(key.input_index));
		build.key_types.push_back(key.type);
	}
	if (contract.payload_column_indices.size() != contract.payload_types.size()) {
		blocker = "hash-join-build-native-runtime-payload-contract-mismatch";
		return false;
	}
	for (idx_t payload_idx = 0; payload_idx < contract.payload_column_indices.size(); payload_idx++) {
		auto input_index = contract.payload_column_indices[payload_idx];
		if (input_index >= chunk.ColumnCount()) {
			blocker = "hash-join-build-native-runtime-payload-input-out-of-range";
			return false;
		}
		build.payload_input_indices.push_back(NumericCast<column_t>(input_index));
		build.payload_types.push_back(contract.payload_types[payload_idx]);
	}
	return true;
}

bool ExecutionBindHashJoinBuild(ExecutionContext &context, OperatorSinkInput &input, DataChunk &chunk,
                                const ExecutionRegionHashJoinInfo &sink_info, ExecutionSinkBinding &binding) {
	(void)context;
	binding = ExecutionSinkBinding();
	binding.kind = ExecutionRegionSinkKind::HASH_JOIN_BUILD;

	auto &gstate = input.global_state.Cast<HashJoinGlobalSinkState>();
	auto &lstate = input.local_state.Cast<HashJoinLocalSinkState>();
	auto &build = binding.hash_join_build;
	string blocker;
	if (!BindExecutionHashJoinBuildColumns(sink_info, chunk, build, blocker)) {
		binding.blocker = std::move(blocker);
		build.blocker = binding.blocker;
		return false;
	}
	if (!lstate.hash_table) {
		binding.blocker = "hash-join-build-native-runtime-missing-local-hash-table";
		build.blocker = binding.blocker;
		return false;
	}
	if (!lstate.join_keys.ColumnCount()) {
		binding.blocker = "hash-join-build-native-runtime-missing-key-chunk";
		build.blocker = binding.blocker;
		return false;
	}
	if (lstate.join_keys.ColumnCount() != build.key_input_indices.size()) {
		binding.blocker = "hash-join-build-native-runtime-key-chunk-count-mismatch";
		build.blocker = binding.blocker;
		return false;
	}
	if (lstate.payload_chunk.ColumnCount() != build.payload_input_indices.size()) {
		binding.blocker = "hash-join-build-native-runtime-payload-chunk-count-mismatch";
		build.blocker = binding.blocker;
		return false;
	}
	if (gstate.global_filter_state && !lstate.local_filter_state) {
		binding.blocker = "hash-join-build-native-runtime-missing-local-filter-state";
		build.blocker = binding.blocker;
		return false;
	}
	// The row layout is published on the first build chunk. The compiled sink appends through the bound
	// append state, so attach to the published layout here, exactly as the interpreted Sink does.
	if (build.payload_input_indices.empty()) {
		lstate.payload_chunk.SetChildCardinality(chunk.size());
	} else {
		lstate.payload_chunk.ReferenceColumns(chunk, build.payload_input_indices);
	}
	InitializeHashJoinSinkAppendState(gstate, lstate, lstate.payload_chunk);

	binding.ready = true;
	binding.blocker.clear();
	build.ready = true;
	build.hash_table = lstate.hash_table.get();
	build.append_state = &lstate.append_state;
	build.join_keys = &lstate.join_keys;
	build.payload_chunk = &lstate.payload_chunk;
	build.global_state = &gstate;
	build.local_state = &lstate;
	build.blocker.clear();
	return true;
}

static void AssertExecutionHashJoinBuildReady(const ExecutionHashJoinBuildBinding &binding) {
	if (!binding.ready || !binding.hash_table || !binding.append_state || !binding.join_keys ||
	    !binding.payload_chunk || !binding.global_state || !binding.local_state) {
		throw InternalException("execution native hash join build sink requires a bound hash join build state");
	}
	if (binding.join_keys->ColumnCount() != binding.key_input_indices.size()) {
		throw InternalException("execution native hash join build key count mismatch");
	}
	if (binding.payload_chunk->ColumnCount() != binding.payload_input_indices.size()) {
		throw InternalException("execution native hash join build payload count mismatch");
	}
}

void ExecutionHashJoinBuildReferenceKeys(const ExecutionHashJoinBuildBinding &binding, DataChunk &input) {
	AssertExecutionHashJoinBuildReady(binding);
	binding.join_keys->ReferenceColumns(input, binding.key_input_indices);
}

void ExecutionHashJoinBuildReferencePayload(const ExecutionHashJoinBuildBinding &binding, DataChunk &input) {
	AssertExecutionHashJoinBuildReady(binding);
	if (binding.payload_input_indices.empty()) {
		binding.payload_chunk->SetChildCardinality(input.size());
		return;
	}
	binding.payload_chunk->ReferenceColumns(input, binding.payload_input_indices);
}

void ExecutionHashJoinBuildSink(const ExecutionHashJoinBuildBinding &binding) {
	AssertExecutionHashJoinBuildReady(binding);
	SinkHashJoinBuildChunk(binding.global_state->Cast<HashJoinGlobalSinkState>(),
	                       binding.local_state->Cast<HashJoinLocalSinkState>());
}

SinkCombineResultType PhysicalHashJoin::Combine(ExecutionContext &context, OperatorSinkCombineInput &input) const {
	auto &gstate = input.global_state.Cast<HashJoinGlobalSinkState>();
	auto &lstate = input.local_state.Cast<HashJoinLocalSinkState>();

	// Under deferred layout, a thread that never received a Sink chunk has no sink_collection to flush
	const bool has_layout = lstate.append_state_initialised;
	if (has_layout) {
		lstate.hash_table->GetSinkCollection().FlushAppendState(lstate.append_state);
	}
	annotated_lock_guard<annotated_mutex> guard(gstate.lock);
	if (!has_layout) {
		// nothing to merge — drop the empty thread-local hash table
		gstate.active_local_states--;
	} else if (lstate.keep_hash_table) {
		gstate.local_hash_tables.push_back(*lstate.hash_table);
	} else {
		gstate.owned_local_hash_tables.push_back(std::move(lstate.hash_table));
		gstate.local_hash_tables.push_back(*gstate.owned_local_hash_tables.back());
	}
	if (gstate.local_hash_tables.size() == gstate.active_local_states) {
		// Set to 0 until PrepareFinalize
		gstate.temporary_memory_state->SetZero();
	}

	auto &client_profiler = QueryProfiler::Get(context.client);
	context.thread.profiler.Flush(*this);
	client_profiler.Flush(context.thread.profiler);
	if (lstate.local_filter_state) {
		filter_pushdown->Combine(*gstate.global_filter_state, *lstate.local_filter_state);
	}

	return SinkCombineResultType::FINISHED;
}

//===--------------------------------------------------------------------===//
// Finalize
//===--------------------------------------------------------------------===//

struct HashJoinBuildConfig {
	static constexpr idx_t PARALLEL_CONSTRUCT_THRESHOLD = 1048576;
	static constexpr idx_t SMALL_PARALLEL_CONSTRUCT_THRESHOLD = 65536;
	static constexpr idx_t SMALL_PARALLEL_MIN_THREADS = 4;
	static constexpr double SKEW_SINGLE_THREADED_THRESHOLD = 0.33;
	static constexpr double SMALL_BUILD_SKEW_THRESHOLD = 0.20;
};

//! If the data is very skewed (many of the exact same key), our finalize will become slow,
//! due to completely slamming the same atomic using compare-and-swaps.
//! We can detect this because we partition the data, and go for a single-threaded finalize instead.
static bool KeysAreSkewed(const HashJoinGlobalSinkState &sink,
                          double threshold = HashJoinBuildConfig::SKEW_SINGLE_THREADED_THRESHOLD) {
	const auto max_partition_ht_size =
	    sink.max_partition_size + sink.hash_table->PointerTableSize(sink.max_partition_count);
	const auto skew = static_cast<double>(max_partition_ht_size) / static_cast<double>(sink.total_size);
	return skew > threshold;
}

//! If we have only one thread, always finalize single-threaded. Otherwise, we finalize in parallel if we
//! have at least 1M rows, an unskewed medium input with enough threads, or want to verify parallelism.
static bool FinalizeSingleThreaded(const HashJoinGlobalSinkState &sink) {
	// if only one thread, finalize single-threaded
	const auto num_threads = NumericCast<idx_t>(sink.num_threads);
	if (num_threads == 1) {
		return true;
	}

	// if we want to verify parallelism, finalize parallel
	if (ClientConfig::GetConfig(sink.context).verify_parallelism) {
		return false;
	}

	const auto &ht = *sink.hash_table;
	if (ht.Count() >= HashJoinBuildConfig::PARALLEL_CONSTRUCT_THRESHOLD) {
		return false;
	}
	if (num_threads < HashJoinBuildConfig::SMALL_PARALLEL_MIN_THREADS ||
	    ht.Count() < HashJoinBuildConfig::SMALL_PARALLEL_CONSTRUCT_THRESHOLD) {
		return true;
	}
	return KeysAreSkewed(sink, HashJoinBuildConfig::SMALL_BUILD_SKEW_THRESHOLD);
}

static idx_t GetTupleWidth(const vector<LogicalType> &types, bool &all_constant) {
	TupleDataLayout layout;
	layout.Initialize(types, TupleDataValidityType::CAN_HAVE_NULL_VALUES);
	all_constant = layout.AllConstant();
	return layout.GetRowWidth();
}

static idx_t GetPartitioningSpaceRequirement(ClientContext &context, const vector<LogicalType> &types,
                                             const idx_t radix_bits, const idx_t num_threads) {
	auto &buffer_manager = BufferManager::GetBufferManager(context);
	bool all_constant;
	idx_t tuple_width = GetTupleWidth(types, all_constant);

	if (tuple_width == 0) {
		throw InternalException("GetPartitioningSpaceRequirement: tuple width should not be 0");
	}

	auto tuples_per_block = MaxValue<idx_t>(buffer_manager.GetBlockSize() / tuple_width, 1);
	auto blocks_per_chunk = (STANDARD_VECTOR_SIZE + tuples_per_block) / tuples_per_block + 1;
	if (!all_constant) {
		blocks_per_chunk += 2;
	}
	auto size_per_partition = blocks_per_chunk * buffer_manager.GetBlockAllocSize();
	auto num_partitions = RadixPartitioning::NumberOfPartitions(radix_bits);

	return num_threads * num_partitions * size_per_partition;
}

void HashJoinGlobalSinkState::UpdateProbeSideRequirement() {
	// Estimate the same schema that ProbeSpill stores, including the hash column, before and after repartition.
	probe_side_requirement =
	    GetPartitioningSpaceRequirement(context, probe_types, hash_table->GetRadixBits(), num_threads);
}

static idx_t GetBuildSpaceRequirement(ClientContext &context, const JoinHashTable &ht, idx_t num_threads) {
	auto layout = BuildJoinLayout(ht.condition_types, ht.build_types, ht.join_type, {});
	return GetPartitioningSpaceRequirement(context, layout->GetTypes(), ht.GetRadixBits(), num_threads);
}

void PhysicalHashJoin::PrepareFinalize(ClientContext &context, GlobalSinkState &global_state) const {
	auto &gstate = global_state.Cast<HashJoinGlobalSinkState>();
	// If no Sink chunk ever arrived, the layout was never published. Fall back to a default layout
	// (all columns at their native width) so finalize-time scans can dereference data_collection.
	CallOnce(*gstate.layout_gate.publish_once, [&] {
		const auto &cond_types = gstate.hash_table->condition_types;
		const auto &build_types = gstate.hash_table->build_types;
		// no dict_info => BuildJoinLayout keeps every build column at its native width
		gstate.layout_gate.dict_info.reset();
		auto layout = BuildJoinLayout(cond_types, build_types, gstate.hash_table->join_type, nullptr);
		if (!gstate.hash_table->IsLayoutFinalized()) {
			gstate.hash_table->FinishInitWithLayout(layout);
		}
		gstate.layout_gate.layout_ptr = std::move(layout);
		gstate.layout_gate.published.store(true, std::memory_order_release);
	});
	auto &ht = *gstate.hash_table;

	ht.MergePerfectHashBounds(gstate.local_hash_tables);
	gstate.total_size =
	    ht.GetTotalSize(gstate.local_hash_tables, gstate.max_partition_size, gstate.max_partition_count);
	gstate.UpdateProbeSideRequirement();
	const auto max_partition_ht_size =
	    gstate.max_partition_size + gstate.hash_table->PointerTableSize(gstate.max_partition_count);
	gstate.temporary_memory_state->SetMinimumReservation(max_partition_ht_size + gstate.probe_side_requirement +
	                                                     ht.GetRetainedDictionarySize());

	bool all_constant;
	gstate.temporary_memory_state->SetMaterializationPenalty(GetTupleWidth(gstate.probe_types, all_constant));
	gstate.temporary_memory_state->SetRemainingSize(gstate.total_size);
}

static void ExecuteHashJoinTableInitTask(HashJoinGlobalSinkState &sink, idx_t entry_idx_from, idx_t entry_idx_to) {
	sink.hash_table->InitializePointerTable(entry_idx_from, entry_idx_to);
}

struct PrefixRangeBuildLane {
	JoinHashTable::PrefixRangeBuildStates &GetStates(JoinHashTable &ht) {
		// Allow build workers to initialize different lanes concurrently.
		CallOnce(initialize_once, [&] { states = ht.InitializePrefixRangeBuildState(); });
		return states;
	}

	JoinHashTable::PrefixRangeBuildStates states;
	idx_t task_count = 0;

private:
	OnceFlag initialize_once;
};

struct JoinBuildRange {
	idx_t begin;
	idx_t end;
};

static void ExecuteHashJoinFinalizeTask(HashJoinGlobalSinkState &sink, const JoinBuildRange &chunk_range, bool parallel,
                                        optional_ptr<PrefixRangeBuildLane> prefix_range_lane) {
	optional_ptr<JoinHashTable::PrefixRangeBuildStates> prefix_range_states;
	bool prefix_range_parallel = false;
	if (prefix_range_lane) {
		prefix_range_states = prefix_range_lane->GetStates(*sink.hash_table);
		prefix_range_parallel = prefix_range_lane->task_count > 1;
	}
	sink.hash_table->Finalize(chunk_range.begin, chunk_range.end, parallel, prefix_range_states, prefix_range_parallel);
}

//! Event-owned ranges, consumed near their preferred CPU group before stealing.
class JoinBuildQueue {
public:
	explicit JoinBuildQueue(idx_t partitions) : partitions(partitions), group_count(GetGroupCount()) {
		const auto count = MinValue(partitions, group_count);
		for (idx_t i = 0; i < count; i++) {
			shards.push_back(make_uniq<Shard>());
		}
	}

	void Add(idx_t partition, idx_t begin, idx_t end) {
		D_ASSERT(begin < end);
		shards[partition * shards.size() / partitions]->ranges.push_back({begin, end});
		range_count++;
	}

	idx_t Count() const {
		return range_count;
	}

	idx_t StartShard() const {
		const auto group = (TaskScheduler::GetEstimatedCPUId() / CPUS_PER_GROUP) % group_count;
		return group * shards.size() / group_count;
	}

	bool Next(idx_t start, idx_t &pass, JoinBuildRange &range) {
		for (; pass < shards.size(); pass++) {
			auto &shard = *shards[(start + pass) % shards.size()];
			const auto next = shard.next.fetch_add(1, std::memory_order_relaxed);
			if (next < shard.ranges.size()) {
				range = shard.ranges[next];
				return true;
			}
		}
		return false;
	}

private:
	static constexpr idx_t CPUS_PER_GROUP = 8;

	static idx_t GetGroupCount() {
#ifndef DUCKDB_NO_THREADS
		const idx_t cpus = std::thread::hardware_concurrency();
		return MaxValue<idx_t>(1, (cpus + CPUS_PER_GROUP - 1) / CPUS_PER_GROUP);
#else
		return 1;
#endif
	}

	struct alignas(64) Shard {
		vector<JoinBuildRange> ranges;
		atomic<idx_t> next {0};
	};
	vector<unique_ptr<Shard>> shards;
	const idx_t partitions;
	const idx_t group_count;
	idx_t range_count = 0;
};

class HashJoinTableInitTask : public ExecutorTask {
public:
	HashJoinTableInitTask(shared_ptr<Event> event_p, ClientContext &context, HashJoinGlobalSinkState &sink_p,
	                      const PhysicalOperator &op_p, JoinBuildQueue &queue_p)
	    : ExecutorTask(context, std::move(event_p), op_p), sink(sink_p), queue(queue_p) {
	}

	TaskExecutionResult ExecuteTask(TaskExecutionMode mode) override {
		const auto start = queue.StartShard();
		idx_t pass = 0;
		JoinBuildRange range;
		while (queue.Next(start, pass, range)) {
			sink.context.FastInterruptCheck();
			ExecuteHashJoinTableInitTask(sink, range.begin, range.end);
		}
		event->FinishTask();
		return TaskExecutionResult::TASK_FINISHED;
	}

	string TaskType() const override {
		return "HashJoinTableInitTask";
	}

private:
	HashJoinGlobalSinkState &sink;
	JoinBuildQueue &queue;
};

class HashJoinTableInitEvent : public BasePipelineEvent {
public:
	HashJoinTableInitEvent(Pipeline &pipeline_p, HashJoinGlobalSinkState &sink)
	    : BasePipelineEvent(pipeline_p), sink(sink) {
	}

	HashJoinGlobalSinkState &sink;

public:
	vector<shared_ptr<Task>> GetTasks() {
		auto &ht = *sink.hash_table;
		const auto entry_count = ht.capacity;
		auto &context = pipeline->GetClientContext();
		vector<shared_ptr<Task>> finalize_tasks;
		auto num_threads = NumericCast<idx_t>(sink.num_threads);
		// Aim for four ranges per thread, with a minimum range size.
		const idx_t entries_per_task = MaxValue(entry_count / num_threads / 4, MINIMUM_ENTRIES_PER_TASK);
		// With unshifted buckets, partitions share the entire pointer table.
		const auto partitions = ht.GetBucketShift() ? RadixPartitioning::NumberOfPartitions(ht.GetRadixBits()) : 1;
		queue = make_uniq<JoinBuildQueue>(partitions);
		const auto partition_size = entry_count / partitions;
		for (idx_t partition = 0; partition < partitions; partition++) {
			const auto end = (partition + 1) * partition_size;
			for (idx_t begin = partition * partition_size; begin < end; begin += entries_per_task) {
				queue->Add(partition, begin, MinValue(begin + entries_per_task, end));
			}
		}
		const auto tasks = MinValue<idx_t>(queue->Count(), sink.num_threads);
		for (idx_t i = 0; i < tasks; i++) {
			finalize_tasks.push_back(
			    make_uniq<HashJoinTableInitTask>(shared_from_this(), context, sink, sink.op, *queue));
		}
		return finalize_tasks;
	}

	void ExecuteDirectly() {
		ExecuteHashJoinTableInitTask(sink, 0U, sink.hash_table->capacity);
	}

	void Schedule() override {
		SetTasks(GetTasks());
	}
	static constexpr const idx_t MINIMUM_ENTRIES_PER_TASK = 131072;

private:
	unique_ptr<JoinBuildQueue> queue;
};

class HashJoinFinalizeTask : public ExecutorTask {
public:
	HashJoinFinalizeTask(HashJoinGlobalSinkState &sink_p, shared_ptr<Event> event, JoinBuildQueue &queue_p,
	                     bool parallel_p, optional_ptr<PrefixRangeBuildLane> prefix_range_lane_p = nullptr)
	    : ExecutorTask(sink_p.context, std::move(event), sink_p.op), sink(sink_p), parallel(parallel_p),
	      prefix_range_lane(prefix_range_lane_p), queue(queue_p) {
	}

	TaskExecutionResult ExecuteTask(TaskExecutionMode mode) override {
		const auto start = queue.StartShard();
		idx_t pass = 0;
		JoinBuildRange range;
		while (queue.Next(start, pass, range)) {
			sink.context.FastInterruptCheck();
			ExecuteHashJoinFinalizeTask(sink, range, parallel, prefix_range_lane);
		}
		event->FinishTask();
		return TaskExecutionResult::TASK_FINISHED;
	}
	string TaskType() const override {
		return "HashJoinFinalizeTask";
	}

private:
	HashJoinGlobalSinkState &sink;
	bool parallel;
	optional_ptr<PrefixRangeBuildLane> prefix_range_lane;
	JoinBuildQueue &queue;
};

class HashJoinFinalizeEvent : public BasePipelineEvent {
public:
	HashJoinFinalizeEvent(Pipeline &pipeline_p, HashJoinGlobalSinkState &sink)
	    : BasePipelineEvent(pipeline_p), sink(sink) {
	}

	HashJoinGlobalSinkState &sink;

public:
	vector<shared_ptr<Task>> GetTasks() {
		auto &ht = *sink.hash_table;
		auto &data_collection = ht.GetDataCollection();
		const bool parallel = !FinalizeSingleThreaded(sink) && ht.GetRadixBits() != 0;
		const auto partitions = RadixPartitioning::NumberOfPartitions(ht.GetRadixBits());
		queue = make_uniq<JoinBuildQueue>(partitions);
		if (!parallel) {
			queue->Add(0, 0, data_collection.ChunkCount());
		} else {
			const auto &current_partitions = ht.GetCurrentPartitions();
			for (idx_t partition = 0; partition < partitions; partition++) {
				if (sink.external && !current_partitions.RowIsValidUnsafe(partition)) {
					continue;
				}
				for (const auto &range : data_collection.GetChunkRangesForPartition(partition)) {
					for (auto begin = range.first; begin < range.second; begin += CHUNKS_PER_TASK) {
						queue->Add(partition, begin, MinValue(begin + CHUNKS_PER_TASK, range.second));
					}
				}
			}
		}

		const auto tasks = MinValue<idx_t>(queue->Count(), sink.num_threads);
		InitializePrefixRangeLanes(ht, tasks);
		vector<shared_ptr<Task>> finalize_tasks;
		finalize_tasks.reserve(tasks);
		for (idx_t task_idx = 0; task_idx < tasks; task_idx++) {
			optional_ptr<PrefixRangeBuildLane> lane;
			if (!prefix_range_lanes.empty()) {
				lane = *prefix_range_lanes[task_idx % prefix_range_lanes.size()];
				lane->task_count++;
			}
			finalize_tasks.push_back(make_uniq<HashJoinFinalizeTask>(sink, shared_from_this(), *queue, parallel, lane));
		}
		return finalize_tasks;
	}

	void ExecuteDirectly(Event &event) {
		auto &ht = *sink.hash_table;
		InitializePrefixRangeLanes(ht, 1);
		optional_ptr<PrefixRangeBuildLane> lane;
		if (!prefix_range_lanes.empty()) {
			lane = *prefix_range_lanes[0];
			lane->task_count = 1;
		}
		ExecuteHashJoinFinalizeTask(sink, {0, ht.GetDataCollection().ChunkCount()}, false, lane);
		FinishTasks(event);
	}

	void Schedule() override {
		SetTasks(GetTasks());
	}

	void FinishEvent() override {
		FinishTasks(*this);
	}

	static constexpr idx_t CHUNKS_PER_TASK = 64;

private:
	void FinishTasks(Event &event) {
		for (auto &lane : prefix_range_lanes) {
			if (!lane->states.empty()) {
				sink.hash_table->MergePrefixRangeBuildState(lane->states);
			}
		}
		sink.hash_table->GetDataCollection().VerifyEverythingPinned();
		auto &ht = *sink.hash_table;
		if (!sink.external && ht.TryEnableExactMembershipLookup()) {
			const auto bucket_size = ht.PointerTableSize(ht.Count());
			D_ASSERT(bucket_size <= sink.total_size);
			sink.UpdateInMemoryBuildSize(sink.total_size - bucket_size);
		}

		// Both finalize paths finish writing the chains before reaching here,
		// so dictionary emission is safe on either path
		const auto dictionary_size = sink.hash_table->GetDictionaryReservationSize(
		    sink.op, sink.external, sink.op.children[0].get().estimated_cardinality);
		if (dictionary_size > 0) {
			auto &memory = *sink.temporary_memory_state;
			const auto requested_size = sink.total_size + dictionary_size;
			memory.SetRemainingSizeAndUpdateReservation(sink.context.GetContext(), requested_size);
			if (sink.GetMaxInMemoryHTSize() >= requested_size) {
				sink.hash_table->BuildDictionaryArrays(sink.op, dictionary_size);
			}
			const auto retained_size = sink.total_size + sink.hash_table->GetMaterializedDictionarySize();
			memory.SetMinimumReservation(retained_size);
			memory.SetRemainingSizeAndUpdateReservation(sink.context.GetContext(), retained_size);
		}

		JoinFilterPushdownInfo::FinalizeRuntimeFilters(*pipeline, event, sink.op, *sink.hash_table,
		                                               sink.global_filter_state, sink.num_threads);
	}

	void InitializePrefixRangeLanes(JoinHashTable &ht, idx_t task_count) {
		if (!ht.ShouldBuildPrefixRangeFilter() || task_count == 0) {
			return;
		}
		const auto state_size = ht.GetPrefixRangeBuildStateSize();
		D_ASSERT(state_size > 0);
		const auto memory_budget = JoinFilterPushdownInfo::GetMemoryBudget(sink.context);
		const auto build_budget = ht.HasSingleEqualityKey()
		                              ? JoinFilterPushdownInfo::MAX_PREFIX_RANGE_BUILD_MEMORY
		                              : MinValue(JoinFilterPushdownInfo::MAX_PREFIX_RANGE_BUILD_MEMORY, memory_budget);
		const auto lanes_within_budget = MaxValue<idx_t>(build_budget / state_size, 1);
		const auto lane_count = MinValue<idx_t>(task_count, lanes_within_budget);
		prefix_range_lanes.reserve(lane_count);
		for (idx_t lane_idx = 0; lane_idx < lane_count; lane_idx++) {
			prefix_range_lanes.push_back(make_uniq<PrefixRangeBuildLane>());
		}
		if (lane_count == 1) {
			// With one lane there is no initialization to parallelize.
			prefix_range_lanes[0]->GetStates(ht);
		}
	}

	vector<unique_ptr<PrefixRangeBuildLane>> prefix_range_lanes;
	unique_ptr<JoinBuildQueue> queue;
};

void HashJoinGlobalSinkState::ScheduleFinalize(Pipeline &pipeline, Event &event) {
	if (hash_table->Count() == 0) {
		hash_table->MarkFinalized();
		return;
	}
	hash_table->AllocatePointerTable(!external && !FinalizeSingleThreaded(*this));

	auto new_init_event = make_shared_ptr<HashJoinTableInitEvent>(pipeline, *this);
	if (FinalizeSingleThreaded(*this)) {
		new_init_event->ExecuteDirectly();
		auto new_finalize_event = make_shared_ptr<HashJoinFinalizeEvent>(pipeline, *this);
		new_finalize_event->ExecuteDirectly(event);
		return;
	}
	event.InsertEvent(new_init_event);

	auto new_finalize_event = make_shared_ptr<HashJoinFinalizeEvent>(pipeline, *this);
	new_init_event->InsertEvent(std::move(new_finalize_event));
}

void HashJoinGlobalSinkState::InitializeProbeSpill() {
	annotated_lock_guard<annotated_mutex> guard(lock);
	if (!probe_spill) {
		probe_spill = make_uniq<JoinHashTable::ProbeSpill>(*hash_table, context, probe_types);
	}
}

//! Computes and registers the runtime filters of an external join. Both external paths call this exactly once,
//! after the whole build side has been merged into the global hash table and before the finalize event is
//! scheduled. Every input is accumulated during Sink, so it does not matter which partitions are materialized.
static void FinalizeExternalRuntimeFilters(ClientContext &context, const PhysicalHashJoin &op,
                                           HashJoinGlobalSinkState &sink) {
	// External finalize materializes only some partitions. The anti scan uses the complete in-memory build.
	if (!sink.global_filter_state || op.join_type == JoinType::ANTI) {
		return;
	}
	auto &ht = *sink.hash_table;
	if (ht.GetSinkCollection().Count() == 0) {
		return;
	}
	auto filter_min_max = op.filter_pushdown->FinalizeMinMax(*sink.global_filter_state);
	// prefix-range filters are built from the materialized hash table, which only ever holds one round
	op.filter_pushdown->FinalizeFilters(context, op, std::move(filter_min_max), &ht, JoinFilterBuildMode::EXTERNAL,
	                                    sink.global_filter_state.get());
}

class HashJoinRepartitionTask : public ExecutorTask {
public:
	HashJoinRepartitionTask(shared_ptr<Event> event_p, ClientContext &context, JoinHashTable &global_ht,
	                        JoinHashTable &local_ht, const PhysicalOperator &op_p)
	    : ExecutorTask(context, std::move(event_p), op_p), global_ht(global_ht), local_ht(local_ht) {
	}

	TaskExecutionResult ExecuteTask(TaskExecutionMode mode) override {
		local_ht.Repartition(global_ht);
		event->FinishTask();
		return TaskExecutionResult::TASK_FINISHED;
	}

	string TaskType() const override {
		return "HashJoinRepartitionTask";
	}

private:
	JoinHashTable &global_ht;
	JoinHashTable &local_ht;
};

static idx_t RepartitionMemoryPerPartition(const vector<reference<JoinHashTable>> &local_hts, idx_t block_size) {
	idx_t total_size = 0;
	idx_t total_count = 0;
	for (auto &local_ht : local_hts) {
		auto &collection = local_ht.get().GetSinkCollection();
		total_size += collection.SizeInBytes();
		total_count += collection.Count();
	}
	const auto total_blocks = MaxValue<idx_t>((total_size + block_size - 1) / block_size, 1);
	const auto count_per_block = MaxValue<idx_t>(total_count / total_blocks, 1);
	const auto blocks_per_vector = MaxValue<idx_t>(STANDARD_VECTOR_SIZE / count_per_block, 2);
	// Input and output pin states coexist while splitting one old partition.
	return 2 * blocks_per_vector * block_size;
}

class HashJoinRepartitionEvent : public BasePipelineEvent {
public:
	HashJoinRepartitionEvent(Pipeline &pipeline_p, const PhysicalHashJoin &op_p, HashJoinGlobalSinkState &sink,
	                         vector<reference<JoinHashTable>> &local_hts)
	    : BasePipelineEvent(pipeline_p), op(op_p), sink(sink), local_hts(local_hts) {
	}

	const PhysicalHashJoin &op;
	HashJoinGlobalSinkState &sink;
	vector<reference<JoinHashTable>> &local_hts;

public:
	void Schedule() override {
		D_ASSERT(!local_hts.empty());
		const auto radix_bits_before = local_hts[0].get().GetRadixBits();
		D_ASSERT(sink.hash_table->GetRadixBits() > radix_bits_before);
		const auto block_size = sink.hash_table->buffer_manager.GetBlockAllocSize();
		auto partition_multiplier =
		    RadixPartitioning::NumberOfPartitions(sink.hash_table->GetRadixBits() - radix_bits_before);
		auto thread_memory = RepartitionMemoryPerPartition(local_hts, block_size) * partition_multiplier;
		auto repartition_threads = sink.temporary_memory_state->GetReservation() / thread_memory;
		D_ASSERT(repartition_threads > 0);

		if (repartition_threads < local_hts.size()) {
			// Limit the number of threads working on repartitioning based on our memory reservation
			for (idx_t thread_idx = repartition_threads; thread_idx < local_hts.size(); thread_idx++) {
				local_hts[thread_idx % repartition_threads].get().Merge(local_hts[thread_idx].get());
			}
			auto repartition_end =
			    local_hts.begin() + static_cast<vector<reference<JoinHashTable>>::difference_type>(repartition_threads);
			local_hts.erase(repartition_end, local_hts.end());
		}

		auto &context = pipeline->GetClientContext();

		vector<shared_ptr<Task>> partition_tasks;
		partition_tasks.reserve(local_hts.size());
		for (auto &local_ht : local_hts) {
			partition_tasks.push_back(
			    make_uniq<HashJoinRepartitionTask>(shared_from_this(), context, *sink.hash_table, local_ht.get(), op));
		}
		SetTasks(std::move(partition_tasks));
	}

	void FinishEvent() override {
		local_hts.clear();
		sink.owned_local_hash_tables.clear();

		// Minimum reservation is now the new smallest partition size
		const auto num_partitions = RadixPartitioning::NumberOfPartitions(sink.hash_table->GetRadixBits());
		vector<idx_t> partition_sizes(num_partitions, 0);
		vector<idx_t> partition_counts(num_partitions, 0);
		sink.hash_table->GetSinkCollection().GetSizesAndCounts(partition_sizes, partition_counts);
		sink.total_size = sink.hash_table->GetTotalSize(partition_sizes, partition_counts, sink.max_partition_size,
		                                                sink.max_partition_count);
		sink.UpdateProbeSideRequirement();

		sink.temporary_memory_state->SetMinimumReservation(
		    sink.max_partition_size + sink.hash_table->PointerTableSize(sink.max_partition_count) +
		    sink.probe_side_requirement + sink.hash_table->GetRetainedDictionarySize());
		sink.temporary_memory_state->SetRemainingSize(sink.total_size);
		sink.temporary_memory_state->UpdateReservation(executor.context.GetContext());

		FinalizeExternalRuntimeFilters(sink.context, op, sink);

		sink.hash_table->PrepareExternalFinalize(sink.GetMaxExternalHTSize());
		sink.ScheduleFinalize(*pipeline, *this);
	}
};

SinkFinalizeType PhysicalHashJoin::Finalize(Pipeline &pipeline, Event &event, ClientContext &context,
                                            OperatorSinkFinalizeInput &input) const {
	auto &sink = input.global_state.Cast<HashJoinGlobalSinkState>();
	auto &ht = *sink.hash_table;

	// the filter covers the whole build side once Sink is done
	ht.SealBloomFilters();

	sink.temporary_memory_state->UpdateReservation(context.GetContext());
	sink.external = sink.GetMaxInMemoryHTSize() < sink.total_size;
	if (sink.external) {
		// For external join we reduce the load factor, this may even prevent the external join altogether
		ht.load_factor = JoinHashTable::EXTERNAL_LOAD_FACTOR;

		idx_t temp_max_partition_size;
		idx_t temp_max_partition_count;
		idx_t temp_total_size =
		    ht.GetTotalSize(sink.local_hash_tables, temp_max_partition_size, temp_max_partition_count);

		if (temp_total_size <= sink.GetMaxInMemoryHTSize()) {
			// We prevented the external join by reducing the load factor. Update the state accordingly
			sink.temporary_memory_state->SetMinimumReservation(temp_total_size);
			sink.temporary_memory_state->SetRemainingSizeAndUpdateReservation(context.GetContext(), temp_total_size);

			sink.total_size = temp_total_size;
			sink.max_partition_size = temp_max_partition_size;
			sink.max_partition_count = temp_max_partition_count;

			sink.external = false;
		}
	}
	DUCKDB_LOG(context, PhysicalOperatorLogType, *this, "PhysicalHashJoin", "Finalize",
	           {{"external", to_string(sink.external)},
	            {"build_size", to_string(sink.total_size)},
	            {"reservation", to_string(sink.temporary_memory_state->GetReservation())}});
	if (sink.external) {
		// External Hash Join
		// Recursive preserved-build reuse only applies to the in-memory finalized HT. External hash join
		// runs through repeated build/probe rounds with partition/probe-spill state, so it cannot be
		// treated as a stable materialized build that later recursive iterations may skip entirely.
		sink.preserve_build_for_reuse = false;
		sink.total_size = ht.GetTotalSize(sink.local_hash_tables, sink.max_partition_size, sink.max_partition_count,
		                                  JoinHashTable::LookupSizing::HASH_ONLY);
		sink.temporary_memory_state->SetRemainingSizeAndUpdateReservation(context.GetContext(), sink.total_size);

		const auto max_partition_ht_size = sink.max_partition_size + ht.PointerTableSize(sink.max_partition_count);
		const auto very_very_skewed = // No point in repartitioning if it's this skewed
		    static_cast<double>(max_partition_ht_size) >= 0.8 * static_cast<double>(sink.total_size);
		const auto radix_bits_before = ht.GetRadixBits();
		if (!very_very_skewed && max_partition_ht_size > sink.GetMaxExternalHTSize() &&
		    ht.SetRepartitionRadixBits(
		        sink.GetMaxExternalHTSize(), sink.max_partition_size, sink.max_partition_count,
		        RepartitionMemoryPerPartition(sink.local_hash_tables, ht.buffer_manager.GetBlockAllocSize()))) {
			// We have to repartition
			DUCKDB_LOG(context, PhysicalOperatorLogType, *this, "PhysicalHashJoin", "Repartition",
			           {{"partitions_before", to_string(RadixPartitioning::NumberOfPartitions(radix_bits_before))},
			            {"partitions_after", to_string(RadixPartitioning::NumberOfPartitions(ht.GetRadixBits()))}});
			auto new_event = make_shared_ptr<HashJoinRepartitionEvent>(pipeline, *this, sink, sink.local_hash_tables);
			event.InsertEvent(std::move(new_event));
		} else {
			// No repartitioning!
			for (auto &local_ht : sink.local_hash_tables) {
				ht.Merge(local_ht.get());
			}
			sink.local_hash_tables.clear();
			sink.owned_local_hash_tables.clear();
			FinalizeExternalRuntimeFilters(context, *this, sink);
			sink.hash_table->PrepareExternalFinalize(sink.GetMaxExternalHTSize());
			sink.ScheduleFinalize(pipeline, event);
		}
		sink.finalized = true;
		return SinkFinalizeType::READY;
	}

	// In-memory Hash Join
	sink.temporary_memory_state->SetMinimumReservation(sink.total_size);
	for (auto &local_ht : sink.local_hash_tables) {
		ht.Merge(local_ht.get());
	}
	sink.local_hash_tables.clear();
	if (sink.owned_local_hash_tables.size() >= 64) {
		auto &scheduler = TaskScheduler::GetScheduler(context);
		const auto task_count = MinValue<idx_t>(4, scheduler.NumberOfThreads());
		if (task_count > 1) {
			ParallelDestroyTask<decltype(sink.owned_local_hash_tables)>::Schedule(
			    scheduler, sink.owned_local_hash_tables.begin(), sink.owned_local_hash_tables.end(), task_count);
		}
	}
	sink.owned_local_hash_tables.clear();
	ht.Unpartition();

	const auto use_perfect_hash = ht.TryInitializePerfectHashTable();

	const auto estimated_probe_count = children[0].get().estimated_cardinality;
	const bool use_probe_filter =
	    !use_perfect_hash && (join_type == JoinType::ANTI || !filter_pushdown || filter_pushdown->probe_info.empty());
	if (sink.global_filter_state && ht.Count() > 0) {
		auto filter_min_max = filter_pushdown->FinalizeMinMax(*sink.global_filter_state);
		if (filter_min_max && !use_perfect_hash) {
			const auto min = filter_min_max->data[0].GetValue(0);
			const auto max = filter_min_max->data[1].GetValue(0);
			ht.TryInitializeExactProbeFilter(estimated_probe_count, min, max);
			if (use_probe_filter) {
				// An anti scan can reuse the bitmap chosen for the join probe.
				ht.InitializeProbeFilter(estimated_probe_count, min, max);
			}
		}
		const auto tuple_only = !filter_min_max;
		filter_pushdown->FinalizeFilters(context, *this, std::move(filter_min_max), &ht,
		                                 use_perfect_hash ? JoinFilterBuildMode::PERFECT_HASH
		                                                  : JoinFilterBuildMode::IN_MEMORY,
		                                 sink.global_filter_state.get());
		if (tuple_only && !use_perfect_hash) {
			// Rows admitted by the other arm can still miss this join. Reuse the scan's tuple bitmap when possible.
			ht.InitializeProbeFilter(estimated_probe_count, Value(), Value());
		}
	} else if (use_probe_filter) {
		ht.InitializeProbeFilter(estimated_probe_count, Value(), Value());
	}
	if (ht.ShouldBuildPrefixRangeFilter()) {
		// Finalize merges the build lanes into one retained bitmap per filtered key.
		sink.UpdateInMemoryBuildSize(sink.total_size + ht.GetPrefixRangeBuildStateSize());
	}
	sink.ScheduleFinalize(pipeline, event);
	sink.finalized = true;
	if (ht.Count() == 0 && EmptyResultIfRHSIsEmpty()) {
		return SinkFinalizeType::NO_OUTPUT_POSSIBLE;
	}
	return SinkFinalizeType::READY;
}

//===--------------------------------------------------------------------===//
// Operator
//===--------------------------------------------------------------------===//
//! Structural gate for the compressed-vector probe paths; evaluated once per operator state.
//! Decides whether to allocate ProbeState::dict_state; Probe() dispatches into the fast paths
//! whenever that allocation is present.
static bool CanUseCompressedProbe(const HashJoinGlobalSinkState &sink, const vector<JoinCondition> &conditions) {
	if (sink.external) {
		// external joins re-finalize the HT mid-probe, invalidating the per-id pointer cache
		return false;
	}
	if (conditions.size() != 1) {
		return false;
	}
	const auto cmp = conditions[0].GetComparisonType();
	if (cmp != ExpressionType::COMPARE_EQUAL && cmp != ExpressionType::COMPARE_NOT_DISTINCT_FROM) {
		return false;
	}
	if (conditions[0].GetLHS().GetExpressionClass() != ExpressionClass::BOUND_REF) {
		return false;
	}
	if (conditions[0].GetLHS().GetReturnType().InternalType() == PhysicalType::STRUCT) {
		return false;
	}
	return true;
}

class HashJoinOperatorState : public CachingOperatorState {
public:
	HashJoinOperatorState(ClientContext &context, const PhysicalHashJoin &op_p, HashJoinGlobalSinkState &sink)
	    : op(op_p), probe_executor(context), scan_structure(*sink.hash_table, join_key_state) {
	}

	const PhysicalHashJoin &op;
	DataChunk lhs_join_keys;
	TupleDataChunkState join_key_state;
	DataChunk lhs_probe_data;
	DataChunk lhs_output_data;

	ExpressionExecutor probe_executor;
	JoinHashTable::ScanStructure scan_structure;

	JoinHashTable::ProbeSpillLocalAppendState spill_state;
	JoinHashTable::ProbeState probe_state;
	//! Chunk to sink data into for external join
	DataChunk spill_chunk;

public:
	void Finalize(const PhysicalOperator &op, ExecutionContext &context) override {
		scan_structure.dictionary_gather_state.Reset();
		context.thread.profiler.Flush(op);
	}

	bool SupportsReuse() const override {
		return true;
	}

	void Reset() override {
		ResetCachingState();
		lhs_join_keys.Reset();
		lhs_probe_data.Reset();
		lhs_output_data.Reset();
		scan_structure.Reset();
		spill_state = JoinHashTable::ProbeSpillLocalAppendState();
		TupleDataCollection::InitializeChunkState(join_key_state, op.condition_types);
		if (spill_chunk.ColumnCount() != 0) {
			spill_chunk.Reset();
		}
		probe_state.Reset();
		if (CanUseCompressedProbe(op.sink_state->Cast<HashJoinGlobalSinkState>(), op.conditions)) {
			probe_state.dict_state = make_uniq<JoinHashTable::ProbeDictionaryState>();
		}
	}
};

unique_ptr<OperatorState> PhysicalHashJoin::GetOperatorState(ExecutionContext &context) const {
	auto &allocator = BufferAllocator::Get(context.client);
	auto &sink = sink_state->Cast<HashJoinGlobalSinkState>();
	auto state = make_uniq<HashJoinOperatorState>(context.client, *this, sink);
	state->lhs_join_keys.Initialize(allocator, condition_types);

	// initialize probe data with ALL probe columns (output + predicate)
	if (!lhs_probe_columns.col_types.empty()) {
		state->lhs_probe_data.InitializeEmpty(lhs_probe_columns.col_types);
	}
	if (!lhs_output_columns.col_types.empty()) {
		state->lhs_output_data.InitializeEmpty(lhs_output_columns.col_types);
	}

	for (auto &cond : conditions) {
		state->probe_executor.AddExpression(cond.GetLHS());
	}
	TupleDataCollection::InitializeChunkState(state->join_key_state, condition_types);

	if (sink.external) {
		state->spill_chunk.Initialize(allocator, sink.probe_types, vector<bool>(sink.probe_types.size(), false));
		sink.InitializeProbeSpill();
	}

	if (CanUseCompressedProbe(sink, conditions)) {
		// non-null dict_state is the enabling signal for the compressed-vector probe paths in Probe()
		state->probe_state.dict_state = make_uniq<JoinHashTable::ProbeDictionaryState>();
	}

	return std::move(state);
}

void PhysicalHashJoin::InitializeOutputChunk(Allocator &allocator, DataChunk &chunk) const {
	if (join_type == JoinType::RIGHT_SEMI || join_type == JoinType::RIGHT_ANTI) {
		PhysicalOperator::InitializeOutputChunk(allocator, chunk);
		return;
	}
	// the probe-side output columns are always referenced or sliced from the probe input
	vector<bool> initialize(types.size(), true);
	for (idx_t i = 0; i < lhs_output_columns.col_idxs.size(); i++) {
		initialize[i] = false;
	}
	chunk.Initialize(allocator, types, initialize);
}

static bool ExecutionHashJoinProbeEmptyBuildSideSupported(ExecutionHashJoinProbeOutputMode output_mode,
                                                          bool correlated_mark_counts_required) {
	switch (output_mode) {
	case ExecutionHashJoinProbeOutputMode::MATCHED_PROBE_AND_BUILD:
	case ExecutionHashJoinProbeOutputMode::LEFT_PROBE_AND_BUILD:
	case ExecutionHashJoinProbeOutputMode::MATCHED_PROBE_ONLY:
	case ExecutionHashJoinProbeOutputMode::UNMATCHED_PROBE_ONLY:
	case ExecutionHashJoinProbeOutputMode::MARK_BUILD_ONLY:
		return true;
	case ExecutionHashJoinProbeOutputMode::MARK_PROBE:
		return !correlated_mark_counts_required;
	default:
		return false;
	}
}

static ExecutionOperatorReadiness MakeExecutionHashJoinProbeReadiness(ExecutionRegionOperatorContractKind kind,
                                                                      ExecutionOperatorReadinessStatus status,
                                                                      string blocker) {
	ExecutionOperatorReadiness readiness;
	readiness.kind = kind;
	readiness.status = status;
	readiness.blocker = std::move(blocker);
	return readiness;
}

static bool TryGetNativePerfectHashJoinProbeLayout(const HashJoinGlobalSinkState &sink,
                                                   const ExecutionRegionHashJoinContract &contract,
                                                   ExecutionPerfectHashJoinTableLayout &perfect_layout) {
	return sink.finalized && contract.perfect_hash_probe_shape_ready &&
	       sink.hash_table->GetExecutionPerfectHashJoinTableLayout(perfect_layout) &&
	       perfect_layout.rhs_dictionary_buffers.size() == contract.rhs_output_column_count;
}

enum class ExecutionHashJoinProbeLayoutResolutionStatus : uint8_t { READY, NOT_READY, INVALID };

struct ExecutionHashJoinProbeLayoutResolution {
	ExecutionHashJoinProbeLayoutResolutionStatus status = ExecutionHashJoinProbeLayoutResolutionStatus::INVALID;
	ExecutionHashJoinProbeLayoutKind kind = ExecutionHashJoinProbeLayoutKind::NONE;
	ExecutionHashJoinTableLayout table_layout;
	ExecutionPerfectHashJoinTableLayout perfect_layout;
	bool empty_build_side = false;
	string blocker;
};

static ExecutionHashJoinProbeLayoutResolution
ResolveExecutionHashJoinProbeLayout(const HashJoinGlobalSinkState &sink,
                                    const ExecutionRegionHashJoinContract &contract) {
	ExecutionHashJoinProbeLayoutResolution result;
	if (TryGetNativePerfectHashJoinProbeLayout(sink, contract, result.perfect_layout)) {
		result.status = ExecutionHashJoinProbeLayoutResolutionStatus::READY;
		result.kind = ExecutionHashJoinProbeLayoutKind::PERFECT_HASH_TABLE;
		return result;
	}

	ExecutionGetHashJoinTableLayout(*sink.hash_table, result.table_layout);
	if (result.table_layout.Ready()) {
		result.status = ExecutionHashJoinProbeLayoutResolutionStatus::READY;
		result.kind = ExecutionHashJoinProbeLayoutKind::REGULAR_HASH_TABLE;
		return result;
	}

	if (result.table_layout.Empty() &&
	    ExecutionHashJoinProbeEmptyBuildSideSupported(contract.native_probe_output_mode,
	                                                  contract.correlated_mark_counts_required)) {
		result.status = ExecutionHashJoinProbeLayoutResolutionStatus::READY;
		result.kind = ExecutionHashJoinProbeLayoutKind::REGULAR_HASH_TABLE;
		result.empty_build_side = true;
		return result;
	}

	result.blocker = ExecutionHashJoinTableLayoutBlocker(result.table_layout.status);
	result.status = result.table_layout.CanDefer() ? ExecutionHashJoinProbeLayoutResolutionStatus::NOT_READY
	                                               : ExecutionHashJoinProbeLayoutResolutionStatus::INVALID;
	return result;
}

static string ValidateExecutionHashJoinProbeLayout(const HashJoinGlobalSinkState &sink,
                                                   const ExecutionRegionHashJoinContract &contract,
                                                   const ExecutionHashJoinProbeLayoutResolution &resolution) {
	if (contract.non_equality_condition_count != 0 &&
	    contract.native_probe_output_mode != ExecutionHashJoinProbeOutputMode::MATCHED_PROBE_AND_BUILD &&
	    contract.native_probe_output_mode != ExecutionHashJoinProbeOutputMode::LEFT_PROBE_AND_BUILD &&
	    contract.native_probe_output_mode != ExecutionHashJoinProbeOutputMode::MATCHED_PROBE_ONLY) {
		return "hash-join-native-non-equality-output-mode-contract-invariant";
	}
	if (resolution.kind == ExecutionHashJoinProbeLayoutKind::REGULAR_HASH_TABLE &&
	    resolution.table_layout.dictionary_emission && resolution.table_layout.chains_longer_than_one &&
	    !resolution.table_layout.entries.aux_next_ptrs &&
	    contract.native_probe_output_mode == ExecutionHashJoinProbeOutputMode::MARK_BUILD_ONLY) {
		return "hash-join-native-dictionary-chain-layout-missing";
	}
	if (resolution.kind == ExecutionHashJoinProbeLayoutKind::REGULAR_HASH_TABLE &&
	    resolution.table_layout.condition_count != contract.condition_count) {
		return "hash-join-native-condition-count-mismatch";
	}
	if (resolution.kind == ExecutionHashJoinProbeLayoutKind::REGULAR_HASH_TABLE &&
	    (resolution.table_layout.layout_offsets != contract.layout_offsets ||
	     resolution.table_layout.tuple_size != contract.tuple_size ||
	     resolution.table_layout.pointer_offset != contract.pointer_offset)) {
		// The contract is planned from the layout the sink published (including dict-surviving narrowed slots);
		// compiled probes bind those offsets, so a table published with a different layout cannot be bound.
		return "hash-join-native-layout-differs-from-plan";
	}
	if (contract.correlated_mark_counts_required) {
		auto &mark_info = sink.hash_table->mark_join_info;
		if (!mark_info.correlated_counts) {
			return "hash-join-native-missing-correlated-mark-counts";
		}
		if (mark_info.correlated_types.size() != contract.delim_type_count) {
			return "hash-join-native-correlated-mark-count-shape-mismatch";
		}
	}
	if (sink.hash_table->HasUncorrelatedMarkJoin()) {
		// Row-valued uncorrelated MARK joins refine FALSE into UNKNOWN by rescanning the build condition rows
		// (JoinHashTable::ConstructMarkJoinResult); native probes do not implement that refinement.
		return "hash-join-native-uncorrelated-mark-refinement";
	}
	return string();
}

ExecutionOperatorReadiness
PhysicalHashJoin::GetExecutionOperatorReadiness(ClientContext &context,
                                                const ExecutionRegionOperatorInfo &operator_info) const {
	(void)context;
	auto invalid = [&](string blocker) {
		return MakeExecutionHashJoinProbeReadiness(operator_info.Kind(), ExecutionOperatorReadinessStatus::INVALID,
		                                           std::move(blocker));
	};
	auto not_ready = [&](string blocker) {
		return MakeExecutionHashJoinProbeReadiness(operator_info.Kind(), ExecutionOperatorReadinessStatus::NOT_READY,
		                                           std::move(blocker));
	};
	auto ready = [&]() {
		return MakeExecutionHashJoinProbeReadiness(operator_info.Kind(), ExecutionOperatorReadinessStatus::READY,
		                                           "none");
	};

	if (operator_info.Kind() != ExecutionRegionOperatorContractKind::HASH_JOIN_PROBE) {
		return invalid("hash-join-native-readiness-wrong-operator-kind");
	}
	auto &contract = operator_info.HashJoin().contract;
	if (!contract.present) {
		return invalid("hash-join-native-readiness-missing-contract");
	}
	if (contract.native_probe_contract.status != ExecutionRegionStateContractStatus::READY) {
		return invalid(contract.native_probe_contract.blocker.empty()
		                   ? "hash-join-native-readiness-probe-contract-not-ready"
		                   : contract.native_probe_contract.blocker);
	}
	if (!contract.native_probe_shape_ready) {
		return invalid(contract.native_probe_shape_blocker.empty() ? "hash-join-native-readiness-probe-shape-not-ready"
		                                                           : contract.native_probe_shape_blocker);
	}
	if (operator_info.HashJoin().keys.size() != contract.condition_count) {
		return invalid("hash-join-native-readiness-probe-key-count-mismatch");
	}
	for (auto &key : operator_info.HashJoin().keys) {
		// Expression keys are computed by the backend ahead of the probe, which then binds them as references
		if (!key.supported_reference && !key.expression_ready) {
			return invalid(key.reason.empty() ? "hash-join-native-readiness-probe-key-not-reference" : key.reason);
		}
	}
	if (!sink_state) {
		return not_ready("hash-join-native-readiness-missing-sink-state");
	}
	auto &sink = sink_state->Cast<HashJoinGlobalSinkState>();
	if (!sink.hash_table) {
		return not_ready("hash-join-native-readiness-missing-hash-table");
	}
	if (sink.external) {
		// An external join's table holds only its current partitions: probe rows of the other partitions must be
		// spilled and probed in later rounds, which only DuckDB's probe implements
		return invalid("hash-join-native-external-probe-spill");
	}

	auto resolution = ResolveExecutionHashJoinProbeLayout(sink, contract);
	if (resolution.status == ExecutionHashJoinProbeLayoutResolutionStatus::NOT_READY) {
		return not_ready(std::move(resolution.blocker));
	}
	if (resolution.status != ExecutionHashJoinProbeLayoutResolutionStatus::READY) {
		return invalid(resolution.blocker.empty() ? "hash-join-native-readiness-table-layout-invalid"
		                                          : std::move(resolution.blocker));
	}
	auto layout_blocker = ValidateExecutionHashJoinProbeLayout(sink, contract, resolution);
	if (!layout_blocker.empty()) {
		return invalid(std::move(layout_blocker));
	}
	auto result = ready();
	if (resolution.kind == ExecutionHashJoinProbeLayoutKind::PERFECT_HASH_TABLE) {
		result.perfect_hash_build_rows = sink.hash_table->Count();
	}
	return result;
}

ExecutionOperatorBindResult PhysicalHashJoin::BindExecutionOperator(ExecutionContext &context, DataChunk &input,
                                                                    GlobalOperatorState &gstate, OperatorState &state_p,
                                                                    const ExecutionRegionOperatorInfo &operator_info,
                                                                    ExecutionOperatorBinding &binding) const {
	(void)context;
	(void)gstate;
	(void)state_p;
	binding = ExecutionOperatorBinding();
	binding.kind = operator_info.Kind();
	if (operator_info.Kind() != ExecutionRegionOperatorContractKind::HASH_JOIN_PROBE) {
		binding.blocker = "hash-join-native-runtime-wrong-operator-kind";
		return ExecutionOperatorBindResult::INVALID;
	}
	auto &contract = operator_info.HashJoin().contract;
	if (!contract.present) {
		binding.blocker = "hash-join-native-runtime-missing-contract";
		return ExecutionOperatorBindResult::INVALID;
	}
	if (contract.native_probe_contract.status != ExecutionRegionStateContractStatus::READY) {
		binding.blocker = contract.native_probe_contract.blocker.empty()
		                      ? "hash-join-native-runtime-probe-contract-not-ready"
		                      : contract.native_probe_contract.blocker;
		return ExecutionOperatorBindResult::INVALID;
	}
	if (!contract.native_probe_shape_ready) {
		binding.blocker = contract.native_probe_shape_blocker.empty() ? "hash-join-native-runtime-probe-shape-not-ready"
		                                                              : contract.native_probe_shape_blocker;
		return ExecutionOperatorBindResult::INVALID;
	}
	if (operator_info.HashJoin().keys.size() != contract.condition_count) {
		binding.blocker = "hash-join-native-runtime-probe-key-count-mismatch";
		return ExecutionOperatorBindResult::INVALID;
	}
	vector<idx_t> probe_key_input_indices;
	probe_key_input_indices.reserve(operator_info.HashJoin().keys.size());
	for (auto &key : operator_info.HashJoin().keys) {
		if (!key.supported_reference) {
			binding.blocker = key.reason.empty() ? "hash-join-native-runtime-probe-key-not-reference" : key.reason;
			return ExecutionOperatorBindResult::INVALID;
		}
		if (key.input_index >= input.ColumnCount()) {
			binding.blocker = "hash-join-native-runtime-probe-key-input-out-of-range";
			return ExecutionOperatorBindResult::INVALID;
		}
		probe_key_input_indices.push_back(key.input_index);
	}
	if (!sink_state) {
		binding.blocker = "hash-join-native-runtime-missing-sink-state";
		return ExecutionOperatorBindResult::INVALID;
	}
	auto &sink = sink_state->Cast<HashJoinGlobalSinkState>();
	if (!sink.hash_table) {
		binding.blocker = "hash-join-native-runtime-missing-hash-table";
		return ExecutionOperatorBindResult::INVALID;
	}
	if (sink.external) {
		binding.blocker = "hash-join-native-external-probe-spill";
		return ExecutionOperatorBindResult::INVALID;
	}

	auto resolution = ResolveExecutionHashJoinProbeLayout(sink, contract);
	if (resolution.status == ExecutionHashJoinProbeLayoutResolutionStatus::NOT_READY) {
		binding.blocker = std::move(resolution.blocker);
		return ExecutionOperatorBindResult::DEFERRED;
	}
	if (resolution.status != ExecutionHashJoinProbeLayoutResolutionStatus::READY) {
		binding.blocker = resolution.blocker.empty() ? "hash-join-native-runtime-table-layout-invalid"
		                                             : std::move(resolution.blocker);
		return ExecutionOperatorBindResult::INVALID;
	}
	auto layout_blocker = ValidateExecutionHashJoinProbeLayout(sink, contract, resolution);
	if (!layout_blocker.empty()) {
		binding.blocker = std::move(layout_blocker);
		return ExecutionOperatorBindResult::INVALID;
	}

	const bool perfect_hash_layout = resolution.kind == ExecutionHashJoinProbeLayoutKind::PERFECT_HASH_TABLE;

	binding.ready = true;
	binding.blocker.clear();
	binding.hash_join_probe.ready = true;
	binding.hash_join_probe.hash_table = sink.hash_table.get();
	binding.hash_join_probe.layout_kind = resolution.kind;
	binding.hash_join_probe.use_bloom_filter = !perfect_hash_layout && !resolution.empty_build_side &&
	                                           resolution.table_layout.lookup == ExecutionHashJoinLookup::HASH &&
	                                           resolution.table_layout.bloom_filter.words;
	binding.hash_join_probe.build_side_has_filtered_null = sink.hash_table->has_filtered_null;
	binding.hash_join_probe.condition_null_values_are_equal.resize(contract.condition_count);
	for (idx_t condition_idx = 0; condition_idx < contract.condition_count; condition_idx++) {
		binding.hash_join_probe.condition_null_values_are_equal[condition_idx] =
		    sink.hash_table->NullValuesAreEqual(condition_idx);
	}
	binding.hash_join_probe.table_layout = std::move(resolution.table_layout);
	binding.hash_join_probe.perfect_layout = std::move(resolution.perfect_layout);
	binding.hash_join_probe.empty_build_side = resolution.empty_build_side;
	binding.hash_join_probe.probe_key_input_indices = std::move(probe_key_input_indices);
	binding.hash_join_probe.rhs_condition_types = contract.rhs_condition_types;
	binding.hash_join_probe.lhs_output_column_indices = contract.lhs_output_column_indices;
	binding.hash_join_probe.rhs_output_column_count = contract.rhs_output_column_count;
	binding.hash_join_probe.rhs_dictionary_owners =
	    make_shared_ptr<DictionaryOwnershipCache>(contract.rhs_output_column_count);
	binding.hash_join_probe.rhs_fixed_column_sources.resize(contract.rhs_output_column_count);
	if (!perfect_hash_layout && !resolution.empty_build_side &&
	    contract.native_probe_output_mode == ExecutionHashJoinProbeOutputMode::MATCHED_PROBE_AND_BUILD) {
		for (idx_t rhs_idx = 0; rhs_idx < contract.rhs_output_column_count; rhs_idx++) {
			sink.hash_table->TryGetRHSFixedColumnSource(rhs_idx,
			                                            binding.hash_join_probe.rhs_fixed_column_sources[rhs_idx]);
		}
	}
	// Perfect-hash RHS columns are always emitted as the table's global dictionaries.
	auto &requires_global_dictionary = binding.hash_join_probe.rhs_output_requires_global_dictionary;
	requires_global_dictionary.assign(contract.rhs_output_column_count, false);
	if (contract.output_reaches_dictionary_narrowing_sink && !resolution.empty_build_side) {
		for (idx_t rhs_idx = 0; rhs_idx < contract.rhs_output_column_count; rhs_idx++) {
			requires_global_dictionary[rhs_idx] =
			    perfect_hash_layout || sink.hash_table->RHSOutputIsGlobalDictionary(rhs_idx);
		}
	}
	binding.hash_join_probe.exact_rhs_output_probe_input_indices.assign(contract.rhs_output_column_count,
	                                                                    DConstants::INVALID_INDEX);
	for (idx_t rhs_idx = 0; rhs_idx < contract.rhs_output_column_count; rhs_idx++) {
		if (requires_global_dictionary[rhs_idx]) {
			// aliasing the probe key would replace the global dictionary the native probe emits
			continue;
		}
		const auto condition_idx = contract.rhs_output_column_indices[rhs_idx];
		if (condition_idx >= contract.equality_condition_count ||
		    condition_idx >= binding.hash_join_probe.probe_key_input_indices.size() ||
		    rhs_idx >= contract.rhs_output_types.size()) {
			continue;
		}
		const auto probe_input_idx = binding.hash_join_probe.probe_key_input_indices[condition_idx];
		if (probe_input_idx >= input.ColumnCount() ||
		    input.data[probe_input_idx].GetType() != contract.rhs_output_types[rhs_idx]) {
			continue;
		}
		binding.hash_join_probe.exact_rhs_output_probe_input_indices[rhs_idx] = probe_input_idx;
	}
	binding.hash_join_probe.lhs_probe_column_indices = contract.lhs_probe_column_indices;
	binding.hash_join_probe.lhs_probe_types = contract.lhs_probe_types;
	binding.hash_join_probe.output_types = types;
	binding.hash_join_probe.residual_sources = contract.residual_sources;
	binding.hash_join_probe.output_mode = contract.native_probe_output_mode;
	binding.hash_join_probe.correlated_mark_counts_required = contract.correlated_mark_counts_required;
	binding.hash_join_probe.correlated_mark_group_count = contract.delim_type_count;
	binding.hash_join_probe.blocker.clear();
	return ExecutionOperatorBindResult::READY;
}

bool PhysicalHashJoin::BindExecutionSink(ExecutionContext &context, DataChunk &input, OperatorSinkInput &sink_input,
                                         const ExecutionRegionHashJoinInfo &sink_info,
                                         ExecutionSinkBinding &binding) const {
	return ExecutionBindHashJoinBuild(context, sink_input, input, sink_info, binding);
}

static void ReferenceExecutionHashJoinProbeOutputColumns(const ExecutionHashJoinProbeBinding &binding, DataChunk &input,
                                                         DataChunk &result) {
	for (idx_t col_idx = 0; col_idx < binding.lhs_output_column_indices.size(); col_idx++) {
		auto input_col = binding.lhs_output_column_indices[col_idx];
		if (input_col >= input.ColumnCount()) {
			throw InternalException("execution native hash join probe output column index out of range");
		}
		result.data[col_idx].Reference(input.data[input_col]);
	}
}

static bool ExecutionHashJoinProbeSelectionIsIdentity(const SelectionVector &match_sel, idx_t count) {
	for (idx_t row_idx = 0; row_idx < count; row_idx++) {
		if (match_sel.get_index(row_idx) != row_idx) {
			return false;
		}
	}
	return true;
}

static void MaterializeExecutionCorrelatedMarkJoinProbe(const ExecutionHashJoinProbeBinding &binding, DataChunk &input,
                                                        const SelectionVector &match_sel, idx_t count,
                                                        DataChunk &result) {
	if (count != input.size()) {
		throw InternalException("execution native correlated MARK probe must materialize every input row");
	}
	if (!binding.hash_table) {
		throw InternalException("execution native correlated MARK probe requires a hash table");
	}
	if (binding.correlated_mark_group_count + 1 != binding.probe_key_input_indices.size()) {
		throw InternalException("execution native correlated MARK probe key count mismatch");
	}
	auto &info = binding.hash_table->mark_join_info;
	if (!info.correlated_counts || info.correlated_types.size() != binding.correlated_mark_group_count) {
		throw InternalException("execution native correlated MARK probe count state is missing");
	}

	lock_guard<mutex> mj_lock(info.mj_lock);
	for (idx_t group_idx = 0; group_idx < binding.correlated_mark_group_count; group_idx++) {
		auto input_col = binding.probe_key_input_indices[group_idx];
		if (input_col >= input.ColumnCount()) {
			throw InternalException("execution native correlated MARK probe group key index out of range");
		}
		info.group_chunk.data[group_idx].Reference(input.data[input_col]);
	}
	info.group_chunk.SetChildCardinality(input.size());
	info.correlated_counts->FetchAggregates(info.group_chunk, info.result_chunk);

	ReferenceExecutionHashJoinProbeOutputColumns(binding, input, result);
	result.SetChildCardinality(input.size());

	auto last_key_input_col = binding.probe_key_input_indices[binding.correlated_mark_group_count];
	if (last_key_input_col >= input.ColumnCount()) {
		throw InternalException("execution native correlated MARK probe comparison key index out of range");
	}
	auto &last_key = input.data[last_key_input_col];
	auto &mark_vector = result.data.back();
	mark_vector.SetVectorType(VectorType::FLAT_VECTOR);
	FlatVector::SetSize(mark_vector, count_t(input.size()));
	auto bool_result = FlatVector::GetDataMutable<bool>(mark_vector);
	auto &mask = FlatVector::ValidityMutable(mark_vector);
	switch (last_key.GetVectorType()) {
	case VectorType::CONSTANT_VECTOR:
		if (ConstantVector::IsNull(last_key)) {
			mask.SetAllInvalid(input.size());
		} else {
			mask.SetAllValid(input.size());
		}
		break;
	case VectorType::FLAT_VECTOR:
		mask.Copy(FlatVector::Validity(last_key), input.size());
		break;
	default: {
		UnifiedVectorFormat key_data;
		last_key.ToUnifiedFormat(key_data);
		if (key_data.validity.CannotHaveNull()) {
			mask.SetAllValid(input.size());
		} else {
			for (idx_t i = 0; i < input.size(); i++) {
				auto key_idx = key_data.sel->get_index(i);
				mask.Set(i, key_data.validity.RowIsValid(key_idx));
			}
		}
		break;
	}
	}

	auto count_star = FlatVector::GetData<int64_t>(info.result_chunk.data[0]);
	auto count_non_null = FlatVector::GetData<int64_t>(info.result_chunk.data[1]);
	for (idx_t i = 0; i < input.size(); i++) {
		D_ASSERT(count_star[i] >= count_non_null[i]);
		bool_result[i] = match_sel.get_index(i) != 0;
		if (!bool_result[i] && count_star[i] > count_non_null[i]) {
			mask.SetInvalid(i);
		}
		if (count_star[i] == 0) {
			mask.SetValid(i);
		}
	}
}

static void MaterializeExecutionEmptyMarkJoinProbe(const ExecutionHashJoinProbeBinding &binding, DataChunk &input,
                                                   idx_t count, DataChunk &result,
                                                   optional_ptr<ExecutionOperatorStageRecorder> recorder) {
	if (count != input.size()) {
		throw InternalException("execution native empty MARK probe must materialize every input row");
	}
	{
		ExecutionOperatorStageTimer timer(recorder, "reference_probe_output");
		ReferenceExecutionHashJoinProbeOutputColumns(binding, input, result);
	}
	{
		ExecutionOperatorStageTimer timer(recorder, "empty_mark_probe_vector");
		auto &mark_vector = result.data.back();
		mark_vector.SetVectorType(VectorType::FLAT_VECTOR);
		FlatVector::SetSize(mark_vector, count_t(count));
		auto bool_result = FlatVector::GetDataMutable<bool>(mark_vector);
		auto &mask = FlatVector::ValidityMutable(mark_vector);
		// As in ConstructEmptyJoinResult: every row is a non-match, which is false unless the build side held only
		// NULLs, which makes it unknown
		if (binding.hash_table->has_filtered_null) {
			mask.SetAllInvalid(count);
		} else {
			mask.SetAllValid(count);
		}
		for (idx_t i = 0; i < count; i++) {
			bool_result[i] = false;
		}
	}
	result.SetChildCardinality(count);
}

void ExecutionMaterializeHashJoinProbe(const ExecutionHashJoinProbeBinding &binding, DataChunk &input,
                                       Vector &row_pointers, const SelectionVector &match_sel, idx_t count,
                                       DataChunk &result, optional_ptr<ExecutionOperatorStageRecorder> recorder,
                                       ExecutionHashJoinProbeOutputProof output_proof) {
	if (!binding.ready || !binding.hash_table) {
		throw InternalException("execution native hash join probe materialization requires a bound hash join table");
	}
	if (binding.layout_kind == ExecutionHashJoinProbeLayoutKind::PERFECT_HASH_TABLE) {
		throw InternalException("execution native regular hash join materialization received a perfect hash layout");
	}
	if (binding.output_mode == ExecutionHashJoinProbeOutputMode::NONE) {
		throw InternalException("execution native hash join probe materialization requires an output mode");
	}
	if (binding.output_mode == ExecutionHashJoinProbeOutputMode::MARK_BUILD_ONLY) {
		throw InternalException("execution native hash join mark-only probe does not materialize rows");
	}
	auto expected_column_count = binding.lhs_output_column_indices.size();
	if (binding.output_mode == ExecutionHashJoinProbeOutputMode::MATCHED_PROBE_AND_BUILD ||
	    binding.output_mode == ExecutionHashJoinProbeOutputMode::LEFT_PROBE_AND_BUILD) {
		expected_column_count += binding.rhs_output_column_count;
	} else if (binding.output_mode == ExecutionHashJoinProbeOutputMode::MARK_PROBE) {
		expected_column_count++;
	}
	if (expected_column_count != result.ColumnCount()) {
		throw InternalException("execution native hash join probe output column count mismatch");
	}
	if (binding.output_mode == ExecutionHashJoinProbeOutputMode::MARK_PROBE) {
		if (binding.correlated_mark_counts_required) {
			ExecutionOperatorStageTimer timer(recorder, "correlated_mark_probe");
			MaterializeExecutionCorrelatedMarkJoinProbe(binding, input, match_sel, count, result);
			return;
		}
		if (binding.empty_build_side) {
			MaterializeExecutionEmptyMarkJoinProbe(binding, input, count, result, recorder);
			return;
		}
		if (count != input.size()) {
			throw InternalException("execution native hash join MARK probe must materialize every input row");
		}
		{
			ExecutionOperatorStageTimer timer(recorder, "reference_probe_output");
			ReferenceExecutionHashJoinProbeOutputColumns(binding, input, result);
		}
		auto &mark_vector = result.data.back();
		bool *bool_result;
		ValidityMask *mask;
		{
			ExecutionOperatorStageTimer timer(recorder, "mark_probe_vector");
			mark_vector.SetVectorType(VectorType::FLAT_VECTOR);
			FlatVector::SetSize(mark_vector, count_t(count));
			bool_result = FlatVector::GetDataMutable<bool>(mark_vector);
			mask = &FlatVector::ValidityMutable(mark_vector);
			mask->SetAllValid(count);
			for (idx_t i = 0; i < count; i++) {
				bool_result[i] = match_sel.get_index(i) != 0;
			}
		}
		{
			ExecutionOperatorStageTimer timer(recorder, "mark_probe_key_nulls");
			for (idx_t key_idx = 0; key_idx < binding.probe_key_input_indices.size(); key_idx++) {
				if (binding.hash_table->NullValuesAreEqual(key_idx)) {
					continue;
				}
				auto input_col = binding.probe_key_input_indices[key_idx];
				if (input_col >= input.ColumnCount()) {
					throw InternalException("execution native hash join MARK probe key column index out of range");
				}
				UnifiedVectorFormat key_data;
				input.data[input_col].ToUnifiedFormat(key_data);
				if (!key_data.validity.CanHaveNull()) {
					continue;
				}
				for (idx_t i = 0; i < count; i++) {
					auto key_row = key_data.sel->get_index(i);
					if (!key_data.validity.RowIsValidUnsafe(key_row)) {
						mask->SetInvalid(i);
					}
				}
			}
		}
		if (binding.hash_table->has_filtered_null) {
			ExecutionOperatorStageTimer timer(recorder, "mark_probe_build_nulls");
			for (idx_t i = 0; i < count; i++) {
				if (!bool_result[i]) {
					mask->SetInvalid(i);
				}
			}
		}
		result.SetChildCardinality(count);
		return;
	}
	const bool all_probe_rows_selected =
	    count == input.size() && ExecutionHashJoinProbeSelectionIsIdentity(match_sel, count);
	{
		ExecutionOperatorStageTimer timer(recorder,
		                                  all_probe_rows_selected ? "reference_probe_output" : "slice_probe_output");
		if (all_probe_rows_selected) {
			ReferenceExecutionHashJoinProbeOutputColumns(binding, input, result);
		} else {
			for (idx_t col_idx = 0; col_idx < binding.lhs_output_column_indices.size(); col_idx++) {
				auto input_col = binding.lhs_output_column_indices[col_idx];
				if (input_col >= input.ColumnCount()) {
					throw InternalException("execution native hash join probe output column index out of range");
				}
				result.data[col_idx].Slice(input.data[input_col], match_sel, count);
			}
		}
	}
	if (binding.output_mode == ExecutionHashJoinProbeOutputMode::MATCHED_PROBE_AND_BUILD ||
	    binding.output_mode == ExecutionHashJoinProbeOutputMode::LEFT_PROBE_AND_BUILD) {
		ExecutionOperatorStageTimer timer(recorder, "gather_build_payload");
		const auto rhs_offset = binding.lhs_output_column_indices.size();
		if (output_proof.BuildOutputsAreProbeColumns()) {
			auto &rhs_aliases = output_proof.ExactRHSOutputProbeInputIndices();
			if (rhs_aliases.size() != binding.rhs_output_column_count) {
				throw InternalException("execution exact hash join RHS alias count mismatch");
			}
			for (idx_t rhs_idx = 0; rhs_idx < binding.rhs_output_column_count; rhs_idx++) {
				const auto input_col = rhs_aliases[rhs_idx];
				if (input_col == DConstants::INVALID_INDEX || input_col >= input.ColumnCount() ||
				    input.data[input_col].GetType() != result.data[rhs_offset + rhs_idx].GetType()) {
					throw InternalException("execution exact hash join RHS alias is invalid");
				}
				if (all_probe_rows_selected) {
					result.data[rhs_offset + rhs_idx].Reference(input.data[input_col]);
				} else {
					result.data[rhs_offset + rhs_idx].Slice(input.data[input_col], match_sel, count);
				}
			}
		} else {
			binding.hash_table->GatherRHS(row_pointers, *FlatVector::IncrementalSelectionVector(), count, result,
			                              rhs_offset, *binding.rhs_dictionary_owners);
		}
	}
	result.SetChildCardinality(count);
}

const buffer_ptr<DictionaryEntry> &ExecutionHashJoinPerfectRHSDictionary(const ExecutionHashJoinProbeBinding &binding,
                                                                         idx_t rhs_output_idx) {
	D_ASSERT(binding.layout_kind == ExecutionHashJoinProbeLayoutKind::PERFECT_HASH_TABLE);
	D_ASSERT(rhs_output_idx < binding.perfect_layout.rhs_dictionary_buffers.size());
	return binding.rhs_dictionary_owners->GetEntry(rhs_output_idx,
	                                               binding.perfect_layout.rhs_dictionary_buffers[rhs_output_idx]);
}

bool ExecutionTryDirectGatherHashJoinRHSFixedColumn(const ExecutionHashJoinProbeBinding &binding, Vector &row_pointers,
                                                    idx_t count, idx_t rhs_output_idx, Vector &result) {
	if (!binding.ready || !binding.hash_table ||
	    binding.layout_kind != ExecutionHashJoinProbeLayoutKind::REGULAR_HASH_TABLE ||
	    binding.output_mode != ExecutionHashJoinProbeOutputMode::MATCHED_PROBE_AND_BUILD ||
	    row_pointers.GetVectorType() != VectorType::FLAT_VECTOR) {
		return false;
	}
	if (rhs_output_idx >= binding.rhs_output_column_count ||
	    (rhs_output_idx < binding.rhs_output_requires_global_dictionary.size() &&
	     binding.rhs_output_requires_global_dictionary[rhs_output_idx])) {
		// a required global dictionary is emitted by the native gather, never flattened
		return false;
	}
	const auto join_output_idx = binding.lhs_output_column_indices.size() + rhs_output_idx;
	if (join_output_idx >= binding.output_types.size() || result.GetType() != binding.output_types[join_output_idx]) {
		return false;
	}
	return binding.hash_table->TryGatherRHSColumnFlat(row_pointers, *FlatVector::IncrementalSelectionVector(), count,
	                                                  rhs_output_idx, result);
}

void ExecutionGatherHashJoinRHSColumn(const ExecutionHashJoinProbeBinding &binding, Vector &row_pointers, idx_t count,
                                      idx_t rhs_output_idx, Vector &result) {
	if (ExecutionTryDirectGatherHashJoinRHSFixedColumn(binding, row_pointers, count, rhs_output_idx, result)) {
		return;
	}
	if (!binding.ready || !binding.hash_table ||
	    binding.layout_kind != ExecutionHashJoinProbeLayoutKind::REGULAR_HASH_TABLE ||
	    binding.output_mode != ExecutionHashJoinProbeOutputMode::MATCHED_PROBE_AND_BUILD ||
	    rhs_output_idx >= binding.rhs_output_column_count) {
		throw InternalException("execution native hash join RHS gather requires a regular matched probe binding");
	}
	const auto join_output_idx = binding.lhs_output_column_indices.size() + rhs_output_idx;
	if (join_output_idx >= binding.output_types.size() || result.GetType() != binding.output_types[join_output_idx]) {
		throw InternalException("execution native hash join RHS gather type mismatch");
	}
	binding.hash_table->GatherRHSColumn(row_pointers, *FlatVector::IncrementalSelectionVector(), count, rhs_output_idx,
	                                    result, *binding.rhs_dictionary_owners);
}

bool ExecutionGetHashJoinRHSFixedColumnSource(const ExecutionHashJoinProbeBinding &binding, idx_t rhs_output_idx,
                                              ExecutionHashJoinRHSFixedColumnSource &source) {
	source = ExecutionHashJoinRHSFixedColumnSource();
	if (!binding.ready || binding.layout_kind != ExecutionHashJoinProbeLayoutKind::REGULAR_HASH_TABLE ||
	    binding.output_mode != ExecutionHashJoinProbeOutputMode::MATCHED_PROBE_AND_BUILD ||
	    rhs_output_idx >= binding.rhs_fixed_column_sources.size()) {
		source.blocker = "hash-join-rhs-source-binding-shape";
		return false;
	}
	source = binding.rhs_fixed_column_sources[rhs_output_idx];
	return source.ready;
}

bool ExecutionMaterializeHashJoinProbeProjectionSources(const ExecutionHashJoinProbeBinding &binding, DataChunk &input,
                                                        Vector &row_pointers, const SelectionVector &match_sel,
                                                        idx_t count, const vector<uint8_t> &referenced_columns,
                                                        DataChunk &result,
                                                        optional_ptr<ExecutionOperatorStageRecorder> recorder,
                                                        optional_ptr<const SelectionVector> perfect_build_sel,
                                                        ExecutionHashJoinProbeOutputProof output_proof) {
	if (!binding.ready) {
		throw InternalException(
		    "execution native hash join projection-source materialization requires a bound hash join table");
	}
	const bool regular_hash_join = binding.layout_kind == ExecutionHashJoinProbeLayoutKind::REGULAR_HASH_TABLE;
	const bool perfect_hash_join = binding.layout_kind == ExecutionHashJoinProbeLayoutKind::PERFECT_HASH_TABLE;
	if ((!regular_hash_join && !perfect_hash_join) || (regular_hash_join && !binding.hash_table) ||
	    (perfect_hash_join && (!binding.perfect_layout.ready || !perfect_build_sel))) {
		return false;
	}
	if (binding.output_mode != ExecutionHashJoinProbeOutputMode::MATCHED_PROBE_AND_BUILD &&
	    binding.output_mode != ExecutionHashJoinProbeOutputMode::MATCHED_PROBE_ONLY &&
	    binding.output_mode != ExecutionHashJoinProbeOutputMode::UNMATCHED_PROBE_ONLY) {
		return false;
	}
	auto expected_column_count = binding.lhs_output_column_indices.size();
	if (binding.output_mode == ExecutionHashJoinProbeOutputMode::MATCHED_PROBE_AND_BUILD) {
		expected_column_count += binding.rhs_output_column_count;
	}
	if (expected_column_count != result.ColumnCount() || expected_column_count != referenced_columns.size()) {
		throw InternalException("execution native hash join projection-source column count mismatch");
	}
	const bool all_probe_rows_selected =
	    regular_hash_join ? count == input.size() && ExecutionHashJoinProbeSelectionIsIdentity(match_sel, count)
	                      : count == input.size();
	{
		ExecutionOperatorStageTimer timer(recorder,
		                                  all_probe_rows_selected ? "reference_probe_sources" : "slice_probe_sources");
		for (idx_t col_idx = 0; col_idx < binding.lhs_output_column_indices.size(); col_idx++) {
			if (!referenced_columns[col_idx]) {
				continue;
			}
			auto input_col = binding.lhs_output_column_indices[col_idx];
			if (input_col >= input.ColumnCount()) {
				throw InternalException("execution native hash join projection-source column index out of range");
			}
			if (input.data[input_col].GetType() != result.data[col_idx].GetType()) {
				return false;
			}
			if (all_probe_rows_selected) {
				result.data[col_idx].Reference(input.data[input_col]);
			} else {
				result.data[col_idx].Slice(input.data[input_col], match_sel, count);
			}
		}
	}
	if (binding.output_mode == ExecutionHashJoinProbeOutputMode::MATCHED_PROBE_AND_BUILD) {
		ExecutionOperatorStageTimer timer(recorder,
		                                  regular_hash_join ? "gather_build_sources" : "dictionary_build_sources");
		const auto rhs_offset = binding.lhs_output_column_indices.size();
		const auto rhs_output_count = binding.rhs_output_column_count;
		for (idx_t rhs_col_idx = 0; rhs_col_idx < rhs_output_count; rhs_col_idx++) {
			const auto output_col_idx = rhs_offset + rhs_col_idx;
			if (!referenced_columns[output_col_idx]) {
				continue;
			}
			if (regular_hash_join) {
				if (output_proof.BuildOutputsAreProbeColumns()) {
					auto &rhs_aliases = output_proof.ExactRHSOutputProbeInputIndices();
					if (rhs_col_idx >= rhs_aliases.size()) {
						return false;
					}
					const auto input_col = rhs_aliases[rhs_col_idx];
					if (input_col == DConstants::INVALID_INDEX || input_col >= input.ColumnCount() ||
					    input.data[input_col].GetType() != result.data[output_col_idx].GetType()) {
						return false;
					}
					if (all_probe_rows_selected) {
						result.data[output_col_idx].Reference(input.data[input_col]);
					} else {
						result.data[output_col_idx].Slice(input.data[input_col], match_sel, count);
					}
				} else {
					binding.hash_table->GatherRHSColumn(row_pointers, *FlatVector::IncrementalSelectionVector(), count,
					                                    rhs_col_idx, result.data[output_col_idx],
					                                    *binding.rhs_dictionary_owners);
				}
			} else {
				auto &result_vector = result.data[output_col_idx];
				if (result_vector.GetType() != binding.perfect_layout.rhs_output_types[rhs_col_idx]) {
					throw InternalException("execution native perfect hash join projection-source RHS type mismatch");
				}
				result_vector.Dictionary(ExecutionHashJoinPerfectRHSDictionary(binding, rhs_col_idx),
				                         *perfect_build_sel, count);
			}
		}
	}
	result.SetChildCardinality(count);
	return true;
}

void ExecutionMaterializePerfectHashJoinProbe(const ExecutionHashJoinProbeBinding &binding, DataChunk &input,
                                              const SelectionVector &probe_sel, const SelectionVector &build_sel,
                                              idx_t count, DataChunk &result,
                                              optional_ptr<ExecutionOperatorStageRecorder> recorder) {
	if (!binding.ready || binding.layout_kind != ExecutionHashJoinProbeLayoutKind::PERFECT_HASH_TABLE ||
	    !binding.perfect_layout.ready) {
		throw InternalException("execution native perfect hash join materialization requires a perfect hash layout");
	}
	if (binding.output_mode != ExecutionHashJoinProbeOutputMode::MATCHED_PROBE_AND_BUILD &&
	    binding.output_mode != ExecutionHashJoinProbeOutputMode::MATCHED_PROBE_ONLY &&
	    binding.output_mode != ExecutionHashJoinProbeOutputMode::UNMATCHED_PROBE_ONLY) {
		throw InternalException(
		    "execution native perfect hash join materialization requires an inner probe output mode");
	}
	auto expected_column_count = binding.lhs_output_column_indices.size();
	if (binding.output_mode == ExecutionHashJoinProbeOutputMode::MATCHED_PROBE_AND_BUILD) {
		expected_column_count += binding.rhs_output_column_count;
	}
	if (expected_column_count != result.ColumnCount()) {
		throw InternalException("execution native perfect hash join output column count mismatch");
	}
	const bool all_probe_rows_selected = count == input.size();
	{
		ExecutionOperatorStageTimer timer(recorder,
		                                  all_probe_rows_selected ? "reference_probe_output" : "slice_probe_output");
		for (idx_t col_idx = 0; col_idx < binding.lhs_output_column_indices.size(); col_idx++) {
			auto input_col = binding.lhs_output_column_indices[col_idx];
			if (input_col >= input.ColumnCount()) {
				throw InternalException("execution native perfect hash join output column index out of range");
			}
			if (all_probe_rows_selected) {
				result.data[col_idx].Reference(input.data[input_col]);
			} else {
				result.data[col_idx].Slice(input.data[input_col], probe_sel, count);
			}
		}
	}
	if (binding.output_mode == ExecutionHashJoinProbeOutputMode::MATCHED_PROBE_AND_BUILD) {
		ExecutionOperatorStageTimer timer(recorder, "dictionary_build_payload");
		auto rhs_offset = binding.lhs_output_column_indices.size();
		for (idx_t rhs_col_idx = 0; rhs_col_idx < binding.rhs_output_column_count; rhs_col_idx++) {
			auto &result_vector = result.data[rhs_offset + rhs_col_idx];
			if (result_vector.GetType() != binding.perfect_layout.rhs_output_types[rhs_col_idx]) {
				throw InternalException("execution native perfect hash join RHS output type mismatch");
			}
			result_vector.Dictionary(ExecutionHashJoinPerfectRHSDictionary(binding, rhs_col_idx), build_sel, count);
		}
	}
	result.SetChildCardinality(count);
}

void ExecutionMaterializeHashJoinResidualSources(const ExecutionHashJoinProbeBinding &binding, DataChunk &input,
                                                 Vector &row_pointers, const SelectionVector &match_sel, idx_t count,
                                                 DataChunk &residual_sources,
                                                 optional_ptr<ExecutionOperatorStageRecorder> recorder) {
	if (!binding.ready || !binding.hash_table) {
		throw InternalException("execution native hash join residual materialization requires a bound hash join table");
	}
	if (binding.residual_sources.size() != residual_sources.ColumnCount()) {
		throw InternalException("execution native hash join residual source column count mismatch");
	}
	for (auto &source : binding.residual_sources) {
		if (source.source_index >= residual_sources.ColumnCount()) {
			throw InternalException("execution native hash join residual source index out of range");
		}
		auto &target = residual_sources.data[source.source_index];
		if (target.GetType() != source.type) {
			throw InternalException("execution native hash join residual source type mismatch");
		}
		switch (source.kind) {
		case ExecutionHashJoinResidualSourceKind::PROBE: {
			ExecutionOperatorStageTimer timer(recorder, "materialize_probe_source");
			if (source.input_index >= input.ColumnCount()) {
				throw InternalException("execution native hash join residual probe source out of range");
			}
			target.Slice(input.data[source.input_index], match_sel, count);
			break;
		}
		case ExecutionHashJoinResidualSourceKind::BUILD: {
			ExecutionOperatorStageTimer timer(recorder, "materialize_build_source");
			binding.hash_table->GetDataCollection().Gather(row_pointers, *FlatVector::IncrementalSelectionVector(),
			                                               count, source.input_index, target,
			                                               *FlatVector::IncrementalSelectionVector(), nullptr);
			FlatVector::SetSize(target, count_t(count));
			break;
		}
		default:
			throw InternalException("execution native hash join residual source kind is unknown");
		}
	}
	residual_sources.SetChildCardinality(count);
}

void ExecutionMaterializeHashJoinProbeLeftUnmatched(const ExecutionHashJoinProbeBinding &binding, DataChunk &input,
                                                    const SelectionVector &unmatched_sel, idx_t count,
                                                    DataChunk &result,
                                                    optional_ptr<ExecutionOperatorStageRecorder> recorder) {
	if (!binding.ready || !binding.hash_table) {
		throw InternalException(
		    "execution native LEFT hash join unmatched materialization requires a bound hash join table");
	}
	if (binding.output_mode != ExecutionHashJoinProbeOutputMode::LEFT_PROBE_AND_BUILD) {
		throw InternalException("execution native LEFT hash join unmatched materialization requires LEFT output mode");
	}
	auto expected_column_count = binding.lhs_output_column_indices.size() + binding.rhs_output_column_count;
	if (expected_column_count != result.ColumnCount()) {
		throw InternalException("execution native LEFT hash join unmatched output column count mismatch");
	}
	{
		ExecutionOperatorStageTimer timer(recorder, "slice_probe_output");
		for (idx_t col_idx = 0; col_idx < binding.lhs_output_column_indices.size(); col_idx++) {
			auto input_col = binding.lhs_output_column_indices[col_idx];
			if (input_col >= input.ColumnCount()) {
				throw InternalException("execution native LEFT hash join unmatched output column index out of range");
			}
			result.data[col_idx].Slice(input.data[input_col], unmatched_sel, count);
		}
	}
	{
		ExecutionOperatorStageTimer timer(recorder, "null_build_payload");
		auto rhs_offset = binding.lhs_output_column_indices.size();
		binding.hash_table->GatherRHSMisses(count, result, rhs_offset, *binding.rhs_dictionary_owners);
	}
	result.SetChildCardinality(count);
}

void ExecutionMaterializeHashJoinProbeLeft(const ExecutionHashJoinProbeBinding &binding, DataChunk &input,
                                           Vector &row_pointers, const SelectionVector &match_sel, idx_t match_count,
                                           DataChunk &result, optional_ptr<ExecutionOperatorStageRecorder> recorder) {
	if (!binding.ready || !binding.hash_table ||
	    binding.output_mode != ExecutionHashJoinProbeOutputMode::LEFT_PROBE_AND_BUILD) {
		throw InternalException("execution native LEFT hash join materialization requires a bound LEFT join table");
	}
	const auto rhs_offset = binding.lhs_output_column_indices.size();
	if (rhs_offset + binding.rhs_output_column_count != result.ColumnCount()) {
		throw InternalException("execution native LEFT hash join output column count mismatch");
	}
	for (idx_t col_idx = 0; col_idx < rhs_offset; col_idx++) {
		result.data[col_idx].Reference(input.data[binding.lhs_output_column_indices[col_idx]]);
	}
	{
		ExecutionOperatorStageTimer timer(recorder, "gather_build_payload");
		binding.hash_table->GatherRHSMatches(row_pointers, match_sel, match_count, input.size(), result, rhs_offset,
		                                     *binding.rhs_dictionary_owners);
	}
	result.SetChildCardinality(input.size());
}

OperatorResultType PhysicalHashJoin::ExecuteInternal(ExecutionContext &context, DataChunk &input, DataChunk &chunk,
                                                     GlobalOperatorState &gstate, OperatorState &state_p) const {
	auto &state = state_p.Cast<HashJoinOperatorState>();
	auto &sink = sink_state->Cast<HashJoinGlobalSinkState>();
	D_ASSERT(sink.finalized);
	D_ASSERT(!sink.scanned_data);

	if (sink.hash_table->Count() == 0) {
		if (sink.hash_table->HasUncorrelatedMarkJoin()) {
			state.lhs_join_keys.Reset();
			state.probe_executor.Execute(input, state.lhs_join_keys);
			state.lhs_probe_data.ReferenceColumns(input, lhs_probe_columns.col_idxs);
			sink.hash_table->ConstructMarkJoinResult(state.lhs_join_keys, state.lhs_probe_data, chunk);
			return OperatorResultType::NEED_MORE_INPUT;
		}
		if (EmptyResultIfRHSIsEmpty()) {
			return OperatorResultType::FINISHED;
		}
		// for empty result, only need output columns (no predicate evaluation)
		state.lhs_output_data.ReferenceColumns(input, lhs_output_columns.col_idxs);
		ConstructEmptyJoinResult(sink.hash_table->join_type, sink.hash_table->has_filtered_null, state.lhs_output_data,
		                         chunk);
		return OperatorResultType::NEED_MORE_INPUT;
	}

	if (sink.external && !state.initialized) {
		// some initialization for external hash join
		if (state.spill_chunk.ColumnCount() == 0) {
			// a reused state (recursive CTE) can have been created while the join was in-memory.
			// Every Finalize decides again whether the join is external
			state.spill_chunk.Initialize(BufferAllocator::Get(context.client), sink.probe_types,
			                             vector<bool>(sink.probe_types.size(), false));
		}
		if (!sink.probe_spill) {
			sink.InitializeProbeSpill();
		}
		state.spill_state = sink.probe_spill->RegisterThread();
		state.initialized = true;
	}

	if (state.scan_structure.is_null) {
		// probe the HT, start by resolving the join keys for the left chunk
		state.lhs_join_keys.Reset();
		state.probe_executor.Execute(input, state.lhs_join_keys);

		// perform the actual probe
		if (sink.external) {
			sink.hash_table->ProbeAndSpill(state.scan_structure, state.lhs_join_keys, state.join_key_state,
			                               state.probe_state, input, *sink.probe_spill, state.spill_state,
			                               state.spill_chunk);
		} else {
			sink.hash_table->Probe(state.scan_structure, state.lhs_join_keys, state.join_key_state, state.probe_state);
		}
	}

	// pass probe data and mapping to Next
	state.lhs_probe_data.ReferenceColumns(input, lhs_probe_columns.col_idxs);
	state.scan_structure.Next(state.lhs_join_keys, state.lhs_probe_data, chunk);

	if (state.scan_structure.PointersExhausted() && chunk.size() == 0) {
		state.scan_structure.is_null = true;
		return OperatorResultType::NEED_MORE_INPUT;
	}
	return OperatorResultType::HAVE_MORE_OUTPUT;
}

//===--------------------------------------------------------------------===//
// Source
//===--------------------------------------------------------------------===//
enum class HashJoinSourceStage : uint8_t { INIT, BUILD, PROBE, SCAN_HT, DONE };

class HashJoinLocalSourceState;

class HashJoinGlobalSourceState : public GlobalSourceState {
public:
	HashJoinGlobalSourceState(const PhysicalHashJoin &op, ClientContext &context);

	//! Initialize this source state using the info in the sink
	void Initialize(HashJoinGlobalSinkState &sink);
	//! Try to prepare the next stage
	bool TryPrepareNextStage(HashJoinGlobalSinkState &sink);
	//! Prepare the next build/probe/scan_ht stage for external hash join (must hold lock)
	void PrepareBuild(HashJoinGlobalSinkState &sink);
	void PrepareProbe(HashJoinGlobalSinkState &sink);
	void PrepareScanHT(HashJoinGlobalSinkState &sink);
	//! Assigns a task to a local source state
	bool AssignTask(HashJoinGlobalSinkState &sink, HashJoinLocalSourceState &lstate);

	idx_t MaxThreads() override {
		D_ASSERT(op.sink_state);
		auto &gstate = op.sink_state->Cast<HashJoinGlobalSinkState>();

		idx_t count;
		if (gstate.probe_spill) {
			count = probe_count;
		} else if (PropagatesBuildSide(op.join_type)) {
			count = gstate.hash_table->Count();
		} else {
			return 0;
		}
		// An in-memory source only scans the build rows for output after probing.
		idx_t chunks_per_thread = gstate.external ? 120 : 32;
		if (ClientConfig::GetConfig(gstate.context).verify_parallelism) {
			chunks_per_thread = 1;
		}
		return count / (STANDARD_VECTOR_SIZE * chunks_per_thread);
	}

	bool SupportsReuse() const override {
		return true;
	}

public:
	const PhysicalHashJoin &op;

	//! For synchronizing the external hash join
	atomic<HashJoinSourceStage> global_stage;

	//! For HT build synchronization
	idx_t build_chunk_idx = DConstants::INVALID_INDEX;
	idx_t build_chunk_count;
	idx_t build_chunk_done;
	idx_t build_chunks_per_thread = DConstants::INVALID_INDEX;

	//! For probe synchronization
	atomic<idx_t> probe_chunk_count;
	atomic<idx_t> probe_chunk_done;
	//! Last reported progress, also used while partition masks are being updated
	MonotonicProgress external_progress;

	//! To determine the number of threads
	idx_t probe_count;

	//! For full/outer synchronization
	idx_t full_outer_chunk_idx = DConstants::INVALID_INDEX;
	atomic<idx_t> full_outer_chunk_count;
	atomic<idx_t> full_outer_chunk_done;
	//! Chunks of the full/outer scan that have been scanned, updated while scanning (for progress)
	atomic<idx_t> full_outer_chunk_progress;
	idx_t full_outer_chunks_per_thread = DConstants::INVALID_INDEX;

	vector<InterruptState> blocked_tasks;

private:
	void ResetState(ClientContext &context) {
		global_stage = HashJoinSourceStage::INIT;
		build_chunk_idx = DConstants::INVALID_INDEX;
		build_chunk_count = 0;
		build_chunk_done = 0;
		build_chunks_per_thread = DConstants::INVALID_INDEX;
		probe_chunk_count = 0;
		probe_chunk_done = 0;
		external_progress.Reset();
		probe_count = op.children[0].get().estimated_cardinality;
		full_outer_chunk_idx = DConstants::INVALID_INDEX;
		full_outer_chunk_count = 0;
		full_outer_chunk_done = 0;
		full_outer_chunk_progress = 0;
		full_outer_chunks_per_thread = DConstants::INVALID_INDEX;
		blocked_tasks.clear();
		GlobalSourceState::Reset(context);
	}

public:
	void Reset(ClientContext &context) override {
		ResetState(context);
	}
};

class HashJoinLocalSourceState : public LocalSourceState {
public:
	HashJoinLocalSourceState(ExecutionContext &context, GlobalSourceState &gstate, const PhysicalHashJoin &op,
	                         const HashJoinGlobalSinkState &sink, Allocator &allocator);

	//! Do the work this thread has been assigned
	void ExecuteTask(HashJoinGlobalSinkState &sink, HashJoinGlobalSourceState &gstate, DataChunk &chunk);
	//! Whether this thread has finished the work it has been assigned
	bool TaskFinished() const;
	//! Build, probe and scan for external hash join
	void ExternalBuild(HashJoinGlobalSinkState &sink, HashJoinGlobalSourceState &gstate);
	void ExternalProbe(HashJoinGlobalSinkState &sink, HashJoinGlobalSourceState &gstate, DataChunk &chunk);
	void ExternalScanHT(HashJoinGlobalSinkState &sink, HashJoinGlobalSourceState &gstate, DataChunk &chunk);

public:
	const PhysicalHashJoin &op;
	//! The stage that this thread was assigned work for
	HashJoinSourceStage local_stage;
	//! Vector with pointers here so we don't have to re-initialize
	Vector addresses;

	//! Chunks assigned to this thread for building the pointer table
	idx_t build_chunk_idx_from = DConstants::INVALID_INDEX;
	idx_t build_chunk_idx_to = DConstants::INVALID_INDEX;

	//! Local scan state for probe spill
	ColumnDataConsumerScanState probe_local_scan;
	//! Chunks for holding the scanned probe collection
	DataChunk lhs_probe_chunk;
	DataChunk lhs_join_keys;
	DataChunk lhs_probe_data;
	DataChunk lhs_output_data;
	TupleDataChunkState join_key_state;
	ExpressionExecutor lhs_join_key_executor;

	//! Scan structure for the external probe
	JoinHashTable::ScanStructure scan_structure;
	JoinHashTable::ProbeState probe_state;
	bool empty_ht_probe_in_progress = false;

	//! Chunks assigned to this thread for a full/outer scan
	idx_t full_outer_chunk_idx_from = DConstants::INVALID_INDEX;
	idx_t full_outer_chunk_idx_to = DConstants::INVALID_INDEX;
	unique_ptr<JoinHTScanState> full_outer_scan_state;
	//! Chunks of the current full/outer scan that were added to the global progress
	idx_t full_outer_chunks_reported = 0;

private:
	void ResetState() {
		local_stage = HashJoinSourceStage::INIT;
		build_chunk_idx_from = DConstants::INVALID_INDEX;
		build_chunk_idx_to = DConstants::INVALID_INDEX;
		probe_local_scan.allocator = nullptr;
		probe_local_scan.current_chunk_state.handles.clear();
		probe_local_scan.current_chunk_state.properties = ColumnDataScanProperties::ALLOW_ZERO_COPY;
		probe_local_scan.chunk_index = DConstants::INVALID_INDEX;
		lhs_probe_chunk.Reset();
		lhs_join_keys.Reset();
		lhs_probe_data.Reset();
		lhs_output_data.Reset();
		TupleDataCollection::InitializeChunkState(join_key_state, op.condition_types);
		scan_structure.Reset();
		empty_ht_probe_in_progress = false;
		full_outer_chunk_idx_from = DConstants::INVALID_INDEX;
		full_outer_chunk_idx_to = DConstants::INVALID_INDEX;
		full_outer_scan_state.reset();
		full_outer_chunks_reported = 0;
	}

public:
	bool SupportsReuse() const override {
		return true;
	}

	void Reset(ExecutionContext &context, GlobalSourceState &gstate_p) override {
		ResetState();
	}
};

unique_ptr<GlobalSourceState> PhysicalHashJoin::GetGlobalSourceState(ClientContext &context) const {
	return make_uniq<HashJoinGlobalSourceState>(*this, context);
}

unique_ptr<LocalSourceState> PhysicalHashJoin::GetLocalSourceState(ExecutionContext &context,
                                                                   GlobalSourceState &gstate) const {
	return make_uniq<HashJoinLocalSourceState>(context, gstate, *this, sink_state->Cast<HashJoinGlobalSinkState>(),
	                                           BufferAllocator::Get(context.client));
}

HashJoinGlobalSourceState::HashJoinGlobalSourceState(const PhysicalHashJoin &op, ClientContext &context) : op(op) {
	ResetState(context);
}

void HashJoinGlobalSourceState::Initialize(HashJoinGlobalSinkState &sink) {
	annotated_lock_guard<annotated_mutex> guard(lock);
	if (global_stage != HashJoinSourceStage::INIT) {
		// Another thread initialized
		return;
	}

	// Finalize the probe spill
	if (sink.probe_spill) {
		sink.probe_spill->Finalize();
	}

	global_stage = HashJoinSourceStage::PROBE;
	TryPrepareNextStage(sink);
}

bool HashJoinGlobalSourceState::TryPrepareNextStage(HashJoinGlobalSinkState &sink) {
	switch (global_stage.load()) {
	case HashJoinSourceStage::BUILD:
		if (build_chunk_done == build_chunk_count) {
			sink.hash_table->GetDataCollection().VerifyEverythingPinned();
			sink.hash_table->MarkFinalized();
			PrepareProbe(sink);
			return true;
		}
		break;
	case HashJoinSourceStage::PROBE:
		if (probe_chunk_done == probe_chunk_count) {
			if (PropagatesBuildSide(op.join_type)) {
				PrepareScanHT(sink);
			} else {
				PrepareBuild(sink);
			}
			return true;
		}
		break;
	case HashJoinSourceStage::SCAN_HT:
		if (full_outer_chunk_done == full_outer_chunk_count) {
			PrepareBuild(sink);
			return true;
		}
		break;
	default:
		break;
	}
	return false;
}

void HashJoinGlobalSourceState::PrepareBuild(HashJoinGlobalSinkState &sink) {
	D_ASSERT(global_stage != HashJoinSourceStage::BUILD);
	auto &ht = *sink.hash_table;

	// Update remaining size
	sink.temporary_memory_state->SetRemainingSizeAndUpdateReservation(
	    sink.context.GetContext(), ht.GetRemainingSize() + sink.probe_side_requirement);

	// Try to put the next partitions in the block collection of the HT
	if (!sink.external || !ht.PrepareExternalFinalize(sink.GetMaxExternalHTSize())) {
		global_stage = HashJoinSourceStage::DONE;
		sink.temporary_memory_state->SetZero();
		return;
	}

	auto &data_collection = ht.GetDataCollection();
	if (data_collection.Count() == 0 && op.EmptyResultIfRHSIsEmpty()) {
		ht.Reset();
		PrepareBuild(sink);
		return;
	}

	build_chunk_idx = 0;
	build_chunk_count = data_collection.ChunkCount();
	build_chunk_done = 0;

	if (ClientConfig::GetConfig(sink.context).verify_parallelism) {
		build_chunks_per_thread = 1;
	} else {
		if (KeysAreSkewed(sink)) {
			build_chunks_per_thread = build_chunk_count; // This forces single-threaded building
		} else {
			build_chunks_per_thread = // Same task size as in HashJoinFinalizeEvent
			    MaxValue<idx_t>(MinValue(build_chunk_count, HashJoinFinalizeEvent::CHUNKS_PER_TASK), 1);
		}
	}

	ht.AllocatePointerTable();
	ht.InitializePointerTable(0, ht.capacity);

	global_stage = HashJoinSourceStage::BUILD;
}

void HashJoinGlobalSourceState::PrepareProbe(HashJoinGlobalSinkState &sink) {
	sink.probe_spill->PrepareNextProbe();
	const auto &consumer = *sink.probe_spill->consumer;

	probe_chunk_count = consumer.Count() == 0 ? 0 : consumer.ChunkCount();
	probe_chunk_done = 0;

	global_stage = HashJoinSourceStage::PROBE;
	if (probe_chunk_count == 0) {
		TryPrepareNextStage(sink);
		return;
	}
}

void HashJoinGlobalSourceState::PrepareScanHT(HashJoinGlobalSinkState &sink) {
	D_ASSERT(global_stage != HashJoinSourceStage::SCAN_HT);
	auto &ht = *sink.hash_table;

	auto &data_collection = ht.GetDataCollection();
	full_outer_chunk_idx = 0;
	full_outer_chunk_count = data_collection.ChunkCount();
	full_outer_chunk_done = 0;
	full_outer_chunk_progress = 0;

	full_outer_chunks_per_thread =
	    MaxValue<idx_t>((full_outer_chunk_count + sink.num_threads - 1) / sink.num_threads, 1);

	global_stage = HashJoinSourceStage::SCAN_HT;
}

bool HashJoinGlobalSourceState::AssignTask(HashJoinGlobalSinkState &sink, HashJoinLocalSourceState &lstate) {
	D_ASSERT(lstate.TaskFinished());

	annotated_unique_lock<annotated_mutex> guard(lock);
	switch (global_stage.load()) {
	case HashJoinSourceStage::BUILD:
		if (build_chunk_idx != build_chunk_count) {
			lstate.local_stage = global_stage;
			lstate.build_chunk_idx_from = build_chunk_idx;
			build_chunk_idx = MinValue<idx_t>(build_chunk_count, build_chunk_idx + build_chunks_per_thread);
			lstate.build_chunk_idx_to = build_chunk_idx;
			return true;
		}
		break;
	case HashJoinSourceStage::PROBE:
		if (sink.probe_spill->consumer && sink.probe_spill->consumer->AssignChunk(lstate.probe_local_scan)) {
			lstate.local_stage = global_stage;
			lstate.empty_ht_probe_in_progress = false;
			return true;
		}
		guard.unlock();
		// Only touch local handles after unlocking: another thread may replace the consumer.
		lstate.probe_local_scan.current_chunk_state.handles.clear();
		return false;
	case HashJoinSourceStage::SCAN_HT:
		if (full_outer_chunk_idx != full_outer_chunk_count) {
			lstate.local_stage = global_stage;
			lstate.full_outer_chunk_idx_from = full_outer_chunk_idx;
			full_outer_chunk_idx =
			    MinValue<idx_t>(full_outer_chunk_count, full_outer_chunk_idx + full_outer_chunks_per_thread);
			lstate.full_outer_chunk_idx_to = full_outer_chunk_idx;
			return true;
		}
		break;
	case HashJoinSourceStage::DONE:
		break;
	default:
		throw InternalException("Unexpected HashJoinSourceStage in AssignTask!");
	}
	return false;
}

HashJoinLocalSourceState::HashJoinLocalSourceState(ExecutionContext &context, GlobalSourceState &gstate,
                                                   const PhysicalHashJoin &op, const HashJoinGlobalSinkState &sink,
                                                   Allocator &allocator)
    : op(op), addresses(LogicalType::POINTER), lhs_join_key_executor(sink.context),
      scan_structure(*sink.hash_table, join_key_state) {
	lhs_probe_chunk.Initialize(allocator, sink.probe_types);
	lhs_join_keys.Initialize(allocator, op.condition_types);

	// initialize with PROBE columns (not just output)
	lhs_probe_data.InitializeEmpty(op.lhs_probe_columns.col_types);
	lhs_output_data.InitializeEmpty(op.lhs_output_columns.col_types);

	TupleDataCollection::InitializeChunkState(join_key_state, op.condition_types);

	for (auto &cond : op.conditions) {
		lhs_join_key_executor.AddExpression(cond.GetLHS());
	}
	ResetState();
}

void HashJoinLocalSourceState::ExecuteTask(HashJoinGlobalSinkState &sink, HashJoinGlobalSourceState &gstate,
                                           DataChunk &chunk) {
	switch (local_stage) {
	case HashJoinSourceStage::BUILD:
		ExternalBuild(sink, gstate);
		break;
	case HashJoinSourceStage::PROBE:
		ExternalProbe(sink, gstate, chunk);
		break;
	case HashJoinSourceStage::SCAN_HT:
		ExternalScanHT(sink, gstate, chunk);
		break;
	default:
		throw InternalException("Unexpected HashJoinSourceStage in ExecuteTask!");
	}
}

bool HashJoinLocalSourceState::TaskFinished() const {
	switch (local_stage) {
	case HashJoinSourceStage::INIT:
	case HashJoinSourceStage::BUILD:
		return true;
	case HashJoinSourceStage::PROBE:
		return scan_structure.is_null && !empty_ht_probe_in_progress;
	case HashJoinSourceStage::SCAN_HT:
		return full_outer_scan_state == nullptr;
	default:
		throw InternalException("Unexpected HashJoinSourceStage in TaskFinished!");
	}
}

void HashJoinLocalSourceState::ExternalBuild(HashJoinGlobalSinkState &sink, HashJoinGlobalSourceState &gstate) {
	D_ASSERT(local_stage == HashJoinSourceStage::BUILD);

	auto &ht = *sink.hash_table;
	ht.Finalize(build_chunk_idx_from, build_chunk_idx_to, true);

	annotated_lock_guard<annotated_mutex> guard(gstate.lock);
	gstate.build_chunk_done += build_chunk_idx_to - build_chunk_idx_from;
}

void HashJoinLocalSourceState::ExternalProbe(HashJoinGlobalSinkState &sink, HashJoinGlobalSourceState &gstate,
                                             DataChunk &chunk) {
	D_ASSERT(local_stage == HashJoinSourceStage::PROBE && sink.hash_table->finalized);

	if (!scan_structure.is_null) {
		// still have elements remaining
		scan_structure.Next(lhs_join_keys, lhs_probe_data, chunk);
		if (chunk.size() != 0 || !scan_structure.PointersExhausted()) {
			return;
		}
	}

	if (!scan_structure.is_null || empty_ht_probe_in_progress) {
		scan_structure.is_null = true;
		empty_ht_probe_in_progress = false;
		sink.probe_spill->consumer->FinishChunk(probe_local_scan);
		annotated_lock_guard<annotated_mutex> guard(gstate.lock);
		gstate.probe_chunk_done++;
		return;
	}

	// Scan input chunk for next probe
	sink.probe_spill->consumer->ScanChunk(probe_local_scan, lhs_probe_chunk);

	// Get the probe chunk columns/hashes
	lhs_join_keys.Reset();
	lhs_join_key_executor.Execute(lhs_probe_chunk, lhs_join_keys);

	// reference ALL probe columns
	lhs_probe_data.ReferenceColumns(lhs_probe_chunk, gstate.op.lhs_probe_columns.col_idxs);

	if (sink.hash_table->Count() == 0 && sink.hash_table->HasUncorrelatedMarkJoin()) {
		sink.hash_table->ConstructMarkJoinResult(lhs_join_keys, lhs_probe_data, chunk);
		empty_ht_probe_in_progress = true;
		return;
	}
	if (sink.hash_table->Count() == 0 && !gstate.op.EmptyResultIfRHSIsEmpty()) {
		// for empty result, only need output columns (no predicate evaluation)
		lhs_output_data.ReferenceColumns(lhs_probe_chunk, gstate.op.lhs_output_columns.col_idxs);
		gstate.op.ConstructEmptyJoinResult(sink.hash_table->join_type, sink.hash_table->has_filtered_null,
		                                   lhs_output_data, chunk);
		empty_ht_probe_in_progress = true;
		return;
	}

	// Perform the probe
	auto precomputed_hashes = &lhs_probe_chunk.data.back();
	sink.hash_table->Probe(scan_structure, lhs_join_keys, join_key_state, probe_state, precomputed_hashes);
	scan_structure.Next(lhs_join_keys, lhs_probe_data, chunk);
}

void HashJoinLocalSourceState::ExternalScanHT(HashJoinGlobalSinkState &sink, HashJoinGlobalSourceState &gstate,
                                              DataChunk &chunk) {
	D_ASSERT(local_stage == HashJoinSourceStage::SCAN_HT);

	if (!full_outer_scan_state) {
		full_outer_scan_state =
		    make_uniq<JoinHTScanState>(sink.hash_table->GetDataCollection(), full_outer_chunk_idx_from,
		                               full_outer_chunk_idx_to, sink.hash_table->output_columns.size());
		full_outer_chunks_reported = 0;
	}
	sink.hash_table->ScanFullOuter(*full_outer_scan_state, addresses, chunk);

	auto chunks_scanned =
	    chunk.size() == 0 ? full_outer_chunk_idx_to - full_outer_chunk_idx_from : full_outer_scan_state->chunks_done;
	if (chunks_scanned > full_outer_chunks_reported) {
		gstate.full_outer_chunk_progress.fetch_add(chunks_scanned - full_outer_chunks_reported,
		                                           std::memory_order_relaxed);
		full_outer_chunks_reported = chunks_scanned;
	}
	if (chunk.size() == 0) {
		full_outer_scan_state = nullptr;
		annotated_lock_guard<annotated_mutex> guard(gstate.lock);
		gstate.full_outer_chunk_done += full_outer_chunk_idx_to - full_outer_chunk_idx_from;
	}
}

static SourceResultType ScanHashJoinSourceState(ExecutionContext &context, DataChunk &chunk, OperatorSourceInput &input,
                                                const PhysicalHashJoin &op) {
	(void)context;
	auto &sink = op.sink_state->Cast<HashJoinGlobalSinkState>();
	auto &gstate = input.global_state.Cast<HashJoinGlobalSourceState>();
	auto &lstate = input.local_state.Cast<HashJoinLocalSourceState>();
	sink.scanned_data = true;

	if (!sink.external && !PropagatesBuildSide(op.join_type)) {
		ExecutionOperatorStageTimer timer(input.stage_recorder,
		                                  "source_contract.hash_join_state_scan.finish_non_producing");
		annotated_lock_guard<annotated_mutex> guard(gstate.lock);
		if (gstate.global_stage != HashJoinSourceStage::DONE) {
			gstate.global_stage = HashJoinSourceStage::DONE;
			if (sink.preserve_build_for_reuse) {
				sink.scanned_data = false;
			} else {
				sink.hash_table->Reset();
				sink.temporary_memory_state->SetZero();
			}
		}
		return SourceResultType::FINISHED;
	}

	if (gstate.global_stage == HashJoinSourceStage::INIT) {
		ExecutionOperatorStageTimer timer(input.stage_recorder, "source_contract.hash_join_state_scan.initialize");
		gstate.Initialize(sink);
	}

	// Any call to GetData must produce tuples, otherwise the pipeline executor thinks that we're done
	// Therefore, we loop until we've produced tuples, or until the operator is actually done
	while (gstate.global_stage != HashJoinSourceStage::DONE && chunk.size() == 0) {
		bool has_task = !lstate.TaskFinished();
		if (!has_task) {
			ExecutionOperatorStageTimer timer(input.stage_recorder, "source_contract.hash_join_state_scan.assign_task");
			has_task = gstate.AssignTask(sink, lstate);
		}
		if (has_task) {
			ExecutionOperatorStageTimer timer(input.stage_recorder,
			                                  "source_contract.hash_join_state_scan.execute_task");
			lstate.ExecuteTask(sink, gstate, chunk);
		} else {
			ExecutionOperatorStageTimer prepare_timer(input.stage_recorder,
			                                          "source_contract.hash_join_state_scan.prepare_next_stage");
			annotated_lock_guard<annotated_mutex> guard(gstate.lock);
			bool next_stage_ready =
			    gstate.TryPrepareNextStage(sink) || gstate.global_stage == HashJoinSourceStage::DONE;
			if (next_stage_ready) {
				gstate.UnblockTasks();
			} else if (!sink.external && gstate.global_stage == HashJoinSourceStage::SCAN_HT) {
				// Without spilling, scanning the hash table is the last stage and all of its tasks have been assigned,
				// so there is nothing left for this task to do. Do not block until the other tasks finish: this task
				// has already handed probe rows to the sink, which may in turn be waiting for this task
				// (e.g., a partitioned COPY cannot flush until every producer has combined).
				return SourceResultType::FINISHED;
			} else {
				ExecutionOperatorStageTimer timer(input.stage_recorder,
				                                  "source_contract.hash_join_state_scan.block_source");
				return gstate.BlockSource(input.interrupt_state);
			}
		}
	}

	return chunk.size() == 0 ? SourceResultType::FINISHED : SourceResultType::HAVE_MORE_OUTPUT;
}

SourceResultType PhysicalHashJoin::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                   OperatorSourceInput &input) const {
	return ScanHashJoinSourceState(context, chunk, input, *this);
}

bool PhysicalHashJoin::SupportsExecutionSourceContract(const ExecutionRegionOpenRequest &open_request) const {
	return open_request.UsesSourceContract() && PropagatesBuildSide(join_type);
}

SourceResultType PhysicalHashJoin::GetExecutionSourceContractDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                                          OperatorSourceInput &input) const {
	return ScanHashJoinSourceState(context, chunk, input, *this);
}

ProgressData PhysicalHashJoin::GetProgress(ClientContext &context, GlobalSourceState &gstate_p) const {
	auto &sink = sink_state->Cast<HashJoinGlobalSinkState>();
	auto &gstate = gstate_p.Cast<HashJoinGlobalSourceState>();

	ProgressData res;

	if (!sink.external) {
		if (PropagatesBuildSide(join_type)) {
			res.done = static_cast<double>(gstate.full_outer_chunk_progress.load(std::memory_order_relaxed));
			res.total = static_cast<double>(gstate.full_outer_chunk_count);
			return res;
		}
		res.done = gstate.global_stage == HashJoinSourceStage::DONE ? 1.0 : 0.0;
		res.total = 1.0;
		return res;
	}

	const auto &ht = *sink.hash_table;
	res.total = static_cast<double>(RadixPartitioning::NumberOfPartitions(ht.GetRadixBits()));

	// Progress holds the executor lock, which workers may acquire while holding this lock.
	if (!gstate.lock.try_lock()) {
		return gstate.external_progress.Update(res);
	}
	annotated_lock_guard<annotated_mutex> guard(gstate.lock, std::adopt_lock);

	res.done = static_cast<double>(ht.FinishedPartitionCount());

	const auto probe_chunk_done = static_cast<double>(gstate.probe_chunk_done);
	const auto probe_chunk_count = static_cast<double>(gstate.probe_chunk_count);
	if (probe_chunk_count != 0) {
		// Progress of the current round of probing
		auto probe_progress = probe_chunk_done / probe_chunk_count;
		// Weighed by the number of partitions
		probe_progress *= static_cast<double>(ht.CurrentPartitionCount());
		// Add it to the progress
		res.done += probe_progress;
	}

	return gstate.external_progress.Update(res);
}

InsertionOrderPreservingMap<string> PhysicalHashJoin::ParamsToString() const {
	InsertionOrderPreservingMap<string> result;
	result["Join Type"] = EnumUtil::ToString(join_type);

	string condition_info;
	for (idx_t i = 0; i < conditions.size(); i++) {
		auto &join_condition = conditions[i];
		if (i > 0) {
			condition_info += "\n";
		}
		condition_info += StringUtil::Format("%s %s %s", join_condition.GetLHS().GetName().GetIdentifierName(),
		                                     ExpressionTypeToOperator(join_condition.GetComparisonType()),
		                                     join_condition.GetRHS().GetName().GetIdentifierName());
	}

	if (predicate) {
		if (!condition_info.empty()) {
			condition_info += "\n";
		}
		condition_info += predicate->ToString();
	}

	result["Conditions"] = condition_info;

	SetEstimatedCardinality(result, estimated_cardinality);
	return result;
}

} // namespace duckdb
