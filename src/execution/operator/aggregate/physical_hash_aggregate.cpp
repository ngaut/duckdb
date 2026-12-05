#include "duckdb/execution/operator/aggregate/physical_hash_aggregate.hpp"

#include "duckdb/catalog/catalog_entry/aggregate_function_catalog_entry.hpp"
#include "duckdb/common/atomic.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/optional_idx.hpp"
#include "duckdb/common/unordered_map.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/execution/aggregate_hashtable.hpp"
#include "duckdb/execution/execution_operator_runtime.hpp"
#include "duckdb/execution/operator/aggregate/aggregate_object.hpp"
#include "duckdb/execution/operator/aggregate/distinct_aggregate_data.hpp"
#include "duckdb/execution/perfect_aggregate_hashtable.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/parallel/base_pipeline_event.hpp"
#include "duckdb/parallel/interrupt.hpp"
#include "duckdb/parallel/pipeline.hpp"
#include "duckdb/parallel/task_scheduler.hpp"
#include "duckdb/parallel/thread_context.hpp"
#include "duckdb/parallel/executor_task.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"

namespace duckdb {

HashAggregateGroupingData::HashAggregateGroupingData(GroupingSet &grouping_set_p,
                                                     const GroupedAggregateData &grouped_aggregate_data,
                                                     unique_ptr<DistinctAggregateCollectionInfo> &info,
                                                     TupleDataValidityType group_validity,
                                                     TupleDataValidityType distinct_validity)
    : table_data(grouping_set_p, grouped_aggregate_data, group_validity) {
	if (info) {
		auto nested_validity = group_validity == TupleDataValidityType::CANNOT_HAVE_NULL_VALUES &&
		                               distinct_validity == TupleDataValidityType::CANNOT_HAVE_NULL_VALUES
		                           ? TupleDataValidityType::CANNOT_HAVE_NULL_VALUES
		                           : TupleDataValidityType::CAN_HAVE_NULL_VALUES;
		distinct_data =
		    make_uniq<DistinctAggregateData>(*info, grouping_set_p, &grouped_aggregate_data.groups, nested_validity);
	}
}

bool HashAggregateGroupingData::HasDistinct() const {
	return distinct_data != nullptr;
}

HashAggregateGroupingGlobalState::HashAggregateGroupingGlobalState(const HashAggregateGroupingData &data,
                                                                   ClientContext &context) {
	table_state = data.table_data.GetGlobalSinkState(context);
	if (data.HasDistinct()) {
		distinct_state = make_uniq<DistinctAggregateState>(*data.distinct_data, context);
	}
}

HashAggregateGroupingLocalState::HashAggregateGroupingLocalState(const PhysicalHashAggregate &op,
                                                                 const HashAggregateGroupingData &data,
                                                                 ExecutionContext &context) {
	table_state = data.table_data.GetLocalSinkState(context);
	if (!data.HasDistinct()) {
		return;
	}
	auto &distinct_data = *data.distinct_data;
	auto &distinct_indices = op.distinct_collection_info->Indices();
	D_ASSERT(!distinct_indices.empty());

	distinct_states.resize(op.distinct_collection_info->aggregates.size());
	auto &table_map = op.distinct_collection_info->table_map;

	for (auto &idx : distinct_indices) {
		idx_t table_idx = table_map[idx];
		auto &radix_table = distinct_data.radix_tables[table_idx];
		if (radix_table == nullptr) {
			// This aggregate has identical input as another aggregate, so no table is created for it
			continue;
		}
		// Initialize the states of the radix tables used for the distinct aggregates
		distinct_states[table_idx] = radix_table->GetLocalSinkState(context);
	}
}

static vector<LogicalType> CreateGroupChunkTypes(vector<unique_ptr<Expression>> &groups) {
	set<idx_t> group_indices;

	if (groups.empty()) {
		return {};
	}

	for (auto &group : groups) {
		D_ASSERT(group->GetExpressionType() == ExpressionType::BOUND_REF);
		auto &bound_ref = group->Cast<BoundReferenceExpression>();
		group_indices.insert(bound_ref.Index());
	}
	idx_t highest_index = *group_indices.rbegin();
	vector<LogicalType> types(highest_index + 1, LogicalType::SQLNULL);
	for (auto &group : groups) {
		auto &bound_ref = group->Cast<BoundReferenceExpression>();
		types[bound_ref.Index()] = bound_ref.GetReturnType();
	}
	return types;
}

bool PhysicalHashAggregate::CanSkipRegularSink() const {
	if (!filter_columns.empty()) {
		// If we have filters, we can't skip the regular sink, because we might lose groups otherwise.
		return false;
	}
	if (grouped_aggregate_data.aggregates.empty()) {
		// When there are no aggregates, we have to add to the main ht right away
		return false;
	}
	if (!non_distinct_filter.empty()) {
		return false;
	}
	return true;
}

PhysicalHashAggregate::PhysicalHashAggregate(PhysicalPlan &physical_plan, ClientContext &context,
                                             vector<LogicalType> types, vector<unique_ptr<Expression>> expressions,
                                             idx_t estimated_cardinality)
    : PhysicalHashAggregate(physical_plan, context, std::move(types), std::move(expressions), {},
                            estimated_cardinality) {
}

PhysicalHashAggregate::PhysicalHashAggregate(PhysicalPlan &physical_plan, ClientContext &context,
                                             vector<LogicalType> types, vector<unique_ptr<Expression>> expressions,
                                             vector<unique_ptr<Expression>> groups_p, idx_t estimated_cardinality)
    : PhysicalHashAggregate(physical_plan, context, std::move(types), std::move(expressions), std::move(groups_p), {},
                            {}, estimated_cardinality, TupleDataValidityType::CAN_HAVE_NULL_VALUES,
                            TupleDataValidityType::CAN_HAVE_NULL_VALUES) {
}

PhysicalHashAggregate::PhysicalHashAggregate(PhysicalPlan &physical_plan, ClientContext &context,
                                             vector<LogicalType> types, vector<unique_ptr<Expression>> expressions,
                                             vector<unique_ptr<Expression>> groups_p,
                                             vector<GroupingSet> grouping_sets_p,
                                             vector<unsafe_vector<ProjectionIndex>> grouping_functions_p,
                                             idx_t estimated_cardinality, TupleDataValidityType group_validity,
                                             TupleDataValidityType distinct_validity)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::HASH_GROUP_BY, std::move(types), estimated_cardinality),
      grouping_sets(std::move(grouping_sets_p)) {
	// get a list of all aggregates to be computed
	const idx_t group_count = groups_p.size();
	if (grouping_sets.empty()) {
		GroupingSet set;
		for (idx_t i = 0; i < group_count; i++) {
			set.insert(ProjectionIndex(i));
		}
		grouping_sets.push_back(std::move(set));
	}
	input_group_types = CreateGroupChunkTypes(groups_p);

	grouped_aggregate_data.InitializeGroupby(std::move(groups_p), std::move(expressions),
	                                         std::move(grouping_functions_p));

	auto &aggregates = grouped_aggregate_data.aggregates;
	for (idx_t i = 0; i < aggregates.size(); i++) {
		auto &aggregate = aggregates[i];
		auto &aggr = aggregate->Cast<BoundAggregateExpression>();
		if (aggr.GetAggregateType() == AggregateType::DISTINCT) {
			distinct_filter.push_back(i);
		} else if (aggr.GetAggregateType() == AggregateType::NON_DISTINCT) {
			non_distinct_filter.push_back(i);
		} else { // LCOV_EXCL_START
			throw NotImplementedException("AggregateType not implemented in PhysicalHashAggregate");
		} // LCOV_EXCL_STOP
	}

	// filter_columns must be pre-built: everything that lives in this class is read-only at execution time
	filter_columns = GroupedAggregateData::AddFilterColumns(aggregates, grouped_aggregate_data.payload_types);

	distinct_collection_info = DistinctAggregateCollectionInfo::Create(grouped_aggregate_data.aggregates);
	for (idx_t i = 0; i < grouping_sets.size(); i++) {
		groupings.emplace_back(grouping_sets[i], grouped_aggregate_data, distinct_collection_info, group_validity,
		                       distinct_validity);
	}
}

//===--------------------------------------------------------------------===//
// Sink
//===--------------------------------------------------------------------===//
class HashAggregateGlobalSinkState : public GlobalSinkState {
public:
	HashAggregateGlobalSinkState(const PhysicalHashAggregate &op, ClientContext &context) : op(op) {
		grouping_states.reserve(op.groupings.size());
		for (idx_t i = 0; i < op.groupings.size(); i++) {
			auto &grouping = op.groupings[i];
			grouping_states.emplace_back(grouping, context);
		}
		payload_types = op.grouped_aggregate_data.payload_types;
	}

	const PhysicalHashAggregate &op;
	vector<HashAggregateGroupingGlobalState> grouping_states;
	vector<LogicalType> payload_types;
	//! Whether or not the aggregate is finished
	bool finished = false;

	//! The groups one stripe lock of the dense table covers
	static constexpr idx_t DENSE_STRIPE_GROUPS = 16384;
	//! Guards the dense table and its arenas
	mutex dense_lock;
	//! The perfect hash table the threads of a compiled region aggregated into, when the group keys span a dense
	//! domain: the first thread's table, which the others combine into stripe by stripe. Finalize hands its groups to
	//! the radix tables
	unique_ptr<PerfectAggregateHashTable> dense_table;
	idx_t dense_stripe_count = 0;
	unique_array<mutex> dense_stripe_locks;
	//! The distance between the stripes consecutive combining threads start at
	idx_t dense_start_spread = 1;
	atomic<idx_t> dense_combine_count {0};

	bool SupportsReuse() const override {
		return true;
	}

	//! Applies a callback to every radix table of this aggregate (per grouping, plus distinct tables)
	//! together with its global sink state
	template <class FUNC>
	void ForEachRadixTable(FUNC &&callback) {
		for (idx_t grouping_idx = 0; grouping_idx < op.groupings.size(); grouping_idx++) {
			auto &grouping = op.groupings[grouping_idx];
			auto &grouping_state = grouping_states[grouping_idx];
			callback(grouping.table_data, *grouping_state.table_state);
			if (!grouping.HasDistinct()) {
				continue;
			}
			auto &distinct_data = *grouping.distinct_data;
			auto &distinct_state = *grouping_state.distinct_state;
			for (idx_t table_idx = 0; table_idx < distinct_data.radix_tables.size(); table_idx++) {
				auto &radix_table = distinct_data.radix_tables[table_idx];
				if (!radix_table) {
					continue;
				}
				callback(*radix_table, *distinct_state.radix_states[table_idx]);
			}
		}
	}

	void Reset(ClientContext &context) override {
		// The recursive runtime announces how many workers the next iteration schedules at most
		const auto scheduled_workers = reschedule_worker_limit.IsValid()
		                                   ? reschedule_worker_limit.GetIndex()
		                                   : TaskScheduler::GetScheduler(context).NumberOfThreads();
		ForEachRadixTable([&](const RadixPartitionedHashTable &table, GlobalSinkState &table_state) {
			table.ResetGlobalSinkState(context, table_state, scheduled_workers);
		});
		finished = false;
		dense_table.reset();
		dense_stripe_locks.reset();
		dense_stripe_count = 0;
		dense_combine_count = 0;
		GlobalSinkState::Reset(context);
	}

	void AdjustRescheduledWorkers(ClientContext &context, idx_t scheduled_workers) override {
		ForEachRadixTable([&](const RadixPartitionedHashTable &table, GlobalSinkState &table_state) {
			table.AdjustScheduledWorkers(context, table_state, scheduled_workers);
		});
	}
};

class HashAggregateLocalSinkState : public LocalSinkState {
public:
	HashAggregateLocalSinkState(const PhysicalHashAggregate &op, ExecutionContext &context) : op(op) {
		auto &payload_types = op.grouped_aggregate_data.payload_types;
		if (!payload_types.empty()) {
			aggregate_input_chunk.InitializeEmpty(payload_types);
		}

		grouping_states.reserve(op.groupings.size());
		for (auto &grouping : op.groupings) {
			grouping_states.emplace_back(op, grouping, context);
		}
		// The filter set is only needed here for the distinct aggregates
		// the filtering of data for the regular aggregates is done within the hashtable
		vector<AggregateObject> aggregate_objects;
		for (auto &aggregate : op.grouped_aggregate_data.aggregates) {
			auto &aggr = aggregate->Cast<BoundAggregateExpression>();
			aggregate_objects.emplace_back(&aggr);
		}

		filter_set.Initialize(context.client, aggregate_objects, payload_types);
		if (op.distinct_collection_info) {
			distinct_filter_chunk.InitializeEmpty(payload_types);
			distinct_filtered_input.InitializeEmpty(op.children[0].get().GetTypes());
		}
	}
	~HashAggregateLocalSinkState() override;

	const PhysicalHashAggregate &op;
	DataChunk aggregate_input_chunk;
	vector<HashAggregateGroupingLocalState> grouping_states;
	AggregateFilterDataSet filter_set;
	//! Holds the FILTER column of a DISTINCT aggregate at its payload index
	DataChunk distinct_filter_chunk;
	//! Holds the filtered group columns of a DISTINCT aggregate's hash table at their input index
	DataChunk distinct_filtered_input;
	//! The perfect hash table a compiled region aggregates this thread's rows into when the group keys span a dense
	//! domain
	unique_ptr<PerfectAggregateHashTable> dense_table;

	bool SupportsReuse() const override {
		return true;
	}

	void Reset(ExecutionContext &context, GlobalSinkState &gstate_p) override {
		auto &gstate = gstate_p.Cast<HashAggregateGlobalSinkState>();
		// Sink repopulates every aggregate-input column by reference before use, so we just clear it here.
		// Use Reset() rather than SetChildCardinality(0): the chunk may still hold non-flat (e.g. dictionary)
		// references from a previous iteration that SetChildCardinality cannot resize.
		aggregate_input_chunk.Reset();
		dense_table.reset();
		for (idx_t grouping_idx = 0; grouping_idx < op.groupings.size(); grouping_idx++) {
			auto &grouping = op.groupings[grouping_idx];
			auto &grouping_gstate = gstate.grouping_states[grouping_idx];
			auto &grouping_state = grouping_states[grouping_idx];
			grouping.table_data.ResetLocalSinkState(context, *grouping_gstate.table_state, *grouping_state.table_state);
			if (!grouping.HasDistinct()) {
				continue;
			}
			auto &distinct_data = *grouping.distinct_data;
			auto &distinct_gstate = *grouping_gstate.distinct_state;
			for (idx_t table_idx = 0; table_idx < distinct_data.radix_tables.size(); table_idx++) {
				auto &radix_table = distinct_data.radix_tables[table_idx];
				if (!radix_table) {
					continue;
				}
				radix_table->ResetLocalSinkState(context, *distinct_gstate.radix_states[table_idx],
				                                 *grouping_state.distinct_states[table_idx]);
			}
		}
	}
};

HashAggregateLocalSinkState::~HashAggregateLocalSinkState() = default;

class HashAggregateStateAddressState : public ExecutionGroupedAggregateStateAddressState {
public:
	HashAggregateStateAddressState(ExecutionContext &context_p, const PhysicalHashAggregate &op_p,
	                               HashAggregateGlobalSinkState &global_state_p,
	                               HashAggregateLocalSinkState &local_state_p, InterruptState &interrupt_state_p)
	    : context(context_p), op(op_p), global_state(global_state_p), local_state(local_state_p),
	      interrupt_state(interrupt_state_p) {
	}

private:
	struct SingleGroupingSinkState {
		const HashAggregateGroupingData &grouping;
		OperatorSinkInput input;
	};

	bool HasSingleGroupingState() const {
		return op.groupings.size() == 1 && global_state.grouping_states.size() == 1 &&
		       local_state.grouping_states.size() == 1;
	}

	bool CanUseSingleGroupingState() const {
		return !op.distinct_collection_info && HasSingleGroupingState();
	}

	bool CanFindRowPointerGroupStateTargets(const ExecutionRegionAggregateSinkInfo &sink_info) const {
		(void)sink_info;
		return CanUseSingleGroupingState();
	}

	void RequireSingleGroupingState(const char *unsupported_message, const char *shape_message) const {
		if (op.distinct_collection_info) {
			throw InternalException(unsupported_message);
		}
		RequireSingleGroupingStateShape(shape_message);
	}

	void RequireSingleGroupingStateShape(const char *shape_message) const {
		if (!HasSingleGroupingState()) {
			throw InternalException(shape_message);
		}
	}

	SingleGroupingSinkState GetSingleGroupingSinkState() {
		auto &grouping_global_state = global_state.grouping_states[0];
		auto &grouping_local_state = local_state.grouping_states[0];
		return {op.groupings[0],
		        {*grouping_global_state.table_state, *grouping_local_state.table_state, interrupt_state}};
	}

public:
	void ResolveStateAddresses(DataChunk &input, Vector &addresses,
	                           optional_ptr<ExecutionOperatorStageRecorder> recorder = nullptr) override {
		RequireSingleGroupingState("execution region hash aggregate state lookup received unsupported aggregate state",
		                           "execution region hash aggregate state lookup requires one grouping state");
		auto single_grouping = GetSingleGroupingSinkState();
		single_grouping.grouping.table_data.ResolveStateAddresses(context, input, single_grouping.input, addresses,
		                                                          recorder);
	}

	bool TryResolveGroupRows(DataChunk &groups, Vector &addresses, GroupRowAddresses mode,
	                         optional_ptr<ExecutionOperatorStageRecorder> recorder = nullptr) override {
		if (!CanUseSingleGroupingState()) {
			return false;
		}
		auto single_grouping = GetSingleGroupingSinkState();
		single_grouping.grouping.table_data.ResolveGroupRows(context, groups, single_grouping.input, addresses, mode,
		                                                     recorder);
		return true;
	}

	bool ReserveGroups(idx_t group_count, optional_ptr<ExecutionOperatorStageRecorder> recorder = nullptr) override {
		if (!CanUseSingleGroupingState()) {
			return false;
		}
		auto single_grouping = GetSingleGroupingSinkState();
		return single_grouping.grouping.table_data.ReserveGroups(context, single_grouping.input, group_count, recorder);
	}

	bool TryUpdateNewGroups(DataChunk &input, const ExecutionRegionAggregateSinkInfo &sink_info,
	                        const vector<const ExecutionPrimitiveAggregateUpdateLane *> &lanes,
	                        optional_ptr<ExecutionOperatorStageRecorder> recorder = nullptr) override {
		if (!CanUseSingleGroupingState()) {
			return false;
		}
		auto single_grouping = GetSingleGroupingSinkState();
		return single_grouping.grouping.table_data.TryUpdateNewPrimitiveGroups(context, input, single_grouping.input,
		                                                                       sink_info, lanes, recorder);
	}

	bool TryUpdateNewGroupsWithPayloadInput(DataChunk &groups, DataChunk &payload_input,
	                                        const vector<idx_t> &payload_source_indices,
	                                        const ExecutionRegionAggregateSinkInfo &sink_info,
	                                        const vector<const ExecutionPrimitiveAggregateUpdateLane *> &lanes,
	                                        optional_ptr<ExecutionOperatorStageRecorder> recorder = nullptr,
	                                        optional_ptr<Vector> precomputed_hashes = nullptr) override {
		if (!CanUseSingleGroupingState()) {
			return false;
		}
		auto single_grouping = GetSingleGroupingSinkState();
		return single_grouping.grouping.table_data.TryUpdateNewPrimitiveGroupsWithPayloadInput(
		    context, groups, payload_input, payload_source_indices, single_grouping.input, sink_info, lanes, recorder,
		    precomputed_hashes);
	}

	bool TryAppendNewGroups(DataChunk &input, const ExecutionRegionAggregateSinkInfo &sink_info,
	                        const vector<const ExecutionPrimitiveAggregateUpdateLane *> &lanes,
	                        optional_ptr<ExecutionOperatorStageRecorder> recorder = nullptr,
	                        optional_ptr<const ExecutionDenseGroupDomain> dense_domain = nullptr) override {
		if (!CanUseSingleGroupingState()) {
			return false;
		}
		auto single_grouping = GetSingleGroupingSinkState();
		return single_grouping.grouping.table_data.TryAppendNewPrimitiveGroups(
		    context, input, single_grouping.input, sink_info, lanes, recorder, dense_domain);
	}

	bool TryUpdateNewGroupsWithSelectedStateAddresses(
	    DataChunk &input, const ExecutionRegionAggregateSinkInfo &sink_info,
	    ExecutionGroupedAggregateStateSelectedAddressUpdateFunction update_function, void *update_state,
	    optional_ptr<ExecutionOperatorStageRecorder> recorder = nullptr,
	    optional_ptr<Vector> precomputed_hashes = nullptr) override {
		if (!CanUseSingleGroupingState()) {
			return false;
		}
		auto single_grouping = GetSingleGroupingSinkState();
		return single_grouping.grouping.table_data.TryUpdateNewGroupsWithSelectedStateAddresses(
		    context, input, single_grouping.input, sink_info, update_function, update_state, recorder,
		    precomputed_hashes);
	}

	bool TryUpdateGroupKeysWithSelectedStateAddresses(
	    DataChunk &groups, const ExecutionRegionAggregateSinkInfo &sink_info,
	    ExecutionGroupedAggregateStateSelectedAddressUpdateFunction update_function, void *update_state,
	    optional_ptr<ExecutionOperatorStageRecorder> recorder = nullptr,
	    optional_ptr<Vector> precomputed_hashes = nullptr) override {
		if (!CanUseSingleGroupingState()) {
			return false;
		}
		auto single_grouping = GetSingleGroupingSinkState();
		return single_grouping.grouping.table_data.TryUpdateGroupKeysWithSelectedStateAddresses(
		    context, groups, single_grouping.input, sink_info, update_function, update_state, recorder,
		    precomputed_hashes);
	}

	bool TryFindOrCreateRowPointerGroupStateTargets(
	    DataChunk &payload_input, Vector &row_pointers, idx_t count,
	    const vector<ExecutionRowPointerGroupKeySource> &group_sources,
	    const ExecutionRegionAggregateSinkInfo &sink_info, ExecutionGroupedAggregateStateTargetBatch &targets,
	    optional_ptr<ExecutionOperatorStageRecorder> recorder = nullptr) override {
		if (!CanFindRowPointerGroupStateTargets(sink_info)) {
			return false;
		}
		auto single_grouping = GetSingleGroupingSinkState();
		return single_grouping.grouping.table_data.TryFindOrCreateRowPointerGroupStateTargets(
		    context, payload_input, row_pointers, count, single_grouping.input, group_sources, sink_info, targets,
		    recorder);
	}

	bool TryFindOrCreateInputVectorGroupStateTargets(
	    DataChunk &payload_input, idx_t count, const vector<ExecutionRowPointerGroupKeySource> &group_sources,
	    const ExecutionRegionAggregateSinkInfo &sink_info, ExecutionGroupedAggregateStateTargetBatch &targets,
	    optional_ptr<ExecutionOperatorStageRecorder> recorder = nullptr) override {
		if (!CanFindRowPointerGroupStateTargets(sink_info)) {
			return false;
		}
		auto single_grouping = GetSingleGroupingSinkState();
		return single_grouping.grouping.table_data.TryFindOrCreateInputVectorGroupStateTargets(
		    context, payload_input, count, single_grouping.input, group_sources, sink_info, targets, recorder);
	}

	bool TryUpdateRowPointerGroupPayloads(DataChunk &payload_input, Vector &row_pointers, idx_t count,
	                                      const vector<ExecutionRowPointerGroupKeySource> &group_sources,
	                                      const vector<idx_t> &payload_source_indices,
	                                      const ExecutionRegionAggregateSinkInfo &sink_info,
	                                      const vector<const ExecutionPrimitiveAggregateUpdateLane *> &lanes,
	                                      optional_ptr<ExecutionOperatorStageRecorder> recorder = nullptr) override {
		if (!CanUseSingleGroupingState()) {
			return false;
		}
		auto single_grouping = GetSingleGroupingSinkState();
		return single_grouping.grouping.table_data.TryUpdateRowPointerGroupPrimitivePayloads(
		    context, payload_input, row_pointers, count, group_sources, payload_source_indices, single_grouping.input,
		    sink_info, lanes, recorder);
	}

	bool TryAppendNewGroupsWithStateAddresses(
	    DataChunk &input, const ExecutionRegionAggregateSinkInfo &sink_info,
	    ExecutionGroupedAggregateStateAddressUpdateFunction update_function, void *update_state,
	    optional_ptr<ExecutionOperatorStageRecorder> recorder = nullptr,
	    optional_ptr<const ExecutionDenseGroupDomain> dense_domain = nullptr) override {
		if (!CanUseSingleGroupingState()) {
			return false;
		}
		auto single_grouping = GetSingleGroupingSinkState();
		return single_grouping.grouping.table_data.TryAppendNewGroupsWithStateAddresses(
		    context, input, single_grouping.input, sink_info, update_function, update_state, recorder, dense_domain);
	}

	bool TryEnableProvenUniqueAppend(DataChunk &groups,
	                                 ExecutionGroupedAggregateAppendProof append_proof = {}) override {
		if (!CanUseSingleGroupingState()) {
			return false;
		}
		auto single_grouping = GetSingleGroupingSinkState();
		return single_grouping.grouping.table_data.TryEnableProvenUniqueAppend(context, single_grouping.input, groups,
		                                                                       append_proof);
	}

	void RequireAppendFinalCombine() override {
		if (!CanUseSingleGroupingState()) {
			return;
		}
		auto single_grouping = GetSingleGroupingSinkState();
		single_grouping.grouping.table_data.RequireAppendFinalCombine(context, single_grouping.input);
	}

	void RecordDirectStateAddressUpdates(idx_t count) override {
		if (!CanUseSingleGroupingState()) {
			return;
		}
		auto single_grouping = GetSingleGroupingSinkState();
		single_grouping.grouping.table_data.RecordDirectStateAddressUpdates(context, single_grouping.input, count);
	}

private:
	ExecutionContext &context;
	const PhysicalHashAggregate &op;
	HashAggregateGlobalSinkState &global_state;
	HashAggregateLocalSinkState &local_state;
	InterruptState &interrupt_state;
};

static ExecutionPrimitiveAggregateUpdateBinding
BuildHashAggregatePrimitiveUpdateBinding(const PhysicalHashAggregate &op,
                                         const ExecutionRegionAggregateSinkInfo &sink_info) {
	ExecutionPrimitiveAggregateUpdateBinding result;
	auto &contract = sink_info.contract;
	if (!contract.grouped_state_layout_ready || contract.grouped_state_offsets.size() < sink_info.aggregates.size()) {
		result.blocker = "hash-aggregate-primitive-update-grouped-state-layout";
		return result;
	}
	result.lanes.reserve(sink_info.aggregates.size());
	for (auto &aggregate_info : sink_info.aggregates) {
		if (aggregate_info.aggregate_index >= op.grouped_aggregate_data.aggregates.size() ||
		    aggregate_info.aggregate_index >= contract.grouped_state_offsets.size()) {
			result.blocker = "hash-aggregate-primitive-update-aggregate-index-out-of-range";
			return result;
		}
		auto &aggregate =
		    op.grouped_aggregate_data.aggregates[aggregate_info.aggregate_index]->Cast<BoundAggregateExpression>();
		ExecutionPrimitiveAggregateUpdateLane lane;
		if (!ExecutionBindPrimitiveAggregateUpdateLane(aggregate, aggregate_info, lane, result.blocker)) {
			result.blocker = "hash-aggregate-" + result.blocker;
			return result;
		}
		lane.state_offset = contract.grouped_state_offsets[aggregate_info.aggregate_index];
		result.lanes.push_back(lane);
	}
	result.ready = !result.lanes.empty() && result.lanes.size() == sink_info.aggregates.size();
	result.blocker = result.ready ? string() : "hash-aggregate-primitive-update-empty";
	return result;
}

static string ValidateHashAggregateExecutionSink(const ExecutionRegionAggregateSinkInfo &sink_info) {
	if (sink_info.Kind() != ExecutionRegionSinkKind::HASH_AGGREGATE_UPDATE) {
		return "hash-aggregate-runtime-kind-mismatch";
	}
	auto &contract = sink_info.contract;
	if (contract.native_state_update_contract.status != ExecutionRegionStateContractStatus::READY) {
		return contract.native_state_update_contract.blocker.empty() ? "hash-aggregate-state-update-contract-not-ready"
		                                                             : contract.native_state_update_contract.blocker;
	}
	auto blocker = ExecutionRegionAggregateNativeStateUpdateBlocker(contract, sink_info.aggregates, sink_info.groups);
	if (!blocker.empty()) {
		return blocker;
	}
	return string();
}

//! Resolves a chunk's groups to their states in a thread's dense table
class HashAggregateDenseStateAddressState : public ExecutionGroupedAggregateStateAddressState {
public:
	HashAggregateDenseStateAddressState(const PhysicalHashAggregate &op_p, PerfectAggregateHashTable &table_p)
	    : op(op_p), table(table_p) {
		group_chunk.InitializeEmpty(op.grouped_aggregate_data.group_types);
	}

	void ResolveStateAddresses(DataChunk &input, Vector &addresses,
	                           optional_ptr<ExecutionOperatorStageRecorder> recorder = nullptr) override {
		(void)recorder;
		auto &groups = op.grouped_aggregate_data.groups;
		for (idx_t group_idx = 0; group_idx < groups.size(); group_idx++) {
			auto &group = groups[group_idx]->Cast<BoundReferenceExpression>();
			group_chunk.data[group_idx].Reference(input.data[group.Index()]);
		}
		group_chunk.SetChildCardinality(input.size());
		table.ResolveStateAddresses(group_chunk, addresses, table.GetStateLayout().aggregate_state_offset);
	}

private:
	const PhysicalHashAggregate &op;
	PerfectAggregateHashTable &table;
	DataChunk group_chunk;
};

//! A compiled region whose group keys span a dense domain aggregates each thread's rows into a perfect hash table
//! instead of the radix table: the region states the domain as a perfect hash aggregate's bits and minima
static bool BindHashAggregateDensePreaggregation(const PhysicalHashAggregate &op, ExecutionContext &context,
                                                 OperatorSinkInput &sink_input,
                                                 const ExecutionRegionAggregateSinkInfo &sink_info,
                                                 ExecutionSinkBinding &binding) {
	auto &contract = sink_info.contract;
	auto &data = op.grouped_aggregate_data;
	auto reject = [&](const char *blocker) {
		binding.blocker = blocker;
		binding.aggregate_update.blocker = blocker;
		return false;
	};
	if (op.groupings.size() != 1 || op.distinct_collection_info || data.groups.empty() ||
	    contract.perfect_required_bits.size() != data.groups.size() ||
	    contract.perfect_group_minima.size() != data.groups.size() ||
	    contract.native_state_update_contract.status != ExecutionRegionStateContractStatus::READY) {
		return reject("hash-aggregate-dense-preaggregation-shape");
	}
	for (auto &binding_expression : data.bindings) {
		if (binding_expression->Function().HasStateDestructorCallback()) {
			return reject("hash-aggregate-dense-preaggregation-destructor");
		}
	}
	auto blocker = ExecutionRegionAggregateNativeStateUpdateBlocker(contract, sink_info.aggregates, sink_info.groups);
	if (!blocker.empty()) {
		binding.blocker = blocker;
		binding.aggregate_update.blocker = blocker;
		return false;
	}
	auto &local_state = sink_input.local_state.Cast<HashAggregateLocalSinkState>();
	if (!local_state.dense_table) {
		local_state.dense_table = make_uniq<PerfectAggregateHashTable>(
		    context.client, BufferAllocator::Get(context.client), data.group_types, data.payload_types,
		    AggregateObject::CreateAggregateObjects(data.bindings), contract.perfect_group_minima,
		    contract.perfect_required_bits);
	}
	auto &table = *local_state.dense_table;
	binding.ready = true;
	binding.aggregate_update.ready = true;
	binding.aggregate_update.state = ExecutionOperatorSinkAggregateUpdate(context, op, sink_input);
	binding.aggregate_update.grouped_state.ready = true;
	binding.aggregate_update.grouped_state.state = make_shared_ptr<HashAggregateDenseStateAddressState>(op, table);
	auto state_layout = table.GetStateLayout();
	auto &perfect_hash_layout = binding.aggregate_update.grouped_state.perfect_hash_layout;
	perfect_hash_layout.ready = true;
	perfect_hash_layout.data = state_layout.data;
	perfect_hash_layout.group_is_set = state_layout.group_is_set;
	perfect_hash_layout.group_states_marked = state_layout.group_states_marked;
	perfect_hash_layout.deferred_group_marks = state_layout.deferred_group_marks;
	perfect_hash_layout.total_groups = state_layout.total_groups;
	perfect_hash_layout.tuple_size = state_layout.tuple_size;
	perfect_hash_layout.aggregate_state_offset = state_layout.aggregate_state_offset;
	perfect_hash_layout.blocker = "none";
	binding.aggregate_update.grouped_state.blocker.clear();
	binding.aggregate_update.primitive = BuildHashAggregatePrimitiveUpdateBinding(op, sink_info);
	binding.aggregate_update.blocker.clear();
	binding.blocker.clear();
	return true;
}

void PhysicalHashAggregate::SetMultiScan(GlobalSinkState &state) {
	auto &gstate = state.Cast<HashAggregateGlobalSinkState>();
	for (auto &grouping_state : gstate.grouping_states) {
		RadixPartitionedHashTable::SetMultiScan(*grouping_state.table_state);
	}
}

//===--------------------------------------------------------------------===//
// Sink
//===--------------------------------------------------------------------===//
unique_ptr<GlobalSinkState> PhysicalHashAggregate::GetGlobalSinkState(ClientContext &context) const {
	return make_uniq<HashAggregateGlobalSinkState>(*this, context);
}

unique_ptr<LocalSinkState> PhysicalHashAggregate::GetLocalSinkState(ExecutionContext &context) const {
	return make_uniq<HashAggregateLocalSinkState>(*this, context);
}

void PhysicalHashAggregate::SinkDistinctGrouping(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input,
                                                 idx_t grouping_idx) const {
	auto &sink = input.local_state.Cast<HashAggregateLocalSinkState>();
	auto &global_sink = input.global_state.Cast<HashAggregateGlobalSinkState>();

	auto &grouping_gstate = global_sink.grouping_states[grouping_idx];
	auto &grouping_lstate = sink.grouping_states[grouping_idx];
	auto &distinct_info = *distinct_collection_info;

	auto &distinct_state = grouping_gstate.distinct_state;
	auto &distinct_data = groupings[grouping_idx].distinct_data;

	DataChunk empty_chunk;

	// Create an empty filter for Sink, since we don't need to update any aggregate states here
	unsafe_vector<idx_t> empty_filter;

	for (idx_t &idx : distinct_info.indices) {
		auto &aggregate = grouped_aggregate_data.aggregates[idx]->Cast<BoundAggregateExpression>();

		D_ASSERT(distinct_info.table_map.count(idx));
		idx_t table_idx = distinct_info.table_map[idx];
		if (!distinct_data->radix_tables[table_idx]) {
			continue;
		}
		D_ASSERT(distinct_data->radix_tables[table_idx]);
		auto &radix_table = *distinct_data->radix_tables[table_idx];
		auto &radix_global_sink = *distinct_state->radix_states[table_idx];
		auto &radix_local_sink = *grouping_lstate.distinct_states[table_idx];

		InterruptState interrupt_state;
		OperatorSinkInput sink_input {radix_global_sink, radix_local_sink, interrupt_state};

		if (aggregate.GetFilter()) {
			// the filter references its payload column: point that column of the filter chunk at the input
			auto &filtered_data = sink.filter_set.GetFilterData(idx);
			auto &filter_chunk = sink.distinct_filter_chunk;
			auto filter_idx = aggregate.GetFilter()->Cast<BoundReferenceExpression>().Index();
			auto it = filter_columns.find(filter_idx);
			D_ASSERT(it != filter_columns.end());
			D_ASSERT(it->second < chunk.data.size());
			filter_chunk.data[filter_idx].Reference(chunk.data[it->second]);
			filter_chunk.SetCardinalityUnsafe(chunk.size());
			idx_t count = filtered_data.Select(filter_chunk);
			if (count == 0) {
				continue;
			}

			// the input chunk is reused after this: slice the columns the hash table groups on into a separate chunk
			auto &filtered_input = sink.distinct_filtered_input;
			for (auto &group : distinct_data->grouped_aggregate_data[table_idx]->groups) {
				auto col_idx = group->Cast<BoundReferenceExpression>().Index();
				filtered_input.data[col_idx].Slice(chunk.data[col_idx], filtered_data.true_sel, count);
			}
			filtered_input.SetCardinalityUnsafe(count);

			radix_table.Sink(context, filtered_input, sink_input, empty_chunk, empty_filter);
		} else {
			radix_table.Sink(context, chunk, sink_input, empty_chunk, empty_filter);
		}
	}
}

void PhysicalHashAggregate::SinkDistinct(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const {
	for (idx_t i = 0; i < groupings.size(); i++) {
		SinkDistinctGrouping(context, chunk, input, i);
	}
}

SinkResultType PhysicalHashAggregate::Sink(ExecutionContext &context, DataChunk &chunk,
                                           OperatorSinkInput &input) const {
	auto &local_state = input.local_state.Cast<HashAggregateLocalSinkState>();
	auto &global_state = input.global_state.Cast<HashAggregateGlobalSinkState>();

	if (distinct_collection_info) {
		SinkDistinct(context, chunk, input);
	}

	if (CanSkipRegularSink()) {
		return SinkResultType::NEED_MORE_INPUT;
	}

	DataChunk &aggregate_input_chunk = local_state.aggregate_input_chunk;
	auto &aggregates = grouped_aggregate_data.aggregates;
	idx_t aggregate_input_idx = 0;

	// Populate the aggregate child vectors
	for (auto &aggregate : aggregates) {
		auto &aggr = aggregate->Cast<BoundAggregateExpression>();
		for (auto &child_expr : aggr.GetChildren()) {
			D_ASSERT(child_expr->GetExpressionType() == ExpressionType::BOUND_REF);
			auto &bound_ref_expr = child_expr->Cast<BoundReferenceExpression>();
			D_ASSERT(bound_ref_expr.Index() < chunk.data.size());
			aggregate_input_chunk.data[aggregate_input_idx++].Reference(chunk.data[bound_ref_expr.Index()]);
		}
	}
	// Populate the filter vectors: one per distinct filter, following the children
	for (auto &entry : filter_columns) {
		D_ASSERT(entry.first >= aggregate_input_idx && entry.second < chunk.data.size());
		aggregate_input_chunk.data[entry.first].Reference(chunk.data[entry.second]);
	}

	aggregate_input_chunk.SetChildCardinality(chunk.size());
	aggregate_input_chunk.Verify(context.client.db);

	// For every grouping set there is one radix_table
	for (idx_t i = 0; i < groupings.size(); i++) {
		auto &grouping_global_state = global_state.grouping_states[i];
		auto &grouping_local_state = local_state.grouping_states[i];
		InterruptState interrupt_state;
		OperatorSinkInput sink_input {*grouping_global_state.table_state, *grouping_local_state.table_state,
		                              interrupt_state};

		auto &grouping = groupings[i];
		auto &table = grouping.table_data;
		table.Sink(context, chunk, sink_input, aggregate_input_chunk, non_distinct_filter);
	}

	return SinkResultType::NEED_MORE_INPUT;
}

bool PhysicalHashAggregate::BindExecutionSink(ExecutionContext &context, DataChunk &input,
                                              OperatorSinkInput &sink_input,
                                              const ExecutionRegionAggregateSinkInfo &sink_info,
                                              ExecutionSinkBinding &binding) const {
	(void)input;
	binding = ExecutionSinkBinding();
	binding.kind = sink_info.Kind();
	if (sink_info.Kind() == ExecutionRegionSinkKind::PERFECT_HASH_AGGREGATE_UPDATE) {
		return BindHashAggregateDensePreaggregation(*this, context, sink_input, sink_info, binding);
	}
	auto blocker = ValidateHashAggregateExecutionSink(sink_info);
	if (!blocker.empty()) {
		binding.blocker = blocker;
		binding.aggregate_update.blocker = blocker;
		return false;
	}

	auto &global_state = sink_input.global_state.Cast<HashAggregateGlobalSinkState>();
	auto &local_state = sink_input.local_state.Cast<HashAggregateLocalSinkState>();
	binding.ready = true;
	binding.aggregate_update.ready = true;
	binding.aggregate_update.state = ExecutionOperatorSinkAggregateUpdate(context, *this, sink_input);
	binding.aggregate_update.grouped_state.ready = true;
	binding.aggregate_update.grouped_state.state = make_shared_ptr<HashAggregateStateAddressState>(
	    context, *this, global_state, local_state, sink_input.interrupt_state);
	binding.aggregate_update.grouped_state.blocker.clear();
	binding.aggregate_update.primitive = BuildHashAggregatePrimitiveUpdateBinding(*this, sink_info);
	binding.aggregate_update.blocker.clear();
	binding.blocker.clear();
	return true;
}

//===--------------------------------------------------------------------===//
// Combine
//===--------------------------------------------------------------------===//
void PhysicalHashAggregate::CombineDistinct(ExecutionContext &context, OperatorSinkCombineInput &input) const {
	auto &global_sink = input.global_state.Cast<HashAggregateGlobalSinkState>();
	auto &sink = input.local_state.Cast<HashAggregateLocalSinkState>();

	if (!distinct_collection_info) {
		return;
	}
	for (idx_t i = 0; i < groupings.size(); i++) {
		auto &grouping_gstate = global_sink.grouping_states[i];
		auto &grouping_lstate = sink.grouping_states[i];

		auto &distinct_data = groupings[i].distinct_data;
		auto &distinct_state = grouping_gstate.distinct_state;

		const auto table_count = distinct_data->radix_tables.size();
		for (idx_t table_idx = 0; table_idx < table_count; table_idx++) {
			if (!distinct_data->radix_tables[table_idx]) {
				continue;
			}
			auto &radix_table = *distinct_data->radix_tables[table_idx];
			auto &radix_global_sink = *distinct_state->radix_states[table_idx];
			auto &radix_local_sink = *grouping_lstate.distinct_states[table_idx];

			radix_table.Combine(context, radix_global_sink, radix_local_sink);
		}
	}
}

//! The first thread to combine hands its dense table over; the others combine theirs into it stripe by stripe, each
//! starting at a different stripe, so threads that finish together combine at the same time
static void CombineHashAggregateDenseTable(ClientContext &context, HashAggregateGlobalSinkState &gstate,
                                           HashAggregateLocalSinkState &lstate) {
	if (!lstate.dense_table) {
		return;
	}
	auto &local_table = *lstate.dense_table;
	local_table.ResolveDeferredGroupMarks();
	optional_ptr<PerfectAggregateHashTable> global_table;
	{
		lock_guard<mutex> guard(gstate.dense_lock);
		if (!gstate.dense_table) {
			const auto stripe_groups = HashAggregateGlobalSinkState::DENSE_STRIPE_GROUPS;
			gstate.dense_stripe_count = (local_table.Capacity() + stripe_groups - 1) / stripe_groups;
			gstate.dense_stripe_locks = make_uniq_array<mutex>(gstate.dense_stripe_count);
			const auto threads = NumericCast<idx_t>(TaskScheduler::GetScheduler(context).NumberOfThreads());
			gstate.dense_start_spread = MaxValue<idx_t>(gstate.dense_stripe_count / MaxValue<idx_t>(threads, 1), 1);
			gstate.dense_table = std::move(lstate.dense_table);
			return;
		}
		global_table = gstate.dense_table.get();
	}
	const auto start = gstate.dense_combine_count++ * gstate.dense_start_spread;
	idx_t new_group_count = 0;
	for (idx_t i = 0; i < gstate.dense_stripe_count; i++) {
		const auto stripe = (start + i) % gstate.dense_stripe_count;
		const auto begin = stripe * HashAggregateGlobalSinkState::DENSE_STRIPE_GROUPS;
		const auto end = MinValue(begin + HashAggregateGlobalSinkState::DENSE_STRIPE_GROUPS, local_table.Capacity());
		lock_guard<mutex> stripe_guard(gstate.dense_stripe_locks[stripe]);
		new_group_count += global_table->CombineRange(local_table, begin, end);
	}
	lock_guard<mutex> guard(gstate.dense_lock);
	global_table->FinishCombine(local_table, new_group_count);
	lstate.dense_table.reset();
}

SinkCombineResultType PhysicalHashAggregate::Combine(ExecutionContext &context, OperatorSinkCombineInput &input) const {
	auto &gstate = input.global_state.Cast<HashAggregateGlobalSinkState>();
	auto &llstate = input.local_state.Cast<HashAggregateLocalSinkState>();
	CombineHashAggregateDenseTable(context.client, gstate, llstate);

	OperatorSinkCombineInput combine_distinct_input {gstate, llstate, input.interrupt_state};
	CombineDistinct(context, combine_distinct_input);

	if (CanSkipRegularSink()) {
		return SinkCombineResultType::FINISHED;
	}
	for (idx_t i = 0; i < groupings.size(); i++) {
		auto &grouping_gstate = gstate.grouping_states[i];
		auto &grouping_lstate = llstate.grouping_states[i];

		auto &grouping = groupings[i];
		auto &table = grouping.table_data;
		table.Combine(context, *grouping_gstate.table_state, *grouping_lstate.table_state);
	}

	return SinkCombineResultType::FINISHED;
}

//===--------------------------------------------------------------------===//
// Finalize
//===--------------------------------------------------------------------===//
class HashAggregateFinalizeEvent : public BasePipelineEvent {
public:
	//! "Regular" Finalize Event that is scheduled after combining the thread-local distinct HTs
	HashAggregateFinalizeEvent(ClientContext &context, Pipeline *pipeline_p, const PhysicalHashAggregate &op_p,
	                           HashAggregateGlobalSinkState &gstate_p)
	    : BasePipelineEvent(*pipeline_p), context(context), op(op_p), gstate(gstate_p) {
	}

public:
	void Schedule() override;

private:
	ClientContext &context;

	const PhysicalHashAggregate &op;
	HashAggregateGlobalSinkState &gstate;
};

class HashAggregateFinalizeTask : public ExecutorTask {
public:
	HashAggregateFinalizeTask(ClientContext &context, Pipeline &pipeline, shared_ptr<Event> event_p,
	                          const PhysicalHashAggregate &op, HashAggregateGlobalSinkState &state_p)
	    : ExecutorTask(pipeline.executor, std::move(event_p)), context(context), pipeline(pipeline), op(op),
	      gstate(state_p) {
	}

public:
	TaskExecutionResult ExecuteTask(TaskExecutionMode mode) override;

	string TaskType() const override {
		return "HashAggregateFinalizeTask";
	}

private:
	ClientContext &context;
	Pipeline &pipeline;

	const PhysicalHashAggregate &op;
	HashAggregateGlobalSinkState &gstate;
};

void HashAggregateFinalizeEvent::Schedule() {
	vector<shared_ptr<Task>> tasks;
	tasks.push_back(make_uniq<HashAggregateFinalizeTask>(context, *pipeline, shared_from_this(), op, gstate));
	D_ASSERT(!tasks.empty());
	SetTasks(std::move(tasks));
}

TaskExecutionResult HashAggregateFinalizeTask::ExecuteTask(TaskExecutionMode mode) {
	op.FinalizeInternal(pipeline, *event, context, gstate, false);
	D_ASSERT(!gstate.finished);
	gstate.finished = true;
	event->FinishTask();
	return TaskExecutionResult::TASK_FINISHED;
}

//! Hands the dense table's groups to the radix tables: tasks claim ranges of slots, find or create their groups in a
//! local radix state of their own and combine the dense states into them. The regular finalize follows
class HashAggregateDenseFlushEvent : public BasePipelineEvent {
public:
	//! The slots a task claims at a time
	static constexpr idx_t FLUSH_SLOTS = 65536;

	HashAggregateDenseFlushEvent(ClientContext &context, Pipeline &pipeline_p, const PhysicalHashAggregate &op_p,
	                             HashAggregateGlobalSinkState &gstate_p)
	    : BasePipelineEvent(pipeline_p), context(context), op(op_p), gstate(gstate_p) {
	}

	void Schedule() override;
	void FinishEvent() override;

	ClientContext &context;
	const PhysicalHashAggregate &op;
	HashAggregateGlobalSinkState &gstate;
	//! The first slot no task has claimed
	atomic<idx_t> next_slot {0};
};

class HashAggregateDenseFlushTask : public ExecutorTask {
public:
	HashAggregateDenseFlushTask(Pipeline &pipeline_p, shared_ptr<Event> event_p, const PhysicalHashAggregate &op_p,
	                            HashAggregateGlobalSinkState &gstate_p)
	    : ExecutorTask(pipeline_p.executor, std::move(event_p)), pipeline(pipeline_p), op(op_p), gstate(gstate_p) {
	}

	TaskExecutionResult ExecuteTask(TaskExecutionMode mode) override;

	string TaskType() const override {
		return "HashAggregateDenseFlushTask";
	}

private:
	Pipeline &pipeline;
	const PhysicalHashAggregate &op;
	HashAggregateGlobalSinkState &gstate;
};

void HashAggregateDenseFlushEvent::Schedule() {
	const auto ranges = (gstate.dense_table->Capacity() + FLUSH_SLOTS - 1) / FLUSH_SLOTS;
	const auto task_count =
	    MinValue<idx_t>(ranges, NumericCast<idx_t>(TaskScheduler::GetScheduler(context).NumberOfThreads()));
	vector<shared_ptr<Task>> tasks;
	for (idx_t i = 0; i < MaxValue<idx_t>(task_count, 1); i++) {
		tasks.push_back(make_uniq<HashAggregateDenseFlushTask>(*pipeline, shared_from_this(), op, gstate));
	}
	SetTasks(std::move(tasks));
}

void HashAggregateDenseFlushEvent::FinishEvent() {
	gstate.dense_table.reset();
	InsertEvent(make_shared_ptr<HashAggregateFinalizeEvent>(context, pipeline.get(), op, gstate));
}

//! The dense table lays a group's aggregate states out one after another, as a radix row does after its aggregate
//! offset: combine them aggregate by aggregate
static void CombineHashAggregateDenseStates(const TupleDataLayout &layout, Vector &sources, Vector &rows, idx_t count,
                                            ArenaAllocator &allocator) {
	VectorOperations::AddInPlace(rows, UnsafeNumericCast<int64_t>(layout.GetAggrOffset()));
	for (auto &aggregate : layout.GetAggregates()) {
		AggregateInputData input(aggregate, allocator, AggregateCombineType::ALLOW_DESTRUCTIVE);
		aggregate.function.GetStateCombineCallback()(sources, rows, input, count);
		VectorOperations::AddInPlace(sources, UnsafeNumericCast<int64_t>(aggregate.payload_size));
		VectorOperations::AddInPlace(rows, UnsafeNumericCast<int64_t>(aggregate.payload_size));
	}
}

TaskExecutionResult HashAggregateDenseFlushTask::ExecuteTask(TaskExecutionMode mode) {
	auto &flush_event = event->Cast<HashAggregateDenseFlushEvent>();
	auto &dense_table = *gstate.dense_table;
	auto &grouping = op.groupings[0];
	auto &grouping_state = gstate.grouping_states[0];

	ThreadContext thread_context(executor.context);
	ExecutionContext execution_context(executor.context, thread_context, &pipeline);
	auto local_sink_state = grouping.table_data.GetLocalSinkState(execution_context);
	InterruptState interrupt_state(shared_from_this());
	OperatorSinkInput sink_input {*grouping_state.table_state, *local_sink_state, interrupt_state};

	DataChunk groups;
	groups.Initialize(executor.context, op.grouped_aggregate_data.group_types);
	Vector sources(LogicalType::POINTER);
	Vector rows(LogicalType::POINTER);
	ArenaAllocator allocator(BufferAllocator::Get(executor.context));
	auto &layout = grouping.table_data.GetLayout();
	const auto capacity = dense_table.Capacity();
	while (true) {
		const auto begin = flush_event.next_slot.fetch_add(HashAggregateDenseFlushEvent::FLUSH_SLOTS);
		if (begin >= capacity) {
			break;
		}
		const auto end = MinValue(begin + HashAggregateDenseFlushEvent::FLUSH_SLOTS, capacity);
		for (idx_t position = begin; position < end;) {
			groups.Reset();
			dense_table.ScanGroupStates(position, end, groups, sources);
			const auto count = groups.size();
			if (count == 0) {
				continue;
			}
			grouping.table_data.ResolveGroupRows(execution_context, groups, sink_input, rows,
			                                     GroupRowAddresses::PER_GROUP);
			FlatVector::SetSize(rows, count);
			CombineHashAggregateDenseStates(layout, sources, rows, count, allocator);
		}
	}
	grouping.table_data.Combine(execution_context, *grouping_state.table_state, *local_sink_state);
	event->FinishTask();
	return TaskExecutionResult::TASK_FINISHED;
}

class HashAggregateDistinctFinalizeEvent : public BasePipelineEvent {
public:
	//! Distinct Finalize Event that is scheduled if we have distinct aggregates
	HashAggregateDistinctFinalizeEvent(ClientContext &context, Pipeline &pipeline_p, const PhysicalHashAggregate &op_p,
	                                   HashAggregateGlobalSinkState &gstate_p)
	    : BasePipelineEvent(pipeline_p), context(context), op(op_p), gstate(gstate_p) {
	}

public:
	void Schedule() override;
	void FinishEvent() override;

private:
	idx_t CreateGlobalSources();

private:
	ClientContext &context;

	const PhysicalHashAggregate &op;
	HashAggregateGlobalSinkState &gstate;

public:
	//! The GlobalSourceStates for all the radix tables of the distinct aggregates
	vector<vector<unique_ptr<GlobalSourceState>>> global_source_states;
};

class HashAggregateDistinctFinalizeTask : public ExecutorTask {
public:
	HashAggregateDistinctFinalizeTask(Pipeline &pipeline, shared_ptr<Event> event_p, const PhysicalHashAggregate &op,
	                                  HashAggregateGlobalSinkState &state_p)
	    : ExecutorTask(pipeline.executor, std::move(event_p)), pipeline(pipeline), op(op), gstate(state_p) {
	}

public:
	TaskExecutionResult ExecuteTask(TaskExecutionMode mode) override;

	string TaskType() const override {
		return "HashAggregateDistinctFinalizeTask";
	}

private:
	TaskExecutionResult AggregateDistinctGrouping(const idx_t grouping_idx);

private:
	Pipeline &pipeline;

	const PhysicalHashAggregate &op;
	HashAggregateGlobalSinkState &gstate;

	unique_ptr<LocalSinkState> local_sink_state;
	idx_t grouping_idx = 0;
	unique_ptr<LocalSourceState> radix_table_lstate;
	bool blocked = false;
	idx_t aggregation_idx = 0;
	idx_t payload_idx = 0;
	idx_t next_payload_idx = 0;
};

void HashAggregateDistinctFinalizeEvent::Schedule() {
	auto n_tasks = CreateGlobalSources();
	n_tasks = MinValue<idx_t>(n_tasks, TaskScheduler::GetScheduler(context).NumberOfThreads());
	vector<shared_ptr<Task>> tasks;
	for (idx_t i = 0; i < n_tasks; i++) {
		tasks.push_back(make_uniq<HashAggregateDistinctFinalizeTask>(*pipeline, shared_from_this(), op, gstate));
	}
	SetTasks(std::move(tasks));
}

idx_t HashAggregateDistinctFinalizeEvent::CreateGlobalSources() {
	auto &aggregates = op.grouped_aggregate_data.aggregates;
	global_source_states.reserve(op.groupings.size());

	idx_t n_tasks = 0;
	for (idx_t grouping_idx = 0; grouping_idx < op.groupings.size(); grouping_idx++) {
		auto &grouping = op.groupings[grouping_idx];
		auto &distinct_state = *gstate.grouping_states[grouping_idx].distinct_state;
		auto &distinct_data = *grouping.distinct_data;

		vector<unique_ptr<GlobalSourceState>> aggregate_sources;
		aggregate_sources.reserve(aggregates.size());
		for (idx_t agg_idx = 0; agg_idx < aggregates.size(); agg_idx++) {
			auto &aggregate = aggregates[agg_idx];
			auto &aggr = aggregate->Cast<BoundAggregateExpression>();

			if (!aggr.IsDistinct()) {
				aggregate_sources.push_back(nullptr);
				continue;
			}
			D_ASSERT(distinct_data.info.table_map.count(agg_idx));

			auto table_idx = distinct_data.info.table_map.at(agg_idx);
			auto &radix_table_p = distinct_data.radix_tables[table_idx];
			n_tasks += radix_table_p->MaxThreads(*distinct_state.radix_states[table_idx]);
			aggregate_sources.push_back(radix_table_p->GetGlobalSourceState(context));
		}
		global_source_states.push_back(std::move(aggregate_sources));
	}

	return MaxValue<idx_t>(n_tasks, 1);
}

void HashAggregateDistinctFinalizeEvent::FinishEvent() {
	// Now that everything is added to the main ht, we can actually finalize
	auto new_event = make_shared_ptr<HashAggregateFinalizeEvent>(context, pipeline.get(), op, gstate);
	this->InsertEvent(std::move(new_event));
}

TaskExecutionResult HashAggregateDistinctFinalizeTask::ExecuteTask(TaskExecutionMode mode) {
	for (; grouping_idx < op.groupings.size(); grouping_idx++) {
		auto res = AggregateDistinctGrouping(grouping_idx);
		if (res == TaskExecutionResult::TASK_BLOCKED) {
			return res;
		}
		D_ASSERT(res == TaskExecutionResult::TASK_FINISHED);
		aggregation_idx = 0;
		payload_idx = 0;
		next_payload_idx = 0;
		local_sink_state = nullptr;
	}
	event->FinishTask();
	return TaskExecutionResult::TASK_FINISHED;
}

TaskExecutionResult HashAggregateDistinctFinalizeTask::AggregateDistinctGrouping(const idx_t grouping_idx) {
	D_ASSERT(op.distinct_collection_info);
	auto &info = *op.distinct_collection_info;

	auto &grouping_data = op.groupings[grouping_idx];
	auto &grouping_state = gstate.grouping_states[grouping_idx];
	D_ASSERT(grouping_state.distinct_state);
	auto &distinct_state = *grouping_state.distinct_state;
	auto &distinct_data = *grouping_data.distinct_data;

	auto &aggregates = info.aggregates;

	// Thread-local contexts
	ThreadContext thread_context(executor.context);
	ExecutionContext execution_context(executor.context, thread_context, &pipeline);

	// Sink state to sink into global HTs
	InterruptState interrupt_state(shared_from_this());
	auto &global_sink_state = *grouping_state.table_state;
	if (!local_sink_state) {
		local_sink_state = grouping_data.table_data.GetLocalSinkState(execution_context);
	}
	OperatorSinkInput sink_input {global_sink_state, *local_sink_state, interrupt_state};

	// Create a chunk that mimics the 'input' chunk in Sink, for storing the group vectors
	DataChunk group_chunk;
	if (!op.input_group_types.empty()) {
		group_chunk.Initialize(executor.context, op.input_group_types);
	}

	const idx_t group_by_size = op.grouped_aggregate_data.groups.size();

	DataChunk aggregate_input_chunk;
	if (!gstate.payload_types.empty()) {
		aggregate_input_chunk.Initialize(executor.context, gstate.payload_types);
	}

	const auto &finalize_event = event->Cast<HashAggregateDistinctFinalizeEvent>();

	auto &agg_idx = aggregation_idx;
	for (; agg_idx < op.grouped_aggregate_data.aggregates.size(); agg_idx++) {
		auto &aggregate = aggregates[agg_idx]->Cast<BoundAggregateExpression>();

		if (!blocked) {
			// Forward the payload idx
			payload_idx = next_payload_idx;
			next_payload_idx = payload_idx + aggregate.GetChildren().size();
		}

		// If aggregate is not distinct, skip it
		if (!distinct_data.IsDistinct(agg_idx)) {
			continue;
		}

		D_ASSERT(distinct_data.info.table_map.count(agg_idx));
		const auto &table_idx = distinct_data.info.table_map.at(agg_idx);
		auto &radix_table = distinct_data.radix_tables[table_idx];

		auto &sink = *distinct_state.radix_states[table_idx];
		if (!blocked) {
			radix_table_lstate = radix_table->GetLocalSourceState(execution_context);
		}
		auto &local_source = *radix_table_lstate;
		OperatorSourceInput source_input {*finalize_event.global_source_states[grouping_idx][agg_idx], local_source,
		                                  interrupt_state};

		// Create a duplicate of the output_chunk, because of multi-threading we cant alter the original
		DataChunk output_chunk;
		output_chunk.Initialize(executor.context, distinct_state.distinct_output_chunks[table_idx]->GetTypes());

		// Fetch all the data from the aggregate ht, and Sink it into the main ht
		while (true) {
			output_chunk.Reset();
			group_chunk.Reset();

			auto res = radix_table->GetData(execution_context, output_chunk, sink, source_input);
			if (res == SourceResultType::FINISHED) {
				D_ASSERT(output_chunk.size() == 0);
				break;
			} else if (res == SourceResultType::BLOCKED) {
				blocked = true;
				return TaskExecutionResult::TASK_BLOCKED;
			}

			auto &grouped_aggregate_data = *distinct_data.grouped_aggregate_data[table_idx];
			for (idx_t group_idx = 0; group_idx < group_by_size; group_idx++) {
				auto &group = grouped_aggregate_data.groups[group_idx];
				auto &bound_ref_expr = group->Cast<BoundReferenceExpression>();
				group_chunk.data[bound_ref_expr.Index()].Reference(output_chunk.data[group_idx]);
			}

			aggregate_input_chunk.Reset();
			for (idx_t child_idx = 0; child_idx < grouped_aggregate_data.groups.size() - group_by_size; child_idx++) {
				aggregate_input_chunk.data[payload_idx + child_idx].Reference(
				    output_chunk.data[group_by_size + child_idx]);
			}
			aggregate_input_chunk.SetChildCardinality(output_chunk.size());

			// Sink it into the main ht
			grouping_data.table_data.Sink(execution_context, group_chunk, sink_input, aggregate_input_chunk, {agg_idx});
		}
		blocked = false;
	}
	grouping_data.table_data.Combine(execution_context, global_sink_state, *local_sink_state);
	return TaskExecutionResult::TASK_FINISHED;
}

SinkFinalizeType PhysicalHashAggregate::FinalizeDistinct(Pipeline &pipeline, Event &event, ClientContext &context,
                                                         GlobalSinkState &gstate_p) const {
	auto &gstate = gstate_p.Cast<HashAggregateGlobalSinkState>();
	D_ASSERT(distinct_collection_info);

	for (idx_t i = 0; i < groupings.size(); i++) {
		auto &grouping = groupings[i];
		auto &distinct_data = *grouping.distinct_data;
		auto &distinct_state = *gstate.grouping_states[i].distinct_state;

		for (idx_t table_idx = 0; table_idx < distinct_data.radix_tables.size(); table_idx++) {
			if (!distinct_data.radix_tables[table_idx]) {
				continue;
			}
			auto &radix_table = distinct_data.radix_tables[table_idx];
			auto &radix_state = *distinct_state.radix_states[table_idx];
			radix_table->Finalize(context, radix_state);
		}
	}
	auto new_event = make_shared_ptr<HashAggregateDistinctFinalizeEvent>(context, pipeline, *this, gstate);
	event.InsertEvent(std::move(new_event));
	return SinkFinalizeType::READY;
}

SinkFinalizeType PhysicalHashAggregate::FinalizeInternal(Pipeline &pipeline, Event &event, ClientContext &context,
                                                         GlobalSinkState &gstate_p, bool check_distinct) const {
	auto &gstate = gstate_p.Cast<HashAggregateGlobalSinkState>();

	if (check_distinct && distinct_collection_info) {
		// There are distinct aggregates
		// If these are partitioned those need to be combined first
		// Then we Finalize again, skipping this step
		return FinalizeDistinct(pipeline, event, context, gstate_p);
	}

	for (idx_t i = 0; i < groupings.size(); i++) {
		auto &grouping = groupings[i];
		auto &grouping_gstate = gstate.grouping_states[i];
		grouping.table_data.Finalize(context, *grouping_gstate.table_state);
	}
	return SinkFinalizeType::READY;
}

SinkFinalizeType PhysicalHashAggregate::Finalize(Pipeline &pipeline, Event &event, ClientContext &context,
                                                 OperatorSinkFinalizeInput &input) const {
	auto &gstate = input.global_state.Cast<HashAggregateGlobalSinkState>();
	if (gstate.dense_table) {
		// the dense table's groups go to the radix tables before they finalize
		event.InsertEvent(make_shared_ptr<HashAggregateDenseFlushEvent>(context, pipeline, *this, gstate));
		return SinkFinalizeType::READY;
	}
	return FinalizeInternal(pipeline, event, context, input.global_state, true);
}

//===--------------------------------------------------------------------===//
// Source
//===--------------------------------------------------------------------===//
class HashAggregateGlobalSourceState : public GlobalSourceState {
public:
	HashAggregateGlobalSourceState(ClientContext &context, const PhysicalHashAggregate &op) : op(op) {
		for (auto &grouping : op.groupings) {
			auto &rt = grouping.table_data;
			radix_states.push_back(rt.GetGlobalSourceState(context));
		}
		ResetState(context);
	}

	const PhysicalHashAggregate &op;
	atomic<idx_t> state_index;

	vector<unique_ptr<GlobalSourceState>> radix_states;

private:
	void ResetState(ClientContext &context) {
		state_index = 0;
		for (idx_t grouping_idx = 0; grouping_idx < op.groupings.size(); grouping_idx++) {
			op.groupings[grouping_idx].table_data.ResetGlobalSourceState(context, *radix_states[grouping_idx]);
		}
		GlobalSourceState::Reset(context);
	}

public:
	idx_t MaxThreads() override {
		// If there are no tables, we only need one thread.
		if (op.groupings.empty()) {
			return 1;
		}

		auto &ht_state = op.sink_state->Cast<HashAggregateGlobalSinkState>();
		idx_t threads = 0;
		for (size_t sidx = 0; sidx < op.groupings.size(); ++sidx) {
			auto &grouping = op.groupings[sidx];
			auto &grouping_gstate = ht_state.grouping_states[sidx];
			threads += grouping.table_data.MaxThreads(*grouping_gstate.table_state);
		}
		return MaxValue<idx_t>(1, threads);
	}

	bool SupportsReuse() const override {
		return true;
	}

	void Reset(ClientContext &context) override {
		ResetState(context);
	}
};

unique_ptr<GlobalSourceState> PhysicalHashAggregate::GetGlobalSourceState(ClientContext &context) const {
	return make_uniq<HashAggregateGlobalSourceState>(context, *this);
}

optional_idx PhysicalHashAggregate::FinalizedSourceCardinality() const {
	if (!sink_state) {
		return optional_idx::Invalid();
	}
	auto &sink_gstate = sink_state->Cast<HashAggregateGlobalSinkState>();
	idx_t result = 0;
	for (idx_t grouping_idx = 0; grouping_idx < groupings.size(); grouping_idx++) {
		auto cardinality =
		    groupings[grouping_idx].table_data.FinalizedCount(*sink_gstate.grouping_states[grouping_idx].table_state);
		if (!cardinality.IsValid()) {
			return optional_idx::Invalid();
		}
		result += cardinality.GetIndex();
	}
	return result;
}

class HashAggregateLocalSourceState : public LocalSourceState {
public:
	explicit HashAggregateLocalSourceState(ExecutionContext &context, const PhysicalHashAggregate &op,
	                                       GlobalSourceState &gstate)
	    : op(op) {
		for (auto &grouping : op.groupings) {
			auto &rt = grouping.table_data;
			radix_states.push_back(rt.GetLocalSourceState(context));
		}
		ResetState();
	}

	const PhysicalHashAggregate &op;
	optional_idx radix_idx;
	vector<unique_ptr<LocalSourceState>> radix_states;

private:
	void ResetState() {
		radix_idx.SetInvalid();
	}

public:
	bool SupportsReuse() const override {
		return true;
	}

	void Reset(ExecutionContext &context, GlobalSourceState &gstate) override {
		ResetState();
		for (idx_t grouping_idx = 0; grouping_idx < op.groupings.size(); grouping_idx++) {
			op.groupings[grouping_idx].table_data.ResetLocalSourceState(context, *radix_states[grouping_idx]);
		}
	}
};

unique_ptr<LocalSourceState> PhysicalHashAggregate::GetLocalSourceState(ExecutionContext &context,
                                                                        GlobalSourceState &gstate) const {
	return make_uniq<HashAggregateLocalSourceState>(context, *this, gstate);
}

static SourceResultType ScanHashAggregateState(ExecutionContext &context, DataChunk &chunk, OperatorSourceInput &input,
                                               const PhysicalHashAggregate &op) {
	auto &sink_gstate = op.sink_state->Cast<HashAggregateGlobalSinkState>();
	auto &gstate = input.global_state.Cast<HashAggregateGlobalSourceState>();
	auto &lstate = input.local_state.Cast<HashAggregateLocalSourceState>();
	while (true) {
		if (!lstate.radix_idx.IsValid()) {
			lstate.radix_idx = gstate.state_index.load();
		}
		const auto radix_idx = lstate.radix_idx.GetIndex();
		if (radix_idx >= op.groupings.size()) {
			break;
		}

		auto &grouping = op.groupings[radix_idx];
		auto &radix_table = grouping.table_data;
		auto &grouping_gstate = sink_gstate.grouping_states[radix_idx];

		OperatorSourceInput source_input {*gstate.radix_states[radix_idx], *lstate.radix_states[radix_idx],
		                                  input.interrupt_state, SourceBatchIndexState::UNCHANGED,
		                                  input.stage_recorder};
		auto res = radix_table.GetData(context, chunk, *grouping_gstate.table_state, source_input);
		if (res == SourceResultType::BLOCKED) {
			return res;
		}
		if (chunk.size() != 0) {
			return SourceResultType::HAVE_MORE_OUTPUT;
		}

		{
			ExecutionOperatorStageTimer timer(input.stage_recorder,
			                                  "source_contract.hash_aggregate_state_scan.advance_radix_table");
			// move to the next table
			annotated_lock_guard<annotated_mutex> guard(gstate.lock);
			lstate.radix_idx = lstate.radix_idx.GetIndex() + 1;
			if (lstate.radix_idx.GetIndex() > gstate.state_index) {
				// we have not yet worked on the table
				// move the global index forwards
				gstate.state_index = lstate.radix_idx.GetIndex();
			}
			lstate.radix_idx = gstate.state_index.load();
		}
	}

	return chunk.size() == 0 ? SourceResultType::FINISHED : SourceResultType::HAVE_MORE_OUTPUT;
}

static SourceResultType ScanHashAggregatePrimitiveState(ExecutionContext &context,
                                                        ExecutionAggregateStateScanBatch *&batch,
                                                        OperatorSourceInput &input, const PhysicalHashAggregate &op) {
	batch = nullptr;
	auto &sink_gstate = op.sink_state->Cast<HashAggregateGlobalSinkState>();
	auto &gstate = input.global_state.Cast<HashAggregateGlobalSourceState>();
	auto &lstate = input.local_state.Cast<HashAggregateLocalSourceState>();
	while (true) {
		if (!lstate.radix_idx.IsValid()) {
			lstate.radix_idx = gstate.state_index.load();
		}
		const auto radix_idx = lstate.radix_idx.GetIndex();
		if (radix_idx >= op.groupings.size()) {
			break;
		}

		auto &grouping = op.groupings[radix_idx];
		auto &radix_table = grouping.table_data;
		auto &grouping_gstate = sink_gstate.grouping_states[radix_idx];
		OperatorSourceInput source_input {*gstate.radix_states[radix_idx], *lstate.radix_states[radix_idx],
		                                  input.interrupt_state, SourceBatchIndexState::UNCHANGED,
		                                  input.stage_recorder};
		auto res =
		    radix_table.GetPrimitiveAggregateStateBatch(context, batch, *grouping_gstate.table_state, source_input);
		if (res == SourceResultType::BLOCKED) {
			return res;
		}
		if (batch && batch->Count() != 0) {
			return SourceResultType::HAVE_MORE_OUTPUT;
		}

		{
			ExecutionOperatorStageTimer timer(input.stage_recorder,
			                                  "source_contract.hash_aggregate_state_scan.advance_radix_table");
			annotated_lock_guard<annotated_mutex> guard(gstate.lock);
			lstate.radix_idx = lstate.radix_idx.GetIndex() + 1;
			if (lstate.radix_idx.GetIndex() > gstate.state_index) {
				gstate.state_index = lstate.radix_idx.GetIndex();
			}
			lstate.radix_idx = gstate.state_index.load();
		}
	}
	return SourceResultType::FINISHED;
}

bool PhysicalHashAggregate::SupportsExecutionSourceContract(const ExecutionRegionOpenRequest &open_request) const {
	return open_request.UsesSourceContract();
}

bool PhysicalHashAggregate::SupportsExecutionPrimitiveAggregateStateSourceContract(
    const ExecutionRegionOpenRequest &open_request) const {
	return open_request.UsesSourceContract();
}

SourceResultType PhysicalHashAggregate::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                        OperatorSourceInput &input) const {
	return ScanHashAggregateState(context, chunk, input, *this);
}

SourceResultType PhysicalHashAggregate::GetExecutionSourceContractDataInternal(ExecutionContext &context,
                                                                               DataChunk &chunk,
                                                                               OperatorSourceInput &input) const {
	return ScanHashAggregateState(context, chunk, input, *this);
}

SourceResultType PhysicalHashAggregate::GetExecutionPrimitiveAggregateStateSourceContractDataInternal(
    ExecutionContext &context, ExecutionAggregateStateScanBatch *&batch, OperatorSourceInput &input) const {
	return ScanHashAggregatePrimitiveState(context, batch, input, *this);
}

ProgressData PhysicalHashAggregate::GetProgress(ClientContext &context, GlobalSourceState &gstate_p) const {
	auto &sink_gstate = sink_state->Cast<HashAggregateGlobalSinkState>();
	auto &gstate = gstate_p.Cast<HashAggregateGlobalSourceState>();
	ProgressData progress;
	for (idx_t radix_idx = 0; radix_idx < groupings.size(); radix_idx++) {
		progress.Add(groupings[radix_idx].table_data.GetProgress(
		    context, *sink_gstate.grouping_states[radix_idx].table_state, *gstate.radix_states[radix_idx]));
	}
	return progress;
}

InsertionOrderPreservingMap<string> PhysicalHashAggregate::ParamsToString() const {
	InsertionOrderPreservingMap<string> result;
	auto &groups = grouped_aggregate_data.groups;
	auto &aggregates = grouped_aggregate_data.aggregates;
	string groups_info;
	for (idx_t i = 0; i < groups.size(); i++) {
		if (i > 0) {
			groups_info += "\n";
		}
		groups_info += groups[i]->GetName();
	}
	result["Groups"] = groups_info;

	string aggregate_info;
	for (idx_t i = 0; i < aggregates.size(); i++) {
		auto &aggregate = aggregates[i]->Cast<BoundAggregateExpression>();
		if (i > 0) {
			aggregate_info += "\n";
		}
		aggregate_info += aggregates[i]->GetName();
		if (aggregate.GetFilter()) {
			aggregate_info += " Filter: " + aggregate.GetFilter()->GetName();
		}
	}
	result["Aggregates"] = aggregate_info;
	SetEstimatedCardinality(result, estimated_cardinality);
	return result;
}

} // namespace duckdb
