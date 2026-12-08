#include "duckdb/execution/operator/aggregate/physical_perfecthash_aggregate.hpp"

#include "duckdb/execution/execution_operator_runtime.hpp"
#include "duckdb/execution/operator/aggregate/grouped_aggregate_data.hpp"
#include "duckdb/execution/perfect_aggregate_hashtable.hpp"
#include "duckdb/common/atomic.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/storage/buffer_manager.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/parallel/task_scheduler.hpp"

namespace duckdb {

PhysicalPerfectHashAggregate::PhysicalPerfectHashAggregate(PhysicalPlan &physical_plan, ClientContext &context,
                                                           vector<LogicalType> types_p,
                                                           vector<unique_ptr<Expression>> aggregates_p,
                                                           vector<unique_ptr<Expression>> groups_p,
                                                           const vector<unique_ptr<BaseStatistics>> &group_stats,
                                                           vector<idx_t> required_bits_p, idx_t estimated_cardinality)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::PERFECT_HASH_GROUP_BY, std::move(types_p),
                       estimated_cardinality),
      groups(std::move(groups_p)), aggregates(std::move(aggregates_p)), required_bits(std::move(required_bits_p)) {
	D_ASSERT(groups.size() == group_stats.size());
	idx_t total_bits = 0;
	for (auto bits : required_bits) {
		total_bits += bits;
	}
	total_groups = idx_t(1) << total_bits;
	group_minima.reserve(group_stats.size());
	for (auto &stats : group_stats) {
		D_ASSERT(stats);
		auto &nstats = *stats;
		D_ASSERT(NumericStats::HasMin(nstats));
		group_minima.push_back(NumericStats::Min(nstats));
	}
	for (auto &expr : groups) {
		group_types.push_back(expr->GetReturnType());
	}

	vector<BoundAggregateExpression *> bindings;
	for (auto &expr : aggregates) {
		D_ASSERT(expr->GetExpressionClass() == ExpressionClass::BOUND_AGGREGATE);
		D_ASSERT(expr->IsAggregate());
		auto &aggr = expr->Cast<BoundAggregateExpression>();
		bindings.push_back(&aggr);

		D_ASSERT(!aggr.IsDistinct());
		D_ASSERT(aggr.Function().HasStateCombineCallback());
		for (auto &child : aggr.GetChildren()) {
			payload_types.push_back(child->GetReturnType());
		}
	}
	// filter_columns must be pre-built: everything that lives in this class is read-only at execution time
	filter_columns = GroupedAggregateData::AddFilterColumns(aggregates, payload_types);
	aggregate_objects = AggregateObject::CreateAggregateObjects(bindings);
}

unique_ptr<PerfectAggregateHashTable> PhysicalPerfectHashAggregate::CreateHT(Allocator &allocator,
                                                                             ClientContext &context) const {
	return make_uniq<PerfectAggregateHashTable>(context, allocator, group_types, payload_types, aggregate_objects,
	                                            group_minima, required_bits);
}

//===--------------------------------------------------------------------===//
// Sink
//===--------------------------------------------------------------------===//
//! Threads combine their tables into the global one stripe by stripe, each starting at a different stripe, so threads
//! that finish together combine at the same time
class PerfectHashAggregateGlobalState : public GlobalSinkState {
public:
	//! The groups one stripe lock covers
	static constexpr idx_t STRIPE_GROUPS = 16384;

	PerfectHashAggregateGlobalState(const PhysicalPerfectHashAggregate &op, ClientContext &context)
	    : ht(op.CreateHT(BufferAllocator::Get(context), context)), total_groups(op.total_groups) {
		stripe_count = (total_groups + STRIPE_GROUPS - 1) / STRIPE_GROUPS;
		stripe_locks = make_uniq_array<mutex>(stripe_count);
		const auto threads = NumericCast<idx_t>(TaskScheduler::GetScheduler(context).NumberOfThreads());
		start_spread = MaxValue<idx_t>(stripe_count / MaxValue<idx_t>(threads, 1), 1);
	}

	//! Guards the global table's group count and arenas
	mutex lock;
	//! The global aggregate hash table
	unique_ptr<PerfectAggregateHashTable> ht;
	idx_t total_groups;
	idx_t stripe_count;
	unique_array<mutex> stripe_locks;
	//! The distance between the stripes consecutive combining threads start at
	idx_t start_spread;
	atomic<idx_t> combine_count {0};
};

class PerfectHashAggregateLocalState : public LocalSinkState {
public:
	PerfectHashAggregateLocalState(const PhysicalPerfectHashAggregate &op, ExecutionContext &context)
	    : op(op), ht(op.CreateHT(BufferAllocator::Get(context.client), context.client)) {
		group_chunk.InitializeEmpty(op.group_types);
		if (!op.payload_types.empty()) {
			aggregate_input_chunk.InitializeEmpty(op.payload_types);
		}
	}

	//! The local aggregate hash table
	const PhysicalPerfectHashAggregate &op;
	unique_ptr<PerfectAggregateHashTable> ht;
	DataChunk group_chunk;
	DataChunk aggregate_input_chunk;
};

class PerfectHashAggregateStateAddressState : public ExecutionGroupedAggregateStateAddressState {
public:
	PerfectHashAggregateStateAddressState(ExecutionContext &context_p, const PhysicalPerfectHashAggregate &op_p,
	                                      PerfectHashAggregateLocalState &local_state_p)
	    : context(context_p), op(op_p), local_state(local_state_p) {
	}

	void ResolveStateAddresses(DataChunk &input, Vector &addresses,
	                           optional_ptr<ExecutionOperatorStageRecorder> recorder = nullptr) override {
		(void)recorder;
		DataChunk &group_chunk = local_state.group_chunk;
		for (idx_t group_idx = 0; group_idx < op.groups.size(); group_idx++) {
			auto &group = op.groups[group_idx];
			if (group->GetExpressionClass() != ExpressionClass::BOUND_REF) {
				throw InternalException("execution region perfect hash aggregate group is not a bound reference");
			}
			auto &bound_ref_expr = group->Cast<BoundReferenceExpression>();
			if (bound_ref_expr.Index() >= input.ColumnCount()) {
				throw InternalException("execution region perfect hash aggregate group index out of range");
			}
			group_chunk.data[group_idx].Reference(input.data[bound_ref_expr.Index()]);
		}
		group_chunk.SetChildCardinality(input.size());
		group_chunk.Verify(context.client.db);

		auto layout = local_state.ht->GetStateLayout();
		local_state.ht->ResolveStateAddresses(group_chunk, addresses, layout.aggregate_state_offset);
	}

private:
	ExecutionContext &context;
	const PhysicalPerfectHashAggregate &op;
	PerfectHashAggregateLocalState &local_state;
};

static ExecutionPrimitiveAggregateUpdateBinding
BuildPerfectHashAggregatePrimitiveUpdateBinding(const PhysicalPerfectHashAggregate &op,
                                                const ExecutionRegionAggregateSinkInfo &sink_info) {
	ExecutionPrimitiveAggregateUpdateBinding result;
	auto &contract = sink_info.contract;
	if (!contract.grouped_state_layout_ready || contract.grouped_state_offsets.size() < sink_info.aggregates.size()) {
		result.blocker = "perfect-hash-aggregate-primitive-update-grouped-state-layout";
		return result;
	}
	result.lanes.reserve(sink_info.aggregates.size());
	for (auto &aggregate_info : sink_info.aggregates) {
		if (aggregate_info.aggregate_index >= op.aggregates.size() ||
		    aggregate_info.aggregate_index >= contract.grouped_state_offsets.size()) {
			result.blocker = "perfect-hash-aggregate-primitive-update-aggregate-index-out-of-range";
			return result;
		}
		auto &aggregate = op.aggregates[aggregate_info.aggregate_index]->Cast<BoundAggregateExpression>();
		ExecutionPrimitiveAggregateUpdateLane lane;
		if (!ExecutionBindPrimitiveAggregateUpdateLane(aggregate, aggregate_info, lane, result.blocker)) {
			result.blocker = "perfect-hash-aggregate-" + result.blocker;
			return result;
		}
		lane.state_offset = contract.grouped_state_offsets[aggregate_info.aggregate_index];
		result.lanes.push_back(lane);
	}
	// without aggregates the update marks the rows' groups
	result.ready = result.lanes.size() == sink_info.aggregates.size();
	result.blocker = result.ready ? string() : "perfect-hash-aggregate-primitive-update-lanes";
	return result;
}

static string ValidatePerfectHashAggregateExecutionSink(const ExecutionRegionAggregateSinkInfo &sink_info) {
	if (sink_info.Kind() != ExecutionRegionSinkKind::PERFECT_HASH_AGGREGATE_UPDATE) {
		return "perfect-hash-aggregate-runtime-kind-mismatch";
	}
	auto &contract = sink_info.contract;
	if (contract.native_state_update_contract.status != ExecutionRegionStateContractStatus::READY) {
		return contract.native_state_update_contract.blocker.empty()
		           ? "perfect-hash-aggregate-state-update-contract-not-ready"
		           : contract.native_state_update_contract.blocker;
	}
	auto blocker = ExecutionRegionAggregateNativeStateUpdateBlocker(contract, sink_info.aggregates, sink_info.groups);
	if (!blocker.empty()) {
		return blocker;
	}
	return string();
}

unique_ptr<GlobalSinkState> PhysicalPerfectHashAggregate::GetGlobalSinkState(ClientContext &context) const {
	return make_uniq<PerfectHashAggregateGlobalState>(*this, context);
}

unique_ptr<LocalSinkState> PhysicalPerfectHashAggregate::GetLocalSinkState(ExecutionContext &context) const {
	return make_uniq<PerfectHashAggregateLocalState>(*this, context);
}

SinkResultType PhysicalPerfectHashAggregate::Sink(ExecutionContext &context, DataChunk &chunk,
                                                  OperatorSinkInput &input) const {
	auto &lstate = input.local_state.Cast<PerfectHashAggregateLocalState>();
	DataChunk &group_chunk = lstate.group_chunk;
	DataChunk &aggregate_input_chunk = lstate.aggregate_input_chunk;

	for (idx_t group_idx = 0; group_idx < groups.size(); group_idx++) {
		auto &group = groups[group_idx];
		D_ASSERT(group->GetExpressionType() == ExpressionType::BOUND_REF);
		auto &bound_ref_expr = group->Cast<BoundReferenceExpression>();
		group_chunk.data[group_idx].Reference(chunk.data[bound_ref_expr.Index()]);
	}
	idx_t aggregate_input_idx = 0;
	for (auto &aggregate : aggregates) {
		auto &aggr = aggregate->Cast<BoundAggregateExpression>();
		for (auto &child_expr : aggr.GetChildren()) {
			D_ASSERT(child_expr->GetExpressionType() == ExpressionType::BOUND_REF);
			auto &bound_ref_expr = child_expr->Cast<BoundReferenceExpression>();
			aggregate_input_chunk.data[aggregate_input_idx++].Reference(chunk.data[bound_ref_expr.Index()]);
		}
	}
	for (auto &entry : filter_columns) {
		D_ASSERT(entry.first >= aggregate_input_idx && entry.second < chunk.data.size());
		aggregate_input_chunk.data[entry.first].Reference(chunk.data[entry.second]);
	}
	// the chunks are the local state's: every Sink states the rows it adds, so no earlier writer's count stays behind
	group_chunk.SetChildCardinality(chunk.size());
	aggregate_input_chunk.SetChildCardinality(chunk.size());

	group_chunk.Verify(context.client.db);
	aggregate_input_chunk.Verify(context.client.db);
	D_ASSERT(aggregate_input_chunk.ColumnCount() == 0 || group_chunk.size() == aggregate_input_chunk.size());

	lstate.ht->AddChunk(group_chunk, aggregate_input_chunk);
	return SinkResultType::NEED_MORE_INPUT;
}

bool PhysicalPerfectHashAggregate::BindExecutionSink(ExecutionContext &context, DataChunk &input,
                                                     OperatorSinkInput &sink_input,
                                                     const ExecutionRegionAggregateSinkInfo &sink_info,
                                                     ExecutionSinkBinding &binding) const {
	(void)input;
	binding = ExecutionSinkBinding();
	binding.kind = sink_info.Kind();
	auto blocker = ValidatePerfectHashAggregateExecutionSink(sink_info);
	if (!blocker.empty()) {
		binding.blocker = blocker;
		binding.aggregate_update.blocker = blocker;
		return false;
	}

	auto &local_state = sink_input.local_state.Cast<PerfectHashAggregateLocalState>();
	binding.ready = true;
	binding.aggregate_update.ready = true;
	binding.aggregate_update.state = ExecutionOperatorSinkAggregateUpdate(context, *this, sink_input);
	binding.aggregate_update.grouped_state.ready = true;
	binding.aggregate_update.grouped_state.state =
	    make_shared_ptr<PerfectHashAggregateStateAddressState>(context, *this, local_state);
	auto state_layout = local_state.ht->GetStateLayout();
	binding.aggregate_update.grouped_state.perfect_hash_layout.ready =
	    state_layout.data && state_layout.group_is_set && state_layout.group_states_marked;
	binding.aggregate_update.grouped_state.perfect_hash_layout.data = state_layout.data;
	binding.aggregate_update.grouped_state.perfect_hash_layout.group_is_set = state_layout.group_is_set;
	binding.aggregate_update.grouped_state.perfect_hash_layout.group_states_marked = state_layout.group_states_marked;
	binding.aggregate_update.grouped_state.perfect_hash_layout.deferred_group_marks = state_layout.deferred_group_marks;
	binding.aggregate_update.grouped_state.perfect_hash_layout.total_groups = state_layout.total_groups;
	binding.aggregate_update.grouped_state.perfect_hash_layout.tuple_size = state_layout.tuple_size;
	binding.aggregate_update.grouped_state.perfect_hash_layout.aggregate_state_offset =
	    state_layout.aggregate_state_offset;
	binding.aggregate_update.grouped_state.perfect_hash_layout.blocker =
	    binding.aggregate_update.grouped_state.perfect_hash_layout.ready ? "none" : "perfect-hash-state-layout-missing";
	binding.aggregate_update.grouped_state.blocker.clear();
	binding.aggregate_update.primitive = BuildPerfectHashAggregatePrimitiveUpdateBinding(*this, sink_info);
	binding.aggregate_update.blocker.clear();
	binding.blocker.clear();
	return true;
}

//===--------------------------------------------------------------------===//
// Combine
//===--------------------------------------------------------------------===//
SinkCombineResultType PhysicalPerfectHashAggregate::Combine(ExecutionContext &context,
                                                            OperatorSinkCombineInput &input) const {
	auto &lstate = input.local_state.Cast<PerfectHashAggregateLocalState>();
	auto &gstate = input.global_state.Cast<PerfectHashAggregateGlobalState>();
	auto &local_ht = *lstate.ht;
	auto &global_ht = *gstate.ht;
	local_ht.ResolveDeferredGroupMarks();

	const auto start = gstate.combine_count++ * gstate.start_spread;
	idx_t new_group_count = 0;
	for (idx_t i = 0; i < gstate.stripe_count; i++) {
		const auto stripe = (start + i) % gstate.stripe_count;
		const auto begin = stripe * PerfectHashAggregateGlobalState::STRIPE_GROUPS;
		const auto end = MinValue(begin + PerfectHashAggregateGlobalState::STRIPE_GROUPS, gstate.total_groups);
		lock_guard<mutex> stripe_guard(gstate.stripe_locks[stripe]);
		new_group_count += global_ht.CombineRange(local_ht, begin, end);
	}
	lock_guard<mutex> guard(gstate.lock);
	global_ht.FinishCombine(local_ht, new_group_count);
	return SinkCombineResultType::FINISHED;
}

//===--------------------------------------------------------------------===//
// Source
//===--------------------------------------------------------------------===//
//! Threads claim ranges of slots and scan them; every claim past the last slot ends the scan
class PerfectHashAggregateState : public GlobalSourceState {
public:
	//! The slots a thread claims at a time
	static constexpr idx_t SCAN_SLOTS = 65536;

	explicit PerfectHashAggregateState(idx_t capacity_p) : capacity(capacity_p) {
	}

	idx_t MaxThreads() override {
		return (capacity + SCAN_SLOTS - 1) / SCAN_SLOTS;
	}

	const idx_t capacity;
	//! The first slot no thread has claimed
	atomic<idx_t> next_slot {0};
};

class PerfectHashAggregateLocalSourceState : public LocalSourceState {
public:
	explicit PerfectHashAggregateLocalSourceState(ClientContext &context) : allocator(BufferAllocator::Get(context)) {
	}

	//! The claimed slots this thread has not scanned yet
	idx_t position = 0;
	idx_t end = 0;
	//! Takes what finalizing the aggregate states allocates
	ArenaAllocator allocator;
};

static SourceResultType ScanPerfectHashAggregateState(DataChunk &chunk, OperatorSourceInput &input,
                                                      const PhysicalPerfectHashAggregate &op) {
	auto &state = input.global_state.Cast<PerfectHashAggregateState>();
	auto &lstate = input.local_state.Cast<PerfectHashAggregateLocalSourceState>();
	auto &gstate = op.sink_state->Cast<PerfectHashAggregateGlobalState>();
	ExecutionOperatorStageTimer timer(input.stage_recorder, "source_contract.perfect_hash_aggregate_state_scan.scan");
	while (chunk.size() == 0) {
		if (lstate.position == lstate.end) {
			const auto begin = state.next_slot.fetch_add(PerfectHashAggregateState::SCAN_SLOTS);
			if (begin >= state.capacity) {
				return SourceResultType::FINISHED;
			}
			lstate.position = begin;
			lstate.end = MinValue(begin + PerfectHashAggregateState::SCAN_SLOTS, state.capacity);
		}
		gstate.ht->Scan(lstate.position, lstate.end, chunk, lstate.allocator);
	}
	return SourceResultType::HAVE_MORE_OUTPUT;
}

unique_ptr<GlobalSourceState> PhysicalPerfectHashAggregate::GetGlobalSourceState(ClientContext &context) const {
	return make_uniq<PerfectHashAggregateState>(total_groups);
}

unique_ptr<LocalSourceState> PhysicalPerfectHashAggregate::GetLocalSourceState(ExecutionContext &context,
                                                                               GlobalSourceState &gstate) const {
	return make_uniq<PerfectHashAggregateLocalSourceState>(context.client);
}

optional_idx PhysicalPerfectHashAggregate::FinalizedSourceCardinality() const {
	if (!sink_state) {
		return optional_idx::Invalid();
	}
	auto &gstate = sink_state->Cast<PerfectHashAggregateGlobalState>();
	return gstate.ht->OccupiedCount();
}

bool PhysicalPerfectHashAggregate::SupportsExecutionSourceContract(
    const ExecutionRegionOpenRequest &open_request) const {
	return open_request.UsesSourceContract();
}

ProgressData PhysicalPerfectHashAggregate::GetProgress(ClientContext &context, GlobalSourceState &gstate_p) const {
	auto &state = gstate_p.Cast<PerfectHashAggregateState>();
	return ProgressData {double(MinValue(state.next_slot.load(), state.capacity)), double(state.capacity), false};
}

SourceResultType PhysicalPerfectHashAggregate::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                               OperatorSourceInput &input) const {
	(void)context;
	return ScanPerfectHashAggregateState(chunk, input, *this);
}

SourceResultType
PhysicalPerfectHashAggregate::GetExecutionSourceContractDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                                     OperatorSourceInput &input) const {
	(void)context;
	return ScanPerfectHashAggregateState(chunk, input, *this);
}

InsertionOrderPreservingMap<string> PhysicalPerfectHashAggregate::ParamsToString() const {
	InsertionOrderPreservingMap<string> result;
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
		if (i > 0) {
			aggregate_info += "\n";
		}
		aggregate_info += aggregates[i]->GetName();
		auto &aggregate = aggregates[i]->Cast<BoundAggregateExpression>();
		if (aggregate.GetFilter()) {
			aggregate_info += " Filter: " + aggregate.GetFilter()->GetName();
		}
	}
	result["Aggregates"] = aggregate_info;
	SetEstimatedCardinality(result, estimated_cardinality);
	return result;
}

} // namespace duckdb
