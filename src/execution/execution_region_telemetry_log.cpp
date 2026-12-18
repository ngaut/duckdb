#include "duckdb/execution/execution_region_telemetry.hpp"

#include "duckdb/common/operator/add.hpp"
#include "duckdb/execution/execution_region_runtime.hpp"
#include "duckdb/main/client_context.hpp"

namespace duckdb {

thread_local ExecutionRegionSuppressionGuard *ExecutionRegionSuppressionGuard::active = nullptr;

ExecutionRegionSuppressionGuard::ExecutionRegionSuppressionGuard(ClientContext &context_p)
    : context(context_p), previous(active) {
	active = this;
}

ExecutionRegionSuppressionGuard::~ExecutionRegionSuppressionGuard() {
	D_ASSERT(active == this);
	active = previous;
}

bool ExecutionRegionSuppressionGuard::IsActive(const ClientContext &context) {
	for (auto guard = active; guard; guard = guard->previous) {
		if (&guard->context == &context) {
			return true;
		}
	}
	return false;
}

static hash_t ExecutionRegionTelemetryHashString(const string &value) {
	return Hash(value.c_str(), value.size());
}

template <class T>
static hash_t ExecutionRegionTelemetryHashEnum(T value) {
	return Hash(static_cast<uint8_t>(value));
}

static hash_t ExecutionRegionTelemetryCombine(hash_t result, hash_t value) {
	return CombineHash(result, value);
}

static string ExecutionRegionRunnerCostInputScope(const PhysicalRunnerCostProfile &cost) {
	if (!cost.present) {
		return string();
	}
	return PhysicalRunnerCostInputScopeToString(cost.input_scope);
}

static idx_t ExecutionRegionRingIndex(idx_t start, idx_t capacity, idx_t offset) {
	D_ASSERT(capacity > 0);
	return (start + offset) % capacity;
}

//! The fields a counter aggregates its events by
struct ExecutionRegionCounterKey {
	const string &backend_name;
	idx_t kernel_id;
	ExecutionRegionEventStatus status_kind;
	ExecutionRegionExecutionMode execution_mode_kind;
	ExecutionRunnerKind selected_runner;
	const string &blocker;
	string input_scope;
	const string &admission_class;
	const string &selection_reason;
	const string &hash_join_probe_layout;

	static ExecutionRegionCounterKey Of(const ExecutionRegionEvent &event) {
		return {event.backend_name,
		        event.kernel_id,
		        event.status_kind,
		        event.execution_mode_kind,
		        event.selected_runner,
		        event.blocker,
		        ExecutionRegionRunnerCostInputScope(event.runner_cost),
		        event.runner_cost.admission_class,
		        event.runner_cost.selection_reason,
		        event.jit_runtime.hash_join_probe_layout};
	}
	static ExecutionRegionCounterKey Of(const ExecutionRegionCounter &counter) {
		return {counter.backend_name,
		        counter.kernel_id,
		        counter.status_kind,
		        counter.execution_mode_kind,
		        counter.selected_runner_kind,
		        counter.blocker,
		        counter.runner_cost.input_scope,
		        counter.runner_cost.admission_class,
		        counter.runner_cost.selection_reason,
		        counter.jit_runtime.hash_join_probe_layout};
	}

	hash_t Hash() const {
		auto result = ExecutionRegionTelemetryHashString(backend_name);
		result = ExecutionRegionTelemetryCombine(result, duckdb::Hash(kernel_id));
		result = ExecutionRegionTelemetryCombine(result, ExecutionRegionTelemetryHashEnum(status_kind));
		result = ExecutionRegionTelemetryCombine(result, ExecutionRegionTelemetryHashEnum(execution_mode_kind));
		result = ExecutionRegionTelemetryCombine(result, ExecutionRegionTelemetryHashEnum(selected_runner));
		result = ExecutionRegionTelemetryCombine(result, ExecutionRegionTelemetryHashString(blocker));
		result = ExecutionRegionTelemetryCombine(result, ExecutionRegionTelemetryHashString(input_scope));
		result = ExecutionRegionTelemetryCombine(result, ExecutionRegionTelemetryHashString(admission_class));
		result = ExecutionRegionTelemetryCombine(result, ExecutionRegionTelemetryHashString(selection_reason));
		return ExecutionRegionTelemetryCombine(result, ExecutionRegionTelemetryHashString(hash_join_probe_layout));
	}
	bool operator==(const ExecutionRegionCounterKey &other) const {
		return backend_name == other.backend_name && kernel_id == other.kernel_id && status_kind == other.status_kind &&
		       execution_mode_kind == other.execution_mode_kind && selected_runner == other.selected_runner &&
		       blocker == other.blocker && input_scope == other.input_scope &&
		       admission_class == other.admission_class && selection_reason == other.selection_reason &&
		       hash_join_probe_layout == other.hash_join_probe_layout;
	}
};

static void AccumulateExecutionRegionRuleName(string &target, const string &source) {
	if (source.empty()) {
		return;
	}
	if (target.empty()) {
		target = source;
		return;
	}
	if (target != source) {
		target = "multiple";
	}
}

//! Cost fields saturate at the int64 limits, so their totals do too
template <class SOURCE>
static void AccumulateExecutionRegionRunnerCostFields(ExecutionRegionRunnerCostTotals &target, const SOURCE &source) {
	const auto accumulate_field = [](const char *, const int64_t &source_value, int64_t &target_value) {
		int64_t sum;
		target_value = TryAddOperator::Operation(target_value, source_value, sum)
		                   ? sum
		                   : (source_value > 0 ? NumericLimits<int64_t>::Maximum() : NumericLimits<int64_t>::Minimum());
	};
	ForEachPhysicalRunnerCostShapeField(source, target, accumulate_field);
	ForEachPhysicalRunnerCostWorkField(source, target, accumulate_field);
	target.present = true;
	target.source_contract_output_cardinality_unknown =
	    target.source_contract_output_cardinality_unknown || source.source_contract_output_cardinality_unknown;
	target.full_pipeline = target.full_pipeline || source.full_pipeline;
	AccumulateExecutionRegionRuleName(target.admission_class, source.admission_class);
	AccumulateExecutionRegionRuleName(target.selection_reason, source.selection_reason);
	target.required_runtime_proofs |= source.required_runtime_proofs;
}

static void AccumulateExecutionRegionRunnerCostTotals(ExecutionRegionRunnerCostTotals &target,
                                                      const PhysicalRunnerCostProfile &source) {
	if (!source.present) {
		return;
	}
	AccumulateExecutionRegionRunnerCostFields(target, source);
	AccumulateExecutionRegionRuleName(target.input_scope, ExecutionRegionRunnerCostInputScope(source));
	target.selected_accelerated_runner_count += source.SelectedAcceleratedRunner() ? 1 : 0;
	target.selected_compiled_vectorized_runner_count += source.SelectedCompiledVectorizedRunner() ? 1 : 0;
	target.selected_gpu_runner_count += source.SelectedGpuRunner() ? 1 : 0;
}

static void AccumulateExecutionRegionRunnerCostTotals(ExecutionRegionRunnerCostTotals &target,
                                                      const ExecutionRegionRunnerCostTotals &source) {
	if (!source.present) {
		return;
	}
	AccumulateExecutionRegionRunnerCostFields(target, source);
	AccumulateExecutionRegionRuleName(target.input_scope, source.input_scope);
	target.selected_accelerated_runner_count += source.selected_accelerated_runner_count;
	target.selected_compiled_vectorized_runner_count += source.selected_compiled_vectorized_runner_count;
	target.selected_gpu_runner_count += source.selected_gpu_runner_count;
}

static void AccumulateExecutionRegionStageTimings(ExecutionRegionStageTimings &target,
                                                  const ExecutionRegionStageTimings &source) {
	target.pipeline_cbo_time_us += source.pipeline_cbo_time_us;
	target.graph_build_time_us += source.graph_build_time_us;
	target.candidate_cbo_time_us += source.candidate_cbo_time_us;
	target.ir_lowering_time_us += source.ir_lowering_time_us;
	target.backend_analysis_time_us += source.backend_analysis_time_us;
	target.codegen_time_us += source.codegen_time_us;
	target.executable_build_time_us += source.executable_build_time_us;
	target.machine_codegen_time_us += source.machine_codegen_time_us;
	target.kernel_build_time_us += source.kernel_build_time_us;
}

static void AccumulateExecutionRegionCounter(ExecutionRegionCounter &counter, const ExecutionRegionEvent &event) {
	counter.count++;
	AccumulateExecutionRegionRunnerCostTotals(counter.runner_cost, event.runner_cost);
	counter.decision_time_us += event.decision_time_us;
	counter.compile_time_us += event.compile_time_us;
	counter.code_size += event.code_size;
	counter.input_rows += event.input_rows;
	counter.output_rows += event.output_rows;
	counter.invocation_count += event.invocation_count;
	counter.runtime_time_us += event.runtime_time_us;
	counter.source_contract_output_rows += event.source_contract_output_rows;
	counter.source_contract_invocation_count += event.source_contract_invocation_count;
	counter.source_contract_runtime_time_us += event.source_contract_runtime_time_us;
	MergeExecutionRegionStageRuntime(counter.source_stage_runtime, event.source_stage_runtime);
	counter.generated_body_runtime_time_us += event.generated_body_runtime_time_us;
	MergeExecutionRegionStageRuntime(counter.generated_stage_runtime, event.generated_stage_runtime);
	AccumulateExecutionRegionStageTimings(counter.stage_timings, event.stage_timings);
	MergeExecutionRegionRecordedCounters(counter.jit_runtime.runtime_path_counts,
	                                     event.jit_runtime.runtime_path_counts);
	MergeExecutionRegionRecordedCounters(counter.jit_runtime.runtime_proof_counts,
	                                     event.jit_runtime.runtime_proof_counts);
	MergeExecutionRegionRecordedCounters(counter.jit_runtime.runtime_delegation_counts,
	                                     event.jit_runtime.runtime_delegation_counts);
	AddExecutionRegionLazyCodegenMetrics(counter.jit_runtime.lazy_codegen, event.jit_runtime.lazy_codegen);
}

//! The totals of a counter whose rows another counter's rows join
static void AccumulateExecutionRegionCounter(ExecutionRegionCounter &counter, const ExecutionRegionCounter &source) {
	counter.count += source.count;
	AccumulateExecutionRegionRunnerCostTotals(counter.runner_cost, source.runner_cost);
	counter.decision_time_us += source.decision_time_us;
	counter.compile_time_us += source.compile_time_us;
	counter.code_size += source.code_size;
	counter.input_rows += source.input_rows;
	counter.output_rows += source.output_rows;
	counter.invocation_count += source.invocation_count;
	counter.runtime_time_us += source.runtime_time_us;
	counter.source_contract_output_rows += source.source_contract_output_rows;
	counter.source_contract_invocation_count += source.source_contract_invocation_count;
	counter.source_contract_runtime_time_us += source.source_contract_runtime_time_us;
	MergeExecutionRegionStageRuntime(counter.source_stage_runtime, source.source_stage_runtime);
	counter.generated_body_runtime_time_us += source.generated_body_runtime_time_us;
	MergeExecutionRegionStageRuntime(counter.generated_stage_runtime, source.generated_stage_runtime);
	AccumulateExecutionRegionStageTimings(counter.stage_timings, source.stage_timings);
	MergeExecutionRegionRecordedCounters(counter.jit_runtime.runtime_path_counts,
	                                     source.jit_runtime.runtime_path_counts);
	MergeExecutionRegionRecordedCounters(counter.jit_runtime.runtime_proof_counts,
	                                     source.jit_runtime.runtime_proof_counts);
	MergeExecutionRegionRecordedCounters(counter.jit_runtime.runtime_delegation_counts,
	                                     source.jit_runtime.runtime_delegation_counts);
	AddExecutionRegionLazyCodegenMetrics(counter.jit_runtime.lazy_codegen, source.jit_runtime.lazy_codegen);
}

optional_ptr<ExecutionRegionCounter> ExecutionRegionEventLog::FindCounter(const ExecutionRegionCounterKey &key,
                                                                          hash_t hash) {
	auto index_entry = counter_index.find(hash);
	if (index_entry == counter_index.end()) {
		return nullptr;
	}
	for (auto index : index_entry->second) {
		if (ExecutionRegionCounterKey::Of(counters[index]) == key) {
			return counters[index];
		}
	}
	return nullptr;
}

void ExecutionRegionEventLog::RetireOldestKernelCounters() {
	unordered_set<idx_t> retiring;
	while (retained_kernels.size() > RETAINED_KERNEL_COUNTERS) {
		retiring.insert(retained_kernels.front());
		retained_kernel_set.erase(retained_kernels.front());
		retained_kernels.pop_front();
	}
	auto previous = std::move(counters);
	counters.clear();
	counter_index.clear();
	for (auto &counter : previous) {
		if (retiring.count(counter.kernel_id)) {
			counter.kernel_id = 0;
		}
		auto key = ExecutionRegionCounterKey::Of(counter);
		auto hash = key.Hash();
		auto existing = FindCounter(key, hash);
		if (existing) {
			AccumulateExecutionRegionCounter(*existing, counter);
			continue;
		}
		counter_index[hash].push_back(counters.size());
		counters.push_back(std::move(counter));
	}
}

void ExecutionRegionEventLog::RecordCounter(const ExecutionRegionEvent &event) {
	if (event.kernel_id != 0 && retained_kernel_set.insert(event.kernel_id).second) {
		retained_kernels.push_back(event.kernel_id);
		if (retained_kernels.size() >= 2 * RETAINED_KERNEL_COUNTERS) {
			RetireOldestKernelCounters();
		}
	}
	auto key = ExecutionRegionCounterKey::Of(event);
	auto hash = key.Hash();
	if (auto counter = FindCounter(key, hash)) {
		AccumulateExecutionRegionCounter(*counter, event);
		return;
	}
	ExecutionRegionCounter counter;
	counter.backend_name = event.backend_name;
	counter.kernel_id = event.kernel_id;
	counter.status_kind = event.status_kind;
	counter.execution_mode_kind = event.execution_mode_kind;
	counter.selected_runner_kind = event.selected_runner;
	counter.blocker = event.blocker;
	counter.jit_runtime.hash_join_probe_layout = event.jit_runtime.hash_join_probe_layout;
	AccumulateExecutionRegionCounter(counter, event);
	counter_index[hash].push_back(counters.size());
	counters.push_back(std::move(counter));
}

void ExecutionRegionEventLog::ResizeEventRing(idx_t event_log_size) {
	if (event_log_size == 0) {
		events.clear();
		event_ring_capacity = 0;
		event_ring_start = 0;
		event_ring_count = 0;
		return;
	}
	if (event_ring_capacity == event_log_size && event_ring_count <= event_log_size) {
		return;
	}
	auto retained_count = MinValue(event_ring_count, event_log_size);
	vector<ExecutionRegionEvent> retained;
	retained.reserve(event_log_size);
	auto retained_start = event_ring_count - retained_count;
	for (idx_t retained_idx = 0; retained_idx < retained_count; retained_idx++) {
		auto source_idx =
		    ExecutionRegionRingIndex(event_ring_start, event_ring_capacity, retained_start + retained_idx);
		retained.push_back(std::move(events[source_idx]));
	}
	events = std::move(retained);
	event_ring_capacity = event_log_size;
	event_ring_start = 0;
	event_ring_count = retained_count;
}

void ExecutionRegionEventLog::PushEvent(idx_t event_log_size, ExecutionRegionEvent event) {
	ResizeEventRing(event_log_size);
	if (event_log_size == 0) {
		return;
	}
	if (event_ring_count < event_ring_capacity) {
		D_ASSERT(event_ring_start == 0);
		D_ASSERT(events.size() == event_ring_count);
		events.push_back(std::move(event));
		event_ring_count++;
		return;
	}
	events[event_ring_start] = std::move(event);
	event_ring_start = ExecutionRegionRingIndex(event_ring_start, event_ring_capacity, 1);
}

vector<ExecutionRegionEvent> ExecutionRegionEventLog::CopyEventsInOrder() const {
	vector<ExecutionRegionEvent> result;
	result.reserve(event_ring_count);
	if (events.empty()) {
		return result;
	}
	for (idx_t event_idx = 0; event_idx < event_ring_count; event_idx++) {
		result.push_back(events[ExecutionRegionRingIndex(event_ring_start, event_ring_capacity, event_idx)]);
	}
	return result;
}

idx_t ExecutionRegionEventLog::Record(idx_t event_log_size, ExecutionRegionEvent event) {
	lock_guard<mutex> guard(lock);
	event.event_id = next_event_id++;
	if (event.kernel_id == 0 && event.status_kind == ExecutionRegionEventStatus::COMPILED) {
		event.kernel_id = event.event_id;
	}
	auto event_id = event.event_id;
	RecordCounter(event);
	if (event_log_size == 0) {
		return event_id;
	}
	PushEvent(event_log_size, std::move(event));
	return event_id;
}

vector<ExecutionRegionEvent> ExecutionRegionEventLog::GetEvents() const {
	return SnapshotEventsInOrder();
}

vector<ExecutionRegionEvent> ExecutionRegionEventLog::SnapshotEventsInOrder() const {
	lock_guard<mutex> guard(lock);
	return CopyEventsInOrder();
}

vector<ExecutionRegionCounter> ExecutionRegionEventLog::GetCounters() const {
	return SnapshotCounters();
}

vector<ExecutionRegionCounter> ExecutionRegionEventLog::SnapshotCounters() const {
	lock_guard<mutex> guard(lock);
	return counters;
}

void ExecutionRegionEventLog::ClearEvents() {
	lock_guard<mutex> guard(lock);
	events.clear();
	event_ring_capacity = 0;
	event_ring_start = 0;
	event_ring_count = 0;
}

void ExecutionRegionEventLog::ClearCounters() {
	lock_guard<mutex> guard(lock);
	counters.clear();
	counter_index.clear();
	retained_kernels.clear();
	retained_kernel_set.clear();
}

void ExecutionRegionEventLog::ApplyRetentionLimit(idx_t event_log_size) {
	lock_guard<mutex> guard(lock);
	ResizeEventRing(event_log_size);
}

} // namespace duckdb
