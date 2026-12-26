#include "duckdb/execution/execution_region_kernel.hpp"

#include "duckdb/execution/execution_chunk_coalescer.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/types/data_chunk.hpp"

#include <chrono>

namespace duckdb {

ExecutionDeferredColumns::~ExecutionDeferredColumns() {
}

void ExecutionDeferredColumns::ReadAll(DataChunk &chunk) {
	Read(chunk, nullptr, chunk.size());
}

ExecutionRegionLocalState::~ExecutionRegionLocalState() {
}

ExecutionRegionCodeHandle::~ExecutionRegionCodeHandle() {
}

idx_t ExecutionRegionCodeHandle::CodeSize() const {
	return 0;
}

ExecutionRegionKernel::~ExecutionRegionKernel() {
}

idx_t ExecutionRegionKernel::CodeSize() const {
	return 0;
}

bool ExecutionRegionKernel::HasExecutableBody() const {
	return CodeSize() > 0;
}

unique_ptr<ExecutionRegionLocalState> ExecutionRegionKernel::CreateLocalState(Allocator &) const {
	return make_uniq<ExecutionRegionLocalState>();
}

void ExecutionRegionKernel::SetTraceInfo(idx_t trace_id_p, ExecutionRegionExecutionMode execution_mode_p,
                                         int64_t compile_time_us, idx_t code_size) {
	trace_id = trace_id_p;
	execution_mode = execution_mode_p;
	trace_compile_time_us = compile_time_us;
	trace_code_size = code_size;
	trace_lazy_code_size.store(0, std::memory_order_relaxed);
}

void ExecutionRegionKernel::AddTraceCodeSize(idx_t code_size) {
	trace_lazy_code_size.fetch_add(code_size, std::memory_order_relaxed);
}

void ExecutionRegionKernel::SetTraceSelectedSourceExecution(ExecutionRegionSourceExecutionKind source_execution) {
	selected_source_execution = source_execution;
}

void ExecutionRegionKernel::SetTraceScanFilterMode(ExecutionRegionScanFilterMode scan_filter_mode_p) {
	scan_filter_mode = scan_filter_mode_p;
}

void ExecutionRegionKernel::SetTracePipeline(const ExecutionRegionCandidate &candidate, const string &pipeline_shape) {
	has_trace_pipeline = true;
	trace_candidate_shape = candidate.shape;
	trace_pipeline_shape = pipeline_shape;
	trace_candidate_estimated_cardinality = candidate.estimated_cardinality;
}

idx_t ExecutionRegionKernel::TraceId() const {
	return trace_id;
}

ExecutionRegionExecutionMode ExecutionRegionKernel::ExecutionMode() const {
	return execution_mode;
}

ExecutionRegionSourceExecutionKind ExecutionRegionKernel::SelectedSourceExecution() const {
	return selected_source_execution;
}

bool ExecutionRegionKernel::UsesScanFilters() const {
	return scan_filter_mode != ExecutionRegionScanFilterMode::NONE;
}

int64_t ExecutionRegionKernel::TraceCompileTime() const {
	return trace_compile_time_us;
}

idx_t ExecutionRegionKernel::TraceCodeSize() const {
	return trace_code_size + trace_lazy_code_size.load(std::memory_order_relaxed);
}

bool ExecutionRegionKernel::HasTracePipeline() const {
	return has_trace_pipeline;
}

const string &ExecutionRegionKernel::TraceCandidateShape() const {
	return trace_candidate_shape;
}

const string &ExecutionRegionKernel::TracePipelineShape() const {
	return trace_pipeline_shape;
}

idx_t ExecutionRegionKernel::TraceCandidateEstimatedCardinality() const {
	return trace_candidate_estimated_cardinality;
}

bool ExecutionRegionKernel::TryExecuteFullPipeline(ExecutionRegionRuntime &, ExecutionRegionResult &) {
	throw InternalException("execution region kernel has no self-looping source recipe");
}

bool ExecutionRegionKernel::SupportsChunkStep() const {
	return false;
}

bool ExecutionRegionKernel::EntryReady(ExecutionRegionRuntime &, string &) {
	return true;
}

unique_ptr<ExecutionRegionChunkStep> ExecutionRegionKernel::CreateChunkStep(ExecutionRegionRuntime &) {
	throw InternalException("execution region kernel does not support chunk-step execution");
}

vector<shared_ptr<ExecutionRuntimeFilterIdentity>> ExecutionRegionKernel::RequiredSourceFilters() const {
	return {};
}

idx_t ExecutionRegionKernel::MinPassthroughRows() const {
	return ExecutionChunkCoalescer::MIN_PASSTHROUGH_ROWS;
}

ExecutionSourceReadChoice::~ExecutionSourceReadChoice() {
}

ExecutionRegionChunkStep::~ExecutionRegionChunkStep() {
}

optional_ptr<DataChunk> ExecutionRegionChunkStep::ContinuesNatively(DataChunk &input, ExecutionSourceChunkProof proof) {
	return nullptr;
}

optional_ptr<ExecutionSourceReadChoice> ExecutionRegionChunkStep::SourceReadChoice() {
	return nullptr;
}

int64_t ExecutionClockNanos() {
	return std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now().time_since_epoch())
	    .count();
}

} // namespace duckdb
