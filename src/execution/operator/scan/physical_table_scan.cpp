#include "duckdb/execution/operator/scan/physical_table_scan.hpp"
#include "duckdb/function/table_function_input.hpp"

#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/catalog/catalog_entry/duck_table_entry.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/optional_idx.hpp"
#include "duckdb/common/string_util.hpp"
#include "duckdb/common/vector/dictionary_vector.hpp"
#include "duckdb/execution/execution_operator_runtime.hpp"
#include "duckdb/execution/execution_chunk_coalescer.hpp"
#include "duckdb/function/table/table_scan.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/transaction/transaction.hpp"
#include "duckdb/transaction/duck_transaction.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/execution/physical_table_scan_enum.hpp"
#include "duckdb/main/settings/debug.hpp"
#include "duckdb/parallel/pipeline.hpp"
#include "duckdb/storage/storage_index.hpp"
#include "duckdb/storage/table/scan_state.hpp"
#include "duckdb/function/table_function_input.hpp"
#include "duckdb/parallel/async_result.hpp"

#include <utility>

namespace duckdb {

struct TableScanExecutionSourceConfig {
	bool use_source_contract = false;
	vector<idx_t> projection_ids;
	vector<LogicalType> source_contract_input_types;
	optional_ptr<TableFilterSet> filters;
	optional_ptr<TableFilterSet> residual_filters;
	TableFilterExecutionMode filter_execution_mode = TableFilterExecutionMode::FILTER_AND_PRUNE;
	optional_ptr<const TableFilterKernelProvider> filter_kernel_provider;
	vector<idx_t> filter_kernel_indices;
	optional_ptr<const TableFilterKernelProvider> string_tests;
	bool return_source_contract_input = false;
	//! The source contract input columns the scan leaves to the region in the vectors it reads whole
	vector<idx_t> deferred_columns;
	//! The scan columns the pipeline reads; filters on the others need not return values
	vector<idx_t> read_columns;
	//! The fewest rows of a vector the region takes as it is; smaller vectors are copied into one chunk
	idx_t min_passthrough_rows = 0;
	vector<shared_ptr<ExecutionRuntimeFilterIdentity>> required_filters;
};

struct TableScanExecutionSourceContractGlobalState {
	DataTable *storage = nullptr;
	DuckTransaction *transaction = nullptr;
	//! The distribution shared with the vectorized table scan when the function
	//! state exposes one: consumed row groups are then a single fact for the
	//! threads the contract drives and those it does not (a deferred compiled
	//! entry). The owned state serves storage-scan sources without an exposed
	//! distribution.
	ParallelTableScanState *shared_parallel_state = nullptr;
	ParallelTableScanState parallel_state;

	ParallelTableScanState &Distribution() {
		return shared_parallel_state ? *shared_parallel_state : parallel_state;
	}
	vector<LogicalType> scanned_types;
	vector<idx_t> projection_ids;
	idx_t total_row_groups_to_scan = 0;
	bool return_source_contract_input = false;
	bool can_remove_filter_columns = false;
	//! The filters and columns every scan state of the contract scans with
	TableScanInput scan_input;
	//! The same columns with every table filter, as DuckDB's own scan applies them (TableScanState::ReadsNatively)
	TableScanInput native_scan_input;
};

static TableScanExecutionSourceConfig
BuildTableScanExecutionSourceConfig(const PhysicalTableScan &op, optional_ptr<TableFilterSet> filters,
                                    const ExecutionRegionOpenRequest &open_request) {
	auto capability = GetExecutionSourceContractCapability(op);
	TableScanExecutionSourceConfig result;
	result.projection_ids = op.projection_ids;
	result.filters = filters;
	result.use_source_contract = open_request.UsesSourceContract() && capability.IsReady();
	result.min_passthrough_rows = open_request.min_passthrough_rows;
	result.read_columns = open_request.read_source_columns;
	result.required_filters = open_request.required_source_filters;
	if (result.use_source_contract) {
		result.string_tests = open_request.table_filter_kernel_provider;
	}
	if (result.use_source_contract && open_request.UsesSourceContractInputLayout()) {
		result.source_contract_input_types = open_request.source_contract_input_types;
		result.return_source_contract_input = true;
		result.projection_ids.clear();
	}
	if (result.use_source_contract && !open_request.UsesScanFilters()) {
		result.filters = nullptr;
	}
	if (open_request.UsesStaticPruningOnly()) {
		result.filter_execution_mode = TableFilterExecutionMode::PRUNE_ONLY;
	} else if (open_request.UsesColumnFiltersOnly()) {
		result.filter_execution_mode = TableFilterExecutionMode::COLUMN_FILTERS_AND_PRUNE;
	}
	if (open_request.FiltersAfterScan() && result.return_source_contract_input) {
		result.deferred_columns = open_request.deferrable_source_columns;
	}
	if (!result.use_source_contract || !result.filters || !open_request.table_filter_kernel_provider ||
	    !op.table_filters) {
		return result;
	}

	map<ProjectionIndex, idx_t> static_filter_indices;
	idx_t static_filter_index = 0;
	for (auto &entry : op.table_filters->ColumnFilters()) {
		static_filter_indices.emplace(entry.GetIndex(), static_filter_index++);
	}
	bool has_kernel = false;
	result.filter_kernel_indices.reserve(result.filters->ColumnFilterCount());
	for (auto &entry : result.filters->ColumnFilters()) {
		idx_t kernel_filter_index = DConstants::INVALID_INDEX;
		auto static_index = static_filter_indices.find(entry.GetIndex());
		if (static_index != static_filter_indices.end()) {
			auto static_filter = op.table_filters->TryGetFilterByColumnIndex(entry.GetIndex());
			if (static_filter && static_filter->filter_type == TableFilterType::EXPRESSION_FILTER &&
			    entry.Filter().filter_type == TableFilterType::EXPRESSION_FILTER &&
			    static_filter->Cast<ExpressionFilter>().Equals(entry.Filter().Cast<ExpressionFilter>()) &&
			    open_request.table_filter_kernel_provider->HasTableFilterKernel(static_index->second)) {
				kernel_filter_index = static_index->second;
				has_kernel = true;
			}
		}
		result.filter_kernel_indices.push_back(kernel_filter_index);
	}
	if (has_kernel) {
		result.filter_kernel_provider = open_request.table_filter_kernel_provider;
	} else {
		result.filter_kernel_indices.clear();
	}
	return result;
}

static LogicalType GetExecutionSourceContractTableScanColumnType(const PhysicalTableScan &scan,
                                                                 const ColumnIndex &column_index) {
	if (column_index.IsRowIdColumn() || column_index.IsRowNumberColumn()) {
		return LogicalType::ROW_TYPE;
	}
	if (column_index.HasType()) {
		return column_index.GetScanType();
	}
	auto column_id = column_index.GetPrimaryIndex();
	if (IsVirtualColumn(column_id)) {
		auto entry = scan.virtual_columns.find(column_id);
		if (entry == scan.virtual_columns.end()) {
			throw InternalException(
			    "Virtual column not found while initializing execution region table scan source contract");
		}
		return entry->second.type;
	}
	if (column_id >= scan.returned_types.size()) {
		throw InternalException(
		    "Column index %llu is outside returned type count %llu while initializing execution table "
		    "scan source contract",
		    static_cast<unsigned long long>(column_id), static_cast<unsigned long long>(scan.returned_types.size()));
	}
	return scan.returned_types[column_id];
}

static void InitializeExecutionSourceContractTableScanGlobalState(
    ClientContext &context, const PhysicalTableScan &op, TableScanExecutionSourceConfig &execution_source_config,
    TableScanExecutionSourceContractGlobalState &contract_state, optional_ptr<TableFilterSet> table_filters,
    optional_ptr<GlobalTableFunctionState> function_global_state) {
	if (!execution_source_config.use_source_contract || !GetExecutionSourceContractCapability(op).uses_storage_scan) {
		return;
	}
	contract_state.shared_parallel_state =
	    function_global_state ? function_global_state->GetStorageParallelScanState() : nullptr;
	auto &bind_data = op.bind_data->Cast<TableScanBindData>();
	auto &duck_table = bind_data.table.Cast<DuckTableEntry>();
	auto &storage = duck_table.GetStorage();
	contract_state.storage = &storage;
	contract_state.transaction = &DuckTransaction::Get(context, duck_table.catalog);
	contract_state.total_row_groups_to_scan = storage.GetRowGroupCountWithLocalStorage(context);

	const auto can_scan_projected_layout = !execution_source_config.return_source_contract_input &&
	                                       !execution_source_config.filters &&
	                                       !execution_source_config.projection_ids.empty() &&
	                                       execution_source_config.projection_ids.size() != op.column_ids.size();
	vector<StorageIndex> storage_ids;
	vector<optional_ptr<const ColumnStringTests>> string_tests;
	auto append_column = [&](idx_t scan_column) {
		auto &column_index = op.column_ids[scan_column];
		if (execution_source_config.string_tests) {
			string_tests.push_back(execution_source_config.string_tests->GetColumnStringTests(scan_column));
		}
		storage_ids.push_back(bind_data.table.GetStorageIndex(column_index));
		contract_state.scanned_types.push_back(GetExecutionSourceContractTableScanColumnType(op, column_index));
	};
	if (can_scan_projected_layout) {
		for (auto projection_id : execution_source_config.projection_ids) {
			if (projection_id >= op.column_ids.size()) {
				throw InternalException("execution region table scan projection id is outside scan layout");
			}
			append_column(projection_id);
		}
	} else {
		for (idx_t scan_column = 0; scan_column < op.column_ids.size(); scan_column++) {
			append_column(scan_column);
		}
	}
	// a scan that leaves out the filter columns has no filter to apply
	contract_state.native_scan_input = TableScanInput(storage_ids, can_scan_projected_layout ? nullptr : table_filters);
	auto &scan_input = contract_state.scan_input;
	scan_input = TableScanInput(std::move(storage_ids), execution_source_config.filters);
	scan_input.filter_execution_mode = execution_source_config.filter_execution_mode;
	scan_input.residual_filters = execution_source_config.residual_filters;
	scan_input.required_filters = execution_source_config.required_filters;
	scan_input.string_tests = std::move(string_tests);
	if (execution_source_config.filter_kernel_provider) {
		scan_input.kernel_provider = execution_source_config.filter_kernel_provider;
		scan_input.kernel_filter_indices = execution_source_config.filter_kernel_indices;
	}
	contract_state.return_source_contract_input = execution_source_config.return_source_contract_input;
	if (contract_state.return_source_contract_input &&
	    execution_source_config.source_contract_input_types != contract_state.scanned_types) {
		throw InternalException("execution region table scan source contract input layout does not match scan layout");
	}
	if (!can_scan_projected_layout) {
		contract_state.projection_ids = execution_source_config.projection_ids;
	}
	contract_state.can_remove_filter_columns = !contract_state.return_source_contract_input &&
	                                           !can_scan_projected_layout && !contract_state.projection_ids.empty() &&
	                                           contract_state.projection_ids.size() != op.column_ids.size();

	if (contract_state.shared_parallel_state) {
		// The vectorized table scan configured and initialized the shared
		// distribution; initializing it again would hand out every row group twice.
		return;
	}
	if (bind_data.order_options) {
		auto transaction = TransactionData(*contract_state.transaction);
		contract_state.parallel_state.scan_state.reorderer =
		    make_uniq<RowGroupReorderer>(*bind_data.order_options, transaction);
		contract_state.parallel_state.local_state.reorderer =
		    make_uniq<RowGroupReorderer>(*bind_data.order_options, transaction);
	}
	if (bind_data.partitions_to_scan) {
		contract_state.parallel_state.scan_state.partitions_to_scan = bind_data.partitions_to_scan.get();
	}
	for (idx_t column_idx = 0; column_idx < op.column_ids.size(); column_idx++) {
		if (op.column_ids[column_idx].GetPrimaryIndex() == COLUMN_IDENTIFIER_ROW_NUMBER) {
			contract_state.parallel_state.scan_state.row_number_base = 0;
			break;
		}
	}
	storage.InitializeParallelScan(context, contract_state.parallel_state, op.column_ids);
}

PhysicalTableScan::PhysicalTableScan(PhysicalPlan &physical_plan, vector<LogicalType> types,
                                     BoundTableFunction function_p, cow_ptr<FunctionData> bind_data_p,
                                     vector<LogicalType> returned_types_p, vector<ColumnIndex> column_ids_p,
                                     vector<idx_t> projection_ids_p, vector<string> names_p,
                                     unique_ptr<TableFilterSet> table_filters_p, idx_t estimated_cardinality,
                                     ExtraOperatorInfo extra_info, vector<Value> parameters_p,
                                     virtual_column_map_t virtual_columns_p)
    : PhysicalOperator(physical_plan, PhysicalOperatorType::TABLE_SCAN, std::move(types), estimated_cardinality),

      function(std::move(function_p)), bind_data(std::move(bind_data_p)), returned_types(std::move(returned_types_p)),
      column_ids(std::move(column_ids_p)), projection_ids(std::move(projection_ids_p)), names(std::move(names_p)),
      table_filters(std::move(table_filters_p)), extra_info(std::move(extra_info)), parameters(std::move(parameters_p)),
      virtual_columns(std::move(virtual_columns_p)) {
}

class TableScanGlobalSourceState : public GlobalSourceState {
public:
	TableScanGlobalSourceState(ClientContext &context, const PhysicalTableScan &op) {
		physical_table_scan_execution_strategy = Settings::Get<DebugPhysicalTableScanExecutionStrategySetting>(context);

		if (op.dynamic_filters && op.dynamic_filters->HasFilters()) {
			table_filters = op.dynamic_filters->GetFinalTableFilters(op, op.table_filters.get());
		}

		if (op.function.init_global) {
			auto filters = table_filters ? optional_ptr<TableFilterSet>(*table_filters) : GetTableFilters(op);
			TableFunctionInitInput input(op.bind_data.get(), op.column_ids, op.projection_ids, filters,
			                             op.extra_info.sample_options, &op);

			global_state = op.function.init_global(context, input);
			if (global_state) {
				max_threads = global_state->MaxThreads();
			}
		} else {
			max_threads = 1;
		}
		if (op.function.in_out_function) {
			// this is an in-out function, we need to setup the input chunk
			vector<LogicalType> input_types;
			for (auto &param : op.parameters) {
				input_types.push_back(param.type());
			}
			input_chunk.Initialize(BufferAllocator::Get(context), input_types);
			for (idx_t c = 0; c < op.parameters.size(); c++) {
				input_chunk.data[c].Reference(op.parameters[c], count_t(1));
			}
		}
	}

	idx_t max_threads = 0;
	PhysicalTableScanExecutionStrategy physical_table_scan_execution_strategy;
	//! Combined dynamic table filters - before global_state, which references them during teardown
	unique_ptr<TableFilterSet> table_filters;
	//! Scan-owned residual subset when generated code owns static filters - before global_state for the same reason
	unique_ptr<TableFilterSet> execution_source_residual_filters;
	unique_ptr<GlobalTableFunctionState> global_state;
	bool in_out_final = false;
	DataChunk input_chunk;
	TableScanExecutionSourceConfig execution_source_config;
	TableScanExecutionSourceContractGlobalState execution_source_contract;

	optional_ptr<TableFilterSet> GetTableFilters(const PhysicalTableScan &op) const {
		return table_filters ? table_filters.get() : op.table_filters.get();
	}
	idx_t MaxThreads() override {
		return max_threads;
	}
};

//! The columns of the vector a region source returned that the scan left to the region
class TableScanDeferredColumns final : public ExecutionDeferredColumns {
public:
	TableScanDeferredColumns(TableScanState &scan_state_p, DuckTransaction &transaction_p)
	    : scan_state(scan_state_p), transaction(transaction_p) {
	}

	void Read(DataChunk &chunk, optional_ptr<const SelectionVector> selection, idx_t count) override {
		scan_state.ReadDeferredColumns(transaction, chunk, selection, count);
	}

	void StopDeferring() override {
		scan_state.options.deferred_columns.clear();
	}

private:
	TableScanState &scan_state;
	DuckTransaction &transaction;
};

class TableScanLocalSourceState : public LocalSourceState {
public:
	TableScanLocalSourceState(ExecutionContext &context, TableScanGlobalSourceState &gstate,
	                          const PhysicalTableScan &op) {
		if (op.function.init_local) {
			auto filters = gstate.GetTableFilters(op);
			TableFunctionInitInput input(op.bind_data.get(), op.column_ids, op.projection_ids, filters,
			                             op.extra_info.sample_options, &op);
			if (context.pipeline && context.pipeline->GetSource().get() == &op && context.pipeline->GetSink()) {
				input.execution_order = context.pipeline->GetExecutionOrder();
				input.max_threads = context.pipeline->GetMaxThreads();
			}
			local_state = op.function.init_local(context, input, gstate.global_state.get());
		}
		if (gstate.execution_source_contract.storage) {
			InitializeExecutionSourceContract(context, gstate, op);
		}
	}

	unique_ptr<LocalTableFunctionState> local_state;
	TableScanState execution_source_contract_scan_state;
	DataChunk execution_source_contract_all_columns;
	//! The storage vector a region source scanned last; it waits here when it does not fit the chunk being filled
	DataChunk execution_source_contract_vector;
	bool execution_source_contract_vector_pending = false;
	bool execution_source_contract_vector_read_natively = false;
	//! Whether the zone maps of the vector's row group prove each table filter for every row
	bool execution_source_contract_vector_filters_hold = false;
	uint64_t execution_source_contract_vector_skipped_filters = 0;
	//! The batch index of the rows in the chunk a region source returns. The scan state moves past an assignment's
	//! end before the chunk is returned, so the index is taken when each vector is scanned
	idx_t execution_source_contract_batch_index = 0;
	idx_t execution_source_contract_row_groups_scanned = 0;
	//! Whether the source contract drives this scan. A scan opened for the contract may still be driven by the
	//! vectorized GetData (an executor whose compiled entry deferred), whose positions live in local_state
	bool execution_source_contract_cursor = false;
	unique_ptr<TableScanDeferredColumns> execution_source_contract_deferred_columns;

	//! Tells the filters which of their columns nobody reads behind them
	static void MarkFilteredColumns(const TableScanGlobalSourceState &gstate, ScanFilterInfo &filters) {
		auto &contract = gstate.execution_source_contract;
		if (contract.return_source_contract_input) {
			return;
		}
		filters.MarkUnreadColumns(gstate.execution_source_config.read_columns);
		if (contract.can_remove_filter_columns) {
			// the scan references only the projected columns of each vector it reads
			filters.MarkDroppedColumns(contract.projection_ids);
		}
	}

private:
	void InitializeExecutionSourceContract(ExecutionContext &context, TableScanGlobalSourceState &gstate,
	                                       const PhysicalTableScan &op) {
		auto input = gstate.execution_source_contract.scan_input;
		execution_source_contract_scan_state.Initialize(std::move(input), context.client, op.extra_info.sample_options);
		// The first row group is claimed lazily by the contract fetch loop, mirroring
		// the vectorized scan: construction-time claims strand row groups when the
		// distribution is shared across consumers.
		if (gstate.execution_source_contract.can_remove_filter_columns) {
			execution_source_contract_all_columns.Initialize(context.client,
			                                                 gstate.execution_source_contract.scanned_types);
		}
		MarkFilteredColumns(gstate, execution_source_contract_scan_state.filters);
		execution_source_contract_scan_state.options.force_fetch_row =
		    Settings::Get<DebugForceFetchRowSetting>(context.client);
		// A region source copies the vectors it batches: their filtered columns are copied by the scan already
		execution_source_contract_scan_state.options.compact_filtered_vectors_below =
		    gstate.execution_source_config.min_passthrough_rows;
		auto &deferred_columns = gstate.execution_source_config.deferred_columns;
		if (!deferred_columns.empty()) {
			auto &deferred = execution_source_contract_scan_state.options.deferred_columns;
			deferred.assign(gstate.execution_source_contract.scanned_types.size(), false);
			for (auto column : deferred_columns) {
				if (column >= deferred.size()) {
					throw InternalException("Execution region table scan deferred column is out of range");
				}
				deferred[column] = true;
			}
			execution_source_contract_deferred_columns = make_uniq<TableScanDeferredColumns>(
			    execution_source_contract_scan_state, *gstate.execution_source_contract.transaction);
		}
	}
};

unique_ptr<LocalSourceState> PhysicalTableScan::GetLocalSourceState(ExecutionContext &context,
                                                                    GlobalSourceState &gstate) const {
	return make_uniq<TableScanLocalSourceState>(context, gstate.Cast<TableScanGlobalSourceState>(), *this);
}

unique_ptr<GlobalSourceState> PhysicalTableScan::GetGlobalSourceState(ClientContext &context) const {
	return make_uniq<TableScanGlobalSourceState>(context, *this);
}

void PhysicalTableScan::ConfigureExecutionSourceState(ClientContext &context, GlobalSourceState &gstate,
                                                      const ExecutionRegionOpenRequest &open_request) const {
	auto &state = gstate.Cast<TableScanGlobalSourceState>();
	if (state.execution_source_contract.storage) {
		throw InternalException("Table scan execution contract configured more than once");
	}
	if (open_request.UsesDynamicFiltersWithStaticPruning()) {
		state.execution_source_residual_filters =
		    dynamic_filters ? dynamic_filters->GetFinalTableFilters(*this, nullptr) : nullptr;
		if (!state.execution_source_residual_filters || !state.execution_source_residual_filters->HasFilters()) {
			throw InternalException(
			    "mixed execution-region scan filtering requires a non-empty dynamic residual filter set");
		}
	}
	state.execution_source_config =
	    BuildTableScanExecutionSourceConfig(*this, state.GetTableFilters(*this), open_request);
	state.execution_source_config.residual_filters = state.execution_source_residual_filters.get();
	InitializeExecutionSourceContractTableScanGlobalState(context, *this, state.execution_source_config,
	                                                      state.execution_source_contract, state.GetTableFilters(*this),
	                                                      state.global_state.get());
}

bool PhysicalTableScan::SupportsExecutionSourceContract(const ExecutionRegionOpenRequest &open_request) const {
	return open_request.UsesSourceContract() && GetExecutionSourceContractCapability(*this).IsReady();
}

static idx_t GetExecutionSourceContractTableScanBatchIndex(const TableScanState &scan_state) {
	if (scan_state.table_state.GetRowGroup()) {
		return scan_state.table_state.batch_index;
	}
	if (scan_state.local_state.GetRowGroup()) {
		return scan_state.table_state.batch_index + scan_state.local_state.batch_index;
	}
	return 0;
}

SourceResultType PhysicalTableScan::GetExecutionSourceContractDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                                           OperatorSourceInput &input) const {
	if (!GetExecutionSourceContractCapability(*this).uses_storage_scan) {
		ExecutionOperatorStageTimer timer(input.stage_recorder, "source_contract.table_function.data");
		return GetDataInternal(context, chunk, input);
	}
	auto &g_state = input.global_state.Cast<TableScanGlobalSourceState>();
	auto &l_state = input.local_state.Cast<TableScanLocalSourceState>();
	if (!g_state.execution_source_contract.storage) {
		throw InternalException("execution region table scan source contract was not initialized");
	}
	auto &contract_state = g_state.execution_source_contract;
	auto &scan_state = l_state.execution_source_contract_scan_state;
	l_state.execution_source_contract_cursor = true;
	auto scan_vector = [&](DataChunk &target) {
		const auto scanned_before = scan_state.RowsScanned();
		if (contract_state.return_source_contract_input) {
			ExecutionOperatorStageTimer timer(input.stage_recorder,
			                                  "source_contract.table_scan.storage_scan_source_input");
			contract_state.storage->Scan(*contract_state.transaction, target, scan_state);
		} else if (contract_state.can_remove_filter_columns) {
			l_state.execution_source_contract_all_columns.Reset();
			{
				ExecutionOperatorStageTimer timer(input.stage_recorder,
				                                  "source_contract.table_scan.storage_scan_all_columns");
				contract_state.storage->Scan(*contract_state.transaction, l_state.execution_source_contract_all_columns,
				                             scan_state);
			}
			{
				ExecutionOperatorStageTimer timer(input.stage_recorder,
				                                  "source_contract.table_scan.reference_projection");
				target.ReferenceColumns(l_state.execution_source_contract_all_columns, contract_state.projection_ids);
			}
		} else {
			ExecutionOperatorStageTimer timer(input.stage_recorder,
			                                  "source_contract.table_scan.storage_scan_projected");
			contract_state.storage->Scan(*contract_state.transaction, target, scan_state);
		}
		input.scanned_rows += scan_state.RowsScanned() - scanned_before;
	};
	auto &vector = l_state.execution_source_contract_vector;
	if (vector.ColumnCount() == 0) {
		vector.Initialize(context.client, chunk.GetTypes());
	}

	// the chunk's rows hold the table filters when every vector it takes holds them
	input.read_chosen = true;
	input.table_filters_hold = true;
	input.skipped_required_filters = 0;
	auto take_vector = [&]() {
		input.read_natively = l_state.execution_source_contract_vector_read_natively;
		input.table_filters_hold =
		    input.table_filters_hold && (input.read_natively || l_state.execution_source_contract_vector_filters_hold);
		input.skipped_required_filters |= l_state.execution_source_contract_vector_skipped_filters;
		l_state.execution_source_contract_vector_pending = false;
	};
	do {
		// The step chooses how to read the chunk where the scan stands; one vector scanned before under the other
		// choice makes a chunk of its own
		bool read_natively = false;
		if (l_state.execution_source_contract_vector_pending) {
			read_natively = input.read_choice &&
			                input.read_choice->BeginRead(l_state.execution_source_contract_vector_filters_hold);
		} else if (scan_state.HasRowGroup()) {
			read_natively =
			    input.read_choice && input.read_choice->BeginRead(scan_state.GetFilterInfo().AllFiltersAlwaysTrue());
			if (read_natively && !scan_state.SupportsNativeReads()) {
				l_state.MarkFilteredColumns(
				    g_state, scan_state.InitializeNativeReads(contract_state.native_scan_input, context.client));
			}
			scan_state.SetReadsNatively(read_natively);
		}
		// A selective filter leaves a few rows of each storage vector: they are copied into one chunk until the next
		// vector would not fit, so the region runs per full batch rather than per vector. The chunk never spans two
		// assignments, whose partition data differ, and a vector that keeps most rows or that copying would cost or
		// flatten passes through uncopied
		while (true) {
			if (!l_state.execution_source_contract_vector_pending) {
				vector.Reset();
				scan_vector(vector);
				if (vector.size() == 0) {
					break;
				}
				l_state.execution_source_contract_vector_pending = true;
				l_state.execution_source_contract_vector_read_natively = read_natively;
				l_state.execution_source_contract_vector_filters_hold =
				    scan_state.GetFilterInfo().AllFiltersAlwaysTrue();
				l_state.execution_source_contract_vector_skipped_filters =
				    scan_state.GetFilterInfo().SkippedRequiredFilters();
				l_state.execution_source_contract_batch_index =
				    GetExecutionSourceContractTableScanBatchIndex(scan_state);
			}
			if (chunk.size() + vector.size() > STANDARD_VECTOR_SIZE) {
				return SourceResultType::HAVE_MORE_OUTPUT;
			}
			if (vector.size() >= g_state.execution_source_config.min_passthrough_rows ||
			    !ExecutionChunkCoalescer::CanAppend(vector)) {
				if (chunk.size() > 0) {
					return SourceResultType::HAVE_MORE_OUTPUT;
				}
				chunk.Reference(vector);
				take_vector();
				if (scan_state.HasDeferredColumns()) {
					input.deferred_columns = l_state.execution_source_contract_deferred_columns.get();
				}
				return SourceResultType::HAVE_MORE_OUTPUT;
			}
			{
				ExecutionOperatorStageTimer timer(input.stage_recorder, "source_contract.table_scan.batch_append");
				// the batch copies every column
				if (scan_state.HasDeferredColumns()) {
					scan_state.ReadDeferredColumns(*contract_state.transaction, vector, nullptr, vector.size());
				}
				ExecutionChunkCoalescer::Append(chunk, vector);
			}
			take_vector();
			if (input.read_natively != read_natively) {
				return SourceResultType::HAVE_MORE_OUTPUT;
			}
		}
		if (chunk.size() > 0) {
			return SourceResultType::HAVE_MORE_OUTPUT;
		}

		if (input.read_choice) {
			// the wait for the next claim is no part of reading
			input.read_choice->EndRead(input.scanned_rows);
			input.scanned_rows = 0;
		}
		optional_idx claimed_rows;
		{
			ExecutionOperatorStageTimer timer(input.stage_recorder, "source_contract.table_scan.next_parallel_scan");
			claimed_rows =
			    contract_state.storage->NextParallelScan(context.client, contract_state.Distribution(), scan_state);
		}
		if (!claimed_rows.IsValid()) {
			return SourceResultType::FINISHED;
		}
		l_state.execution_source_contract_row_groups_scanned++;
		{
			ExecutionOperatorStageTimer timer(input.stage_recorder, "source_contract.table_scan.interrupt_check");
			context.client.InterruptCheck();
		}
	} while (true);
}

static void ValidateAsyncStrategyResult(const PhysicalTableScanExecutionStrategy &strategy,
                                        const AsyncResultsExecutionMode &execution_mode_pre,
                                        const AsyncResultsExecutionMode &execution_mode_post,
                                        const AsyncResultType &result_pre, const AsyncResultType &result_post,
                                        const idx_t output_chunk_size) {
	auto execution_mode_pre_computed = AsyncResult::ConvertToAsyncResultExecutionMode(strategy);
	if (execution_mode_pre_computed != execution_mode_pre) {
		throw InternalException("ValidateAsyncStrategyResult: invalid conversion PhysicalTableScanExecutionStrategy to "
		                        "AsyncResultsExecutionMode, from '%s', to '%s'",
		                        EnumUtil::ToChars(strategy), EnumUtil::ToChars(execution_mode_pre));
	}

	if (execution_mode_pre != execution_mode_post) {
		throw InternalException("ValidateAsyncStrategyResult: results_execution_mode changed within table API's "
		                        "`function` call, before '%s', after '%s'",
		                        EnumUtil::ToChars(execution_mode_pre), EnumUtil::ToChars(execution_mode_post));
	}
	if (result_pre != AsyncResultType::IMPLICIT) {
		throw InternalException("ValidateAsyncStrategyResult: async_result is supposed to be IMPLICIT, was '%s', "
		                        "before table API's `function` call",
		                        EnumUtil::ToChars(result_pre));
	}
	switch (strategy) {
	case PhysicalTableScanExecutionStrategy::TASK_EXECUTOR_BUT_FORCE_SYNC_CHECKS:
		// This is a funny one, expected to throw on non-trivial workflows in this function
	case PhysicalTableScanExecutionStrategy::SYNCHRONOUS:
		switch (result_post) {
		case AsyncResultType::INVALID:
			throw InternalException("ValidateAsyncStrategyResult: found INVALID");
		case AsyncResultType::BLOCKED:
			throw InternalException("ValidateAsyncStrategyResult: found BLOCKED");
		case AsyncResultType::FINISHED:
			if (output_chunk_size > 0) {
				throw InternalException("ValidateAsyncStrategyResult: found FINISHED with non-empty chunk");
			}
			break;
		case AsyncResultType::HAVE_MORE_OUTPUT:
			if (output_chunk_size == 0) {
				throw InternalException("ValidateAsyncStrategyResult: found HAVE_MORE_OUTPUT with empty chunk");
			}
			break;
		case AsyncResultType::IMPLICIT:
			break;
		}
		break;
	default:
		if (result_post == AsyncResultType::BLOCKED) {
			if (output_chunk_size > 0) {
				throw InternalException("ValidateAsyncStrategyResult: found BLOCKED with non-empty chunk");
			}
		}
		break;
	}
}

SourceResultType PhysicalTableScan::GetDataInternal(ExecutionContext &context, DataChunk &chunk,
                                                    OperatorSourceInput &input) const {
	D_ASSERT(!column_ids.empty());
	auto &g_state = input.global_state.Cast<TableScanGlobalSourceState>();
	auto &l_state = input.local_state.Cast<TableScanLocalSourceState>();

	TableFunctionInput data(bind_data.get(), l_state.local_state.get(), g_state.global_state.get());
	if (input.interrupt_state.CanCallback()) {
		data.interrupt_state = &input.interrupt_state;
	}

	if (function.function) {
		data.async_result = AsyncResultType::IMPLICIT;

		const auto initial_async_result = data.async_result.GetResultType();
		const auto execution_strategy = g_state.physical_table_scan_execution_strategy;
		const auto input_execution_mode = AsyncResult::ConvertToAsyncResultExecutionMode(execution_strategy);
		data.results_execution_mode = input_execution_mode;

		// Actually call the function
		function.function(context.client, data, chunk);

		const auto output_async_result = data.async_result.GetResultType();

		// Compare and check whether state before and after function.function call is compatible, will throw in case of
		// inconsistencies
		ValidateAsyncStrategyResult(execution_strategy, input_execution_mode, data.results_execution_mode,
		                            initial_async_result, output_async_result, chunk.size());

		// Handle results
		if (output_async_result == AsyncResultType::BLOCKED) {
			if (!data.async_result.HasTasks()) {
				// the function parked
				return SourceResultType::BLOCKED;
			}
			return data.async_result.ScheduleOrExecute(context, input, g_state);
		}
		return AsyncResult::GetSourceResultType(output_async_result, chunk.size());
	}

	if (g_state.in_out_final) {
		function.in_out_function_final(context, data, chunk);
	}
	switch (function.in_out_function(context, data, g_state.input_chunk, chunk)) {
	case OperatorResultType::BLOCKED: {
		annotated_lock_guard<annotated_mutex> guard(g_state.lock);
		return g_state.BlockSource(input.interrupt_state);
	}
	default:
		// FIXME: Handling for other cases (such as NEED_MORE_INPUT) breaks current functionality and extensions that
		// might be relying on current behaviour. Needs a rework that is not in scope
		break;
	}

	if (chunk.size() == 0 && function.in_out_function_final) {
		function.in_out_function_final(context, data, chunk);
		g_state.in_out_final = true;
	}
	return chunk.size() == 0 ? SourceResultType::FINISHED : SourceResultType::HAVE_MORE_OUTPUT;
}

ProgressData PhysicalTableScan::GetProgress(ClientContext &context, GlobalSourceState &gstate_p) const {
	auto &gstate = gstate_p.Cast<TableScanGlobalSourceState>();
	ProgressData res;
	if (function.table_scan_progress) {
		double table_progress = function.table_scan_progress(context, bind_data.get(), gstate.global_state.get());
		if (table_progress < 0.0) {
			res.SetInvalid();
		} else {
			res.done = table_progress;
			res.total = 100.0;
			// Assume cardinality is always 1e3
			res.Normalize(1e3);
		}
	} else {
		// if table_scan_progress is not implemented we don't support this function yet in the progress bar
		res.SetInvalid();
	}
	return res;
}

bool PhysicalTableScan::SupportsPartitioning(const OperatorPartitionInfo &partition_info) const {
	if (!function.get_partition_data) {
		return false;
	}
	// FIXME: actually check if partition info is supported
	return true;
}

OperatorPartitionData PhysicalTableScan::GetPartitionData(ExecutionContext &context, DataChunk &chunk,
                                                          GlobalSourceState &gstate_p, LocalSourceState &lstate,
                                                          const OperatorPartitionInfo &partition_info) const {
	D_ASSERT(SupportsPartitioning(partition_info));
	D_ASSERT(function.get_partition_data);
	auto &gstate = gstate_p.Cast<TableScanGlobalSourceState>();
	auto &state = lstate.Cast<TableScanLocalSourceState>();
	if (state.execution_source_contract_cursor) {
		return OperatorPartitionData(state.execution_source_contract_batch_index);
	}
	if (!state.local_state) {
		throw InternalException("PhysicalTableScan::GetPartitionData called without local table function state");
	}
	TableFunctionGetPartitionInput input(bind_data.get(), state.local_state.get(), gstate.global_state.get(),
	                                     partition_info);
	return function.get_partition_data(context.client, input);
}

string PhysicalTableScan::GetName() const {
	auto &extra_info = function.GetExtraInfo();
	return StringUtil::Upper(function.GetName().GetIdentifierName() + (extra_info.empty() ? "" : " " + extra_info));
}

void AddProjectionNames(const ColumnIndex &index, const string &name, const LogicalType &type, string &result) {
	if (!index.HasChildren()) {
		// base case - no children projected out
		if (!result.empty()) {
			result += "\n";
		}
		result += name;
		return;
	}

	if (type.id() == LogicalTypeId::STRUCT) {
		auto &child_types = StructType::GetChildTypes(type);
		for (auto &child_index : index.GetChildIndexes()) {
			if (child_index.HasPrimaryIndex()) {
				auto &ele = child_types[child_index.GetPrimaryIndex()];
				AddProjectionNames(child_index, name + "." + ele.first, ele.second, result);
			} else {
				auto field_type = child_index.HasType() ? child_index.GetType() : LogicalType::VARIANT();
				AddProjectionNames(child_index, name + "." + child_index.GetFieldName(), field_type, result);
			}
		}
	} else if (type.id() == LogicalTypeId::VARIANT) {
		for (auto &child_index : index.GetChildIndexes()) {
			D_ASSERT(!child_index.HasPrimaryIndex());
			auto field_type = child_index.HasType() ? child_index.GetType() : LogicalType::VARIANT();
			AddProjectionNames(child_index, name + "." + child_index.GetFieldName(), field_type, result);
		}
	} else {
		throw InternalException("Unexpected type (%s) in AddProjectionNames", type.ToString());
	}
}

string PhysicalTableScan::GetFilterInfo(const TableFilterSet &filter_set) const {
	string filters_info;
	bool first_item = true;
	for (auto &f : filter_set.ColumnFilters()) {
		auto filter_idx = f.GetIndex();
		auto &filter = f.Filter().Cast<ExpressionFilter>();
		if (filter_idx < column_ids.size()) {
			if (!first_item) {
				filters_info += "\n";
			}
			first_item = false;

			auto &column_id = column_ids[filter_idx];
			const auto col_id = column_id.GetPrimaryIndex();
			if (IsVirtualColumn(col_id)) {
				auto entry = virtual_columns.find(col_id);
				if (entry == virtual_columns.end()) {
					throw InternalException("Virtual column not found");
				}
				filters_info += filter.ToString(entry->second.name.GetIdentifierName());
			} else {
				auto column_name = column_id.GetName(names[col_id]);
				filters_info += filter.ToString(column_name);
			}
		}
	}
	for (const auto &entry : filter_set.GetMultiColumnFilters()) {
		const auto &filter = entry->Cast<ExpressionFilter>();
		if (ExpressionFilter::IsPruningOnlyExpression(*filter.expr)) {
			continue;
		}
		vector<string> input_names;
		for (auto column : filter.GetColumnIndexes()) {
			const auto &id = column_ids[column];
			if (!id.HasPrimaryIndex()) {
				input_names.push_back(id.GetFieldName());
			} else if (id.IsVirtualColumn()) {
				auto column = virtual_columns.find(id.GetPrimaryIndex());
				if (column == virtual_columns.end()) {
					throw InternalException("Virtual column not found");
				}
				input_names.push_back(column->second.name.GetIdentifierName());
			} else {
				input_names.push_back(id.GetName(names[id.GetPrimaryIndex()]));
			}
		}
		if (!first_item) {
			filters_info += "\n";
		}
		first_item = false;
		filters_info += filter.ToString(array_ptr<const string>(input_names.data(), input_names.size()));
	}
	return filters_info;
}

InsertionOrderPreservingMap<string> PhysicalTableScan::ParamsToString() const {
	InsertionOrderPreservingMap<string> result;
	if (function.to_string) {
		TableFunctionToStringInput input(function, bind_data.get());
		auto to_string_result = function.to_string(input);
		for (const auto &it : to_string_result) {
			result[it.first] = it.second;
		}
	} else {
		result["Function"] = StringUtil::Upper(function.GetName().GetIdentifierName());
	}
	if (function.projection_pushdown) {
		string projections;
		idx_t projected_column_count = function.filter_prune ? projection_ids.size() : column_ids.size();
		for (idx_t i = 0; i < projected_column_count; i++) {
			auto base_index = function.filter_prune ? projection_ids[i] : i;
			auto &column_index = column_ids[base_index];
			auto column_id = column_index.GetPrimaryIndex();
			if (column_id >= names.size()) {
				continue;
			}
			AddProjectionNames(column_index, names[column_id], returned_types[column_id], projections);
		}
		result["Projections"] = projections;
	}
	if (function.filter_pushdown && table_filters) {
		result["Filters"] = GetFilterInfo(*table_filters);
	}

	if (function.filter_pushdown && dynamic_filters && dynamic_filters->HasFilters()) {
		result["Dynamic Filters"] = GetFilterInfo(*dynamic_filters->GetFinalTableFilters(*this, nullptr));
	}

	if (extra_info.sample_options) {
		result["Sample Method"] = "System: " + extra_info.sample_options->sample_size.ToString() +
		                          (extra_info.sample_options->is_percentage ? "%" : " rows");
	}
	if (!extra_info.file_filters.empty()) {
		result["File Filters"] = extra_info.file_filters;
		if (extra_info.filtered_files.IsValid() && extra_info.total_files.IsValid()) {
			result["Scanning Files"] = StringUtil::Format("%llu/%llu", extra_info.filtered_files.GetIndex(),
			                                              extra_info.total_files.GetIndex());
		}
	}

	SetEstimatedCardinality(result, estimated_cardinality);
	return result;
}

bool PhysicalTableScan::Equals(const PhysicalOperator &other_p) const {
	if (type != other_p.type) {
		return false;
	}
	auto &other = other_p.Cast<PhysicalTableScan>();
	if (function != other.function) {
		return false;
	}
	if (column_ids != other.column_ids) {
		return false;
	}
	if (!FunctionData::Equals(bind_data.get(), other.bind_data.get())) {
		return false;
	}
	return true;
}

bool PhysicalTableScan::ParallelSource() const {
	if (!function.function) {
		// table in-out functions cannot be executed in parallel as part of a PhysicalTableScan
		// since they have only a single input row
		return false;
	}
	return true;
}

TableFunctionParallelism PhysicalTableScan::SourceParallelism() const {
	return function.parallelism;
}

void PhysicalTableScan::GetMetrics(ClientContext &context, GlobalSourceState &gstate_p, LocalSourceState &lstate,
                                   OperatorMetrics &operator_metrics) const {
	if (!function.get_metrics) {
		return;
	}
	auto &gstate = gstate_p.Cast<TableScanGlobalSourceState>();
	auto &state = lstate.Cast<TableScanLocalSourceState>();
	if (state.execution_source_contract_cursor) {
		auto &scan_state = state.execution_source_contract_scan_state;
		operator_metrics.rows_scanned = scan_state.table_state.rows_scanned + scan_state.local_state.rows_scanned;
		operator_metrics.row_groups_scanned = state.execution_source_contract_row_groups_scanned;
		operator_metrics.total_row_groups_to_scan = gstate.execution_source_contract.total_row_groups_to_scan;
		return;
	}
	TableFunctionGetMetricsInput input(context, bind_data.get(), state.local_state.get(), gstate.global_state.get(),
	                                   operator_metrics);
	function.get_metrics(input);
}

} // namespace duckdb
