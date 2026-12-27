#include "duckdb/storage/table/scan_state.hpp"

#include "duckdb/execution/adaptive_filter.hpp"
#include "duckdb/execution/scan_filter_executor.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/optimizer/expression_heuristics.hpp"
#include "duckdb/parallel/async_result.hpp"
#include "duckdb/logging/logger.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/filter/expression_filter.hpp"
#include "duckdb/planner/expression/expression_barrier.hpp"
#include "duckdb/planner/filter/table_filter_functions.hpp"
#include "duckdb/storage/table/column_data.hpp"
#include "duckdb/storage/table/column_segment.hpp"
#include "duckdb/storage/table/row_group.hpp"
#include "duckdb/storage/table/row_group_collection.hpp"
#include "duckdb/storage/table/row_group_segment_tree.hpp"
#include "duckdb/common/numeric_utils.hpp"
#include "duckdb/planner/filter/table_filter_functions.hpp"
#include "duckdb/planner/table_filter_state.hpp"
#include "duckdb/common/array.hpp"
#include "duckdb/storage/block_allocator.hpp"
#include "duckdb/storage/buffer/block_handle.hpp"

#include <algorithm>

namespace duckdb {

TableScanState::TableScanState() : table_state(*this), local_state(*this) {
}

TableScanState::~TableScanState() {
}

void TableScanState::Initialize(vector<StorageIndex> column_ids_p, optional_ptr<ClientContext> context,
                                optional_ptr<TableFilterSet> table_filters, optional_ptr<SampleOptions> table_sampling,
                                idx_t estimated_table_row_count) {
	Initialize(TableScanInput(std::move(column_ids_p), table_filters), context, table_sampling,
	           estimated_table_row_count);
}

void CollectionScanState::SetDeferredVector(RowGroup &group, idx_t vector_count, idx_t count,
                                            optional_ptr<const SelectionVector> rows) {
	deferred.row_group = group;
	deferred.vector_index = vector_index;
	deferred.vector_count = vector_count;
	deferred.count = count;
	deferred.selects_rows = rows;
	if (!rows) {
		return;
	}
	// the filters' selection lives in buffers the next vector's filters reuse
	if (!deferred.rows.IsSet()) {
		deferred.rows.Initialize(STANDARD_VECTOR_SIZE);
	}
	for (idx_t row = 0; row < count; row++) {
		deferred.rows.set_index(row, rows->get_index(row));
	}
}

bool TableScanState::HasDeferredColumns() const {
	return table_state.deferred.row_group || local_state.deferred.row_group;
}

const vector<idx_t> &TableScanState::DeferredColumns() const {
	return local_state.deferred.row_group ? local_state.deferred.columns : table_state.deferred.columns;
}

void TableScanState::GatherDeferredColumns(TransactionData transaction, DataChunk &target, const SelectionVector &sel,
                                           idx_t count) {
	for (auto state : {&table_state, &local_state}) {
		if (state->deferred.row_group) {
			state->deferred.row_group->GatherDeferredColumns(*state, transaction, target, sel, count);
		}
	}
}

void TableScanState::ReadDeferredColumns(TransactionData transaction, DataChunk &chunk,
                                         optional_ptr<const SelectionVector> sel, idx_t count) {
	for (auto state : {&table_state, &local_state}) {
		if (state->deferred.row_group) {
			state->deferred.row_group->ReadDeferredColumns(*state, transaction, chunk, sel, count);
		}
	}
}

void TableScanState::Initialize(TableScanInput input, optional_ptr<ClientContext> context,
                                optional_ptr<SampleOptions> table_sampling, idx_t estimated_table_row_count) {
	filters.Initialize(context, input);
	column_ids = std::move(input.column_ids);
	if (table_sampling) {
		sampling_info.do_system_sample = table_sampling->method == SampleMethod::SYSTEM_SAMPLE;
		if (table_sampling->is_percentage) {
			// Percentage-based system sampling
			sampling_info.is_percentage = true;
			sampling_info.sample_rate = table_sampling->sample_size.GetValue<double>() / 100.0;
		} else {
			// Row-count based system sampling: convert target row count to approximate rate.
			// Prefer the pre-calculated sample_rate from the optimizer if available,
			// otherwise derive from estimated_table_row_count.
			sampling_info.is_percentage = false;
			sampling_info.target_sample_rows = NumericCast<idx_t>(table_sampling->sample_size.GetValue<int64_t>());
			if (table_sampling->sample_rate > 0) {
				sampling_info.sample_rate = table_sampling->sample_rate;
			} else if (estimated_table_row_count > 0) {
				sampling_info.sample_rate = static_cast<double>(sampling_info.target_sample_rows) /
				                            static_cast<double>(estimated_table_row_count);
			} else {
				// No estimate available, use a conservative rate
				sampling_info.sample_rate = 1.0;
			}
			sampling_info.sample_rate = MinValue(1.0, MaxValue(0.0, sampling_info.sample_rate));
			RandomEngine random(table_sampling->seed.IsValid() ? static_cast<int64_t>(table_sampling->seed.GetIndex())
			                                                   : -1);
			sampling_info.sample_phase = random.NextRandom();
		}
		if (table_sampling->seed.IsValid()) {
			table_state.GetRandomEngine().SetSeed(table_sampling->seed.GetIndex());
		}
	}
}

const vector<StorageIndex> &TableScanState::GetColumnIds() {
	// a scan can be initialized without columns - it then only produces the cardinality
	return column_ids;
}

ScanFilterOrder::ScanFilterOrder() : version(0) {
}

ScanFilterInfo::~ScanFilterInfo() {
}

ScanFilterInfo &TableScanState::GetFilterInfo() {
	return reads_natively ? *native_filters : filters;
}

ScanFilterInfo &TableScanState::InitializeNativeReads(TableScanInput input, ClientContext &context) {
	native_filters = make_uniq<ScanFilterInfo>();
	native_filters->Initialize(context, input);
	return *native_filters;
}

void TableScanState::SetReadsNatively(bool native) {
	if (reads_natively == native) {
		return;
	}
	D_ASSERT(native_filters);
	reads_natively = native;
	table_state.ReloadFilters();
	local_state.ReloadFilters();
}

ScanSamplingInfo &TableScanState::GetSamplingInfo() {
	return sampling_info;
}

idx_t TableScanState::RowsScanned() const {
	return table_state.rows_scanned + local_state.rows_scanned;
}

ScanFilter::ScanFilter(ClientContext &context, idx_t filter_index_p, ProjectionIndex index,
                       const vector<StorageIndex> &column_ids, TableFilter &filter_p,
                       optional_ptr<const TableFilterKernelProvider> kernel_provider, idx_t kernel_filter_index)
    : filter_index(filter_index_p), scan_column_index(index), table_column_index(column_ids[index]), filter(filter_p),
      always_true(false) {
	filter_state = TableFilterState::Initialize(context, filter);
	if (kernel_provider && kernel_filter_index != DConstants::INVALID_INDEX &&
	    kernel_provider->HasTableFilterKernel(kernel_filter_index)) {
		filter_state->Cast<ExpressionFilterState>().kernel =
		    kernel_provider->CreateTableFilterKernelState(kernel_filter_index);
	}
}

//! What a filter must remove to be worth its test: a join filter that comes down to a range costs what a range does
static SelectivityOptionalFilterType RequiredFilterPolicy(const Expression &expression) {
	bool is_range = false;
	ExpressionIterator::VisitExpression<BoundReferenceExpression>(expression, [&](const BoundReferenceExpression &ref) {
		SignedNumericRangeFilterData range;
		is_range = is_range || TryGetSignedNumericRange(expression, ref.GetReturnType(), range);
	});
	return is_range ? SelectivityOptionalFilterType::MIN_MAX : SelectivityOptionalFilterType::PRF;
}

RequiredScanFilter::RequiredScanFilter(ClientContext &context, unique_ptr<ExpressionFilter> filter_p, uint64_t slots)
    : filter(std::move(filter_p)), filter_state(TableFilterState::Initialize(context, *filter)),
      selectivity(FilterSelectivityState::Create(RequiredFilterPolicy(*filter->expr))), slots(slots) {
}

void ScanFilter::Require(ClientContext &context,
                         const vector<shared_ptr<ExecutionRuntimeFilterIdentity>> &required_filters) {
	D_ASSERT(required_filters.size() <= 64);
	if (ExpressionFilter::IsRootNonSelectivityOptionalFilter(filter)) {
		// it only prunes: no row group applies it to its rows
		return;
	}
	auto &expression_filter = ExpressionFilter::GetExpressionFilter(filter, "ScanFilter::Require");
	auto mandatory = unique_ptr_cast<TableFilter, ExpressionFilter>(expression_filter.Copy());
	uint64_t slots = 0;
	for (idx_t slot = 0; slot < required_filters.size(); slot++) {
		if (required_filters[slot] && RequireRuntimeFilter(mandatory->expr, *required_filters[slot])) {
			slots |= uint64_t(1) << slot;
		}
	}
	if (slots) {
		required = make_uniq<RequiredScanFilter>(context, std::move(mandatory), slots);
	}
}

void ScanFilterInfo::MarkUnreadColumns(const vector<idx_t> &returned_columns) {
	for (auto list : {&pruning_filter_list, &residual_filter_list}) {
		for (auto &filter : *list) {
			const auto column = filter.scan_column_index.GetIndex();
			const auto unread =
			    std::find(returned_columns.begin(), returned_columns.end(), column) == returned_columns.end();
			filter.filter_state->Cast<ExpressionFilterState>().values_unread = unread;
			if (filter.required) {
				filter.required->filter_state->Cast<ExpressionFilterState>().values_unread = unread;
			}
		}
	}
}

void ScanFilterInfo::MarkDroppedColumns(const vector<idx_t> &kept_columns) {
	column_is_dropped.resize(column_has_filter.size(), false);
	for (auto list : {&pruning_filter_list, &residual_filter_list}) {
		for (auto &filter : *list) {
			const auto column = filter.scan_column_index.GetIndex();
			auto &state = filter.filter_state->Cast<ExpressionFilterState>();
			state.values_dropped = state.values_unread &&
			                       std::find(kept_columns.begin(), kept_columns.end(), column) == kept_columns.end();
			column_is_dropped[column] = state.values_dropped;
		}
	}
}

static unique_ptr<Expression> PreparePruningExpression(const Expression &expression) {
	if (!ExpressionFilter::IsPruningOnlyExpression(expression)) {
		return expression.Copy();
	}
	if (expression.GetExpressionClass() == ExpressionClass::BOUND_FUNCTION) {
		return ExpandOptionalFilterExpression(expression.Cast<BoundFunctionExpression>());
	}
	auto &conjunction = expression.Cast<BoundConjunctionExpression>();
	vector<unique_ptr<Expression>> children;
	for (const auto &child : conjunction.GetChildren()) {
		children.push_back(PreparePruningExpression(*child));
	}
	return BoundConjunctionExpression::Create(conjunction.GetExpressionType(), std::move(children));
}

ScanFilterPruningState::ScanFilterPruningState(const ExpressionFilter &filter, const vector<StorageIndex> &scan_columns)
    : expression(PreparePruningExpression(*filter.expr)) {
	column_ids.reserve(filter.GetColumnIndexes().size());
	for (const auto &index : filter.GetColumnIndexes()) {
		if (index.GetIndex() >= scan_columns.size()) {
			throw InternalException("Multi-column filter column index out of range");
		}
		column_ids.push_back(scan_columns[index.GetIndex()]);
	}
}

static vector<bool> GetRowFilterPredecessors(const TableFilterSet &filters, const PreparedScanFilters &prepared,
                                             idx_t column_count) {
	// Moving the row predicate can save work only if its inputs are covered and there is another column to filter.
	if (prepared.row_inputs.empty() || prepared.row_inputs.size() >= filters.ColumnFilterCount()) {
		return {};
	}
	for (auto input : prepared.row_inputs) {
		if (!filters.HasFilter(input)) {
			return {};
		}
	}
	if (!filters.CanReorder()) {
		return {};
	}
	// A ready expression can still be expensive to evaluate. Keep cheaper column filters ahead of it.
	vector<bool> referenced(column_count, false);
	for (auto input : prepared.row_inputs) {
		referenced[input] = true;
	}
	const auto row_cost = ExpressionHeuristics::Cost(*prepared.row_expression);
	for (auto &column : filters.ColumnFilters()) {
		if (!referenced[column.GetIndex()] && ExpressionHeuristics::Cost(column.Filter()) < row_cost) {
			referenced[column.GetIndex()] = true;
		}
	}
	return referenced;
}

TableScanInput::TableScanInput(vector<StorageIndex> column_ids_p, optional_ptr<TableFilterSet> filters_p)
    : column_ids(std::move(column_ids_p)), filters(filters_p) {
	if (filters) {
		filter_order = make_shared_ptr<ScanFilterOrder>();
	}
	if (!filters || !filters->HasMultiColumnFilters()) {
		return;
	}
	auto result = make_shared_ptr<PreparedScanFilters>();
	result->pruning_filters.reserve(filters->GetMultiColumnFilters().size());
	// The unary row-filter prefix runs before mapped row predicates. Pruning a later predicate must not
	// bypass a required predecessor whose evaluation can be observed.
	bool can_prune = true;
	for (const auto &entry : filters->ColumnFilters()) {
		const auto &filter = ExpressionFilter::GetExpressionFilter(entry.Filter(), "TableScanInput");
		if (!ExpressionFilter::IsPruningOnlyExpression(*filter.expr) &&
		    (filter.expr->CanThrow() || ExpressionBarrier::Contains(*filter.expr))) {
			can_prune = false;
			break;
		}
	}
	for (const auto &entry : filters->GetMultiColumnFilters()) {
		const auto &filter = ExpressionFilter::GetExpressionFilter(*entry, "TableScanInput");
		const bool pruning_only = ExpressionFilter::IsPruningOnlyExpression(*filter.expr);
		if (!pruning_only && (filter.expr->CanThrow() || ExpressionBarrier::Contains(*filter.expr))) {
			// Earlier predicates can guard this one. Pruning here or later could hide its evaluation.
			can_prune = false;
		}
		// Eligibility is deliberately narrower than the shared statistics evaluator's supported expressions.
		if (can_prune && (pruning_only || ExpressionFilter::CanPropagateExpressionStatistics(*filter.expr))) {
			result->pruning_filters.emplace_back(filter, column_ids);
		}
	}
	auto rows = ScanFilterExpression::Bind(*filters, column_ids.size());
	result->row_expression = std::move(rows.expression);
	result->row_inputs = std::move(rows.inputs);
	result->row_filter_predecessors = GetRowFilterPredecessors(*filters, *result, column_ids.size());
	prepared_filters = std::move(result);
}

static void InitializeFilterList(ClientContext &context, TableFilterSet &filters,
                                 const vector<StorageIndex> &column_ids, vector<ScanFilter> &result,
                                 optional_ptr<const TableFilterKernelProvider> kernel_provider,
                                 optional_ptr<const vector<idx_t>> kernel_filter_indices) {
	if (kernel_filter_indices && kernel_filter_indices->size() != filters.ColumnFilterCount()) {
		throw InternalException("table filter kernel mapping does not match the active filter count");
	}
	result.reserve(filters.ColumnFilterCount());
	for (auto &entry : filters.ColumnFilters()) {
		const auto filter_index = result.size();
		const auto kernel_filter_index =
		    kernel_filter_indices ? (*kernel_filter_indices)[filter_index] : DConstants::INVALID_INDEX;
		result.emplace_back(context, filter_index, entry.GetIndex(), column_ids, entry.Filter(), kernel_provider,
		                    kernel_filter_index);
	}
}

void ScanFilterInfo::Initialize(optional_ptr<ClientContext> context, TableScanInput &input) {
	const auto &column_ids = input.column_ids;
	ReleaseInputs();
	string_tests = input.string_tests;
	row_context = nullptr;
	prepared_filters = std::move(input.prepared_filters);
	adaptive_filter.reset();
	filter_order = std::move(input.filter_order);
	filter_order_version = 0;
	pruning_filter_list.clear();
	residual_filter_list.clear();
	separate_residual_filters = false;
	execute_residual_filters = true;
	column_has_filter.clear();
	base_column_has_filter.clear();
	always_true_filters = 0;
	missing_required_filters = ~uint64_t(0);
	skipped_required_filters = missing_required_filters;
	vector_probes_initialized = false;
	vector_probe_filters.clear();
	column_is_probed.clear();
	column_is_dropped.clear();
	if (!input.filters) {
		return;
	}
	D_ASSERT(input.filters->HasFilters());
	D_ASSERT(context);
	execute_residual_filters = input.filter_execution_mode != TableFilterExecutionMode::PRUNE_ONLY;
	if (prepared_filters && prepared_filters->row_expression &&
	    input.filter_execution_mode == TableFilterExecutionMode::FILTER_AND_PRUNE && !input.residual_filters) {
		row_context = context->GetContext();
	}
	InitializeFilterList(*context, *input.filters, column_ids, pruning_filter_list, input.kernel_provider,
	                     input.kernel_filter_indices);
	if (input.residual_filters) {
		separate_residual_filters = true;
		InitializeFilterList(*context, *input.residual_filters, column_ids, residual_filter_list, nullptr, nullptr);
	}
	column_has_filter.resize(column_ids.size(), false);
	base_column_has_filter = column_has_filter;
	if (!execute_residual_filters || GetResidualFilterList().empty()) {
		return;
	}
	auto &row_filters = input.residual_filters ? *input.residual_filters : *input.filters;
	adaptive_filter = make_uniq<AdaptiveFilter>(row_filters);
	vector<idx_t> filter_identities;
	for (auto &filter : separate_residual_filters ? residual_filter_list : pruning_filter_list) {
		if (!input.required_filters.empty()) {
			filter.Require(*context, input.required_filters);
		}
		if (filter.required) {
			missing_required_filters &= ~filter.required->slots;
		}
		const auto column = filter.scan_column_index.GetIndex();
		filter_identities.push_back(
		    filter.table_column_index.HasPrimaryIndex() ? filter.table_column_index.GetPrimaryIndex() : column);
		column_has_filter[column] = true;
	}
	base_column_has_filter = column_has_filter;
	adaptive_filter->SetLogger(context->GetContext().GetLoggerPtr(), "", AdaptiveFilterSource::INITIAL,
	                           filter_identities);
}

bool ScanFilterInfo::ColumnHasFilters(idx_t column_idx) {
	if (!execute_residual_filters) {
		return false;
	}
	if (column_idx < column_has_filter.size()) {
		return column_has_filter[column_idx];
	} else {
		return false;
	}
}

const vector<idx_t> &ScanFilterInfo::GetVectorProbeFilters(const DataChunk &result) {
	if (vector_probes_initialized) {
		return vector_probe_filters;
	}
	vector_probes_initialized = true;
	column_is_probed.resize(result.ColumnCount(), false);
	if (HasMultiColumnRowFilters() || HasSingleColumnRowFilters()) {
		// filters evaluated per row leave few rows to read from the other columns: a probe would read its column
		// whole instead
		return vector_probe_filters;
	}
	for (idx_t filter_idx = 0; filter_idx < pruning_filter_list.size(); filter_idx++) {
		auto &filter = pruning_filter_list[filter_idx];
		const auto column = filter.scan_column_index.GetIndex();
		const bool filtered_per_row = column < base_column_has_filter.size() && base_column_has_filter[column];
		SignedNumericRangeFilterData range;
		if (filtered_per_row || column >= result.ColumnCount() || column_is_probed[column] ||
		    !TryGetSignedNumericRange(filter.filter_state->Cast<ExpressionFilterState>(), result.data[column].GetType(),
		                              range)) {
			continue;
		}
		vector_probe_filters.push_back(filter_idx);
		column_is_probed[column] = true;
	}
	return vector_probe_filters;
}

bool ScanFilterInfo::HasSingleColumnRowFilters() const {
	return execute_residual_filters && !GetResidualFilterList().empty();
}

bool ScanFilterInfo::HasActiveSingleColumnFilters() const {
	return execute_residual_filters && always_true_filters < GetResidualFilterList().size();
}

bool ScanFilterInfo::AllFiltersAlwaysTrue() const {
	if (pruning_filter_list.empty() || (prepared_filters && prepared_filters->row_expression)) {
		// the zone maps prove filters of single columns only
		return false;
	}
	for (auto &filter : pruning_filter_list) {
		if (!filter.always_true) {
			return false;
		}
	}
	return true;
}

bool ScanFilterInfo::HasMultiColumnRowFilters() const {
	return row_context != nullptr;
}

void ScanFilterInfo::ReleaseInputs() {
	row_executor.reset();
	predicate_input.Destroy();
}

idx_t ScanFilterInfo::RowFilterPosition(const vector<idx_t> &column_order) const {
	const auto &predecessors = prepared_filters->row_filter_predecessors;
	if (predecessors.empty()) {
		return column_order.size();
	}
	if (always_true_filters) {
		// A column filter proved true by the zone map leaves its column unread.
		for (auto input : prepared_filters->row_inputs) {
			if (!column_has_filter[input]) {
				return column_order.size();
			}
		}
	}
	idx_t position = column_order.size();
	while (position > 0) {
		const auto &filter = GetResidualFilterList()[column_order[position - 1]];
		if (predecessors[filter.scan_column_index] && !filter.IsAlwaysTrue()) {
			break;
		}
		position--;
	}
	return position;
}

idx_t ScanFilterInfo::SelectFromColumns(DataChunk &result, idx_t input_count, SelectionVector &rows, idx_t count) {
	if (predicate_input.ColumnCount() == 0) {
		predicate_input.InitializeEmpty(result.GetTypes());
	}
	for (auto i : prepared_filters->row_inputs) {
		auto &input = predicate_input.data[i];
		auto &column = result.data[i];
		if (column.size() > input_count) {
			// A unary filter reads the current column vector, which a concurrent append may have extended.
			input.Slice(column, 0, input_count);
		} else {
			input.Reference(column);
		}
	}
	predicate_input.SetChildCardinality(input_count);
	return SelectRows(predicate_input, rows, count);
}

idx_t ScanFilterInfo::SelectRows(DataChunk &input, SelectionVector &selection, idx_t count) {
	D_ASSERT(HasMultiColumnRowFilters());
	if (!row_executor) {
		row_executor = make_uniq<ScanFilterExecutor>(*row_context, *prepared_filters->row_expression);
	}
	return row_executor->Select(input, selection, count);
}

void ScanFilterInfo::CheckAllFilters() {
	always_true_filters = 0;
	skipped_required_filters = missing_required_filters;
	// reset the "column_has_filter" bitmask to the original
	for (idx_t col_idx = 0; col_idx < column_has_filter.size(); col_idx++) {
		column_has_filter[col_idx] = base_column_has_filter[col_idx];
	}
	// set "always_true" in the individual filters to false
	for (auto &filter : pruning_filter_list) {
		filter.always_true = false;
	}
	for (auto &filter : residual_filter_list) {
		filter.always_true = false;
	}
}

void ScanFilterInfo::SetFilterAlwaysTrue(idx_t filter_idx) {
	auto &filter = pruning_filter_list[filter_idx];
	if (separate_residual_filters) {
		// this filter only prunes: the separate row-level filters are classified by SetResidualFilterAlwaysTrue
		filter.always_true = true;
		return;
	}
	MarkRowLevelFilterAlwaysTrue(filter);
}

void ScanFilterInfo::SetResidualFilterAlwaysTrue(idx_t filter_idx) {
	D_ASSERT(separate_residual_filters);
	MarkRowLevelFilterAlwaysTrue(residual_filter_list[filter_idx]);
}

void ScanFilterInfo::MarkRowLevelFilterAlwaysTrue(ScanFilter &filter) {
	if (filter.always_true) {
		return;
	}
	filter.always_true = true;
	column_has_filter[filter.scan_column_index] = false;
	always_true_filters++;
}

AdaptiveFilterState ScanFilterInfo::BeginFilter() {
	skipped_required_filters = missing_required_filters;
	if (!adaptive_filter) {
		return AdaptiveFilterState();
	}
	auto &order = *filter_order;
	if (order.version.load(std::memory_order_acquire) != filter_order_version) {
		// another scan state kept an order
		lock_guard<mutex> guard(order.lock);
		adaptive_filter->Adopt(order.kept_order);
		filter_order_version = order.version.load(std::memory_order_relaxed);
	}
	return adaptive_filter->BeginFilter();
}

const vector<idx_t> &ScanFilterInfo::GetFilterOrder() const {
	return adaptive_filter->GetPermutation();
}

void ScanFilterInfo::EndFilter(AdaptiveFilterState state) {
	if (!adaptive_filter || !adaptive_filter->EndFilter(state)) {
		return;
	}
	auto &order = *filter_order;
	lock_guard<mutex> guard(order.lock);
	order.kept_order = adaptive_filter->GetPermutation();
	filter_order_version = order.version.fetch_add(1, std::memory_order_release) + 1;
}

void ColumnScanState::NextInternal(idx_t count) {
	if (!current) {
		//! There is no column segment
		return;
	}
	offset_in_column += count;
	while (offset_in_column >= current->GetRowStart() + current->GetNode().count) {
		current = segment_tree->GetNextSegment(*current);
		initialized = false;
		segment_checked = false;
		if (!current) {
			break;
		}
	}
	D_ASSERT(!current || (offset_in_column >= current->GetRowStart() &&
	                      offset_in_column < current->GetRowStart() + current->GetNode().count));
}

idx_t ColumnScanState::GetPositionInSegment() const {
	return offset_in_column - (current ? current->GetRowStart() : 0);
}

void ColumnScanState::Next(idx_t count) {
	NextInternal(count);
	for (auto &child_state : child_states) {
		child_state.Next(count);
	}
}

void ColumnScanState::ReleasePins() {
	current = nullptr;
	initialized = false;
	scan_state.reset();
	previous_states.clear();
	for (auto &child_state : child_states) {
		child_state.ReleasePins();
	}
}

const vector<StorageIndex> &CollectionScanState::GetColumnIds() {
	return parent.GetColumnIds();
}

TableFilterSet &GetFilters();

ScanFilterInfo &CollectionScanState::GetFilterInfo() {
	return parent.GetFilterInfo();
}

bool CollectionScanState::ReadsNatively() const {
	return parent.ReadsNatively();
}

void CollectionScanState::ReloadFilters() {
	LoadStringTests();
	if (row_group) {
		// a filter that now rejects the whole row group (a join filter that arrived) still tests its rows
		pinned_row_group->CheckZonemap(Context::TryGetClientContext(context), GetFilterInfo(),
		                               row_group->GetRowStart());
	}
}

void CollectionScanState::LoadStringTests() {
	auto &string_tests = GetFilterInfo().string_tests;
	for (idx_t i = 0; i < column_scans.size(); i++) {
		column_scans[i].string_tests = string_tests.empty() ? nullptr : string_tests[i];
	}
}

ScanSamplingInfo &CollectionScanState::GetSamplingInfo() {
	return parent.GetSamplingInfo();
}

TableScanOptions &CollectionScanState::GetOptions() {
	return parent.options;
}

ParallelCollectionScanState::ParallelCollectionScanState()
    : collection(nullptr), current_row_group(nullptr), skipped_rows(0) {
}

void ParallelCollectionScanState::AssignRowGroup(optional_ptr<SegmentNode<RowGroup>> row_group) {
	current_row_group = row_group;
	while (current_row_group && !ShouldScanPartition(*current_row_group)) {
		current_row_group = GetNextRowGroup(*row_groups, *current_row_group).get();
	}
}

optional_ptr<SegmentNode<RowGroup>> ParallelCollectionScanState::GetRootSegment(RowGroupSegmentTree &row_groups) const {
	if (reorderer) {
		return reorderer->GetRootSegment(row_groups);
	}
	return row_groups.GetRootSegment();
}

optional_ptr<SegmentNode<RowGroup>>
ParallelCollectionScanState::GetNextRowGroup(RowGroupSegmentTree &row_groups, SegmentNode<RowGroup> &row_group) const {
	if (reorderer) {
		return reorderer->GetNextRowGroup(row_group);
	}
	return row_groups.GetNextSegment(row_group);
}

CollectionScanState::CollectionScanState(TableScanState &parent_p)
    : vector_index(0), max_row_group_row(0), row_groups(nullptr), max_row(0), batch_index(0),
      valid_sel(STANDARD_VECTOR_SIZE), row_group(nullptr), parent(parent_p) {
}

RandomEngine &CollectionScanState::GetRandomEngine() {
	if (!random) {
		random = make_uniq<RandomEngine>();
	}
	return *random;
}

optional_ptr<SegmentNode<RowGroup>> CollectionScanState::GetRowGroup() const {
	return row_group;
}

void CollectionScanState::SetRowGroup(optional_ptr<SegmentNode<RowGroup>> row_group_p) {
	row_group = row_group_p;
	pinned_row_group = row_group ? row_group->ReferenceNode() : nullptr;
}

optional_ptr<SegmentNode<RowGroup>> CollectionScanState::GetNextRowGroup(SegmentNode<RowGroup> &row_group) const {
	if (reorderer) {
		return reorderer->GetNextRowGroup(row_group);
	}
	return row_groups->GetNextSegment(row_group);
}

optional_ptr<SegmentNode<RowGroup>> CollectionScanState::GetNextRowGroup(SegmentLock &l,
                                                                         SegmentNode<RowGroup> &row_group) const {
	D_ASSERT(!reorderer);
	return row_groups->GetNextSegment(l, row_group);
}

optional_ptr<SegmentNode<RowGroup>> CollectionScanState::GetRootSegment() const {
	if (reorderer) {
		return reorderer->GetRootSegment(*row_groups);
	}
	return row_groups->GetRootSegment();
}

bool CollectionScanState::Scan(DuckTransaction &transaction, DataChunk &result) {
	return Scan(ScanOptions(TransactionData(transaction)), result);
}

bool CollectionScanState::Scan(ScanOptions options, DataChunk &result, optional_ptr<SegmentLock> l) {
	while (row_group) {
		pinned_row_group->Scan(options, *this, result);
		if (result.size() > 0) {
			return true;
		}
		if (max_row <= row_group->GetRowStart() + pinned_row_group->count) {
			SetRowGroup(nullptr);
			return false;
		}
		do {
			if (l) {
				SetRowGroup(GetNextRowGroup(*l, *row_group));
			} else {
				SetRowGroup(GetNextRowGroup(*row_group));
			}
			if (row_group) {
				if (row_group->GetRowStart() >= max_row) {
					SetRowGroup(nullptr);
					break;
				}
				bool scan_row_group = row_group->GetNode().InitializeScan(*this, *row_group);
				if (scan_row_group) {
					// scan this row group
					break;
				}
			}
		} while (row_group);
	}
	return false;
}

bool CollectionScanState::Scan(DataChunk &result, TableScanType type, optional_ptr<SegmentLock> l) {
	while (row_group) {
		pinned_row_group->Scan(*this, result, type);
		if (result.size() > 0) {
			return true;
		}
		// move to the next row group
		if (l) {
			SetRowGroup(GetNextRowGroup(*l, *row_group));
		} else {
			SetRowGroup(GetNextRowGroup(*row_group));
		}
		if (row_group) {
			row_group->GetNode().InitializeScan(*this, *row_group);
		}
	}
	return false;
}

bool CollectionScanState::PrepareScanIO(DuckTransaction &transaction, vector<unique_ptr<AsyncTask>> &tasks,
                                        bool register_assignment) {
	if (!row_group) {
		return false;
	}
	auto &current_row_group = *pinned_row_group;
	ScanOptions options {TransactionData(transaction)};
	if (!current_row_group.PrepareScan(options, *this)) {
		// the assignment is exhausted
		D_ASSERT(max_row <= row_group->GetRowStart() + current_row_group.count);
		SetRowGroup(nullptr);
		return false;
	}
	if (prepared_vector.prepare_state == VectorPrepareState::IO_REGISTERED) {
		// I/O for the prepared vector was already registered (e.g. we are resuming after BLOCKED)
		return true;
	}
	prepared_vector.prepare_state = VectorPrepareState::IO_REGISTERED;
	if (register_assignment) {
		tasks = RegisterAssignmentIO();
	} else if (!assignment_io_registered) {
		// read-ahead jobs registered their whole assignment when produced, otherwise collect the vector's I/O
		tasks = current_row_group.CollectScanIOTasks(*this, prepared_vector.max_count);
	}
	return true;
}

vector<unique_ptr<AsyncTask>> CollectionScanState::RegisterAssignmentIO() {
	D_ASSERT(row_group);
	D_ASSERT(!assignment_io_registered);
	assignment_io_registered = true;
	return pinned_row_group->CollectAssignmentIOTasks(*this);
}

void CollectionScanState::InitializeColumnScans() {
	if (column_scans_pending) {
		pinned_row_group->InitializeColumnScans(*this);
	}
}

bool CollectionScanState::InitializeRowGroupScan(SegmentNode<RowGroup> &node, shared_ptr<RowGroup> payload,
                                                 idx_t vector_offset, idx_t end_row) {
	if (!payload->CheckZonemap(Context::TryGetClientContext(context), GetFilterInfo(), node.GetRowStart())) {
		return false;
	}
	D_ASSERT(prepared_vector.prepare_state == VectorPrepareState::NONE);
	prepared_vector.Reset();
	assignment_io_registered = false;
	// the column scans start over
	deferred.row_group = nullptr;
	deferred.columns.clear();
	row_group = node;
	pinned_row_group = std::move(payload);
	vector_index = vector_offset;
	max_row_group_row = end_row;
	if (max_row_group_row == 0) {
		return false;
	}
	D_ASSERT(column_scans.size() == GetColumnIds().size());
	return true;
}

RowGroupScanAssignment CollectionScanState::GetAssignment() const {
	D_ASSERT(row_group);
	D_ASSERT(prepared_vector.prepare_state == VectorPrepareState::NONE);
	D_ASSERT(!assignment_io_registered);
	RowGroupScanAssignment result;
	result.context = context;
	result.row_groups = row_groups;
	result.row_group = row_group;
	result.pinned_row_group = pinned_row_group;
	result.vector_index = vector_index;
	result.max_row_group_row = max_row_group_row;
	return result;
}

idx_t RowGroupScanAssignment::RowCount() const {
	const auto start_row = vector_index * STANDARD_VECTOR_SIZE;
	return max_row_group_row > start_row ? max_row_group_row - start_row : 0;
}

TableScanAssignment::TableScanAssignment(const CollectionScanState &scan_state, TableScanSource source_p)
    : row_group(scan_state.GetAssignment()), source(source_p) {
}

bool CollectionScanState::SetAssignment(const RowGroupScanAssignment &assignment) {
	D_ASSERT(assignment.row_group);
	D_ASSERT(assignment.pinned_row_group);
	ReleasePins();
	if (column_scans.empty()) {
		Initialize(*assignment.context, assignment.pinned_row_group->GetCollection().GetTypes());
	}
	AssignSharedPointer(row_groups, assignment.row_groups);
	auto node = assignment.row_group;
	max_row = node->GetRowStart() + assignment.max_row_group_row;
	if (!InitializeRowGroupScan(*node, assignment.pinned_row_group, assignment.vector_index,
	                            assignment.max_row_group_row)) {
		return false;
	}
	column_scans_pending = true;
	InitializeColumnScans();
	return true;
}

bool CollectionScanState::SupportsAssignmentBlockDiscovery(const vector<StorageIndex> &column_ids,
                                                           const vector<LogicalType> &types) {
	// Assignment discovery currently supports only flat, non-virtual columns.
	for (const auto &column : column_ids) {
		if (IsVirtualColumn(column.GetPrimaryIndex())) {
			return false;
		}
		const auto &type = types[column.GetPrimaryIndex()];
		if (type.IsNested() || type.id() == LogicalTypeId::VARIANT || type.id() == LogicalTypeId::GEOMETRY) {
			return false;
		}
	}
	return true;
}

void CollectionScanState::PrepareAssignmentBlocks(PrefetchState &blocks, vector<unique_ptr<AsyncTask>> &tasks,
                                                  bool prefetch) {
	D_ASSERT(GetRowGroup());
	D_ASSERT(SupportsAssignmentBlockDiscovery(GetColumnIds(), pinned_row_group->GetCollection().GetTypes()));
	InitializeColumnScans();
	pinned_row_group->CollectAssignmentBlocks(*this, blocks);
	if (prefetch) {
		tasks = pinned_row_group->GetBlockManager().buffer_manager.CreatePrefetchTasks(*context, blocks.blocks);
	}
}

optional_idx PrefetchState::GetCachedShard(BlockAllocator &allocator) {
	array<idx_t, 256> weights {};
	if (allocator.GetPoolShardCount() > weights.size()) {
		return optional_idx();
	}
	// Reuse the retained handles to count each allocation once without temporary hash storage.
	std::sort(blocks.begin(), blocks.end(),
	          [](const shared_ptr<BlockHandle> &left, const shared_ptr<BlockHandle> &right) {
		          return left->BlockId() < right->BlockId();
	          });
	block_id_t previous = INVALID_BLOCK;
	optional_idx best;
	idx_t best_weight = 0;
	for (auto &block : blocks) {
		if (block->BlockId() == previous) {
			continue;
		}
		previous = block->BlockId();
		auto &memory = block->GetMemory();
		auto lock = memory.GetLock();
		if (memory.GetState() != BlockState::BLOCK_LOADED) {
			continue;
		}
		auto shard = allocator.GetAllocationShard(memory.GetBuffer(lock)->InternalBuffer());
		if (!shard.IsValid()) {
			continue;
		}
		const auto index = shard.GetIndex();
		D_ASSERT(index < weights.size());
		if (++weights[index] > best_weight) {
			best = index;
			best_weight = weights[index];
		}
	}
	return best;
}

bool TableScanState::StartAssignment(const TableScanAssignment &assignment, bool prefetch_attempted) {
	const auto local = assignment.source == TableScanSource::TRANSACTION_LOCAL;
	auto &inactive = local ? table_state : local_state;
	inactive.ReleasePins();
	auto &active = local ? local_state : table_state;
	if (!active.SetAssignment(assignment.row_group)) {
		return false;
	}
	active.assignment_io_registered = !local && prefetch_attempted;
	return true;
}

void TableScanState::InitializeColumnScans() {
	table_state.InitializeColumnScans();
	local_state.InitializeColumnScans();
}

void CollectionScanState::ReleasePins() {
	SetRowGroup(nullptr);
	prepared_vector.Reset();
	column_scans_pending = false;
	for (auto &column_scan : column_scans) {
		column_scan.ReleasePins();
	}
}

void TableScanState::ReleasePins() {
	filters.ReleaseInputs();
	if (native_filters) {
		native_filters->ReleaseInputs();
	}
	table_state.ReleasePins();
	local_state.ReleasePins();
}

idx_t CollectionScanState::RemainingAssignmentRows() const {
	const idx_t current_row = vector_index * STANDARD_VECTOR_SIZE;
	return current_row < max_row_group_row ? max_row_group_row - current_row : 0;
}

ProjectedScanColumns::ProjectedScanColumns(ClientContext &context, const vector<LogicalType> &types,
                                           const vector<idx_t> &column_ids_p)
    : column_ids(column_ids_p), returned(types.size(), false) {
	scratch.Initialize(context, types);
	for (auto i : column_ids) {
		returned[i] = true;
	}
	// VerifyScannedValues inspects ENUMs, including those inside nested types, on surviving rows in scan order.
	for (const auto &type : types) {
		if (type.id() == LogicalTypeId::ENUM || type.IsNested()) {
			needs_full_validation = true;
			break;
		}
	}
}

void CollectionScanState::ProcessPreparedScan(DuckTransaction &transaction, DataChunk &result,
                                              optional_ptr<ProjectedScanColumns> projection) {
	D_ASSERT(row_group);
	D_ASSERT(prepared_vector.prepare_state == VectorPrepareState::IO_REGISTERED);
	ScanOptions options {TransactionData(transaction)};
	pinned_row_group->ProcessPreparedScan(options, *this, result, projection);
}

bool CollectionScanState::RecheckPreparedRowGroup() {
	if (!row_group || prepared_vector.prepare_state == VectorPrepareState::NONE) {
		return true;
	}
	if (pinned_row_group->CheckZonemap(Context::TryGetClientContext(context), GetFilterInfo(),
	                                   row_group->GetRowStart())) {
		return true;
	}
	// the prepared vector was counted as scanned when it was prepared, it is never decoded
	D_ASSERT(rows_scanned >= prepared_vector.visible_count);
	rows_scanned -= prepared_vector.visible_count;
	prepared_vector.Reset();
	SetRowGroup(nullptr);
	return false;
}

PreparedScanVector::PreparedScanVector() : sample_sel(STANDARD_VECTOR_SIZE) {
}

void PreparedScanVector::Reset() {
	prepare_state = VectorPrepareState::NONE;
}

PrefetchState::~PrefetchState() {
}

void PrefetchState::AddBlock(shared_ptr<BlockHandle> block) {
	blocks.push_back(std::move(block));
}

} // namespace duckdb
