//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/storage/table/scan_state.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/atomic.hpp"
#include "duckdb/common/mutex.hpp"
#include "duckdb/common/no_destructor.hpp"
#include "duckdb/common/unordered_set.hpp"
#include "duckdb/storage/buffer/buffer_handle.hpp"
#include "duckdb/storage/storage_lock.hpp"
#include "duckdb/storage/table/row_group_reorderer.hpp"
#include "duckdb/common/random_engine.hpp"
#include "duckdb/storage/table/segment_lock.hpp"
#include "duckdb/common/types/data_chunk.hpp"
#include "duckdb/parser/parsed_data/sample_options.hpp"
#include "duckdb/planner/table_filter_set.hpp"
#include "duckdb/common/enums/scan_options.hpp"
#include "duckdb/storage/storage_index.hpp"
#include "duckdb/planner/table_filter_state.hpp"

namespace duckdb {
struct ExecutionRuntimeFilterIdentity;
class AdaptiveFilter;
class BlockAllocator;
struct PrefetchState;
class AsyncTask;
class ColumnSegment;
class LocalTableStorage;
class CollectionScanState;
class Index;
class RowGroup;
class RowGroupCollection;
class UpdateSegment;
class TableScanState;
class ColumnSegment;
class ColumnSegmentTree;
class ValiditySegment;
class TableFilterSet;
class ColumnData;
class DuckTransaction;
class RowGroupSegmentTree;
class TableFilter;
class ExpressionFilter;
class ExpressionExecutor;
class ScanFilterExecutor;
struct AdaptiveFilterState;
struct TableScanOptions;
struct TransactionData;
struct ScanSamplingInfo;
struct TableFilterState;
template <class T>
struct SegmentNode;

struct SegmentScanState {
	virtual ~SegmentScanState() {
	}

	template <class TARGET>
	TARGET &Cast() {
		DynamicCastCheck<TARGET>(this);
		return reinterpret_cast<TARGET &>(*this);
	}
	template <class TARGET>
	const TARGET &Cast() const {
		DynamicCastCheck<TARGET>(this);
		return reinterpret_cast<const TARGET &>(*this);
	}
};

struct IndexScanState {
	virtual ~IndexScanState() {
	}

	template <class TARGET>
	TARGET &Cast() {
		DynamicCastCheck<TARGET>(this);
		return reinterpret_cast<TARGET &>(*this);
	}
	template <class TARGET>
	const TARGET &Cast() const {
		DynamicCastCheck<TARGET>(this);
		return reinterpret_cast<const TARGET &>(*this);
	}
};

struct PushedDownExpressionState {
public:
	explicit PushedDownExpressionState(ClientContext &context) : executor(context) {
	}

public:
	//! The executor to execute the expression
	ExpressionExecutor executor;
	//! The pushed down expression to execute
	unique_ptr<Expression> expression;
	//! The target chunk to store the result of the execution
	DataChunk target;
	DataChunk input;
};

struct ColumnScanState {
	ColumnScanState(optional_ptr<CollectionScanState> parent_p, Context &context_p)
	    : parent(parent_p), context(context_p) {
	}

	optional_ptr<CollectionScanState> parent;
	//! The context for this scan
	reference<Context> context;
	//! The column segment that is currently being scanned
	optional_ptr<SegmentNode<ColumnSegment>> current;
	//! Column segment tree
	ColumnSegmentTree *segment_tree = nullptr;
	//! The current row offset in the column
	idx_t offset_in_column = 0;
	//! The internal row index (i.e. the position of the SegmentScanState)
	idx_t internal_index = 0;
	//! Storage index of the current column that's being scanned
	StorageIndex storage_index;
	//! Segment scan state
	unique_ptr<SegmentScanState> scan_state;
	//! Child states of the vector
	unsafe_vector<ColumnScanState> child_states;
	//! Whether or not InitializeState has been called for this segment
	bool initialized = false;
	//! If this segment has already been checked for skipping purposes
	bool segment_checked = false;
	//! We initialize one SegmentScanState per segment, however, if scanning a DataChunk requires us to scan over more
	//! than one Segment, we need to keep the scan states of the previous segments around
	vector<unique_ptr<SegmentScanState>> previous_states;
	//! The last read offset in the child state (used for LIST columns only)
	idx_t last_offset = 0;
	//! Whether or not we should scan a specific child column
	vector<bool> scan_child_column;
	//! Contains TableScan level config for scanning
	optional_ptr<TableScanOptions> scan_options;
	//! (optionally) the expression state for any pushed down expression(s)
	unique_ptr<PushedDownExpressionState> expression_state;
	//! Whether or not updates should be allowed
	UpdateScanType update_scan_type = UpdateScanType::STANDARD;
	//! Whether scans and selects copy strings into the result instead of pointing into the scanned blocks
	StringScanType string_scan_type = StringScanType::STANDARD;
	//! The tests the scanned strings are read for, if they are read for nothing else
	optional_ptr<const ColumnStringTests> string_tests;

public:
	void PushDownCast(const LogicalType &original_type, const LogicalType &cast_type);

public:
	void Initialize(Context &context_p, const LogicalType &type, const StorageIndex &column_id,
	                optional_ptr<TableScanOptions> options);
	void Initialize(Context &context_p, const LogicalType &type, optional_ptr<TableScanOptions> options);
	//! Move the scan state forward by "count" rows (including all child states)
	void Next(idx_t count);
	//! Move ONLY this state forward by "count" rows (i.e. not the child states)
	void NextInternal(idx_t count);
	//! Returns the current row position in the segment
	idx_t GetPositionInSegment() const;
	//! Releases the segment scan states (and the blocks they pin), including those of the child states
	void ReleasePins();
};

enum class FetchType {
	//! Verify if each row is valid for the transaction prior to fetching
	TRANSACTIONAL_FETCH,
	// Force fetch the row, regardless of it if is valid for the transaction or not
	FORCE_FETCH
};

struct ColumnFetchState {
	explicit ColumnFetchState(Context &context_p) : context(context_p) {
	}

	FetchType fetch_type = FetchType::TRANSACTIONAL_FETCH;
	//! The context for this fetch
	reference<Context> context;
	//! Any child states of the fetch
	vector<unique_ptr<ColumnFetchState>> child_states;
	//! The current row group we are fetching from
	optional_ptr<SegmentNode<RowGroup>> row_group;
};

//! A column's filter with the join filters its consumer relies on made mandatory. It runs in place of the column's own
//! filter while it is worth its selection; the vectors it does not run for are reported to the consumer, which then
//! tests their rows itself
struct RequiredScanFilter {
	RequiredScanFilter(ClientContext &context, unique_ptr<ExpressionFilter> filter, uint64_t slots);

	//! A filter that keeps every row costs no selection; one that keeps nearly every row does, for little
	void Update(idx_t accepted, idx_t processed) {
		selectivity.Update(accepted == processed ? 0 : accepted, processed);
	}

	unique_ptr<ExpressionFilter> filter;
	unique_ptr<TableFilterState> filter_state;
	FilterSelectivityState selectivity;
	//! The required filters it holds, a bit for each (TableScanInput::required_filters)
	const uint64_t slots;
};

struct ScanFilter {
	ScanFilter(ClientContext &context, idx_t filter_index, ProjectionIndex index,
	           const vector<StorageIndex> &column_ids, TableFilter &filter,
	           optional_ptr<const TableFilterKernelProvider> kernel_provider = nullptr,
	           idx_t kernel_filter_index = DConstants::INVALID_INDEX);

	//! Prepares the filter's mandatory form if it holds a join filter of the slots
	void Require(ClientContext &context, const vector<shared_ptr<ExecutionRuntimeFilterIdentity>> &required_filters);

	idx_t filter_index;
	ProjectionIndex scan_column_index;
	StorageIndex table_column_index;
	TableFilter &filter;
	bool always_true;
	unique_ptr<TableFilterState> filter_state;
	unique_ptr<RequiredScanFilter> required;

	bool IsAlwaysTrue() const {
		return always_true;
	}
};

//! The filter order the scan states of one table scan learn together. Each scan state tries orders on the vectors it
//! scans with its own adaptive filter; an order one of them keeps, every other one takes up at its next vector. The
//! scan then learns the order from the vectors of all its threads instead of each thread learning it alone.
class ScanFilterOrder {
public:
	ScanFilterOrder();

private:
	friend class ScanFilterInfo;
	//! Bumped whenever a scan state keeps an order, so the others notice it without taking the lock
	atomic<idx_t> version;
	mutex lock;
	vector<idx_t> kept_order;
};

//! A statistics predicate bound to storage columns for the lifetime of a scan.
struct ScanFilterPruningState {
	ScanFilterPruningState(const ExpressionFilter &filter, const vector<StorageIndex> &scan_columns);

	unique_ptr<const Expression> expression;
	vector<StorageIndex> column_ids;
};

//! Immutable mapped filter programs shared by the readers of one scan execution.
struct PreparedScanFilters {
	vector<ScanFilterPruningState> pruning_filters;
	unique_ptr<const Expression> row_expression;
	//! Referenced scan columns, in projection order.
	vector<ProjectionIndex> row_inputs;
	//! Scan columns whose filters must run first. An empty mask keeps the row predicate last.
	vector<bool> row_filter_predecessors;
};

//! Final scan filters and their storage projection.
class TableScanInput {
public:
	TableScanInput() = default;
	explicit TableScanInput(vector<StorageIndex> column_ids, optional_ptr<TableFilterSet> filters = nullptr);

	const vector<StorageIndex> &GetColumnIds() const {
		return column_ids;
	}

	const shared_ptr<const PreparedScanFilters> &GetPreparedFilters() const {
		return prepared_filters;
	}

	//! Whether the scan also evaluates its filters per row, or leaves the rows to its consumer
	TableFilterExecutionMode filter_execution_mode = TableFilterExecutionMode::FILTER_AND_PRUNE;
	//! The filters evaluated per row when they are not the pruning filters, each of a single column
	optional_ptr<TableFilterSet> residual_filters;
	//! Compiled kernels for the single-column filters, and the kernel of each filter
	optional_ptr<const TableFilterKernelProvider> kernel_provider;
	optional_ptr<const vector<idx_t>> kernel_filter_indices;
	//! The tests each scanned column's strings are read for, nullptr for a column whose values are read; empty when no
	//! column has any
	vector<optional_ptr<const ColumnStringTests>> string_tests;
	//! The join filters the scan's consumer relies on, at most 64 slots of which some may be empty: the scan tells for
	//! each vector which of them it did not apply (ScanFilterInfo::SkippedRequiredFilters)
	vector<shared_ptr<ExecutionRuntimeFilterIdentity>> required_filters;

private:
	friend class TableScanState;
	friend class ScanFilterInfo;

	vector<StorageIndex> column_ids;
	//! The physical scan owns these definitions for the lifetime of its readers.
	optional_ptr<TableFilterSet> filters;
	shared_ptr<const PreparedScanFilters> prepared_filters;
	//! Shared by every copy of this input, and so by the scan states of one scan
	shared_ptr<ScanFilterOrder> filter_order;
};

class ScanFilterInfo {
public:
	~ScanFilterInfo();

	//! TableScanInput::string_tests
	vector<optional_ptr<const ColumnStringTests>> string_tests;

	//! The single-column filters used for pruning
	const vector<ScanFilter> &GetPruningFilterList() const {
		return pruning_filter_list;
	}

	//! Marks the filters on the columns the scan does not return (any column not in returned_columns)
	void MarkUnreadColumns(const vector<idx_t> &returned_columns);
	//! Marks the filters of columns outside the kept columns: the scan drops their vectors after filtering
	void MarkDroppedColumns(const vector<idx_t> &kept_columns);
	bool ColumnIsDropped(idx_t col_idx) const {
		return col_idx < column_is_dropped.size() && column_is_dropped[col_idx];
	}
	//! The filters evaluated per row: the pruning filters, unless the scan carries a separate residual subset
	const vector<ScanFilter> &GetResidualFilterList() const {
		return separate_residual_filters ? residual_filter_list : pruning_filter_list;
	}
	bool HasSeparateResidualFilters() const {
		return separate_residual_filters;
	}
	//! This view is valid until the scan is reinitialized.
	const vector<ScanFilterPruningState> &GetPruningFilters() const {
		if (prepared_filters) {
			return prepared_filters->pruning_filters;
		}
		static const NoDestructor<vector<ScanFilterPruningState>> empty;
		return *empty;
	}

	//! Starts filtering a vector; the filters run in the order GetFilterOrder returns until EndFilter
	AdaptiveFilterState BeginFilter();
	//! Indexes into the residual filter list, in the order to evaluate them
	const vector<idx_t> &GetFilterOrder() const;
	void EndFilter(AdaptiveFilterState state);

	//! Whether rows are filtered by single columns at all, also when the current row group's zone maps prove every such
	//! filter: rows fetched by their ids come from any row group
	bool HasSingleColumnRowFilters() const;
	//! Whether any single-column filter still needs evaluation in the current row group.
	bool HasActiveSingleColumnFilters() const;
	//! Whether a prepared multi-column row predicate remains to be evaluated.
	bool HasMultiColumnRowFilters() const;
	//! Refine a selection in the input chunk's row positions without slicing the chunk.
	//! Retained results share selection storage; the reader detaches it before subsequent writes.
	idx_t SelectRows(DataChunk &input, SelectionVector &selection, idx_t count);

	//! Whether or not there is a filter we need to execute for this column currently
	bool ColumnHasFilters(idx_t col_idx);
	//! The pruning filters a scan that filters no row leaves to its consumer (an execution region evaluates them): the
	//! scan reads their columns first and drops a vector none of whose rows can pass one of them, as it drops one its
	//! own filters reject whole. A scan that filters rows reads few rows of the other columns, so it probes none.
	//! Indexes into the pruning filter list.
	const vector<idx_t> &GetVectorProbeFilters(const DataChunk &result);
	//! Whether the column is read for a vector probe, ahead of the other columns
	bool ColumnIsProbed(idx_t col_idx) const {
		return col_idx < column_is_probed.size() && column_is_probed[col_idx];
	}
	//! Whether no filter needs a row-level check in the current row group: its zone maps prove each filter for every
	//! row, or the filter only prunes
	bool AllFiltersAlwaysTrue() const;
	//! The required filters that some row of the current vector was not tested for, a bit for each slot
	uint64_t SkippedRequiredFilters() const {
		return skipped_required_filters;
	}

	//! Resets any SetFilterAlwaysTrue flags
	void CheckAllFilters();
	//! Labels the filters for this specific column as always true
	//! We do not need to execute them anymore until CheckAllFilters is called
	void SetFilterAlwaysTrue(idx_t filter_idx);
	//! Labels a separate residual filter as always true until CheckAllFilters is called
	void SetResidualFilterAlwaysTrue(idx_t filter_idx);

private:
	friend class TableScanState;
	friend class RowGroup;
	void SkipRequiredFilters(uint64_t slots) {
		skipped_required_filters |= slots;
	}
	idx_t RowFilterPosition(const vector<idx_t> &column_order) const;
	idx_t SelectFromColumns(DataChunk &result, idx_t input_count, SelectionVector &rows, idx_t count);
	void Initialize(optional_ptr<ClientContext> context, TableScanInput &input);
	void MarkRowLevelFilterAlwaysTrue(ScanFilter &filter);
	//! Drop retained input vectors and function state before a reader returns to the pool.
	void ReleaseInputs();

	//! Immutable statistics predicates and storage inputs, shared by states of one scan execution
	shared_ptr<const PreparedScanFilters> prepared_filters;
	//! The scan context used to create or resume the reader-local row evaluator.
	optional_ptr<Context> row_context;
	//! Readers own their mutable executor and selection scratch; the prepared bundle outlives both.
	unique_ptr<ScanFilterExecutor> row_executor;
	//! References the predicate columns of the most recent vector until reuse or ReleaseInputs().
	DataChunk predicate_input;
	//! Learns the order of the residual filters on the vectors this scan state scans
	unique_ptr<AdaptiveFilter> adaptive_filter;
	//! The order learned with the other scan states of the scan that passed it, and the version this one last took
	shared_ptr<ScanFilterOrder> filter_order;
	idx_t filter_order_version = 0;
	vector<ScanFilter> pruning_filter_list;
	vector<ScanFilter> residual_filter_list;
	bool separate_residual_filters = false;
	//! Whether table filters should also be evaluated as row-level residual filters during vector scans.
	bool execute_residual_filters = true;
	//! Whether or not the column has a filter active right now
	unsafe_vector<bool> column_has_filter;
	//! Whether or not the column has a filter active at all
	unsafe_vector<bool> base_column_has_filter;
	//! The amount of row-level (residual) filters that are always true currently
	idx_t always_true_filters = 0;
	//! The slots of required filters no filter of the scan holds
	uint64_t missing_required_filters = ~uint64_t(0);
	uint64_t skipped_required_filters = ~uint64_t(0);
	//! The vector probes, resolved against the scanned types on the first vector
	bool vector_probes_initialized = false;
	vector<idx_t> vector_probe_filters;
	unsafe_vector<bool> column_is_probed;
	//! Whether the scan drops the vector of a filtered column after filtering
	unsafe_vector<bool> column_is_dropped;
};

enum class VectorPrepareState : uint8_t {
	//! No vector is currently prepared for processing
	NONE,
	//! A vector is prepared for processing
	PREPARED,
	//! A vector is prepared and its I/O has been registered
	IO_REGISTERED
};

//! Worker-owned scratch and the ordered scan columns exposed by a projected persistent scan.
class ProjectedScanColumns {
public:
	ProjectedScanColumns(ClientContext &context, const vector<LogicalType> &types, const vector<idx_t> &column_ids);

	DataChunk scratch;
	const vector<idx_t> &column_ids;

public:
	bool ReturnsColumn(idx_t scan_index) const {
		return returned[scan_index];
	}
	bool NeedsFullValidation() const {
		return needs_full_validation;
	}

private:
	vector<bool> returned;
	bool needs_full_validation = false;
};

//! Eligibility state of one vector, computed by RowGroup::PrepareScan and consumed by ProcessPreparedScan
struct PreparedScanVector {
	PreparedScanVector();

	//! The prepare state of the current vector
	VectorPrepareState prepare_state = VectorPrepareState::NONE;
	//! The number of rows in the prepared vector
	idx_t max_count = 0;
	//! The number of rows visible to the transaction (held in CollectionScanState::valid_sel)
	idx_t visible_count = 0;
	//! Whether the prepared vector has a system sample selection
	bool has_sample_selection = false;
	//! The number of sampled rows (held in sample_sel)
	idx_t sample_count = 0;
	//! The system sample selection
	SelectionVector sample_sel;

	void Reset();
};

//! An unordered native scan range with its tree and exact row-group payload kept alive.
class RowGroupScanAssignment {
	friend class CollectionScanState;

public:
	idx_t RowCount() const;

private:
	//! The context the scan runs in; not part of the assignment itself
	mutable optional_ptr<Context> context;
	shared_ptr<RowGroupSegmentTree> row_groups;
	optional_ptr<SegmentNode<RowGroup>> row_group;
	shared_ptr<RowGroup> pinned_row_group;
	idx_t vector_index = 0;
	idx_t max_row_group_row = 0;
};

enum class TableScanSource { PERSISTENT, TRANSACTION_LOCAL };

//! A claimed table range with its source recorded by the storage claim.
struct TableScanAssignment {
	TableScanAssignment() = default;
	TableScanAssignment(const CollectionScanState &scan_state, TableScanSource source);

	RowGroupScanAssignment row_group;
	TableScanSource source = TableScanSource::PERSISTENT;
};

class CollectionScanState {
public:
	explicit CollectionScanState(TableScanState &parent_p);
	//! The context for this scan
	optional_ptr<Context> context;
	//! The vector index within the row_group
	idx_t vector_index;
	//! The maximum row within the row group
	idx_t max_row_group_row;
	//! Child column scans
	unsafe_vector<ColumnScanState> column_scans;
	//! Row group segment tree we are scanning
	shared_ptr<RowGroupSegmentTree> row_groups;
	//! The total maximum row index
	idx_t max_row;
	//! The current batch index
	idx_t batch_index;
	//! The row_number base for the current batch (number of committed rows before this batch)
	//! Only set when the row_number virtual column is being scanned
	optional_idx row_number_base;
	//! The valid selection
	SelectionVector valid_sel;
	//! Reusable visibility buffer when the previous scan output still holds valid_sel.
	SelectionVector spare_valid_sel;
	//! The currently prepared vector (see RowGroup::PrepareScan)
	PreparedScanVector prepared_vector;
	//! Whether scan I/O for the current row group assignment has been registered
	bool assignment_io_registered = false;
	//! Whether the column scans of the current assignment still have to be initialized
	bool column_scans_pending = false;

	//! The amount of tuples considered by a scan, before applying filters
	idx_t rows_scanned = 0;

	//! Optional state for custom row group ordering
	unique_ptr<RowGroupReorderer> reorderer;
	//! The flat vectors that receive the rows a filter keeps when the scan compacts filtered columns
	DataChunk filter_compaction;
	vector<bool> compacted_columns;
	//! The vector scanned last, whose deferred columns no consumer has read yet (see RowGroup::ReadDeferredColumns)
	struct DeferredVector {
		optional_ptr<RowGroup> row_group;
		idx_t vector_index = 0;
		//! The rows of the vector in storage
		idx_t vector_count = 0;
		//! The rows of the chunk the scan returned: the vector's rows, or the ones `rows` selects
		idx_t count = 0;
		//! The vector's rows the scan's own filters and deletes kept, when it kept fewer than all
		SelectionVector rows;
		bool selects_rows = false;
		//! The vector's rows a consumer reads: its selection of the chunk's rows through `rows`
		SelectionVector read_rows;
		//! Per chunk row, the dense entry a string column read for a consumer's rows shows (see ReadDeferredColumns)
		SelectionVector string_rows;
		vector<idx_t> columns;
	} deferred;
	//! Receives the selected rows of the deferred columns before they move to the rows' positions
	DataChunk deferred_selection;
	//! Receives the deferred string columns read whole; the consumer's chunk references them
	DataChunk deferred_whole;
	//! Per deferred string column, a vector of empty strings an unread column references (see DeferColumn)
	vector<unique_ptr<Vector>> unread_strings;
	//! Per column: whether reading only a consumer's selected rows costs less than reading the vector whole. The
	//! cost depends on the column's encoding, so the first reads time both ways in turn. A column whose whole read
	//! comes out as a dictionary is no longer deferred: its consumers work per dictionary entry rather than per row,
	//! which no read of single rows keeps. A column only tests read stays deferred: a test of few rows costs little
	struct DeferredColumnReads {
		static constexpr idx_t TIMED_READS = 16;

		idx_t timed = 0;
		//! The time of each timed read: the selected reads at even positions, the whole ones at odd positions
		int64_t nanos[TIMED_READS];
		//! Once decided: whether the median selected read was faster than the median whole one
		bool reads_selected = false;
		bool reads_dictionary = false;

		bool Decided() const {
			return timed >= TIMED_READS;
		}
		bool ReadsSelected() const {
			return Decided() ? reads_selected : timed % 2 == 0;
		}
	};
	vector<DeferredColumnReads> deferred_reads;
	//! Keeps the transaction-local storage that is scanned alive (it can be replaced by an ALTER meanwhile)
	shared_ptr<LocalTableStorage> local_storage;
	//! Keeps the transaction-local row groups from being replaced while they are scanned
	StorageLockKey local_row_groups_lock;

public:
	void Initialize(Context &context_p, const vector<LogicalType> &types);
	bool CanFilterBeforeFetch(UpdateScanType update_type) const;
	const vector<StorageIndex> &GetColumnIds();
	ScanFilterInfo &GetFilterInfo();
	//! TableScanState::ReadsNatively
	bool ReadsNatively() const;
	//! Takes up the parent's current filters inside a row group
	void ReloadFilters();
	//! Records the vector whose columns the scan deferred, and the rows it kept of it (every row without a selection)
	void SetDeferredVector(RowGroup &group, idx_t vector_count, idx_t count, optional_ptr<const SelectionVector> rows);
	ScanSamplingInfo &GetSamplingInfo();
	RandomEngine &GetRandomEngine();
	TableScanOptions &GetOptions();
	optional_ptr<SegmentNode<RowGroup>> GetRowGroup() const;
	void SetRowGroup(optional_ptr<SegmentNode<RowGroup>> row_group);
	optional_ptr<SegmentNode<RowGroup>> GetNextRowGroup(SegmentNode<RowGroup> &row_group) const;
	optional_ptr<SegmentNode<RowGroup>> GetNextRowGroup(SegmentLock &l, SegmentNode<RowGroup> &row_group) const;
	optional_ptr<SegmentNode<RowGroup>> GetRootSegment() const;
	bool Scan(DuckTransaction &transaction, DataChunk &result);
	bool Scan(ScanOptions options, DataChunk &result, optional_ptr<SegmentLock> l = nullptr);
	bool Scan(DataChunk &result, TableScanType type, optional_ptr<SegmentLock> l = nullptr);
	//! Prepares the next eligible vector, collecting its I/O tasks, or the remaining assignment's when registering it
	bool PrepareScanIO(DuckTransaction &transaction, vector<unique_ptr<AsyncTask>> &tasks,
	                   bool register_assignment = false);
	//! Rows of the assignment left to scan from the current vector onwards
	idx_t RemainingAssignmentRows() const;
	//! Initializes the column scans a claim deferred
	void InitializeColumnScans();
	//! Initializes a claimed range using its pinned payload, which may predate a checkpoint.
	bool InitializeRowGroupScan(SegmentNode<RowGroup> &node, shared_ptr<RowGroup> payload, idx_t vector_offset,
	                            idx_t end_row);
	//! Captures an unprepared assignment without transferring decoding or filter state.
	RowGroupScanAssignment GetAssignment() const;
	//! Starts the assignment in this worker's scan state, rechecking its current filters.
	bool SetAssignment(const RowGroupScanAssignment &assignment);
	//! Whether this projection supports metadata-only assignment block discovery.
	static bool SupportsAssignmentBlockDiscovery(const vector<StorageIndex> &column_ids,
	                                             const vector<LogicalType> &types);
	//! Collects assignment block handles and optionally prepares prefetch tasks.
	void PrepareAssignmentBlocks(PrefetchState &blocks, vector<unique_ptr<AsyncTask>> &tasks, bool prefetch);
	//! Processes the vector prepared by PrepareScanIO
	void ProcessPreparedScan(DuckTransaction &transaction, DataChunk &result,
	                         optional_ptr<ProjectedScanColumns> projection = nullptr);
	//! Drops the prepared row group and returns false when the current filters prune it
	bool RecheckPreparedRowGroup();
	//! Releases the row group and the blocks the column scans pin, the next assignment initializes them again
	void ReleasePins();

private:
	//! Registers the remaining assignment's scan I/O, returning the async tasks that execute it
	vector<unique_ptr<AsyncTask>> RegisterAssignmentIO();
	//! Hands the column scans the string tests of the parent's current filters
	void LoadStringTests();

private:
	//! The projection allows a row predicate to run before fetching the remaining columns.
	bool projection_filters_before_fetch = false;
	//! The segment node is the traversal cursor, while the shared pointer pins its replaceable payload
	optional_ptr<SegmentNode<RowGroup>> row_group;
	shared_ptr<RowGroup> pinned_row_group;
	TableScanState &parent;
	//! The random engine for system sampling
	unique_ptr<RandomEngine> random;
};

struct ScanSamplingInfo {
	//! Whether or not to do a system sample during scanning
	bool do_system_sample = false;
	//! The sampling rate to use (for percentage-based sampling)
	double sample_rate;
	//! The seeded phase used for row-count based systematic sampling
	double sample_phase = 0;
	//! Whether the sampling is row-count based or percentage-based
	bool is_percentage = false;
	//! Target number of rows to sample (for row-count based sampling)
	idx_t target_sample_rows = 0;
};

struct TableScanOptions {
	//! Read the rows of scans through the fetch by row id instead of scanning them
	bool force_fetch_row = false;
	//! A vector whose filters keep fewer rows than this has the kept rows of each fixed-width filtered column copied
	//! into a flat vector instead of the scanned vector being sliced, for a consumer that copies so small a vector
	//! anyway: a slice allocates a dictionary that is freed again when the chunk is reset. A vector keeping more is
	//! sliced, every column through the one selection
	idx_t compact_filtered_vectors_below = 0;
	//! The columns a consumer reads only for the rows it selects: a vector read whole without deleted rows leaves
	//! them unread, for the consumer to read (TableScanState::ReadDeferredColumns) before the next scan
	vector<bool> deferred_columns;
	//! Optional transaction for merging updates in ColumnData::ScanCount
	optional_ptr<const TransactionData> scan_transaction;
};

class TableScanState {
public:
	TableScanState();
	~TableScanState();

	//! The underlying table scan state
	CollectionScanState table_state;
	//! Transaction-local scan state
	CollectionScanState local_state;
	//! Options for scanning
	TableScanOptions options;
	//! The filters of the scan's own reads
	ScanFilterInfo filters;
	//! Sampling info
	ScanSamplingInfo sampling_info;

public:
	void Initialize(vector<StorageIndex> column_ids, optional_ptr<ClientContext> context = nullptr,
	                optional_ptr<TableFilterSet> table_filters = nullptr,
	                optional_ptr<SampleOptions> table_sampling = nullptr, idx_t estimated_table_row_count = 0);
	void Initialize(TableScanInput input, optional_ptr<ClientContext> context = nullptr,
	                optional_ptr<SampleOptions> table_sampling = nullptr, idx_t estimated_table_row_count = 0);

	const vector<StorageIndex> &GetColumnIds();

	//! The filters of the vectors the scan reads now
	ScanFilterInfo &GetFilterInfo();
	//! Lets the scan read vectors natively too: through these filters over the same columns, with every column read
	//! and holding its own values, whatever the scan's own reads leave to their consumer
	ScanFilterInfo &InitializeNativeReads(TableScanInput input, ClientContext &context);
	//! Whether an assignment is being scanned
	bool HasRowGroup() const {
		return table_state.GetRowGroup() || local_state.GetRowGroup();
	}
	bool SupportsNativeReads() const {
		return native_filters != nullptr;
	}
	//! Whether the next vectors are read natively; may change from vector to vector
	void SetReadsNatively(bool native);
	bool ReadsNatively() const {
		return reads_natively;
	}

	ScanSamplingInfo &GetSamplingInfo();
	//! Whether the chunk the scan returned last left deferred columns unread
	bool HasDeferredColumns() const;
	const vector<idx_t> &DeferredColumns() const;
	//! Reads the deferred columns of the chunk the scan returned last, for the selected rows (every row without a
	//! selection), into the rows' positions
	void ReadDeferredColumns(TransactionData transaction, DataChunk &chunk, optional_ptr<const SelectionVector> sel,
	                         idx_t count);
	//! Reads the deferred columns of the chunk the scan returned last, for the selected rows, into the first rows of
	//! the same columns of `target`
	void GatherDeferredColumns(TransactionData transaction, DataChunk &target, const SelectionVector &sel, idx_t count);
	//! Initializes the column scans a claim deferred, for whichever collection holds the assignment
	void InitializeColumnScans();
	//! Rows scanned from persistent and transaction-local storage
	idx_t RowsScanned() const;
	//! Starts a captured assignment in its source and releases the inactive collection's pins
	bool StartAssignment(const TableScanAssignment &assignment, bool prefetch_attempted);
	//! Releases what the scans of both storages pin, for a state that is kept around between assignments
	void ReleasePins();

private:
	//! The column identifiers of the scan
	vector<StorageIndex> column_ids;
	//! The filters of native reads
	unique_ptr<ScanFilterInfo> native_filters;
	bool reads_natively = false;
};

//! How workers claim assignments from a collection.
enum class ParallelScanClaimMode { LOCKED, ATOMIC };

struct ParallelCollectionScanState {
	ParallelCollectionScanState();
	void AssignRowGroup(optional_ptr<SegmentNode<RowGroup>> row_group);
	optional_ptr<SegmentNode<RowGroup>> GetRootSegment(RowGroupSegmentTree &row_groups) const;
	optional_ptr<SegmentNode<RowGroup>> GetNextRowGroup(RowGroupSegmentTree &row_groups,
	                                                    SegmentNode<RowGroup> &row_group) const;

	//! The row group collection we are scanning
	RowGroupCollection *collection;
	shared_ptr<RowGroupSegmentTree> row_groups;
	optional_ptr<SegmentNode<RowGroup>> current_row_group;
	idx_t vector_index;
	idx_t max_row;
	idx_t batch_index;
	//! Rows of assignments that were skipped entirely (e.g. by zonemaps) without being handed out
	atomic<idx_t> skipped_rows;
	optional_idx row_number_base;
	mutex lock;
	//! Fixed during initialization; ordered, partitioned and row-number scans require LOCKED.
	ParallelScanClaimMode claim_mode = ParallelScanClaimMode::LOCKED;
	//! Each atomic ticket owns one entry of claim_nodes.
	PaddedAtomic<idx_t> claim_index {0};
	//! Immutable after initialization; row_groups keeps the referenced nodes alive.
	vector<reference<SegmentNode<RowGroup>>> claim_nodes;

	//! Optional state for custom row group ordering
	unique_ptr<RowGroupReorderer> reorderer;
	//! Subset of partition indices to scan, if null, scan all
	optional_ptr<const unordered_set<idx_t>> partitions_to_scan;

	//! Whether this row group should be scanned
	bool ShouldScanPartition(SegmentNode<RowGroup> &row_group) const {
		return !partitions_to_scan || partitions_to_scan->count(row_group.GetIndex()) > 0;
	}
};

struct ParallelTableScanState {
	//! Parallel scan state for the table
	ParallelCollectionScanState scan_state;
	//! Parallel scan state for the transaction-local state
	ParallelCollectionScanState local_state;
};

struct PrefetchState {
	~PrefetchState();

	void AddBlock(shared_ptr<BlockHandle> block);
	optional_idx GetCachedShard(BlockAllocator &allocator);

	vector<shared_ptr<BlockHandle>> blocks;
};

class CreateIndexScanState : public TableScanState {
public:
	shared_ptr<RowGroupSegmentTree> row_groups;
	vector<StorageLockKey> locks;
	unique_lock<mutex> append_lock;
	SegmentLock segment_lock;
};

} // namespace duckdb
