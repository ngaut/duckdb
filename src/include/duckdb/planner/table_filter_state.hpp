//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/planner/table_filter_state.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/unordered_map.hpp"
#include "duckdb/common/types/selection_vector.hpp"
#include "duckdb/planner/table_filter.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/common/optional.hpp"
#include "duckdb/common/optional_idx.hpp"

namespace duckdb {

struct PrefixRangeFunctionData;
struct BloomFilterFunctionData;
struct UnifiedVectorFormat;
class Vector;
struct TableFilterState;

struct TableFilterCacheIdentity {
	bool valid = true;
};

class TableFilterCache {
public:
	virtual ~TableFilterCache() = default;

	bool IsValidFor(const TableFilterState &state) const;
	void Filter(const SelectionVector &value_indices, SelectionVector &sel, idx_t &count);
	//! Apply a cache built on dictionary->data. On a nonempty result, sel indexes the original input rows.
	//! Only those positions may be read. With zero surviving rows, result is untouched.
	void FilterDictionary(const buffer_ptr<DictionaryEntry> &dictionary, const SelectionVector &value_indices,
	                      idx_t input_row_count, Vector &result, SelectionVector &sel, idx_t &selected_count);
	void FilterConstant(idx_t value_index, idx_t &count);
	//! Selection indexes runs; row_counts supplies the logical row weight of each run.
	void FilterRuns(const SelectionVector &value_indices, array_ptr<const idx_t> row_counts, SelectionVector &sel,
	                idx_t &count);
	bool CanSkipAll() const;
	//! Whether this batch can be filtered without reading value indices. Does not advance adaptive feedback.
	bool CanAcceptAll() const;
	//! Borrow a pure root mask while the cache and its filter state remain alive.
	optional<array_ptr<const bool>> GetPureMask() const;

protected:
	virtual optional<array_ptr<const bool>> GetPureMaskInternal() const {
		return {};
	}
	virtual bool CanAcceptAllInternal() const {
		return false;
	}
	virtual bool CanSkipAllInternal() const {
		return false;
	}
	virtual void FilterInternal(const SelectionVector &value_indices, SelectionVector &sel, idx_t &count) = 0;
	virtual void FilterConstantInternal(idx_t value_index, idx_t &count) = 0;
	virtual void FilterRunsInternal(const SelectionVector &value_indices, array_ptr<const idx_t> row_counts,
	                                SelectionVector &sel, idx_t &count) = 0;

private:
	friend struct TableFilterState;
	//! Set only when an immutable predicate selects exactly one dictionary entry and that entry is non-NULL.
	optional_idx single_matching_value_index;
	shared_ptr<TableFilterCacheIdentity> identity;
};

//! Tells the FSST-compressed strings that pass a table filter from those that do not, without decompressing them. A
//! compressed string is a sequence of one-byte codes: code 255 is followed by one literal byte, any other code stands
//! for the bytes of its symbol in the segment's symbol table
class DUCKDB_API CompressedStringMatcher {
public:
	virtual ~CompressedStringMatcher();

	//! Sets matches[i] to whether the i-th of `count` non-NULL strings, stored back to back from `codes` with the given
	//! compressed lengths, passes the filter
	virtual void Match(const_data_ptr_t codes, const uint32_t *lengths, idx_t count, bool *matches) const = 0;
};

//! The tests that are all a scan's consumer reads a string column for, which the scan may then answer itself: in place
//! of a row's string it returns any string of the column every test decides the same way (a NULL stays NULL)
class DUCKDB_API ColumnStringTests {
public:
	static constexpr idx_t MAX_TESTS = 4;

	virtual ~ColumnStringTests();

	//! A matcher (TableFilterKernelState::CreateFSSTMatcher) for each of the tests, at most MAX_TESTS; none when a test
	//! needs the strings decompressed
	virtual vector<unique_ptr<CompressedStringMatcher>> CreateFSSTMatchers(const uint8_t *symbol_lengths,
	                                                                       const uint64_t *symbols) const = 0;
};

//! Backend-neutral executable selection state for one immutable table filter.
//! The storage scan owns invocation and selection semantics; an accelerator
//! backend only supplies the predicate implementation.
class DUCKDB_API TableFilterKernelState {
public:
	virtual ~TableFilterKernelState();

	//! Returns true when the kernel executed. A false result asks the storage
	//! scan to use its canonical ExpressionExecutor fallback.
	virtual bool TrySelect(Vector &vector, UnifiedVectorFormat &format, SelectionVector &selection, idx_t scan_count,
	                       idx_t &approved_tuple_count) = 0;
	//! A matcher for the strings an FSST symbol table compresses (symbol_lengths[code] bytes of symbols[code], little
	//! endian, for the codes below 255), or nullptr when the kernel needs the strings decompressed
	virtual unique_ptr<CompressedStringMatcher> CreateFSSTMatcher(const uint8_t *symbol_lengths,
	                                                              const uint64_t *symbols) const;
};

//! Query-plan-owned provider for thread-local table-filter kernels.
class DUCKDB_API TableFilterKernelProvider {
public:
	virtual ~TableFilterKernelProvider();

	virtual bool HasTableFilterKernels() const;
	virtual bool HasTableFilterKernel(idx_t filter_index) const;
	virtual unique_ptr<TableFilterKernelState> CreateTableFilterKernelState(idx_t filter_index) const;
	//! The tests the scan column is read for, or nullptr when its strings are read otherwise. They live as long as the
	//! provider
	virtual optional_ptr<const ColumnStringTests> GetColumnStringTests(idx_t scan_column) const;
};

enum class SelectivityOptionalFilterType : uint8_t;

//! Thread-local policy that pauses an optional filter while it rejects too few rows.
struct FilterSelectivityState {
	enum class Status : uint8_t { ACTIVE, PAUSED_DUE_TO_HIGH_SELECTIVITY };

	FilterSelectivityState(idx_t n_vectors_to_check, float selectivity_threshold);

	//! The policy of the join filters of a type
	static FilterSelectivityState Create(SelectivityOptionalFilterType type);

	void Update(idx_t accepted, idx_t processed);
	bool IsActive() const;
	double GetSelectivity() const;
	//! Whether a filter that kept `accepted` of `processed` rows is worth a selection: one that keeps nearly every row
	//! of an optional filter is dropped, so later columns and operators read the rows whole
	bool KeepsSelection(idx_t accepted, idx_t processed) const;

	const idx_t n_vectors_to_check;
	const float selectivity_threshold;
	idx_t tuples_accepted;
	idx_t tuples_processed;
	idx_t vectors_processed;
	Status status;
	idx_t pause_multiplier;
};

//! The selectivity states of one scan's filter expression, one per filter whose policy may pause it: whichever path
//! evaluates the filter, a cached dictionary, a storage codec or an executor, learns from the rows of all of them
class FilterSelectivityStates {
public:
	//! The state of the filter whose bind data sets the policy
	shared_ptr<FilterSelectivityState> Get(const FunctionData &filter, idx_t n_vectors_to_check,
	                                       float selectivity_threshold);

private:
	unordered_map<const FunctionData *, shared_ptr<FilterSelectivityState>> states;
};

//! The buffer a filter writes its selection to. A returned dictionary may still reference the last selection, so a
//! buffer in use is left alone and another one written
class FilterSelectionBuffer {
public:
	SelectionVector &Prepare(idx_t count);

private:
	SelectionVector output;
	SelectionVector spare;
};

enum class FastInternalFilterOperationType : uint8_t { SIGNED_NUMERIC_RANGE, PREFIX_RANGE, BLOOM_FILTER };

//! One analyzed operation in a fully supported internal expression filter. The
//! expression tree is immutable for the lifetime of the state, so retaining the
//! bound function data avoids rediscovering the same shape for every vector.
struct FastInternalFilterOperation {
	FastInternalFilterOperationType type;

	bool range_empty = false;
	bool range_has_lower = false;
	bool range_has_upper = false;
	int64_t range_lower = 0;
	int64_t range_upper = 0;
	optional_ptr<const PrefixRangeFunctionData> prefix_range_data;
	//! Whether the prefix range reads its key through integral casts of the column: column values within
	//! [prefix_range_key_lower, prefix_range_key_upper] keep their value through every cast, the others become NULL
	//! keys
	bool prefix_range_key_casts = false;
	hugeint_t prefix_range_key_lower;
	hugeint_t prefix_range_key_upper;
	optional_ptr<const BloomFilterFunctionData> bloom_filter_data;
	shared_ptr<FilterSelectivityState> selectivity;
};

//! Immutable storage-scan dispatch derived from the analyzed filter operations.
//! ExpressionFilterState has the same thread-local lifetime as the immutable
//! table filter, so compression functions can consume this without rebinding
//! fusion invariants for every vector.
struct FastInternalFilterScanPlan {
	//! Number of leading operations a compression codec may fuse into one decode pass: the primary operation plus
	//! the signed-range operations that directly follow it (only when the primary has no selectivity policy).
	idx_t primary_operation_count = 0;
};

//! Upstream vectorized fast path for a table filter expression (comparisons, bloom/prefix-range filters, optional
//! wrappers and their conjunctions).
struct ExpressionFilterExecutor {
	virtual ~ExpressionFilterExecutor() = default;

	static unique_ptr<ExpressionFilterExecutor> TryCreate(const Expression &expression);
	//! An executor whose filters share their selectivity through states
	static unique_ptr<ExpressionFilterExecutor> TryCreate(const Expression &expression,
	                                                      FilterSelectivityStates &states);

	virtual idx_t FilterSelection(SelectionVector &sel, Vector &vector, idx_t scan_count,
	                              idx_t &approved_tuple_count) = 0;
	virtual bool CanCache() const {
		return false;
	}
	virtual unique_ptr<TableFilterCache> CreateCache(Vector &values, idx_t count);
};

//! Thread-local state for executing a table filter
struct TableFilterState {
public:
	TableFilterState() = default;
	TableFilterState(const TableFilterState &) = delete;
	TableFilterState &operator=(const TableFilterState &) = delete;
	virtual ~TableFilterState();

public:
	static unique_ptr<TableFilterState> Initialize(ClientContext &context, const TableFilter &filter);
	unique_ptr<TableFilterCache> CreateCache(Vector &values, idx_t count);

	//! Whether a pure cache plan is available for this filter.
	bool can_cache = false;
	//! Whether evaluating the filter can raise an error
	bool can_throw = false;

public:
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

private:
	friend class TableFilterCache;
	shared_ptr<TableFilterCacheIdentity> cache_identity;
};

struct ExpressionFilterState : public TableFilterState {
public:
	ExpressionFilterState(Context &context, const Expression &expression);
	//! The state of a part of an expression whose selectivity states it shares
	ExpressionFilterState(Context &context, const Expression &expression, shared_ptr<FilterSelectivityStates> states);
	~ExpressionFilterState() override;

	Context &GetContext() {
		D_ASSERT(executor);
		return executor->GetContext();
	}

	//! The filter expression this state evaluates. It is owned by the immutable table filter, which outlives the
	//! thread-local state (the executor references it as well).
	const Expression &expression;
	bool TryFilterDictionary(SelectionVector &sel, Vector &vector, idx_t &approved_tuple_count);

	shared_ptr<FilterSelectivityStates> selectivity_states;
	unique_ptr<ExpressionExecutor> executor;
	unique_ptr<ExpressionFilterExecutor> fast_executor;
	unique_ptr<TableFilterKernelState> kernel;
	//! The scan does not return the filtered column: its values are read only to evaluate this filter
	bool values_unread = false;
	//! The scan keeps no vector of the filtered column either: the filter only selects rows, and writes no values
	bool values_dropped = false;

	bool fast_internal_filter_initialized = false;
	bool fast_internal_filter_supported = false;
	PhysicalType fast_internal_filter_type = PhysicalType::INVALID;
	vector<FastInternalFilterOperation> fast_internal_filter_operations;
	FastInternalFilterScanPlan fast_internal_filter_scan_plan;
	//! The conjuncts of the expression that are no fast operation
	vector<unique_ptr<ExpressionFilterState>> fast_internal_filter_residuals;

	bool fast_signed_numeric_range_filter_initialized = false;
	bool fast_signed_numeric_range_filter_supported = false;
	bool fast_signed_numeric_range_filter_always_false = false;
	bool fast_signed_numeric_range_has_lower = false;
	bool fast_signed_numeric_range_has_upper = false;
	int64_t fast_signed_numeric_range_lower = 0;
	int64_t fast_signed_numeric_range_upper = 0;
	PhysicalType fast_signed_numeric_range_type = PhysicalType::INVALID;

	bool constant_filter_null_effect_initialized = false;
	bool constant_filter_filters_nulls = false;
	bool constant_filter_filters_valid_values = false;

	//! Output selection of the native fast paths and of the expression executor
	FilterSelectionBuffer output_sel;
	//! Positions local to the input selection (e.g. prefix-range lookups); never aliases the input selection.
	SelectionVector fast_filter_local_sel;
	bool can_cache_result = false;

private:
	string dictionary_id;
	//! Destroy before the executors, as adaptive caches reference their feedback state.
	unique_ptr<TableFilterCache> dictionary_cache;
};

} // namespace duckdb
