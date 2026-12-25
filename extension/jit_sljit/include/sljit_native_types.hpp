//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_native_types.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_loop_version.hpp"
#include "duckdb/execution/execution_hash_join_runtime.hpp"
#include "duckdb/common/bswap.hpp"
#include "duckdb/common/types/hugeint.hpp"
#include "duckdb/common/types/string_type.hpp"
#include "duckdb/common/types/uhugeint.hpp"
#include "duckdb/common/vector/unified_vector_format.hpp"
#include "duckdb/execution/execution_expression_ir.hpp"

#include <algorithm>

namespace duckdb {

class Vector;

enum class SljitNativeIntegerBinaryOp : uint8_t { ADD, SUBTRACT, MULTIPLY };
enum class SljitNativeIntegerCompareOp : uint8_t {
	EQUAL,
	NOT_EQUAL,
	LESS_THAN,
	GREATER_THAN,
	LESS_THAN_OR_EQUAL,
	GREATER_THAN_OR_EQUAL
};
//! The operator that compares the operands in swapped order alike: `a op b` holds exactly when `b flip(op) a` does
inline SljitNativeIntegerCompareOp FlipNativeIntegerCompareOp(SljitNativeIntegerCompareOp op) {
	switch (op) {
	case SljitNativeIntegerCompareOp::LESS_THAN:
		return SljitNativeIntegerCompareOp::GREATER_THAN;
	case SljitNativeIntegerCompareOp::GREATER_THAN:
		return SljitNativeIntegerCompareOp::LESS_THAN;
	case SljitNativeIntegerCompareOp::LESS_THAN_OR_EQUAL:
		return SljitNativeIntegerCompareOp::GREATER_THAN_OR_EQUAL;
	case SljitNativeIntegerCompareOp::GREATER_THAN_OR_EQUAL:
		return SljitNativeIntegerCompareOp::LESS_THAN_OR_EQUAL;
	default:
		return op;
	}
}
enum class SljitNativeIntegerKind : uint8_t {
	INT8,
	UINT8,
	UINT16,
	UINT32,
	UINT64,
	INT32,
	INT64,
	DECIMAL64,
	DATE,
	INT16
};
enum class SljitNativeSignedIntegerWidth : uint8_t { INT8, INT16, INT32, INT64 };
enum class SljitNativeHashJoinKeyKind : uint8_t {
	INT8,
	INT16,
	INT32,
	INT64,
	INT128,
	UINT8,
	UINT16,
	UINT32,
	UINT64,
	UINT128,
	FLOAT,
	DOUBLE,
	STRING
};

static inline bool SljitSignedAffineGroupPhysicalType(PhysicalType type) {
	switch (type) {
	case PhysicalType::INT8:
	case PhysicalType::INT16:
	case PhysicalType::INT32:
	case PhysicalType::INT64:
		return true;
	default:
		return false;
	}
}

static inline bool SljitTryGetHashJoinKeyKind(PhysicalType physical_type, SljitNativeHashJoinKeyKind &kind) {
	switch (physical_type) {
	case PhysicalType::BOOL:
	case PhysicalType::UINT8:
		kind = SljitNativeHashJoinKeyKind::UINT8;
		return true;
	case PhysicalType::INT8:
		kind = SljitNativeHashJoinKeyKind::INT8;
		return true;
	case PhysicalType::UINT16:
		kind = SljitNativeHashJoinKeyKind::UINT16;
		return true;
	case PhysicalType::INT16:
		kind = SljitNativeHashJoinKeyKind::INT16;
		return true;
	case PhysicalType::UINT32:
		kind = SljitNativeHashJoinKeyKind::UINT32;
		return true;
	case PhysicalType::INT32:
		kind = SljitNativeHashJoinKeyKind::INT32;
		return true;
	case PhysicalType::UINT64:
		kind = SljitNativeHashJoinKeyKind::UINT64;
		return true;
	case PhysicalType::INT64:
		kind = SljitNativeHashJoinKeyKind::INT64;
		return true;
	case PhysicalType::UINT128:
		kind = SljitNativeHashJoinKeyKind::UINT128;
		return true;
	case PhysicalType::INT128:
		kind = SljitNativeHashJoinKeyKind::INT128;
		return true;
	case PhysicalType::FLOAT:
		kind = SljitNativeHashJoinKeyKind::FLOAT;
		return true;
	case PhysicalType::DOUBLE:
		kind = SljitNativeHashJoinKeyKind::DOUBLE;
		return true;
	case PhysicalType::VARCHAR:
		// generated string hashing mixes the inline bytes as little-endian words, as DuckDB's Hash(string_t) does
		kind = SljitNativeHashJoinKeyKind::STRING;
		return !DUCKDB_IS_BIG_ENDIAN;
	default:
		return false;
	}
}

static inline bool SljitTryGetHashJoinKeyKind(const LogicalType &type, SljitNativeHashJoinKeyKind &kind) {
	return SljitTryGetHashJoinKeyKind(type.InternalType(), kind);
}

static inline bool SljitHashJoinKeyKindMatchesPhysicalType(SljitNativeHashJoinKeyKind key_kind,
                                                           PhysicalType physical_type) {
	SljitNativeHashJoinKeyKind physical_key_kind;
	return SljitTryGetHashJoinKeyKind(physical_type, physical_key_kind) && key_kind == physical_key_kind;
}

static inline bool SljitHashJoinKeyCanUseInt64SourceForInt32Key(idx_t key_idx, SljitNativeHashJoinKeyKind key_kind,
                                                                PhysicalType source_type) {
	return key_idx == 0 && key_kind == SljitNativeHashJoinKeyKind::INT32 && source_type == PhysicalType::INT64;
}

static inline bool SljitHashJoinKeyKindIs128(SljitNativeHashJoinKeyKind kind) {
	return kind == SljitNativeHashJoinKeyKind::INT128 || kind == SljitNativeHashJoinKeyKind::UINT128;
}

static inline bool SljitHashJoinKeyKindIsFloating(SljitNativeHashJoinKeyKind kind) {
	return kind == SljitNativeHashJoinKeyKind::FLOAT || kind == SljitNativeHashJoinKeyKind::DOUBLE;
}

//! Keys a generated match predicate can order: those that fit one register
static inline bool SljitHashJoinKeyKindSupportsMatchPredicate(SljitNativeHashJoinKeyKind kind) {
	return !SljitHashJoinKeyKindIs128(kind) && kind != SljitNativeHashJoinKeyKind::STRING;
}

template <class DISPATCH>
static bool SljitDispatchHashJoinKeyKind(SljitNativeHashJoinKeyKind kind, DISPATCH &dispatch) {
	switch (kind) {
	case SljitNativeHashJoinKeyKind::INT8:
		dispatch.template Execute<int8_t>();
		return true;
	case SljitNativeHashJoinKeyKind::INT16:
		dispatch.template Execute<int16_t>();
		return true;
	case SljitNativeHashJoinKeyKind::INT32:
		dispatch.template Execute<int32_t>();
		return true;
	case SljitNativeHashJoinKeyKind::INT64:
		dispatch.template Execute<int64_t>();
		return true;
	case SljitNativeHashJoinKeyKind::INT128:
		dispatch.template Execute<hugeint_t>();
		return true;
	case SljitNativeHashJoinKeyKind::UINT8:
		dispatch.template Execute<uint8_t>();
		return true;
	case SljitNativeHashJoinKeyKind::UINT16:
		dispatch.template Execute<uint16_t>();
		return true;
	case SljitNativeHashJoinKeyKind::UINT32:
		dispatch.template Execute<uint32_t>();
		return true;
	case SljitNativeHashJoinKeyKind::UINT64:
		dispatch.template Execute<uint64_t>();
		return true;
	case SljitNativeHashJoinKeyKind::UINT128:
		dispatch.template Execute<uhugeint_t>();
		return true;
	case SljitNativeHashJoinKeyKind::FLOAT:
		dispatch.template Execute<float>();
		return true;
	case SljitNativeHashJoinKeyKind::DOUBLE:
		dispatch.template Execute<double>();
		return true;
	case SljitNativeHashJoinKeyKind::STRING:
		dispatch.template Execute<string_t>();
		return true;
	default:
		return false;
	}
}

enum class SljitHashJoinProbeLayoutKind : int8_t {
	RUNTIME = -1,
	NO_CHAIN = 0,
	NO_CHAIN_SALT = 1,
	CHAIN_DIRECT = 2,
	CHAIN_DICTIONARY = 3,
	CHAIN_SALT_DIRECT = 4,
	CHAIN_SALT_DICTIONARY = 5
};

static inline SljitHashJoinProbeLayoutKind
SljitHashJoinProbeLayoutKindFromFlags(bool use_salt, bool chains_longer_than_one, bool dictionary_emission) {
	if (!chains_longer_than_one) {
		return use_salt ? SljitHashJoinProbeLayoutKind::NO_CHAIN_SALT : SljitHashJoinProbeLayoutKind::NO_CHAIN;
	}
	if (use_salt) {
		return dictionary_emission ? SljitHashJoinProbeLayoutKind::CHAIN_SALT_DICTIONARY
		                           : SljitHashJoinProbeLayoutKind::CHAIN_SALT_DIRECT;
	}
	return dictionary_emission ? SljitHashJoinProbeLayoutKind::CHAIN_DICTIONARY
	                           : SljitHashJoinProbeLayoutKind::CHAIN_DIRECT;
}

static inline bool SljitHashJoinProbeLayoutUsesSalt(SljitHashJoinProbeLayoutKind kind) {
	return kind == SljitHashJoinProbeLayoutKind::NO_CHAIN_SALT ||
	       kind == SljitHashJoinProbeLayoutKind::CHAIN_SALT_DIRECT ||
	       kind == SljitHashJoinProbeLayoutKind::CHAIN_SALT_DICTIONARY;
}

static inline bool SljitHashJoinProbeLayoutChainsLongerThanOne(SljitHashJoinProbeLayoutKind kind) {
	return kind == SljitHashJoinProbeLayoutKind::CHAIN_DIRECT ||
	       kind == SljitHashJoinProbeLayoutKind::CHAIN_DICTIONARY ||
	       kind == SljitHashJoinProbeLayoutKind::CHAIN_SALT_DIRECT ||
	       kind == SljitHashJoinProbeLayoutKind::CHAIN_SALT_DICTIONARY;
}

static inline bool SljitHashJoinProbeLayoutUsesDictionaryEmission(SljitHashJoinProbeLayoutKind kind) {
	return kind == SljitHashJoinProbeLayoutKind::CHAIN_DICTIONARY ||
	       kind == SljitHashJoinProbeLayoutKind::CHAIN_SALT_DICTIONARY;
}

struct SljitPerfectHashDictionaryGroupRuntime {
	idx_t *contributions = nullptr;
	sel_t *active_indices = nullptr;
	idx_t *active_count = nullptr;
};

struct SljitCastErrorIdentity {
	QueryLocation query_location;
	string source_alias;
	LogicalType source_type;
	LogicalType target_type;
};

//! Lowering moves the error identity into an execution-local slot before artifact construction.
struct SljitIntegerCastStep {
	LogicalType target_type;
	QueryLocation query_location;
	string source_alias;
	idx_t error_binding = DConstants::INVALID_INDEX;
	//! The planner proved the step keeps every value, so it cannot fail
	bool value_preserving = false;
};

//! The bound casts one native integer cast stands for, innermost first. Native code checks only the final range; when
//! that check fails, the chain replays the value through DuckDB's casts and raises the error of the step that fails.
struct SljitIntegerCastChain {
	LogicalType source_type;
	vector<SljitIntegerCastStep> steps;

	[[noreturn]] void ThrowCastError(int64_t source_value, const vector<SljitCastErrorIdentity> &errors) const;
};

class ExecutionRegionRuntime;
const vector<SljitCastErrorIdentity> &SljitCastErrorBindings(ExecutionRegionRuntime &runtime);

//! The cast error identities of the execution whose generated code runs on this thread: a typed tree's failing cast
//! raises its error with them. Each entry into an execution's generated code holds one scope.
class SljitCastErrorScope {
public:
	explicit SljitCastErrorScope(const vector<SljitCastErrorIdentity> &errors);
	~SljitCastErrorScope();
	SljitCastErrorScope(const SljitCastErrorScope &) = delete;
	SljitCastErrorScope &operator=(const SljitCastErrorScope &) = delete;

	static optional_ptr<const vector<SljitCastErrorIdentity>> Active();

private:
	optional_ptr<const vector<SljitCastErrorIdentity>> previous;
};

//! Cold error handling resolves the current query's identity; generated code retains no query metadata.
struct SljitBoundIntegerCastChain {
	optional_ptr<const SljitIntegerCastChain> chain;
	optional_ptr<ExecutionRegionRuntime> runtime;

	[[noreturn]] void ThrowCastError(int64_t source_value) const;
};

//! The checks DuckDB's operator applies to one integer operation: the hardware overflow flag and, for kinds whose
//! values are narrower than their registers (DECIMAL64, DATE), the result range.
struct SljitIntegerOverflowChecks {
	bool overflow = false;
	bool range = false;
	int64_t result_min = 0;
	int64_t result_max = 0;
	//! the operation subtracts a value from zero to negate it: DuckDB reports its overflow as a failed negation
	bool negation = false;
};

struct SljitNativeVectorInput {
	const_data_ptr_t source_data = nullptr;
	const_data_ptr_t right_source_data = nullptr;
	const_data_ptr_t *source_data_array = nullptr;
	const_data_ptr_t *right_source_data_array = nullptr;
	const_data_ptr_t *group_data_array = nullptr;
	SljitPerfectHashDictionaryGroupRuntime *perfect_hash_dictionary_groups = nullptr;
	data_ptr_t *result_data_array = nullptr;
	const sel_t *execute_sel = nullptr;
	const sel_t *source_sel = nullptr;
	const sel_t *right_source_sel = nullptr;
	const sel_t **source_sel_array = nullptr;
	const sel_t **right_source_sel_array = nullptr;
	const sel_t *source_common_sel = nullptr;
	const sel_t **group_sel_array = nullptr;
	const validity_t *source_validity = nullptr;
	const validity_t *right_source_validity = nullptr;
	const validity_t **source_validity_array = nullptr;
	const validity_t **right_source_validity_array = nullptr;
	const validity_t **group_validity_array = nullptr;
	//! per string comparison with a constant, the match of each entry of the dictionary its source is (nonzero when
	//! the entry equals the constant), or nullptr where the rows are compared one by one
	const uint8_t *const *string_matches = nullptr;
	int64_t constant = 0;
	data_ptr_t result_data = nullptr;
	Vector *result_vector = nullptr;
	validity_t *result_validity = nullptr;
	sel_t *true_sel = nullptr;
	sel_t *false_sel = nullptr;
	idx_t selected_count = 0;
	const char *error_message = nullptr;
	//! the value a failed cast saw, or the left operand of an overflowing integer operation
	int64_t overflow_value = 0;
	//! the right operand of an overflowing integer operation
	int64_t overflow_right_value = 0;
	//! per loop version, the kernel that ran this call's rows on it plus one (SljitLoopMark)
	uint8_t loop_versions[SLJIT_LOOP_VERSION_COUNT] = {};
	idx_t string_decompress_source_size = 0;
	idx_t active_source_index = 0;
	idx_t active_result_index = 0;
	idx_t count = 0;
	bool expression_tree_flat_no_selection = false;
	bool expression_tree_flat_all_valid = false;
	bool expression_tree_all_valid = false;
	//! No source has a selection of its own: every one reads the logical row, and no row is NULL
	bool expression_tree_logical_all_valid = false;
	// Perfect-hash group representation is independent from the payload expression representation above.
	bool perfect_hash_group_flat_all_valid = false;
	bool perfect_hash_group_all_valid = false;
	bool perfect_hash_inputs_flat_no_selection = false;
	bool perfect_hash_inputs_all_valid = false;
	bool group_selection_all_present = false;
	hugeint_t *aggregate_hugeint_value = nullptr;
	int64_t **aggregate_int64_values = nullptr;
	hugeint_t **aggregate_hugeint_values = nullptr;
	double **aggregate_double_values = nullptr;
	hugeint_t aggregate_local_hugeint;
	bool *aggregate_state_is_set = nullptr;
	bool **aggregate_state_is_sets = nullptr;
	idx_t **aggregate_row_counts = nullptr;
	const uintptr_t *aggregate_state_addresses = nullptr;
	const sel_t *aggregate_state_address_sel = nullptr;
	bool aggregate_state_addresses_by_loop_index = false;
	idx_t aggregate_state_offset = 0;
	idx_t aggregate_state_value_offset = 0;
	idx_t aggregate_state_is_set_offset = 0;
	//! The first group's aggregate states: a group's states lie its index times the tuple size past it
	data_ptr_t perfect_hash_state_base = nullptr;
	bool *perfect_hash_group_is_set = nullptr;
	idx_t perfect_hash_total_groups = 0;
	idx_t perfect_hash_tuple_size = 0;
	bool has_error = false;
	//! No source has a selection of its own: every one reads the logical row, which may be NULL. It sits in the
	//! padding before error: a field that moves the hot fields above costs the generated loops cycles
	bool expression_tree_logical_no_selection = false;
	std::exception_ptr error;
	//! Groups whose aggregate states the perfect-hash update marked set on the group's first touch
	bool *perfect_hash_group_states_marked = nullptr;
	//! With grouped state addresses some of which are null (groups not resolved yet), the update skips their rows and
	//! appends the rows' indexes here, for the caller to replay once it resolved them
	sel_t *aggregate_state_deferred_rows = nullptr;
	idx_t aggregate_state_deferred_row_count = 0;
	//! The batch's group keys repeat in runs, which rows a quarter batch apart leave: an update whose row order is
	//! invisible runs its rows in interleaved streams (EmitSljitRowStreams)
	bool keys_repeat = false;
	//! Consecutive rows that reach their states through aggregate_state_address_sel share them in runs, one run per
	//! state, and every address is resolved: the update carries a run's state in registers
	bool aggregate_state_address_runs = false;
	//! The perfect-hash update carries each run's states in registers: its keys repeat in runs, every key is a column
	//! or brought as one, and the payloads are flat
	bool perfect_hash_carries_runs = false;
	//! ... and no payload is NULL
	bool perfect_hash_run_payloads_valid = false;
};

struct SljitNativePrimitiveRunLaneInput {
	const_data_ptr_t payload_data = nullptr;
	const validity_t *payload_validity = nullptr;
	int64_t *output_int64_values = nullptr;
	hugeint_t *output_hugeint_values = nullptr;
	uint8_t *output_value_is_set = nullptr;
};

// Fixed-storage streaming ABI for generated consecutive-group run aggregation. The caller owns all buffers and may
// resume after flushing output by preserving input_offset and resetting output_count.
struct SljitNativePrimitiveRunInput {
	const_data_ptr_t group_data = nullptr;
	SljitNativePrimitiveRunLaneInput *lane_inputs = nullptr;

	// The tuned single-lane specialization binds these fields directly. Multi-lane
	// kernels use lane_inputs and share only output_row_counts across lanes.
	const_data_ptr_t payload_data = nullptr;
	const validity_t *payload_validity = nullptr;
	int64_t group_cast_constant = 0;
	data_ptr_t output_group_data = nullptr;
	int64_t *output_int64_values = nullptr;
	hugeint_t *output_hugeint_values = nullptr;
	uint8_t *output_value_is_set = nullptr;
	int64_t *output_shared_int64_values = nullptr;
	idx_t *output_shared_valid_counts = nullptr;
	idx_t *output_row_counts = nullptr;
	idx_t input_count = 0;
	idx_t input_offset = 0;
	idx_t output_count = 0;
	idx_t output_capacity = 0;
};

struct SljitNativePreaggregatedPrimitiveLaneInput {
	const int64_t *int64_values = nullptr;
	const hugeint_t *hugeint_values = nullptr;
	const uint8_t *value_is_set = nullptr;
	idx_t state_offset = 0;
};

// Backend-private ABI for publishing preaggregated primitive deltas into
// core-owned aggregate states. The address array and semantic state offsets are
// supplied by the core; generated code never observes hash-table row layout.
struct SljitNativePreaggregatedPrimitiveUpdateInput {
	const uintptr_t *addresses = nullptr;
	const sel_t *address_sel = nullptr;
	const sel_t *execute_sel = nullptr;
	const SljitNativePreaggregatedPrimitiveLaneInput *lane_inputs = nullptr;
	idx_t count = 0;
};

//! A chain probe's walk over the probe rows whose chains have build rows left. Each pass emits every listed row's
//! current build row and keeps, in place, the rows whose chains continue, so one pass's chain loads are independent.
struct SljitHashJoinChainWalk {
	//! the rows listed for the current pass
	idx_t count = 0;
	//! the current pass's next listed row
	idx_t position = 0;
	//! the rows the current pass kept for the next one
	idx_t kept = 0;
};

//! Which of two ways a thread runs a step whose cost the data decides: after its first batches warm the caches, the
//! next ones time both ways in turn (first, second, second, first, which cancels a cost that drifts as the thread
//! warms), and the second way runs the rest only where its median time per row came out clearly lower (by a quarter).
//! The first way is the one whose cost the data moves least: it runs the batches that are not timed, which a region
//! that measures its first chunks against DuckDB's operators reads its own cost from, and timings that come out about
//! even keep it
struct SljitTimedChoice {
	static constexpr idx_t WARM_BATCHES = 4;
	static constexpr idx_t TIMED_BATCHES = 16;

	bool Decided() const {
		return batches >= WARM_BATCHES + TIMED_BATCHES;
	}
	bool Timing() const {
		return batches >= WARM_BATCHES && !Decided();
	}
	bool RunsSecond() const {
		return Decided() ? second : Timing() && TimesSecond(batches - WARM_BATCHES);
	}
	//! A batch that is not timed only counts
	void Record(int64_t nanos, idx_t rows) {
		if (Timing()) {
			costs[batches - WARM_BATCHES] = rows == 0 ? 0 : nanos * 1024 / NumericCast<int64_t>(rows);
		}
		batches++;
		if (batches != WARM_BATCHES + TIMED_BATCHES) {
			return;
		}
		int64_t first_costs[TIMED_BATCHES / 2];
		int64_t second_costs[TIMED_BATCHES / 2];
		idx_t first_count = 0;
		idx_t second_count = 0;
		for (idx_t idx = 0; idx < TIMED_BATCHES; idx++) {
			if (TimesSecond(idx)) {
				second_costs[second_count++] = costs[idx];
			} else {
				first_costs[first_count++] = costs[idx];
			}
		}
		const auto middle = TIMED_BATCHES / 4;
		std::nth_element(first_costs, first_costs + middle, first_costs + TIMED_BATCHES / 2);
		std::nth_element(second_costs, second_costs + middle, second_costs + TIMED_BATCHES / 2);
		second = second_costs[middle] * 4 < first_costs[middle] * 3;
	}

private:
	static bool TimesSecond(idx_t timed_batch) {
		return timed_batch % 4 == 1 || timed_batch % 4 == 2;
	}

	idx_t batches = 0;
	//! per timed batch, nanoseconds per 1024 rows
	int64_t costs[TIMED_BATCHES];
	bool second = false;
};

//! Whether a probe's bloom filter rejects enough rows to pay for testing them, decided by the share of its rows the
//! last chunk that tested the filter rejected: below one row in eight, testing a row costs more than the probes the
//! rejected rows save, and the probe tests one chunk in sixteen, which keeps the verdict current
struct SljitHashJoinBloomFilterVerdict {
	static constexpr idx_t REJECTED_SHARE_DIVISOR = 8;
	static constexpr idx_t RETEST_PERIOD = 16;

	//! whether the probe's next chunk tests the bloom filter
	bool TestsNextChunk() {
		return pays || ++untested_chunks % RETEST_PERIOD == 0;
	}

	void Record(idx_t tested_rows, idx_t rejected_rows) {
		pays = rejected_rows * REJECTED_SHARE_DIVISOR >= tested_rows;
	}

	bool pays = true;
	idx_t untested_chunks = 0;
};

struct SljitNativeRegularHashJoinProbeInput {
	const_data_ptr_t *source_data = nullptr;
	const sel_t **source_sel = nullptr;
	const validity_t **source_validity = nullptr;
	bool source_key0_int64_to_int32 = false;
	bool source_key0_int64_to_int32_unchecked = false;
	//! source_key0_int64_to_int32: the elided cast, which raises a failed narrowing's error
	SljitBoundIntegerCastChain source_key0_cast;
	//! the hashes of the first key's dictionary entries, where the key arrives as a storage dictionary whose hashes
	//! DuckDB caches: the key's selection indexes them as it does the entries
	const hash_t *source_key0_hashes = nullptr;
	idx_t count = 0;
	//! HASH: the table's entry words. ROWS and BITMAP: the directory's words, addressed by a key's distance from
	//! directory_min; the NULL key's position is directory_size
	ExecutionHashJoinLookup lookup = ExecutionHashJoinLookup::HASH;
	const uint64_t *entries = nullptr;
	uint64_t directory_min = 0;
	uint64_t directory_size = 0;
	atomic<uint64_t> *directory_matches = nullptr;
	uint64_t bitmask = 0;
	uint64_t bucket_shift = 0;
	uint64_t pointer_mask = 0;
	SljitHashJoinProbeLayoutKind layout_kind = SljitHashJoinProbeLayoutKind::NO_CHAIN;
	bool rhs_keys_have_validity = false;
	idx_t pointer_offset = 0;
	const data_ptr_t *aux_next_ptrs = nullptr;
	const uint64_t *bloom_filter_bits = nullptr;
	uint64_t bloom_filter_bitmask = 0;
	//! where a probe that lists its matches records how many rows the bloom filter rejected
	SljitHashJoinBloomFilterVerdict *bloom_filter_verdict = nullptr;
	sel_t *match_sel = nullptr;
	data_ptr_t *row_pointers = nullptr;
	idx_t output_capacity = 0;
	idx_t selected_count = 0;
	idx_t input_offset = 0;
	data_ptr_t resume_row_pointer = nullptr;
	//! How a mark probe of a table without chains runs: in rounds, or a row at a time (the second way)
	SljitTimedChoice *mark_probe_choice = nullptr;
	//! A probe's lists: probe rows and each one's build row, STANDARD_VECTOR_SIZE entries each (a chain walk keeps its
	//! place in them)
	sel_t *probe_rows = nullptr;
	data_ptr_t *probe_pointers = nullptr;
	SljitHashJoinChainWalk chain_walk;
	bool finished = false;
	std::exception_ptr error;
};

struct SljitNativePerfectHashJoinProbeInput {
	const_data_ptr_t source_data = nullptr;
	const sel_t *source_sel = nullptr;
	const validity_t *source_validity = nullptr;
	bool source_key0_int64_to_int32 = false;
	bool source_key0_int64_to_int32_unchecked = false;
	//! source_key0_int64_to_int32: the elided cast, which raises a failed narrowing's error
	SljitBoundIntegerCastChain source_key0_cast;
	//! Every row of a batch probed from its first row is expected to match: rows write only their build positions until
	//! one misses. Where all match, match_sel stays unwritten: the matches are the rows themselves
	bool expects_every_match = false;
	idx_t count = 0;
	sel_t *match_sel = nullptr;
	sel_t *build_sel = nullptr;
	hugeint_t perfect_min_128;
	hugeint_t perfect_max_128;
	uhugeint_t perfect_min_u128;
	uhugeint_t perfect_max_u128;
	uint64_t perfect_min = 0;
	//! the keys from perfect_min on that have an entry
	idx_t perfect_domain = 0;
	//! entries[key - minimum]: zero for a miss, otherwise a one-based build position
	const uint64_t *perfect_entries = nullptr;
	idx_t selected_count = 0;
	idx_t input_offset = 0;
	bool finished = false;
	std::exception_ptr error;
};

} // namespace duckdb
