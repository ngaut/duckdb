//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/execution_hash_join_runtime.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/atomic.hpp"
#include "duckdb/common/common.hpp"
#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/common/prefix_range_lookup.hpp"
#include "duckdb/common/types.hpp"
#include "duckdb/common/types/hugeint.hpp"
#include "duckdb/common/types/vector.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/execution/execution_region_common.hpp"

namespace duckdb {

class JoinHashTable;

enum class ExecutionHashJoinProbeLayoutKind : uint8_t { NONE, REGULAR_HASH_TABLE, PERFECT_HASH_TABLE };

enum class ExecutionHashJoinTableLayoutStatus : uint8_t {
	INVALID,
	READY,
	NOT_FINALIZED,
	EMPTY,
	POINTER_TABLE_MISSING,
	//! The keys are looked up in a direct integer table generated code cannot read
	DIRECT_LOOKUP
};

//! How a probe key leads to its build rows.
enum class ExecutionHashJoinLookup : uint8_t {
	//! The key's hash picks a bucket of entry words; an entry's row still has to compare equal
	HASH,
	//! The key's position in the directory holds its first build row, null for none
	ROWS,
	//! The key's bit in the directory tells whether a build row has it; no build row is found
	BITMAP
};

//! Physical encoding of one regular hash-table entry word.
//!
//! MASKS is the generic ABI: pointer_mask and salt_mask are authoritative.
//! The named encodings let backends specialize once per bound table without
//! importing DuckDB's private ht_entry_t layout.
enum class ExecutionHashJoinEntryEncoding : uint8_t { MASKS, POINTER, POINTER_LOWER_48_SALT_UPPER_16 };

static constexpr uint64_t EXECUTION_HASH_JOIN_POINTER_LOWER_48_MASK = 0x0000FFFFFFFFFFFF;
static constexpr uint64_t EXECUTION_HASH_JOIN_SALT_UPPER_16_MASK = 0xFFFF000000000000;

static inline const char *ExecutionHashJoinTableLayoutBlocker(ExecutionHashJoinTableLayoutStatus status) {
	switch (status) {
	case ExecutionHashJoinTableLayoutStatus::READY:
		return "none";
	case ExecutionHashJoinTableLayoutStatus::NOT_FINALIZED:
		return "hash-join-native-table-not-finalized";
	case ExecutionHashJoinTableLayoutStatus::EMPTY:
		return "hash-join-native-empty-build-side";
	case ExecutionHashJoinTableLayoutStatus::POINTER_TABLE_MISSING:
		return "hash-join-native-pointer-table-missing";
	case ExecutionHashJoinTableLayoutStatus::DIRECT_LOOKUP:
		return "hash-join-native-direct-lookup";
	default:
		return "hash-join-native-table-layout-invalid";
	}
}

//! Non-owning view of the regular hash map's entry words.
//!
//! The encoded word format is described entirely by the masks below. This is
//! the physical ABI; backend code must not depend on DuckDB's private ht_entry_t.
struct ExecutionHashJoinEntryView {
	const uint64_t *words = nullptr;
	idx_t capacity = 0;
	//! A probe hash starts at bucket (hash >> bucket_shift) & bitmask
	uint64_t bitmask = 0;
	uint64_t bucket_shift = 0;
	ExecutionHashJoinEntryEncoding encoding = ExecutionHashJoinEntryEncoding::MASKS;
	uint64_t pointer_mask = 0;
	uint64_t salt_mask = 0;
	const data_ptr_t *aux_next_ptrs = nullptr;
};

//! Non-owning view of a direct lookup of integer keys: the key's position is its distance from min, and the NULL key's
//! is domain_size. Keys are widened to 64 bits.
struct ExecutionHashJoinDirectoryView {
	const uint64_t *words = nullptr;
	uint64_t min = 0;
	//! Number of positions of valid keys; zero when every build key is NULL
	uint64_t domain_size = 0;
	//! BITMAP: the bits of the keys a probe matched, where the join outputs build rows by them
	atomic<uint64_t> *match_words = nullptr;
};

//! Non-owning read-only Bloom view. Its owner is the bound JoinHashTable.
struct ExecutionHashJoinBloomFilterView {
	const uint64_t *words = nullptr;
	uint64_t bitmask = 0;
};

struct ExecutionHashJoinTableLayout {
	ExecutionHashJoinTableLayoutStatus status = ExecutionHashJoinTableLayoutStatus::INVALID;
	bool needs_chain_matcher = false;
	bool chains_longer_than_one = false;
	bool dictionary_emission = false;
	bool use_salt = false;
	bool null_keys_are_filtered = false;
	//! Whether a row retained in the physical hash table actually contains a NULL condition key.
	//! This is distinct from has_filtered_null, which records NULLs removed for MARK semantics.
	bool stored_keys_have_null = false;
	idx_t condition_count = 0;
	//! The leading conditions that are equalities (EQUAL, NOT DISTINCT FROM). Only their build keys equal the probe
	//! value of a matched row; a non-equality condition's build key is only compared with it
	idx_t equality_condition_count = 0;
	vector<LogicalType> condition_types;
	idx_t layout_column_count = 0;
	vector<idx_t> layout_offsets;
	idx_t tuple_size = 0;
	idx_t pointer_offset = 0;
	bool found_match_column_present = false;
	ExecutionHashJoinLookup lookup = ExecutionHashJoinLookup::HASH;
	//! HASH
	ExecutionHashJoinEntryView entries;
	//! ROWS and BITMAP
	ExecutionHashJoinDirectoryView directory;
	ExecutionHashJoinBloomFilterView bloom_filter;
	//! Exact membership bitmap owned by the hash table. A backend may use this to replace a unique single-key probe,
	//! but must execute the membership test itself; scan-side adaptive filters are not an execution proof.
	bool exact_membership_filter_build_keys_unique = false;
	//! Present when its bitmap is set (exact: shift 0)
	PrefixRangeLookupData exact_membership_filter;
	shared_ptr<ExecutionRuntimeFilterIdentity> runtime_filter_identity;

	bool Ready() const {
		return status == ExecutionHashJoinTableLayoutStatus::READY;
	}

	bool Empty() const {
		return status == ExecutionHashJoinTableLayoutStatus::EMPTY;
	}

	//! Whether DuckDB's operators run the pipeline instead: a build side that is not ready, or one that chose a lookup
	//! generated code does not implement. A recursive query rebuilds its table, so one kernel may meet both kinds.
	bool CanDefer() const {
		return status == ExecutionHashJoinTableLayoutStatus::NOT_FINALIZED ||
		       status == ExecutionHashJoinTableLayoutStatus::POINTER_TABLE_MISSING ||
		       status == ExecutionHashJoinTableLayoutStatus::DIRECT_LOOKUP;
	}
};

//! Non-owning view of a direct integer lookup, whose owner is the bound JoinHashTable. Entry key - min is zero for a
//! miss, and otherwise a build row or a one-based dictionary position; a bitmap holds one bit per key instead.
struct ExecutionPerfectHashDirectory {
	PhysicalType key_physical_type = PhysicalType::INVALID;
	const uint64_t *entries = nullptr;
	//! Number of keys in [min, max]; zero when every build key is NULL
	idx_t domain_size = 0;
	uint64_t min = 0;
	uint64_t max = 0;
	//! min and max carry keys up to 64 bits; wider integral keys carry their bounds here.
	hugeint_t min_128;
	hugeint_t max_128;
	uhugeint_t min_u128;
	uhugeint_t max_u128;
	//! BITMAP tables that track matches: one bit per position
	atomic<uint64_t> *match_words = nullptr;
};

//! A direct lookup whose positions index the dictionaries of the RHS output columns.
struct ExecutionPerfectHashJoinTableLayout {
	bool ready = false;
	ExecutionPerfectHashDirectory directory;
	LogicalType key_type;
	shared_ptr<ExecutionRuntimeFilterIdentity> runtime_filter_identity;
	vector<LogicalType> rhs_output_types;
	vector<buffer_ptr<DictionaryEntry>> rhs_dictionary_buffers;
	string blocker;
};

enum class ExecutionHashJoinRHSFixedColumnStorageKind : uint8_t { NONE, ROW, DICTIONARY };

static inline bool ExecutionHashJoinRHSFixedColumnTypeSupported(const LogicalType &type) {
	switch (type.InternalType()) {
	case PhysicalType::BOOL:
	case PhysicalType::INT8:
	case PhysicalType::INT16:
	case PhysicalType::INT32:
	case PhysicalType::INT64:
	case PhysicalType::INT128:
	case PhysicalType::UINT8:
	case PhysicalType::UINT16:
	case PhysicalType::UINT32:
	case PhysicalType::UINT64:
	case PhysicalType::UINT128:
	case PhysicalType::FLOAT:
	case PhysicalType::DOUBLE:
	case PhysicalType::INTERVAL:
	case PhysicalType::VARCHAR:
		return true;
	default:
		return false;
	}
}

struct ExecutionHashJoinRHSFixedColumnSource {
	bool ready = false;
	LogicalType type;
	PhysicalType physical_type = PhysicalType::INVALID;
	ExecutionHashJoinRHSFixedColumnStorageKind storage_kind = ExecutionHashJoinRHSFixedColumnStorageKind::NONE;
	idx_t rhs_output_idx = DConstants::INVALID_INDEX;
	idx_t layout_column_idx = DConstants::INVALID_INDEX;
	idx_t layout_column_count = 0;
	idx_t layout_offset = DConstants::INVALID_INDEX;
	idx_t dictionary_index_offset = DConstants::INVALID_INDEX;
	//! Byte width (1, 2 or 4) of the dictionary index stored at dictionary_index_offset.
	uint8_t dictionary_index_width = 0;
	const_data_ptr_t dictionary_data = nullptr;
	const validity_t *dictionary_validity = nullptr;
	idx_t dictionary_count = 0;
	bool all_valid = false;
	string blocker;
};

struct ExecutionHashJoinProbeOutputProof {
	bool source_key0_int64_to_int32 = false;
	bool match_selection_is_identity = false;
	optional_ptr<const vector<idx_t>> exact_rhs_output_probe_input_indices;

	void Reset() {
		source_key0_int64_to_int32 = false;
		match_selection_is_identity = false;
		exact_rhs_output_probe_input_indices = nullptr;
	}

	void SetBuildOutputsAreProbeColumns(const vector<idx_t> &rhs_output_probe_input_indices,
	                                    bool match_selection_is_identity_p) {
		match_selection_is_identity = match_selection_is_identity_p;
		exact_rhs_output_probe_input_indices = optional_ptr<const vector<idx_t>>(&rhs_output_probe_input_indices);
	}

	void SetExplicitMatchSelection() {
		match_selection_is_identity = false;
	}

	bool BuildOutputsAreProbeColumns() const {
		return exact_rhs_output_probe_input_indices != nullptr;
	}

	const vector<idx_t> &ExactRHSOutputProbeInputIndices() const {
		D_ASSERT(BuildOutputsAreProbeColumns());
		return *exact_rhs_output_probe_input_indices;
	}
};

DUCKDB_API bool ExecutionGetHashJoinTableLayout(const JoinHashTable &hash_table, ExecutionHashJoinTableLayout &layout);

} // namespace duckdb
