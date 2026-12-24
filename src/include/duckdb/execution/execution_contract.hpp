//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/execution/execution_contract.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/execution/execution_compiled_contract.hpp"
#include "duckdb/execution/execution_region_ir.hpp"
#include "duckdb/common/common.hpp"
#include "duckdb/common/optional_ptr.hpp"

namespace duckdb {

class Expression;
class PhysicalTableScan;

enum class ExecutionRegionOperatorSlot : uint8_t { SOURCE, OPERATOR, SINK };

struct ExecutionSourceContractCapability {
	ExecutionRegionSourceKind kind = ExecutionRegionSourceKind::NONE;
	ExecutionRegionSourceExecutionKind execution = ExecutionRegionSourceExecutionKind::NONE;
	bool uses_storage_scan = false;

	bool IsReady() const {
		return execution == ExecutionRegionSourceExecutionKind::SOURCE_CONTRACT;
	}
};

DUCKDB_API ExecutionSourceContractCapability GetExecutionSourceContractCapability(const PhysicalTableScan &scan);
DUCKDB_API idx_t GetExecutionRegionTableScanSourceCardinality(const PhysicalTableScan &scan);
DUCKDB_API LogicalType GetExecutionRegionTableScanSourceInputType(const PhysicalTableScan &scan,
                                                                  idx_t source_input_idx);

struct ExecutionSourceFilterContract {
	idx_t filter_index = 0;
	//! The scan column each input of the expression reads
	vector<idx_t> scan_columns;
	optional_ptr<const Expression> expression;
	string reason;
};

//! The filters the scan evaluates per row, in its order: the filters of single columns, then those of several
DUCKDB_API vector<ExecutionSourceFilterContract> GetExecutionSourceFilterContracts(const PhysicalTableScan &scan);

struct ExecutionSourceContract {
	ExecutionRegionSourceKind kind = ExecutionRegionSourceKind::NONE;
	ExecutionRegionSourceExecutionKind execution = ExecutionRegionSourceExecutionKind::NONE;
	string function_name;
	vector<ExecutionRegionContractField> fields;
	idx_t estimated_source_cardinality = 0;
	bool estimated_source_cardinality_exact = false;
	bool finalized_source_cardinality_required = false;
	idx_t output_column_count = 0;
	idx_t returned_column_count = 0;
	vector<idx_t> column_ids;
	vector<idx_t> projection_ids;
	bool projection_pushdown = false;
	bool filter_pushdown = false;
	bool filter_prune = false;
	bool dynamic_filters = false;
	bool in_out_function = false;
	vector<ExecutionSourceFilterContract> filters;
	vector<ExecutionRegionExactFilterProof> exact_filter_proofs;
	ExecutionRegionTableScanContract table_scan_contract;
	ExecutionRegionHashJoinContract hash_join_contract;
	ExecutionRegionNestedLoopJoinContract nested_loop_join_contract;
	ExecutionRegionOrderContract order_contract;
	vector<ExecutionRegionHashJoinKeyInput> hash_join_keys;
	ExecutionSourceProtocolContract source_contract;
	ExecutionRegionNativeStateScanContract native_state_scan_contract;
	string reason;
};

struct ExecutionTransformContract {
	optional_ptr<const Expression> filter_expression;
	vector<optional_ptr<const Expression>> projection_expressions;
};

struct ExecutionContract {
	ExecutionCompiledOperatorContract compiled_contract;

	string source_boundary_reason;
	ExecutionSourceContract source;

	ExecutionTransformContract transform;

	ExecutionRegionOperatorInfo operator_info;

	ExecutionRegionSinkInfo sink;

	bool HasSource() const {
		return source.kind != ExecutionRegionSourceKind::NONE;
	}
	bool HasOperator() const {
		return operator_info.Kind() != ExecutionRegionOperatorContractKind::NONE;
	}
	bool HasSink() const {
		return sink.Kind() != ExecutionRegionSinkKind::NONE;
	}
};

DUCKDB_API void FinalizeExecutionContract(ExecutionContract &descriptor);
//! Whether a region's probe hands rows to the operators after it; a probe that only marks build rows hands nothing
//! on, and DuckDB's operators own it
DUCKDB_API bool ExecutionHashJoinProbeIsExecutableWork(const ExecutionRegionHashJoinContract &contract);
DUCKDB_API vector<ExecutionRegionContractField> BuildExecutionContractFields(const string &reason);

} // namespace duckdb
