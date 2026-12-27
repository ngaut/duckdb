//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_region_plan_internal.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_expression_plan_tree.hpp"
#include "sljit_projection_composition.hpp"
#include "sljit_region_plan.hpp"

namespace duckdb {

struct SljitProjectionGraphLowering {
	SljitProjectionGraphLowering(const vector<LogicalType> &input_types_p, bool render_diagnostics_p)
	    : input_type_count(input_types_p.size()), render_diagnostics(render_diagnostics_p),
	      current_types(input_types_p) {
	}

	idx_t input_type_count;
	bool render_diagnostics;
	vector<LogicalType> current_types;
	vector<SljitNativeRegionOpPlan> native_ops;
};

struct SljitSourceContractPlan {
	ExecutionRegionScanFilterMode scan_filter_mode = ExecutionRegionScanFilterMode::NONE;
	vector<LogicalType> source_contract_input_types;
	vector<LogicalType> source_output_types;
	//! The input columns no source filter reads: the generated filter keeps rows before anything reads them
	vector<idx_t> deferrable_columns;

	bool UsesSourceContractInputLayout() const {
		return !source_contract_input_types.empty();
	}
};

struct SljitRegionNodePlan {
	ExecutionRegionLoweringKind kind = ExecutionRegionLoweringKind::BOUNDARY;
	string reason;
	string fusion_blocker;
	vector<SljitNativeRegionOpPlan> native_ops;
	vector<SljitNativeScanFilterPlan> scan_filters;
	SljitSourceContractPlan source_contract;
};

unique_ptr<ExecutionExpressionIR> MakeSljitReferenceExpression(idx_t source_index, const LogicalType &type);
bool TryLowerNativeRegionExpression(const ExecutionExpressionFragment &fragment, bool require_boolean,
                                    SljitNativeRegionExpressionPlan &expr, string &error, bool render_diagnostics);
bool TryReadNativeRegionExpression(const ExecutionExpressionIR &root, bool require_boolean,
                                   SljitNativeRegionExpressionPlan &expr);
bool TryReadNativeScalarIntrinsicRegionExpression(const ExecutionExpressionIR &root,
                                                  SljitNativeRegionExpressionPlan &expr);
bool TryBuildSljitProjectionGraphExpression(const ExecutionExpressionIR &root, SljitProjectionGraphLowering &graph,
                                            SljitNativeRegionExpressionPlan &expression);
bool TryBuildSljitNativeTypedExpressionTreePlan(const ExecutionExpressionIR &root,
                                                SljitNativeRegionExpressionPlan &expr);
void AttachSljitNativeExpressionTree(const ExecutionExpressionIR &root, SljitNativeRegionExpressionPlan &expr);
//! The typed tree the trees evaluate for root (its column sets and TRY_CASTs expanded, narrow comparisons widened),
//! reading root's sources; nullptr when the trees do not evaluate it
unique_ptr<ExecutionExpressionIR> TryPrepareSljitTypedExpressionTree(const ExecutionExpressionIR &root);
//! Rewrites a filter, whose NULL rejects a row as FALSE does, so that constant_or_null(value, columns...) reads as
//! value AND the columns' IS NOT NULL. Returns whether any node changed
bool SljitExpandFilterConstantOrNull(unique_ptr<ExecutionExpressionIR> &node);
//! The AND of the children, or the child alone
unique_ptr<ExecutionExpressionIR> MakeSljitTreeAnd(vector<unique_ptr<ExecutionExpressionIR>> children);
//! Compares TINYINT/SMALLINT values as INTEGERs and DECIMALs stored in 16 or 32 bits as DECIMAL64s. Returns whether any
//! comparison changed
bool SljitWidenNarrowSignedComparisons(ExecutionExpressionIR &node);
//! Whether an expression matches a string column with a pattern: a search of its strings, or a suffix. Few strings
//! match one, and DuckDB's own test reads every string's bytes
bool SljitExpressionMatchesStringPattern(const ExecutionExpressionIR &node);
//! Moves the string tests of each AND and OR whose children cannot throw behind its other tests, a search of the string
//! last: a row the cheap tests decide reads no string bytes. Returns whether the order of any changed
bool SljitOrderConjunctionsByCost(ExecutionExpressionIR &node);
bool TryMapNativeProjectionExpressionSources(const vector<SljitNativeRegionExpressionPlan> &input_projection,
                                             SljitNativeRegionExpressionPlan &expr);
void FuseAdjacentNativeProjections(SljitNativeRegionPlan &region, bool render_diagnostics);
void FusePrimitiveAggregateUpdates(SljitNativeRegionPlan &region, const vector<LogicalType> &region_input_types,
                                   bool render_diagnostics);
void DisableSljitRegionFlatNullableFastPath(SljitNativeRegionPlan &region);
bool SljitNativeRegionHasExecutableBodyGap(const SljitNativeRegionPlan &region, string &blocker);
void AddSljitNativeRegionCapabilityFacts(ExecutionRegionLoweringPlan &lowering_plan,
                                         const SljitNativeRegionPlan &native_region);

bool SljitRegionNodeHasNativeOps(const SljitRegionNodePlan &node_plan);
SljitNativeRegionOpPlan &SljitRegionNodeLastNativeOp(SljitRegionNodePlan &node_plan);
SljitRegionNodePlan SljitNativeNode(SljitNativeRegionOpPlan &&native_op, string reason);
SljitRegionNodePlan SljitNativeNode(vector<SljitNativeRegionOpPlan> native_ops, string reason);
SljitRegionNodePlan SljitRegionBoundaryNode(string reason, string fusion_blocker = string());
SljitRegionNodePlan SljitNodeBlockerBoundary(const ExecutionRegionNode &node, const char *fallback);
string SljitBlockerOrReason(const string &blocker, const char *reason);
void AppendSljitReasonPart(string &reason, const string &part, bool render_diagnostics);
SljitNativeRegionExpressionPlan SljitNativeReferenceExpression(idx_t source_index, const LogicalType &type, string ir,
                                                               bool references_region_input);
SljitRegionNodePlan SljitBlockedContractBoundary(const string &blocker, const char *reason);

//! Whether some node of the tree has a tabulation (ExecutionExpressionIR::tabulation)
bool SljitExpressionTreeHasTabulation(const ExecutionExpressionIR &node);
//! Binds each tabulation's table over the value range of the column it reads (min_values/max_values by reference
//! index); a column without a range leaves its tabulation without a table
void BindSljitExpressionTreeTables(ExecutionExpressionIR &node, ClientContext &context, const vector<Value> &min_values,
                                   const vector<Value> &max_values);

//! The value ranges of a node's input columns, and the context DuckDB computes the tables of its expressions'
//! tabulations in
struct SljitExpressionRangeBinding {
	optional_ptr<ClientContext> context;
	optional_ptr<const vector<Value>> min_values;
	optional_ptr<const vector<Value>> max_values;

	//! A copy of the fragment whose tabulations read the tables over their columns' ranges; nullptr for a fragment
	//! without one
	unique_ptr<ExecutionExpressionFragment> Bind(const ExecutionExpressionFragment &fragment) const;
	//! Bind, and the casts of DECIMALs wider than 15 digits to DOUBLE whose values the ranges prove to fit 15 digits
	//! read them narrowed to 15 digits, which the typed trees convert exactly (SljitNarrowStatsProvenDoubleCasts);
	//! nullptr for a fragment that neither binds nor narrows
	unique_ptr<ExecutionExpressionFragment> BindProjection(const ExecutionExpressionFragment &fragment) const;

private:
	unique_ptr<ExecutionExpressionFragment> Bind(const ExecutionExpressionFragment &fragment, bool narrow) const;
};

SljitRegionNodePlan PlanSljitFilterNode(const ExecutionRegionNode &node, const SljitExpressionRangeBinding &ranges,
                                        bool render_diagnostics);
SljitRegionNodePlan PlanSljitProjectionNode(const ExecutionRegionNode &node, const vector<LogicalType> &input_types,
                                            const SljitExpressionRangeBinding &ranges, bool render_diagnostics);
void AppendSljitSourceFilterFacts(string &reason, const ExecutionRegionNode &node,
                                  const ExecutionRegionTableScanContract &contract, bool include_input_columns);
//! An optional filter the scan only prunes zones with lowers to TRUE: no row is evaluated against it
bool SljitSourceFilterIsConstantTrue(const ExecutionRegionSourceFilter &filter);
//! Plans the source filters a scan in the given mode leaves to the region
bool TryPlanSljitGeneratedSourceFilters(const ExecutionRegionNode &node, ExecutionRegionScanFilterMode scan_filter_mode,
                                        SljitSourceContractPlan &contract_plan,
                                        vector<SljitNativeRegionOpPlan> &native_ops, string &error,
                                        optional_ptr<ClientContext> context, bool render_diagnostics);
//! The scanned string columns the pipeline reads for a few tests alone, when automatons can test their compressed
//! strings
vector<SljitNativeStringTestPlan> PlanSljitRegionStringTests(const ExecutionRegionIR &region_ir);
//! Whether a string column repeats its values within a segment, so storage decodes and filters each dictionary entry
//! once
bool SljitSourceStringColumnRepeats(const ExecutionRegionTableScanContract &contract, idx_t scan_column_index);
//! Whether storage runs the filter on the compressed strings of its column: the pipeline never reads the column, the
//! column does not repeat its values within a compressed segment (at most a row group; storage then filters each
//! distinct entry once), and a byte automaton expresses the filter
bool SljitSourceFilterMatchesCompressedStrings(const ExecutionRegionTableScanContract &contract,
                                               const ExecutionRegionSourceFilter &filter);
void PlanSljitStorageScanFilters(const ExecutionRegionNode &node, vector<SljitNativeScanFilterPlan> &scan_filters,
                                 optional_ptr<ClientContext> context, bool render_diagnostics);
//! Whether the source's static filters keep so few of its rows, by its columns' statistics, that storage tests them for
//! less than generated code: it decodes the later filters' columns and the columns read behind them only for the rows
//! kept so far, where a generated filter reads every row of all of them. The share depends on what takes the rows. A
//! perfect-hash aggregate tests the filter inside its update loop, which makes up for the rows read in vain sooner; but
//! that loop updates one group over and over where the keys come in runs, while behind storage the update keeps a run's
//! states in registers. The packed update of an ungrouped aggregate pays whatever the share
//! (SljitUngroupedUpdateRunsPacked)
bool SljitStorageFiltersPay(const ExecutionRegionIR &region_ir, ExecutionRegionSinkKind sink_kind);
//! The rows the source's static filters keep, estimated from their columns' statistics
idx_t SljitStaticFilterRows(const ExecutionRegionNode &node, const ExecutionRegionTableScanContract &contract);
//! What tests the source's static filters
enum class SljitSourceFilterSite : uint8_t {
	//! generated code, unless the filters' columns or the scan's join filters favor storage
	BY_COLUMN,
	GENERATED,
	STORAGE,
	//! as BY_COLUMN, into the packed update of an ungrouped aggregate: a region that has none gets no plan
	PACKED_UPDATE
};
//! context: where DuckDB computes the tables of the source filters' tabulations; without one they have none
SljitRegionNodePlan PlanSljitSourceNode(const ExecutionRegionNode &node, ExecutionRegionSinkKind sink_kind,
                                        SljitSourceFilterSite filter_site, optional_ptr<ClientContext> context,
                                        bool render_diagnostics);
SljitRegionNodePlan PlanSljitHashJoinProbeOperatorNode(const ExecutionRegionNode &node,
                                                       const vector<LogicalType> &input_types,
                                                       const vector<bool> &input_not_null, bool render_diagnostics);
SljitRegionNodePlan PlanSljitHashJoinBuildSinkNode(const ExecutionRegionNode &node, bool render_diagnostics);
SljitRegionNodePlan PlanSljitAggregateUpdateSinkNode(const ExecutionRegionNode &node, bool render_diagnostics);
SljitRegionNodePlan PlanSljitHashAggregateSinkNode(const ExecutionRegionNode &node, bool render_diagnostics);
SljitRegionNodePlan PlanSljitSinkNode(const ExecutionRegionNode &node, const vector<LogicalType> &input_types,
                                      bool render_diagnostics);
SljitRegionNodePlan PlanSljitFullPipelineSinkNode(const ExecutionRegionNode &node,
                                                  const vector<LogicalType> &input_types, bool render_diagnostics);

const char *SljitNativeRegionOpKindName(SljitNativeRegionOpKind kind);
const char *SljitHashJoinProbeOutputModeToString(ExecutionHashJoinProbeOutputMode mode);
const char *SljitHashJoinComparisonToString(ExecutionRegionComparisonType comparison_type);
string DescribeNativeRegionExpression(const SljitNativeRegionExpressionPlan &expr);
string DescribeNativeRegionExpressionList(const vector<SljitNativeRegionExpressionPlan> &expressions);
string BuildSljitExpressionArtifactKey(const SljitNativeRegionExpressionPlan &expr);
string DescribeSljitHashJoinProbeKeys(const vector<SljitNativeHashJoinProbeKeyPlan> &keys, const char *separator);
void AppendSljitHashJoinProbeMarkOffsets(string &result, const char *name, const SljitNativeHashJoinProbePlan &probe);

} // namespace duckdb
