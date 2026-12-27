#include "sljit_native_codegen.hpp"

#include "sljit_aggregate_fused_codegen.hpp"
#include "sljit_aggregate_payload_descriptor.hpp"
#include "sljit_aggregate_primitive_codegen.hpp"
#include "sljit_aggregate_source_hoist_codegen.hpp"
#include "sljit_aggregate_typed_payload_codegen.hpp"
#include "sljit_aggregate_ungrouped_shared_codegen.hpp"
#include "sljit_codegen_internal.hpp"
#include "sljit_codegen_util.hpp"
#include "sljit_kernel_frame.hpp"
#include "sljit_row_shape_loops.hpp"
#include "sljit_typed_expression_plan.hpp"
#include "sljit_region_plan_internal.hpp"
#include "sljit_typed_expression_simd_codegen.hpp"

#include "sljitLir.h"

#include <algorithm>
#include <array>

namespace duckdb {

struct SljitFilteredFusedPrimitiveAggregateCodegenPlan {
	SljitTypedExpressionTreePlan predicate;
	vector<SljitTypedExpressionTreePlan> payloads;
	vector<SljitAggregatePayloadDescriptor> payload_descriptors;
	//! a COUNT that reads only its sources' validity (SljitCountReadsValidityOnly)
	vector<bool> counts_validity;
	idx_t tree_node_count = 0;
	bool fast_path_supported = false;
};

//! COUNT reads only whether its payload is NULL. A payload that is NULL exactly when one of its sources is and raises
//! no error counts through its sources' validity, never evaluated: a column of any type counts so
static bool SljitCountReadsValidityOnly(const ExecutionExpressionIR &tree) {
	if (tree.kind == ExecutionExpressionIRKind::REFERENCE) {
		return true;
	}
	return SljitTypedExpressionTreeIsSupported(tree) && SljitTypedExpressionTreeIsNullStrict(tree) &&
	       SljitExpressionIRCannotThrow(tree);
}

static bool BuildSljitFilteredFusedPrimitiveAggregatePayloadPlan(const SljitNativeRegionExpressionPlan &payload,
                                                                 const ExecutionRegionAggregateInput &aggregate,
                                                                 SljitTypedExpressionTreePlan &payload_plan,
                                                                 SljitAggregatePayloadDescriptor &descriptor) {
	if (!SljitTryBindAggregatePayloadDescriptor(payload, aggregate, descriptor)) {
		return false;
	}
	if (descriptor.primitive_kind == AggregatePrimitiveUpdateKind::COUNT_STAR) {
		return true;
	}
	// COUNT reads only whether its payload is NULL: a payload that is not validity-only is evaluated and dropped
	if (descriptor.primitive_kind == AggregatePrimitiveUpdateKind::COUNT) {
		if (!payload.expression_tree) {
			return false;
		}
		payload_plan = BuildSljitTypedExpressionTreePlan(*payload.expression_tree);
		if (SljitCountReadsValidityOnly(*payload.expression_tree)) {
			// no value is loaded: every loop takes it
			payload_plan.supported = true;
			payload_plan.fast_path.fast_path_supported = true;
		}
		return payload_plan.supported;
	}
	const bool integer_sum = AggregatePrimitiveFacts(descriptor.primitive_kind).IsIntegerSum();
	if ((!integer_sum && descriptor.primitive_kind != AggregatePrimitiveUpdateKind::SUM_DOUBLE) ||
	    !payload.expression_tree) {
		return false;
	}
	if (integer_sum && descriptor.IsDoubleWord()) {
		// a 128-bit column: no tree evaluates it, and every loop loads its two words
		payload_plan.supported = payload.expression_tree->kind == ExecutionExpressionIRKind::REFERENCE;
		payload_plan.fast_path.fast_path_supported = payload_plan.supported;
		return payload_plan.supported;
	}
	payload_plan = BuildSljitTypedExpressionTreePlan(*payload.expression_tree);
	return SljitAggregateTypedPayloadPlanSupported(payload_plan, descriptor);
}

static bool
BuildSljitFilteredFusedPrimitiveAggregateCodegenPlan(const ExecutionExpressionIR &predicate,
                                                     const vector<SljitNativeRegionExpressionPlan> &payloads,
                                                     const vector<ExecutionRegionAggregateInput> &aggregates,
                                                     SljitFilteredFusedPrimitiveAggregateCodegenPlan &codegen_plan) {
	if (payloads.empty() || payloads.size() != aggregates.size()) {
		return false;
	}
	codegen_plan = SljitFilteredFusedPrimitiveAggregateCodegenPlan();
	codegen_plan.predicate = BuildSljitTypedExpressionTreePlan(predicate);
	if (!codegen_plan.predicate.supported ||
	    codegen_plan.predicate.result.value_class != SljitTypedValueClass::BOOLEAN) {
		return false;
	}
	codegen_plan.tree_node_count = codegen_plan.predicate.node_count;
	codegen_plan.fast_path_supported = codegen_plan.predicate.fast_path.fast_path_supported;
	codegen_plan.payloads.resize(payloads.size());
	codegen_plan.payload_descriptors.resize(payloads.size());
	codegen_plan.counts_validity.resize(payloads.size(), false);
	for (idx_t payload_idx = 0; payload_idx < payloads.size(); payload_idx++) {
		if (!BuildSljitFilteredFusedPrimitiveAggregatePayloadPlan(payloads[payload_idx], aggregates[payload_idx],
		                                                          codegen_plan.payloads[payload_idx],
		                                                          codegen_plan.payload_descriptors[payload_idx])) {
			return false;
		}
		if (codegen_plan.payload_descriptors[payload_idx].primitive_kind == AggregatePrimitiveUpdateKind::COUNT_STAR) {
			continue;
		}
		codegen_plan.counts_validity[payload_idx] =
		    codegen_plan.payload_descriptors[payload_idx].primitive_kind == AggregatePrimitiveUpdateKind::COUNT &&
		    SljitCountReadsValidityOnly(*payloads[payload_idx].expression_tree);
		// a payload whose CASE yields NULL for some rows takes the fast loops too, skipping its update on them
		codegen_plan.tree_node_count += codegen_plan.payloads[payload_idx].node_count;
		codegen_plan.fast_path_supported =
		    codegen_plan.fast_path_supported &&
		    codegen_plan.payloads[payload_idx].fast_path.FastPathSupportedWithNullExits();
	}
	return true;
}

//! The value a payload updates its aggregate with, and the condition a CASE WHEN c THEN v END
//! (SljitTypedExpressionTreeIsFastGuardedValue) updates it on
struct SljitUngroupedPayloadParts {
	explicit SljitUngroupedPayloadParts(const ExecutionExpressionIR &tree)
	    : condition(SljitTypedExpressionTreeIsFastGuardedValue(tree) ? tree.children[0].get() : nullptr),
	      value(condition ? *tree.children[1] : tree) {
	}

	optional_ptr<const ExecutionExpressionIR> condition;
	const ExecutionExpressionIR &value;
};

//! Whether rows that may be NULL evaluate the payload, a CASE and the casts of its result, without a branch on a NULL
static bool SljitUngroupedPayloadSelectsNullableCase(const ExecutionExpressionIR &tree) {
	reference<const ExecutionExpressionIR> value(tree);
	while (value.get().kind == ExecutionExpressionIRKind::CAST && value.get().left) {
		value = *value.get().left;
	}
	return SljitTypedExpressionTreeNullableCaseSelects(value.get(), SljitTypedExpressionTreeFastIndexMode::FLAT);
}

//! The loops the kernel runs a predicate and its payloads with, and what each needs: decided here, before any code is
//! emitted, so that the emitter only reads it
struct SljitUngroupedLoopChoice {
	//! a row without NULLs updates its aggregates by the predicate's outcome instead of branching on it
	bool guard_predicate = false;
	//! the payloads are NULL where a source is, so a batch with NULLs skips their updates on its sources' validity
	bool null_checked = false;
	//! every row of a batch with NULLs runs NULL-aware, each leaf and each sum testing its own sources
	bool null_aware = false;
	//! NULL-aware rows are guarded too
	bool guard_null_rows = false;
	//! whether a payload has a condition of its own (SljitUngroupedPayloadParts)
	bool payload_conditions = false;
	//! the packed loop of a flat batch: masks with packed updates (aggregate), or masks whose kept lanes update row
	//! by row (hybrid)
	SljitTypedExpressionTreeSimdPlan simd_plan;
	bool simd_is_aggregate = false;
	bool simd_is_hybrid = false;
	vector<SljitSimdPackedUpdate> simd_updates;
	//! the vector registers the packed aggregate loop holds past its masks'
	idx_t simd_update_registers = 0;
	//! whether the packed updates hold their registers for a batch with NULLs too, and whether they skip NULLs of
	//! their own there: the rows after the lane groups then update by rows that may be NULL
	bool simd_updates_nullable = true;
	bool simd_updates_skip_nulls = false;
	//! the leading AND children that pack when the predicate as a whole does not, and the first child they leave
	unique_ptr<ExecutionExpressionIR> packed_prefix;
	SljitTypedExpressionTreeSimdPlan prefix_plan;
	idx_t residual_begin = 0;
	//! whether the packed loop also runs batches with NULLs, the sources whose validity it masks, and those whose
	//! validity mask sends a batch to the row loops
	bool simd_nullable_ok = false;
	vector<idx_t> simd_validity_refs;
	vector<idx_t> simd_unmasked_refs;
	idx_t double_sum_count = 0;
};

static SljitUngroupedLoopChoice ChooseSljitUngroupedLoops(
    const ExecutionExpressionIR &predicate, const vector<SljitNativeRegionExpressionPlan> &payloads,
    const SljitFilteredFusedPrimitiveAggregateCodegenPlan &codegen_plan, const vector<sljit_sw> &local_count_offsets,
    const vector<sljit_sw> &local_sum_offsets, const vector<sljit_sw> &saw_value_offsets) {
	SljitUngroupedLoopChoice choice;
	// A row without NULLs updates its aggregates by the predicate's outcome instead of branching on it when every
	// update is a count or a sum of a value that cannot throw: masking the value costs a few instructions, a predicate
	// that keeps rows at random mispredicts its branch on every other row. A 128-bit sum loads and stores its state,
	// which costs more than the branch. A constant predicate decides every row alike: its branch predicts
	auto updates_by_outcome = [&](idx_t payload_idx, const SljitUngroupedPayloadParts &parts) {
		auto &descriptor = codegen_plan.payload_descriptors[payload_idx];
		const AggregatePrimitiveFacts facts(descriptor.primitive_kind);
		return facts.IsAccumulation() && facts.ReadsPayload() && !descriptor.IsDoubleWord() &&
		       (parts.condition || codegen_plan.payloads[payload_idx].fast_path.fast_path_supported) &&
		       SljitExpressionIRCannotThrow(parts.value);
	};
	choice.guard_predicate = codegen_plan.fast_path_supported && SljitTypedExpressionTreeFastPathSupported(predicate) &&
	                         predicate.kind != ExecutionExpressionIRKind::CONSTANT;
	// A predicate that decides NULL as FALSE and sums of payloads that are null-strict, or select without a branch on a
	// NULL, run every row of a batch with NULLs NULL-aware, each leaf and each sum testing its own sources; others run
	// a flat row without NULLs as in a valid batch and only a row with one NULL-aware
	choice.null_checked = codegen_plan.fast_path_supported && SljitTypedExpressionTreeNullDecidesFalse(predicate);
	choice.null_aware = choice.null_checked;
	// NULL-aware rows are guarded too when the predicate, the payloads' conditions and their values run on whatever
	// bits a NULL holds: a sum then adds its value masked by the outcomes and its sources' validity. NULLs mispredict
	// without a filter too
	choice.guard_null_rows = choice.null_checked && SljitTypedExpressionTreeAcceptsWithoutBranch(predicate);
	for (idx_t payload_idx = 0; payload_idx < payloads.size(); payload_idx++) {
		const auto kind = codegen_plan.payload_descriptors[payload_idx].primitive_kind;
		if (kind == AggregatePrimitiveUpdateKind::COUNT_STAR) {
			continue;
		}
		auto &tree = *payloads[payload_idx].expression_tree;
		const bool null_strict = SljitTypedExpressionTreeIsNullStrict(tree);
		choice.null_checked = choice.null_checked && null_strict;
		choice.null_aware = choice.null_aware && (null_strict || SljitUngroupedPayloadSelectsNullableCase(tree));
		const SljitUngroupedPayloadParts parts(tree);
		choice.payload_conditions = choice.payload_conditions || parts.condition;
		choice.guard_predicate = choice.guard_predicate && updates_by_outcome(payload_idx, parts);
		choice.guard_null_rows =
		    choice.guard_null_rows && updates_by_outcome(payload_idx, parts) &&
		    (!parts.condition || SljitTypedExpressionTreeAcceptsWithoutBranch(*parts.condition)) &&
		    SljitTypedExpressionTreeIsNullStrict(parts.value) &&
		    (AggregatePrimitiveFacts(kind).IsCount() || SljitTypedExpressionTreeEvaluatesAnyBits(parts.value));
	}
	choice.null_aware = choice.null_aware || choice.guard_null_rows;
	// Packed-lane filters, when the flat all-valid fast path is available and the predicate packs: every aggregate a
	// count or an integer SUM, updated under the predicate's mask, a guarded one (CASE WHEN c THEN v END) under its
	// guard's too; the scalar fast loop below handles the < lanes tail. A 4-lane mask (ARM64) takes 32-bit sums widened
	// and 64-bit sums in two halves, a 2-lane mask 64-bit sums
	static constexpr idx_t MAX_PACKED_SUMS = 3;
	idx_t simd_sum_count = 0;
	bool packable = codegen_plan.fast_path_supported;
	vector<unique_ptr<ExecutionExpressionIR>> simd_masks;
	simd_masks.push_back(predicate.Copy());
	const auto rejecting_columns = SljitSimdRejectingColumns(predicate);
	auto rejects = [&](idx_t source_index) {
		return std::find(rejecting_columns.begin(), rejecting_columns.end(), source_index) != rejecting_columns.end();
	};
	for (idx_t payload_idx = 0; payload_idx < payloads.size() && packable; payload_idx++) {
		const auto kind = codegen_plan.payload_descriptors[payload_idx].primitive_kind;
		auto &tree = payloads[payload_idx].expression_tree;
		SljitSimdPackedUpdate update;
		update.count_offset = local_count_offsets[payload_idx];
		update.sum_offset = local_sum_offsets[payload_idx];
		update.saw_value_offset = saw_value_offsets[payload_idx];
		const bool guarded = tree && kind != AggregatePrimitiveUpdateKind::COUNT_STAR &&
		                     SljitTypedExpressionTreeIsFastGuardedValue(*tree);
		if (guarded) {
			update.guard = tree->children[0].get();
			simd_masks.push_back(tree->children[0]->Copy());
		}
		if (tree && kind != AggregatePrimitiveUpdateKind::COUNT_STAR) {
			auto &value = guarded ? *tree->children[1] : *tree;
			auto null_refs = guarded ? SljitSimdRejectingColumns(*update.guard) : vector<idx_t>();
			CollectSljitTypedExpressionTreeReferences(value, null_refs);
			for (auto source_index : null_refs) {
				if (!rejects(source_index)) {
					update.null_refs.push_back(source_index);
				}
			}
			std::sort(update.null_refs.begin(), update.null_refs.end());
			// a value that a NULL source does not make NULL updates at rows no mask of its sources keeps
			choice.simd_updates_nullable = choice.simd_updates_nullable && SljitTypedExpressionTreeIsNullStrict(value);
			choice.simd_updates_skip_nulls = choice.simd_updates_skip_nulls || !update.null_refs.empty();
		}
		if (kind == AggregatePrimitiveUpdateKind::SUM_INT64 && tree) {
			update.payload = guarded ? tree->children[1].get() : tree.get();
			simd_sum_count++;
		} else {
			packable =
			    kind == AggregatePrimitiveUpdateKind::COUNT_STAR ||
			    (kind == AggregatePrimitiveUpdateKind::COUNT && (guarded || codegen_plan.counts_validity[payload_idx]));
		}
		choice.simd_updates.push_back(update);
	}
	if (packable && simd_sum_count <= MAX_PACKED_SUMS) {
		// one plan for every mask of the loop: the predicate's and the guards'
		const auto masks = MakeSljitTreeAnd(std::move(simd_masks));
		// the sums' value widths under a mask of mask_scale, each its own width first, or none that fits
		auto plan_updates = [&](const SljitTypedExpressionTreeSimdPlan &mask_plan) {
			idx_t payload_constants = 0;
			idx_t payload_temps = 0;
			bool wide_sum = false;
			for (auto &update : choice.simd_updates) {
				if (!update.payload) {
					continue;
				}
				SljitTypedExpressionTreeSimdPlan value_plan;
				for (sljit_s32 scale = mask_plan.elem_scale; scale <= 3 && !value_plan.supported; scale++) {
					value_plan = TryPlanSljitTypedExpressionTreeSimdValue(*update.payload, scale);
				}
				if (!value_plan.supported) {
					return false;
				}
				update.scale = value_plan.elem_scale;
				payload_constants += value_plan.constant_count;
				payload_temps = MaxValue(payload_temps, value_plan.max_live_temps);
				wide_sum = wide_sum || value_plan.elem_scale != mask_plan.elem_scale;
			}
			// a value's own copy and, for a wide sum, its half mask
			const auto value_registers = payload_constants + payload_temps + 2 * simd_sum_count +
			                             (simd_sum_count > 0 ? 1 : 0) + (wide_sum ? 2 : 0);
			const auto valid_registers =
			    value_registers + PlanSljitSimdUpdateMasks(choice.simd_updates, false).CountRegisters();
			const auto nullable_registers = value_registers + SLJIT_SIMD_NULLABLE_UPDATE_REGISTERS +
			                                PlanSljitSimdUpdateMasks(choice.simd_updates, true).CountRegisters();
			const auto available =
			    idx_t(SLJIT_NUMBER_OF_VECTOR_REGISTERS) - SljitTypedExpressionTreeSimdMaskRegisterCount(mask_plan);
			if (valid_registers > available) {
				return false;
			}
			choice.simd_updates_nullable = choice.simd_updates_nullable && nullable_registers <= available;
			choice.simd_update_registers =
			    choice.simd_updates_nullable ? MaxValue(valid_registers, nullable_registers) : valid_registers;
			return true;
		};
		// the lanes: the masks' own width, or 32 bits under 64-bit comparisons when a sum reads 32-bit values
		static constexpr std::array<std::pair<sljit_s32, bool>, 3> LANE_WIDTHS {{{2, false}, {3, false}, {2, true}}};
		for (auto &width : LANE_WIDTHS) {
			if (choice.simd_plan.supported) {
				break;
			}
			const auto scale = width.first;
			auto mask_plan = TryPlanSljitTypedExpressionTreeSimd(*masks, scale, true, width.second);
			const bool widens = scale == 2 && simd_sum_count > 0 && !GetSljitTargetCapabilities().IsArm64();
			if (mask_plan.supported && mask_plan.elem_scale == scale && !widens && plan_updates(mask_plan)) {
				choice.simd_plan = std::move(mask_plan);
			}
		}
		choice.simd_is_aggregate = choice.simd_plan.supported;
	}
	// Hybrid: when no fully-packed form fits the payloads, the predicate mask can
	// still vectorize with the payload work staying scalar per matching lane.
	// a DOUBLE sum's running value lives in a float register, which the vector registers overlap
	for (auto &descriptor : codegen_plan.payload_descriptors) {
		if (descriptor.primitive_kind == AggregatePrimitiveUpdateKind::SUM_DOUBLE) {
			choice.double_sum_count++;
		}
	}
	if (!choice.simd_plan.supported && codegen_plan.fast_path_supported && choice.double_sum_count == 0) {
		auto predicate_plan = TryPlanSljitTypedExpressionTreeSimd(predicate);
		if (SljitTypedExpressionTreeSimdHybridFilterProfitable(predicate_plan)) {
			choice.simd_plan = predicate_plan;
			choice.simd_is_hybrid = true;
		}
	}
	// An AND whose leading children pack while the others do not (a string match, say): a flat batch without NULLs
	// appends the rows of each lane group the packed children keep to a selection, with no branch that depends on the
	// rows, and runs the others and the updates on those rows alone (the select's packed prefix). Every row
	// would otherwise run every child
	if (!choice.simd_plan.supported && codegen_plan.fast_path_supported && choice.double_sum_count == 0) {
		auto prefix = TryPlanSljitTypedExpressionTreePackedPrefix(predicate);
		if (prefix.supported) {
			choice.packed_prefix = std::move(prefix.packed_prefix);
			choice.prefix_plan = std::move(prefix.simd);
			choice.residual_begin = prefix.residual_begin;
		}
	}
	// A batch with NULLs runs the same packed loops with lane-expanded validity masks: the predicate's mask ANDs those
	// of the sources whose NULL rejects the row, and each packed update those of the sources whose NULL skips it
	if (choice.simd_is_aggregate) {
		choice.simd_validity_refs = rejecting_columns;
		choice.simd_nullable_ok = choice.simd_updates_nullable;
	} else {
		choice.simd_updates.clear();
		choice.simd_updates_skip_nulls = false;
	}
	// The hybrid loop has one mask for all its scalar updates. It skips the NULLs of a single null-strict payload too
	// (they make its value NULL, which a sum or a count ignores). A batch that brings a validity mask for a payload
	// source the mask does not cover (simd_unmasked_refs) runs row by row
	if (choice.simd_is_hybrid && choice.simd_plan.nullable_capable) {
		choice.simd_validity_refs = rejecting_columns;
		choice.simd_nullable_ok = true;
		for (idx_t payload_idx = 0; payload_idx < payloads.size(); payload_idx++) {
			if (codegen_plan.payload_descriptors[payload_idx].primitive_kind ==
			    AggregatePrimitiveUpdateKind::COUNT_STAR) {
				continue;
			}
			vector<idx_t> payload_refs;
			CollectSljitTypedExpressionTreeReferences(*payloads[payload_idx].expression_tree, payload_refs);
			for (auto source_index : payload_refs) {
				if (payloads.size() == 1 &&
				    SljitTypedExpressionTreeIsNullStrict(*payloads[payload_idx].expression_tree)) {
					AddSljitTypedKnownValidSource(choice.simd_validity_refs, source_index);
				} else if (!rejects(source_index)) {
					AddSljitTypedKnownValidSource(choice.simd_unmasked_refs, source_index);
				}
			}
		}
	}
	return choice;
}

bool SljitUngroupedUpdateRunsPacked(const ExecutionExpressionIR &predicate,
                                    const vector<SljitNativeRegionExpressionPlan> &payloads,
                                    const vector<ExecutionRegionAggregateInput> &aggregates) {
	SljitFilteredFusedPrimitiveAggregateCodegenPlan codegen_plan;
	if (!BuildSljitFilteredFusedPrimitiveAggregateCodegenPlan(predicate, payloads, aggregates, codegen_plan)) {
		return false;
	}
	const vector<sljit_sw> no_offsets(payloads.size(), -1);
	return ChooseSljitUngroupedLoops(predicate, payloads, codegen_plan, no_offsets, no_offsets, no_offsets)
	    .simd_is_aggregate;
}

unique_ptr<ExecutionRegionCodeHandle> BuildSljitNativeFilteredUngroupedFusedPrimitiveAggregateUpdate(
    const ExecutionExpressionIR &predicate, const vector<SljitNativeRegionExpressionPlan> &payloads,
    const vector<ExecutionRegionAggregateInput> &aggregates, SljitNativeAggregateUpdateFunction &function,
    bool &fast_null_rows, string &error) {
	SljitFilteredFusedPrimitiveAggregateCodegenPlan codegen_plan;
	if (!BuildSljitFilteredFusedPrimitiveAggregateCodegenPlan(predicate, payloads, aggregates, codegen_plan)) {
		error = "unsupported filtered fused aggregate payload shape";
		return nullptr;
	}

	auto compiler = sljit_create_compiler(nullptr);
	if (!compiler) {
		error = "failed to create SLJIT compiler";
		return nullptr;
	}

	const auto tree_local_size = SljitTypedExpressionTreeSpillSize(codegen_plan.tree_node_count);
	vector<sljit_sw> local_count_offsets(payloads.size(), -1);
	vector<sljit_sw> local_sum_offsets(payloads.size(), -1);
	vector<sljit_sw> local_sum_upper_offsets(payloads.size(), -1);
	vector<sljit_sw> saw_value_offsets(payloads.size(), -1);
	sljit_sw local_size = tree_local_size;
	for (idx_t payload_idx = 0; payload_idx < payloads.size(); payload_idx++) {
		local_count_offsets[payload_idx] = local_size;
		local_size += NumericCast<sljit_sw>(sizeof(sljit_sw));
		auto kind = codegen_plan.payload_descriptors[payload_idx].primitive_kind;
		if (AggregatePrimitiveFacts(kind).IsCount()) {
			continue;
		}
		// a sum of 128-bit values adds its rows into the state, whose address the slot holds
		local_sum_offsets[payload_idx] = local_size;
		local_size += NumericCast<sljit_sw>(sizeof(sljit_sw));
		if (codegen_plan.payload_descriptors[payload_idx].IsDoubleWord()) {
			continue;
		}
		if (kind == AggregatePrimitiveUpdateKind::SUM_HUGEINT) {
			local_sum_upper_offsets[payload_idx] = local_size;
			local_size += NumericCast<sljit_sw>(sizeof(sljit_sw));
		}
		saw_value_offsets[payload_idx] = local_size;
		local_size += NumericCast<sljit_sw>(sizeof(sljit_sw));
	}

	auto choice = ChooseSljitUngroupedLoops(predicate, payloads, codegen_plan, local_count_offsets, local_sum_offsets,
	                                        saw_value_offsets);
	fast_null_rows = choice.null_checked;
	sljit_sw simd_mask_offset = 0;
	sljit_s32 simd_scratches = 5;
	sljit_sw prefix_selection_offset = 0;
	sljit_sw prefix_tables_offset = 0;
	sljit_sw prefix_tail_offset = 0;
	sljit_sw prefix_end_offset = 0;
	sljit_sw prefix_residual_offset = 0;
	if (choice.packed_prefix) {
		prefix_selection_offset = (local_size + 15) & ~sljit_sw(15);
		local_size = prefix_selection_offset + NumericCast<sljit_sw>(STANDARD_VECTOR_SIZE * sizeof(sel_t));
		prefix_tables_offset = local_size;
		prefix_tail_offset = prefix_tables_offset + NumericCast<sljit_sw>(sizeof(sljit_sw));
		prefix_end_offset = prefix_tail_offset + NumericCast<sljit_sw>(sizeof(sljit_sw));
		prefix_residual_offset = prefix_end_offset + NumericCast<sljit_sw>(sizeof(sljit_sw));
		local_size = prefix_residual_offset + NumericCast<sljit_sw>(sizeof(sljit_sw));
		const auto vector_regs =
		    SljitTypedExpressionTreeSimdMaskRegisterCount(choice.prefix_plan) + SLJIT_SIMD_COMPACT_VECTOR_REGISTERS;
		simd_scratches = 5 | SLJIT_ENTER_VECTOR(NumericCast<sljit_s32>(vector_regs));
	}
	if (choice.simd_plan.supported) {
		simd_mask_offset = (local_size + 15) & ~sljit_sw(15);
		local_size = simd_mask_offset + 16;
		// The masks' constants, all-ones, peak live temporaries, and what the updates hold. The hybrid loop keeps its
		// ARM64 mask reducer, and the lane bits and expanded validity of a batch with NULLs
		auto vector_regs =
		    SljitTypedExpressionTreeSimdMaskRegisterCount(choice.simd_plan) +
		    (choice.simd_is_hybrid ? idx_t(choice.simd_nullable_ok ? 3 : 1) : choice.simd_update_registers);
		simd_scratches = 5 | SLJIT_ENTER_VECTOR(NumericCast<sljit_s32>(vector_regs));
	}

	// A flat batch with NULLs ANDs the validity of every source the rows read into one mask before its rows
	const sljit_sw combined_validity_offset = local_size;
	local_size += NumericCast<sljit_sw>(STANDARD_VECTOR_SIZE / ValidityMask::BITS_PER_VALUE * sizeof(validity_t));

	// The scalar loops hold the most used sources' data pointers in registers instead of loading them from the
	// source array for every reference of every row
	vector<SljitTypedExpressionTreeLoopHoist> data_hoists;
	// the generic loop calls helpers, so the hoisted pointers take saved registers
	SljitKernelFrame hoist_frame(5, GetSljitNativeVectorRegisterLayout().saved_register_count, true);
	vector<sljit_s32> hoist_registers;
	for (idx_t hoist_idx = 0; hoist_idx < 2; hoist_idx++) {
		if (auto reg = hoist_frame.AllocateRegister()) {
			hoist_registers.push_back(reg);
		}
	}
	if (!hoist_registers.empty()) {
		vector<reference<const ExecutionExpressionIR>> expressions {predicate};
		for (idx_t payload_idx = 0; payload_idx < payloads.size(); payload_idx++) {
			if (codegen_plan.payload_descriptors[payload_idx].primitive_kind !=
			    AggregatePrimitiveUpdateKind::COUNT_STAR) {
				expressions.push_back(*payloads[payload_idx].expression_tree);
			}
		}
		data_hoists = BuildSljitExpressionSourceDataPointerHoists(expressions, hoist_registers, 1);
	}
	const auto hoisted_saved_register_count =
	    data_hoists.empty() ? GetSljitNativeVectorRegisterLayout().saved_register_count : hoist_frame.SavedCount();
	{
		vector<reference<const ExecutionExpressionIR>> expressions {predicate};
		for (auto &payload : payloads) {
			if (payload.expression_tree) {
				expressions.push_back(*payload.expression_tree);
			}
		}
		AppendSljitTypedExpressionTreeConstantHoists(expressions, data_hoists, local_size);
		AppendSljitTypedExpressionTreeStringMatchHoists(expressions, data_hoists, local_size);
		vector<idx_t> sources;
		for (auto &expression : expressions) {
			CollectSljitTypedExpressionTreeReferences(expression.get(), sources);
		}
		AppendSljitTypedExpressionTreeSelectionHoists(sources, data_hoists, local_size);
	}
	auto logical_selection = SljitOperand::Stack(local_size);
	local_size += NumericCast<sljit_sw>(sizeof(sljit_sw));
	// the sources whose NULLs skip an update, each with a word of the guarded loops' sample
	vector<idx_t> payload_sources;
	for (idx_t payload_idx = 0; payload_idx < payloads.size(); payload_idx++) {
		if (codegen_plan.payload_descriptors[payload_idx].has_payload) {
			CollectSljitTypedExpressionTreeReferences(*payloads[payload_idx].expression_tree, payload_sources);
		}
	}
	const auto guard_probe_offset = local_size;
	if (choice.guard_predicate || choice.guard_null_rows) {
		local_size += NumericCast<sljit_sw>((4 + payload_sources.size()) * sizeof(sljit_sw));
	}
	const auto hoists = data_hoists.empty() ? nullptr : &data_hoists;
	// The loops that call no helper keep each payload's running sum in a frame register past the five every emitter
	// uses, else a stack slot of its own: a register spares the row the store-to-load chain on the previous row's
	// update. Each loop zeroes them on entry and adds them into the payloads' slots on its exits. A sum's count only
	// tells whether it saw a value: a sum that adds every row the loop accepts reads the loop's row count, which
	// COUNT(*) counts too, and a sum that may skip a row (a NULL value) sets its bit in one presence mask. A COUNT is a
	// sum without a value whose count is its result: one that may skip a row counts in a register of its own. A guarded
	// payload CASE WHEN c THEN v END (SljitTypedExpressionTreeIsFastGuardedValue) takes no branch on rows without
	// NULLs: its count adds c, and its sum adds v masked by c, kept in a free register or else a stack slot. A DOUBLE
	// sum's float register starts from the stack slot's running value and stores back to it, so its rows add in source
	// order
	struct AccumulatorRegisters {
		//! the loop's row count, for COUNT(*) and a sum that adds every accepted row, or a COUNT's own count
		SljitOperand count {};
		bool own_count = false;
		//! the presence mask and the sum's bit in it, for a sum that may skip a row
		SljitOperand presence {};
		sljit_sw presence_bit = 0;
		SljitOperand lower {};
		SljitOperand upper {};
		//! a DOUBLE sum's float register
		sljit_s32 double_lower = 0;
		bool guarded = false;
	};
	// FR0 and FR1 hold the trees' DOUBLE operands
	static constexpr sljit_s32 FIRST_DOUBLE_ACCUMULATOR = 2;
	static constexpr idx_t MAX_DOUBLE_ACCUMULATORS = 4;
	struct AccumulatorLayout {
		vector<AccumulatorRegisters> payloads;
		SljitOperand row_count {};
		//! the mask a guarded sum's value is kept by
		SljitOperand guard {};
		//! the predicate's outcome at a guarded row, for each payload to join with its condition and validity; none
		//! without a predicate, or where no payload has either
		SljitOperand outcome {};
		bool fits = false;
		sljit_s32 scratch_register_count = 0;
		sljit_s32 saved_register_count = 0;
		sljit_sw local_size = 0;
	};
	auto plan_accumulator_layout = [&](bool sums_skip_null_rows) {
		AccumulatorLayout layout;
		layout.payloads.resize(payloads.size());
		if (!codegen_plan.fast_path_supported) {
			return layout;
		}
		if (choice.double_sum_count > MAX_DOUBLE_ACCUMULATORS) {
			return layout;
		}
		// whether a row without NULLs may leave a payload without a value
		auto branches = [&](idx_t payload_idx) {
			return codegen_plan.payload_descriptors[payload_idx].primitive_kind !=
			           AggregatePrimitiveUpdateKind::COUNT_STAR &&
			       !codegen_plan.payloads[payload_idx].fast_path.fast_path_supported;
		};
		auto may_skip = [&](idx_t payload_idx) {
			return branches(payload_idx) ||
			       (sums_skip_null_rows && codegen_plan.payload_descriptors[payload_idx].primitive_kind !=
			                                   AggregatePrimitiveUpdateKind::COUNT_STAR);
		};
		auto is_count = [&](idx_t payload_idx) {
			return codegen_plan.payload_descriptors[payload_idx].primitive_kind == AggregatePrimitiveUpdateKind::COUNT;
		};
		// only a count and a 64-bit integer or DOUBLE sum are cheap enough to update on every row. The rows take no
		// branch only when no payload keeps one: a payload that still branches predicts its condition from the others'
		// branch history
		auto guardable = [&](idx_t payload_idx) {
			auto kind = codegen_plan.payload_descriptors[payload_idx].primitive_kind;
			auto &tree = payloads[payload_idx].expression_tree;
			return (kind == AggregatePrimitiveUpdateKind::COUNT || kind == AggregatePrimitiveUpdateKind::SUM_INT64 ||
			        kind == AggregatePrimitiveUpdateKind::SUM_DOUBLE) &&
			       tree && SljitTypedExpressionTreeIsFastGuardedValue(*tree);
		};
		bool any_row_counted = false;
		bool any_presence = false;
		bool guard_rows = true;
		for (idx_t payload_idx = 0; payload_idx < payloads.size(); payload_idx++) {
			any_presence = any_presence || (may_skip(payload_idx) && !is_count(payload_idx));
			any_row_counted = any_row_counted || !may_skip(payload_idx);
			guard_rows = guard_rows && (!branches(payload_idx) || guardable(payload_idx));
		}
		SljitKernelFrame frame(5, hoisted_saved_register_count);
		frame.ReserveLocal(local_size);
		sljit_s32 next_float_register = FIRST_DOUBLE_ACCUMULATOR;
		layout.row_count = any_row_counted ? frame.AllocateCarried() : SljitOperand {};
		const auto presence_mask = any_presence ? frame.AllocateCarried() : SljitOperand {};
		sljit_sw next_presence_bit = 0;
		bool guarded_presence = false;
		for (idx_t payload_idx = 0; payload_idx < payloads.size(); payload_idx++) {
			auto kind = codegen_plan.payload_descriptors[payload_idx].primitive_kind;
			auto &accumulator = layout.payloads[payload_idx];
			if (!may_skip(payload_idx)) {
				accumulator.count = layout.row_count;
			} else if (is_count(payload_idx)) {
				accumulator.count = frame.AllocateCarried();
				accumulator.own_count = true;
			} else {
				accumulator.presence = presence_mask;
				accumulator.presence_bit = next_presence_bit++;
			}
			if (kind == AggregatePrimitiveUpdateKind::SUM_DOUBLE) {
				accumulator.double_lower = SLJIT_FR(next_float_register++);
			} else if (!AggregatePrimitiveFacts(kind).IsCount() &&
			           !codegen_plan.payload_descriptors[payload_idx].IsDoubleWord()) {
				accumulator.lower = frame.AllocateCarried();
				if (kind == AggregatePrimitiveUpdateKind::SUM_HUGEINT) {
					accumulator.upper = frame.AllocateCarried();
				}
			}
			accumulator.guarded = guard_rows && branches(payload_idx);
			guarded_presence = guarded_presence || (accumulator.guarded && accumulator.presence.operand);
		}
		if (guarded_presence || (sums_skip_null_rows ? choice.guard_null_rows : choice.guard_predicate)) {
			layout.guard = frame.AllocateCarried();
		}
		if (sums_skip_null_rows ? choice.guard_null_rows && !SljitExpressionIRIsTrue(predicate)
		                        : choice.guard_predicate && choice.payload_conditions) {
			layout.outcome = frame.AllocateCarried();
		}
		layout.fits = next_presence_bit < sljit_sw(8 * sizeof(sljit_sw));
		layout.scratch_register_count = frame.ScratchCount();
		layout.saved_register_count = frame.SavedCount();
		layout.local_size = frame.LocalSize();
		return layout;
	};
	const auto row_accumulators = plan_accumulator_layout(false);
	const auto null_row_accumulators = plan_accumulator_layout(true);
	auto saved_register_count = hoisted_saved_register_count;
	sljit_s32 accumulator_scratch_register_count = 5;
	for (auto layout : {&row_accumulators, &null_row_accumulators}) {
		if (layout->fits) {
			accumulator_scratch_register_count =
			    MaxValue(accumulator_scratch_register_count, layout->scratch_register_count);
			saved_register_count = MaxValue(saved_register_count, layout->saved_register_count);
			local_size = MaxValue(local_size, layout->local_size);
		}
	}
	if (row_accumulators.fits || null_row_accumulators.fits) {
		// the registers the accumulators leave hold what a selected row reads besides its values: the selections and
		// the string matches' results, then the constants
		SljitKernelFrame left(accumulator_scratch_register_count, saved_register_count);
		auto hold = [&](SljitOperand &location) {
			if (auto reg = left.AllocateRegister()) {
				location = SljitOperand::Register(reg);
			}
		};
		hold(logical_selection);
		for (auto &hoist : data_hoists) {
			if (hoist.string_match || hoist.selection_source != DConstants::INVALID_INDEX) {
				hold(hoist.location);
			}
		}
		for (auto &hoist : data_hoists) {
			if (hoist.IsConstant()) {
				hold(hoist.location);
			}
		}
		accumulator_scratch_register_count = left.ScratchCount();
		saved_register_count = left.SavedCount();
		simd_scratches = (simd_scratches & ~sljit_s32(0xff)) | accumulator_scratch_register_count;
		if (choice.double_sum_count != 0) {
			simd_scratches =
			    (simd_scratches & ~sljit_s32(0xff00)) |
			    SLJIT_ENTER_FLOAT(FIRST_DOUBLE_ACCUMULATOR + NumericCast<sljit_s32>(choice.double_sum_count));
		}
	}
	sljit_emit_enter(compiler, 0, SLJIT_ARGS1V(P), SljitTypedExpressionTreeEnterScratches(simd_scratches),
	                 saved_register_count, local_size);
	EmitInitSljitNativeVectorLoop(compiler);
	for (idx_t payload_idx = 0; payload_idx < payloads.size(); payload_idx++) {
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_SP), local_count_offsets[payload_idx], SLJIT_IMM, 0);
		if (codegen_plan.payload_descriptors[payload_idx].primitive_kind == AggregatePrimitiveUpdateKind::SUM_DOUBLE) {
			EmitUngroupedAggregateLoadDoubleSum(compiler, payload_idx, local_sum_offsets[payload_idx]);
			sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_SP), saw_value_offsets[payload_idx], SLJIT_IMM, 0);
		} else if (codegen_plan.payload_descriptors[payload_idx].IsDoubleWord()) {
			EmitUngroupedAggregateLoadHugeintState(compiler, payload_idx, local_sum_offsets[payload_idx]);
		} else if (local_sum_offsets[payload_idx] >= 0) {
			sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_SP), local_sum_offsets[payload_idx], SLJIT_IMM, 0);
			if (local_sum_upper_offsets[payload_idx] >= 0) {
				sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_SP), local_sum_upper_offsets[payload_idx],
				               SLJIT_IMM, 0);
			}
			sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_SP), saw_value_offsets[payload_idx], SLJIT_IMM, 0);
		}
	}
	EmitInitSljitNativeVectorSourceArrays(compiler);
	for (auto &hoist : data_hoists) {
		if (hoist.source_index != DConstants::INVALID_INDEX) {
			sljit_emit_op1(compiler, SLJIT_MOV_P, hoist.location.operand, 0, SLJIT_MEM1(SLJIT_S5),
			               SljitPointerArrayOffset(hoist.source_index));
		}
	}
	EmitSljitTypedExpressionTreeConstantHoists(compiler, data_hoists);

	vector<SljitArithmeticOverflowSite> overflows;
	// The registers the loop being emitted keeps its accumulators in, or none: it zeroes them on entry and adds them
	// into the stack slots on every exit (end_register_accumulators)
	optional_ptr<const AccumulatorLayout> accumulators;
	auto emit_count = [&](idx_t payload_idx) {
		if (!accumulators) {
			EmitSljitAggregateIncrementLocalCount(compiler, local_count_offsets[payload_idx]);
			return;
		}
		auto &accumulator = accumulators->payloads[payload_idx];
		if (accumulator.presence.operand) {
			auto &presence = accumulator.presence;
			sljit_emit_op2(compiler, SLJIT_OR, presence.operand, presence.operand_w, presence.operand,
			               presence.operand_w, SLJIT_IMM, sljit_sw(1) << accumulator.presence_bit);
		} else if (accumulator.own_count) {
			auto &count = accumulator.count;
			sljit_emit_op2(compiler, SLJIT_ADD, count.operand, count.operand_w, count.operand, count.operand_w,
			               SLJIT_IMM, 1);
		}
	};
	// a row the loop accepts: the row count counts it for COUNT(*) and every sum that adds it
	auto emit_row_accepted = [&]() {
		if (accumulators && accumulators->row_count.operand) {
			auto &count = accumulators->row_count;
			sljit_emit_op2(compiler, SLJIT_ADD, count.operand, count.operand_w, count.operand, count.operand_w,
			               SLJIT_IMM, 1);
		}
	};
	// a payload's value at a row: a machine word in R2, or a 128-bit column's words in R2 and R3
	auto emit_value = [&](idx_t payload_idx, const SljitTreeRowAccess &row, vector<sljit_jump *> &null_exits) {
		auto &tree = *payloads[payload_idx].expression_tree;
		if (codegen_plan.payload_descriptors[payload_idx].IsDoubleWord()) {
			EmitSljitTypedExpressionTreeHugeintReferenceRegs(compiler, tree.ref_index, row, null_exits);
			return;
		}
		idx_t spill_index = 0;
		EmitSljitTypedExpressionTreeValueReg(compiler, tree, spill_index, overflows, row, null_exits);
	};
	// adds the value emit_value loaded to the payload's sum
	auto emit_add_value = [&](idx_t payload_idx) {
		auto kind = codegen_plan.payload_descriptors[payload_idx].primitive_kind;
		if (codegen_plan.payload_descriptors[payload_idx].IsDoubleWord()) {
			sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_SP), local_sum_offsets[payload_idx]);
			EmitSljitAccumulateHugeintWords(compiler, SLJIT_R0, offsetof(hugeint_t, lower), offsetof(hugeint_t, upper),
			                                SLJIT_R2, SLJIT_R3);
		} else if (!accumulators) {
			EmitUngroupedAggregateAccumulate(compiler, kind, local_sum_offsets[payload_idx],
			                                 local_sum_upper_offsets[payload_idx], saw_value_offsets[payload_idx],
			                                 SLJIT_R2);
		} else if (kind == AggregatePrimitiveUpdateKind::SUM_HUGEINT) {
			// the carry pair works on registers: a half in a stack slot is loaded into R0 or R1 and stored back
			auto &accumulator = accumulators->payloads[payload_idx];
			const auto lower = SljitKernelFrameRegister(compiler, accumulator.lower, SLJIT_R0);
			const auto upper = SljitKernelFrameRegister(compiler, accumulator.upper, SLJIT_R1);
			EmitUngroupedAggregateAccumulateHugeintInt64Regs(compiler, lower, upper, SLJIT_R2);
			for (auto half : {std::make_pair(accumulator.lower, lower), std::make_pair(accumulator.upper, upper)}) {
				if (half.first.operand & SLJIT_MEM) {
					sljit_emit_op1(compiler, SLJIT_MOV, half.first.operand, half.first.operand_w, half.second, 0);
				}
			}
		} else if (kind == AggregatePrimitiveUpdateKind::SUM_DOUBLE) {
			auto &accumulator = accumulators->payloads[payload_idx];
			sljit_emit_fcopy(compiler, SLJIT_COPY_TO_F64, SLJIT_FR0, SLJIT_R2);
			sljit_emit_fop2(compiler, SLJIT_ADD_F64, accumulator.double_lower, 0, accumulator.double_lower, 0,
			                SLJIT_FR0, 0);
		} else {
			auto &lower = accumulators->payloads[payload_idx].lower;
			sljit_emit_op2(compiler, SLJIT_ADD, lower.operand, lower.operand_w, lower.operand, lower.operand_w,
			               SLJIT_R2, 0);
		}
	};
	// keeps the payload's value in R2 where the guard is all ones and leaves the value its sum adds as nothing
	// elsewhere: an integer 0, a DOUBLE -0.0 (which adds to any sum, -0.0 too, without changing it)
	auto emit_mask_value = [&](idx_t payload_idx, const SljitOperand &guard) {
		if (codegen_plan.payload_descriptors[payload_idx].primitive_kind != AggregatePrimitiveUpdateKind::SUM_DOUBLE) {
			sljit_emit_op2(compiler, SLJIT_AND, SLJIT_R2, 0, SLJIT_R2, 0, guard.operand, guard.operand_w);
			return;
		}
		const sljit_sw sign = NumericLimits<int64_t>::Minimum();
		sljit_emit_op2(compiler, SLJIT_XOR, SLJIT_R2, 0, SLJIT_R2, 0, SLJIT_IMM, sign);
		sljit_emit_op2(compiler, SLJIT_AND, SLJIT_R2, 0, SLJIT_R2, 0, guard.operand, guard.operand_w);
		sljit_emit_op2(compiler, SLJIT_XOR, SLJIT_R2, 0, SLJIT_R2, 0, SLJIT_IMM, sign);
	};
	// the value emit_value loaded updates its aggregate: a sum adds and counts it, a COUNT only counts it
	auto emit_accumulate = [&](idx_t payload_idx) {
		if (codegen_plan.payload_descriptors[payload_idx].primitive_kind != AggregatePrimitiveUpdateKind::COUNT) {
			emit_add_value(payload_idx);
		}
		emit_count(payload_idx);
	};
	// a payload's update in registers without a branch, at a row that updates it where the outcome (none: at every
	// row), the payload's own condition and the validity of its value's sources all hold: its count adds what they
	// decide, its sum the value that keeps
	auto emit_accumulate_by_outcome = [&](idx_t payload_idx, const SljitTreeRowAccess &row,
	                                      const SljitOperand &outcome) {
		auto &accumulator = accumulators->payloads[payload_idx];
		if (codegen_plan.payload_descriptors[payload_idx].primitive_kind == AggregatePrimitiveUpdateKind::COUNT &&
		    !accumulator.own_count) {
			// the row count is its count
			return;
		}
		auto &guard = accumulators->guard;
		const SljitUngroupedPayloadParts parts(*payloads[payload_idx].expression_tree);
		// what the terms so far decide: the last one in R2, those before it in the guard (outcome before any)
		SljitOperand decided = outcome;
		bool term_loaded = false;
		auto begin_term = [&]() {
			if (term_loaded) {
				if (decided.operand) {
					sljit_emit_op2(compiler, SLJIT_AND, guard.operand, guard.operand_w, decided.operand,
					               decided.operand_w, SLJIT_R2, 0);
				} else {
					sljit_emit_op1(compiler, SLJIT_MOV, guard.operand, guard.operand_w, SLJIT_R2, 0);
				}
				decided = guard;
			}
			term_loaded = true;
		};
		if (parts.condition) {
			begin_term();
			idx_t spill_index = 0;
			if (row.nullable) {
				EmitSljitTypedExpressionTreeAcceptReg(compiler, {*parts.condition}, spill_index, overflows, row);
			} else {
				vector<sljit_jump *> null_exits;
				EmitSljitTypedExpressionTreeValueReg(compiler, *parts.condition, spill_index, overflows, row,
				                                     null_exits);
				D_ASSERT(null_exits.empty());
			}
		}
		if (row.nullable) {
			vector<idx_t> sources;
			CollectSljitTypedExpressionTreeReferences(parts.value, sources);
			for (auto source_index : sources) {
				begin_term();
				EmitSljitTypedExpressionTreeFastSourceValidBit(compiler, source_index, row.index_mode, row.hoists);
			}
		}
		if (!term_loaded) {
			sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R2, 0, decided.operand ? decided.operand : SLJIT_IMM,
			               decided.operand ? decided.operand_w : 1);
		} else if (decided.operand) {
			sljit_emit_op2(compiler, SLJIT_AND, SLJIT_R2, 0, SLJIT_R2, 0, decided.operand, decided.operand_w);
		}
		if (accumulator.own_count) {
			auto &count = accumulator.count;
			sljit_emit_op2(compiler, SLJIT_ADD, count.operand, count.operand_w, count.operand, count.operand_w,
			               SLJIT_R2, 0);
			return;
		}
		D_ASSERT(guard.operand);
		sljit_emit_op2(compiler, SLJIT_SUB, guard.operand, guard.operand_w, SLJIT_IMM, 0, SLJIT_R2, 0);
		// a sum that adds every row the predicate keeps reads the row count
		auto &presence = accumulator.presence;
		if (presence.operand) {
			if (accumulator.presence_bit != 0) {
				sljit_emit_op2(compiler, SLJIT_SHL, SLJIT_R2, 0, SLJIT_R2, 0, SLJIT_IMM, accumulator.presence_bit);
			}
			sljit_emit_op2(compiler, SLJIT_OR, presence.operand, presence.operand_w, presence.operand,
			               presence.operand_w, SLJIT_R2, 0);
		}
		// the value the row's bits hold, NULL or not
		auto value_row = row;
		value_row.nullable = false;
		idx_t spill_index = 0;
		vector<sljit_jump *> null_exits;
		EmitSljitTypedExpressionTreeValueReg(compiler, parts.value, spill_index, overflows, value_row, null_exits);
		D_ASSERT(null_exits.empty());
		emit_mask_value(payload_idx, guard);
		emit_add_value(payload_idx);
	};
	auto begin_register_accumulators = [&](bool null_rows) {
		auto &layout = null_rows ? null_row_accumulators : row_accumulators;
		if (!layout.fits) {
			return;
		}
		accumulators = &layout;
		auto zero = [&](const SljitOperand &value) {
			if (value.operand) {
				sljit_emit_op1(compiler, SLJIT_MOV, value.operand, value.operand_w, SLJIT_IMM, 0);
			}
		};
		for (idx_t payload_idx = 0; payload_idx < payloads.size(); payload_idx++) {
			auto &accumulator = layout.payloads[payload_idx];
			if (accumulator.double_lower) {
				sljit_emit_fmem(compiler, SLJIT_MOV_F64 | SLJIT_MEM_ALIGNED_32, accumulator.double_lower,
				                SLJIT_MEM1(SLJIT_SP), local_sum_offsets[payload_idx]);
			}
			zero(accumulator.lower);
			zero(accumulator.upper);
			if (accumulator.own_count) {
				zero(accumulator.count);
			}
			zero(accumulator.presence);
		}
		zero(layout.row_count);
	};
	// the loop's exits add its registers into the stack slots, then leave through the returned jump
	auto end_register_accumulators = [&](vector<sljit_jump *> exits) -> vector<sljit_jump *> {
		if (!accumulators) {
			return exits;
		}
		auto &layout = *accumulators;
		accumulators = nullptr;
		SetSljitJumpLabels(exits, sljit_emit_label(compiler));
		for (idx_t payload_idx = 0; payload_idx < payloads.size(); payload_idx++) {
			auto &accumulator = layout.payloads[payload_idx];
			if (accumulator.presence.operand) {
				// a sum's count only tells whether it saw a value: its presence bit
				auto &presence = accumulator.presence;
				sljit_emit_op2(compiler, SLJIT_LSHR, SLJIT_R0, 0, presence.operand, presence.operand_w, SLJIT_IMM,
				               accumulator.presence_bit);
				sljit_emit_op2(compiler, SLJIT_AND, SLJIT_R0, 0, SLJIT_R0, 0, SLJIT_IMM, 1);
				sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_MEM1(SLJIT_SP), local_count_offsets[payload_idx],
				               SLJIT_MEM1(SLJIT_SP), local_count_offsets[payload_idx], SLJIT_R0, 0);
			} else {
				auto &count = accumulator.count;
				sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_MEM1(SLJIT_SP), local_count_offsets[payload_idx],
				               SLJIT_MEM1(SLJIT_SP), local_count_offsets[payload_idx], count.operand, count.operand_w);
			}
			if (accumulator.double_lower) {
				sljit_emit_fmem(compiler, SLJIT_MOV_F64 | SLJIT_MEM_STORE | SLJIT_MEM_ALIGNED_32,
				                accumulator.double_lower, SLJIT_MEM1(SLJIT_SP), local_sum_offsets[payload_idx]);
				continue;
			}
			auto &lower = accumulator.lower;
			if (!lower.operand) {
				continue;
			}
			if (!accumulator.upper.operand) {
				sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_MEM1(SLJIT_SP), local_sum_offsets[payload_idx],
				               SLJIT_MEM1(SLJIT_SP), local_sum_offsets[payload_idx], lower.operand, lower.operand_w);
				continue;
			}
			// the halves in registers, a half in a stack slot loaded into R2 or R3
			const auto lower_reg = SljitKernelFrameRegister(compiler, lower, SLJIT_R2);
			const auto upper_reg = SljitKernelFrameRegister(compiler, accumulator.upper, SLJIT_R3);
			sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_SP), local_sum_offsets[payload_idx]);
			sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R1, 0, SLJIT_MEM1(SLJIT_SP),
			               local_sum_upper_offsets[payload_idx]);
			EmitSljitAddDoubleWord(compiler, SLJIT_R0, SLJIT_R1, lower_reg, upper_reg);
			sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_SP), local_sum_offsets[payload_idx], SLJIT_R0, 0);
			sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_SP), local_sum_upper_offsets[payload_idx], SLJIT_R1,
			               0);
		}
		return {sljit_emit_jump(compiler, SLJIT_JUMP)};
	};
	// the sources a row reads: the predicate's and the sums'
	vector<idx_t> row_source_refs;
	CollectSljitTypedExpressionTreeReferences(predicate, row_source_refs);
	for (idx_t payload_idx = 0; payload_idx < payloads.size(); payload_idx++) {
		if (codegen_plan.payload_descriptors[payload_idx].primitive_kind != AggregatePrimitiveUpdateKind::COUNT_STAR) {
			CollectSljitTypedExpressionTreeReferences(*payloads[payload_idx].expression_tree, row_source_refs);
		}
	}
	SljitRowShapeLoops loops(compiler, overflows, SljitLoopKernel::UNGROUPED_AGGREGATE);
	// an unfiltered aggregate's predicate is TRUE: its loops test nothing
	if (!SljitExpressionIRIsTrue(predicate)) {
		loops.predicate = &predicate;
	}
	loops.hoists = hoists;
	loops.logical_shape = true;
	loops.logical_selection = logical_selection;
	loops.flat_null_strategy =
	    choice.null_aware ? SljitFlatNullStrategy::NULL_AWARE : SljitFlatNullStrategy::COMBINED_MASK;
	loops.row_sources = row_source_refs;
	loops.combined_validity_offset = combined_validity_offset;
	// whether a flat batch with NULLs samples its first rows to choose between the hybrid loop and guarded rows
	const bool samples_null_prelude =
	    choice.simd_is_hybrid && choice.simd_nullable_ok && choice.guard_null_rows && null_row_accumulators.fits;
	// A loop that updates by rows that may be NULL keeps its sums in the registers of the layout that lets a sum skip a
	// row, for its rows without NULLs too: a loop has one layout, which its exits store. A loop over valid rows, and
	// the packed loop that masks the NULLs away, keeps them in the other layout
	loops.begin_shape = [&](SljitRowShape shape) {
		const bool null_rows = shape == SljitRowShape::SELECTED_NULLABLE || shape == SljitRowShape::LOGICAL_NULLABLE ||
		                       (shape == SljitRowShape::FLAT_NULLABLE &&
		                        (!choice.simd_nullable_ok || samples_null_prelude || choice.simd_updates_skip_nulls));
		begin_register_accumulators(null_rows);
	};
	loops.end_shape = [&](SljitRowShape, vector<sljit_jump *> exits) {
		return end_register_accumulators(std::move(exits));
	};
	// a payload's condition varies like a predicate: rows that may be NULL update by the payloads' outcomes even where
	// they branch on the predicate's
	const bool null_rows_by_outcome = choice.guard_null_rows && choice.payload_conditions && null_row_accumulators.fits;
	// A kept row's payload updates
	loops.emit_row = [&](SljitRowShape, const SljitTreeRowAccess &row) {
		D_ASSERT(!row.nullable || !accumulators || accumulators.get() == &null_row_accumulators);
		emit_row_accepted();
		for (idx_t payload_idx = 0; payload_idx < payloads.size(); payload_idx++) {
			auto kind = codegen_plan.payload_descriptors[payload_idx].primitive_kind;
			if (kind == AggregatePrimitiveUpdateKind::COUNT_STAR) {
				emit_count(payload_idx);
				continue;
			}
			if (accumulators && (row.nullable ? null_rows_by_outcome : accumulators->payloads[payload_idx].guarded)) {
				emit_accumulate_by_outcome(payload_idx, row, SljitOperand {});
				continue;
			}
			vector<sljit_jump *> payload_null;
			if (codegen_plan.counts_validity[payload_idx]) {
				if (row.nullable) {
					vector<idx_t> sources;
					CollectSljitTypedExpressionTreeReferences(*payloads[payload_idx].expression_tree, sources);
					for (auto source_index : sources) {
						payload_null.push_back(EmitJumpIfSljitTypedExpressionTreeFastSourceNull(
						    compiler, source_index, row.index_mode, row.hoists));
					}
				}
				emit_count(payload_idx);
				SetSljitJumpLabels(payload_null, sljit_emit_label(compiler));
				continue;
			}
			emit_value(payload_idx, row, payload_null);
			emit_accumulate(payload_idx);
			SetSljitJumpLabels(payload_null, sljit_emit_label(compiler));
		}
	};
	// a row's updates by the predicate's outcome in R2: the row count adds it, each sum its value masked by it
	loops.guards_valid_rows = choice.guard_predicate && row_accumulators.fits;
	// without a predicate, payloads with conditions update by their outcomes in every loop: nothing is left to sample
	loops.guards_nullable_rows =
	    choice.guard_null_rows && null_row_accumulators.fits && (loops.predicate || !choice.payload_conditions);
	if (loops.guards_valid_rows || loops.guards_nullable_rows) {
		loops.guard_probe_offset = guard_probe_offset;
		if (!choice.payload_conditions) {
			loops.guarded_null_sources = payload_sources;
		}
		// counting the outcome costs what branching on it does: a kernel that only counts runs every row guarded
		// (a packed loop runs where the sample chooses branching)
		// a guarded sum of a column costs a load, a mask and an add: it pays against a branch a sixteenth of the rows
		// mispredict
		loops.guards_every_batch = !choice.simd_plan.supported && !choice.payload_conditions;
		bool reference_payloads = true;
		for (idx_t payload_idx = 0; payload_idx < payloads.size(); payload_idx++) {
			auto kind = codegen_plan.payload_descriptors[payload_idx].primitive_kind;
			if (AggregatePrimitiveFacts(kind).IsCount()) {
				continue;
			}
			loops.guards_every_batch = false;
			auto &tree = payloads[payload_idx].expression_tree;
			reference_payloads = reference_payloads && tree && tree->kind == ExecutionExpressionIRKind::REFERENCE;
		}
		if (reference_payloads) {
			loops.guard_rare_shift = 4;
		}
		loops.emit_guarded_row = [&](SljitRowShape, const SljitTreeRowAccess &row) {
			auto &layout = row.nullable ? null_row_accumulators : row_accumulators;
			D_ASSERT(accumulators.get() == &layout);
			auto &guard = layout.guard;
			auto &outcome = layout.outcome;
			auto add_outcome = [&](const SljitOperand &count, sljit_s32 value, sljit_sw value_w) {
				sljit_emit_op2(compiler, SLJIT_ADD, count.operand, count.operand_w, count.operand, count.operand_w,
				               value, value_w);
			};
			if (layout.row_count.operand) {
				add_outcome(layout.row_count, SLJIT_R2, 0);
			}
			// one mask serves payloads that the predicate alone decides
			const bool shares_mask = !row.nullable && !choice.payload_conditions;
			if (shares_mask) {
				sljit_emit_op2(compiler, SLJIT_SUB, guard.operand, guard.operand_w, SLJIT_IMM, 0, SLJIT_R2, 0);
			} else if (outcome.operand) {
				sljit_emit_op1(compiler, SLJIT_MOV, outcome.operand, outcome.operand_w, SLJIT_R2, 0);
			}
			for (idx_t payload_idx = 0; payload_idx < payloads.size(); payload_idx++) {
				auto kind = codegen_plan.payload_descriptors[payload_idx].primitive_kind;
				if (kind == AggregatePrimitiveUpdateKind::COUNT_STAR) {
					continue;
				}
				if (!shares_mask) {
					emit_accumulate_by_outcome(payload_idx, row, outcome);
				} else if (!AggregatePrimitiveFacts(kind).IsCount()) {
					vector<sljit_jump *> null_exits;
					emit_value(payload_idx, row, null_exits);
					D_ASSERT(null_exits.empty());
					emit_mask_value(payload_idx, guard);
					emit_add_value(payload_idx);
				}
			}
		};
	}
	// the payload updates of a lane the packed predicate mask keeps
	auto emit_payload_updates = [&]() {
		loops.emit_row(SljitRowShape::FLAT_VALID, loops.Access(SljitRowShape::FLAT_VALID));
	};
	auto emit_packed_loop = [&](const vector<idx_t> *validity_refs, bool updates_skip_nulls) {
		if (choice.simd_is_aggregate) {
			// counts and sums full lane groups
			EmitSljitTypedExpressionTreeSimdAggregateLoop(compiler, SljitLoopKernel::UNGROUPED_AGGREGATE, predicate,
			                                              choice.simd_plan, choice.simd_updates, simd_mask_offset,
			                                              validity_refs, updates_skip_nulls, hoists);
		} else if (choice.simd_is_hybrid) {
			// the predicate mask packed, the payload updates scalar per kept lane
			EmitSljitTypedExpressionTreeSimdHybridFilterLoop(compiler, SljitLoopKernel::UNGROUPED_AGGREGATE, predicate,
			                                                 choice.simd_plan, simd_mask_offset, emit_payload_updates,
			                                                 validity_refs, hoists);
		}
	};
	// jumps where a source whose NULLs the packed loop does not mask brings some
	loops.prelude = [&](SljitRowShape shape) {
		if (shape == SljitRowShape::FLAT_VALID) {
			emit_packed_loop(nullptr, false);
			return;
		}
		auto unmasked = EmitSljitSourceNullsJumps(compiler, choice.simd_unmasked_refs);
		emit_packed_loop(&choice.simd_validity_refs, false);
		SetSljitJumpLabels(unmasked, sljit_emit_label(compiler));
	};
	// the hybrid's payload updates branch per kept lane, which a predicate that keeps few rows predicts and skips
	loops.prelude_branches = choice.simd_is_hybrid;
	loops.prelude_masks_nulls = samples_null_prelude;
	// A flat batch with NULLs runs the packed loops with a lane-expanded validity mask ANDed into the predicate mask,
	// and the scalar rows after them skip a row with a NULL in a masked source
	// The packed prefix over a batch without NULLs whose rows are the prefix sources' rows (no execute selection, the
	// prefix sources without selections of their own; other sources may have them, as a dictionary does): the full
	// lane groups' passing rows are appended to the stack selection, then each runs the residual and the updates, and
	// the rows past the last full group run the whole predicate. S3 and S4 hold the selection's base and count while
	// it fills, then S4 walks it while S3 holds each row's logical index, its row
	vector<idx_t> prefix_sources;
	if (choice.packed_prefix) {
		CollectSljitTypedExpressionTreeReferences(*choice.packed_prefix, prefix_sources);
	}
	auto emit_packed_prefix_shape = [&](SljitRowShape shape, vector<sljit_jump *> &exits) {
		const auto access = loops.Access(shape);
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_S1, 0, SLJIT_IMM, 0);
		vector<sljit_jump *> row_by_row;
		row_by_row.push_back(sljit_emit_cmp(compiler, SLJIT_LESS, SLJIT_S2, 0, SLJIT_IMM,
		                                    NumericCast<sljit_sw>(4 * choice.prefix_plan.lanes)));
		if (shape != SljitRowShape::FLAT_VALID) {
			sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S0),
			               offsetof(SljitNativeVectorInput, execute_sel));
			row_by_row.push_back(sljit_emit_cmp(compiler, SLJIT_NOT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0));
			auto no_selections = sljit_emit_cmp(compiler, SLJIT_EQUAL, SLJIT_S4, 0, SLJIT_IMM, 0);
			for (auto source_index : prefix_sources) {
				sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_R0, 0, SLJIT_MEM1(SLJIT_S4),
				               SljitPointerArrayOffset(source_index));
				row_by_row.push_back(sljit_emit_cmp(compiler, SLJIT_NOT_EQUAL, SLJIT_R0, 0, SLJIT_IMM, 0));
			}
			sljit_set_label(no_selections, sljit_emit_label(compiler));
		}
		sljit_get_local_base(compiler, SLJIT_S3, 0, prefix_selection_offset);
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_S4, 0, SLJIT_IMM, 0);
		sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_MEM1(SLJIT_SP), prefix_tables_offset, SLJIT_IMM,
		               reinterpret_cast<sljit_sw>(&GetSljitSimdCompactTables()));
		EmitSljitTypedExpressionTreeSimdCompactLoop(compiler, SljitLoopKernel::UNGROUPED_AGGREGATE,
		                                            *choice.packed_prefix, choice.prefix_plan, SLJIT_S3, SLJIT_S4,
		                                            SljitOperand::Stack(prefix_tables_offset));
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_SP), prefix_tail_offset, SLJIT_S1, 0);
		// the selection's end in R0 and then its slot, S4 its first row
		sljit_emit_op2(compiler, SLJIT_SHL, SLJIT_R0, 0, SLJIT_S4, 0, SLJIT_IMM, 2);
		sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_R0, 0, SLJIT_S3, 0, SLJIT_R0, 0);
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_SP), prefix_end_offset, SLJIT_R0, 0);
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_S4, 0, SLJIT_S3, 0);
		auto no_rows = sljit_emit_cmp(compiler, SLJIT_GREATER_EQUAL, SLJIT_S4, 0, SLJIT_R0, 0);
		auto row_loop = EmitSljitLoopHeadLabel(compiler);
		sljit_emit_op1(compiler, SLJIT_MOV_U32, SLJIT_S1, 0, SLJIT_MEM1(SLJIT_S4), 0);
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_S3, 0, SLJIT_S1, 0);
		if (loops.emit_guarded_row) {
			// the residual's outcome, which decides the updates without a branch: a residual that keeps rows at
			// random would mispredict one
			for (idx_t child_idx = choice.residual_begin; child_idx < predicate.children.size(); child_idx++) {
				idx_t spill_index = 0;
				vector<sljit_jump *> null_exits;
				EmitSljitTypedExpressionTreeValueReg(compiler, *predicate.children[child_idx], spill_index, overflows,
				                                     access, null_exits);
				D_ASSERT(null_exits.empty());
				if (child_idx > choice.residual_begin) {
					sljit_emit_op2(compiler, SLJIT_AND, SLJIT_R2, 0, SLJIT_R2, 0, SLJIT_MEM1(SLJIT_SP),
					               prefix_residual_offset);
				}
				if (child_idx + 1 < predicate.children.size()) {
					sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_SP), prefix_residual_offset, SLJIT_R2, 0);
				}
			}
			loops.emit_guarded_row(shape, access);
		} else {
			vector<sljit_jump *> rejected;
			for (idx_t child_idx = choice.residual_begin; child_idx < predicate.children.size(); child_idx++) {
				idx_t spill_index = 0;
				auto child_rejected = EmitSljitTypedExpressionTreeJumps(compiler, *predicate.children[child_idx], false,
				                                                        spill_index, overflows, access);
				rejected.insert(rejected.end(), child_rejected.begin(), child_rejected.end());
			}
			loops.emit_row(shape, access);
			SetSljitJumpLabels(rejected, sljit_emit_label(compiler));
		}
		sljit_emit_op2(compiler, SLJIT_ADD, SLJIT_S4, 0, SLJIT_S4, 0, SLJIT_IMM, sizeof(sel_t));
		sljit_set_label(sljit_emit_cmp(compiler, SLJIT_LESS, SLJIT_S4, 0, SLJIT_MEM1(SLJIT_SP), prefix_end_offset),
		                row_loop);
		sljit_set_label(no_rows, sljit_emit_label(compiler));
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_S1, 0, SLJIT_MEM1(SLJIT_SP), prefix_tail_offset);
		sljit_emit_op1(compiler, SLJIT_MOV_P, SLJIT_S4, 0, SLJIT_MEM1(SLJIT_S0),
		               offsetof(SljitNativeVectorInput, source_sel_array));
		SetSljitJumpLabels(row_by_row, sljit_emit_label(compiler));
		exits = loops.EmitShapeLoop(shape);
	};
	vector<sljit_jump *> packed_exits;
	loops.emit_shape = [&](SljitRowShape shape, vector<sljit_jump *> &exits) {
		if ((shape == SljitRowShape::FLAT_VALID || shape == SljitRowShape::SELECTED_VALID) && choice.packed_prefix) {
			emit_packed_prefix_shape(shape, exits);
			return true;
		}
		if (shape != SljitRowShape::FLAT_NULLABLE || !choice.simd_nullable_ok || samples_null_prelude) {
			return false;
		}
		auto masked = EmitSljitSourceNullsJumps(compiler, choice.simd_unmasked_refs);
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_S1, 0, SLJIT_IMM, 0);
		// a batch whose NULLs are the predicate's alone updates under the predicate's mask
		vector<idx_t> update_null_refs;
		for (auto &update : choice.simd_updates) {
			update_null_refs.insert(update_null_refs.end(), update.null_refs.begin(), update.null_refs.end());
		}
		auto update_nulls = EmitSljitSourceNullsJumps(compiler, update_null_refs);
		emit_packed_loop(&choice.simd_validity_refs, false);
		if (!update_nulls.empty()) {
			auto packed_done = sljit_emit_jump(compiler, SLJIT_JUMP);
			SetSljitJumpLabels(update_nulls, sljit_emit_label(compiler));
			emit_packed_loop(&choice.simd_validity_refs, true);
			sljit_set_label(packed_done, sljit_emit_label(compiler));
		}
		exits = loops.EmitSourcesCheckedLoop(choice.simd_validity_refs, choice.simd_updates_skip_nulls);
		if (!masked.empty()) {
			packed_exits = end_register_accumulators(std::move(exits));
			SetSljitJumpLabels(masked, sljit_emit_label(compiler));
			begin_register_accumulators(true);
			sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_S1, 0, SLJIT_IMM, 0);
			exits = loops.EmitFlatNullableLoop();
		}
		return true;
	};
	auto loop_exits = loops.Emit();
	loop_exits.insert(loop_exits.end(), packed_exits.begin(), packed_exits.end());

	auto helper_done = EmitSljitArithmeticOverflowStubs(compiler, overflows);

	auto done_label = sljit_emit_label(compiler);
	SetSljitJumpLabels(loop_exits, done_label);
	for (idx_t payload_idx = 0; payload_idx < payloads.size(); payload_idx++) {
		auto kind = codegen_plan.payload_descriptors[payload_idx].primitive_kind;
		sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_R2, 0, SLJIT_MEM1(SLJIT_SP), local_count_offsets[payload_idx]);
		if (saw_value_offsets[payload_idx] >= 0) {
			// a sum saw a value exactly when it counted one; the register loops count without marking
			sljit_emit_op1(compiler, SLJIT_MOV, SLJIT_MEM1(SLJIT_SP), saw_value_offsets[payload_idx], SLJIT_R2, 0);
		}
		if (AggregatePrimitiveFacts(kind).IsCount()) {
			EmitUngroupedAggregateCommitCount(compiler, payload_idx, SLJIT_R2);
		} else if (codegen_plan.payload_descriptors[payload_idx].IsDoubleWord()) {
			EmitUngroupedAggregateCommitHugeintState(compiler, payload_idx, SLJIT_R2);
		} else if (kind == AggregatePrimitiveUpdateKind::SUM_HUGEINT) {
			EmitUngroupedAggregateCommitSumHugeint(compiler, payload_idx, local_sum_offsets[payload_idx],
			                                       local_sum_upper_offsets[payload_idx], saw_value_offsets[payload_idx],
			                                       SLJIT_R2);
		} else if (kind == AggregatePrimitiveUpdateKind::SUM_DOUBLE) {
			EmitUngroupedAggregateCommitSumDouble(compiler, payload_idx, local_sum_offsets[payload_idx],
			                                      saw_value_offsets[payload_idx], SLJIT_R2);
		} else {
			EmitUngroupedAggregateCommitSumInt64(compiler, payload_idx, local_sum_offsets[payload_idx],
			                                     saw_value_offsets[payload_idx], SLJIT_R2);
		}
	}
	for (auto jump : helper_done) {
		sljit_set_label(jump, sljit_emit_label(compiler));
	}
	sljit_emit_return_void(compiler);

	return FinishSljitCode(compiler, function, error);
}

} // namespace duckdb
