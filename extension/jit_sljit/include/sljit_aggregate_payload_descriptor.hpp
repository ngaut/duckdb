//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_aggregate_payload_descriptor.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_aggregate_payload_value_abi.hpp"
#include "sljit_region_plan.hpp"
#include "sljit_typed_expression_plan.hpp"

namespace duckdb {

//! NARROW_DECIMAL128 is a DECIMAL128 typed-tree payload whose exact value is produced in one 64-bit register (INT64
//! register semantics, see TryGetSljitTypedExpressionTreeNarrowDecimal128Bound). A DOUBLE typed-tree payload yields
//! its bits in one register.
enum class SljitAggregateTypedPayloadKind : uint8_t { INVALID, INT32, INT64, DECIMAL64, NARROW_DECIMAL128, DOUBLE };

struct SljitAggregatePayloadDescriptor {
	idx_t aggregate_index = DConstants::INVALID_INDEX;
	AggregatePrimitiveUpdateKind primitive_kind = AggregatePrimitiveUpdateKind::NONE;
	PhysicalType input_type = PhysicalType::INVALID;
	SljitAggregatePayloadValueABI value_abi = SljitAggregatePayloadValueABI::INVALID;
	SljitAggregateTypedPayloadKind typed_payload_kind = SljitAggregateTypedPayloadKind::INVALID;
	idx_t state_size = 0;
	idx_t state_value_offset = 0;
	idx_t state_is_set_offset = 0;
	idx_t state_count_offset = 0;
	bool has_payload = false;

	//! Whether the update reads the payload's value: COUNT(*) reads no payload, COUNT of a column only its validity
	bool ReadsValue() const {
		return has_payload && value_abi != SljitAggregatePayloadValueABI::VALIDITY_ONLY;
	}

	bool IsMachineWord() const {
		return value_abi == SljitAggregatePayloadValueABI::SIGNED_MACHINE_WORD;
	}

	bool IsDoubleWord() const {
		return value_abi == SljitAggregatePayloadValueABI::SIGNED_DOUBLE_WORD;
	}

	bool TryGetTypedIntegerKind(SljitNativeIntegerKind &result) const {
		switch (typed_payload_kind) {
		case SljitAggregateTypedPayloadKind::INT32:
			result = SljitNativeIntegerKind::INT32;
			return true;
		case SljitAggregateTypedPayloadKind::INT64:
		case SljitAggregateTypedPayloadKind::NARROW_DECIMAL128:
			result = SljitNativeIntegerKind::INT64;
			return true;
		case SljitAggregateTypedPayloadKind::DECIMAL64:
			result = SljitNativeIntegerKind::DECIMAL64;
			return true;
		default:
			return false;
		}
	}
};

//! The keys whose runs a perfect-hash update can carry in registers: none, keys read at the row, or these and keys read
//! through their selections
enum class SljitRunCarriedKeys : uint8_t { NONE, FLAT, FLAT_OR_SELECTED };

//! The state bytes that prove a group touched, for an update that leaves its groups unmarked: an aggregate every valid
//! row updates, its count or its sum's set flag
struct SljitPerfectHashGroupWitness {
	bool deferred = false;
	//! from a group's first aggregate state
	idx_t offset = 0;
	idx_t width = 0;
};

static inline bool SljitTryBindAggregatePayloadDescriptor(const SljitNativeRegionExpressionPlan &payload,
                                                          const ExecutionRegionAggregateInput &aggregate,
                                                          SljitAggregatePayloadDescriptor &descriptor) {
	descriptor = SljitAggregatePayloadDescriptor();
	const AggregatePrimitiveFacts facts(aggregate.primitive_update_kind);
	if (!aggregate.primitive_update_ready || !facts.IsSupported()) {
		return false;
	}
	descriptor.aggregate_index = aggregate.aggregate_index;
	descriptor.primitive_kind = aggregate.primitive_update_kind;
	descriptor.state_size = aggregate.primitive_update_state_size;
	descriptor.state_value_offset = aggregate.primitive_update_state_value_offset;
	descriptor.state_is_set_offset = aggregate.primitive_update_state_is_set_offset;
	descriptor.state_count_offset = aggregate.primitive_update_state_count_offset;
	descriptor.has_payload = facts.ReadsPayload();
	if (!descriptor.has_payload) {
		return aggregate.child_count == 0 && aggregate.child_types.empty();
	}
	if (aggregate.child_count != 1 || aggregate.child_types.size() != 1 ||
	    payload.return_type.InternalType() != aggregate.child_types[0].InternalType()) {
		return false;
	}
	descriptor.input_type = aggregate.child_types[0].InternalType();
	switch (descriptor.input_type) {
	case PhysicalType::INT32:
		descriptor.typed_payload_kind = SljitAggregateTypedPayloadKind::INT32;
		break;
	case PhysicalType::INT64:
		descriptor.typed_payload_kind = aggregate.child_types[0].id() == LogicalTypeId::DECIMAL
		                                    ? SljitAggregateTypedPayloadKind::DECIMAL64
		                                    : SljitAggregateTypedPayloadKind::INT64;
		break;
	case PhysicalType::DOUBLE:
		descriptor.typed_payload_kind = SljitAggregateTypedPayloadKind::DOUBLE;
		break;
	case PhysicalType::INT128:
		if (payload.kind == SljitNativeRegionExpressionKind::TYPED_EXPRESSION_TREE && payload.expression_tree &&
		    SljitTypedExpressionTreeIsNarrowDecimal128Node(*payload.expression_tree)) {
			descriptor.typed_payload_kind = SljitAggregateTypedPayloadKind::NARROW_DECIMAL128;
		}
		break;
	default:
		break;
	}
	if (!facts.ReadsValue()) {
		descriptor.value_abi = SljitAggregatePayloadValueABI::VALIDITY_ONLY;
		return true;
	}
	if (aggregate.primitive_update_input_type != descriptor.input_type) {
		return false;
	}
	// The value ABI follows how the payload value reaches the reducer: a narrow DECIMAL128 typed tree yields its exact
	// value in one signed machine word (sign-extended into the hugeint state); every other payload arrives in the
	// layout of its physical type.
	descriptor.value_abi = descriptor.typed_payload_kind == SljitAggregateTypedPayloadKind::NARROW_DECIMAL128
	                           ? SljitAggregatePayloadValueABI::SIGNED_MACHINE_WORD
	                           : SljitGetAggregatePayloadValueABI(descriptor.input_type);
	if (descriptor.value_abi == SljitAggregatePayloadValueABI::INVALID) {
		return false;
	}
	const bool reads_double = descriptor.value_abi == SljitAggregatePayloadValueABI::DOUBLE;
	const bool reads_signed_integer = descriptor.IsMachineWord() && (descriptor.input_type == PhysicalType::INT32 ||
	                                                                 descriptor.input_type == PhysicalType::INT64);
	switch (facts.operation) {
	case AggregatePrimitiveOperation::SUM:
		return facts.IsIntegerSum() ? descriptor.IsMachineWord() || descriptor.IsDoubleWord() : reads_double;
	case AggregatePrimitiveOperation::AVERAGE:
		// a 32-bit or 64-bit signed integer adds to the HUGEINT sum sign-extended from a machine word
		return facts.state == AggregatePrimitiveStateType::HUGEINT ? reads_signed_integer : reads_double;
	case AggregatePrimitiveOperation::EXTREMUM:
		// an extremum compares and stores its input's own value: a 32-bit or 64-bit signed integer, or a DOUBLE
		return reads_signed_integer || reads_double;
	default:
		return false;
	}
}

//! Whether the aggregate adds up a 128-bit column: `input` computes its input, or none reads a column. Decoding the
//! column costs more than a filter's selection: a filter before the aggregate stays apart, so that the scan reads the
//! column for the rows the filter keeps, where a filter compiled into the update needs every row of it
static bool SljitAggregateReadsHugeintColumn(const ExecutionRegionAggregateInput &aggregate,
                                             optional_ptr<const SljitNativeRegionExpressionPlan> input) {
	return AggregatePrimitiveFacts(aggregate.primitive_update_kind).ReadsValue() &&
	       aggregate.primitive_update_input_type == PhysicalType::INT128 &&
	       (!input || input->kind == SljitNativeRegionExpressionKind::REFERENCE);
}

} // namespace duckdb
