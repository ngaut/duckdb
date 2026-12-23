//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/function/aggregate_primitive_update.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/types.hpp"
#include "duckdb/common/types/hugeint.hpp"

namespace duckdb {

//! A primitive update is an accumulation (SUM and COUNT add each row to a zero-initialized state), an extremum (MIN
//! and MAX keep the smallest or largest row of a state whose set flag says whether it holds one) or an average (AVG
//! counts each row and adds it to a HUGEINT or DOUBLE sum, both zero-initialized). An extremum state holds a value of
//! its input's physical type
enum class AggregatePrimitiveUpdateKind : uint8_t {
	NONE,
	SUM_INT64,
	SUM_HUGEINT,
	SUM_DOUBLE,
	COUNT,
	COUNT_STAR,
	MIN,
	MAX,
	AVG_HUGEINT,
	AVG_DOUBLE
};

enum class AggregatePrimitiveOperation : uint8_t { NONE, COUNT, SUM, EXTREMUM, AVERAGE };
//! The type of the state's value; INPUT is the input's own physical type
enum class AggregatePrimitiveStateType : uint8_t { NONE, INT64, HUGEINT, DOUBLE, INPUT };
//! What an update reads of its row's input
enum class AggregatePrimitivePayload : uint8_t { NONE, VALIDITY, VALUE };

//! What a primitive update does, described once: every check of what a kind needs or allows reads these facts
struct AggregatePrimitiveFacts {
	explicit AggregatePrimitiveFacts(AggregatePrimitiveUpdateKind kind) {
		switch (kind) {
		case AggregatePrimitiveUpdateKind::NONE:
			break;
		case AggregatePrimitiveUpdateKind::COUNT_STAR:
			Set(AggregatePrimitiveOperation::COUNT, AggregatePrimitiveStateType::INT64,
			    AggregatePrimitivePayload::NONE);
			break;
		case AggregatePrimitiveUpdateKind::COUNT:
			Set(AggregatePrimitiveOperation::COUNT, AggregatePrimitiveStateType::INT64,
			    AggregatePrimitivePayload::VALIDITY);
			break;
		case AggregatePrimitiveUpdateKind::SUM_INT64:
			Set(AggregatePrimitiveOperation::SUM, AggregatePrimitiveStateType::INT64, AggregatePrimitivePayload::VALUE);
			break;
		case AggregatePrimitiveUpdateKind::SUM_HUGEINT:
			Set(AggregatePrimitiveOperation::SUM, AggregatePrimitiveStateType::HUGEINT,
			    AggregatePrimitivePayload::VALUE);
			break;
		case AggregatePrimitiveUpdateKind::SUM_DOUBLE:
			Set(AggregatePrimitiveOperation::SUM, AggregatePrimitiveStateType::DOUBLE,
			    AggregatePrimitivePayload::VALUE);
			break;
		case AggregatePrimitiveUpdateKind::MIN:
		case AggregatePrimitiveUpdateKind::MAX:
			Set(AggregatePrimitiveOperation::EXTREMUM, AggregatePrimitiveStateType::INPUT,
			    AggregatePrimitivePayload::VALUE);
			break;
		case AggregatePrimitiveUpdateKind::AVG_HUGEINT:
			Set(AggregatePrimitiveOperation::AVERAGE, AggregatePrimitiveStateType::HUGEINT,
			    AggregatePrimitivePayload::VALUE);
			break;
		case AggregatePrimitiveUpdateKind::AVG_DOUBLE:
			Set(AggregatePrimitiveOperation::AVERAGE, AggregatePrimitiveStateType::DOUBLE,
			    AggregatePrimitivePayload::VALUE);
			break;
		}
	}

	AggregatePrimitiveOperation operation = AggregatePrimitiveOperation::NONE;
	AggregatePrimitiveStateType state = AggregatePrimitiveStateType::NONE;
	AggregatePrimitivePayload payload = AggregatePrimitivePayload::NONE;

	bool IsSupported() const {
		return operation != AggregatePrimitiveOperation::NONE;
	}
	bool IsCount() const {
		return operation == AggregatePrimitiveOperation::COUNT;
	}
	bool IsIntegerSum() const {
		return operation == AggregatePrimitiveOperation::SUM && state != AggregatePrimitiveStateType::DOUBLE;
	}
	bool IsExtremum() const {
		return operation == AggregatePrimitiveOperation::EXTREMUM;
	}
	bool IsAverage() const {
		return operation == AggregatePrimitiveOperation::AVERAGE;
	}
	//! Whether each row adds to a zero-initialized value
	bool IsAccumulation() const {
		return IsCount() || operation == AggregatePrimitiveOperation::SUM;
	}
	bool AccumulatesInto(AggregatePrimitiveStateType type) const {
		return IsAccumulation() && state == type;
	}
	//! Whether a batch's rows may add up among themselves first: integers add in any order, doubles in source order
	bool AccumulatesInAnyOrder() const {
		return IsCount() || IsIntegerSum();
	}
	bool ReadsPayload() const {
		return payload != AggregatePrimitivePayload::NONE;
	}
	bool ReadsValue() const {
		return payload == AggregatePrimitivePayload::VALUE;
	}
	//! Whether a flag in the state says that it holds a value
	bool HasSetFlag() const {
		return operation == AggregatePrimitiveOperation::SUM || IsExtremum();
	}
	idx_t StateValueSize(PhysicalType input_type) const {
		switch (state) {
		case AggregatePrimitiveStateType::INPUT:
			return input_type == PhysicalType::INVALID ? 0 : GetTypeIdSize(input_type);
		case AggregatePrimitiveStateType::INT64:
			return sizeof(int64_t);
		case AggregatePrimitiveStateType::HUGEINT:
			return sizeof(hugeint_t);
		case AggregatePrimitiveStateType::DOUBLE:
			return sizeof(double);
		default:
			return 0;
		}
	}

private:
	void Set(AggregatePrimitiveOperation operation_p, AggregatePrimitiveStateType state_p,
	         AggregatePrimitivePayload payload_p) {
		operation = operation_p;
		state = state_p;
		payload = payload_p;
	}
};

struct AggregatePrimitiveUpdateABI {
	AggregatePrimitiveUpdateKind kind = AggregatePrimitiveUpdateKind::NONE;
	PhysicalType input_type = PhysicalType::INVALID;
	idx_t state_size = 0;
	idx_t state_value_offset = 0;
	idx_t state_is_set_offset = 0;
	//! an average's row count
	idx_t state_count_offset = 0;

	bool IsReady() const {
		if (kind == AggregatePrimitiveUpdateKind::NONE || state_size == 0) {
			return false;
		}
		if (AggregatePrimitiveFacts(kind).ReadsValue() && input_type == PhysicalType::INVALID) {
			return false;
		}
		return AggregatePrimitiveFacts(kind).StateValueSize(input_type) > 0;
	}
};

} // namespace duckdb
