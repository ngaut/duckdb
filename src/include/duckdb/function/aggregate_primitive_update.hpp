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

static inline bool AggregatePrimitiveUpdateKindIsAccumulation(AggregatePrimitiveUpdateKind kind) {
	switch (kind) {
	case AggregatePrimitiveUpdateKind::SUM_INT64:
	case AggregatePrimitiveUpdateKind::SUM_HUGEINT:
	case AggregatePrimitiveUpdateKind::SUM_DOUBLE:
	case AggregatePrimitiveUpdateKind::COUNT:
	case AggregatePrimitiveUpdateKind::COUNT_STAR:
		return true;
	default:
		return false;
	}
}

static inline bool AggregatePrimitiveUpdateKindIsExtremum(AggregatePrimitiveUpdateKind kind) {
	return kind == AggregatePrimitiveUpdateKind::MIN || kind == AggregatePrimitiveUpdateKind::MAX;
}

static inline bool AggregatePrimitiveUpdateKindIsAverage(AggregatePrimitiveUpdateKind kind) {
	return kind == AggregatePrimitiveUpdateKind::AVG_HUGEINT || kind == AggregatePrimitiveUpdateKind::AVG_DOUBLE;
}

static inline bool AggregatePrimitiveUpdateKindIsSupported(AggregatePrimitiveUpdateKind kind) {
	return AggregatePrimitiveUpdateKindIsAccumulation(kind) || AggregatePrimitiveUpdateKindIsExtremum(kind) ||
	       AggregatePrimitiveUpdateKindIsAverage(kind);
}

static inline bool AggregatePrimitiveUpdateRequiresPayload(AggregatePrimitiveUpdateKind kind) {
	switch (kind) {
	case AggregatePrimitiveUpdateKind::AVG_HUGEINT:
	case AggregatePrimitiveUpdateKind::AVG_DOUBLE:
	case AggregatePrimitiveUpdateKind::MIN:
	case AggregatePrimitiveUpdateKind::MAX:
	case AggregatePrimitiveUpdateKind::SUM_INT64:
	case AggregatePrimitiveUpdateKind::SUM_HUGEINT:
	case AggregatePrimitiveUpdateKind::SUM_DOUBLE:
	case AggregatePrimitiveUpdateKind::COUNT:
		return true;
	default:
		return false;
	}
}

static inline bool AggregatePrimitiveUpdateRequiresTypedPayload(AggregatePrimitiveUpdateKind kind) {
	switch (kind) {
	case AggregatePrimitiveUpdateKind::AVG_HUGEINT:
	case AggregatePrimitiveUpdateKind::AVG_DOUBLE:
	case AggregatePrimitiveUpdateKind::MIN:
	case AggregatePrimitiveUpdateKind::MAX:
	case AggregatePrimitiveUpdateKind::SUM_INT64:
	case AggregatePrimitiveUpdateKind::SUM_HUGEINT:
	case AggregatePrimitiveUpdateKind::SUM_DOUBLE:
		return true;
	default:
		return false;
	}
}

static inline bool AggregatePrimitiveUpdateHasStateIsSet(AggregatePrimitiveUpdateKind kind) {
	switch (kind) {
	case AggregatePrimitiveUpdateKind::MIN:
	case AggregatePrimitiveUpdateKind::MAX:
	case AggregatePrimitiveUpdateKind::SUM_INT64:
	case AggregatePrimitiveUpdateKind::SUM_HUGEINT:
	case AggregatePrimitiveUpdateKind::SUM_DOUBLE:
		return true;
	default:
		return false;
	}
}

static inline bool AggregatePrimitiveUpdateUsesInt64State(AggregatePrimitiveUpdateKind kind) {
	switch (kind) {
	case AggregatePrimitiveUpdateKind::SUM_INT64:
	case AggregatePrimitiveUpdateKind::COUNT:
	case AggregatePrimitiveUpdateKind::COUNT_STAR:
		return true;
	default:
		return false;
	}
}

static inline bool AggregatePrimitiveUpdateUsesHugeintState(AggregatePrimitiveUpdateKind kind) {
	return kind == AggregatePrimitiveUpdateKind::SUM_HUGEINT;
}

static inline bool AggregatePrimitiveUpdateUsesDoubleState(AggregatePrimitiveUpdateKind kind) {
	return kind == AggregatePrimitiveUpdateKind::SUM_DOUBLE;
}

//! The state value's size; an extremum's is its input's physical size
static inline idx_t AggregatePrimitiveUpdateStateValueSize(AggregatePrimitiveUpdateKind kind, PhysicalType input_type) {
	switch (kind) {
	case AggregatePrimitiveUpdateKind::MIN:
	case AggregatePrimitiveUpdateKind::MAX:
		return input_type == PhysicalType::INVALID ? 0 : GetTypeIdSize(input_type);
	case AggregatePrimitiveUpdateKind::SUM_INT64:
	case AggregatePrimitiveUpdateKind::COUNT:
	case AggregatePrimitiveUpdateKind::COUNT_STAR:
		return sizeof(int64_t);
	case AggregatePrimitiveUpdateKind::SUM_HUGEINT:
	case AggregatePrimitiveUpdateKind::AVG_HUGEINT:
		return sizeof(hugeint_t);
	case AggregatePrimitiveUpdateKind::SUM_DOUBLE:
	case AggregatePrimitiveUpdateKind::AVG_DOUBLE:
		return sizeof(double);
	default:
		return 0;
	}
}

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
		if (AggregatePrimitiveUpdateRequiresTypedPayload(kind) && input_type == PhysicalType::INVALID) {
			return false;
		}
		return AggregatePrimitiveUpdateStateValueSize(kind, input_type) > 0;
	}
};

} // namespace duckdb
