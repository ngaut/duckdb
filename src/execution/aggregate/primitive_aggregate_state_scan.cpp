#include "duckdb/execution/aggregate/primitive_aggregate_state_scan.hpp"

#include "duckdb/common/types/hugeint.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"

#include <array>

namespace duckdb {

static void AccumulateHugeintInt64(hugeint_t &sum, int64_t value) {
	const auto previous_lower = sum.lower;
	sum.lower += static_cast<uint64_t>(value);
	sum.upper += static_cast<int64_t>(sum.lower < previous_lower) - static_cast<int64_t>(value < 0);
}

PrimitiveAggregateStateScanBatch::PrimitiveAggregateStateScanBatch(const RadixPartitionedHashTable &radix_ht) {
	auto &layout = radix_ht.GetLayout();
	auto &offsets = layout.GetOffsets();
	auto aggregate_offset_idx = layout.ColumnCount();
	if (layout.HasDestructor() || offsets.size() < aggregate_offset_idx + radix_ht.op.aggregates.size()) {
		source.blocker = layout.HasDestructor() ? "hash-aggregate-primitive-state-scan-destructor"
		                                        : "hash-aggregate-primitive-state-scan-layout";
		return;
	}
	source.lanes.reserve(radix_ht.op.aggregates.size());
	for (idx_t aggregate_idx = 0; aggregate_idx < radix_ht.op.aggregates.size(); aggregate_idx++) {
		auto &expression = radix_ht.op.aggregates[aggregate_idx]->Cast<BoundAggregateExpression>();
		auto &function = expression.Function();
		if (!function.HasPrimitiveUpdateABI()) {
			source.blocker = "hash-aggregate-primitive-state-scan-aggregate-abi";
			return;
		}
		auto &abi = function.GetPrimitiveUpdateABI();
		// the state combine adds accumulations
		auto value_size = AggregatePrimitiveFacts(abi.kind).StateValueSize(abi.input_type);
		if (!AggregatePrimitiveFacts(abi.kind).IsAccumulation() || value_size == 0 ||
		    abi.state_value_offset + value_size > abi.state_size ||
		    (AggregatePrimitiveFacts(abi.kind).HasSetFlag() &&
		     abi.state_is_set_offset + sizeof(bool) > abi.state_size)) {
			source.blocker = "hash-aggregate-primitive-state-scan-state-layout";
			return;
		}
		ExecutionPrimitiveAggregateUpdateLane lane;
		lane.ready = true;
		lane.kind = abi.kind;
		lane.aggregate_index = aggregate_idx;
		lane.payload_type = abi.input_type;
		lane.state_size = abi.state_size;
		lane.state_offset = offsets[aggregate_offset_idx + aggregate_idx];
		lane.state_value_offset = abi.state_value_offset;
		lane.state_is_set_offset = abi.state_is_set_offset;
		source.lanes.push_back(lane);
	}
	source.ready = !source.lanes.empty();
	source.blocker = source.ready ? string() : "hash-aggregate-primitive-state-scan-empty";
}

void PrimitiveAggregateStateScanBatch::Bind(Vector &row_locations_p, idx_t count_p) {
	row_locations = FlatVector::GetData<data_ptr_t>(row_locations_p);
	count = count_p;
}

void PrimitiveAggregateStateScanBatch::Reset() {
	row_locations = nullptr;
	count = 0;
}

idx_t PrimitiveAggregateStateScanBatch::Count() const {
	return count;
}

bool PrimitiveAggregateStateScanBatch::CombinePrimitive(const vector<ExecutionAggregateStateCombineLane> &lanes,
                                                        ExecutionPrimitiveAggregateUpdateBinding &target,
                                                        string &blocker) const {
	if (!source.ready || !target.ready || !row_locations || count == 0 || lanes.empty()) {
		blocker = !source.ready ? source.blocker : (!target.ready ? target.blocker : "aggregate-state-combine-empty");
		return false;
	}
	struct BoundLane {
		ExecutionAggregateStateCombineSourceKind source_kind;
		const ExecutionPrimitiveAggregateUpdateLane *source = nullptr;
		const ExecutionPrimitiveAggregateUpdateLane *target = nullptr;
		int64_t int64_value = 0;
		hugeint_t hugeint_value = hugeint_t(0);
		double double_value = 0;
		bool saw_value = false;
	};
	vector<BoundLane> bound_lanes;
	bound_lanes.reserve(lanes.size());
	for (idx_t lane_idx = 0; lane_idx < lanes.size(); lane_idx++) {
		auto &mapping = lanes[lane_idx];
		auto target_lane = target.FindLane(mapping.target_aggregate_index);
		if (!target_lane || !target_lane->ready || !target_lane->row_count) {
			blocker = "aggregate-state-combine-lane-missing";
			return false;
		}
		for (idx_t prior_idx = 0; prior_idx < lane_idx; prior_idx++) {
			if (lanes[prior_idx].target_aggregate_index == mapping.target_aggregate_index) {
				blocker = "aggregate-state-combine-duplicate-target";
				return false;
			}
		}
		if (mapping.source_kind == ExecutionAggregateStateCombineSourceKind::ROW_COUNT) {
			if (mapping.source_aggregate_index != DConstants::INVALID_INDEX ||
			    target_lane->kind != AggregatePrimitiveUpdateKind::COUNT_STAR || !target_lane->sum_int64_value) {
				blocker = "aggregate-state-combine-row-count-kind";
				return false;
			}
			BoundLane bound;
			bound.source_kind = mapping.source_kind;
			bound.target = target_lane;
			bound_lanes.push_back(bound);
			continue;
		}
		if (mapping.source_kind != ExecutionAggregateStateCombineSourceKind::AGGREGATE_STATE) {
			blocker = "aggregate-state-combine-source-kind";
			return false;
		}
		auto source_lane = source.FindLane(mapping.source_aggregate_index);
		if (!source_lane || !source_lane->ready) {
			blocker = "aggregate-state-combine-source-lane-missing";
			return false;
		}
		switch (target_lane->kind) {
		case AggregatePrimitiveUpdateKind::SUM_INT64:
			if (!target_lane->sum_int64_value || !target_lane->state_is_set ||
			    (!AggregatePrimitiveFacts(source_lane->kind).AccumulatesInto(AggregatePrimitiveStateType::INT64))) {
				blocker = "aggregate-state-combine-int64-kind";
				return false;
			}
			break;
		case AggregatePrimitiveUpdateKind::SUM_HUGEINT:
			if (!target_lane->sum_hugeint_value || !target_lane->state_is_set ||
			    (!AggregatePrimitiveFacts(source_lane->kind).AccumulatesInto(AggregatePrimitiveStateType::HUGEINT) &&
			     !AggregatePrimitiveFacts(source_lane->kind).AccumulatesInto(AggregatePrimitiveStateType::INT64))) {
				blocker = "aggregate-state-combine-hugeint-kind";
				return false;
			}
			break;
		case AggregatePrimitiveUpdateKind::SUM_DOUBLE:
			if (!target_lane->sum_double_value || !target_lane->state_is_set ||
			    source_lane->kind != AggregatePrimitiveUpdateKind::SUM_DOUBLE) {
				blocker = "aggregate-state-combine-double-kind";
				return false;
			}
			break;
		default:
			blocker = "aggregate-state-combine-target-kind";
			return false;
		}
		BoundLane bound;
		bound.source_kind = mapping.source_kind;
		bound.source = source_lane;
		bound.target = target_lane;
		bound_lanes.push_back(bound);
	}

	idx_t source_lane_count = 0;
	optional_idx single_source_lane;
	for (idx_t lane_idx = 0; lane_idx < bound_lanes.size(); lane_idx++) {
		if (bound_lanes[lane_idx].source) {
			source_lane_count++;
			single_source_lane = lane_idx;
		}
	}
	if (source_lane_count == 1) {
		// Keep the type dispatch outside the hot loop for narrow reductions.
		auto &bound = bound_lanes[single_source_lane.GetIndex()];
		auto &source_lane = *bound.source;
		switch (bound.target->kind) {
		case AggregatePrimitiveUpdateKind::SUM_INT64:
			for (idx_t row_idx = 0; row_idx < count; row_idx++) {
				auto state = row_locations[row_idx] + source_lane.state_offset;
				if (AggregatePrimitiveFacts(source_lane.kind).HasSetFlag() &&
				    !Load<bool>(state + source_lane.state_is_set_offset)) {
					continue;
				}
				bound.int64_value += Load<int64_t>(state + source_lane.state_value_offset);
				bound.saw_value = true;
			}
			break;
		case AggregatePrimitiveUpdateKind::SUM_HUGEINT:
			for (idx_t row_idx = 0; row_idx < count; row_idx++) {
				auto state = row_locations[row_idx] + source_lane.state_offset;
				if (AggregatePrimitiveFacts(source_lane.kind).HasSetFlag() &&
				    !Load<bool>(state + source_lane.state_is_set_offset)) {
					continue;
				}
				auto value =
				    AggregatePrimitiveFacts(source_lane.kind).AccumulatesInto(AggregatePrimitiveStateType::HUGEINT)
				        ? Load<hugeint_t>(state + source_lane.state_value_offset)
				        : hugeint_t(Load<int64_t>(state + source_lane.state_value_offset));
				bound.hugeint_value = Hugeint::Add(bound.hugeint_value, value);
				bound.saw_value = true;
			}
			break;
		case AggregatePrimitiveUpdateKind::SUM_DOUBLE:
			for (idx_t row_idx = 0; row_idx < count; row_idx++) {
				auto state = row_locations[row_idx] + source_lane.state_offset;
				if (!Load<bool>(state + source_lane.state_is_set_offset)) {
					continue;
				}
				bound.double_value += Load<double>(state + source_lane.state_value_offset);
				bound.saw_value = true;
			}
			break;
		default:
			throw InternalException("validated aggregate-state combine target changed kind");
		}
	} else if (source_lane_count > 1) {
		struct Int64HugeintLane {
			idx_t bound_lane_index;
			idx_t state_value_offset;
			idx_t state_is_set_offset;
			bool has_state_is_set;
			hugeint_t value = hugeint_t(0);
			bool saw_value = false;
		};
		vector<Int64HugeintLane> int64_hugeint_lanes;
		int64_hugeint_lanes.reserve(source_lane_count);
		for (idx_t bound_lane_idx = 0; bound_lane_idx < bound_lanes.size(); bound_lane_idx++) {
			auto &bound = bound_lanes[bound_lane_idx];
			if (!bound.source) {
				continue;
			}
			auto &source_lane = *bound.source;
			if (bound.target->kind != AggregatePrimitiveUpdateKind::SUM_HUGEINT ||
			    !AggregatePrimitiveFacts(source_lane.kind).AccumulatesInto(AggregatePrimitiveStateType::INT64)) {
				int64_hugeint_lanes.clear();
				break;
			}
			Int64HugeintLane lane;
			lane.bound_lane_index = bound_lane_idx;
			lane.state_value_offset = source_lane.state_offset + source_lane.state_value_offset;
			lane.state_is_set_offset = source_lane.state_offset + source_lane.state_is_set_offset;
			lane.has_state_is_set = AggregatePrimitiveFacts(source_lane.kind).HasSetFlag();
			int64_hugeint_lanes.push_back(lane);
		}
		if (!int64_hugeint_lanes.empty()) {
			// A batch contains at most idx_t rows, so its exact signed-int64 sum
			// always fits in 128 bits. Accumulate the homogeneous common case
			// inline and perform checked target-state addition once per lane,
			// instead of calling the generic checked hugeint helper per cell.
			static constexpr idx_t CANONICAL_INT64_SUM_STATE_STRIDE = sizeof(int64_t) + sizeof(uint64_t);
			bool canonical_sum_run =
			    int64_hugeint_lanes.size() <= STANDARD_VECTOR_SIZE && int64_hugeint_lanes[0].has_state_is_set;
			const auto first_value_offset = int64_hugeint_lanes[0].state_value_offset;
			for (idx_t lane_idx = 0; lane_idx < int64_hugeint_lanes.size(); lane_idx++) {
				auto &lane = int64_hugeint_lanes[lane_idx];
				canonical_sum_run =
				    canonical_sum_run && lane.has_state_is_set &&
				    lane.state_value_offset == first_value_offset + lane_idx * CANONICAL_INT64_SUM_STATE_STRIDE &&
				    lane.state_is_set_offset == lane.state_value_offset + sizeof(int64_t);
			}
			if (canonical_sum_run) {
				// Keep the canonical physical walk entirely inside the core.
				// Compact exact accumulators give the compiler a regular
				// adjacent-lane loop while the public contract stays semantic
				// and opaque. The stack scratch is bounded by DuckDB's vector
				// width; exceptionally wider schemas retain the generic path.
				std::array<hugeint_t, STANDARD_VECTOR_SIZE> values;
				std::array<uint8_t, STANDARD_VECTOR_SIZE> saw_values;
				for (idx_t lane_idx = 0; lane_idx < int64_hugeint_lanes.size(); lane_idx++) {
					values[lane_idx] = hugeint_t(0);
					saw_values[lane_idx] = 0;
				}
				idx_t unseen_values = int64_hugeint_lanes.size();
				for (idx_t row_idx = 0; row_idx < count; row_idx++) {
					auto state = row_locations[row_idx] + first_value_offset;
					if (unseen_values != 0) {
						for (idx_t lane_idx = 0; lane_idx < int64_hugeint_lanes.size(); lane_idx++) {
							if (!saw_values[lane_idx] &&
							    Load<bool>(state + lane_idx * CANONICAL_INT64_SUM_STATE_STRIDE + sizeof(int64_t))) {
								saw_values[lane_idx] = 1;
								unseen_values--;
							}
						}
					}
					for (idx_t lane_idx = 0; lane_idx < int64_hugeint_lanes.size(); lane_idx++) {
						const auto value = Load<int64_t>(state + lane_idx * CANONICAL_INT64_SUM_STATE_STRIDE);
						AccumulateHugeintInt64(values[lane_idx], value);
					}
				}
				for (idx_t lane_idx = 0; lane_idx < int64_hugeint_lanes.size(); lane_idx++) {
					auto &lane = int64_hugeint_lanes[lane_idx];
					lane.value = values[lane_idx];
					lane.saw_value = saw_values[lane_idx] != 0;
				}
			} else {
				for (idx_t row_idx = 0; row_idx < count; row_idx++) {
					auto row = row_locations[row_idx];
					for (auto &lane : int64_hugeint_lanes) {
						// Primitive SUM states define zero as the value of an
						// unset state. Consume every value without a nullable
						// branch and track only whether the batch saw a value.
						lane.saw_value =
						    lane.saw_value || !lane.has_state_is_set || Load<bool>(row + lane.state_is_set_offset);
						AccumulateHugeintInt64(lane.value, Load<int64_t>(row + lane.state_value_offset));
					}
				}
			}
			for (auto &lane : int64_hugeint_lanes) {
				auto &bound = bound_lanes[lane.bound_lane_index];
				bound.hugeint_value = lane.value;
				bound.saw_value = lane.saw_value;
			}
		} else {
			// State rows are wider than a cache line for multi-aggregate queries.
			// Traverse each row once so its adjacent aggregate states are consumed
			// together instead of rereading the row-location stream once per lane.
			for (idx_t row_idx = 0; row_idx < count; row_idx++) {
				auto row = row_locations[row_idx];
				for (auto &bound : bound_lanes) {
					if (!bound.source) {
						continue;
					}
					auto &source_lane = *bound.source;
					auto state = row + source_lane.state_offset;
					if (AggregatePrimitiveFacts(source_lane.kind).HasSetFlag() &&
					    !Load<bool>(state + source_lane.state_is_set_offset)) {
						continue;
					}
					auto &target_lane = *bound.target;
					switch (target_lane.kind) {
					case AggregatePrimitiveUpdateKind::SUM_INT64:
						bound.int64_value += Load<int64_t>(state + source_lane.state_value_offset);
						break;
					case AggregatePrimitiveUpdateKind::SUM_HUGEINT: {
						auto value = AggregatePrimitiveFacts(source_lane.kind)
						                     .AccumulatesInto(AggregatePrimitiveStateType::HUGEINT)
						                 ? Load<hugeint_t>(state + source_lane.state_value_offset)
						                 : hugeint_t(Load<int64_t>(state + source_lane.state_value_offset));
						bound.hugeint_value = Hugeint::Add(bound.hugeint_value, value);
						break;
					}
					case AggregatePrimitiveUpdateKind::SUM_DOUBLE:
						bound.double_value += Load<double>(state + source_lane.state_value_offset);
						break;
					default:
						throw InternalException("validated aggregate-state combine target changed kind");
					}
					bound.saw_value = true;
				}
			}
		}
	}
	for (auto &bound : bound_lanes) {
		auto &target_lane = *bound.target;
		if (bound.source_kind == ExecutionAggregateStateCombineSourceKind::ROW_COUNT) {
			*target_lane.sum_int64_value += NumericCast<int64_t>(count);
		} else if (bound.saw_value) {
			switch (target_lane.kind) {
			case AggregatePrimitiveUpdateKind::SUM_INT64:
				*target_lane.sum_int64_value += bound.int64_value;
				break;
			case AggregatePrimitiveUpdateKind::SUM_HUGEINT:
				*target_lane.sum_hugeint_value = Hugeint::Add(*target_lane.sum_hugeint_value, bound.hugeint_value);
				break;
			case AggregatePrimitiveUpdateKind::SUM_DOUBLE:
				*target_lane.sum_double_value += bound.double_value;
				break;
			default:
				throw InternalException("validated aggregate-state combine target changed kind");
			}
			*target_lane.state_is_set = true;
		}
		*target_lane.row_count += count;
	}
	blocker.clear();
	return true;
}

} // namespace duckdb
