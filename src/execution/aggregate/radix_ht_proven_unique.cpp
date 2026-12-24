#include "duckdb/execution/aggregate/radix_ht_proven_unique.hpp"

#include "duckdb/common/algorithm.hpp"
#include "duckdb/common/map.hpp"
#include "duckdb/common/row_operations/row_operations.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/execution/aggregate/radix_ht_partition.hpp"
#include "duckdb/execution/aggregate/radix_ht_sink_state.hpp"

#include <type_traits>

namespace duckdb {

//! Whether the ranges are disjoint. Ranges may also meet at a key that is an edge (the first or last key) of each range
//! holding it, when the rows of both are reachable by their position in a collection: an order whose rows two threads
//! scanned. Each such key's rows (except the first one's) are collected into edges, to be combined into the first
//! one's.
template <class KEY_TYPE>
static bool RadixHTProvenUniqueRangesDisjoint(vector<GroupedAggregateProvenUniqueRange> &ranges,
                                              vector<RadixHTSharedEdge> &edges) {
	auto first_key = [](const GroupedAggregateProvenUniqueRange &range) {
		if constexpr (std::is_signed<KEY_TYPE>::value) {
			return static_cast<KEY_TYPE>(range.first_signed_key);
		} else {
			return static_cast<KEY_TYPE>(range.first_unsigned_key);
		}
	};
	auto last_key = [](const GroupedAggregateProvenUniqueRange &range) {
		if constexpr (std::is_signed<KEY_TYPE>::value) {
			return static_cast<KEY_TYPE>(range.last_signed_key);
		} else {
			return static_cast<KEY_TYPE>(range.last_unsigned_key);
		}
	};
	std::sort(ranges.begin(), ranges.end(), [&](const auto &left, const auto &right) {
		return first_key(left) < first_key(right) ||
		       (first_key(left) == first_key(right) && last_key(left) < last_key(right));
	});
	// the highest key covered so far, and the range whose last row holds it
	idx_t highest_range = 0;
	for (idx_t range_idx = 1; range_idx < ranges.size(); range_idx++) {
		auto &range = ranges[range_idx];
		auto &highest = ranges[highest_range];
		if (first_key(range) == last_key(highest) && range.collection != DConstants::INVALID_INDEX &&
		    highest.collection != DConstants::INVALID_INDEX) {
			// a thread's keys strictly increase, so two rows of a shared key come from different threads
			D_ASSERT(range.collection != highest.collection);
			edges.push_back({range.collection, range.first_row, highest.collection, highest.last_row});
		} else if (first_key(range) <= last_key(highest)) {
			return false;
		}
		if (last_key(range) > last_key(highest)) {
			highest_range = range_idx;
		}
	}
	return true;
}

static bool RadixHTProvenUniqueRangesDisjoint(vector<GroupedAggregateProvenUniqueRange> &ranges,
                                              vector<RadixHTSharedEdge> &edges) {
	if (ranges.empty()) {
		return false;
	}
	const auto key_type = ranges[0].key_type;
	for (const auto &range : ranges) {
		if (range.key_type != key_type) {
			return false;
		}
	}
	switch (key_type) {
	case PhysicalType::INT8:
		return RadixHTProvenUniqueRangesDisjoint<int8_t>(ranges, edges);
	case PhysicalType::INT16:
		return RadixHTProvenUniqueRangesDisjoint<int16_t>(ranges, edges);
	case PhysicalType::INT32:
		return RadixHTProvenUniqueRangesDisjoint<int32_t>(ranges, edges);
	case PhysicalType::INT64:
		return RadixHTProvenUniqueRangesDisjoint<int64_t>(ranges, edges);
	case PhysicalType::UINT8:
		return RadixHTProvenUniqueRangesDisjoint<uint8_t>(ranges, edges);
	case PhysicalType::UINT16:
		return RadixHTProvenUniqueRangesDisjoint<uint16_t>(ranges, edges);
	case PhysicalType::UINT32:
		return RadixHTProvenUniqueRangesDisjoint<uint32_t>(ranges, edges);
	case PhysicalType::UINT64:
		return RadixHTProvenUniqueRangesDisjoint<uint64_t>(ranges, edges);
	default:
		return false;
	}
}

//! Shared edges are combined by copying the states of a key's other rows into its first row: only states without a

bool RadixHTProvenUnique::AreDisjoint(RadixHTGlobalSinkState &gstate, vector<RadixHTSharedEdge> &edges) {
	if (gstate.external) {
		return false;
	}
	// Shared edges are combined by copying states between rows: only states without a destructor or arena memory stay
	// valid when copied
	const auto states_are_inline = !gstate.radix_ht.GetLayout().HasDestructor() && gstate.retained_arena_size == 0;
	vector<GroupedAggregateProvenUniqueRange> ranges;
	idx_t first_collection = 0;
	for (auto &input : gstate.contributions) {
		if (input->exported_bytes != 0) {
			return false;
		}
		const auto collection_count = input->NativeCollectionCount();
		if (collection_count == 0) {
			continue;
		}
		if (input->proven_unique_ranges.empty()) {
			return false;
		}
		// the rows of a single unpartitioned collection are in the order they were appended
		const auto rows_in_append_order = collection_count == 1 && input->MaximumRadixBits() == 0;
		for (auto range : input->proven_unique_ranges) {
			range.collection = states_are_inline && rows_in_append_order ? first_collection : DConstants::INVALID_INDEX;
			ranges.push_back(range);
		}
		first_collection += collection_count;
	}
	return RadixHTProvenUniqueRangesDisjoint(ranges, edges);
}

void RadixHTProvenUnique::CombineSharedEdges(ClientContext &context, RadixHTGlobalSinkState &gstate,
                                             const vector<RadixHTSharedEdge> &edges) {
	auto &partitions = gstate.partitions;
	const auto layout_ptr = gstate.radix_ht.GetLayoutPtr();
	auto &layout = *layout_ptr;
	const auto row_width = layout.GetRowWidth();

	// The rows of an edge live in different collections that are not pinned together: copy both rows, combine the
	// copies, and write the combined states back into the target row
	auto source_copies = make_unsafe_uniq_array_uninitialized<data_t>(edges.size() * row_width);
	auto target_copies = make_unsafe_uniq_array_uninitialized<data_t>(edges.size() * row_width);
	auto visit_rows = [&](idx_t collection, vector<std::pair<idx_t, idx_t>> &row_edges,
	                      const std::function<void(idx_t edge_idx, data_ptr_t row)> &visit) {
		std::sort(row_edges.begin(), row_edges.end());
		vector<idx_t> rows;
		for (auto &row_edge : row_edges) {
			rows.push_back(row_edge.first);
		}
		partitions[collection]->output->Rows().VisitRowLocations(
		    rows, [&](idx_t row_idx, data_ptr_t row) { visit(row_edges[row_idx].second, row); });
	};
	vector<vector<std::pair<idx_t, idx_t>>> source_rows(partitions.size());
	vector<vector<std::pair<idx_t, idx_t>>> target_rows(partitions.size());
	for (idx_t edge_idx = 0; edge_idx < edges.size(); edge_idx++) {
		auto &edge = edges[edge_idx];
		D_ASSERT(edge.source_collection < partitions.size() && edge.target_collection < partitions.size());
		source_rows[edge.source_collection].emplace_back(edge.source_row, edge_idx);
		target_rows[edge.target_collection].emplace_back(edge.target_row, edge_idx);
	}
	for (idx_t collection = 0; collection < partitions.size(); collection++) {
		visit_rows(collection, source_rows[collection], [&](idx_t edge_idx, data_ptr_t row) {
			memcpy(source_copies.get() + edge_idx * row_width, row, row_width);
		});
		visit_rows(collection, target_rows[collection], [&](idx_t edge_idx, data_ptr_t row) {
			memcpy(target_copies.get() + edge_idx * row_width, row, row_width);
		});
		for (auto &source_row : source_rows[collection]) {
			partitions[collection]->skipped_rows.push_back(source_row.first);
		}
	}

	// Edges sharing a target row (a key three threads scanned) combine into the copy of its first edge
	map<std::pair<idx_t, idx_t>, idx_t> first_edge_of_target;
	vector<idx_t> combined_edge(edges.size());
	for (idx_t edge_idx = 0; edge_idx < edges.size(); edge_idx++) {
		const auto target = std::make_pair(edges[edge_idx].target_collection, edges[edge_idx].target_row);
		combined_edge[edge_idx] = first_edge_of_target.emplace(target, edge_idx).first->second;
	}
	ArenaAllocator allocator(BufferAllocator::Get(context));
	RowOperationsState row_state(allocator);
	Vector sources(LogicalType::POINTER);
	Vector targets(LogicalType::POINTER);
	auto source_pointers = FlatVector::GetDataMutable<data_ptr_t>(sources);
	auto target_pointers = FlatVector::GetDataMutable<data_ptr_t>(targets);
	for (idx_t edge_idx = 0; edge_idx < edges.size(); edge_idx++) {
		// one pair at a time: edges sharing a target must combine in turn
		source_pointers[0] = source_copies.get() + edge_idx * row_width;
		target_pointers[0] = target_copies.get() + combined_edge[edge_idx] * row_width;
		FlatVector::SetSize(sources, 1);
		FlatVector::SetSize(targets, 1);
		RowOperations::CombineStates(row_state, layout, sources, targets);
	}

	const auto state_offset = layout.GetAggrOffset();
	for (idx_t collection = 0; collection < partitions.size(); collection++) {
		visit_rows(collection, target_rows[collection], [&](idx_t edge_idx, data_ptr_t row) {
			if (combined_edge[edge_idx] == edge_idx) {
				memcpy(row + state_offset, target_copies.get() + edge_idx * row_width + state_offset,
				       row_width - state_offset);
			}
		});
	}
}

//! A thread's proven-unique rows stay unpartitioned while the key ranges of the threads that combined so far are
//! disjoint: the finalizer may then publish every thread's rows as they are. Once those ranges overlap, or a final

} // namespace duckdb
