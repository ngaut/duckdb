#include "catch.hpp"

#include "duckdb/common/limits.hpp"
#include "duckdb/common/types/vector.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/execution/aggregate/aggregate_proven_unique_stream.hpp"

using namespace duckdb;

template <class T>
static bool AppendProvenUniqueKeys(AggregateProvenUniqueStream &stream, const vector<T> &keys, idx_t base_row) {
	Vector vector(LogicalType(GetTypeId<T>() == PhysicalType::INT32    ? LogicalTypeId::INTEGER
	                          : GetTypeId<T>() == PhysicalType::UINT64 ? LogicalTypeId::UBIGINT
	                                                                   : LogicalTypeId::BIGINT),
	              keys.size());
	auto data = FlatVector::GetDataMutable<T>(vector);
	for (idx_t i = 0; i < keys.size(); i++) {
		data[i] = keys[i];
	}
	FlatVector::SetSize(vector, keys.size());
	return stream.Append(vector, keys.size(), base_row);
}

TEST_CASE("Proven-unique ranges leave out the keys a thread skipped", "[aggregate_proven_unique_stream]") {
	// Every eighth row group belongs to the stream. Groups are batched across the jumps, and eight keys follow each
	// other between the narrow gaps, as the order keys of TPC-H do.
	constexpr int64_t KEYS_PER_ROW_GROUP = 7000;
	constexpr int64_t ROW_GROUPS = 300;
	auto key_at = [](int64_t position) {
		return position / 8 * 32 + position % 8 - 5000000;
	};
	for (const idx_t batch_size : {1, 3, 1000, 2047}) {
		AggregateProvenUniqueStream stream;
		vector<int64_t> batch;
		idx_t rows = 0;
		auto flush = [&]() {
			REQUIRE(AppendProvenUniqueKeys(stream, batch, rows));
			rows += batch.size();
			batch.clear();
		};
		for (int64_t row_group = 0; row_group < ROW_GROUPS; row_group += 8) {
			for (int64_t i = 0; i < KEYS_PER_ROW_GROUP; i++) {
				batch.push_back(key_at(row_group * KEYS_PER_ROW_GROUP + i));
				if (batch.size() == batch_size) {
					flush();
				}
			}
		}
		if (!batch.empty()) {
			flush();
		}
		auto &ranges = stream.Ranges();
		REQUIRE(ranges.size() <= AggregateProvenUniqueStream::MAX_RANGES);
		REQUIRE(ranges.front().first_row == 0);
		REQUIRE(ranges.back().last_row == rows - 1);
		for (idx_t i = 1; i < ranges.size(); i++) {
			REQUIRE(ranges[i].first_key > ranges[i - 1].last_key);
			REQUIRE(ranges[i].first_row == ranges[i - 1].last_row + 1);
		}
		// no range covers a key of a row group that is not the stream's
		auto encode = [](int64_t key) {
			return static_cast<uint64_t>(key) ^ (uint64_t(1) << 63);
		};
		idx_t range_idx = 0;
		idx_t covered = 0;
		for (int64_t row_group = 0; row_group < ROW_GROUPS; row_group++) {
			for (int64_t i = 0; i < KEYS_PER_ROW_GROUP; i++) {
				const auto key = encode(key_at(row_group * KEYS_PER_ROW_GROUP + i));
				while (range_idx < ranges.size() && ranges[range_idx].last_key < key) {
					range_idx++;
				}
				const auto is_covered = range_idx < ranges.size() && ranges[range_idx].first_key <= key;
				covered += is_covered == (row_group % 8 == 0);
			}
		}
		REQUIRE(covered == idx_t(ROW_GROUPS * KEYS_PER_ROW_GROUP));
	}
}

TEST_CASE("Proven-unique streams reject keys that do not increase", "[aggregate_proven_unique_stream]") {
	constexpr auto MINIMUM = NumericLimits<int32_t>::Minimum();
	constexpr auto MAXIMUM = NumericLimits<int32_t>::Maximum();
	auto accepts = [](const vector<vector<int32_t>> &batches) {
		AggregateProvenUniqueStream stream;
		idx_t rows = 0;
		for (auto &batch : batches) {
			if (!AppendProvenUniqueKeys(stream, batch, rows)) {
				return false;
			}
			rows += batch.size();
		}
		return true;
	};
	REQUIRE(accepts({{MINIMUM, -1, 0, 1, MAXIMUM}}));
	REQUIRE(accepts({{MINIMUM}, {-1}, {0, 1}, {MAXIMUM}}));
	REQUIRE_FALSE(accepts({{1, 2, 2}}));
	REQUIRE_FALSE(accepts({{1, 2, 3}, {3, 4}}));
	REQUIRE_FALSE(accepts({{1, 2, 3}, {4, 5, 4}}));
	REQUIRE_FALSE(accepts({{MAXIMUM}, {MINIMUM}}));

	AggregateProvenUniqueStream unsigned_stream;
	REQUIRE(AppendProvenUniqueKeys<uint64_t>(unsigned_stream, {0, NumericLimits<uint64_t>::Maximum()}, 0));
	REQUIRE(unsigned_stream.Ranges().size() == 2);
	REQUIRE_FALSE(AppendProvenUniqueKeys<uint64_t>(unsigned_stream, {0}, 2));

	AggregateProvenUniqueStream null_stream;
	Vector nulls(LogicalType::INTEGER, 2);
	FlatVector::GetDataMutable<int32_t>(nulls)[0] = 1;
	FlatVector::GetDataMutable<int32_t>(nulls)[1] = 2;
	FlatVector::SetSize(nulls, 2);
	FlatVector::SetNull(nulls, 1, true);
	REQUIRE_FALSE(null_stream.Append(nulls, 2, 0));
}
