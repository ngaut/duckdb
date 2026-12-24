#include "catch.hpp"
#include "duckdb/common/bitpacking.hpp"
#include "duckdb/common/unique_ptr.hpp"
#include "duckdb/common/vector.hpp"

#include <algorithm>
#include <random>

using namespace duckdb;

namespace {

//! Packs random values of every width the type holds into exactly the bytes they need, and checks that unpacking them
//! returns the values: sign-extended, as they are, and plus a frame of reference with wrapping, whole and in batches
//! that say how much of the payload follows them. Formats written
//! elsewhere, such as parquet files, carry any of these widths.
template <class T>
void TestUnpackEveryWidth() {
	using T_U = typename MakeUnsigned<T>::type;
	static constexpr bitpacking_width_t TYPE_BITS = sizeof(T) * 8;
	static constexpr idx_t GROUP_SIZE = BitpackingPrimitives::BITPACKING_ALGORITHM_GROUP_SIZE;
	std::mt19937_64 rng(42);
	const T frame = static_cast<T>(static_cast<T_U>(0xA5A5A5A5A5A5A5A5ULL));
	for (bitpacking_width_t width = 0; width <= TYPE_BITS; width++) {
		const T_U mask = width == TYPE_BITS ? NumericLimits<T_U>::Maximum() : (T_U(1) << width) - 1;
		for (idx_t groups : {idx_t(1), idx_t(2), idx_t(5), idx_t(9)}) {
			const idx_t count = groups * GROUP_SIZE;
			vector<T> values(count);
			for (auto &value : values) {
				value = static_cast<T>(static_cast<T_U>(rng()) & mask);
			}
			// the packed bytes end the allocation
			const idx_t packed_size = count * width / 8;
			auto packed = unique_ptr<data_t[]>(new data_t[MaxValue<idx_t>(packed_size, 1)]);
			BitpackingPrimitives::PackBuffer<T, true>(packed.get(), values.data(), count, width);

			vector<T> unpacked(count);
			BitpackingPrimitives::UnPackBuffer<T>(data_ptr_cast(unpacked.data()), packed.get(), count, width);
			for (idx_t i = 0; i < count; i++) {
				auto expected = static_cast<T_U>(values[i]);
				if (NumericLimits<T>::IsSigned() && width > 0 && width < TYPE_BITS && (expected >> (width - 1)) & 1) {
					expected |= ~mask;
				}
				INFO("width " << idx_t(width) << " groups " << groups << " value " << i);
				REQUIRE(static_cast<T_U>(unpacked[i]) == expected);
			}

			BitpackingPrimitives::UnPackBuffer<T>(data_ptr_cast(unpacked.data()), packed.get(), count, width, true);
			for (idx_t i = 0; i < count; i++) {
				INFO("width " << idx_t(width) << " groups " << groups << " value " << i);
				REQUIRE(unpacked[i] == values[i]);
			}

			BitpackingPrimitives::UnPackBufferWithFrame<T>(data_ptr_cast(unpacked.data()), packed.get(), count, width,
			                                               frame);
			for (idx_t i = 0; i < count; i++) {
				INFO("width " << idx_t(width) << " groups " << groups << " value " << i);
				REQUIRE(static_cast<T_U>(unpacked[i]) == static_cast<T_U>(static_cast<T_U>(values[i]) + T_U(frame)));
			}

			// batches of the payload, each told how many groups of it follow
			for (idx_t batch_groups : {idx_t(1), idx_t(4)}) {
				std::fill(unpacked.begin(), unpacked.end(), T(0));
				for (idx_t group = 0; group < groups; group += batch_groups) {
					const idx_t readable_groups = groups - group;
					BitpackingPrimitives::UnPackBufferWithFrame<T>(data_ptr_cast(unpacked.data() + group * GROUP_SIZE),
					                                               packed.get() + group * GROUP_SIZE * width / 8,
					                                               MinValue(batch_groups, readable_groups) * GROUP_SIZE,
					                                               width, frame, readable_groups);
				}
				for (idx_t i = 0; i < count; i++) {
					INFO("width " << idx_t(width) << " groups " << groups << " batch " << batch_groups << " value "
					              << i);
					REQUIRE(static_cast<T_U>(unpacked[i]) ==
					        static_cast<T_U>(static_cast<T_U>(values[i]) + T_U(frame)));
				}
			}
		}
	}
}

} // namespace

TEST_CASE("Bitpacked groups of every width unpack exactly", "[bitpacking]") {
	TestUnpackEveryWidth<uint8_t>();
	TestUnpackEveryWidth<int8_t>();
	TestUnpackEveryWidth<uint32_t>();
	TestUnpackEveryWidth<int32_t>();
	TestUnpackEveryWidth<uint64_t>();
	TestUnpackEveryWidth<int64_t>();
}
