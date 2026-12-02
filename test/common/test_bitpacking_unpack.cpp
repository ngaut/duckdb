#include "catch.hpp"
#include "duckdb/common/bitpacking.hpp"
#include "duckdb/common/unique_ptr.hpp"
#include "duckdb/common/vector.hpp"

#include <random>

using namespace duckdb;

namespace {

//! Packs random values of every width the type holds into exactly the bytes they need, and checks that unpacking them
//! returns the values: sign-extended, as they are, and plus a frame of reference with wrapping. Formats written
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
		for (idx_t groups : {idx_t(1), idx_t(2), idx_t(5)}) {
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
		}
	}
}

//! Delta decodes deltas of every magnitude, so the sums wrap, at every count around the vector steps
template <class T>
void TestDeltaPrefixSum() {
	if constexpr (DeltaPrefixSum::AVAILABLE) {
		std::mt19937_64 rng(7);
		for (idx_t count = 0; count <= 70; count++) {
			for (int magnitude : {3, 32, 64}) {
				vector<T> deltas(count);
				for (auto &delta : deltas) {
					delta = static_cast<T>(magnitude == 64 ? rng() : rng() & ((uint64_t(1) << magnitude) - 1));
				}
				const T previous = static_cast<T>(rng());
				vector<T> decoded = deltas;
				const auto last = DeltaPrefixSum::Decode(decoded.data(), count, previous);
				T expected = previous;
				for (idx_t i = 0; i < count; i++) {
					expected += deltas[i];
					INFO("count " << count << " magnitude " << magnitude << " value " << i);
					REQUIRE(decoded[i] == expected);
				}
				REQUIRE(last == expected);
			}
		}
	}
}

} // namespace

TEST_CASE("Delta prefix sums decode every count", "[bitpacking]") {
	TestDeltaPrefixSum<uint32_t>();
	TestDeltaPrefixSum<uint64_t>();
}

TEST_CASE("Bitpacked groups of every width unpack exactly", "[bitpacking]") {
	TestUnpackEveryWidth<uint8_t>();
	TestUnpackEveryWidth<int8_t>();
	TestUnpackEveryWidth<uint32_t>();
	TestUnpackEveryWidth<int32_t>();
	TestUnpackEveryWidth<uint64_t>();
	TestUnpackEveryWidth<int64_t>();
}
