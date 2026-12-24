#include "catch.hpp"
#include "duckdb/common/bitpacking.hpp"
#include "duckdb/common/vector.hpp"

namespace duckdb {

namespace {

template <class T, class WORD>
void CheckBitpackingLayout(idx_t groups) {
	const auto count = groups * BitpackingPrimitives::BITPACKING_ALGORITHM_GROUP_SIZE;
	constexpr idx_t WORD_BITS = sizeof(WORD) * 8;
	vector<T> values(count);
	vector<T> decoded(count);
	for (bitpacking_width_t width = 0; width <= sizeof(T) * 8; width++) {
		for (idx_t i = 0; i < count; i++) {
			values[i] = T((i + 1) * UINT64_C(0x9e3779b97f4a7c15));
			if constexpr (std::is_same<T, uhugeint_t>::value) {
				values[i].upper = (i + 1) * UINT64_C(0xd6e8feb86659fd93);
			}
		}
		CAPTURE(groups);
		CAPTURE(width);
		vector<WORD> words(count * sizeof(T) / sizeof(WORD), 0);
		for (idx_t i = 0; i < count; i++) {
			for (idx_t bit = 0; bit < width; bit++) {
				const auto pos = i * width + bit;
				words[pos / WORD_BITS] |= WORD(((values[i] >> bit) & 1U) << (pos % WORD_BITS));
			}
		}
		const auto size = BitpackingPrimitives::GetRequiredSize(count, width);
		vector<uint8_t> packed(size + 2, 0xa5);
		auto data = packed.data() + 1;
		BitpackingPrimitives::PackBuffer(data, values.data(), count, width);
		REQUIRE(packed[0] == 0xa5);
		REQUIRE(packed.back() == 0xa5);
		REQUIRE(std::memcmp(words.data(), data, size) == 0);

		const T frame = NumericLimits<T>::Maximum() - 7;
		const T mask = width ? T(NumericLimits<T>::Maximum() >> (sizeof(T) * 8 - width)) : T(0);
		BitpackingPrimitives::UnPackBufferWithFrame<T>(data_ptr_cast(decoded.data()), data, count, width, frame);
		for (idx_t i = 0; i < count; i++) {
			values[i] = T((values[i] & mask) + frame);
		}
		REQUIRE(decoded == values);
	}
}

template <class T>
void CheckGather(idx_t groups) {
	const auto count = groups * BitpackingPrimitives::BITPACKING_ALGORITHM_GROUP_SIZE;
	vector<T> values(count);
	for (idx_t i = 0; i < count; i++) {
		values[i] = T((i + 1) * UINT64_C(0x9e3779b97f4a7c15));
	}
	vector<T> expected(count);
	vector<T> gathered(count);
	for (bitpacking_width_t width = 1; width <= sizeof(T) * 8; width++) {
		CAPTURE(groups);
		CAPTURE(width);
		// exactly sized, so that a kernel reading past the payload trips the sanitizer
		vector<uint8_t> packed(BitpackingPrimitives::GetRequiredSize(count, width));
		BitpackingPrimitives::PackBuffer(packed.data(), values.data(), count, width);
		const T frame = T(13);
		BitpackingPrimitives::UnPackBufferWithFrame<T>(data_ptr_cast(expected.data()), packed.data(), count, width,
		                                               frame);
		// every third row from the fourth, ending early or at the last group
		for (idx_t stop : {count / 4, (count + 2) / 3}) {
			const idx_t first = 3;
			auto row_at = [&](idx_t k) {
				return k < stop ? 3 * k : DConstants::INVALID_INDEX;
			};
			std::fill(gathered.begin(), gathered.end(), T(0x5a));
			const auto next = BitpackingPrimitives::UnPackGather<T>(gathered.data(), packed.data(), groups, width,
			                                                        frame, row_at, first, count);
			REQUIRE(next == stop);
			for (idx_t k = 0; k < count; k++) {
				const T expect = k >= first && k < stop ? expected[3 * k] : T(0x5a);
				REQUIRE(gathered[k] == expect);
			}
		}
	}
}

} // namespace

TEST_CASE("Bitpacking gathers every type and width like the whole-buffer decode", "[bitpacking]") {
	for (idx_t groups : {1, 2, 3, 5, 9, 64}) {
		CheckGather<uint8_t>(groups);
		CheckGather<int8_t>(groups);
		CheckGather<uint16_t>(groups);
		CheckGather<int16_t>(groups);
		CheckGather<uint32_t>(groups);
		CheckGather<int32_t>(groups);
		CheckGather<uint64_t>(groups);
		CheckGather<int64_t>(groups);
		CheckGather<hugeint_t>(groups);
		CheckGather<uhugeint_t>(groups);
	}
}

TEST_CASE("Bitpacking preserves native packed words at every width", "[bitpacking]") {
	for (idx_t groups : {1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 63, 64, 65}) {
		CheckBitpackingLayout<uint8_t, uint8_t>(groups);
		CheckBitpackingLayout<uint16_t, uint16_t>(groups);
		CheckBitpackingLayout<uint32_t, uint32_t>(groups);
		CheckBitpackingLayout<uint64_t, uint32_t>(groups);
		CheckBitpackingLayout<uhugeint_t, uint32_t>(groups);
	}
}

namespace {

template <class T>
void CheckPrefixSum() {
	// lengths around every vector step, and values that make the running sum wrap
	for (idx_t count = 0; count <= 67; count++) {
		CAPTURE(sizeof(T), count);
		vector<T> values(count + 1, T(0x5a));
		vector<T> expected(count + 1, T(0x5a));
		const T carry = static_cast<T>(NumericLimits<T>::Maximum() - 5);
		T sum = carry;
		for (idx_t i = 0; i < count; i++) {
			values[i] = static_cast<T>(static_cast<T>(i + 1) * static_cast<T>(0x9E3779B97F4A7C15ULL));
			sum = static_cast<T>(sum + values[i]);
			expected[i] = sum;
		}
		REQUIRE(AutoVec::PrefixSum(values.data(), count, carry) == sum);
		REQUIRE(values == expected);
	}
}

template <class T>
void CheckSequence() {
	for (idx_t count = 0; count <= 131; count++) {
		CAPTURE(sizeof(T), count);
		vector<T> values(count + 1, T(0x5a));
		vector<T> expected(count + 1, T(0x5a));
		const T step = T(0) - T(113);
		T value = T(57);
		for (idx_t i = 0; i < count; i++) {
			expected[i] = value;
			value = T(value + step);
		}
		AutoVec::Sequence(values.data(), count, T(57), step);
		REQUIRE(values == expected);
	}
}

} // namespace

TEST_CASE("Sequences of every length step from the first value", "[bitpacking]") {
	CheckSequence<uint8_t>();
	CheckSequence<uint16_t>();
	CheckSequence<uint32_t>();
	CheckSequence<uint64_t>();
	CheckSequence<uhugeint_t>();
}

TEST_CASE("Prefix sums of every length match the running sum", "[bitpacking]") {
	CheckPrefixSum<uint8_t>();
	CheckPrefixSum<uint16_t>();
	CheckPrefixSum<uint32_t>();
	CheckPrefixSum<uint64_t>();
}

} // namespace duckdb
