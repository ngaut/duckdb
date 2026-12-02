//===----------------------------------------------------------------------===//
//                         DuckDB
//
// duckdb/common/bitpacking.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "bitpackinghelpers.h"
#include "duckdb/common/assert.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/helper.hpp"
#include "duckdb/common/limits.hpp"
#include "duckdb/common/numeric_utils.hpp"

namespace duckdb {

using bitpacking_width_t = uint8_t;

struct HugeIntPacker {
	static void Pack(const uhugeint_t *__restrict in, uint32_t *__restrict out, bitpacking_width_t width);
	static void Unpack(const uint32_t *__restrict in, uhugeint_t *__restrict out, bitpacking_width_t width);
};

//! Unpacks whole groups of 32- and 64-bit values with vector instructions. Every group layout packs its values into
//! one little-endian bitstream: eight values fill width bytes, and a lane gathers the bytes holding its value, shifts
//! the value to bit 0 and masks it. Values that fit 32-bit lanes unpack four to a vector, wider ones two. Reads only
//! the packed bytes, and adds a frame of reference to every value with wrapping.
struct BitstreamUnpacker {
#if defined(__aarch64__) && defined(__ARM_NEON)
	static constexpr bool AVAILABLE = true;
#else
	static constexpr bool AVAILABLE = false;
#endif
	//! The bytes one vector load reads: the packed groups must hold at least this many. Fewer, a group of a width below
	//! 4 or up to three of width 1, unpack as fast in scalar code as the vectors take to set up.
	static constexpr idx_t LOAD_SIZE = 16;
	//! Unpacks the groups into values of the frame's type, or returns false without unpacking for width 0 and, into
	//! 64-bit values, widths 59 and 61-63, whose values can start too late in their first byte for a 64-bit lane
	static bool Unpack(data_ptr_t dst, const_data_ptr_t src, idx_t groups, bitpacking_width_t width, uint8_t frame);
	static bool Unpack(data_ptr_t dst, const_data_ptr_t src, idx_t groups, bitpacking_width_t width, uint32_t frame);
	static bool Unpack(data_ptr_t dst, const_data_ptr_t src, idx_t groups, bitpacking_width_t width, uint64_t frame);
};

//! Delta decodes 32- and 64-bit values with vector instructions: every value becomes the value before it plus its
//! delta, with wrapping. A vector of deltas sums up in place, and the running value advances once per step of vectors,
//! so the running value waits on one addition per step instead of one per value.
struct DeltaPrefixSum {
	static constexpr bool AVAILABLE = BitstreamUnpacker::AVAILABLE;
	//! Decodes the deltas in place from the value before the first one, and returns the last value
	static uint32_t Decode(uint32_t *values, idx_t count, uint32_t previous);
	static uint64_t Decode(uint64_t *values, idx_t count, uint64_t previous);
};

class BitpackingPrimitives {
public:
	static constexpr const idx_t BITPACKING_ALGORITHM_GROUP_SIZE = 32;
	static constexpr const idx_t BITPACKING_HEADER_SIZE = sizeof(uint64_t);
	static constexpr const bool BYTE_ALIGNED = false;

	// To ensure enough data is available, use GetRequiredSize() to determine the correct size for dst buffer
	// Note: input should be aligned to BITPACKING_ALGORITHM_GROUP_SIZE for good performance.
	template <class T, bool ASSUME_INPUT_ALIGNED = false>
	inline static void PackBuffer(data_ptr_t dst, T *src, idx_t count, bitpacking_width_t width) {
		if (ASSUME_INPUT_ALIGNED) {
			for (idx_t i = 0; i < count; i += BITPACKING_ALGORITHM_GROUP_SIZE) {
				PackGroup<T>(dst + (i * width) / 8, src + i, width);
			}
		} else {
			idx_t misaligned_count = count % BITPACKING_ALGORITHM_GROUP_SIZE;
			count -= misaligned_count;
			for (idx_t i = 0; i < count; i += BITPACKING_ALGORITHM_GROUP_SIZE) {
				PackGroup<T>(dst + (i * width) / 8, src + i, width);
			}

			// The input is not aligned to BITPACKING_ALGORITHM_GROUP_SIZE.
			// Copy the unaligned count into a zero-initialized temporary group, and pack it.
			if (misaligned_count) {
				T tmp_buffer[BITPACKING_ALGORITHM_GROUP_SIZE] = {0};
				memcpy(tmp_buffer, src + count, misaligned_count * sizeof(T));
				PackGroup<T>(dst + (count * width) / 8, tmp_buffer, width);
			}
		}
	}

	// Unpacks count values, rounded up to whole groups of BITPACKING_ALGORITHM_GROUP_SIZE values
	// Assumes both src and dst to be of the correct size
	template <class T>
	inline static void UnPackBuffer(data_ptr_t dst, const_data_ptr_t src, idx_t count, bitpacking_width_t width,
	                                bool skip_sign_extension = false) {
		const idx_t groups = (count + BITPACKING_ALGORITHM_GROUP_SIZE - 1) / BITPACKING_ALGORITHM_GROUP_SIZE;
		if (TryUnpackBitstream<T>(dst, src, groups, width, T(0))) {
			if (NumericLimits<T>::IsSigned() && !skip_sign_extension && width < sizeof(T) * 8) {
				for (idx_t i = 0; i < groups; i++) {
					SignExtend<T>(dst + i * BITPACKING_ALGORITHM_GROUP_SIZE * sizeof(T), width);
				}
			}
			return;
		}
		UnPackGroups<T>(dst, src, groups, width, skip_sign_extension);
	}

	// Unpacks count values, rounded up to whole groups, without sign extension, and adds frame_of_reference to every
	// value with wrapping
	template <class T>
	inline static void UnPackBufferWithFrame(data_ptr_t dst, const_data_ptr_t src, idx_t count,
	                                         bitpacking_width_t width, T frame_of_reference) {
		const idx_t groups = (count + BITPACKING_ALGORITHM_GROUP_SIZE - 1) / BITPACKING_ALGORITHM_GROUP_SIZE;
		if (TryUnpackBitstream<T>(dst, src, groups, width, frame_of_reference)) {
			return;
		}
		UnPackGroups<T>(dst, src, groups, width, true);
		using T_U = typename MakeUnsigned<T>::type;
		const auto frame = static_cast<T_U>(frame_of_reference);
		// delta groups mostly have a zero frame
		if (frame == T_U(0)) {
			return;
		}
		for (idx_t i = 0; i < groups * BITPACKING_ALGORITHM_GROUP_SIZE; i++) {
			Store<T_U>(Load<T_U>(dst + i * sizeof(T)) + frame, dst + i * sizeof(T));
		}
	}

	// Packs a block of BITPACKING_ALGORITHM_GROUP_SIZE values
	template <class T>
	inline static void PackBlock(data_ptr_t dst, T *src, bitpacking_width_t width) {
		return PackGroup<T>(dst, src, width);
	}

	// Unpacks a block of BITPACKING_ALGORITHM_GROUP_SIZE values
	template <class T>
	inline static void UnPackBlock(data_ptr_t dst, const_data_ptr_t src, bitpacking_width_t width,
	                               bool skip_sign_extension = false) {
		UnPackBuffer<T>(dst, src, BITPACKING_ALGORITHM_GROUP_SIZE, width, skip_sign_extension);
	}

	// Calculates the minimum required number of bits per value that can store all values
	template <class T, bool is_signed = NumericLimits<T>::IsSigned()>
	inline static bitpacking_width_t MinimumBitWidth(T value) {
		return FindMinimumBitWidth<T, is_signed, BYTE_ALIGNED>(value, value);
	}

	// Calculates the minimum required number of bits per value that can store all values
	template <class T, bool is_signed = NumericLimits<T>::IsSigned()>
	inline static bitpacking_width_t MinimumBitWidth(T *values, idx_t count) {
		return FindMinimumBitWidth<T, is_signed, BYTE_ALIGNED>(values, count);
	}

	// Calculates the minimum required number of bits per value that can store all values,
	// given a predetermined minimum and maximum value of the buffer
	template <class T, bool is_signed = NumericLimits<T>::IsSigned()>
	inline static bitpacking_width_t MinimumBitWidth(T minimum, T maximum) {
		return FindMinimumBitWidth<T, is_signed, BYTE_ALIGNED>(minimum, maximum);
	}

	//! The packed value at `group_offset` of an algorithm group of `width`-bit values, without unpacking the group
	template <class T>
	static T PackedValue(const_data_ptr_t algorithm_group_ptr, bitpacking_width_t width, idx_t group_offset) {
		static_assert(sizeof(T) <= sizeof(uint64_t), "random bitpacking access requires a machine-word value");
		D_ASSERT(width > 0);
		D_ASSERT(width <= sizeof(T) * 8);
		D_ASSERT(group_offset < BITPACKING_ALGORITHM_GROUP_SIZE);

		// a value spans at most three of the group's width words; an index past the last word reads the last word
		// again, whose bits then lie above the value
		const idx_t bit_offset = group_offset * width;
		const idx_t word_idx = bit_offset / 32;
		const idx_t word_offset = bit_offset % 32;
		const idx_t last_word = width - 1U;
		const auto word = [&](idx_t idx) {
			return static_cast<uint64_t>(
			    Load<uint32_t>(algorithm_group_ptr + MinValue<idx_t>(idx, last_word) * sizeof(uint32_t)));
		};
		const uint64_t low = (word(word_idx) | (word(word_idx + 1) << 32U)) >> word_offset;
		// the third word starts at bit 64 - word_offset: two shifts keep a zero offset defined
		const uint64_t high = (word(word_idx + 2) << 1U) << (63U - word_offset);
		return static_cast<T>((low | high) & (NumericLimits<uint64_t>::Maximum() >> (64U - width)));
	}

	inline static idx_t GetRequiredSize(idx_t count, bitpacking_width_t width) {
		count = RoundUpToAlgorithmGroupSize(count);
		return ((count * width) / 8);
	}

	template <class T>
	inline static T RoundUpToAlgorithmGroupSize(T num_to_round) {
		int remainder = num_to_round % BITPACKING_ALGORITHM_GROUP_SIZE;
		if (remainder == 0) {
			return num_to_round;
		}

		return num_to_round + BITPACKING_ALGORITHM_GROUP_SIZE - NumericCast<idx_t>(remainder);
	}

private:
	template <class T>
	static void UnPackGroups(data_ptr_t dst, const_data_ptr_t src, idx_t groups, bitpacking_width_t width,
	                         bool skip_sign_extension) {
		for (idx_t i = 0; i < groups; i++) {
			UnPackGroup<T>(dst + i * BITPACKING_ALGORITHM_GROUP_SIZE * sizeof(T),
			               src + (i * BITPACKING_ALGORITHM_GROUP_SIZE * width) / 8, width, skip_sign_extension);
		}
	}

	//! Unpacks the groups with the bitstream unpacker and adds the frame, when it supports the type and width
	template <class T>
	static bool TryUnpackBitstream(data_ptr_t dst, const_data_ptr_t src, idx_t groups, bitpacking_width_t width,
	                               T frame_of_reference) {
		if constexpr (BitstreamUnpacker::AVAILABLE && std::is_integral<T>::value &&
		              (sizeof(T) == sizeof(uint8_t) || sizeof(T) == sizeof(uint32_t) ||
		               sizeof(T) == sizeof(uint64_t))) {
			if (groups * BITPACKING_ALGORITHM_GROUP_SIZE * width / 8 < BitstreamUnpacker::LOAD_SIZE) {
				return false;
			}
			using T_LANE = typename std::conditional<
			    sizeof(T) == sizeof(uint8_t), uint8_t,
			    typename std::conditional<sizeof(T) == sizeof(uint32_t), uint32_t, uint64_t>::type>::type;
			return BitstreamUnpacker::Unpack(dst, src, groups, width, static_cast<T_LANE>(frame_of_reference));
		} else {
			return false;
		}
	}

	template <class T, bool is_signed, bool round_to_next_byte = false>
	static bitpacking_width_t FindMinimumBitWidth(T *values, idx_t count) {
		T min_value = values[0];
		T max_value = values[0];

		for (idx_t i = 1; i < count; i++) {
			if (values[i] > max_value) {
				max_value = values[i];
			}

			if (is_signed) {
				if (values[i] < min_value) {
					min_value = values[i];
				}
			}
		}

		return FindMinimumBitWidth<T, is_signed, round_to_next_byte>(min_value, max_value);
	}

	template <class T, bool is_signed, bool round_to_next_byte = false>
	static bitpacking_width_t FindMinimumBitWidth(T min_value, T max_value) {
		bitpacking_width_t bitwidth;
		T value;

		if (is_signed) {
			if (min_value == NumericLimits<T>::Minimum()) {
				// handle special case of the minimal value, as it cannot be negated like all other values.
				return sizeof(T) * 8;
			} else {
				value = MaxValue((T)-min_value, max_value);
			}
		} else {
			value = max_value;
		}

		if (value == 0) {
			return 0;
		}

		if (is_signed) {
			bitwidth = 1;
		} else {
			bitwidth = 0;
		}

		while (value) {
			bitwidth++;
			value >>= 1;
		}

		bitwidth = GetEffectiveWidth<T>(bitwidth);

		// Assert results are correct
#ifdef DEBUG
		if (bitwidth < sizeof(T) * 8 && bitwidth != 0) {
			if (is_signed) {
				D_ASSERT(max_value <= (T(1) << (bitwidth - 1)) - 1);
				// D_ASSERT(min_value >= (T(-1) * ((T(1) << (bitwidth - 1)) - 1) - 1));
			} else {
				D_ASSERT(max_value <= (T(1) << (bitwidth)) - 1);
			}
		}
#endif
		if (round_to_next_byte) {
			return (bitwidth / 8 + (bitwidth % 8 != 0)) * 8;
		}
		return bitwidth;
	}

	// Sign bit extension
	template <class T, class T_U = typename MakeUnsigned<T>::type>
	static void SignExtend(data_ptr_t dst, bitpacking_width_t width) {
		T const mask = UnsafeNumericCast<T>(T_U(1) << (width - 1));
		for (idx_t i = 0; i < BitpackingPrimitives::BITPACKING_ALGORITHM_GROUP_SIZE; ++i) {
			T value = Load<T>(dst + i * sizeof(T));
			value = UnsafeNumericCast<T>(T_U(value) & ((T_U(1) << width) - T_U(1)));
			T result = (value ^ mask) - mask;
			Store(result, dst + i * sizeof(T));
		}
	}

	// Prevent compression at widths that are ineffective
	template <class T>
	static bitpacking_width_t GetEffectiveWidth(bitpacking_width_t width) {
		bitpacking_width_t bits_of_type = sizeof(T) * 8;
		bitpacking_width_t type_size = sizeof(T);
		if (width + type_size > bits_of_type) {
			return bits_of_type;
		}
		return width;
	}

	template <class T>
	static inline void PackGroup(data_ptr_t dst, T *values, bitpacking_width_t width) {
		if (std::is_same<T, int8_t>::value || std::is_same<T, uint8_t>::value) {
			duckdb_fastpforlib::fastpack(reinterpret_cast<const uint8_t *>(values), reinterpret_cast<uint8_t *>(dst),
			                             static_cast<uint32_t>(width));
		} else if (std::is_same<T, int16_t>::value || std::is_same<T, uint16_t>::value) {
			duckdb_fastpforlib::fastpack(reinterpret_cast<const uint16_t *>(values), reinterpret_cast<uint16_t *>(dst),
			                             static_cast<uint32_t>(width));
		} else if (std::is_same<T, int32_t>::value || std::is_same<T, uint32_t>::value) {
			duckdb_fastpforlib::fastpack(reinterpret_cast<const uint32_t *>(values), reinterpret_cast<uint32_t *>(dst),
			                             static_cast<uint32_t>(width));
		} else if (std::is_same<T, int64_t>::value || std::is_same<T, uint64_t>::value) {
			duckdb_fastpforlib::fastpack(reinterpret_cast<const uint64_t *>(values), reinterpret_cast<uint32_t *>(dst),
			                             static_cast<uint32_t>(width));
		} else if (std::is_same<T, hugeint_t>::value || std::is_same<T, uhugeint_t>::value) {
			HugeIntPacker::Pack(reinterpret_cast<const uhugeint_t *>(values), reinterpret_cast<uint32_t *>(dst), width);
		} else {
			throw InternalException("Unsupported type for bitpacking");
		}
	}

	template <class T>
	static inline void UnPackGroup(data_ptr_t dst, const_data_ptr_t src, bitpacking_width_t width,
	                               bool skip_sign_extension = false) {
		if (std::is_same<T, int8_t>::value || std::is_same<T, uint8_t>::value) {
			duckdb_fastpforlib::fastunpack(reinterpret_cast<const uint8_t *>(src), reinterpret_cast<uint8_t *>(dst),
			                               static_cast<uint32_t>(width));
		} else if (std::is_same<T, int16_t>::value || std::is_same<T, uint16_t>::value) {
			duckdb_fastpforlib::fastunpack(reinterpret_cast<const uint16_t *>(src), reinterpret_cast<uint16_t *>(dst),
			                               static_cast<uint32_t>(width));
		} else if (std::is_same<T, int32_t>::value || std::is_same<T, uint32_t>::value) {
			duckdb_fastpforlib::fastunpack(reinterpret_cast<const uint32_t *>(src), reinterpret_cast<uint32_t *>(dst),
			                               static_cast<uint32_t>(width));
		} else if (std::is_same<T, int64_t>::value || std::is_same<T, uint64_t>::value) {
			duckdb_fastpforlib::fastunpack(reinterpret_cast<const uint32_t *>(src), reinterpret_cast<uint64_t *>(dst),
			                               static_cast<uint32_t>(width));
		} else if (std::is_same<T, hugeint_t>::value || std::is_same<T, uhugeint_t>::value) {
			HugeIntPacker::Unpack(reinterpret_cast<const uint32_t *>(src), reinterpret_cast<uhugeint_t *>(dst), width);
		} else {
			throw InternalException("Unsupported type for bitpacking");
		}

		if (NumericLimits<T>::IsSigned() && !skip_sign_extension && width > 0 && width < sizeof(T) * 8) {
			SignExtend<T>(dst, width);
		}
	}
};

} // namespace duckdb
