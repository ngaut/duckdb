#include "duckdb/common/bitpacking.hpp"

#if defined(__aarch64__) && defined(__ARM_NEON)
#include <arm_neon.h>

namespace duckdb {

namespace {

static constexpr idx_t BITSTREAM_LOAD_SIZE = BitstreamUnpacker::LOAD_SIZE;
static constexpr idx_t BITSTREAM_BLOCK_VALUES = 8;

//! Whether a lane of lane_bits holds every value of the width: values start at multiples of the width's lowest set bit
//! (at most 8) within their first byte, and the latest start plus the width must fit the lane
constexpr bool BitstreamFitsLane(uint32_t width, uint32_t lane_bits) {
	return width > 0 && width <= lane_bits && width + 8 - MinValue<uint32_t>(width & (~width + 1), 8) <= lane_bits;
}

//! The bits of the lanes a width unpacks in: the narrowest lane that holds its values, 0 when none does
constexpr uint32_t BitstreamLaneBits(uint32_t width) {
	return BitstreamFitsLane(width, 32) ? 32 : BitstreamFitsLane(width, 64) ? 64 : 0;
}

//! Whether LANE unpacks the width: byte outputs in 16-bit lanes, wider outputs in the narrowest of 32 and 64 bits
template <class LANE>
constexpr bool BitstreamLaneWidth(uint32_t width) {
	return sizeof(LANE) == sizeof(uint16_t) ? BitstreamFitsLane(width, 16)
	                                        : BitstreamLaneBits(width) == sizeof(LANE) * 8;
}

struct BitstreamLaneTable {
	uint8_t lane_bits[65] = {};
};

constexpr BitstreamLaneTable MakeBitstreamLaneTable() {
	BitstreamLaneTable table;
	for (uint32_t width = 0; width <= 64; width++) {
		table.lane_bits[width] = static_cast<uint8_t>(BitstreamLaneBits(width));
	}
	return table;
}

constexpr BitstreamLaneTable BITSTREAM_LANES = MakeBitstreamLaneTable();

//! Eight values fill width bytes, so a block of eight values repeats one pattern of vectors over the bitstream: one
//! vector of eight 16-bit lanes, two vectors of four 32-bit lanes, or four vectors of two 64-bit lanes. A vector loads
//! a vector of bytes at its offset into the block; lane l takes the bytes starting at the byte that holds the first bit
//! of its value and shifts right by that bit's position in the byte.
template <class LANE>
struct BitstreamVector {
	static constexpr idx_t LANES = BITSTREAM_LOAD_SIZE / sizeof(LANE);
	uint8_t index[BITSTREAM_LOAD_SIZE] = {};
	typename MakeSigned<LANE>::type shift[LANES] = {};
	uint32_t offset = 0;
};

//! How a vector of one of the last blocks loads: at its own offset while a vector of bytes remains from there, else the
//! last vector of bytes, with its gather indexes moved by the distance. A gathered byte past the packed bytes only
//! holds bits above the lane's value, and the table lookup yields zero for it.
struct BitstreamTailVector {
	uint8_t index[BITSTREAM_LOAD_SIZE] = {};
	//! The distance from the load to the end of the packed bytes
	uint32_t from_end = 0;
};

template <class LANE>
struct BitstreamWidth {
	static constexpr idx_t VECTORS = BITSTREAM_BLOCK_VALUES / BitstreamVector<LANE>::LANES;
	BitstreamVector<LANE> vector[VECTORS];
	//! The last blocks whose last vector cannot load at its own offset, and their first entry in the tail table
	uint32_t tail_blocks = 0;
	uint32_t tail_start = 0;
};

//! The last blocks need tail vectors when the last vector of the block k blocks before the end reads past it:
//! k * width < offset + load size
template <class LANE>
constexpr uint32_t BitstreamTailBlocks(uint32_t width) {
	constexpr uint32_t last_vector_value = BITSTREAM_BLOCK_VALUES - BitstreamVector<LANE>::LANES;
	return static_cast<uint32_t>((width * last_vector_value / 8 + BITSTREAM_LOAD_SIZE - 1) / width);
}

template <class LANE>
constexpr uint32_t BitstreamTailVectors() {
	uint32_t vectors = 0;
	for (uint32_t width = 1; width <= sizeof(LANE) * 8; width++) {
		if (BitstreamLaneWidth<LANE>(width)) {
			vectors += BitstreamWidth<LANE>::VECTORS * BitstreamTailBlocks<LANE>(width);
		}
	}
	return vectors;
}

template <class LANE>
struct BitstreamTables {
	BitstreamWidth<LANE> width[sizeof(LANE) * 8 + 1];
	BitstreamTailVector tail[BitstreamTailVectors<LANE>()];
};

template <class LANE>
constexpr BitstreamTables<LANE> MakeBitstreamTables() {
	constexpr idx_t LANES = BitstreamVector<LANE>::LANES;
	constexpr idx_t VECTORS = BitstreamWidth<LANE>::VECTORS;
	BitstreamTables<LANE> tables;
	uint32_t tail = 0;
	for (uint32_t width = 1; width <= sizeof(LANE) * 8; width++) {
		if (!BitstreamLaneWidth<LANE>(width)) {
			continue;
		}
		auto &entry = tables.width[width];
		for (uint32_t v = 0; v < VECTORS; v++) {
			auto &vector = entry.vector[v];
			vector.offset = static_cast<uint32_t>(v * LANES * width / 8);
			for (uint32_t lane = 0; lane < LANES; lane++) {
				const uint32_t bit = static_cast<uint32_t>((v * LANES + lane) * width);
				for (uint32_t byte = 0; byte < sizeof(LANE); byte++) {
					vector.index[lane * sizeof(LANE) + byte] = static_cast<uint8_t>(bit / 8 - vector.offset + byte);
				}
				vector.shift[lane] = -static_cast<typename MakeSigned<LANE>::type>(bit % 8);
			}
		}
		entry.tail_blocks = BitstreamTailBlocks<LANE>(width);
		entry.tail_start = tail;
		// the entries of the block k blocks before the end, k = 1 first
		for (uint32_t k = 1; k <= entry.tail_blocks; k++) {
			for (uint32_t v = 0; v < VECTORS; v++) {
				auto &tail_vector = tables.tail[tail++];
				const uint32_t start_from_end = k * width - entry.vector[v].offset;
				tail_vector.from_end = start_from_end >= BITSTREAM_LOAD_SIZE ? start_from_end : BITSTREAM_LOAD_SIZE;
				for (uint32_t i = 0; i < BITSTREAM_LOAD_SIZE; i++) {
					tail_vector.index[i] =
					    static_cast<uint8_t>(entry.vector[v].index[i] + tail_vector.from_end - start_from_end);
				}
			}
		}
	}
	return tables;
}

template <class LANE>
constexpr BitstreamTables<LANE> BITSTREAM_TABLES = MakeBitstreamTables<LANE>();

template <class LANE>
struct BitstreamLane;

template <>
struct BitstreamLane<uint16_t> {
	using vector_t = uint16x8_t;
	using shift_t = int16x8_t;
	static shift_t LoadShift(const int16_t *shift) {
		return vld1q_s16(shift);
	}
	static vector_t Mask(bitpacking_width_t width) {
		return vdupq_n_u16(static_cast<uint16_t>(NumericLimits<uint16_t>::Maximum() >> (16 - width)));
	}
	static vector_t Extract(uint8x16_t bytes, shift_t shift, vector_t mask) {
		return vandq_u16(vshlq_u16(vreinterpretq_u16_u8(bytes), shift), mask);
	}
};

template <>
struct BitstreamLane<uint32_t> {
	using vector_t = uint32x4_t;
	using shift_t = int32x4_t;
	static shift_t LoadShift(const int32_t *shift) {
		return vld1q_s32(shift);
	}
	static vector_t Mask(bitpacking_width_t width) {
		return vdupq_n_u32(NumericLimits<uint32_t>::Maximum() >> (32 - width));
	}
	static vector_t Extract(uint8x16_t bytes, shift_t shift, vector_t mask) {
		return vandq_u32(vshlq_u32(vreinterpretq_u32_u8(bytes), shift), mask);
	}
};

template <>
struct BitstreamLane<uint64_t> {
	using vector_t = uint64x2_t;
	using shift_t = int64x2_t;
	static shift_t LoadShift(const int64_t *shift) {
		return vld1q_s64(shift);
	}
	static vector_t Mask(bitpacking_width_t width) {
		return vdupq_n_u64(NumericLimits<uint64_t>::Maximum() >> (64 - width));
	}
	static vector_t Extract(uint8x16_t bytes, shift_t shift, vector_t mask) {
		return vandq_u64(vshlq_u64(vreinterpretq_u64_u8(bytes), shift), mask);
	}
};

//! Adds the frame to the values of a vector of lanes and stores them as T
template <class LANE, class T>
struct BitstreamOutput;

template <>
struct BitstreamOutput<uint16_t, uint8_t> {
	using frame_t = uint8x8_t;
	static frame_t Frame(uint8_t frame) {
		return vdup_n_u8(frame);
	}
	static void Store(data_ptr_t dst, uint16x8_t values, frame_t frame) {
		vst1_u8(dst, vadd_u8(vmovn_u16(values), frame));
	}
};

template <>
struct BitstreamOutput<uint32_t, uint32_t> {
	using frame_t = uint32x4_t;
	static frame_t Frame(uint32_t frame) {
		return vdupq_n_u32(frame);
	}
	static void Store(data_ptr_t dst, uint32x4_t values, frame_t frame) {
		vst1q_u8(dst, vreinterpretq_u8_u32(vaddq_u32(values, frame)));
	}
};

template <>
struct BitstreamOutput<uint32_t, uint64_t> {
	using frame_t = uint64x2_t;
	static frame_t Frame(uint64_t frame) {
		return vdupq_n_u64(frame);
	}
	static void Store(data_ptr_t dst, uint32x4_t values, frame_t frame) {
		vst1q_u8(dst, vreinterpretq_u8_u64(vaddq_u64(vmovl_u32(vget_low_u32(values)), frame)));
		vst1q_u8(dst + 2 * sizeof(uint64_t), vreinterpretq_u8_u64(vaddq_u64(vmovl_high_u32(values), frame)));
	}
};

template <>
struct BitstreamOutput<uint64_t, uint32_t> {
	using frame_t = uint32x2_t;
	static frame_t Frame(uint32_t frame) {
		return vdup_n_u32(frame);
	}
	static void Store(data_ptr_t dst, uint64x2_t values, frame_t frame) {
		vst1_u8(dst, vreinterpret_u8_u32(vadd_u32(vmovn_u64(values), frame)));
	}
};

template <>
struct BitstreamOutput<uint64_t, uint64_t> {
	using frame_t = uint64x2_t;
	static frame_t Frame(uint64_t frame) {
		return vdupq_n_u64(frame);
	}
	static void Store(data_ptr_t dst, uint64x2_t values, frame_t frame) {
		vst1q_u8(dst, vreinterpretq_u8_u64(vaddq_u64(values, frame)));
	}
};

//! Unpacks the groups of one lane width; each is its own function, so a call saves only the registers its loops use
template <class LANE, class T>
__attribute__((noinline)) void UnpackBitstream(data_ptr_t dst, const_data_ptr_t src, idx_t groups,
                                               bitpacking_width_t width, T frame_value) {
	using LANE_OPS = BitstreamLane<LANE>;
	using OUTPUT = BitstreamOutput<LANE, T>;
	constexpr idx_t LANES = BitstreamVector<LANE>::LANES;
	constexpr idx_t VECTORS = BitstreamWidth<LANE>::VECTORS;
	D_ASSERT(BitstreamLaneWidth<LANE>(width) && width <= sizeof(T) * 8);
	const auto &tables = BITSTREAM_TABLES<LANE>;
	const auto &entry = tables.width[width];
	uint8x16_t index[VECTORS];
	typename LANE_OPS::shift_t shift[VECTORS];
	idx_t offset[VECTORS];
	for (idx_t v = 0; v < VECTORS; v++) {
		index[v] = vld1q_u8(entry.vector[v].index);
		shift[v] = LANE_OPS::LoadShift(entry.vector[v].shift);
		offset[v] = entry.vector[v].offset;
	}
	const auto mask = LANE_OPS::Mask(width);
	const auto frame = OUTPUT::Frame(frame_value);
	const idx_t blocks = groups * BitpackingPrimitives::BITPACKING_ALGORITHM_GROUP_SIZE / BITSTREAM_BLOCK_VALUES;
	const idx_t packed_bytes = blocks * width;
	const idx_t tail_blocks = MinValue<idx_t>(entry.tail_blocks, blocks);

	auto block_src = src;
	auto block_dst = dst;
	for (idx_t remaining = blocks - tail_blocks; remaining > 0; remaining--) {
		for (idx_t v = 0; v < VECTORS; v++) {
			const auto bytes = vqtbl1q_u8(vld1q_u8(block_src + offset[v]), index[v]);
			OUTPUT::Store(block_dst + v * LANES * sizeof(T), LANE_OPS::Extract(bytes, shift[v], mask), frame);
		}
		block_src += width;
		block_dst += BITSTREAM_BLOCK_VALUES * sizeof(T);
	}
	// the tail entries of the block k blocks before the end start at k - 1 vectors of entries
	const auto end = src + packed_bytes;
	const auto tail = tables.tail + entry.tail_start;
	for (auto block_tail = tail + VECTORS * tail_blocks; block_tail > tail;) {
		block_tail -= VECTORS;
		for (idx_t v = 0; v < VECTORS; v++) {
			const auto &tail_vector = block_tail[v];
			const auto bytes = vqtbl1q_u8(vld1q_u8(end - tail_vector.from_end), vld1q_u8(tail_vector.index));
			OUTPUT::Store(block_dst + v * LANES * sizeof(T), LANE_OPS::Extract(bytes, shift[v], mask), frame);
		}
		block_dst += BITSTREAM_BLOCK_VALUES * sizeof(T);
	}
}

template <class T>
bool UnpackBitstreamLanes(data_ptr_t dst, const_data_ptr_t src, idx_t groups, bitpacking_width_t width, T frame) {
	D_ASSERT(width <= sizeof(T) * 8 &&
	         groups * BitpackingPrimitives::BITPACKING_ALGORITHM_GROUP_SIZE * width / 8 >= BITSTREAM_LOAD_SIZE);
	switch (BITSTREAM_LANES.lane_bits[width]) {
	case 32:
		UnpackBitstream<uint32_t, T>(dst, src, groups, width, frame);
		return true;
	case 64:
		UnpackBitstream<uint64_t, T>(dst, src, groups, width, frame);
		return true;
	default:
		return false;
	}
}

} // namespace

uint32_t DeltaPrefixSum::Decode(uint32_t *values, idx_t count, uint32_t previous) {
	const auto zero = vdupq_n_u32(0);
	auto running = vdupq_n_u32(previous);
	const auto vectors_end = values + count / 8 * 8;
	auto value = values;
	for (; value < vectors_end; value += 8) {
		auto low = vld1q_u32(value);
		auto high = vld1q_u32(value + 4);
		// sums within a vector: add the vector moved up one lane, then the result moved up two lanes
		low = vaddq_u32(low, vextq_u32(zero, low, 3));
		high = vaddq_u32(high, vextq_u32(zero, high, 3));
		low = vaddq_u32(low, vextq_u32(zero, low, 2));
		high = vaddq_u32(high, vextq_u32(zero, high, 2));
		high = vaddq_u32(high, vdupq_laneq_u32(low, 3));
		vst1q_u32(value, vaddq_u32(low, running));
		vst1q_u32(value + 4, vaddq_u32(high, running));
		running = vaddq_u32(running, vdupq_laneq_u32(high, 3));
	}
	auto last = vgetq_lane_u32(running, 0);
	for (; value < values + count; value++) {
		last = *value += last;
	}
	return last;
}

uint64_t DeltaPrefixSum::Decode(uint64_t *values, idx_t count, uint64_t previous) {
	const auto zero = vdupq_n_u64(0);
	auto running = vdupq_n_u64(previous);
	const auto vectors_end = values + count / 4 * 4;
	auto value = values;
	for (; value < vectors_end; value += 4) {
		auto low = vld1q_u64(value);
		auto high = vld1q_u64(value + 2);
		// sums within a vector: add the vector moved up one lane
		low = vaddq_u64(low, vextq_u64(zero, low, 1));
		high = vaddq_u64(high, vextq_u64(zero, high, 1));
		high = vaddq_u64(high, vdupq_laneq_u64(low, 1));
		vst1q_u64(value, vaddq_u64(low, running));
		vst1q_u64(value + 2, vaddq_u64(high, running));
		running = vaddq_u64(running, vdupq_laneq_u64(high, 1));
	}
	auto last = vgetq_lane_u64(running, 0);
	for (; value < values + count; value++) {
		last = *value += last;
	}
	return last;
}

bool BitstreamUnpacker::Unpack(data_ptr_t dst, const_data_ptr_t src, idx_t groups, bitpacking_width_t width,
                               uint8_t frame) {
	D_ASSERT(groups * BitpackingPrimitives::BITPACKING_ALGORITHM_GROUP_SIZE * width / 8 >= BITSTREAM_LOAD_SIZE);
	if (!BitstreamLaneWidth<uint16_t>(width)) {
		return false;
	}
	UnpackBitstream<uint16_t, uint8_t>(dst, src, groups, width, frame);
	return true;
}

bool BitstreamUnpacker::Unpack(data_ptr_t dst, const_data_ptr_t src, idx_t groups, bitpacking_width_t width,
                               uint32_t frame) {
	return UnpackBitstreamLanes(dst, src, groups, width, frame);
}

bool BitstreamUnpacker::Unpack(data_ptr_t dst, const_data_ptr_t src, idx_t groups, bitpacking_width_t width,
                               uint64_t frame) {
	return UnpackBitstreamLanes(dst, src, groups, width, frame);
}

} // namespace duckdb

#endif
