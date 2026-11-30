#include "duckdb/common/bitpacking.hpp"

#if defined(__aarch64__) && defined(__ARM_NEON)
#include <arm_neon.h>

namespace duckdb {

namespace {

static constexpr idx_t BITSTREAM_LOAD_SIZE = BitstreamUnpacker::LOAD_SIZE;
static constexpr idx_t BITSTREAM_BLOCK_VALUES = 8;
static constexpr uint32_t BITSTREAM_WIDTHS = BitstreamUnpacker::LANE_BITS + 1;

//! Eight values fill width bytes, so a block of eight values repeats two quads of four lanes over the bitstream. A
//! quad loads a vector of bytes at its offset into the block; lane l takes the four bytes starting at the byte that
//! holds the first bit of its value and shifts right by that bit's position in the byte.
struct BitstreamQuad {
	uint8_t index[BITSTREAM_LOAD_SIZE] = {};
	int32_t shift[4] = {};
	uint32_t offset = 0;
};

//! How a quad of one of the last blocks loads: at its own offset while a vector of bytes remains from there, else the
//! last vector of bytes, with its gather indexes moved by the distance. A gathered byte past the packed bytes only
//! holds bits above the lane's value, and the table lookup yields zero for it.
struct BitstreamTailQuad {
	uint8_t index[BITSTREAM_LOAD_SIZE] = {};
	//! The distance from the load to the end of the packed bytes
	uint32_t from_end = 0;
};

struct BitstreamWidth {
	BitstreamQuad quad[2];
	//! The last blocks whose second quad cannot load at its own offset, and their first entry in the tail table
	uint32_t tail_blocks = 0;
	uint32_t tail_start = 0;
};

//! The last blocks need a tail quad when quad 1 of the block k blocks before the end reads past it: k * width <
//! offset + load size
constexpr uint32_t BitstreamTailBlocks(uint32_t width) {
	return static_cast<uint32_t>((width * 4 / 8 + BITSTREAM_LOAD_SIZE - 1) / width);
}

constexpr uint32_t BitstreamTailQuads() {
	uint32_t quads = 0;
	for (uint32_t width = 1; width < BITSTREAM_WIDTHS; width++) {
		quads += 2 * BitstreamTailBlocks(width);
	}
	return quads;
}

struct BitstreamTables {
	BitstreamWidth width[BITSTREAM_WIDTHS];
	BitstreamTailQuad tail[BitstreamTailQuads()];
};

constexpr BitstreamTables MakeBitstreamTables() {
	BitstreamTables tables;
	uint32_t tail = 0;
	for (uint32_t width = 1; width < BITSTREAM_WIDTHS; width++) {
		auto &entry = tables.width[width];
		for (uint32_t q = 0; q < 2; q++) {
			auto &quad = entry.quad[q];
			quad.offset = (q * 4 * width) / 8;
			for (uint32_t lane = 0; lane < 4; lane++) {
				const uint32_t bit = (q * 4 + lane) * width;
				for (uint32_t byte = 0; byte < 4; byte++) {
					quad.index[lane * 4 + byte] = static_cast<uint8_t>(bit / 8 - quad.offset + byte);
				}
				quad.shift[lane] = -static_cast<int32_t>(bit % 8);
			}
		}
		entry.tail_blocks = BitstreamTailBlocks(width);
		entry.tail_start = tail;
		// the entries of the block k blocks before the end, k = 1 first
		for (uint32_t k = 1; k <= entry.tail_blocks; k++) {
			for (uint32_t q = 0; q < 2; q++) {
				auto &tail_quad = tables.tail[tail++];
				const uint32_t start_from_end = k * width - entry.quad[q].offset;
				tail_quad.from_end = start_from_end >= BITSTREAM_LOAD_SIZE ? start_from_end : BITSTREAM_LOAD_SIZE;
				for (uint32_t i = 0; i < BITSTREAM_LOAD_SIZE; i++) {
					tail_quad.index[i] =
					    static_cast<uint8_t>(entry.quad[q].index[i] + tail_quad.from_end - start_from_end);
				}
			}
		}
	}
	return tables;
}

constexpr BitstreamTables BITSTREAM_TABLES = MakeBitstreamTables();

inline uint32x4_t BitstreamUnpackQuad(const_data_ptr_t src, uint8x16_t index, int32x4_t shift, uint32x4_t mask) {
	const auto bytes = vqtbl1q_u8(vld1q_u8(src), index);
	return vandq_u32(vshlq_u32(vreinterpretq_u32_u8(bytes), shift), mask);
}

inline void BitstreamStoreQuad(data_ptr_t dst, uint32x4_t values, uint32x4_t frame) {
	vst1q_u8(dst, vreinterpretq_u8_u32(vaddq_u32(values, frame)));
}

inline void BitstreamStoreQuad(data_ptr_t dst, uint32x4_t values, uint64x2_t frame) {
	vst1q_u8(dst, vreinterpretq_u8_u64(vaddq_u64(vmovl_u32(vget_low_u32(values)), frame)));
	vst1q_u8(dst + 2 * sizeof(uint64_t), vreinterpretq_u8_u64(vaddq_u64(vmovl_high_u32(values), frame)));
}

template <class T, class FRAME>
void UnpackBitstream(data_ptr_t dst, const_data_ptr_t src, idx_t groups, bitpacking_width_t width, FRAME frame) {
	D_ASSERT(BitstreamUnpacker::Supports(width, groups));
	const auto &entry = BITSTREAM_TABLES.width[width];
	const uint8x16_t index[2] = {vld1q_u8(entry.quad[0].index), vld1q_u8(entry.quad[1].index)};
	const int32x4_t shift[2] = {vld1q_s32(entry.quad[0].shift), vld1q_s32(entry.quad[1].shift)};
	const idx_t offset[2] = {entry.quad[0].offset, entry.quad[1].offset};
	const auto mask = vdupq_n_u32(NumericLimits<uint32_t>::Maximum() >> (BitstreamUnpacker::LANE_BITS - width));
	const idx_t blocks = groups * BitpackingPrimitives::BITPACKING_ALGORITHM_GROUP_SIZE / BITSTREAM_BLOCK_VALUES;
	const idx_t tail_blocks = MinValue<idx_t>(entry.tail_blocks, blocks);

	idx_t b = 0;
	for (; b < blocks - tail_blocks; b++) {
		const auto block_src = src + b * width;
		const auto block_dst = dst + b * BITSTREAM_BLOCK_VALUES * sizeof(T);
		BitstreamStoreQuad(block_dst, BitstreamUnpackQuad(block_src + offset[0], index[0], shift[0], mask), frame);
		BitstreamStoreQuad(block_dst + 4 * sizeof(T),
		                   BitstreamUnpackQuad(block_src + offset[1], index[1], shift[1], mask), frame);
	}
	const auto end = src + blocks * width;
	const auto tail = BITSTREAM_TABLES.tail + entry.tail_start;
	for (; b < blocks; b++) {
		const auto block_tail = tail + 2 * (blocks - b - 1);
		const auto block_dst = dst + b * BITSTREAM_BLOCK_VALUES * sizeof(T);
		for (idx_t q = 0; q < 2; q++) {
			const auto &tail_quad = block_tail[q];
			BitstreamStoreQuad(block_dst + q * 4 * sizeof(T),
			                   BitstreamUnpackQuad(end - tail_quad.from_end, vld1q_u8(tail_quad.index), shift[q], mask),
			                   frame);
		}
	}
}

} // namespace

void BitstreamUnpacker::Unpack(data_ptr_t dst, const_data_ptr_t src, idx_t groups, bitpacking_width_t width,
                               uint32_t frame) {
	UnpackBitstream<uint32_t>(dst, src, groups, width, vdupq_n_u32(frame));
}

void BitstreamUnpacker::Unpack(data_ptr_t dst, const_data_ptr_t src, idx_t groups, bitpacking_width_t width,
                               uint64_t frame) {
	UnpackBitstream<uint64_t>(dst, src, groups, width, vdupq_n_u64(frame));
}

} // namespace duckdb

#endif
