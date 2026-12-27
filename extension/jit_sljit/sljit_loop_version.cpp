#include "sljit_loop_version.hpp"

#include "sljit_codegen_internal.hpp"
#include "sljit_native_types.hpp"

namespace duckdb {

static constexpr idx_t ROW_LOOP_SHAPES = 6;
static constexpr idx_t ROW_LOOP_MODES = 4;
static constexpr uint8_t COMBINED_MASK_LOOP = ROW_LOOP_SHAPES * ROW_LOOP_MODES;
static constexpr uint8_t SOURCES_CHECKED_LOOP = COMBINED_MASK_LOOP + 1;
static constexpr uint8_t FIRST_PACKED_LOOP = SOURCES_CHECKED_LOOP + 1;
static constexpr idx_t PACKED_LOOPS = 5;
static constexpr uint8_t FIRST_RUN_LOOP = FIRST_PACKED_LOOP + 2 * PACKED_LOOPS;
static_assert(SLJIT_LOOP_VERSION_COUNT == FIRST_RUN_LOOP + 2,
              "SLJIT loop versions must number every row loop, packed loop and run loop");

static const char *const KERNEL_NAMES[SLJIT_LOOP_KERNEL_COUNT] = {"select",  "ungrouped",        "perfect_hash",
                                                                  "grouped", "dictionary_entry", "vector"};
static const char *const SHAPE_NAMES[ROW_LOOP_SHAPES] = {"flat_valid",       "flat_nullable",  "logical_valid",
                                                         "logical_nullable", "selected_valid", "selected_nullable"};
static const char *const MODE_NAMES[ROW_LOOP_MODES] = {"branching", "guarded", "folded", "compact"};
static const char *const PACKED_NAMES[PACKED_LOOPS] = {"select", "compact", "hybrid", "aggregate", "vector"};

uint8_t SljitRowLoopVersion(idx_t shape_index, SljitRowLoopMode mode) {
	D_ASSERT(shape_index < ROW_LOOP_SHAPES);
	return UnsafeNumericCast<uint8_t>(shape_index * ROW_LOOP_MODES + static_cast<idx_t>(mode));
}

uint8_t SljitCombinedMaskLoopVersion() {
	return COMBINED_MASK_LOOP;
}

uint8_t SljitSourcesCheckedLoopVersion() {
	return SOURCES_CHECKED_LOOP;
}

uint8_t SljitPackedLoopVersion(SljitPackedLoop loop, bool masks_nulls) {
	return UnsafeNumericCast<uint8_t>(FIRST_PACKED_LOOP + 2 * static_cast<idx_t>(loop) + (masks_nulls ? 1 : 0));
}

uint8_t SljitRunCarriedLoopVersion(bool selected_keys) {
	return UnsafeNumericCast<uint8_t>(FIRST_RUN_LOOP + (selected_keys ? 1 : 0));
}

static string LoopVersionName(idx_t version) {
	if (version < COMBINED_MASK_LOOP) {
		return string(SHAPE_NAMES[version / ROW_LOOP_MODES]) + "." + MODE_NAMES[version % ROW_LOOP_MODES];
	}
	if (version == COMBINED_MASK_LOOP) {
		return "flat_nullable.combined_mask";
	}
	if (version == SOURCES_CHECKED_LOOP) {
		return "flat_nullable.sources_checked";
	}
	if (version >= FIRST_RUN_LOOP) {
		return version == FIRST_RUN_LOOP ? "runs.flat_keys" : "runs.selected_keys";
	}
	const auto packed = version - FIRST_PACKED_LOOP;
	return string("packed.") + PACKED_NAMES[packed / 2] + (packed % 2 ? ".nullable" : "");
}

void EmitSljitLoopMark(struct sljit_compiler *compiler, SljitLoopMark mark) {
	D_ASSERT(mark.version < SLJIT_LOOP_VERSION_COUNT);
	// a kernel's number plus one: zero is a loop that did not run
	sljit_emit_op1(compiler, SLJIT_MOV_U8, SLJIT_MEM1(SLJIT_S0),
	               NumericCast<sljit_sw>(offsetof(SljitNativeVectorInput, loop_versions) + mark.version), SLJIT_IMM,
	               static_cast<sljit_sw>(mark.kernel) + 1);
}

atomic<idx_t> sljit_loop_version_scopes(0);

// per kernel, a bit for each version this thread's kernel calls ran inside the scope
static thread_local uint64_t seen_loop_versions[SLJIT_LOOP_KERNEL_COUNT];

void SljitNoteLoopVersions(uint8_t *loop_versions) {
	for (idx_t version = 0; version < SLJIT_LOOP_VERSION_COUNT; version++) {
		if (loop_versions[version]) {
			D_ASSERT(loop_versions[version] <= SLJIT_LOOP_KERNEL_COUNT);
			seen_loop_versions[loop_versions[version] - 1] |= uint64_t(1) << version;
			loop_versions[version] = 0;
		}
	}
}

void SljitLoopVersionScope::Begin() {
	// what this thread noted for another traced run's kernel calls outside a scope is not this run's
	for (auto &seen : seen_loop_versions) {
		seen = 0;
	}
	sljit_loop_version_scopes++;
}

void SljitLoopVersionScope::End() {
	sljit_loop_version_scopes--;
	try {
		for (idx_t kernel = 0; kernel < SLJIT_LOOP_KERNEL_COUNT; kernel++) {
			for (idx_t version = 0; version < SLJIT_LOOP_VERSION_COUNT; version++) {
				if (seen_loop_versions[kernel] & (uint64_t(1) << version)) {
					const auto path = string("loop.") + KERNEL_NAMES[kernel] + "." + LoopVersionName(version);
					runtime.RecordJitRuntimePath(path.c_str(), 1);
				}
			}
		}
	} catch (...) { // NOLINT: a trace record that cannot be kept must not end the query from a destructor
	}
}

} // namespace duckdb
