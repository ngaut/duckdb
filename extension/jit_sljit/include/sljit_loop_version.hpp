//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_loop_version.hpp
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/atomic.hpp"
#include "duckdb/common/common.hpp"
#include "duckdb/execution/execution_region_runtime.hpp"

struct sljit_compiler;

namespace duckdb {

//! The kernels whose loops report that they ran
enum class SljitLoopKernel : uint8_t {
	SELECT,
	UNGROUPED_AGGREGATE,
	PERFECT_HASH_AGGREGATE,
	GROUPED_AGGREGATE,
	DICTIONARY_ENTRY_AGGREGATE,
	//! a projection's values or a BOOLEAN result
	VECTOR,
};
static constexpr idx_t SLJIT_LOOP_KERNEL_COUNT = 6;

//! How a row loop decides a row's update
enum class SljitRowLoopMode : uint8_t {
	//! a branch on the predicate
	BRANCHING,
	//! no branch: the update runs by the predicate's outcome
	GUARDED,
	//! a branch on the predicate's conjunction folded into one outcome
	FOLDED,
	//! no branch: the rows the predicate keeps are collected by its outcome, then updated
	COMPACT,
};

//! What a packed loop does with its lane masks
enum class SljitPackedLoop : uint8_t {
	//! appends the passing rows to a selection, a block or a group at a time
	SELECT,
	//! appends each group's passing lanes through a lane-mask table
	COMPACT,
	//! runs a scalar row per passing lane
	HYBRID,
	//! accumulates counts and sums under the masks
	AGGREGATE,
	//! stores each group's values
	VECTOR,
};

//! The row loops of six batch shapes in four modes, two more loops of a flat batch with NULLs, five packed loops with
//! and without NULLs, and the loops that carry a run's states in registers, over flat and over selected keys
static constexpr idx_t SLJIT_LOOP_VERSION_COUNT = 38;

//! One way a kernel runs a batch's rows: a row loop of a batch shape in a mode, or a packed loop. Generated code
//! stores its kernel at the version of each loop it enters with at least one row (or lane group) in
//! SljitNativeVectorInput::loop_versions: two instructions a batch. A traced run reports them as runtime paths named
//! loop.<kernel>.<version>, so a test tells which loop a query's rows took
struct SljitLoopMark {
	SljitLoopKernel kernel = SljitLoopKernel::VECTOR;
	uint8_t version = 0;
};

//! The row loop of the batch shape numbered shape_index (SljitRowShape) in a mode
uint8_t SljitRowLoopVersion(idx_t shape_index, SljitRowLoopMode mode);
//! A flat batch with NULLs whose rows read one combined validity mask
uint8_t SljitCombinedMaskLoopVersion();
//! The rows a packed loop over a flat batch with NULLs left: each tests its sources' validity
uint8_t SljitSourcesCheckedLoopVersion();
//! A packed loop; masks_nulls where it ANDs the lanes' validity into its masks
uint8_t SljitPackedLoopVersion(SljitPackedLoop loop, bool masks_nulls);
//! A loop that carries each run's states in registers; selected_keys where it reads the keys through their selections
uint8_t SljitRunCarriedLoopVersion(bool selected_keys);

//! Stores the mark in the kernel's input (S0). Clobbers no register the emitters name
void EmitSljitLoopMark(struct sljit_compiler *compiler, SljitLoopMark mark);

//! The traced runs collecting marks now: a kernel call notes its marks only while there is one
extern atomic<idx_t> sljit_loop_version_scopes;

//! Moves the loops a kernel call marked to those this thread has seen
void SljitNoteLoopVersions(uint8_t *loop_versions);

//! Where it collects (a traced run), reports the loops this thread's kernel calls mark within the scope as the
//! runtime's paths; elsewhere it costs a test
class SljitLoopVersionScope {
public:
	SljitLoopVersionScope(ExecutionRegionRuntime &runtime, bool collects) : runtime(runtime), collects(collects) {
		if (collects) {
			Begin();
		}
	}
	~SljitLoopVersionScope() {
		if (collects) {
			End();
		}
	}
	SljitLoopVersionScope(const SljitLoopVersionScope &) = delete;
	SljitLoopVersionScope &operator=(const SljitLoopVersionScope &) = delete;

private:
	void Begin();
	void End();

private:
	ExecutionRegionRuntime &runtime;
	const bool collects;
};

} // namespace duckdb
