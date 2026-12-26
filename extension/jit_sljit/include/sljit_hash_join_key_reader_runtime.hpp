//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_hash_join_key_reader_runtime.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "sljit_hash_join_runtime.hpp"

#include "duckdb/common/operator/cast_operators.hpp"

#include <type_traits>

namespace duckdb {

//! Narrows a key read from the BIGINT source of an elided INTEGER cast; a value the cast rejects raises its error
static inline int32_t SljitNarrowHashJoinSourceKey0(int64_t value, const SljitBoundIntegerCastChain &cast) {
	int32_t result;
	if (!TryCast::Operation<int64_t, int32_t>(value, result)) {
		cast.ThrowCastError(value);
	}
	return result;
}

template <bool UNCHECKED>
static inline int32_t SljitCastHashJoinKeyInt64ToInt32(int64_t value, const SljitBoundIntegerCastChain &cast) {
	if constexpr (UNCHECKED) {
		return UnsafeNumericCast<int32_t>(value);
	} else {
		return SljitNarrowHashJoinSourceKey0(value, cast);
	}
}

template <class T>
struct SljitHashJoinDirectKeyReader {
	using Key = T;

	explicit SljitHashJoinDirectKeyReader(const SljitNativeRegularHashJoinProbeInput &input, idx_t key_idx = 0)
	    : data(reinterpret_cast<const T *__restrict>(input.source_data[key_idx])) {
	}

	inline T Load(const sel_t source_idx) const {
		return data[source_idx];
	}

	const T *__restrict data;
};

//! Reads the first key from the BIGINT source of an elided INTEGER cast
template <bool UNCHECKED>
struct SljitHashJoinInt64ToInt32KeyReader {
	using Key = int32_t;

	explicit SljitHashJoinInt64ToInt32KeyReader(const SljitNativeRegularHashJoinProbeInput &input, idx_t = 0)
	    : data(reinterpret_cast<const int64_t *__restrict>(input.source_data[0])), cast(input.source_key0_cast) {
	}

	inline int32_t Load(const sel_t source_idx) const {
		return SljitCastHashJoinKeyInt64ToInt32<UNCHECKED>(data[source_idx], cast);
	}

	const int64_t *__restrict data;
	const SljitBoundIntegerCastChain &cast;
};

template <class DISPATCH>
struct SljitHashJoinDirectKeyReaderDispatch {
	DISPATCH &dispatch;

	template <class T>
	void Execute() {
		if constexpr (std::is_floating_point<T>::value) {
			throw InternalException("SLJIT hash join does not look up floating point keys");
		} else {
			dispatch.template Execute<SljitHashJoinDirectKeyReader<T>>();
		}
	}
};

//! Dispatches the reader of an equality key, whose values hash and compare as DuckDB's of the reader's type do
template <class DISPATCH>
static void SljitDispatchHashJoinKeyReader(const SljitNativeHashJoinProbePlan &plan,
                                           const SljitNativeRegularHashJoinProbeInput &input, idx_t key_idx,
                                           DISPATCH &dispatch) {
	const auto kind = plan.keys[key_idx].key_kind;
	if (key_idx == 0 && input.source_key0_int64_to_int32) {
		if (kind != SljitNativeHashJoinKeyKind::INT32) {
			throw InternalException("SLJIT hash join reads a BIGINT source for a key that is no INTEGER");
		}
		if (input.source_key0_int64_to_int32_unchecked) {
			dispatch.template Execute<SljitHashJoinInt64ToInt32KeyReader<true>>();
		} else {
			dispatch.template Execute<SljitHashJoinInt64ToInt32KeyReader<false>>();
		}
		return;
	}
	SljitHashJoinDirectKeyReaderDispatch<DISPATCH> direct_dispatch {dispatch};
	if (!SljitDispatchHashJoinKeyKind(kind, direct_dispatch)) {
		throw InternalException("SLJIT hash join has an unknown key kind");
	}
}

template <class DISPATCH>
struct SljitHashJoinDirectoryKeyReaderDispatch {
	DISPATCH &dispatch;

	template <class KEY_READER>
	void Execute() {
		if constexpr (std::is_integral<typename KEY_READER::Key>::value) {
			dispatch.template Execute<KEY_READER>();
		} else {
			throw InternalException("SLJIT hash join directory holds keys that are no integers of up to 64 bits");
		}
	}
};

//! Dispatches the reader of the one equality key of a direct table or a membership filter
template <class DISPATCH>
static void SljitDispatchHashJoinDirectoryKeyReader(const SljitNativeHashJoinProbePlan &plan,
                                                    const SljitNativeRegularHashJoinProbeInput &input,
                                                    DISPATCH &dispatch) {
	SljitHashJoinDirectoryKeyReaderDispatch<DISPATCH> directory_dispatch {dispatch};
	SljitDispatchHashJoinKeyReader(plan, input, 0, directory_dispatch);
}

} // namespace duckdb
