//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_string_test_runtime.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/common/types/selection_vector.hpp"
#include "duckdb/common/types/vector.hpp"

#include "sljitLir.h"

namespace duckdb {

struct SljitNativeStringLikeFragment {
	idx_t start = 0;
	idx_t length = 0;
	idx_t anchor = 0;
	idx_t pair_anchor = 0;
};

struct SljitNativeStringConstant {
	explicit SljitNativeStringConstant(string value_p);

	string value;
	vector<SljitNativeStringLikeFragment> like_fragments;
	bool like_anchor_start = true;
	bool like_anchor_end = true;
};

sljit_sw SLJIT_FUNC SljitNativeStringLikePercentOnly(const char *sdata, idx_t slen,
                                                     const SljitNativeStringConstant *pattern);
sljit_sw SLJIT_FUNC SljitNativeStringLikeTwoUnanchoredFragments(const char *sdata, idx_t slen,
                                                                const SljitNativeStringConstant *pattern);
sljit_sw SLJIT_FUNC SljitNativeStringContainsConstant(const char *sdata, idx_t slen,
                                                      const SljitNativeStringConstant *needle);
//! The order of a string and the constant as DuckDB compares strings: their bytes unsigned, then their lengths; -1, 0
//! or 1
sljit_sw SLJIT_FUNC SljitNativeStringCompareConstant(const char *sdata, idx_t slen,
                                                     const SljitNativeStringConstant *constant);

} // namespace duckdb
