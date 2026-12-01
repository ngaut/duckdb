#include "sljit_aggregate_source_hoist_codegen.hpp"

#include <algorithm>

namespace duckdb {

static void AddSljitAggregateSourceUse(vector<pair<idx_t, idx_t>> &source_uses, idx_t source_index) {
	for (auto &entry : source_uses) {
		if (entry.first == source_index) {
			entry.second++;
			return;
		}
	}
	source_uses.emplace_back(source_index, 1);
}

static void CountSljitAggregateExpressionSourceUses(const ExecutionExpressionIR &node,
                                                    vector<pair<idx_t, idx_t>> &source_uses) {
	if (node.kind == ExecutionExpressionIRKind::REFERENCE) {
		AddSljitAggregateSourceUse(source_uses, node.ref_index);
		return;
	}
	if (node.left) {
		CountSljitAggregateExpressionSourceUses(*node.left, source_uses);
	}
	if (node.right) {
		CountSljitAggregateExpressionSourceUses(*node.right, source_uses);
	}
	if (node.else_node) {
		CountSljitAggregateExpressionSourceUses(*node.else_node, source_uses);
	}
	for (auto &child : node.children) {
		if (child) {
			CountSljitAggregateExpressionSourceUses(*child, source_uses);
		}
	}
}

//! Most used first, ties by source index
static void SortSljitAggregateSourceUses(vector<pair<idx_t, idx_t>> &source_uses) {
	std::sort(source_uses.begin(), source_uses.end(),
	          [](const pair<idx_t, idx_t> &left, const pair<idx_t, idx_t> &right) {
		          if (left.second != right.second) {
			          return left.second > right.second;
		          }
		          return left.first < right.first;
	          });
}

static vector<pair<idx_t, idx_t>>
BuildSljitAggregateSourceUseCounts(const vector<SljitNativeRegionExpressionPlan> &payloads,
                                   const vector<reference<const ExecutionExpressionIR>> &expressions) {
	vector<pair<idx_t, idx_t>> source_uses;
	for (auto &payload : payloads) {
		if (payload.kind == SljitNativeRegionExpressionKind::REFERENCE) {
			AddSljitAggregateSourceUse(source_uses, payload.source_index);
		} else if (payload.expression_tree) {
			CountSljitAggregateExpressionSourceUses(*payload.expression_tree, source_uses);
		}
	}
	for (auto &expression : expressions) {
		CountSljitAggregateExpressionSourceUses(expression.get(), source_uses);
	}
	SortSljitAggregateSourceUses(source_uses);
	return source_uses;
}

static vector<SljitTypedExpressionTreeLoopHoist>
BuildSljitSourceDataPointerHoists(vector<pair<idx_t, idx_t>> source_uses, const vector<sljit_s32> &data_regs,
                                  idx_t min_use_count) {
	vector<SljitTypedExpressionTreeLoopHoist> result;
	if (data_regs.empty()) {
		return result;
	}
	for (auto &entry : source_uses) {
		if (entry.second < min_use_count || result.size() >= data_regs.size()) {
			break;
		}
		SljitTypedExpressionTreeLoopHoist hoist;
		hoist.source_index = entry.first;
		hoist.location = SljitOperand::Register(data_regs[result.size()]);
		result.push_back(hoist);
	}
	return result;
}

vector<SljitTypedExpressionTreeLoopHoist>
BuildSljitAggregateSourceDataPointerHoists(const vector<SljitNativeRegionExpressionPlan> &payloads,
                                           const vector<reference<const ExecutionExpressionIR>> &expressions,
                                           const vector<sljit_s32> &data_regs, idx_t min_use_count) {
	return BuildSljitSourceDataPointerHoists(BuildSljitAggregateSourceUseCounts(payloads, expressions), data_regs,
	                                         min_use_count);
}

vector<SljitTypedExpressionTreeLoopHoist>
BuildSljitAggregateSourceDataPointerHoists(const vector<SljitNativeRegionExpressionPlan> &payloads,
                                           const vector<reference<const ExecutionExpressionIR>> &expressions,
                                           SljitKernelFrame &frame) {
	vector<SljitTypedExpressionTreeLoopHoist> result;
	for (auto &entry : BuildSljitAggregateSourceUseCounts(payloads, expressions)) {
		auto reg = frame.AllocateRegister();
		if (!reg) {
			break;
		}
		SljitTypedExpressionTreeLoopHoist hoist;
		hoist.source_index = entry.first;
		hoist.location = SljitOperand::Register(reg);
		result.push_back(hoist);
	}
	return result;
}

vector<SljitTypedExpressionTreeLoopHoist>
BuildSljitExpressionSourceDataPointerHoists(const vector<reference<const ExecutionExpressionIR>> &expressions,
                                            const vector<sljit_s32> &data_regs, idx_t min_use_count) {
	return BuildSljitAggregateSourceDataPointerHoists({}, expressions, data_regs, min_use_count);
}

} // namespace duckdb
