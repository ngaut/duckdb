//===----------------------------------------------------------------------===//
//                         DuckDB
//
// sljit_fsst_string_matcher.cpp
//
//
//===----------------------------------------------------------------------===//

#include "sljit_fsst_string_matcher.hpp"

#include "sljit_native_types.hpp"
#include "sljit_string_test_runtime.hpp"
#include "sljit_typed_expression_plan.hpp"

#include <cstring>

#if defined(__aarch64__)
#include <arm_neon.h>
#endif

#if defined(_MSC_VER)
#define SLJIT_FSST_NOINLINE __declspec(noinline)
#elif defined(__GNUC__) || defined(__clang__)
#define SLJIT_FSST_NOINLINE __attribute__((noinline))
#else
#define SLJIT_FSST_NOINLINE
#endif

namespace duckdb {

namespace {

//! The matcher doubles the states for escapes, which a byte addresses
static constexpr idx_t MAX_STATES = 128;

//! A deterministic automaton over bytes under construction, starting in state 0
struct ByteAutomaton {
	//! transitions[state * 256 + byte]
	vector<uint8_t> transitions;
	vector<bool> accepting;

	idx_t StateCount() const {
		return accepting.size();
	}
};

//! A pattern token: a literal byte, or a gap that matches any number of bytes
struct PatternToken {
	bool gap;
	uint8_t byte;
};

void AppendLiteral(vector<PatternToken> &tokens, const string &literal) {
	for (auto character : literal) {
		tokens.push_back({false, static_cast<uint8_t>(character)});
	}
}

void AppendGap(vector<PatternToken> &tokens) {
	if (tokens.empty() || !tokens.back().gap) {
		tokens.push_back({true, 0});
	}
}

//! The tokens of a LIKE pattern: the lowered patterns have no '_' and no escape, so '%' is a gap and every other byte
//! is literal
void AppendLikeTokens(vector<PatternToken> &tokens, const string &pattern) {
	for (auto character : pattern) {
		if (character == '%') {
			AppendGap(tokens);
		} else {
			tokens.push_back({false, static_cast<uint8_t>(character)});
		}
	}
}

//! The automaton of a pattern by subset construction: a state is the set of pattern positions the input read so far
//! can end at, position i having matched the first i tokens; a gap also matches nothing, so a set holds the position
//! after each of its gaps. A set of positions is a 64-bit mask, so a pattern has at most 63 tokens
bool TryBuildPatternAutomaton(const vector<PatternToken> &tokens, ByteAutomaton &result) {
	static constexpr idx_t MAX_TOKENS = 63;
	if (tokens.size() > MAX_TOKENS) {
		return false;
	}
	uint64_t gap_positions = 0;
	uint64_t literal_positions[256] = {};
	for (idx_t position = 0; position < tokens.size(); position++) {
		if (tokens[position].gap) {
			gap_positions |= uint64_t(1) << position;
		} else {
			literal_positions[tokens[position].byte] |= uint64_t(1) << position;
		}
	}
	auto close_over_gaps = [&](uint64_t positions) {
		for (auto next = positions | ((positions & gap_positions) << 1); next != positions;
		     next = positions | ((positions & gap_positions) << 1)) {
			positions = next;
		}
		return positions;
	};
	vector<uint64_t> states {close_over_gaps(1)};
	auto state_id = [&](uint64_t positions) -> idx_t {
		for (idx_t id = 0; id < states.size(); id++) {
			if (states[id] == positions) {
				return id;
			}
		}
		states.push_back(positions);
		return states.size() - 1;
	};
	const auto accept_position = uint64_t(1) << tokens.size();
	for (idx_t state = 0; state < states.size() && states.size() <= MAX_STATES; state++) {
		const auto positions = states[state];
		result.accepting.push_back((positions & accept_position) != 0);
		// a byte no literal of the set expects only keeps the positions on gaps
		const auto other = state_id(close_over_gaps(positions & gap_positions));
		for (idx_t byte = 0; byte < 256; byte++) {
			const auto advanced = positions & literal_positions[byte];
			// an automaton of more states than a byte numbers is given up below
			result.transitions.push_back(static_cast<uint8_t>(
			    advanced ? state_id(close_over_gaps((positions & gap_positions) | (advanced << 1))) : other));
		}
	}
	return states.size() <= MAX_STATES;
}

//! The automaton of a comparison with a constant of n bytes, as DuckDB orders strings: bytes unsigned, then lengths.
//! State i < n has read the constant's first i bytes, so the string so far is shorter; state n has read the constant;
//! the last two states have read a smaller or a larger byte, or a longer string, and stay there
bool TryBuildCompareAutomaton(const string &constant, SljitNativeIntegerCompareOp compare_op, ByteAutomaton &result) {
	const auto n = constant.size();
	if (n + 3 > MAX_STATES) {
		return false;
	}
	const auto less = n + 1;
	const auto greater = n + 2;
	for (idx_t state = 0; state <= greater; state++) {
		for (idx_t byte = 0; byte < 256; byte++) {
			idx_t next = state;
			if (state < n) {
				const auto expected = static_cast<uint8_t>(constant[state]);
				next = byte < expected ? less : (byte > expected ? greater : state + 1);
			} else if (state == n) {
				next = greater;
			}
			result.transitions.push_back(static_cast<uint8_t>(next));
		}
		const bool is_less = state < n || state == less;
		const bool is_equal = state == n;
		const bool is_greater = state == greater;
		switch (compare_op) {
		case SljitNativeIntegerCompareOp::EQUAL:
			result.accepting.push_back(is_equal);
			break;
		case SljitNativeIntegerCompareOp::NOT_EQUAL:
			result.accepting.push_back(!is_equal);
			break;
		case SljitNativeIntegerCompareOp::LESS_THAN:
			result.accepting.push_back(is_less);
			break;
		case SljitNativeIntegerCompareOp::LESS_THAN_OR_EQUAL:
			result.accepting.push_back(is_less || is_equal);
			break;
		case SljitNativeIntegerCompareOp::GREATER_THAN:
			result.accepting.push_back(is_greater);
			break;
		case SljitNativeIntegerCompareOp::GREATER_THAN_OR_EQUAL:
			result.accepting.push_back(is_greater || is_equal);
			break;
		}
	}
	return true;
}

//! The product automaton: it runs both at once and accepts as the conjunction combines their acceptance
bool TryBuildProductAutomaton(const ByteAutomaton &left, const ByteAutomaton &right, bool both, ByteAutomaton &result) {
	vector<idx_t> state_ids(left.StateCount() * right.StateCount(), DConstants::INVALID_INDEX);
	vector<idx_t> pairs {0};
	state_ids[0] = 0;
	for (idx_t state = 0; state < pairs.size(); state++) {
		const auto left_state = pairs[state] / right.StateCount();
		const auto right_state = pairs[state] % right.StateCount();
		result.accepting.push_back(both ? left.accepting[left_state] && right.accepting[right_state]
		                                : left.accepting[left_state] || right.accepting[right_state]);
		for (idx_t byte = 0; byte < 256; byte++) {
			const auto pair = left.transitions[left_state * 256 + byte] * right.StateCount() +
			                  right.transitions[right_state * 256 + byte];
			if (state_ids[pair] == DConstants::INVALID_INDEX) {
				if (pairs.size() == MAX_STATES) {
					return false;
				}
				state_ids[pair] = pairs.size();
				pairs.push_back(pair);
			}
			result.transitions.push_back(static_cast<uint8_t>(state_ids[pair]));
		}
	}
	return true;
}

//! The automaton that accepts a string when any of the automata accepts it
bool TryBuildAnyAutomaton(const vector<ByteAutomaton> &automata, ByteAutomaton &result) {
	if (automata.empty()) {
		return false;
	}
	result = automata[0];
	for (idx_t automaton_idx = 1; automaton_idx < automata.size(); automaton_idx++) {
		ByteAutomaton product;
		if (!TryBuildProductAutomaton(result, automata[automaton_idx], false, product)) {
			return false;
		}
		result = std::move(product);
	}
	return true;
}

//! The automaton of a string match's hits, whether or not the match is negated
bool TryBuildHitAutomaton(const SljitStringMatch &match, ByteAutomaton &result) {
	switch (match.kind) {
	case SljitStringMatchKind::COMPARE:
		return TryBuildCompareAutomaton(match.pattern->value, match.compare_op, result);
	case SljitStringMatchKind::CONTAINS: {
		vector<PatternToken> tokens;
		AppendGap(tokens);
		AppendLiteral(tokens, match.pattern->value);
		AppendGap(tokens);
		return TryBuildPatternAutomaton(tokens, result);
	}
	case SljitStringMatchKind::LIKE: {
		vector<PatternToken> tokens;
		AppendLikeTokens(tokens, match.pattern->value);
		return TryBuildPatternAutomaton(tokens, result);
	}
	default:
		break;
	}
	vector<ByteAutomaton> constants;
	for (auto &constant : match.constants) {
		constants.emplace_back();
		if (match.kind == SljitStringMatchKind::EQUALS) {
			if (!TryBuildCompareAutomaton(constant, SljitNativeIntegerCompareOp::EQUAL, constants.back())) {
				return false;
			}
			continue;
		}
		vector<PatternToken> tokens;
		if (match.kind == SljitStringMatchKind::ENDS_WITH) {
			AppendGap(tokens);
		}
		AppendLiteral(tokens, constant);
		if (match.kind == SljitStringMatchKind::STARTS_WITH) {
			AppendGap(tokens);
		}
		if (!TryBuildPatternAutomaton(tokens, constants.back())) {
			return false;
		}
	}
	return TryBuildAnyAutomaton(constants, result);
}

bool TryBuildMatchAutomaton(const SljitStringMatch &match, ByteAutomaton &result) {
	// a NULL in the list makes a miss NULL instead of false, which a NOT around it would not turn true
	if (match.constants.empty() || match.list_has_null || !TryBuildHitAutomaton(match, result)) {
		return false;
	}
	if (match.negated) {
		result.accepting.flip();
	}
	return true;
}

//! The automaton of a formula node over one string column: string tests combined by NOT, AND and OR. Each is true or
//! false for a string, which is never NULL here: storage evaluates the filter on NULL itself
bool TryBuildFormulaAutomaton(const SljitStringMatchFormula &formula, idx_t node_index, ByteAutomaton &result) {
	auto &node = formula.nodes[node_index];
	switch (node.kind) {
	case SljitStringMatchFormula::NodeKind::NOT:
		if (!TryBuildFormulaAutomaton(formula, node.children[0], result)) {
			return false;
		}
		result.accepting.flip();
		return true;
	case SljitStringMatchFormula::NodeKind::AND:
	case SljitStringMatchFormula::NodeKind::OR: {
		if (node.children.empty() || !TryBuildFormulaAutomaton(formula, node.children[0], result)) {
			return false;
		}
		const bool both = node.kind == SljitStringMatchFormula::NodeKind::AND;
		for (idx_t child_idx = 1; child_idx < node.children.size(); child_idx++) {
			ByteAutomaton child;
			ByteAutomaton product;
			if (!TryBuildFormulaAutomaton(formula, node.children[child_idx], child) ||
			    !TryBuildProductAutomaton(result, child, both, product)) {
				return false;
			}
			result = std::move(product);
		}
		return true;
	}
	case SljitStringMatchFormula::NodeKind::MATCH:
		return TryBuildMatchAutomaton(node.match, result);
	}
	return false;
}

} // namespace

bool SljitStringPatternAutomatonSupports(const SljitStringMatchFormula &formula) {
	unique_ptr<SljitStringPatternAutomaton> automaton;
	return TryBuildSljitStringPatternAutomaton(formula, automaton);
}

bool TryBuildSljitStringPatternAutomaton(const SljitStringMatchFormula &formula,
                                         unique_ptr<SljitStringPatternAutomaton> &result) {
	result.reset();
	ByteAutomaton automaton;
	if (!TryBuildFormulaAutomaton(formula, 0, automaton)) {
		return false;
	}
	result = make_uniq<SljitStringPatternAutomaton>();
	result->accepting = std::move(automaton.accepting);
	result->transitions = std::move(automaton.transitions);
	const auto state_count = result->StateCount();
	if (state_count <= SljitStringPatternAutomaton::COLUMN_STATES) {
		result->columns.assign(256 * SljitStringPatternAutomaton::COLUMN_STATES, 0);
		for (idx_t state = 0; state < state_count; state++) {
			for (idx_t byte = 0; byte < 256; byte++) {
				result->columns[byte * SljitStringPatternAutomaton::COLUMN_STATES + state] =
				    result->transitions[state * 256 + byte];
			}
		}
	}
	return true;
}

namespace {

//! The automaton advanced by whole FSST symbols. States below state_count are the automaton's; state_count + s is
//! state s after an escape code, waiting for the literal byte that follows it
class SljitFSSTStringMatcher final : public CompressedStringMatcher {
public:
	SljitFSSTStringMatcher(const SljitStringPatternAutomaton &automaton, const uint8_t *symbol_lengths,
	                       const uint64_t *symbols)
	    : transitions(automaton.StateCount() * 2 * 256), accepting(automaton.StateCount() * 2, false) {
		const auto state_count = automaton.StateCount();
		if (!TryAdvanceAllStates(automaton, symbol_lengths, symbols)) {
			for (idx_t state = 0; state < state_count; state++) {
				for (idx_t code = 0; code < ESCAPE_CODE; code++) {
					transitions[state * 256 + code] = WalkSymbol(automaton, state, symbol_lengths[code], symbols[code]);
				}
			}
		}
#ifdef D_ASSERT_IS_ENABLED
		for (idx_t state = 0; state < state_count; state++) {
			for (idx_t code = 0; code < ESCAPE_CODE; code++) {
				D_ASSERT(transitions[state * 256 + code] ==
				         WalkSymbol(automaton, state, symbol_lengths[code], symbols[code]));
			}
		}
#endif
		for (idx_t state = 0; state < state_count; state++) {
			transitions[state * 256 + ESCAPE_CODE] = static_cast<uint8_t>(state_count + state);
			memcpy(transitions.data() + (state_count + state) * 256, automaton.transitions.data() + state * 256, 256);
			accepting[state] = automaton.accepting[state];
		}
	}

	void Match(const_data_ptr_t codes, const uint32_t *lengths, idx_t count, bool *matches) const override {
		// strings run in their order, four side by side: a group runs as many steps as its longest string, and a lane
		// that finished keeps its state. Strings of a few codes whose lengths leave a fifth of those steps idle match
		// in order of their lengths instead, which costs an ordering and frees the steps; the first strings decide
		static constexpr idx_t LANES = 4;
		static constexpr idx_t ORDERED_MIN_AVERAGE_LENGTH = 8;
		static constexpr idx_t ORDERED_MIN_IDLE_FIFTHS = 1;
		static constexpr idx_t SAMPLE_COUNT = 256;
		const auto sample_count = MinValue(count, SAMPLE_COUNT) / LANES * LANES;
		idx_t sample_codes = 0;
		idx_t sample_steps = 0;
		for (idx_t group = 0; group < sample_count; group += LANES) {
			uint32_t steps = 0;
			for (idx_t lane = 0; lane < LANES; lane++) {
				sample_codes += lengths[group + lane];
				steps = MaxValue(steps, lengths[group + lane]);
			}
			sample_steps += LANES * steps;
		}
		if (sample_codes >= ORDERED_MIN_AVERAGE_LENGTH * sample_count &&
		    5 * (sample_steps - sample_codes) >= ORDERED_MIN_IDLE_FIFTHS * sample_steps) {
			MatchOrdered(codes, lengths, count, matches);
			return;
		}
		static const uint8_t EMPTY_STRING_CODE = 0;
		const auto table = transitions.data();
		idx_t offset = 0;
		idx_t i = 0;
		for (; i + LANES <= count; i += LANES) {
			const_data_ptr_t lane_codes[LANES];
			uint32_t lane_lengths[LANES];
			uint32_t steps = 0;
			for (idx_t lane = 0; lane < LANES; lane++) {
				lane_lengths[lane] = lengths[i + lane];
				lane_codes[lane] = lane_lengths[lane] ? codes + offset : &EMPTY_STRING_CODE;
				offset += lane_lengths[lane];
				steps = MaxValue(steps, lane_lengths[lane]);
			}
			uint32_t lane_states[LANES] = {0, 0, 0, 0};
			for (uint32_t step = 0; step < steps; step++) {
				for (idx_t lane = 0; lane < LANES; lane++) {
					const bool active = step < lane_lengths[lane];
					const auto next = table[lane_states[lane] * 256 + lane_codes[lane][active ? step : 0]];
					lane_states[lane] = active ? next : lane_states[lane];
				}
			}
			for (idx_t lane = 0; lane < LANES; lane++) {
				matches[i + lane] = accepting[lane_states[lane]];
			}
		}
		for (; i < count; i++) {
			uint32_t state = 0;
			for (uint32_t step = 0; step < lengths[i]; step++) {
				state = table[state * 256 + codes[offset + step]];
			}
			offset += lengths[i];
			matches[i] = accepting[state];
		}
	}

private:
	static constexpr idx_t ESCAPE_CODE = 255;

	//! The state a symbol's bytes move a state to
	static uint8_t WalkSymbol(const SljitStringPatternAutomaton &automaton, idx_t state, uint8_t length,
	                          uint64_t symbol) {
		for (idx_t i = 0; i < length; i++) {
			state = automaton.transitions[state * 256 + ((symbol >> (8 * i)) & 0xFF)];
		}
		return static_cast<uint8_t>(state);
	}

#if defined(__aarch64__)
	//! Moves all states over every symbol at once, VECTORS vectors of 16 states per table lookup, and lays the states
	//! they reach out by state
	template <idx_t VECTORS>
	void AdvanceAllStates(const SljitStringPatternAutomaton &automaton, const uint8_t *symbol_lengths,
	                      const uint64_t *symbols) {
		static constexpr idx_t WIDTH = SljitStringPatternAutomaton::COLUMN_STATES;
		uint8_t reached[ESCAPE_CODE * WIDTH];
		uint8_t identity_bytes[WIDTH];
		for (idx_t state = 0; state < WIDTH; state++) {
			identity_bytes[state] = static_cast<uint8_t>(state);
		}
		const auto columns = automaton.columns.data();
		for (idx_t code = 0; code < ESCAPE_CODE; code++) {
			uint8x16_t current[VECTORS];
			for (idx_t vector = 0; vector < VECTORS; vector++) {
				current[vector] = vld1q_u8(identity_bytes + 16 * vector);
			}
			const auto symbol = symbols[code];
			for (idx_t i = 0; i < symbol_lengths[code]; i++) {
				const auto column = columns + ((symbol >> (8 * i)) & 0xFF) * WIDTH;
				for (idx_t vector = 0; vector < VECTORS; vector++) {
					if (VECTORS == 1) {
						current[vector] = vqtbl1q_u8(vld1q_u8(column), current[vector]);
					} else if (VECTORS == 2) {
						current[vector] = vqtbl2q_u8(vld1q_u8_x2(column), current[vector]);
					} else if (VECTORS == 3) {
						current[vector] = vqtbl3q_u8(vld1q_u8_x3(column), current[vector]);
					} else {
						current[vector] = vqtbl4q_u8(vld1q_u8_x4(column), current[vector]);
					}
				}
			}
			for (idx_t vector = 0; vector < VECTORS; vector++) {
				vst1q_u8(reached + code * WIDTH + 16 * vector, current[vector]);
			}
		}
		for (idx_t state = 0; state < automaton.StateCount(); state++) {
			for (idx_t code = 0; code < ESCAPE_CODE; code++) {
				transitions[state * 256 + code] = reached[code * WIDTH + state];
			}
		}
	}
#endif

	bool TryAdvanceAllStates(const SljitStringPatternAutomaton &automaton, const uint8_t *symbol_lengths,
	                         const uint64_t *symbols) {
		if (automaton.columns.empty()) {
			return false;
		}
#if defined(__aarch64__)
		switch ((automaton.StateCount() + 15) / 16) {
		case 1:
			AdvanceAllStates<1>(automaton, symbol_lengths, symbols);
			return true;
		case 2:
			AdvanceAllStates<2>(automaton, symbol_lengths, symbols);
			return true;
		case 3:
			AdvanceAllStates<3>(automaton, symbol_lengths, symbols);
			return true;
		default:
			AdvanceAllStates<4>(automaton, symbol_lengths, symbols);
			return true;
		}
#else
		return false;
#endif
	}

	//! Runs LANES strings of one length side by side, each lane an independent chain of table lookups
	template <idx_t LANES>
	void RunLanes(const_data_ptr_t codes, const idx_t *starts, const uint16_t *rows, uint32_t length,
	              bool *matches) const {
		const auto table = transitions.data();
		const_data_ptr_t lane_codes[LANES];
		uint32_t states[LANES];
		for (idx_t lane = 0; lane < LANES; lane++) {
			lane_codes[lane] = codes + starts[rows[lane]];
			states[lane] = 0;
		}
		for (uint32_t step = 0; step < length; step++) {
			for (idx_t lane = 0; lane < LANES; lane++) {
				states[lane] = table[states[lane] * 256 + lane_codes[lane][step]];
			}
		}
		for (idx_t lane = 0; lane < LANES; lane++) {
			matches[rows[lane]] = accepting[states[lane]];
		}
	}

	//! The state after a string's codes
	uint32_t Run(const_data_ptr_t codes, uint32_t length) const {
		const auto table = transitions.data();
		uint32_t state = 0;
		for (uint32_t step = 0; step < length; step++) {
			state = table[state * 256 + codes[step]];
		}
		return state;
	}

	//! Kept out of line, so Match keeps the code it runs short strings with
	SLJIT_FSST_NOINLINE void MatchOrdered(const_data_ptr_t codes, const uint32_t *lengths, idx_t count,
	                                      bool *matches) const {
		for (idx_t begin = 0; begin < count; begin += STANDARD_VECTOR_SIZE) {
			codes = MatchBatch(codes, lengths + begin, MinValue<idx_t>(STANDARD_VECTOR_SIZE, count - begin),
			                   matches + begin);
		}
	}

	//! Matches up to a vector of strings and returns the codes after them. Each step of a string is a table lookup
	//! that waits on the one before: strings of equal length run in groups of eight, then four, side by side, each
	//! lane an independent chain that needs no check for its end. Ordering the strings by length forms the groups
	const_data_ptr_t MatchBatch(const_data_ptr_t codes, const uint32_t *lengths, idx_t count, bool *matches) const {
		//! Strings of at least this many codes match one by one
		static constexpr uint32_t GROUPED_LENGTHS = 256;
		D_ASSERT(count <= STANDARD_VECTOR_SIZE);
		idx_t starts[STANDARD_VECTOR_SIZE];
		idx_t offset = 0;
		for (idx_t i = 0; i < count; i++) {
			starts[i] = offset;
			offset += lengths[i];
		}
		uint32_t bucket_positions[GROUPED_LENGTHS + 1] = {};
		for (idx_t i = 0; i < count; i++) {
			bucket_positions[MinValue(lengths[i], GROUPED_LENGTHS)]++;
		}
		uint32_t position = 0;
		for (auto &bucket_position : bucket_positions) {
			const auto bucket_count = bucket_position;
			bucket_position = position;
			position += bucket_count;
		}
		uint16_t order[STANDARD_VECTOR_SIZE];
		for (idx_t i = 0; i < count; i++) {
			order[bucket_positions[MinValue(lengths[i], GROUPED_LENGTHS)]++] = UnsafeNumericCast<uint16_t>(i);
		}

		// bucket_positions[length] now ends the strings of that length
		uint32_t bucket_start = 0;
		for (uint32_t length = 0; length <= GROUPED_LENGTHS; length++) {
			const auto bucket_end = bucket_positions[length];
			auto i = bucket_start;
			if (length < GROUPED_LENGTHS) {
				for (; i + 8 <= bucket_end; i += 8) {
					RunLanes<8>(codes, starts, order + i, length, matches);
				}
				for (; i + 4 <= bucket_end; i += 4) {
					RunLanes<4>(codes, starts, order + i, length, matches);
				}
			}
			for (; i < bucket_end; i++) {
				const auto row = order[i];
				matches[row] = accepting[Run(codes + starts[row], lengths[row])];
			}
			bucket_start = bucket_end;
		}
		return codes + offset;
	}

	vector<uint8_t> transitions;
	vector<bool> accepting;
};

} // namespace

unique_ptr<CompressedStringMatcher> CreateSljitFSSTStringMatcher(const SljitStringPatternAutomaton &automaton,
                                                                 const uint8_t *symbol_lengths,
                                                                 const uint64_t *symbols) {
	return make_uniq<SljitFSSTStringMatcher>(automaton, symbol_lengths, symbols);
}

} // namespace duckdb
