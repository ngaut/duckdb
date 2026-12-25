#!/usr/bin/env python3
"""Tests of the generated code gate's verdicts."""

import unittest

from jit_coverage import (
    GENERATED_BELOW_FLOOR,
    GENERATED_FLOOR,
    LEFT_INSTRUCTION_SLACK,
    LISTED_CEILING,
    gate_failure,
    needs_confirmation,
    shapes,
)


def result(outcome="generated", speedup=1.5, native_instructions=100_000_000, jit_instructions=60_000_000, **keys):
    return {
        "family": keys.get("family", "types"),
        "shape": keys.get("shape", "random/int"),
        "outcome": outcome,
        "least_cycles_speedup": speedup,
        "native_instructions": native_instructions,
        "jit_instructions": jit_instructions,
    }


LISTED = {("joins", "anti"): "why"}


class GateFailureTest(unittest.TestCase):
    def test_generated_code_at_the_floor_passes(self):
        self.assertIsNone(gate_failure(result(speedup=GENERATED_FLOOR), {}))

    def test_generated_code_below_the_floor_fails(self):
        self.assertIn("generated code runs at 0.94x", gate_failure(result(speedup=0.94), {}))

    def test_a_listed_shape_below_native_passes(self):
        self.assertIsNone(gate_failure(result(speedup=0.5, family="joins", shape="anti"), LISTED))
        self.assertIsNone(gate_failure(result(speedup=LISTED_CEILING - 0.01, family="joins", shape="anti"), LISTED))

    def test_a_listed_shape_that_no_longer_loses_fails(self):
        self.assertIn("remove it", gate_failure(result(speedup=LISTED_CEILING, family="joins", shape="anti"), LISTED))

    def test_a_listed_shape_no_generated_code_runs_fails(self):
        left = result(outcome="declined", family="joins", shape="anti", jit_instructions=100_000_000)
        self.assertIn("remove it", gate_failure(left, LISTED))

    def test_a_shape_left_to_duckdb_pays_the_decision_alone(self):
        allowed = 102_000_000 + LEFT_INSTRUCTION_SLACK
        for outcome in ("declined", "delegated"):
            self.assertIsNone(gate_failure(result(outcome=outcome, speedup=0.5, jit_instructions=allowed), {}))
            self.assertIn(
                "left to DuckDB's operators",
                gate_failure(result(outcome=outcome, speedup=1.5, jit_instructions=allowed + 1), {}),
            )

    def test_a_wrong_result_fails_whatever_its_speed(self):
        self.assertIn("differs", gate_failure(result(outcome="WRONG_RESULT", speedup=3.0), LISTED))


class ConfirmationTest(unittest.TestCase):
    def test_a_passing_shape_is_measured_once(self):
        self.assertFalse(needs_confirmation(result()))

    def test_a_failing_shape_is_measured_again(self):
        self.assertTrue(needs_confirmation(result(speedup=0.5)))

    def test_a_listed_shape_is_measured_again(self):
        family, shape = next(iter(GENERATED_BELOW_FLOOR))
        self.assertTrue(needs_confirmation(result(speedup=0.5, family=family, shape=shape)))


class ListTest(unittest.TestCase):
    def test_every_listed_shape_is_a_shape_of_the_matrix(self):
        known = {(family, shape) for family, shape, _ in shapes(None)}
        self.assertEqual(set(), set(GENERATED_BELOW_FLOOR) - known)


if __name__ == "__main__":
    unittest.main()
