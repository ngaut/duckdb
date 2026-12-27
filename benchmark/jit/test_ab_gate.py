#!/usr/bin/env python3

from __future__ import annotations

import collections
import contextlib
import io
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))

import ab_gate
from ab_gate import Comparison, screen_reasons, thresholds


def summary(off_cycles=100, auto_cycles=50, off_instructions=1000, auto_instructions=500, compiled=1, speedup=None):
    return {
        "off_cycles": off_cycles,
        "auto_cycles": auto_cycles,
        "off_instructions": off_instructions,
        "auto_instructions": auto_instructions,
        "compiled_regions": compiled,
        "speedup": speedup if speedup is not None else off_cycles / auto_cycles,
    }


ARGS = mock.Mock(instruction_tolerance=0.02, cycle_tolerance=0.15)


class ScreenTest(unittest.TestCase):
    def test_counts_within_the_tolerances_are_the_same(self) -> None:
        self.assertEqual(screen_reasons(summary(), summary(auto_instructions=505, auto_cycles=55), ARGS), [])

    def test_instructions_cycles_and_compiled_regions_each_make_a_difference(self) -> None:
        self.assertEqual(len(screen_reasons(summary(), summary(auto_instructions=520), ARGS)), 1)
        self.assertEqual(len(screen_reasons(summary(), summary(off_instructions=900), ARGS)), 1)
        self.assertEqual(len(screen_reasons(summary(), summary(auto_cycles=60), ARGS)), 1)
        self.assertEqual(len(screen_reasons(summary(), summary(compiled=0), ARGS)), 1)


class ScreenRunTest(unittest.TestCase):
    def test_a_flagged_workload_is_kept_only_when_a_second_screen_flags_it_too(self) -> None:
        workloads = tuple(
            {"name": name, "floor": {1: 1.0}, "ceiling": {1: 900}} for name in ("steady", "noisy", "moved")
        )
        screens = collections.Counter()

        def measure(build: Path, fixture: Path, comparison: Comparison, repeats: int) -> dict:
            screens[build.name, comparison.name] += 1
            differs = build.name == "new" and (
                comparison.name == "moved" or (comparison.name == "noisy" and screens["new", "noisy"] == 1)
            )
            return {**summary(auto_instructions=600 if differs else 500), "failures": []}

        output = io.StringIO()
        with (
            mock.patch.object(ab_gate, "measure", measure),
            mock.patch.object(ab_gate, "fixture_database", lambda *arguments: Path("fixture")),
            mock.patch.dict(ab_gate.SUITES, {"generic": workloads}),
            contextlib.redirect_stdout(output),
        ):
            ab_gate.main(["--base", "base", "--new", "new", "--gates", "generic:1", "--rounds", "0"])
        printed = output.getvalue()
        self.assertIn("screen generic steady t1: same\n", printed)
        self.assertIn("screen generic noisy t1: same (only once: auto_instructions +20.0%)\n", printed)
        self.assertIn("screen generic moved t1: auto_instructions +20.0%\n", printed)
        self.assertIn("1 workloads differ:\ngeneric moved t1\n", printed)
        self.assertEqual(screens["new", "steady"], 1)


def comparison(floor, ceiling, base, new) -> Comparison:
    result = Comparison("encodings", 1, {"name": "w", "floor": {1: floor}, "ceiling": {1: ceiling}})
    result.base, result.new = base, new
    return result


class ThresholdsTest(unittest.TestCase):
    def test_equal_builds_only_tighten_a_threshold(self) -> None:
        rounds = [summary(speedup=s, auto_instructions=480) for s in (2.0, 2.1, 2.2)]
        self.assertEqual(thresholds(comparison(1.5, 600, rounds, rounds)), (1.80, 600))
        lower = [summary(speedup=s) for s in (1.2, 1.3, 1.25)]
        self.assertEqual(thresholds(comparison(1.5, 600, lower, lower))[0], 1.5)

    def test_a_ceiling_falls_to_five_percent_above_the_highest_count_in_tenths_of_millions(self) -> None:
        base = [summary(auto_instructions=80_000_000), summary(auto_instructions=60_000_000)]
        rounds = [summary(auto_instructions=40_000_000), summary(auto_instructions=39_000_000)]
        self.assertEqual(thresholds(comparison(1.0, 90_000_000, base, rounds))[1], 42_000_000)

    def test_a_ceiling_falls_only_where_the_new_build_runs_fewer_instructions_in_every_round(self) -> None:
        # a workload whose count has two modes: rounds that all saw the lower one say nothing of the higher
        low_mode = [summary(auto_instructions=count) for count in (40_000_000, 40_010_000, 40_020_000)]
        same = [summary(auto_instructions=count) for count in (39_990_000, 39_980_000, 39_970_000)]
        self.assertEqual(thresholds(comparison(1.0, 44_000_000, low_mode, same))[1], 44_000_000)
        both_modes = [summary(auto_instructions=count) for count in (44_000_000, 40_000_000, 44_000_000)]
        self.assertEqual(thresholds(comparison(1.0, 47_000_000, both_modes, same))[1], 47_000_000)

    def test_a_floor_falls_only_where_the_native_engine_got_faster_in_every_round(self) -> None:
        base = [summary(off_cycles=100, speedup=2.0) for _ in range(3)]
        faster = [summary(off_cycles=90, speedup=1.8) for _ in range(3)]
        self.assertEqual(thresholds(comparison(1.9, 600, base, faster))[0], 1.62)
        once_slower = faster[:2] + [summary(off_cycles=101, speedup=1.8)]
        self.assertEqual(thresholds(comparison(1.9, 600, base, once_slower))[0], 1.9)

    def test_a_faster_native_engine_keeps_a_floor_the_speedup_still_clears(self) -> None:
        base = [summary(off_cycles=100, speedup=1.34) for _ in range(3)]
        faster = [summary(off_cycles=94, speedup=1.34) for _ in range(3)]
        self.assertEqual(thresholds(comparison(1.21, 600, base, faster))[0], 1.21)

    def test_a_floor_does_not_fall_below_native_speed(self) -> None:
        base = [summary(off_cycles=100, speedup=1.6) for _ in range(3)]
        faster = [summary(off_cycles=60, speedup=1.04) for _ in range(3)]
        self.assertEqual(thresholds(comparison(1.4, 600, base, faster))[0], 1.0)
        self.assertEqual(thresholds(comparison(0.95, 600, base, faster))[0], 0.95)
        losing = [summary(off_cycles=60, speedup=0.8) for _ in range(3)]
        self.assertEqual(thresholds(comparison(0.9, 600, base, losing))[0], 0.9)

    def test_a_ceiling_rises_only_where_the_jit_cycles_rose_no_more_than_the_native_ones(self) -> None:
        base = [summary(auto_cycles=50, auto_instructions=40_000_000) for _ in range(3)]
        cheaper = [summary(auto_cycles=45, auto_instructions=44_000_000) for _ in range(3)]
        self.assertEqual(thresholds(comparison(1.0, 42_000_000, base, cheaper))[1], 46_200_000)
        slower = [summary(auto_cycles=55, auto_instructions=44_000_000) for _ in range(3)]
        self.assertEqual(thresholds(comparison(1.0, 42_000_000, base, slower))[1], 42_000_000)
        both_slower = [summary(off_cycles=112, auto_cycles=57, auto_instructions=44_000_000) for _ in range(3)]
        self.assertEqual(thresholds(comparison(1.0, 42_000_000, base, both_slower))[1], 46_200_000)
        within = [summary(auto_cycles=45, auto_instructions=41_000_000) for _ in range(3)]
        self.assertEqual(thresholds(comparison(1.0, 42_000_000, base, within))[1], 42_000_000)


class ApplyTest(unittest.TestCase):
    def test_a_ceiling_a_round_stays_under_does_not_rise(self) -> None:
        base = [summary(auto_instructions=500) for _ in range(3)]
        once_above = [summary(auto_instructions=count) for count in (90_000_000, 500, 500)]
        self.assertEqual(thresholds(comparison(1.0, 600, base, once_above))[1], 600)

    def test_applied_thresholds_come_from_fixtures_the_gated_build_writes(self) -> None:
        self.assertTrue(ab_gate.parse_args(["--base", "duckdb", "--apply"]).fixtures_per_build)
        self.assertFalse(ab_gate.parse_args(["--base", "duckdb"]).fixtures_per_build)

    def test_the_thresholds_of_each_suite_format_are_rewritten(self) -> None:
        text = (
            "GENERIC = (\n    {\n        \"name\": \"g\",\n        \"sql\": \"x\",\n"
            "        \"floor\": {1: 1.00, 4: 1.00},\n        \"ceiling\": {1: 900_000, 4: 900_000},\n    },\n)\n"
            "ENCODINGS = {\n    \"e\": ({1: 1.00, 4: 1.00}, {1: 900_000, 4: 900_000}),\n}\n"
            "TPCH = {\n    \"q01\": ({1: 1.00, 4: 1.00}, {1: 900_000, 4: 900_000}),\n}\n"
        )
        rounds = [summary(speedup=2.0, auto_instructions=400_000)]
        comparisons = []
        for suite, name in (("generic", "g"), ("encodings", "e"), ("tpch", "q01")):
            item = Comparison(suite, 1, {"name": name, "floor": {1: 1.0, 4: 1.0}, "ceiling": {1: 900_000, 4: 900_000}})
            item.base, item.new = [summary(auto_instructions=800_000)], rounds
            comparisons.append(item)
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "workloads.py"
            path.write_text(text, encoding="utf-8")
            with mock.patch.object(ab_gate, "WORKLOADS_FILE", path):
                ab_gate.apply_thresholds(comparisons)
            result = path.read_text(encoding="utf-8")
        self.assertIn('"floor": {1: 1.80, 4: 1.00},\n        "ceiling": {1: 500_000, 4: 900_000},', result)
        self.assertIn('"e": ({1: 1.80, 4: 1.00}, {1: 500_000, 4: 900_000}),', result)
        self.assertIn('"q01": ({1: 1.80, 4: 1.00}, {1: 500_000, 4: 900_000}),', result)


if __name__ == "__main__":
    unittest.main()
