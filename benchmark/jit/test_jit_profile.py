#!/usr/bin/env python3
"""Tests of how the profiler reads a sample and of the measurement tool's report."""

import unittest

from jit_measure import WAYS, report_line
from jit_profile import IMAGE_BASE, leaf_counts

SAMPLE = """Call graph:
    900 Thread_1
Sort by top of stack, same collapsed (when >= 5):
        semaphore_timedwait_trap  (in libsystem_kernel.dylib)        4000
        duckdb::TaskScheduler::ExecuteForever(std::atomic<bool>*)  (in duckdb)        300
        duckdb::Probe(duckdb::Vector&)  (in duckdb)        600
        ???  (in <unknown binary>)  [0x10a94f588]        250
        ???  (in duckdb)  load address 0x102e0c000 + 0x2040  [0x102e0e040]        150

Binary Images:
       0x102e0c000 -        0x108e0bfff +duckdb (0)        9999
"""


class LeafCountsTest(unittest.TestCase):
    SYMBOLS = [(IMAGE_BASE + 0x1000, "_first"), (IMAGE_BASE + 0x2000, "_second"), (IMAGE_BASE + 0x3000, "_third")]

    def test_counts_working_frames_only(self):
        counts = leaf_counts(SAMPLE, self.SYMBOLS)
        self.assertEqual(sum(counts.values()), 1000)
        self.assertNotIn("semaphore_timedwait_trap", counts)

    def test_names_a_frame_without_a_symbol_by_its_offset(self):
        self.assertEqual(leaf_counts(SAMPLE, self.SYMBOLS)["_second"], 150)

    def test_generated_code_has_no_binary(self):
        self.assertEqual(leaf_counts(SAMPLE, self.SYMBOLS)["GENERATED"], 250)

    def test_a_named_frame_loses_its_binary(self):
        self.assertEqual(leaf_counts(SAMPLE, self.SYMBOLS)["duckdb::Probe(duckdb::Vector&)"], 600)


class MeasureReportTest(unittest.TestCase):
    def test_the_first_way_is_the_baseline(self):
        self.assertEqual(next(iter(WAYS)), "off")

    def test_a_line_gives_the_speedup_and_the_share_of_instructions(self):
        line = report_line("generated", (50e6, 300e6), (100e6, 200e6))
        self.assertIn("(2.00x)", line)
        self.assertIn("(1.50 of off)", line)


if __name__ == "__main__":
    unittest.main()
