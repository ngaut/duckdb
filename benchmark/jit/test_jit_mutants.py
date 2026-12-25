#!/usr/bin/env python3
"""Tests of the mutant runner's specification and of how it applies a mutant."""

import json
import unittest
from pathlib import Path

from jit_mutants import FORCED_JIT_CONFIG, Mutant, mutate, read_specification, test_command


def specification(**changes) -> str:
    data = {
        "tests": ["test/sql/jit/a.test"],
        "mutants": [{"name": "inverted", "file": "a.hpp", "old": "x += !y;", "new": "x += y;"}],
    }
    data.update(changes)
    return json.dumps(data)


class SpecificationTest(unittest.TestCase):
    def test_reads_tests_and_mutants(self):
        read = read_specification(specification())
        self.assertEqual(read.tests, ("test/sql/jit/a.test",))
        self.assertFalse(read.forced)
        self.assertEqual(read.mutants, (Mutant("inverted", "a.hpp", "x += !y;", "x += y;"),))

    def test_needs_tests_and_mutants(self):
        for empty in ("tests", "mutants"):
            with self.assertRaises(ValueError):
                read_specification(specification(**{empty: []}))

    def test_mutant_names_differ(self):
        mutant = {"name": "inverted", "file": "a.hpp", "old": "a", "new": "b"}
        with self.assertRaises(ValueError):
            read_specification(specification(mutants=[mutant, mutant]))

    def test_the_forced_configuration_is_asked_for(self):
        build = Path("/build")
        plain = test_command(build, read_specification(specification()))
        forced = test_command(build, read_specification(specification(forced=True)))
        self.assertEqual(plain, ["/build/test/unittest", "test/sql/jit/a.test"])
        self.assertEqual(forced, ["/build/test/unittest", "--test-config", FORCED_JIT_CONFIG, "test/sql/jit/a.test"])


class MutateTest(unittest.TestCase):
    MUTANT = Mutant("inverted", "a.hpp", "x += !y;", "x += y;")

    def test_replaces_the_one_occurrence(self):
        self.assertEqual(mutate("a;\nx += !y;\nb;", self.MUTANT), "a;\nx += y;\nb;")

    def test_refuses_text_the_source_does_not_hold_once(self):
        for source in ("a;", "x += !y;\nx += !y;"):
            with self.assertRaises(ValueError):
                mutate(source, self.MUTANT)

    def test_refuses_a_mutant_that_changes_nothing(self):
        with self.assertRaises(ValueError):
            mutate("x;", Mutant("same", "a.hpp", "x;", "x;"))


if __name__ == "__main__":
    unittest.main()
