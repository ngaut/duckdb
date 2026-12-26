#!/usr/bin/env python3
"""Tests of the loss search's shapes and of how it shrinks one."""

import random
import unittest

from jit_search import Shape, random_shape, shrink

LARGE = Shape(
    table="plain",
    conjuncts=(("v < 5", "mid LIKE 'Brand#1%'"), ("d >= 7",)),
    key="g",
    aggregates=("sum(v)", "count(*)"),
    join=True,
)


class ShapeTest(unittest.TestCase):
    def test_renders_every_part(self):
        self.assertEqual(
            LARGE.sql(),
            "SELECT g, sum(v), count(*) FROM plain JOIN dim USING (j) "
            "WHERE (v < 5 OR mid LIKE 'Brand#1%') AND (d >= 7) GROUP BY ALL",
        )

    def test_pattern_leaves_the_constants_out(self):
        other = Shape("plain", (("v < 9", "mid LIKE 'x%'"), ("d >= 1",)), "g", ("sum(v)", "count(*)"), True)
        self.assertEqual(LARGE.pattern(), other.pattern())

    def test_seed_reproduces_the_shapes(self):
        first, second = random.Random(3), random.Random(3)
        self.assertEqual([random_shape(first) for _ in range(50)], [random_shape(second) for _ in range(50)])

    def test_keeps_a_join_whose_columns_the_query_reads(self):
        for shape in (
            Shape("plain", (), "cat", ("count(*)",), True),
            Shape("plain", (("w < 5",),), None, ("count(*)",), True),
            Shape("plain", (), None, ("sum(d) FILTER (WHERE w < 5)",), True),
        ):
            self.assertFalse([smaller for smaller in shape.smaller() if not smaller.join and "w <" in smaller.sql()])
            self.assertFalse([smaller for smaller in shape.smaller() if not smaller.join and smaller.key == "cat"])


class ShrinkTest(unittest.TestCase):
    def test_leaves_only_the_parts_the_loss_needs(self):
        smallest = shrink(LARGE, lambda shape: "LIKE" in shape.sql())
        self.assertEqual(smallest.sql(), "SELECT count(*) FROM plain WHERE (mid LIKE 'Brand#1%')")

    def test_keeps_a_shape_every_part_of_which_counts(self):
        self.assertEqual(shrink(LARGE, lambda shape: False), LARGE)


if __name__ == "__main__":
    unittest.main()
