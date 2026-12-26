#!/usr/bin/env python3
"""Searches random query shapes for ones the JIT runs slower than DuckDB's operators.

    python3 benchmark/jit/jit_search.py
    python3 benchmark/jit/jit_search.py --seed 7 --seconds 300 --threads 4 --report losses.json

The coverage matrix (jit_coverage.py) holds the shapes someone thought of. This tool combines filters, group keys,
aggregates and a join at random, over the same values in a compressed and an uncompressed table. A shape that loses is
measured again in fresh processes, then loses its parts one at a time while it still loses: the report lists the
smallest query of each loss, once per combination of parts, the worst first.

The search runs each shape with the measured native legs off, so that a fallback to DuckDB's operators does not hide
slow generated code; the report adds what production (auto) makes of the query. A run is reproducible by its seed up to
where its time ends. It is a search and no gate: a loss it finds belongs in the coverage matrix with its fix.
"""

from __future__ import annotations

import argparse
import json
import random
import re
import statistics
import sys
import time
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Iterator

from duckdb_shell import DuckDBShell, create_database, duckdb_shell_quote, repo_root
from jit_measure import WAYS

ROWS = 2_000_000
JOIN_KEYS = 20_000
TABLES = ("compressed", "plain")
SEARCHED_WAY = "no legs"
CONFIRM_REPEATS = 7

# group keys over the fact table and, with a join, over the dimension
KEYS = ("g", "k", "run", "lo", "mid", "day", "ng", "g, lo", "year(day)")
DIMENSION_KEYS = ("cat", "name")
DIMENSION_COLUMNS = DIMENSION_KEYS + ("w",)
AGGREGATES = (
    "count(*)",
    "sum(v)",
    "sum(d)",
    "sum(f)",
    "sum(nv)",
    "sum(h)",
    "count(nv)",
    "avg(v)",
    "min(v)",
    "max(d)",
    "min(mid)",
    "sum(v * 3 + g)",
    "sum(d * (1 - f / 1000))",
    "count(DISTINCT g)",
)
NUMERIC_COLUMNS = ("v", "d", "f", "nv", "h", "sm")
COMPARISONS = ("<", ">=", "=", "<>")


def table_sql(name: str, compression: str) -> str:
    return f"""SET force_compression='{compression}';
CREATE TABLE {name} AS SELECT
  (hash(i) % 100)::INTEGER AS g,
  (hash(i * 3) % 200000)::BIGINT * 1000003 AS k,
  (i // 64)::INTEGER AS run,
  CASE WHEN hash(i * 5) % 8 = 0 THEN NULL ELSE (hash(i * 7) % 50)::INTEGER END AS ng,
  DATE '1995-01-01' + (hash(i * 11) % 2500)::INTEGER AS day,
  (hash(i * 13) % 1000)::INTEGER AS v,
  (hash(i * 17) % 1000)::DECIMAL(15, 2) AS d,
  (hash(i * 19) % 1000)::DOUBLE AS f,
  CASE WHEN hash(i * 23) % 4 = 0 THEN NULL ELSE (hash(i * 29) % 1000)::INTEGER END AS nv,
  (hash(i * 31) % 1000)::HUGEINT AS h,
  (hash(i * 37) % 1000)::SMALLINT AS sm,
  ['AIR', 'MAIL', 'SHIP', 'TRUCK', 'RAIL', 'FOB', 'REG AIR'][1 + (hash(i * 41) % 7)::BIGINT] AS lo,
  'Brand#' || (hash(i * 43) % 5000) AS mid,
  'item number ' || (hash(i * 47) % 100000) || ' of the list' AS long,
  md5(i::VARCHAR) AS hi,
  CASE WHEN hash(i * 53) % 4 = 0 THEN NULL ELSE 'Brand#' || (hash(i * 59) % 5000) END AS ns,
  (hash(i * 61) % {2 * JOIN_KEYS})::BIGINT AS j
FROM range({ROWS}) t(i);"""


def database_sql() -> str:
    return "\n".join(
        [
            table_sql("compressed", "auto"),
            table_sql("plain", "uncompressed"),
            "SET force_compression='auto';",
            f"CREATE TABLE dim AS SELECT k AS j, (k % 13)::INTEGER AS cat, 'name ' || (k % 997) AS name, "
            f"(hash(k) % 1000)::INTEGER AS w FROM range({JOIN_KEYS}) t(k);",
            "CHECKPOINT;",
        ]
    )


@dataclass(frozen=True)
class Shape:
    """A query by its parts. The conjuncts are ANDed, and each is an OR of its alternatives"""

    table: str
    conjuncts: tuple[tuple[str, ...], ...]
    key: str | None
    aggregates: tuple[str, ...]
    join: bool

    def sql(self) -> str:
        source = f"{self.table} JOIN dim USING (j)" if self.join else self.table
        columns = ", ".join(([self.key] if self.key else []) + list(self.aggregates))
        filters = " AND ".join(f"({' OR '.join(alternatives)})" for alternatives in self.conjuncts)
        return (
            f"SELECT {columns} FROM {source}"
            + (f" WHERE {filters}" if filters else "")
            + (" GROUP BY ALL" if self.key else "")
        )

    def smaller(self) -> Iterator[Shape]:
        """The shapes with one part less"""
        without_join = replace(self, join=False)
        if self.join and not re.search(rf"\b({'|'.join(DIMENSION_COLUMNS)})\b", without_join.sql()):
            yield without_join
        for idx, alternatives in enumerate(self.conjuncts):
            rest = self.conjuncts[:idx], self.conjuncts[idx + 1 :]
            yield replace(self, conjuncts=rest[0] + rest[1])
            if len(alternatives) > 1:
                for part in range(len(alternatives)):
                    fewer = alternatives[:part] + alternatives[part + 1 :]
                    yield replace(self, conjuncts=rest[0] + (fewer,) + rest[1])
        if len(self.aggregates) > 1:
            for idx in range(len(self.aggregates)):
                yield replace(self, aggregates=self.aggregates[:idx] + self.aggregates[idx + 1 :])
        if self.key:
            yield replace(self, key=None)

    def pattern(self) -> str:
        """The query without its constants, by which losses count as one"""
        return re.sub(r"\b\d+\b", "N", re.sub(r"'[^']*'", "S", self.sql()))


def numeric_test(rng: random.Random, column: str) -> str:
    if rng.random() < 0.15:
        return f"{column} BETWEEN {rng.randrange(500)} AND {rng.randrange(500, 1000)}"
    if rng.random() < 0.1:
        return f"{column} IN ({', '.join(str(rng.randrange(1000)) for _ in range(rng.randint(2, 5)))})"
    return f"{column} {rng.choice(COMPARISONS)} {rng.randrange(1000)}"


def string_test(rng: random.Random) -> str:
    column = rng.choice(("lo", "mid", "long", "hi", "ns"))
    value = {
        "lo": lambda: rng.choice(("AIR", "MAIL", "SHIP", "REG AIR")),
        "long": lambda: f"item number {rng.randrange(100000)} of the list",
        "hi": lambda: f"{rng.getrandbits(128):032x}",
    }.get(column, lambda: f"Brand#{rng.randrange(5000)}")
    kind = rng.randrange(6)
    if kind == 0:
        return f"{column} {rng.choice(COMPARISONS)} '{value()}'"
    if kind == 1:
        bounds = sorted((value(), value()))
        return f"{column} BETWEEN '{bounds[0]}' AND '{bounds[1]}'"
    if kind == 2:
        items = ", ".join(f"'{value()}'" for _ in range(rng.randint(2, 6)))
        return f"{column} {rng.choice(('IN', 'NOT IN'))} ({items})"
    text = value()
    if kind == 3:
        return f"{column} LIKE '{text[: rng.randint(1, len(text))]}%'"
    begin = rng.randrange(len(text))
    fragment = text[begin : begin + rng.randint(1, 6)]
    if kind == 4:
        return f"{column} {rng.choice(('LIKE', 'NOT LIKE'))} '%{fragment}%'"
    return f"{column} LIKE '%{text[-rng.randint(1, 4):]}'"


def filter_test(rng: random.Random, join: bool) -> str:
    kind = rng.random()
    if join and kind < 0.15:
        return numeric_test(rng, "w")
    if kind < 0.5:
        return string_test(rng)
    if kind < 0.6:
        return f"{rng.choice(('nv', 'ns'))} IS {rng.choice(('', 'NOT '))}NULL"
    if kind < 0.7:
        return f"day {rng.choice(COMPARISONS)} DATE '{rng.randint(1995, 2001)}-0{rng.randint(1, 9)}-01'"
    if kind < 0.8:
        return f"v + sm {rng.choice(COMPARISONS)} {rng.randrange(2000)}"
    return numeric_test(rng, rng.choice(NUMERIC_COLUMNS))


def random_shape(rng: random.Random) -> Shape:
    join = rng.random() < 0.25
    conjuncts = tuple(
        tuple(filter_test(rng, join) for _ in range(rng.choice((1, 1, 1, 2, 3))))
        for _ in range(rng.choice((0, 1, 1, 1, 2, 3)))
    )
    aggregates = list(rng.sample(AGGREGATES, rng.randint(1, 3)))
    if rng.random() < 0.3:
        condition = filter_test(rng, join)
        aggregates[0] = rng.choice(
            (f"sum(CASE WHEN {condition} THEN v ELSE 0 END)", f"sum(d) FILTER (WHERE {condition})")
        )
    key = rng.choice((None, None) + KEYS + (DIMENSION_KEYS if join else ()))
    return Shape(rng.choice(TABLES), conjuncts, key, tuple(aggregates), join)


class Meter:
    """Runs a query under DuckDB's operators and under a way of the JIT, a process each"""

    def __init__(self, duckdb: Path, database: Path, threads: int, way: str):
        self.shells = []
        for settings in (WAYS["off"], WAYS[way]):
            shell = DuckDBShell(duckdb)
            self.shells.append(shell)
            shell.run(f".open --readonly {duckdb_shell_quote(database)}\nSET threads={threads}; {settings}")

    def __enter__(self) -> Meter:
        return self

    def __exit__(self, *exception) -> None:
        for shell in self.shells:
            shell.__exit__(*exception)

    def speedup(self, sql: str, repeats: int) -> float:
        """The JIT's speed as a multiple of the operators', by the median cycles of alternating samples"""
        statement = f"CREATE OR REPLACE TEMP TABLE search_result AS {sql};"
        cycles = ([], [])
        for shell in self.shells:
            # the first run compiles and warms the caches
            shell.run(statement)
        for _ in range(repeats):
            for shell, samples in zip(self.shells, cycles):
                samples.append(shell.measure(statement).cycles)
        return statistics.median(cycles[0]) / statistics.median(cycles[1])


def shrink(shape: Shape, loses) -> Shape:
    """The shape with every part removed that it loses without"""
    while True:
        for candidate in shape.smaller():
            if loses(candidate):
                shape = candidate
                break
        else:
            return shape


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--duckdb", type=Path, default=repo_root() / "build" / "reldebug" / "duckdb")
    parser.add_argument("--database", type=Path, default=Path.home() / ".cache" / "duckdb_jit_search.duckdb")
    parser.add_argument("--rebuild", action="store_true", help="recreate the database")
    parser.add_argument("--seed", type=int, default=1)
    parser.add_argument("--seconds", type=float, default=60, help="how long to search for new losses")
    parser.add_argument("--threads", type=int, default=1)
    parser.add_argument("--floor", type=float, default=0.9, help="the speedup below which a shape loses")
    parser.add_argument("--report", type=Path)
    args = parser.parse_args()

    if args.rebuild or not args.database.exists():
        create_database(args.duckdb, args.database, database_sql())
    rng = random.Random(args.seed)
    losses: dict[str, dict] = {}
    searched = unconfirmed = 0
    deadline = time.monotonic() + args.seconds

    def confirmed(sql: str, way: str) -> float:
        with Meter(args.duckdb, args.database, args.threads, way) as meter:
            return meter.speedup(sql, CONFIRM_REPEATS)

    with Meter(args.duckdb, args.database, args.threads, SEARCHED_WAY) as meter:
        while time.monotonic() < deadline:
            shape = random_shape(rng)
            searched += 1
            if meter.speedup(shape.sql(), 3) >= args.floor:
                continue
            if confirmed(shape.sql(), SEARCHED_WAY) >= args.floor:
                unconfirmed += 1
                continue
            smallest = shrink(shape, lambda candidate: meter.speedup(candidate.sql(), CONFIRM_REPEATS) < args.floor)
            sql = smallest.sql()
            speedup = confirmed(sql, SEARCHED_WAY)
            if speedup >= args.floor:
                smallest, sql = shape, shape.sql()
                speedup = confirmed(sql, SEARCHED_WAY)
            known = losses.get(smallest.pattern())
            if known and known["speedup"] <= speedup:
                continue
            losses[smallest.pattern()] = {
                "speedup": speedup,
                "production": confirmed(sql, "auto"),
                "sql": sql,
                "found_in": shape.sql(),
            }

    ranked = sorted(losses.values(), key=lambda loss: loss["speedup"])
    print(
        f"{searched} shapes, {len(ranked)} losses below {args.floor}x, {unconfirmed} not confirmed (seed {args.seed})"
    )
    for loss in ranked:
        print(f"{loss['speedup']:5.2f}x  production {loss['production']:5.2f}x  {loss['sql']}")
    if args.report:
        args.report.write_text(json.dumps({"seed": args.seed, "searched": searched, "losses": ranked}, indent=1))
    return 0


if __name__ == "__main__":
    sys.exit(main())
