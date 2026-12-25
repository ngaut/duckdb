#!/usr/bin/env python3
"""What one query costs under each way the JIT can run it.

    python3 benchmark/jit/jit_measure.py "SELECT key_int, sum(v) FROM clustered GROUP BY ALL"
    python3 benchmark/jit/jit_measure.py --database my.duckdb --threads 4 --base /path/to/other/duckdb "SELECT ..."

The query runs on the database of the coverage matrix (jit_coverage.py) unless another is named, read-only, and is
measured as the statement that materializes its result:

    off         DuckDB's operators alone
    auto        production: the cost model selects regions, and a region measured slower than the operators is left
    no legs     the cost model selects regions, and their generated code runs every row
    generated   every region a backend lowers runs, on its generated code alone

Each line gives the median cycles and instructions of the samples, and the cycles as a speedup over off. A query that
is slower under "no legs" than under "auto" has generated code production falls back from; with --base the same
lines follow for a second build.
"""

from __future__ import annotations

import argparse
import statistics
import sys
from pathlib import Path

from duckdb_shell import DuckDBShell, duckdb_shell_quote, repo_root

#: name -> the settings that select the way
WAYS = {
    "off": "SET jit_policy='off';",
    "auto": "SET jit_policy='auto';",
    "no legs": "SET jit_policy='auto'; SET jit_measure_native_legs=false;",
    "generated": "SET jit_policy='generated';",
}


def measure(duckdb: Path, database: Path, sql: str, settings: str, threads: int, repeats: int) -> tuple[float, float]:
    """(cycles, instructions) of the statement that materializes the query's result: the medians of the samples"""
    with DuckDBShell(duckdb) as shell:
        shell.run(f".open --readonly {duckdb_shell_quote(database)}\nSET threads={threads}; {settings}")
        statement = f"CREATE OR REPLACE TEMP TABLE jit_measure_result AS {sql.rstrip().rstrip(';')};"
        # the first run compiles and warms the caches
        shell.run(statement)
        usages = [shell.measure(statement) for _ in range(repeats)]
    return statistics.median(u.cycles for u in usages), statistics.median(u.instructions for u in usages)


def report_line(way: str, cost: tuple[float, float], off: tuple[float, float]) -> str:
    cycles, instructions = cost
    return (
        f"{way:10s} cycles {cycles / 1e6:9.2f}M ({off[0] / cycles:4.2f}x)  "
        f"instructions {instructions / 1e6:9.2f}M ({instructions / off[1]:4.2f} of off)"
    )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("sql")
    parser.add_argument("--duckdb", type=Path, default=repo_root() / "build" / "reldebug" / "duckdb")
    parser.add_argument("--base", type=Path, help="a second build to measure")
    parser.add_argument("--database", type=Path, default=Path.home() / ".cache" / "duckdb_jit_coverage.duckdb")
    parser.add_argument("--threads", type=int, default=1)
    parser.add_argument("--repeats", type=int, default=7)
    args = parser.parse_args()
    for duckdb in filter(None, (args.base, args.duckdb)):
        if args.base:
            print(duckdb)
        off = None
        for way, settings in WAYS.items():
            cost = measure(duckdb, args.database, args.sql, settings, args.threads, args.repeats)
            off = off or cost
            print(report_line(way, cost, off), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
