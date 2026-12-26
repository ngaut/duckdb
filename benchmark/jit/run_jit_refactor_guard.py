#!/usr/bin/env python3
#
# The JIT guard: the checks a JIT change must pass. The guard stops at the first that fails.
#
#   unit  builds, then checks the architecture boundaries, the generated sources, the harness's own tests, the JIT
#         unit suite, the JIT's SQL tests with the JIT forced on and a differential fuzz campaign
#   full  also builds the assertion build, runs a longer campaign, the other SQL suites with the JIT forced on, DuckDB's
#         C++ tests and the JIT unit suite in the assertion build, and then the generated code gates and the performance
#         gates
#
# The checks that only verify results run side by side, the longest first, so that none starts late and outlasts the
# others; the builds come first and the gates last, alone, so that nothing else runs while they count cycles.
#
# A full guard that passes records the git tree of the files it verified. The pre-push hook pushes a commit only when
# that is the commit's tree.

from __future__ import annotations

import argparse
import os
import shutil
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path

from duckdb_shell import duckdb_shell_environment, repo_root
from workloads import PERFORMANCE_GATES

GENERATED_CODE_GATE_THREADS = (1, 4)

ROOT = repo_root()
BUILD = ROOT / "build" / "reldebug"
TEST_RUNNER = str(BUILD / "test" / "run")
# Assertions, ASan and UBSan only run in this build; checking it keeps the debug-only code compiling and catches
# undefined behavior the release build tolerates.
ASSERTION_BUILD = ROOT / "build" / "relassert"
ASSERTION_TEST_RUNNER = str(ASSERTION_BUILD / "test" / "run")
# Hand-written tests cover the shapes they were written for; the differential generator finds the others. A fixed seed
# makes a campaign's findings reproducible.
FUZZ_SEED = 20261018
FUZZ_QUERIES = {"unit": 120, "full": 300}
FUZZ_SESSIONS = {"unit": 8, "full": 40}
# The default test runner does not load jit_sljit, so the general SQL suites never run compiled. This config
# loads it and calibrates the CBO to compile whatever it can; these suites are where compiled kernels meet the plan
# shapes (joins, subqueries, aggregates, CTE exchanges, TPC-H) of the sink and drain protocols. The suites that take
# longest come first.
FORCED_JIT_CONFIG = "test/configs/jit_cbo_correctness.json"
# the C++ tests DuckDB runs by default: a hidden test is one it runs on demand
CORE_TESTS = "~[.]cpp:duckdb_tests:*"
FORCED_JIT_TESTS = "test/sql/jit/*"
FORCED_JIT_SUITES = (
    "test/sql/aggregate/*",
    "test/sql/tpch/*",
    FORCED_JIT_TESTS,
    "test/sql/cte/*",
    "test/sql/join/*",
    "test/sql/subquery/*",
)
# How many result checks run side by side: each also runs its queries on several threads
CONCURRENT_CHECKS = 4
# The processes the result checks that run side by side spread their tests and queries over; the runner keeps their
# databases apart. More of them finish no sooner: the host's cores are the limit, and its other work shares them.
RESULT_PROCESSES = 12


@dataclass(frozen=True)
class Check:
    name: str
    command: tuple[str, ...]
    # a check that reports its progress prints as it runs; the others print only when they fail
    reports_progress: bool = False
    # a check that only verifies results runs beside the checks next to it that do too
    concurrent: bool = False


def script(path: str, *arguments: str) -> tuple[str, ...]:
    return (sys.executable, str(ROOT / path), *arguments)


def suite_check(name: str, workers: int, runner: str, *arguments: str) -> Check:
    return Check(name, (runner, "--workers", str(workers), *arguments), concurrent=True)


def checks(level: str) -> list[Check]:
    builds = [Check("build", ("cmake", "--build", str(BUILD), "-j12"), reports_progress=True)]
    if level == "full":
        builds.append(
            Check("assertion build", ("cmake", "--build", str(ASSERTION_BUILD), "-j12"), reports_progress=True)
        )
    sources = [
        Check("architecture boundaries", script("benchmark/jit/verify_jit_boundaries.py")),
        Check("generated settings", script("scripts/generate_settings.py", "--check")),
        Check("generated metrics", script("scripts/generate_metrics.py", "--check")),
        Check(
            "harness tests",
            (sys.executable, "-m", "unittest", "discover", "-s", str(ROOT / "benchmark" / "jit"), "-p", "test_*.py"),
        ),
    ]

    def result_checks(workers: int) -> list[Check]:
        unit_suite = suite_check("JIT unit suite", workers, TEST_RUNNER, "[jit]")
        # the test runner matches the suite glob itself
        forced = {
            suite: suite_check(
                f"forced JIT suite {suite}", workers, TEST_RUNNER, "--test-config", FORCED_JIT_CONFIG, suite
            )
            for suite in FORCED_JIT_SUITES
        }
        fuzz = Check(
            "differential fuzz",
            script(
                "benchmark/jit/jit_differential_fuzz.py",
                "--seed",
                str(FUZZ_SEED),
                "--queries",
                str(FUZZ_QUERIES[level]),
                "--sessions",
                str(FUZZ_SESSIONS[level]),
                "--workers",
                str(workers),
            ),
            concurrent=True,
        )
        if level == "unit":
            return [forced[FORCED_JIT_TESTS], unit_suite, fuzz]
        assertion_suite = suite_check("assertion JIT unit suite", workers, ASSERTION_TEST_RUNNER, "[jit]")
        # the JIT shares the scan, its filters and the pipeline executor with DuckDB, whose C++ tests hold their contracts
        core_suite = suite_check("DuckDB C++ suite", workers, TEST_RUNNER, CORE_TESTS)
        return [assertion_suite, fuzz, core_suite, *forced.values(), unit_suite]

    # the checks that run side by side share the processes
    results = result_checks(RESULT_PROCESSES // min(CONCURRENT_CHECKS, len(result_checks(1))))
    if level == "unit":
        return builds + sources + results
    # the workload gates measure production, which leaves a slow generated path through its measured native legs: the
    # matrix of query shapes holds the generated code itself to its floor
    generated_code = [
        Check(
            f"generated code gate on {threads} threads",
            script("benchmark/jit/jit_coverage.py", "--gate", "--repeats", "2", "--threads", str(threads)),
        )
        for threads in GENERATED_CODE_GATE_THREADS
    ]
    gates = [
        Check(
            f"{suite} performance gate on {threads} threads",
            script("benchmark/jit/performance_gate.py", suite, "--threads", str(threads)),
            reports_progress=True,
        )
        for suite, threads in PERFORMANCE_GATES
    ]
    return builds + sources + results + generated_code + gates


def run(check: Check) -> None:
    print(f"[{check.name}] {' '.join(check.command)}", flush=True)
    start = time.monotonic()
    result = subprocess.run(
        check.command,
        cwd=ROOT,
        env=duckdb_shell_environment(),
        text=True,
        stdout=None if check.reports_progress else subprocess.PIPE,
        stderr=None if check.reports_progress else subprocess.STDOUT,
        check=False,
    )
    if result.returncode != 0:
        print(result.stdout or "", end="")
        raise SystemExit(f"error: {check.name} failed with exit code {result.returncode}")
    print(f"[{check.name}] passed in {time.monotonic() - start:.0f}s", flush=True)


def run_checks(all_checks: list[Check]) -> None:
    """Runs the checks in order; consecutive concurrent checks run side by side, and the guard stops after the first
    group with a failure"""
    position = 0
    while position < len(all_checks):
        group = [all_checks[position]]
        while (
            group[-1].concurrent
            and position + len(group) < len(all_checks)
            and all_checks[position + len(group)].concurrent
        ):
            group.append(all_checks[position + len(group)])
        position += len(group)
        if len(group) == 1:
            run(group[0])
            continue
        with ThreadPoolExecutor(max_workers=CONCURRENT_CHECKS) as pool:
            outcomes = [pool.submit(run, check) for check in group]
        for outcome in outcomes:
            outcome.result()


def git(*arguments: str, index: Path | None = None) -> str:
    environment = {**os.environ, "GIT_INDEX_FILE": str(index)} if index else None
    return subprocess.run(
        ["git", *arguments], cwd=ROOT, env=environment, text=True, capture_output=True, check=True
    ).stdout.strip()


def worktree_tree() -> str:
    """The git tree of the files on disk: the tree of a commit of everything git does not ignore."""
    with tempfile.TemporaryDirectory() as directory:
        index = Path(directory) / "index"
        shutil.copyfile(ROOT / git("rev-parse", "--git-path", "index"), index)
        git("add", "--all", index=index)
        return git("write-tree", index=index)


def verified_tree_path() -> Path:
    return ROOT / git("rev-parse", "--git-path", "jit_guard_verified_tree")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Runs the checks a JIT change must pass")
    parser.add_argument("level", choices=tuple(FUZZ_QUERIES))
    level = parser.parse_args(argv).level
    tree = worktree_tree()
    run_checks(checks(level))
    if level == "full":
        if worktree_tree() != tree:
            raise SystemExit("error: the worktree changed while the guard ran")
        verified_tree_path().write_text(tree + "\n", encoding="utf-8")
    print(f"JIT {level} guard passed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
