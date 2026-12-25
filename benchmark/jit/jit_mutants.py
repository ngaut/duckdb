#!/usr/bin/env python3
"""Mutation check of JIT tests: do the tests fail when the code they cover is broken?

A specification names tests and mutants, each one replacement of text in a source file:

    {
      "tests": ["test/sql/jit/test_jit_outer_probe_passes.test"],
      "forced": false,
      "mutants": [
        {"name": "unmatched_inverted",
         "file": "extension/jit_sljit/include/sljit_hash_join_probe_runtime.hpp",
         "old": "unmatched_count += !found_match[input_idx];",
         "new": "unmatched_count += found_match[input_idx];"}
      ]
    }

    python3 benchmark/jit/jit_mutants.py mutants.json

The tests first run on the code as it is, and must pass. Each mutant is then applied, built and tested by itself: a
mutant the tests fail on is caught, one they pass on survived. Every build is the whole default target: the test
runner executes its own copy of the engine, which a build of the shell alone leaves as it was. The source files are
restored whatever happens, and the last build is of the restored sources. The exit code is 1 when a mutant survived
or did not build.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path

from duckdb_shell import duckdb_shell_environment, repo_root

FORCED_JIT_CONFIG = "test/configs/jit_cbo_correctness.json"


@dataclass(frozen=True)
class Mutant:
    name: str
    file: str
    old: str
    new: str


@dataclass(frozen=True)
class Specification:
    tests: tuple[str, ...]
    forced: bool
    mutants: tuple[Mutant, ...]


def read_specification(text: str) -> Specification:
    data = json.loads(text)
    mutants = tuple(Mutant(m["name"], m["file"], m["old"], m["new"]) for m in data["mutants"])
    if not data["tests"] or not mutants:
        raise ValueError("a specification names tests and mutants")
    if len({mutant.name for mutant in mutants}) != len(mutants):
        raise ValueError("two mutants share a name")
    return Specification(tuple(data["tests"]), bool(data.get("forced", False)), mutants)


def mutate(source: str, mutant: Mutant) -> str:
    """The source with the mutant applied: its old text, which the source holds once, replaced"""
    occurrences = source.count(mutant.old)
    if occurrences != 1:
        raise ValueError(f"mutant {mutant.name}: {mutant.file} holds its old text {occurrences} times, not once")
    if mutant.old == mutant.new:
        raise ValueError(f"mutant {mutant.name} changes nothing")
    return source.replace(mutant.old, mutant.new)


def test_command(build: Path, specification: Specification) -> list[str]:
    config = ["--test-config", FORCED_JIT_CONFIG] if specification.forced else []
    return [str(build / "test" / "unittest"), *config, *specification.tests]


def build_sources(root: Path, build: Path) -> bool:
    return subprocess.run(["cmake", "--build", str(build), "-j12"], cwd=root, capture_output=True).returncode == 0


def tests_pass(root: Path, build: Path, specification: Specification) -> bool:
    command = test_command(build, specification)
    return subprocess.run(command, cwd=root, capture_output=True, env=duckdb_shell_environment()).returncode == 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("specification", type=Path)
    parser.add_argument("--build", type=Path, default=repo_root() / "build" / "reldebug")
    args = parser.parse_args()
    root = repo_root()
    specification = read_specification(args.specification.read_text())
    sources = {mutant.file: (root / mutant.file).read_text() for mutant in specification.mutants}
    mutated = {mutant.name: mutate(sources[mutant.file], mutant) for mutant in specification.mutants}

    if not build_sources(root, args.build) or not tests_pass(root, args.build, specification):
        print("the tests do not pass on the code as it is")
        return 1
    escaped = []
    try:
        for mutant in specification.mutants:
            path = root / mutant.file
            try:
                path.write_text(mutated[mutant.name])
                if not build_sources(root, args.build):
                    verdict = "DID NOT BUILD"
                elif tests_pass(root, args.build, specification):
                    verdict = "SURVIVED"
                else:
                    verdict = "caught"
            finally:
                path.write_text(sources[mutant.file])
            if verdict != "caught":
                escaped.append(mutant.name)
            print(f"{mutant.name}: {verdict}", flush=True)
    finally:
        restored = build_sources(root, args.build)
    print("restored" if restored else "restored the sources, but their build failed")
    return 1 if escaped or not restored else 0


if __name__ == "__main__":
    sys.exit(main())
