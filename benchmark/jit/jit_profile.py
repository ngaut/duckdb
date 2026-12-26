#!/usr/bin/env python3
"""Where one query spends its time: the functions its samples end in.

    python3 benchmark/jit/jit_profile.py "SELECT key_int, sum(v) FROM clustered GROUP BY ALL"
    python3 benchmark/jit/jit_profile.py --policy off --top 20 "SELECT ..."

The query runs in a loop on one thread, on the database of the coverage matrix (jit_coverage.py) unless another is
named, while sample(1) samples the process (macOS). The report lists the functions the samples of working threads
end in, with their share: frames of generated code, which has no symbol, count as GENERATED, and a thread that
waits for work does not count. Run it for --policy off and for --policy generated to see what the JIT pays for that
DuckDB's operators do not.
"""

from __future__ import annotations

import argparse
import bisect
import re
import subprocess
import sys
import tempfile
import threading
import time
from collections import Counter
from pathlib import Path

from duckdb_shell import duckdb_shell_environment, repo_root

#: frames of a thread that waits: for work, for a lock or for input
WAITING = re.compile(
    r"semaphore|workq|__psynch|__ulock|kevent|mach_msg|__read_nocancel|swtch|yield|fgets|"
    r"ExecuteForever|waitWithPartialSpinning"
)
#: the address the linker gives the first byte of an executable
IMAGE_BASE = 0x100000000


def leaf_counts(sample: str, symbols: list[tuple[int, str]]) -> Counter:
    """The samples each function ends: a frame sample(1) could not name is named by its offset in the executable"""
    lines = sample.split("\n")
    start = next(index for index, line in enumerate(lines) if "Sort by top of stack" in line)
    addresses = [address for address, _ in symbols]
    counts: Counter = Counter()
    for line in lines[start + 1 :]:
        if "Binary Images" in line:
            break
        match = re.match(r"\s+(.*?)\s+(\d+)$", line)
        if not match or WAITING.search(match[1]):
            continue
        name = match[1]
        offset = re.search(r"load address \S+ \+ 0x([0-9a-f]+)", name)
        if offset and symbols:
            name = symbols[max(bisect.bisect_right(addresses, IMAGE_BASE + int(offset[1], 16)) - 1, 0)][1]
        elif name.startswith("???"):
            name = "GENERATED"
        else:
            name = re.sub(r"\s+\(in .*?\).*", "", name)
        counts[name] += int(match[2])
    return counts


def text_symbols(duckdb: Path) -> list[tuple[int, str]]:
    listing = subprocess.run(["nm", str(duckdb)], capture_output=True, text=True).stdout
    return sorted(
        (int(line.split()[0], 16), line.split(None, 2)[2].strip())
        for line in listing.split("\n")
        if re.match(r"[0-9a-f]{16} [tT] ", line)
    )


def demangled(names: list[str]) -> list[str]:
    output = subprocess.run(["c++filt"], input="\n".join(names), capture_output=True, text=True).stdout
    return [name.replace("duckdb::", "") for name in output.split("\n")][: len(names)]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("sql")
    parser.add_argument("--duckdb", type=Path, default=repo_root() / "build" / "reldebug" / "duckdb")
    parser.add_argument("--database", type=Path, default=Path.home() / ".cache" / "duckdb_jit_coverage.duckdb")
    parser.add_argument("--policy", choices=["off", "auto", "generated"], default="generated")
    parser.add_argument("--settings", default="", help="statements to run before the query")
    parser.add_argument("--seconds", type=int, default=3)
    parser.add_argument("--top", type=int, default=14)
    args = parser.parse_args()

    statement = args.sql.rstrip().rstrip(";") + ";\n"
    script = (
        f'.open --readonly "{args.database}"\nSET threads=1; SET jit_policy=\'{args.policy}\'; {args.settings}\n'
        ".mode trash\n" + statement * 100_000
    )
    directory = tempfile.TemporaryDirectory()
    # sample(1) names no frame before it has read the debug information of every object file the executable lists,
    # which takes minutes: a copy without the list keeps the functions' names
    executable = Path(directory.name) / "duckdb"
    subprocess.run(["strip", "-S", "-o", str(executable), str(args.duckdb)], capture_output=True, check=True)
    subprocess.run(["codesign", "--force", "--sign", "-", str(executable)], capture_output=True, check=True)
    process = subprocess.Popen(
        [str(executable)],
        stdin=subprocess.PIPE,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        text=True,
        env=duckdb_shell_environment(),
    )

    def feed() -> None:
        try:
            process.stdin.write(script)
            process.stdin.flush()
        except OSError:
            pass

    threading.Thread(target=feed, daemon=True).start()
    try:
        # the first runs compile and warm the caches
        time.sleep(2)
        sample_file = Path(directory.name) / "sample.txt"
        subprocess.run(
            ["sample", str(process.pid), str(args.seconds), "1", "-mayDie", "-file", str(sample_file)],
            capture_output=True,
            timeout=args.seconds + 60,
        )
        sample = sample_file.read_text()
    finally:
        process.kill()
        process.wait()
        directory.cleanup()
    counts = leaf_counts(sample, text_symbols(args.duckdb))
    total = sum(counts.values())
    if not total:
        print("no sample of a working thread: did the query fail?")
        return 1
    ranked = counts.most_common(args.top)
    for (_, count), name in zip(ranked, demangled([name for name, _ in ranked])):
        print(f"{100 * count / total:5.1f}% {name[:150]}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
