#!/usr/bin/env python3
"""Coverage of the execution-region JIT over a matrix of query shapes.

Every shape varies one axis of what the JIT specializes on -- group key type, key count, key order (clustered runs or
random), aggregate, filter, join -- against a fixed base. For each shape the report gives where the JIT left it and
why, and its speed against DuckDB's operators:

    generated     the generated pipeline ran (most rows did not go to DuckDB's operators)
    delegated     the pipeline ran, but handed most rows to DuckDB's operators: the reason is the runtime miss or
                  delegation that took the most rows
    declined      the cost model kept DuckDB's operators before any generated code: the reason is its selection reason

    python3 benchmark/jit/jit_coverage.py
    python3 benchmark/jit/jit_coverage.py --family types --threads 4 --report coverage.json

The shapes run with the JIT's measured native legs off: a pipeline the JIT compiles runs its generated code for every
row, where production would fall back to DuckDB's operators once it measured them faster. That fallback keeps a slow
generated path out of the workload gates' sight, so --gate holds the generated code itself to a floor:

    python3 benchmark/jit/jit_coverage.py --gate
"""

from __future__ import annotations

import argparse
import json
import re
import statistics
import sys
from collections import Counter
from pathlib import Path

from duckdb_shell import DuckDBShell, create_database, duckdb_shell_quote, repo_root

ROWS = 4_000_000
RUN_LENGTH = 64

# A shape's generated code runs at this share of the speed of DuckDB's operators, or faster
GENERATED_FLOOR = 0.95
# A shape listed below the floor leaves the list at this share: one that runs about as fast as the operators measures on
# either side of them from run to run
LISTED_CEILING = 1.05
# A shape the JIT leaves to DuckDB's operators executes at most this many of their instructions, and the fixed cost of
# deciding so
LEFT_INSTRUCTION_SHARE = 1.02
LEFT_INSTRUCTION_SLACK = 500_000
# A shape under a threshold is measured again with this many samples before it fails
CONFIRM_REPEATS = 7
# The shapes whose generated code runs below the floor, and what holds each there. Production leaves them through its
# measured native legs. A shape leaves the list with the change that lifts it over the floor, or that makes the cost
# model decline it: the gate fails on a listed shape that no longer loses
GENERATED_BELOW_FLOOR: dict[tuple[str, str], str] = {
    ("joins", "left_join_ungrouped"): "the matched and the unmatched rows reach the aggregate as two selected batches",
}

# group keys: name -> expression over the key ordinal k (clustered or random)
KEYS = {
    "int": "k::INTEGER",
    "bigint_sparse": "k * 1000003",
    "ubigint_sparse": "k::UBIGINT * 1000003",
    "smallint_dense": "(k % 100)::SMALLINT",
    "varchar": "'key_' || k",
    "date": "DATE '2000-01-01' + (k % 20000)::INTEGER",
    "timestamp": "TIMESTAMP '2000-01-01' + to_seconds(k)",
    "double": "k::DOUBLE / 7",
    "decimal": "(k / 100)::DECIMAL(18, 2)",
    "hugeint": "k::HUGEINT * 100000000000000000000",
    "interval": "to_days((k % 5000)::INTEGER)",
    "bool": "k % 2 = 0",
    "nullable_int": "CASE WHEN k % 10 = 0 THEN NULL ELSE k::INTEGER END",
}

AGGREGATES = {
    "count_star": "count(*)",
    "sum_int": "sum(v)",
    "sum_decimal": "sum(d)",
    "sum_double": "sum(f)",
    "count_nullable": "count(nv)",
    "sum_nullable": "sum(nv)",
    "count_scattered_nulls": "count(rv)",
    "sum_scattered_nulls": "sum(rv)",
    "min_int": "min(v)",
    "max_decimal": "max(d)",
    "avg_int": "avg(v)",
    "sum_filter": "sum(v) FILTER (WHERE v < 50)",
    "sum_case": "sum(CASE WHEN v < 50 THEN v ELSE 0 END)",
    "sum_expression": "sum(v * 3 + 1)",
    "count_distinct": "count(DISTINCT v)",
    "min_varchar": "min(s)",
}

FILTERS = {
    "int_compare": "v < 50",
    "int_selective": "v = 7",
    "decimal_compare": "d < 100",
    "double_compare": "f < 500",
    "varchar_equal": "s = 'key_77'",
    "varchar_like": "s LIKE '%7%'",
    "nullable_is_null": "nv IS NULL",
    "nullable_is_not_null": "nv IS NOT NULL",
    "int_keeps_most": "v > 10",
    "and_or": "(v < 50 AND d > 10) OR f = 3",
}

# filters whose rows pass in no order: a branch on one mispredicts, which the periodic columns above hide
SCATTERED_FILTERS = {
    "scattered_int": "ri < 500",
    "scattered_int_or": "ri < 500 OR v = 3",
    "scattered_hugeint": "rh < 500",
    "scattered_hugeint_and": "rh < 500 AND v > 10",
    "scattered_float_or": "rx < 500 OR v = 3",
    "scattered_double_or": "rx::DOUBLE < 500 OR f = 3",
    "scattered_double_expression": "f + rx::DOUBLE < 1000",
    "scattered_varchar_or": "s LIKE '%7%' OR v = 3",
    "scattered_or_keeps_most": "ri < 500 OR v <> 7",
    "scattered_nulls": "rv < 50",
    "scattered_nulls_or_keeps_most": "rv < 50 OR ri <> 7",
    "scattered_nulls_varchar": "rs LIKE 'number 7%'",
    "scattered_nulls_varchar_order": "rs >= 'number 5'",
}


# filters of long strings that share nothing, in an uncompressed table
LONG_STRING_FILTERS = {
    "search": "h LIKE '%51f8%'",
    "search_beside_filter": "h LIKE '%51f8%' AND s <> 'key_7'",
    "search_or_list": "h LIKE '%51f8%' OR h NOT IN ('b95cebd23c9f5ad615c58bf8df8016fa', '114beaf6c139a8a0c1d1a3f5b7c9e2d4')",
    "suffix": "h LIKE '%f6a'",
    "prefix": "h LIKE '4a1dccc%'",
    "range": "h BETWEEN '83947f5ba120de82' AND 'fd920eef3f9532f6'",
}


def table_sql(name: str, key_ordinal: str) -> str:
    keys = ",\n  ".join(f"{expression} AS key_{key}" for key, expression in KEYS.items())
    return f"""CREATE TABLE {name} AS SELECT
  {keys},
  (k % 7)::INTEGER AS key_second,
  'key_' || k AS s,
  (i % 100)::INTEGER AS v,
  (i % 1000)::DECIMAL(15, 2) AS d,
  (i % 1000)::DOUBLE AS f,
  CASE WHEN i % 7 = 0 THEN NULL ELSE (i % 100)::INTEGER END AS nv,
  CASE WHEN hash(i * 3) % 2 = 0 THEN NULL ELSE (i % 100)::INTEGER END AS rv,
  (hash(i * 5) % 1000)::INTEGER AS ri,
  (hash(i * 7) % 1000)::HUGEINT AS rh,
  (hash(i * 11) % 1000)::FLOAT AS rx,
  CASE WHEN hash(i * 13) % 4 = 0 THEN NULL ELSE 'number ' || (hash(i * 17) % 1000) END AS rs,
  k * 1000003 AS fk,
  CASE WHEN k % 10 = 0 THEN NULL ELSE k * 1000003 END AS nfk,
  k::UBIGINT * 1000003 AS ufk
FROM (SELECT i, {key_ordinal} AS k FROM range({ROWS}) t(i));"""


def database_sql() -> str:
    groups = ROWS // RUN_LENGTH
    return "\n".join(
        [
            "SET force_compression = 'uncompressed';",
            f"CREATE TABLE plain AS SELECT md5(i::VARCHAR) AS h, 'key_' || (hash(i) % 5000) AS s, "
            f"(hash(i * 3) % 100)::INTEGER AS v, (i % 50)::INTEGER AS g FROM range({ROWS // 2}) t(i);",
            "CHECKPOINT;",
            "SET force_compression = 'auto';",
            table_sql("clustered", f"i // {RUN_LENGTH}"),
            table_sql("random", f"(hash(i) % {groups})::BIGINT"),
            f"CREATE TABLE dim AS SELECT k * 1000003 AS fk, k::UBIGINT * 1000003 AS ufk, 'name_' || (k % 997) AS name, "
            f"(k % 13)::INTEGER AS cat "
            f"FROM range({groups}) t(k);",
            "CHECKPOINT;",
        ]
    )


def shapes(family: str | None) -> list[tuple[str, str, str]]:
    """(family, shape, sql) triples"""
    result = []

    def add(shape_family: str, shape: str, sql: str):
        if family is None or family == shape_family:
            result.append((shape_family, shape, sql))

    for order in ("clustered", "random"):
        for key in KEYS:
            add("types", f"{order}/{key}", f"SELECT key_{key}, sum(v), count(*) FROM {order} GROUP BY ALL")
            add(
                "types",
                f"{order}/{key}+int",
                f"SELECT key_{key}, key_second, sum(v), count(*) FROM {order} GROUP BY ALL",
            )
        for aggregate, expression in AGGREGATES.items():
            add(
                "aggregates",
                f"{order}/{aggregate}",
                f"SELECT key_bigint_sparse, {expression} FROM {order} GROUP BY ALL",
            )
            add(
                "aggregates",
                f"{order}/{aggregate}/2keys",
                f"SELECT key_bigint_sparse, key_second, {expression} FROM {order} GROUP BY ALL",
            )
            add(
                "aggregates",
                f"{order}/{aggregate}/dense",
                f"SELECT key_smallint_dense, {expression} FROM {order} GROUP BY ALL",
            )
        for filter_name, predicate in FILTERS.items():
            add(
                "filters",
                f"{order}/{filter_name}",
                f"SELECT key_bigint_sparse, sum(v), count(*) FROM {order} WHERE {predicate} GROUP BY ALL",
            )
    # what real queries compute around the keys and payloads: expression keys, wide aggregate lists, HAVING
    expressions = {
        "date_trunc_key": "SELECT date_trunc('month', key_date), sum(v), count(*) FROM {t} GROUP BY ALL",
        "modulo_key": "SELECT key_int % 1000, sum(v), count(*) FROM {t} GROUP BY ALL",
        "substring_key": "SELECT substring(s, 1, 6), sum(v), count(*) FROM {t} GROUP BY ALL",
        "product_payload": "SELECT key_bigint_sparse, sum(v * d), sum(d - v) FROM {t} GROUP BY ALL",
        "wide_aggregates": "SELECT key_bigint_sparse, sum(v), sum(d), sum(f), min(v), max(v), avg(d), count(nv), "
        "count(*), max(f) FROM {t} GROUP BY ALL",
        "computed_payloads": "SELECT key_bigint_sparse, sum(v * 2), min(v + 2) FROM {t} GROUP BY ALL",
        "computed_double_payload": "SELECT key_bigint_sparse, sum(f * 2) FROM {t} GROUP BY ALL",
        "computed_payload/nulls": "SELECT key_bigint_sparse, sum(nv * 2), avg(nv) FROM {t} GROUP BY ALL",
        "computed_payload/filter": "SELECT key_bigint_sparse, sum(f * 1.5 + d) FROM {t} WHERE v < 50 GROUP BY ALL",
        "filter_payload": "SELECT key_varchar, sum(v) FILTER (WHERE v > 50) FROM {t} GROUP BY ALL",
        "filter_payload/two": "SELECT key_bigint_sparse, sum(v) FILTER (WHERE v > 50), min(d) FILTER (WHERE v < 20) "
        "FROM {t} GROUP BY ALL",
        "having": "SELECT key_bigint_sparse, sum(v) AS s FROM {t} GROUP BY ALL HAVING s > 3000",
        "top_n": "SELECT key_bigint_sparse, sum(v) AS s FROM {t} GROUP BY ALL ORDER BY s DESC LIMIT 10",
        "case_keys": "SELECT CASE WHEN v < 30 THEN 'low' WHEN v < 70 THEN 'mid' ELSE 'high' END, sum(d), count(*) "
        "FROM {t} GROUP BY ALL",
    }
    for order in ("clustered", "random"):
        for name, sql in expressions.items():
            add("expressions", f"{order}/{name}", sql.format(t=order))
    for aggregate, expression in AGGREGATES.items():
        add("ungrouped", aggregate, f"SELECT {expression} FROM random")
    for filter_name, predicate in FILTERS.items():
        add("ungrouped", f"filter/{filter_name}", f"SELECT sum(v), count(*) FROM random WHERE {predicate}")
    for filter_name, predicate in SCATTERED_FILTERS.items():
        add("ungrouped", f"filter/{filter_name}", f"SELECT sum(v), count(*) FROM random WHERE {predicate}")
        add("ungrouped", f"filter/{filter_name}/nulls", f"SELECT sum(rv) FROM random WHERE {predicate}")
        add("filters", f"random/{filter_name}/groups", f"SELECT v, sum(d) FROM random WHERE {predicate} GROUP BY v")
        add("filters", f"random/{filter_name}/selection", f"SELECT DISTINCT key_int FROM random WHERE {predicate}")
        case = f"sum(CASE WHEN {predicate} THEN v ELSE 0 END)"
        add("expressions", f"random/{filter_name}/case", f"SELECT {case} FROM random")
        kept = f"FILTER (WHERE {predicate})"
        add("filters", f"random/{filter_name}/string_groups", f"SELECT rs, sum(ri) {kept} FROM random GROUP BY rs")
        add(
            "filters",
            f"random/{filter_name}/string_groups/nulls",
            f"SELECT rs, sum(rv) {kept}, count(*) FROM random GROUP BY rs",
        )
    for filter_name, predicate in LONG_STRING_FILTERS.items():
        add("ungrouped", f"plain/{filter_name}", f"SELECT sum(v) FROM plain WHERE {predicate}")
        add("filters", f"plain/{filter_name}/groups", f"SELECT g, sum(v) FROM plain WHERE {predicate} GROUP BY g")
    # payloads with NULLs of their own beside a filter over columns without: each update skips other rows
    add("ungrouped", "filter/computed/count_nulls", "SELECT count(rv) FROM random WHERE v + ri < 1000")
    add("ungrouped", "payloads_with_own_nulls", "SELECT sum(v * 3 + ri), count(rv), sum(rv) FROM random")
    add("filters", "random/computed_keeps_few/nulls", "SELECT v, sum(rv) FROM random WHERE v + ri = 900 GROUP BY v")
    half = "(FROM dim WHERE cat < 6)"
    joins = {
        "group_by_build_column": "SELECT name, sum(v) FROM random JOIN dim USING (fk) GROUP BY name",
        "group_by_probe_key": "SELECT fk, sum(v) FROM random JOIN dim USING (fk) GROUP BY fk",
        "group_by_two_build_columns": "SELECT name, cat, sum(v) FROM random JOIN dim USING (fk) GROUP BY ALL",
        "filtered_build": "SELECT sum(v) FROM random JOIN dim USING (fk) WHERE cat = 3",
        "semi": "SELECT sum(v) FROM random WHERE fk IN (SELECT fk FROM dim WHERE cat = 3)",
        "anti": "SELECT count(*) FROM random WHERE fk NOT IN (SELECT fk FROM dim WHERE cat = 3)",
        "projection_out": "SELECT v, name FROM random JOIN dim USING (fk) WHERE cat = 3 AND v = 7",
        "computed_payload_two_keys": "SELECT name, v, sum(d * 2 - cat) FROM random JOIN dim USING (fk) GROUP BY ALL",
        "ubigint_key": "SELECT name, sum(v) FROM random JOIN dim USING (ufk) GROUP BY name",
        "varchar_key": "SELECT cat, sum(v) FROM random JOIN dim ON random.s = 'key_' || (dim.fk // 1000003) GROUP BY cat",
        "left_join": "SELECT cat, sum(v) FROM random LEFT JOIN (FROM dim WHERE cat < 6) USING (fk) GROUP BY cat",
        "left_join_all_matching": "SELECT cat, sum(v) FROM random LEFT JOIN dim USING (fk) GROUP BY cat",
        "left_join_ungrouped": "SELECT sum(v), count(cat) FROM random LEFT JOIN (FROM dim WHERE cat < 6) USING (fk)",
        "semi_half_matching": "SELECT sum(v) FROM random WHERE fk IN (SELECT fk FROM dim WHERE cat < 6)",
        "anti_half_matching": "SELECT count(*) FROM random WHERE fk NOT IN (SELECT fk FROM dim WHERE cat < 6)",
        "mark_beside_filter": "SELECT count(*) FROM random WHERE fk IN (SELECT fk FROM dim WHERE cat < 6) OR v = 3",
        "two_key": "SELECT name, sum(v) FROM random JOIN dim ON random.fk = dim.fk AND random.key_second = dim.cat % 7 "
        "GROUP BY name",
        "filtered_both_sides": "SELECT name, sum(v) FROM random JOIN dim USING (fk) WHERE cat = 3 AND v < 50 "
        "GROUP BY name",
        "clustered_probe_groups": "SELECT key_bigint_sparse, sum(v) FROM clustered JOIN dim USING (fk) WHERE cat < 7 "
        "GROUP BY ALL",
        "nullable_key": f"SELECT cat, sum(v) FROM random JOIN {half} d ON nfk = d.fk GROUP BY cat",
        "nullable_key_left": f"SELECT cat, sum(v) FROM random LEFT JOIN {half} d ON nfk = d.fk GROUP BY cat",
        "nullable_key_anti": f"SELECT count(*) FROM random WHERE NOT EXISTS (FROM {half} d WHERE d.fk = nfk)",
        "nullable_key_not_in": f"SELECT count(*) FROM random WHERE nfk NOT IN (SELECT fk FROM {half} d)",
        "semi_beside_filter": f"SELECT sum(v) FROM random WHERE nfk IN (SELECT fk FROM {half} d) AND v < 10",
        "semi_beside_wide_filter": f"SELECT sum(v) FROM random WHERE nfk IN (SELECT fk FROM {half} d) AND v < 90",
        "right_semi_beside_filter": "SELECT count(*), sum(cat) FROM dim "
        "WHERE EXISTS (FROM random WHERE nfk = dim.fk AND v < 50)",
        "right_semi": "SELECT count(*), sum(cat) FROM dim WHERE EXISTS (FROM random WHERE nfk = dim.fk)",
        "right_anti": "SELECT count(*), sum(cat) FROM dim WHERE NOT EXISTS (FROM random WHERE nfk = dim.fk)",
        "two_key_anti": f"SELECT count(*) FROM random WHERE NOT EXISTS (FROM {half} d WHERE d.fk = nfk AND cat % 7 = "
        "key_second)",
        "three_key": f"SELECT cat, sum(v) FROM random JOIN {half} d ON random.fk = d.fk AND key_second = cat % 7 "
        "AND random.ufk = d.ufk GROUP BY cat",
        "condition": f"SELECT cat, sum(v) FROM random JOIN {half} d ON random.fk = d.fk AND v > cat GROUP BY cat",
        "condition_left": f"SELECT cat, sum(v) FROM random LEFT JOIN {half} d ON nfk = d.fk AND v > cat GROUP BY cat",
    }
    # a filter of two columns that keeps few rows behind the scan's join filter: the other columns are read for those
    few = f"FROM random JOIN {half} d USING (fk) WHERE v + key_second < 8"
    joins["computed_filter_keeps_few"] = f"SELECT cat, sum(d) FILTER (WHERE rv IS NULL) {few} GROUP BY cat"
    joins["computed_filter_keeps_few/strings"] = f"SELECT rs, sum(ri) {few} GROUP BY rs"
    for join, sql in joins.items():
        add("joins", join, sql)
    return result


def settings(policy: str, threads: int, trace: bool) -> str:
    return (
        f"SET threads={threads}; SET enable_jit={str(policy != 'off').lower()}; SET jit_backend='sljit'; "
        f"SET jit_policy='{policy}'; SET jit_trace_runtime={str(trace).lower()}; "
        f"SET jit_trace_decisions={str(trace).lower()}; SET jit_event_log_size={100000 if trace else 0}; "
        f"SET jit_measure_native_legs=false;"
    )


def counts(text: str | None) -> Counter:
    result = Counter()
    for item in (text or "").split(";"):
        name, _, value = item.rpartition("=")
        if name and value.isdigit():
            result[name] += int(value)
    return result


def number(value) -> int:
    return int(value) if value is not None else 0


def classify(events: list[dict]) -> tuple[str, str]:
    """(outcome, reason) of the pipeline that read the most rows"""
    runtime = [event for event in events if event["phase"] == "runtime"]
    if runtime:
        rows = sum(number(event["input_rows"]) for event in runtime)
        paths = sum((counts(event["jit_runtime_path_counts"]) for event in runtime), Counter())
        delegations = sum((counts(event["jit_runtime_delegation_counts"]) for event in runtime), Counter())
        delegations["source.native_continuation"] += paths["source.native_continuation"]
        delegated = sum(delegations.values())
        if rows and delegated * 2 >= rows:
            misses = Counter(
                {path: count for path, count in paths.items() if "_miss." in path or "unsupported." in path}
            )
            reason = (misses or delegations).most_common(1)[0][0]
            return "delegated", reason
        paths = Counter(
            {
                path: count
                for path, count in paths.items()
                if not path.startswith(("chunk_step.", "source.")) and "reserve" not in path
            }
        )
        return "generated", paths.most_common(1)[0][0] if paths else "no runtime path"
    decisions = [event for event in events if event["phase"] == "decision"]
    if not decisions:
        return "declined", "no decision"
    main = max(decisions, key=lambda event: number(event["candidate_estimated_cardinality"]))
    blocker = re.search(r"region-lowering-blocked:([^;]+)", main["reason"] or "")
    if blocker:
        return "declined", f"lowering: {blocker.group(1)}"
    reason = re.search(r"cbo_selection_reason=([a-z_:|]+)", main["reason"] or "")
    work = main["runner_cost_generated_work_class"] or "none"
    return "declined", f"cost model: {reason.group(1) if reason else main['status']} (work {work})"


def measure(duckdb: Path, database: Path, sql: str, policy: str, threads: int, repeats: int) -> dict:
    with DuckDBShell(duckdb) as shell:
        shell.run(f".open --readonly {duckdb_shell_quote(database)}\n{settings(policy, threads, False)}")
        statement = f"CREATE OR REPLACE TEMP TABLE coverage_result AS {sql};"
        shell.run(statement)
        usages = [shell.measure(statement) for _ in range(repeats)]
    return {
        "cycles": statistics.median(u.cycles for u in usages),
        "instructions": statistics.median(u.instructions for u in usages),
        # the host's other work only adds to a sample's cycles
        "least_cycles": min(u.cycles for u in usages),
    }


def trace(duckdb: Path, database: Path, sql: str, threads: int) -> tuple[list[dict], bool]:
    with DuckDBShell(duckdb) as shell:
        shell.run(f".open --readonly {duckdb_shell_quote(database)}\n{settings('off', threads, False)}")
        expected = shell.query(f"SELECT count(*) AS n, sum(hash(columns(*))) AS h FROM ({sql});")
        shell.run(f"{settings('auto', threads, True)}\nSELECT * FROM duckdb_jit_clear_events();")
        actual = shell.query(f"SELECT count(*) AS n, sum(hash(columns(*))) AS h FROM ({sql});")
        shell.run("SELECT * FROM duckdb_jit_clear_events();")
        shell.run(f"CREATE OR REPLACE TEMP TABLE coverage_result AS {sql};")
        events = shell.query(
            "SELECT phase, status, input_rows, reason, jit_runtime_path_counts, "
            "jit_runtime_delegation_counts, runner_cost_generated_work_class, candidate_estimated_cardinality "
            "FROM duckdb_jit_events();"
        )
    return events, expected == actual


def measure_shape(args, family: str, shape: str, sql: str, repeats: int) -> dict:
    events, matches = trace(args.duckdb, args.database, sql, args.threads)
    outcome, reason = classify(events)
    native = measure(args.duckdb, args.database, sql, "off", args.threads, repeats)
    jit = measure(args.duckdb, args.database, sql, "auto", args.threads, repeats)
    return {
        "family": family,
        "shape": shape,
        "outcome": outcome if matches else "WRONG_RESULT",
        "reason": reason,
        "speedup": native["cycles"] / jit["cycles"],
        "least_cycles_speedup": native["least_cycles"] / jit["least_cycles"],
        "native_cycles": native["cycles"],
        "jit_cycles": jit["cycles"],
        "native_instructions": native["instructions"],
        "jit_instructions": jit["instructions"],
        "instruction_ratio": native["instructions"] / jit["instructions"],
        "sql": sql,
    }


def gate_failure(result: dict, below_floor: dict[tuple[str, str], str] | None = None) -> str | None:
    """Why the shape fails the gate, if it does"""
    below_floor = GENERATED_BELOW_FLOOR if below_floor is None else below_floor
    listed = (result["family"], result["shape"]) in below_floor
    if result["outcome"] == "WRONG_RESULT":
        return "the JIT's result differs from DuckDB's"
    speedup = result["least_cycles_speedup"]
    if result["outcome"] != "generated":
        if listed:
            return "is listed in GENERATED_BELOW_FLOOR, but no generated code runs it: remove it from the list"
        allowed = result["native_instructions"] * LEFT_INSTRUCTION_SHARE + LEFT_INSTRUCTION_SLACK
        if result["jit_instructions"] > allowed:
            share = result["jit_instructions"] / result["native_instructions"]
            return f"is left to DuckDB's operators, at {share:.3f} of their instructions"
        return None
    if listed:
        if speedup >= LISTED_CEILING:
            return f"is listed in GENERATED_BELOW_FLOOR, but runs at {speedup:.2f}x: remove it from the list"
        return None
    if speedup < GENERATED_FLOOR:
        return f"generated code runs at {speedup:.2f}x of DuckDB's operators (floor {GENERATED_FLOOR:.2f}x)"
    return None


def needs_confirmation(result: dict) -> bool:
    """Whether a first measurement leaves the shape's verdict open: it fails, or it is a listed shape, whose samples
    decide whether it still belongs on the list"""
    return gate_failure(result) is not None or (result["family"], result["shape"]) in GENERATED_BELOW_FLOOR


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--duckdb", type=Path, default=repo_root() / "build" / "reldebug" / "duckdb")
    parser.add_argument("--database", type=Path, default=Path.home() / ".cache" / "duckdb_jit_coverage.duckdb")
    parser.add_argument("--rebuild", action="store_true", help="recreate the database")
    parser.add_argument("--family", choices=["types", "aggregates", "filters", "expressions", "ungrouped", "joins"])
    parser.add_argument("--shape", help="only shapes whose name contains this text")
    parser.add_argument("--threads", type=int, default=1)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--report", type=Path)
    parser.add_argument("--gate", action="store_true", help="fail on a shape under its threshold")
    args = parser.parse_args()

    if args.rebuild or not args.database.exists():
        args.database.parent.mkdir(parents=True, exist_ok=True)
        create_database(args.duckdb, args.database, database_sql())

    results = []
    for family, shape, sql in shapes(args.family):
        if args.shape and args.shape not in shape:
            continue
        result = measure_shape(args, family, shape, sql, args.repeats)
        if args.gate and needs_confirmation(result):
            result = measure_shape(args, family, shape, sql, CONFIRM_REPEATS)
        results.append(result)
        print(
            f"{family:10s} {shape:40s} {result['outcome']:12s} {result['speedup']:5.2f}x "
            f"{result['native_cycles'] / 1e6:7.1f}M  {result['reason']}",
            flush=True,
        )

    print("\noutcomes:")
    for (family, outcome), shape_count in sorted(Counter((r["family"], r["outcome"]) for r in results).items()):
        print(f"  {family:10s} {outcome:12s} {shape_count}")
    print("\nreasons outside generated code:")
    for reason, shape_count in Counter(r["reason"] for r in results if r["outcome"] != "generated").most_common():
        print(f"  {shape_count:3d}  {reason}")
    losses = [r for r in results if r["speedup"] < 0.95]
    print(f"\nlosses (< 0.95x): {len(losses)}")
    for r in sorted(losses, key=lambda r: r["speedup"]):
        print(
            f"  {r['speedup']:5.2f}x {r['native_cycles'] / 1e6:7.1f}M -> {r['jit_cycles'] / 1e6:7.1f}M  "
            f"{r['family']} {r['shape']}  [{r['outcome']}: {r['reason']}]"
        )
    if args.report:
        args.report.write_text(json.dumps(results, indent=1))
    if any(r["outcome"] == "WRONG_RESULT" for r in results):
        return 1
    if not args.gate:
        return 0
    failures = [(r, gate_failure(r)) for r in results]
    failures = [(r, failure) for r, failure in failures if failure]
    for r, failure in failures:
        print(f"FAILED {r['family']} {r['shape']}: {failure}  [{r['reason']}]")
    print("generated code gate " + ("failed" if failures else "passed"))
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
