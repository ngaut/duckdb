#!/usr/bin/env python3
"""Differential fuzzing of the execution-region JIT against jit_policy='off'.

Generates seeded random queries over the TPC-H schema -- foreign-key chains of inner and outer joins (some on
expression keys, some on the string forms TPC-H also spells them in, some with non-equality residuals), random filters
(IS NULL among them, IN lists long enough to plan as MARK joins, and comparisons between two columns of one table that
stay filters above the scan), DISTINCT, GROUP BY (ROLLUP,
CUBE, GROUPING SETS, HAVING, ORDER BY ALL LIMIT) over up to five expression keys (CASE and predicates over several
columns used as values among them), FILTER aggregates, groups by a string too long for a perfect hash with FILTER and
CASE aggregates, partitioned and ordered window functions, materialized CTEs with one or two consumers, UNION ALL and set operations,
IN (one or two columns), EXISTS and correlated count subqueries -- and runs each one with the JIT off, at the default
cost model and with compilation forced. Every run is a fresh shell
process, so a crash that invalidates the database cannot poison the next query. A session is the exception: it runs
SESSION_QUERIES generated queries, each with SESSION_VARIANTS copies that differ in their literals and one exact repeat,
in one process, where a compiled artifact serves every plan with its key. Results are compared through an
order-independent fingerprint (row count and the sum of row hashes); generated queries use exact types only and give
every LIMIT a total order, so any difference is a JIT bug.

The campaign builds its database: TPC-H with the derived columns below. About half the columns the generator references
are NULL in one row of NULL_EVERY; the others hold no NULL, so their statistics prove them NOT NULL and the code
generated over them tests no validity. The seed picks the half, so a campaign over several seeds covers every column
both ways.

    python3 benchmark/jit/jit_differential_fuzz.py --queries 300 --seed 1 --report r.json
    python3 benchmark/jit/jit_differential_fuzz.py --replay r.json
"""

from __future__ import annotations

import argparse
from collections import Counter
import concurrent.futures
import json
import random
import re
import subprocess
import sys
import tempfile
import time
import zlib
from dataclasses import dataclass, field
from pathlib import Path

from duckdb_shell import create_database, duckdb_shell_environment

ROOT = Path(__file__).resolve().parents[2]

FORCED_SETTINGS = (
    "SET jit_cbo_generated_stage_benefit=4096; SET jit_cbo_materialization_elision_benefit=4096; "
    "SET jit_cbo_native_operator_stage_benefit=4096; SET jit_cbo_full_pipeline_benefit=4096; "
    "SET jit_cbo_startup_base_cost=0; "
    "SET jit_cbo_startup_margin_basis_points=0; SET jit_filter_placement='generated';"
)
SESSION_QUERIES = 20
SESSION_VARIANTS = 2
SESSION_MARKER = "@@session query"

CONFIGS = {
    "off": "SET jit_policy='off';",
    "default": "",
    "forced": FORCED_SETTINGS,
}

# column kinds: key (integer key), int, small (an integer narrower than INTEGER, signed or unsigned), wide (UBIGINT or
# HUGEINT beyond BIGINT), dec (DECIMAL), float (FLOAT or DOUBLE), date, ts (TIMESTAMP), bool, enum (low-cardinality
# string), text (free text)
SCHEMA: dict[str, dict[str, str]] = {
    "lineitem": {
        "l_orderkey": "key",
        "l_partkey": "key",
        "l_suppkey": "key",
        "l_linenumber": "int",
        "l_quantity": "dec",
        "l_extendedprice": "dec",
        "l_discount": "dec",
        "l_tax": "dec",
        "l_returnflag": "enum",
        "l_linestatus": "enum",
        "l_shipdate": "date",
        "l_commitdate": "date",
        "l_receiptdate": "date",
        "l_shipinstruct": "enum",
        "l_shipmode": "enum",
        "l_comment": "text",
        "l_ratio": "float",
        "l_tiny": "small",
        "l_usmall": "small",
        "l_ubig": "wide",
        "l_huge": "wide",
        "l_wide": "dec",
        "l_flag": "bool",
        "l_ts": "ts",
    },
    "orders": {
        "o_orderkey": "key",
        "o_custkey": "key",
        "o_orderstatus": "enum",
        "o_totalprice": "dec",
        "o_orderdate": "date",
        "o_orderpriority": "enum",
        "o_clerk": "text",
        "o_shippriority": "int",
        "o_comment": "text",
        "o_utiny": "small",
        "o_flag": "bool",
    },
    "customer": {
        "c_custkey": "key",
        "c_name": "text",
        "c_nationkey": "key",
        "c_phone": "text",
        "c_acctbal": "dec",
        "c_mktsegment": "enum",
        "c_comment": "text",
    },
    "part": {
        "p_partkey": "key",
        "p_name": "text",
        "p_mfgr": "enum",
        "p_brand": "enum",
        "p_type": "text",
        "p_size": "int",
        "p_container": "text",
        "p_retailprice": "dec",
        "p_comment": "text",
    },
    "partsupp": {
        "ps_partkey": "key",
        "ps_suppkey": "key",
        "ps_availqty": "int",
        "ps_supplycost": "dec",
        "ps_comment": "text",
        "ps_weight": "float",
        "ps_small": "small",
    },
    "supplier": {
        "s_suppkey": "key",
        "s_name": "text",
        "s_nationkey": "key",
        "s_phone": "text",
        "s_acctbal": "dec",
        "s_comment": "text",
        "s_score": "float",
    },
    "nation": {"n_nationkey": "key", "n_name": "enum", "n_regionkey": "key", "n_comment": "text"},
    "region": {"r_regionkey": "key", "r_name": "enum", "r_comment": "text"},
}

# TPC-H has no floating-point column: the fuzz database derives these from TPC-H columns, mixing in both NaN signs, both
# infinities and both zeros, which DuckDB orders and groups differently from IEEE (every NaN is one value, above
# infinity; -0.0 is 0.0). s_score reaches joins from the build side
DERIVED_COLUMNS: dict[str, dict[str, str]] = {
    "lineitem": {
        "l_ratio": "CASE l_orderkey % 13 WHEN 0 THEN 'nan'::DOUBLE WHEN 1 THEN -('nan'::DOUBLE) WHEN 2 THEN 'inf'::DOUBLE "
        "WHEN 3 THEN '-inf'::DOUBLE WHEN 4 THEN -0.0::DOUBLE WHEN 5 THEN 0.0::DOUBLE "
        "ELSE CAST(l_extendedprice AS DOUBLE) / CAST(l_quantity AS DOUBLE) END",
        # narrow and wide integers at both ends of their ranges, where arithmetic overflows and sign handling differ
        "l_tiny": "CAST(CASE l_orderkey % 17 WHEN 0 THEN 127 WHEN 1 THEN -128 ELSE l_linenumber * 18 - 64 END AS TINYINT)",
        "l_usmall": "CAST(CASE l_orderkey % 23 WHEN 0 THEN 65535 WHEN 1 THEN 0 ELSE l_partkey % 65536 END AS USMALLINT)",
        "l_ubig": "CASE l_orderkey % 19 WHEN 0 THEN 18446744073709551615::UBIGINT WHEN 1 THEN 9223372036854775808::UBIGINT "
        "ELSE CAST(l_orderkey AS UBIGINT) * 1000003 END",
        "l_huge": "(CAST(l_orderkey AS HUGEINT) % 7 - 3) * 100000000000000000000 - CAST(l_partkey AS HUGEINT) * 7",
        "l_wide": "CAST(CAST(l_extendedprice AS DECIMAL(38, 6)) * 12345678901 - 600000000000000 AS DECIMAL(38, 6))",
        "l_flag": "l_returnflag = 'R' OR l_quantity > 45",
        "l_ts": "CAST(l_shipdate AS TIMESTAMP) + to_seconds(l_orderkey % 86400)",
    },
    "orders": {
        "o_utiny": "CAST(o_custkey % 256 AS UTINYINT)",
        "o_flag": "o_orderstatus = 'F'",
    },
    "partsupp": {
        "ps_weight": "CASE ps_partkey % 7 WHEN 0 THEN 'nan'::FLOAT WHEN 1 THEN -0.0::FLOAT WHEN 2 THEN 0.0::FLOAT "
        "WHEN 3 THEN 'inf'::FLOAT ELSE CAST(ps_supplycost AS FLOAT) / 4 END",
        "ps_small": "CAST(ps_availqty - 5000 AS SMALLINT)",
    },
    "supplier": {
        "s_score": "CASE s_suppkey % 6 WHEN 0 THEN 'nan'::DOUBLE WHEN 1 THEN -0.0::DOUBLE WHEN 2 THEN 0.0::DOUBLE "
        "WHEN 3 THEN '-inf'::DOUBLE ELSE CAST(s_acctbal AS DOUBLE) END",
    },
}
NULL_EVERY = 16

# foreign-key edges: (table, columns, referenced table, columns)
EDGES = [
    ("lineitem", ("l_orderkey",), "orders", ("o_orderkey",)),
    ("lineitem", ("l_partkey",), "part", ("p_partkey",)),
    ("lineitem", ("l_suppkey",), "supplier", ("s_suppkey",)),
    ("lineitem", ("l_partkey", "l_suppkey"), "partsupp", ("ps_partkey", "ps_suppkey")),
    ("orders", ("o_custkey",), "customer", ("c_custkey",)),
    ("customer", ("c_nationkey",), "nation", ("n_nationkey",)),
    ("supplier", ("s_nationkey",), "nation", ("n_nationkey",)),
    ("nation", ("n_regionkey",), "region", ("r_regionkey",)),
    ("partsupp", ("ps_partkey",), "part", ("p_partkey",)),
    ("partsupp", ("ps_suppkey",), "supplier", ("s_suppkey",)),
]

# Foreign keys TPC-H also spells as strings: a join on them probes VARCHAR keys, inlined (phone country codes) and out of
# line (names), each side written as (left table expression, right table expression)
STRING_KEYS = {
    ("orders", "customer"): ("'Customer#' || lpad(CAST({a}.o_custkey AS VARCHAR), 9, '0')", "{a}.c_name"),
    ("lineitem", "supplier"): ("'Supplier#' || lpad(CAST({a}.l_suppkey AS VARCHAR), 9, '0')", "{a}.s_name"),
    ("partsupp", "supplier"): ("'Supplier#' || lpad(CAST({a}.ps_suppkey AS VARCHAR), 9, '0')", "{a}.s_name"),
    ("customer", "nation"): ("substring({a}.c_phone, 1, 2)", "CAST({a}.n_nationkey + 10 AS VARCHAR)"),
    ("supplier", "nation"): ("substring({a}.s_phone, 1, 2)", "CAST({a}.n_nationkey + 10 AS VARCHAR)"),
}

ENUM_VALUES = {
    "l_returnflag": ["A", "N", "R"],
    "l_linestatus": ["F", "O"],
    "l_shipinstruct": ["COLLECT COD", "DELIVER IN PERSON", "NONE", "TAKE BACK RETURN"],
    "l_shipmode": ["AIR", "FOB", "MAIL", "RAIL", "REG AIR", "SHIP", "TRUCK"],
    "o_orderstatus": ["F", "O", "P"],
    "o_orderpriority": ["1-URGENT", "2-HIGH", "3-MEDIUM", "4-NOT SPECIFIED", "5-LOW"],
    "c_mktsegment": ["AUTOMOBILE", "BUILDING", "FURNITURE", "HOUSEHOLD", "MACHINERY"],
    "p_mfgr": [f"Manufacturer#{i}" for i in range(1, 6)],
    "p_brand": [f"Brand#{i}{j}" for i in range(1, 6) for j in range(1, 6)],
    "n_name": ["ALGERIA", "BRAZIL", "CANADA", "FRANCE", "GERMANY", "INDIA", "JAPAN", "PERU", "RUSSIA", "UNITED STATES"],
    "r_name": ["AFRICA", "AMERICA", "ASIA", "EUROPE", "MIDDLE EAST"],
}
# strings too long for a compressed group key, from a few distinct ones to nearly unique ones
LONG_STRING_KEYS = {
    "lineitem": ["l_shipinstruct", "l_comment"],
    "orders": ["o_clerk", "o_comment"],
    "part": ["p_type", "p_name"],
    "customer": ["c_name"],
}
TEXT_PATTERNS = ["%ly%", "%special%", "%the%", "%a%", "%1%", "SM%", "%BRASS", "Customer#0000%", "Clerk#00000%"]
DEC_BOUNDS = {
    "l_quantity": (1, 50),
    "l_extendedprice": (900, 100000),
    "l_discount": (0, 0.1),
    "l_tax": (0, 0.08),
    "o_totalprice": (1000, 500000),
    "c_acctbal": (-999, 9999),
    "p_retailprice": (900, 2100),
    "ps_supplycost": (1, 1000),
    "s_acctbal": (-999, 9999),
    "l_wide": (-600000000000000, 700000000000000),
}
INT_BOUNDS = {"l_linenumber": (1, 7), "o_shippriority": (0, 0), "p_size": (1, 50), "ps_availqty": (1, 9999)}
SMALL_BOUNDS = {"l_tiny": (-128, 127), "l_usmall": (0, 65535), "o_utiny": (0, 255), "ps_small": (-4999, 4999)}
WIDE_CONSTANTS = {
    "l_ubig": ["0", "9223372036854775807", "9223372036854775808", "18446744073709551614", "30000000000"],
    "l_huge": [
        "0",
        "100000000000000000000",
        "-5",
        "30000000000000000000000000",
        "170141183460469231731687303715884105727",
    ],
}


NUMERIC_KINDS = ("key", "int", "small", "wide", "dec")


@dataclass
class Column:
    alias: str
    name: str
    kind: str

    @property
    def ref(self) -> str:
        return f"{self.alias}.{self.name}"


@dataclass
class JoinTree:
    tables: list[tuple[str, str]] = field(default_factory=list)  # (alias, table)
    conditions: list[str] = field(default_factory=list)
    kinds: list[str] = field(default_factory=list)  # JOIN, LEFT JOIN, RIGHT JOIN or FULL JOIN

    def columns(self) -> list[Column]:
        return [Column(alias, name, kind) for alias, table in self.tables for name, kind in SCHEMA[table].items()]

    def from_clause(self) -> str:
        first_alias, first_table = self.tables[0]
        sql = f"{first_table} {first_alias}"
        for (alias, table), condition, kind in zip(self.tables[1:], self.conditions, self.kinds):
            sql += f" {kind} {table} {alias} ON {condition}"
        return sql


class QueryGenerator:
    def __init__(self, seed: int):
        self.rng = random.Random(seed)
        self.alias_counter = 0
        # an IN list of six or more constants plans as a MARK join, which leaves insertion order undefined
        self.mark_in_lists = True

    def alias(self) -> str:
        self.alias_counter += 1
        return f"t{self.alias_counter}"

    def join_tree(self, max_hops: int = 3) -> JoinTree:
        """Joins follow foreign keys to the tables they reference, so an inner join keeps the row count of the table
        that holds the key and an outer join adds at most the other table's rows; only the start table may also join
        one table that references it (one fan-out)."""
        start = self.rng.choice(["lineitem", "lineitem", "orders", "partsupp", "customer", "supplier", "part"])
        tree = JoinTree([(self.alias(), start)])
        start_alias = tree.tables[0][0]
        fanned_out = False
        for _ in range(self.rng.randint(0, max_hops)):
            candidates = []
            for alias, table in tree.tables:
                for left, left_cols, right, right_cols in EDGES:
                    if left == table:
                        candidates.append((alias, left_cols, right, right_cols, False))
                    elif right == table and alias == start_alias and not fanned_out:
                        candidates.append((alias, right_cols, left, left_cols, True))
            present = {table for _, table in tree.tables}
            candidates = [c for c in candidates if c[2] not in present or c[2] == "nation"]
            if not candidates:
                break
            alias, own_cols, other, other_cols, fan_out = self.rng.choice(candidates)
            fanned_out = fanned_out or fan_out
            other_alias = self.alias()
            own_table = next(table for table_alias, table in tree.tables if table_alias == alias)
            string_key = STRING_KEYS.get((other, own_table) if fan_out else (own_table, other))
            if string_key and self.rng.random() < 0.3:
                own_key, other_key = (string_key[1], string_key[0]) if fan_out else string_key
                condition = f"{own_key.format(a=alias)} = {other_key.format(a=other_alias)}"
            else:
                # an expression key keeps the foreign-key cardinality but takes the hash join's key-expression path
                key = "{} * 2" if self.rng.random() < 0.15 else "{}"
                condition = " AND ".join(
                    f"{key.format(f'{alias}.{a}')} = {key.format(f'{other_alias}.{b}')}"
                    for a, b in zip(own_cols, other_cols)
                )
            residual = self.join_residual(alias, own_table, other_alias, other)
            if residual:
                condition += f" AND {residual}"
            tree.tables.append((other_alias, other))
            tree.conditions.append(condition)
            tree.kinds.append(self.rng.choices(["JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN"], [14, 4, 1, 1])[0])
        return tree

    def join_residual(self, alias: str, table: str, other_alias: str, other: str) -> str | None:
        """A non-equality condition between two columns of the same kind, probed as a join residual."""
        if self.rng.random() >= 0.2:
            return None
        pairs = [
            (name, other_name)
            for name, kind in SCHEMA[table].items()
            for other_name, other_kind in SCHEMA[other].items()
            if kind == other_kind and kind in ("int", "small", "wide", "dec", "float", "date", "ts")
        ]
        if not pairs:
            return None
        name, other_name = self.rng.choice(pairs)
        operator = self.rng.choice(["<", ">", "<=", ">=", "<>"])
        return f"{alias}.{name} {operator} {other_alias}.{other_name}"

    def predicate(self, column: Column) -> str:
        r, ref = self.rng, column.ref
        if r.random() < 0.08:
            return f"{ref} IS {r.choice(['', 'NOT '])}NULL"
        if column.kind in ("key", "int", "small") and r.random() < 0.08:
            # a NULL row passes: its values reach the aggregates
            return f"coalesce({ref}, 0) {r.choice(['<', '<=', '<>'])} {r.randint(1, 50)}"
        if column.kind in ("key", "int", "small", "wide", "dec") and r.random() < 0.1:
            # DuckDB ranks NaN above infinity and equal to itself; IEEE comparisons leave it unordered
            operator = r.choice(["=", "<>", "<", ">", "<=", ">="])
            constant = r.choice(["0", "1.5", "'nan'::DOUBLE", "'inf'::DOUBLE", "-0.0::DOUBLE"])
            value = self.float_value(ref)
            return f"{value} {operator} {constant}" if r.random() < 0.5 else f"{constant} {operator} {value}"
        if column.kind in ("key", "int", "small", "wide", "dec") and r.random() < 0.05:
            # DISTINCT FROM compares NULL as a value
            negate = "NOT " if r.random() < 0.5 else ""
            value = r.choice(["NULL", str(r.randint(0, 50))])
            return f"{ref} IS {negate}DISTINCT FROM {value}"
        if column.kind == "key":
            return r.choice([f"{ref} % {r.randint(2, 13)} = {r.randint(0, 1)}", f"{ref} < {r.randint(1, 25) * 4000}"])
        if column.kind == "int":
            low, high = INT_BOUNDS.get(column.name, (0, 100))
            return r.choice([f"{ref} > {r.randint(low, high)}", f"{ref} BETWEEN {low} AND {r.randint(low, high)}"])
        if column.kind == "small":
            low, high = SMALL_BOUNDS.get(column.name, (0, 100))
            value = r.randint(low, high)
            return r.choice(
                [f"{ref} > {value}", f"{ref} <= {value}", f"{ref} BETWEEN {low} AND {value}", f"{ref} = {high}"]
            )
        if column.kind == "wide":
            value = r.choice(WIDE_CONSTANTS.get(column.name, ["0"]))
            return r.choice([f"{ref} > {value}", f"{ref} <= {value}", f"{ref} = {value}", f"{ref} % 3 = 1"])
        if column.kind == "bool":
            return r.choice([ref, f"NOT {ref}", f"{ref} IS TRUE", f"{ref} IS NOT FALSE", f"{ref} = ({ref} IS NULL)"])
        if column.kind == "ts":
            moment = (
                f"TIMESTAMP '199{r.randint(2, 8)}-{r.randint(1, 12):02d}-{r.randint(1, 28):02d} "
                f"{r.randint(0, 23):02d}:{r.randint(0, 59):02d}:00'"
            )
            return r.choice([f"{ref} < {moment}", f"{ref} >= {moment}", f"hour({ref}) < {r.randint(1, 23)}"])
        if column.kind == "dec":
            low, high = DEC_BOUNDS.get(column.name, (0, 1000))
            value = round(r.uniform(low, high), 2)
            # a DOUBLE comparison is exact per value; DOUBLE never reaches a sum, whose rounding depends on order
            return r.choice(
                [f"{ref} < {value}", f"{ref} >= {value}", f"{ref} * 2 > {value}", f"CAST({ref} AS DOUBLE) < {value}"]
            )
        if column.kind == "float":
            operator = r.choice(["=", "<>", "<", ">", "<=", ">="])
            constant = r.choice(
                ["0", "1.5", "1000.25", "'nan'::DOUBLE", "'inf'::DOUBLE", "'-inf'::DOUBLE", "-0.0::DOUBLE"]
            )
            return f"{ref} {operator} {constant}" if r.random() < 0.5 else f"{constant} {operator} {ref}"
        if column.kind == "date":
            day = f"DATE '199{r.randint(2, 8)}-{r.randint(1, 12):02d}-{r.randint(1, 28):02d}'"
            return r.choice([f"{ref} < {day}", f"{ref} >= {day}"])
        if column.kind == "enum":
            values = ENUM_VALUES.get(column.name, ["X"])
            # six or more constants plan as a MARK join against the constant list
            count = r.randint(6, 8) if self.mark_in_lists and len(values) >= 6 and r.random() < 0.3 else r.randint(1, 3)
            picked = r.sample(values, min(len(values), count))
            quoted = ", ".join(f"'{v}'" for v in picked)
            return r.choice([f"{ref} = '{picked[0]}'", f"{ref} IN ({quoted})", f"{ref} <> '{picked[0]}'"])
        if self.mark_in_lists and column.name in ("c_phone", "s_phone") and r.random() < 0.5:
            codes = ", ".join(f"'{code}'" for code in r.sample(range(10, 35), 7))
            return f"substring({ref}, 1, 2) {'NOT ' if r.random() < 0.2 else ''}IN ({codes})"
        return f"{ref} {'NOT ' if r.random() < 0.2 else ''}LIKE '{r.choice(TEXT_PATTERNS)}'"

    def column_comparison(self, columns: list[Column]) -> str | None:
        """Two columns of one table compared, like TPC-H's l_commitdate < l_receiptdate: no scan filter can take it, so
        a filter stays above the scan, and a projection dropping its columns sits between the filter and a join"""
        r = self.rng
        comparable = {
            "date": ("date", "ts"),
            "ts": ("date", "ts"),
            **{kind: NUMERIC_KINDS for kind in NUMERIC_KINDS},
        }
        pairs = [
            (a, b)
            for a in columns
            for b in columns
            if a.alias == b.alias and a.name < b.name and b.kind in comparable.get(a.kind, ())
        ]
        if not pairs:
            return None
        a, b = r.choice(pairs)
        return f"{a.ref} {r.choice(['<', '>', '<=', '>=', '=', '<>'])} {b.ref}"

    def predicates(self, tree: JoinTree, low: int = 0, high: int = 3) -> list[str]:
        columns = tree.columns()
        result = []
        for _ in range(self.rng.randint(low, high)):
            comparison = self.column_comparison(columns) if self.rng.random() < 0.15 else None
            predicate = comparison or self.predicate(self.rng.choice(columns))
            # NOT keeps the rows a predicate rejects, but not the ones it leaves NULL
            result.append(f"NOT ({predicate})" if self.rng.random() < 0.1 else predicate)
        return result

    def expression(self, column: Column, floats: bool = True) -> str:
        r, ref = self.rng, column.ref
        if r.random() < 0.5:
            return ref
        if floats and column.kind in ("key", "int", "small", "wide", "dec") and r.random() < 0.15:
            return self.float_value(ref)
        if r.random() < 0.15:
            return f"CASE WHEN {self.predicate(column)} THEN {ref} END"
        if r.random() < 0.05:
            # branches are tried in order: a row the first predicate takes never reaches the second
            otherwise = r.choice(["NULL", ref])
            return f"CASE WHEN {self.predicate(column)} THEN {ref} WHEN {self.predicate(column)} THEN {ref} ELSE {otherwise} END"
        if r.random() < 0.15:
            return self.null_handling(column)
        if column.kind in ("key", "int"):
            casts = [f"CAST({ref} AS INTEGER)", f"CAST({ref} % 30000 AS SMALLINT)", f"CAST({ref} AS HUGEINT) * 3"]
            if r.random() < 0.05:
                # overflows on the larger keys: off and the JIT must raise the same error
                casts.append(f"CAST({ref} AS INTEGER) * 1000")
            if r.random() < 0.05:
                # a divisor that is zero for some rows: off raises a division by zero, unless a filter removed them
                casts.append(f"{ref} // ({ref} % {r.randint(3, 7)})")
            # TPC-H integers are never negative: subtracting makes negative results, which 64-bit consumers of a
            # 32-bit result (sums, range checks) must see sign-extended
            return r.choice(
                [
                    f"{ref} % {r.randint(2, 50)}",
                    f"{ref} + {r.randint(1, 9)}",
                    f"({ref} * 3) % 1000",
                    f"CAST({ref} AS INTEGER) - {r.randint(10, 100000)}",
                    f"{ref} // {r.randint(2, 9)}",
                    f"(CAST({ref} AS INTEGER) - {r.randint(10, 100000)}) // {r.randint(2, 9)}",
                    f"-{ref}",
                    *casts,
                ]
            )
        if column.kind == "small":
            # the narrow type's own arithmetic overflows at its ends; off and the JIT must raise the same error
            return r.choice(
                [
                    f"{ref} + 1",
                    f"{ref} - 1",
                    f"{ref} % {r.randint(2, 9)}",
                    f"{ref} // {r.randint(2, 9)}",
                    f"CAST({ref} AS INTEGER) * {r.randint(2, 300)}",
                    f"CAST({ref} AS BIGINT) - {r.randint(1, 70000)}",
                    f"-CAST({ref} AS INTEGER)",
                ]
            )
        if column.kind == "wide":
            return r.choice(
                [
                    f"{ref} % {r.randint(2, 1000)}",
                    f"{ref} // {r.randint(2, 9)}",
                    f"{ref} + 1",
                    f"{ref} * 2",
                    f"CAST({ref} % 100000 AS INTEGER)",
                    f"CAST({ref} AS HUGEINT) - {r.randint(1, 1000)}",
                ]
            )
        if column.kind == "bool":
            return r.choice([f"NOT {ref}", f"CAST({ref} AS INTEGER)", f"CASE WHEN {ref} THEN 'y' ELSE 'n' END"])
        if column.kind == "ts":
            return r.choice(
                [
                    f"date_trunc('day', {ref})",
                    f"hour({ref})",
                    f"{ref} + INTERVAL 90 MINUTE",
                    f"epoch_ms({ref})",
                    f"date_diff('hour', TIMESTAMP '1992-01-01', {ref})",
                    f"CAST({ref} AS DATE)",
                ]
            )
        if column.kind == "dec":
            return r.choice(
                [f"{ref} * 2", f"{ref} + 1", f"CAST({ref} AS INTEGER)", f"CAST({ref} AS BIGINT)", f"-{ref}"]
            )
        if column.kind == "float":
            return r.choice([f"{ref} * 2", f"{ref} + 1", f"-{ref}", f"abs({ref})", f"{ref} / 4"])
        if column.kind == "date":
            # TPC-H dates are near day 8000 of the epoch: subtracting more reaches negative day counts
            return r.choice(
                [
                    f"year({ref})",
                    f"year({ref}) * 2 - {r.randint(3980, 3996)}",
                    f"year({ref}) - month({ref})",
                    f"month({ref})",
                    f"{ref} + 7",
                    f"{ref} - 9000",
                    f"({ref} - 9000) + {r.randint(1, 30)}",
                    f"date_diff('day', DATE '1992-01-01', {ref})",
                ]
            )
        return r.choice(
            [
                f"substr({ref}, 1, 3)",
                f"length({ref})",
                f"upper(substr({ref}, 1, 2))",
                f"concat(substr({ref}, 1, 2), '-')",
            ]
        )

    def boolean_expression(self, columns: list[Column]) -> str:
        """A predicate used as a value -- a projection, group key or aggregate argument. Its terms read several columns
        in an order that need not match the input's, so the slots a compiled predicate reads its sources through differ
        from the columns; AND, OR and NOT keep their three-valued results, which a NULL term leaves NULL unless another
        term decides them"""
        r = self.rng
        terms = [self.predicate(r.choice(columns)) for _ in range(r.randint(1, 3))]
        if r.random() < 0.15:
            terms.insert(r.randint(0, len(terms)), "NULL")
        combined = f" {r.choice(['AND', 'OR'])} ".join(f"({term})" for term in terms)
        return f"NOT ({combined})" if r.random() < 0.2 else f"({combined})"

    def value(self, columns: list[Column]) -> str:
        if self.rng.random() < 0.12:
            return self.boolean_expression(columns)
        return self.expression(self.rng.choice(columns))

    def float_value(self, ref: str) -> str:
        """A FLOAT or DOUBLE value, so groups, DISTINCT and joins see floating-point keys: DuckDB treats -0.0 as 0.0
        and every NaN as the same value, which neither the bits nor a C++ comparison do. The fingerprint hash
        normalizes both, so whichever representative a group keeps hashes the same"""
        r = self.rng
        modulus = r.randint(2, 7)
        return r.choice(
            [
                f"CAST({ref} AS DOUBLE)",
                f"CAST({ref} AS FLOAT)",
                f"CAST({ref} % {modulus} AS DOUBLE) / 2",
                f"{ref} / {modulus}",
                f"{ref} // {modulus} * 1.5",
                f"CASE {ref} % 4 WHEN 0 THEN -0.0::DOUBLE WHEN 1 THEN 0.0::DOUBLE WHEN 2 THEN 'nan'::DOUBLE "
                f"ELSE -('nan'::DOUBLE) END",
                f"CASE {ref} % 3 WHEN 0 THEN -0.0::FLOAT WHEN 1 THEN 'nan'::FLOAT ELSE CAST({ref} % {modulus} AS FLOAT) END",
            ]
        )

    def null_handling(self, column: Column) -> str:
        r, ref = self.rng, column.ref
        if column.kind in ("key", "int"):
            return r.choice([f"coalesce({ref}, -1)", f"nullif({ref} % 7, 0)"])
        if column.kind in ("small", "wide"):
            return r.choice([f"coalesce({ref}, 0)", f"nullif({ref} % 7, 0)"])
        if column.kind == "bool":
            return f"coalesce({ref}, false)"
        if column.kind == "ts":
            return f"coalesce({ref}, TIMESTAMP '1990-01-01 00:00:00')"
        if column.kind in ("dec", "float"):
            return r.choice([f"coalesce({ref}, 0)", f"nullif({ref}, 0)"])
        if column.kind == "date":
            return f"coalesce({ref}, DATE '1990-01-01')"
        return r.choice([f"coalesce({ref}, 'none')", f"nullif(substr({ref}, 1, 1), 'A')"])

    def double_sum(self, columns: list[Column]) -> str:
        """A DOUBLE sum of whole numbers, exact in any order: one of fractions rounds by its order"""
        r = self.rng
        integers = [c for c in columns if c.kind in ("key", "int", "small")]
        if not integers:
            return "count(*)"
        condition = f" FILTER (WHERE {self.predicate(r.choice(columns))})" if r.random() < 0.3 else ""
        return f"sum(CAST({r.choice(integers).ref} AS DOUBLE)){condition}"

    def aggregate(self, columns: list[Column]) -> str:
        r = self.rng
        numeric = [c for c in columns if c.kind in NUMERIC_KINDS]
        decimals = [c for c in columns if c.kind == "dec"]
        choice = r.randint(0, 6)
        if choice == 0 and r.random() < 0.3:
            # counts the rows the predicate does not leave NULL
            return f"count({self.boolean_expression(columns)})"
        if choice == 0 or not numeric:
            return "count(*)"
        if choice == 1:
            return f"sum({r.choice(numeric).ref})"
        if choice == 2 and len(decimals) >= 2:
            a, b = r.sample(decimals, 2)
            return f"sum({a.ref} * (1 - {b.ref}))"
        if choice == 3:
            return f"min({self.value(columns)})"
        if choice == 4:
            return f"max({self.value(columns)})"
        if choice == 5:
            return f"count(DISTINCT {self.value(columns)})"
        if r.random() < 0.3:
            return f"sum({r.choice(numeric).ref}) FILTER (WHERE {self.predicate(r.choice(columns))})"
        if r.random() < 0.2:
            return self.double_sum(columns)
        return f"sum({self.expression(r.choice(numeric), floats=False)})"

    def core_select(self, tree: JoinTree, shape: str, where: list[str]) -> tuple[str, int]:
        r, columns = self.rng, tree.columns()
        where_sql = f" WHERE {' AND '.join(where)}" if where else ""
        if shape == "agg":
            groups = [self.value(columns) for _ in range(r.randint(0, 5))]
            aggregates = [self.aggregate(columns) for _ in range(r.randint(1, 3))]
            group_sql = ""
            if groups:
                group_list = ", ".join(groups)
                grouping = r.choices(["plain", "rollup", "cube", "sets"], [17, 2, 1, 1])[0]
                if grouping == "rollup":
                    group_sql = f" GROUP BY ROLLUP ({group_list})"
                elif grouping == "cube" and len(groups) <= 3:
                    group_sql = f" GROUP BY CUBE ({group_list})"
                elif grouping == "sets":
                    group_sql = f" GROUP BY GROUPING SETS (({group_list}), ({groups[0]}), ())"
                else:
                    group_sql = f" GROUP BY {group_list}"
                if r.random() < 0.2:
                    group_sql += f" HAVING count(*) > {r.choice([1, 2, 5])}"
            sql = f"SELECT {', '.join(groups + aggregates)} FROM {tree.from_clause()}{where_sql}{group_sql}"
            if r.random() < 0.15:
                # every output column orders the rows, so the rows a LIMIT keeps are determined
                sql += f" ORDER BY ALL LIMIT {r.choice([1, 10, 100])}"
            return sql, len(groups) + len(aggregates)
        if shape == "window":
            # a frame-less window aggregate over a partition does not depend on the order of the partition's rows
            numeric = [c for c in columns if c.kind in NUMERIC_KINDS]
            expressions = [self.expression(r.choice(columns)) for _ in range(r.randint(1, 3))]
            window = r.choice(["count(*)", f"sum({r.choice(numeric).ref})", f"max({r.choice(numeric).ref})"])
            over = f"PARTITION BY {expressions[0]}"
            if r.random() < 0.4:
                # ordered: the default frame ends at the current row's last peer, so ties get one value
                window = r.choice([window, "rank()", "dense_rank()"])
                over += f" ORDER BY {expressions[-1]}"
            sql = f"SELECT {', '.join(expressions)}, {window} OVER ({over}) FROM {tree.from_clause()}{where_sql}"
            return sql, len(expressions) + 1
        expressions = [self.value(columns) for _ in range(r.randint(1, 4))]
        distinct = "DISTINCT " if shape == "distinct" else ""
        sql = f"SELECT {distinct}{', '.join(expressions)} FROM {tree.from_clause()}{where_sql}"
        if shape == "topn":
            order = ", ".join(str(i + 1) for i in range(len(expressions)))
            sql += f" ORDER BY {order} LIMIT {r.choice([1, 10, 100, 5000])}"
        return sql, len(expressions)

    def subquery_predicate(self, tree: JoinTree) -> str:
        r = self.rng
        keys = [c for c in tree.columns() if c.kind == "key"]
        column = r.choice(keys)
        inner = self.join_tree(max_hops=1)
        inner_keys = [c for c in inner.columns() if c.kind == "key"]
        inner_key = r.choice(inner_keys)
        inner_where = self.predicates(inner, 1, 2)
        negate = "NOT " if r.random() < 0.3 else ""
        choice = r.randint(0, 4)
        if choice <= 1:
            return (
                f"{column.ref} {negate}IN (SELECT {inner_key.ref} FROM {inner.from_clause()} "
                f"WHERE {' AND '.join(inner_where)})"
            )
        if choice == 2:
            other_column, other_inner_key = r.choice(keys), r.choice(inner_keys)
            if negate:
                # NOT IN over several columns compares every pair of rows: a subquery of whole tables runs for minutes
                inner_where.append(f"{inner_key.ref} % 101 = 3")
            return (
                f"({column.ref}, {other_column.ref}) {negate}IN (SELECT {inner_key.ref}, {other_inner_key.ref} "
                f"FROM {inner.from_clause()} WHERE {' AND '.join(inner_where)})"
            )
        if choice == 3:
            # a correlated count: a group that finds no rows counts zero
            return (
                f"(SELECT count(*) FROM {inner.from_clause()} WHERE {inner_key.ref} = {column.ref} "
                f"AND {' AND '.join(inner_where)}) {r.choice(['=', '>', '<'])} {r.choice([0, 1, 3])}"
            )
        return (
            f"{negate}EXISTS (SELECT 1 FROM {inner.from_clause()} WHERE {inner_key.ref} = {column.ref} "
            f"AND {' AND '.join(inner_where)})"
        )

    def query(self) -> str:
        r = self.rng
        self.alias_counter = 0
        tree = self.join_tree()
        where = self.predicates(tree)
        if r.random() < 0.2:
            where.append(self.subquery_predicate(tree))
        family = r.choice(
            ["plain", "plain", "plain", "cte", "cte", "union", "setop", "ordered", "ctas", "flat", "flat", "grouped"]
        )
        if family in ("ordered", "ctas"):
            return self.ordered_query(family)
        if family == "flat":
            return self.flat_query()
        if family == "grouped":
            return self.grouped_query()
        if family == "plain":
            sql, width = self.core_select(
                tree, r.choice(["agg", "agg", "distinct", "project", "topn", "window"]), where
            )
            return fingerprint(sql, width)
        if family == "setop":
            sql, width = self.core_select(tree, "project", where)
            other_where = self.predicates(tree, 1, 2)
            other = sql.split(" WHERE ")[0] + f" WHERE {' AND '.join(other_where)}"
            operation = r.choice(["UNION", "INTERSECT", "EXCEPT", "INTERSECT ALL", "EXCEPT ALL"])
            return fingerprint(f"{sql} {operation} {other}", width)
        if family == "union":
            sql, width = self.core_select(tree, "project", where)
            other_where = self.predicates(tree, 1, 2)
            other = sql.split(" WHERE ")[0] + f" WHERE {' AND '.join(other_where)}"
            columns = ", ".join(f"c{i}" for i in range(width))
            union = f"SELECT {columns}, count(*) FROM ({sql} UNION ALL {other}) AS u({columns}) GROUP BY {columns}"
            return fingerprint(union, width + 1)
        # a materialized CTE: one consumer is fed by the producer's pushes, two consumers read a buffer
        sql, width = self.core_select(tree, "project", where)
        columns = ", ".join(f"c{i}" for i in range(width))
        cte = f"WITH c({columns}) AS MATERIALIZED ({sql}) "
        consumer = r.randint(0, 4)
        if consumer == 0:
            body = f"SELECT c0, count(*) FROM c GROUP BY c0"
            return cte + fingerprint(body, 2)
        if consumer == 1:
            body = f"SELECT count(*) FROM (SELECT * FROM c LIMIT {r.choice([1, 5, 1000])})"
            return cte + fingerprint(body, 1)
        if consumer == 2:
            body = f"SELECT {columns} FROM c ORDER BY {', '.join(str(i + 1) for i in range(width))} LIMIT 50"
            return cte + fingerprint(body, width)
        if consumer == 3:
            body = f"SELECT {columns} FROM c UNION ALL SELECT {columns} FROM c WHERE c0 IS NOT NULL"
            return cte + fingerprint(body, width)
        body = f"SELECT count(*), count(DISTINCT c0) FROM c WHERE c0 IN (SELECT c0 FROM c)"
        return cte + fingerprint(body, 2)

    def flat_query(self) -> str:
        """Filtered aggregates over an in-memory copy of one table. Its columns are not compressed, so a scan returns
        flat vectors: the batches the kernels' packed loops and their loops without a branch take, which a scan of the
        stored tables' dictionaries and selections seldom reaches."""
        r = self.rng
        self.alias_counter = 0
        table = r.choice(["lineitem", "orders", "orders", "customer", "part", "partsupp"])
        tree = JoinTree([(self.alias(), table)])
        columns = tree.columns()
        numeric = [c for c in columns if c.kind in NUMERIC_KINDS]

        def aggregate() -> str:
            choice = r.randint(0, 6)
            if choice == 0:
                return "count(*)"
            if choice == 6:
                return self.double_sum(columns)
            if choice == 1:
                return f"sum({r.choice(numeric).ref})"
            if choice == 2:
                return f"count({r.choice(columns).ref})"
            if choice == 3:
                return f"sum({r.choice(numeric).ref}) FILTER (WHERE {self.predicate(r.choice(columns))})"
            if choice == 4:
                return f"sum({self.expression(r.choice(numeric), floats=False)})"
            return self.aggregate(columns)

        aggregates = [aggregate() for _ in range(r.randint(1, 3))]
        groups = [r.choice(columns).ref] if r.random() < 0.25 else []
        # a predicate that is TRUE where it would be NULL: the rows with NULLs reach the aggregates
        where = [f"coalesce({p}, true)" if r.random() < 0.25 else p for p in self.predicates(tree, 1, 3)]
        group_sql = f" GROUP BY {groups[0]}" if groups else ""
        sql = (
            f"SELECT {', '.join(groups + aggregates)} FROM {tree.from_clause()} "
            f"WHERE {' AND '.join(where)}{group_sql}"
        )
        flat = sql.replace(f" FROM {tree.from_clause()} ", f" FROM memory.main.flat {tree.tables[0][0]} ", 1)
        if flat == sql:
            raise RuntimeError(f"the flat query does not scan {table}: {sql}")
        return (
            f"CREATE OR REPLACE TABLE memory.main.flat AS SELECT * FROM {table};\n"
            f"{fingerprint(flat, len(groups) + len(aggregates))}"
        )

    def grouped_query(self) -> str:
        """Conditional counts and sums per long string: groups no perfect hash holds, whose updates the grouped kernel
        generates only where every aggregate is one it knows, which aggregates picked from all of them seldom are"""
        r = self.rng
        self.alias_counter = 0
        table = r.choice(list(LONG_STRING_KEYS))
        tree = JoinTree([(self.alias(), table)])
        columns = tree.columns()
        numeric = [c for c in columns if c.kind in ("key", "int", "small", "dec")]
        shared = self.predicate(r.choice(columns))

        def aggregate() -> str:
            value = r.choice(numeric).ref
            if r.random() < 0.2:
                value = self.expression(r.choice(numeric), floats=False)
            condition = shared if r.random() < 0.7 else self.predicate(r.choice(columns))
            return r.choice(
                [
                    "count(*)",
                    f"count({r.choice(columns).ref})",
                    f"sum({value})",
                    f"count({value}) FILTER (WHERE {condition})",
                    f"sum({value}) FILTER (WHERE {condition})",
                    f"sum({value}) FILTER (WHERE {condition})",
                    f"sum(CASE WHEN {condition} THEN {value} END)",
                ]
            )

        aggregates = [aggregate() for _ in range(r.randint(1, 4))]
        key = f"{tree.tables[0][0]}.{r.choice(LONG_STRING_KEYS[table])}"
        where = self.predicates(tree, 0, 1)
        where_sql = f" WHERE {' AND '.join(where)}" if where else ""
        sql = f"SELECT {', '.join([key] + aggregates)} FROM {tree.from_clause()}{where_sql} GROUP BY {key}"
        return fingerprint(sql, 1 + len(aggregates))

    def ordered_query(self, family: str) -> str:
        """Insertion order is only defined for a single scanned table (a probe row's matches come in hash-chain order
        even without the JIT), so the order-sensitive families scan one table: a filtered stream compared row by row,
        or a CTAS whose fingerprint includes rowid."""
        r = self.rng
        self.alias_counter = 0
        table = r.choice(["lineitem", "lineitem", "orders", "partsupp", "customer", "part"])
        tree = JoinTree([(self.alias(), table)])
        columns = tree.columns()
        self.mark_in_lists = False
        expressions = [self.expression(r.choice(columns)) for _ in range(r.randint(1, 4))]
        select = ", ".join(f"{e} AS c{i}" for i, e in enumerate(expressions))
        where = self.predicates(tree, 0, 2)
        self.mark_in_lists = True
        if family == "ordered":
            key = next(c for c in columns if c.kind == "key")
            where.append(f"{key.ref} % {r.randint(97, 1009)} = {r.randint(0, 3)}")
            return f"SELECT {select} FROM {tree.from_clause()} WHERE {' AND '.join(where)}"
        where_sql = f" WHERE {' AND '.join(where)}" if where else ""
        columns_sql = ", ".join(f"c{i}" for i in range(len(expressions)))
        return (
            f"CREATE OR REPLACE TABLE memory.main.r AS SELECT {select} FROM {tree.from_clause()}{where_sql};\n"
            f"SELECT count(*) AS n, sum(hash(rowid, {columns_sql})) AS h FROM memory.main.r"
        )


def column_holds_nulls(column: str, seed: int) -> bool:
    """Whether the database puts NULLs in the column: about half the columns, picked by name and seed"""
    return zlib.crc32(f"{seed}:{column}".encode()) % 2 == 0


def database_sql(scale_factor: float, seed: int) -> str:
    statements = [f"CALL dbgen(sf={scale_factor});"]
    for table, columns in DERIVED_COLUMNS.items():
        derived = ", ".join(f"{expression} AS {column}" for column, expression in columns.items())
        statements.append(f"CREATE OR REPLACE TABLE {table} AS SELECT *, {derived} FROM {table};")
    for table, columns in SCHEMA.items():
        replacements = ", ".join(
            f"CASE WHEN hash(rowid, '{column}') % {NULL_EVERY} = 0 THEN NULL ELSE {column} END AS {column}"
            for column in columns
            if column_holds_nulls(column, seed)
        )
        if replacements:
            statements.append(f"CREATE OR REPLACE TABLE {table} AS SELECT * REPLACE ({replacements}) FROM {table};")
    return "\n".join(statements)


def fingerprint(sql: str, width: int) -> str:
    columns = ", ".join(f"f{i}" for i in range(width))
    return f"SELECT count(*) AS n, sum(hash({columns})) AS h FROM ({sql}) AS q({columns})"


@dataclass
class RunResult:
    returncode: int
    output: str
    seconds: float
    # the generated loops the query's rows ran on, when the run asked for them
    loops: frozenset[str] = frozenset()


LOOPS_MARKER = "--jit-loop-versions--"
# a traced run names each generated loop that ran in its runtime paths
LOOPS_SETTINGS = "SET jit_trace_runtime=true;\nSET jit_event_log_size=1000;\n"
LOOPS_SQL = (
    f".print {LOOPS_MARKER}\n"
    "SELECT DISTINCT split_part(path, '=', 1) FROM (SELECT unnest(string_split(jit_runtime_path_counts, ';')) AS path "
    "FROM duckdb_jit_events() WHERE phase = 'runtime') WHERE path LIKE 'loop.%';\n"
)


def run_query(
    duckdb: Path, database: Path, settings: str, threads: int, sql: str, timeout: int, loops: bool = False
) -> RunResult:
    # an in-memory session reads the database through a read-only attachment, so a CTAS can write to memory
    script = (
        f"ATTACH '{database}' AS tpch (READ_ONLY);\nUSE tpch;\nSET threads={threads};\n{settings}\n"
        f"{LOOPS_SETTINGS if loops else ''}.mode csv\n{sql};\n{LOOPS_SQL if loops else ''}"
    )
    start = time.monotonic()
    try:
        result = subprocess.run(
            [str(duckdb)],
            input=script,
            capture_output=True,
            text=True,
            timeout=timeout,
            env=duckdb_shell_environment(),
        )
        output, _, listed = result.stdout.partition(f"{LOOPS_MARKER}\n")
        names = frozenset(line.strip() for line in listed.splitlines() if line.startswith("loop."))
        return RunResult(result.returncode, (output + result.stderr).strip(), time.monotonic() - start, names)
    except subprocess.TimeoutExpired:
        return RunResult(-1, "TIMEOUT", time.monotonic() - start)


def error_signature(output: str) -> str | None:
    """The class of the first error (Out of Range Error, Conversion Error, ...). The rest of the message may name the
    row that tripped it first, which depends on the schedule, and the generated code words some messages differently;
    what must match is that both runs fail, and how."""
    for line in output.splitlines():
        if "Error:" in line:
            return line.split("Error:", 1)[0].strip() + " Error"
    return None


def execution_failure(run: RunResult) -> str | None:
    if run.output == "TIMEOUT":
        return "timeout"
    if "INTERNAL Error" in run.output or "FATAL" in run.output or run.returncode < 0:
        return "crash"
    if "Out of Memory Error" in run.output:
        return "oom"
    if run.returncode != 0 and error_signature(run.output) is None:
        return "process_error"
    return None


def classify(off: RunResult, run: RunResult) -> str:
    failure = execution_failure(run)
    if failure:
        return failure
    off_error = error_signature(off.output)
    if off_error is not None:
        # a query off rejects must fail the same way with the JIT; succeeding means a check was skipped
        run_error = error_signature(run.output)
        if run_error == off_error:
            return "ok"
        return "error" if run_error is not None else "mismatch"
    if run.returncode != off.returncode:
        return "error"
    if run.output != off.output:
        return "error" if "Error" in run.output else "mismatch"
    return "ok"


def output_excerpt(output: str) -> str:
    return next((line for line in output.splitlines() if "Error" in line), output[-600:])


def check(args: argparse.Namespace, index: int, sql: str, threads: int) -> dict:
    off = run_query(args.duckdb, args.database, args.settings + CONFIGS["off"], threads, sql, args.timeout)
    record = {"index": index, "threads": threads, "sql": sql, "off": output_excerpt(off.output), "results": {}}
    failure = execution_failure(off)
    if failure:
        record["reference_failure"] = failure
        record["off_returncode"] = off.returncode
        return record
    for name in ("default", "forced"):
        # the forced run reports its loops; the default one runs as a user's query does, untraced
        run = run_query(
            args.duckdb, args.database, args.settings + CONFIGS[name], threads, sql, args.timeout, name == "forced"
        )
        verdict = classify(off, run)
        record["results"][name] = verdict
        record["loops"] = sorted(set(record.get("loops", [])) | run.loops)
        if verdict != "ok":
            record.setdefault("outputs", {})[name] = output_excerpt(run.output)
    return record


def literal_variant(rng: random.Random, sql: str) -> str:
    """The query with up to two of its integer literals moved. Arguments of types and functions, and the ordinals of an
    ORDER BY, which give a LIMIT its total order, stay."""
    literals = [
        match
        for match in re.finditer(r"'[^']*'|(?<![\w.(])(\d+)(?![\w.)])", sql)
        if match.group(1) and not re.search(r"ORDER BY[\d, ]*$", sql[: match.start()])
    ]
    for match in sorted(rng.sample(literals, min(len(literals), 2)), key=lambda match: -match.start()):
        value = max(0, int(match.group()) + rng.choice([-1, 1, 3]))
        sql = sql[: match.start()] + str(value) + sql[match.end() :]
    return sql


def session_queries(rng: random.Random, generator: QueryGenerator) -> list[str]:
    queries = []
    for _ in range(SESSION_QUERIES):
        sql = generator.query()
        queries += [sql, *(literal_variant(rng, sql) for _ in range(SESSION_VARIANTS)), sql]
    return queries


def run_session(
    duckdb: Path, database: Path, settings: str, threads: int, queries: list[str], timeout: int
) -> list[RunResult]:
    """One result for each query of the session; the queries after a crash report the crash"""
    script = f"ATTACH '{database}' AS tpch (READ_ONLY);\nUSE tpch;\nSET threads={threads};\n{settings}\n.mode csv\n"
    script += "".join(f".print {SESSION_MARKER}\n{sql};\n" for sql in queries)
    start = time.monotonic()
    try:
        result = subprocess.run(
            [str(duckdb)],
            input=script,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            timeout=timeout,
            env=duckdb_shell_environment(),
        )
    except subprocess.TimeoutExpired:
        return [RunResult(-1, "TIMEOUT", time.monotonic() - start)] * len(queries)
    seconds = time.monotonic() - start
    setup, *outputs = result.stdout.split(f"{SESSION_MARKER}\n")
    if setup.strip():
        raise RuntimeError(f"the session's setup failed: {setup.strip()}")
    runs = [RunResult(1 if error_signature(output) else 0, output.strip(), seconds) for output in outputs]
    if result.returncode < 0:
        # a signal ended the process in its last query
        died = max(len(runs) - 1, 0)
        runs[died:] = [RunResult(result.returncode, run.output, seconds) for run in runs[died:]]
    missing = len(queries) - len(runs)
    return runs + [RunResult(min(result.returncode, -1), "the session ended before this query", seconds)] * missing


def check_session(args: argparse.Namespace, index: int, queries: list[str], threads: int) -> dict:
    """The record of the session, naming the first query with a finding"""
    record = {"index": index, "threads": threads, "session": queries, "results": {}, "first_findings": {}}
    off = run_session(args.duckdb, args.database, args.settings + CONFIGS["off"], threads, queries, args.timeout)
    for sql, run in zip(queries, off):
        if failure := execution_failure(run):
            record.update(sql=sql, off=output_excerpt(run.output), reference_failure=failure)
            return record
    for name in ("default", "forced"):
        runs = run_session(args.duckdb, args.database, args.settings + CONFIGS[name], threads, queries, args.timeout)
        record["results"][name] = "ok"
        for sql, reference, run in zip(queries, off, runs):
            verdict = classify(reference, run)
            if verdict != "ok":
                record["results"][name] = verdict
                record["first_findings"][name] = {
                    "sql": sql,
                    "off": output_excerpt(reference.output),
                    "output": output_excerpt(run.output),
                }
                break
    return record


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--duckdb", type=Path, default=ROOT / "build" / "reldebug" / "duckdb")
    parser.add_argument("--scale-factor", type=float, default=0.1, help="TPC-H scale factor of the database")
    parser.add_argument("--queries", type=int, default=200)
    parser.add_argument("--sessions", type=int, default=0, help="sessions to run besides the single queries")
    parser.add_argument("--seed", type=int, default=1)
    parser.add_argument("--threads", type=int, default=4)
    parser.add_argument("--workers", type=int, default=3)
    parser.add_argument("--timeout", type=int, default=120)
    parser.add_argument("--report", type=Path, help="JSON coverage summary and every non-ok query")
    parser.add_argument(
        "--settings",
        default="",
        help="SQL every run executes first, e.g. \"SET memory_limit='300MB';\" to make it spill",
    )
    parser.add_argument("--replay", type=Path, help="re-check an earlier report's queries at one and --threads threads")
    args = parser.parse_args(argv)
    for name in ("scale_factor", "queries", "threads", "workers", "timeout"):
        if getattr(args, name) <= 0:
            parser.error(f"--{name} must be positive")

    if args.replay:
        earlier = json.loads(args.replay.read_text(encoding="utf-8"))
        jobs = [
            (
                (check_session, record["index"], record["session"], threads)
                if "session" in record
                else (check, record["index"], record["sql"], threads)
            )
            for record in earlier["records"]
            for threads in dict.fromkeys((1, args.threads))
        ]
    else:
        generator = QueryGenerator(args.seed)
        jobs = [
            (check, index, generator.query(), 1 if index % 4 == 0 else args.threads) for index in range(args.queries)
        ]
        rng = random.Random(args.seed)
        jobs += [
            (
                check_session,
                args.queries + index,
                session_queries(rng, generator),
                1 if index % 4 == 0 else args.threads,
            )
            for index in range(args.sessions)
        ]
    if not jobs:
        parser.error("replay contains no queries")
    records = []
    summary = {"attempted": 0, "compared": 0, "inconclusive": 0, "findings": 0}
    loops: Counter = Counter()
    with (
        tempfile.TemporaryDirectory(prefix="duckdb_jit_fuzz_") as directory,
        concurrent.futures.ThreadPoolExecutor(max_workers=args.workers) as pool,
    ):
        args.database = Path(directory) / "tpch.duckdb"
        create_database(args.duckdb, args.database, database_sql(args.scale_factor, args.seed))
        futures = [pool.submit(run, args, *job) for run, *job in jobs]
        for future in concurrent.futures.as_completed(futures):
            record = future.result()
            summary["attempted"] += 1
            loops.update(record.get("loops", []))
            incomplete = bool(record.get("reference_failure")) or any(
                verdict in ("oom", "timeout", "crash", "process_error") for verdict in record["results"].values()
            )
            summary["inconclusive"] += incomplete
            summary["compared"] += not incomplete
            bad = {name: verdict for name, verdict in record["results"].items() if verdict not in ("ok", "oom")}
            summary["findings"] += bool(bad)
            if bad or incomplete:
                records.append(record)
                reason = record.get("reference_failure") or record["results"]
                print(
                    f"[{summary['attempted']}/{len(jobs)}] q{record['index']} t{record['threads']} {reason}", flush=True
                )
    records.sort(key=lambda record: (record["index"], record["threads"]))
    print(
        f"attempted {summary['attempted']} queries and sessions, compared {summary['compared']}, "
        f"{summary['inconclusive']} inconclusive, {summary['findings']} with findings"
    )
    # the queries that ran each generated loop: a loop no query reached was not tested
    print(f"generated loops reached: {len(loops)}")
    for name, queries in sorted(loops.items()):
        print(f"  {name} {queries}")
    if args.report:
        report = {"summary": summary, "loops": dict(sorted(loops.items())), "records": records}
        args.report.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    return 1 if summary["findings"] else 2 if summary["inconclusive"] else 0


if __name__ == "__main__":
    sys.exit(main())
