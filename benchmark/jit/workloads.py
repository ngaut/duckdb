#!/usr/bin/env python3
#
# The workloads of the JIT performance gate and their checked-in thresholds.
#
# A workload is one query. Per thread count it is qualified for, `floor` is the least speedup of the JIT over the
# native engine, measured as the native engine's cycles over the JIT's, `ceiling` the most instructions the JIT may
# retire and `compiled` whether the JIT compiles a region for it. A workload with `setup_sql` reads the tables
# that SQL creates; workloads that share a fixture use the same SQL.

from __future__ import annotations

from pathlib import Path

GROUPED_SELECTIVE_MULTI_AGGREGATE_SETUP_SQL = (
    "CREATE OR REPLACE TABLE __jit_generic_selective_groups("
    "group_flag VARCHAR NOT NULL, group_status VARCHAR NOT NULL, event_date DATE NOT NULL, "
    "quantity DECIMAL(15,2) NOT NULL, price DECIMAL(15,2) NOT NULL, "
    "discount DECIMAL(15,2) NOT NULL, tax DECIMAL(15,2) NOT NULL); "
    "INSERT INTO __jit_generic_selective_groups "
    "SELECT CASE i % 3 WHEN 0 THEN 'A' WHEN 1 THEN 'N' ELSE 'R' END, "
    "CASE i % 2 WHEN 0 THEN 'F' ELSE 'O' END, "
    "DATE '2024-01-01' + CASE i % 12 "
    "WHEN 8 THEN 4 WHEN 9 THEN 5 WHEN 10 THEN 0 WHEN 11 THEN 1 "
    "ELSE CAST(i % 12 AS INTEGER) END, "
    "CAST(1 + i % 50 AS DECIMAL(15,2)), CAST(100 + i % 1000 AS DECIMAL(15,2)), "
    "CAST(i % 10 AS DECIMAL(15,2)), CAST(i % 8 AS DECIMAL(15,2)) "
    "FROM range(8000000) tbl(i);"
)

GROUPED_SORTED_RUNS_SETUP_SQL = (
    "CREATE OR REPLACE TABLE __jit_generic_sorted_runs AS "
    "SELECT ((i // 3) - 500000)::BIGINT AS group_id, "
    "((i // 3) * 3 - 1500000)::BIGINT AS sparse_group_id, "
    "500000::BIGINT AS group_offset, (i % 97)::INTEGER AS value, "
    "CASE WHEN i % 11 = 0 THEN NULL ELSE (i % 97)::INTEGER END AS nullable_value "
    "FROM range(6000000) tbl(i);"
)

# A probe side whose keys come in no order and find a build row for some rows only, which no branch predicts
OUTER_JOIN_SETUP_SQL = (
    "CREATE OR REPLACE TABLE __jit_generic_outer_fact AS "
    "SELECT (hash(i) % 62500)::BIGINT * 1000003 AS fk, (i % 100)::INTEGER AS v FROM range(4000000) tbl(i); "
    "CREATE OR REPLACE TABLE __jit_generic_outer_dim AS "
    "SELECT i::BIGINT * 1000003 AS fk, (hash(i * 31) % 13)::INTEGER AS cat FROM range(62500) tbl(i);"
)

# A dense key with NULLs that repeats in runs and that storage encodes
GROUPED_ENCODED_DENSE_RUNS_SETUP_SQL = (
    "CREATE OR REPLACE TABLE __jit_generic_encoded_dense_runs AS "
    "SELECT CASE WHEN (i // 64) % 11 = 0 THEN NULL ELSE (i // 64)::INTEGER END AS key, "
    "(i % 100)::INTEGER AS value FROM range(4000000) tbl(i);"
)

# Keys that repeat in runs and that storage encodes: a scan hands their rows over as a dictionary
GROUPED_ENCODED_RUNS_SETUP_SQL = (
    "CREATE OR REPLACE TABLE __jit_generic_encoded_runs AS "
    "SELECT (i // 64)::HUGEINT * 100000000000000000007 AS wide_key, 'key_' || (i // 64) AS string_key, "
    "(i % 100)::INTEGER AS value FROM range(4000000) tbl(i);"
)

GROUPED_WIDE_SORTED_RUN_LANE_COUNT = 16
GROUPED_WIDE_SORTED_RUN_INNER_AGGREGATES = ", ".join(
    f"sum(value * {lane_idx + 1}) AS lane_{lane_idx}" for lane_idx in range(GROUPED_WIDE_SORTED_RUN_LANE_COUNT)
)
GROUPED_WIDE_SORTED_RUN_OUTER_AGGREGATES = ", ".join(
    f"sum(lane_{lane_idx}) AS lane_{lane_idx}" for lane_idx in range(GROUPED_WIDE_SORTED_RUN_LANE_COUNT)
)

JOIN_STRING_COMPLEMENTARY_SETUP_SQL = (
    "CREATE OR REPLACE TABLE __jit_generic_orders AS "
    "SELECT i::BIGINT AS order_id, "
    "CASE i % 5 WHEN 0 THEN '1-URGENT' WHEN 1 THEN '2-HIGH' "
    "WHEN 2 THEN '3-MEDIUM' ELSE '4-NOT SPECIFIED' END AS priority "
    "FROM range(1500000) tbl(i); "
    "CREATE OR REPLACE TABLE __jit_generic_shipments AS "
    "SELECT (i % 1500000)::BIGINT AS order_id, "
    "CASE i % 3 WHEN 0 THEN 'MAIL' WHEN 1 THEN 'SHIP' ELSE 'RAIL' END AS ship_mode, "
    "'group-' || CAST(14000042 + i % 9 AS VARCHAR) AS route_group "
    "FROM range(6000000) tbl(i);"
)


# strings no dictionary brings, as a TEMP table holds them, matching at random beside NULLs
FLAT_STRING_SETUP_SQL = (
    "CREATE OR REPLACE TABLE __jit_generic_flat_string("
    "id BIGINT NOT NULL, quantity INTEGER NOT NULL, status VARCHAR USING COMPRESSION uncompressed); "
    "INSERT INTO __jit_generic_flat_string "
    "SELECT i, (hash(i) % 100)::INTEGER, "
    "[NULL, 'MAIL', 'SHIP', 'TRUCK', 'a string longer than twelve bytes', 'RAIL', 'AIR', 'REG AIR', 'FOB']"
    "[1 + (hash(i * 5) % 9)::INTEGER] "
    "FROM range(4000000) tbl(i);"
)

GENERIC_WORKLOADS = (
    {
        "name": "range_expr",
        "sql": "SELECT sum(i * 31 + (i % 97)) AS value FROM range(50000000) tbl(i)",
        "floor": {1: 3.39, 4: 3.40},
        "ceiling": {1: 1_631_200_000, 4: 1_631_000_000},
        "compiled": {1: True, 4: True},
    },
    {
        "name": "range_filter",
        "sql": "SELECT sum(i * 31 + (i % 97)) AS value FROM range(50000000) tbl(i) WHERE i % 7 = 3",
        "floor": {1: 2.68, 4: 2.66},
        "ceiling": {1: 973_700_000, 4: 974_500_000},
        "compiled": {1: True, 4: True},
    },
    {
        "name": "range_case",
        "sql": (
            "SELECT sum(CASE WHEN i % 11 < 3 THEN i * 31 + i % 97 "
            "ELSE i * 7 - i % 29 END) AS value FROM range(50000000) tbl(i)"
        ),
        "floor": {1: 4.16, 4: 4.19},
        "ceiling": {1: 2_242_500_000, 4: 2_242_900_000},
        "compiled": {1: True, 4: True},
    },
    {
        "name": "range_multi_aggregate",
        "sql": (
            "SELECT sum(i * 31 + i % 97) AS total, "
            "sum(CASE WHEN i % 7 = 3 THEN i ELSE 0 END) AS selected, "
            "count(*) AS row_count FROM range(50000000) tbl(i)"
        ),
        "floor": {1: 3.48, 4: 3.46},
        "ceiling": {1: 2_526_900_000, 4: 2_522_800_000},
        "compiled": {1: True, 4: True},
    },
    {
        "name": "join_range",
        "sql": (
            "SELECT sum(a.i * b.i) AS value FROM range(2000000) a(i) "
            "JOIN range(2000000) b(i) ON a.i = b.i WHERE a.i % 7 = 3"
        ),
        "floor": {1: 1.10, 4: 1.11},
        "ceiling": {1: 170_500_000, 4: 175_500_000},
        "compiled": {1: True, 4: True},
    },
    {
        "name": "scan_expr",
        "setup_sql": "CREATE OR REPLACE TABLE __jit_generic_input AS SELECT i FROM range(20000000) tbl(i);",
        "sql": "SELECT sum(i * 31 + (i % 97)) AS value FROM __jit_generic_input",
        "floor": {1: 1.36, 4: 1.40},
        "ceiling": {1: 501_300_000, 4: 502_900_000},
        "compiled": {1: True, 4: True},
    },
    {
        "name": "grouped_scan",
        "setup_sql": "CREATE OR REPLACE TABLE __jit_generic_input AS SELECT i FROM range(20000000) tbl(i);",
        "sql": "SELECT i % 1000 AS key, sum(i * 31) AS value FROM __jit_generic_input GROUP BY key ORDER BY key",
        "floor": {1: 2.06, 4: 2.09},
        "ceiling": {1: 724_600_000, 4: 727_000_000},
        "compiled": {1: True, 4: True},
    },
    {
        "name": "scan_filter",
        "setup_sql": "CREATE OR REPLACE TABLE __jit_generic_input AS SELECT i FROM range(40000000) tbl(i);",
        "sql": "SELECT sum(i * 31 + (i % 97)) AS value FROM __jit_generic_input WHERE i % 7 = 3",
        # The source contract owns this exception-free modulo predicate, so the
        # filter runs fused with the aggregate instead of as a vectorized filter.
        "floor": {1: 2.24, 4: 2.29},
        "ceiling": {1: 744_300_000, 4: 745_500_000},
        "compiled": {1: True, 4: True},
    },
    {
        "name": "scan_mixed_numeric_string_filter",
        "setup_sql": (
            "CREATE OR REPLACE TABLE __jit_generic_mixed_filter("
            "id BIGINT NOT NULL, event_date DATE NOT NULL, amount INTEGER NOT NULL, status VARCHAR); "
            "INSERT INTO __jit_generic_mixed_filter "
            "SELECT i, DATE '2024-01-01' + CAST(i % 730 AS INTEGER), CAST(i % 1000 AS INTEGER), "
            "CASE WHEN i % 29 = 0 THEN NULL WHEN i % 7 = 0 THEN 'ACTIVE' "
            "WHEN i % 11 = 0 THEN 'PENDING' ELSE 'ARCHIVED' END "
            "FROM range(8000000) tbl(i);"
        ),
        "sql": (
            "SELECT sum(id * 31 + amount) AS value FROM __jit_generic_mixed_filter "
            "WHERE event_date >= DATE '2024-04-01' AND event_date < DATE '2024-10-01' "
            "AND amount >= 200 AND status IN ('ACTIVE', 'PENDING')"
        ),
        "floor": {1: 1.32, 4: 1.35},
        "ceiling": {1: 193_900_000, 4: 196_900_000},
        "compiled": {1: True, 4: True},
    },
    {
        "name": "join_double_condition",
        "setup_sql": (
            "CREATE OR REPLACE TABLE __jit_generic_double_condition_probe AS "
            "SELECT (hash(i) % 50000)::BIGINT AS id, (i % 997)::DOUBLE / 7 AS d, (i % 1000)::INTEGER AS v "
            "FROM range(3000000) tbl(i); "
            "CREATE OR REPLACE TABLE __jit_generic_double_condition_build AS "
            "SELECT i::BIGINT AS id, (hash(i) % 997)::DOUBLE / 7 AS d FROM range(50000) tbl(i);"
        ),
        "sql": (
            "SELECT count(*), sum(v) FROM __jit_generic_double_condition_probe f "
            "JOIN __jit_generic_double_condition_build b ON f.id = b.id AND f.d < b.d"
        ),
        "floor": {1: 1.63, 4: 1.58},
        "ceiling": {1: 231_300_000, 4: 235_400_000},
        "compiled": {1: True, 4: True},
    },
    {
        "name": "join_half_matching_large_build",
        "setup_sql": (
            "CREATE OR REPLACE TABLE __jit_generic_large_build AS "
            "SELECT i::BIGINT AS id, (hash(i) % 1000)::INTEGER AS a, (i % 997)::INTEGER AS v FROM range(3000000) tbl(i); "
            "CREATE OR REPLACE TABLE __jit_generic_large_probe AS "
            "SELECT (hash(i * 17) % 3000000)::BIGINT AS id, i::BIGINT AS p FROM range(3000000) tbl(i);"
        ),
        "sql": (
            "SELECT sum(p), sum(v) FROM __jit_generic_large_probe "
            "JOIN (SELECT id, v FROM __jit_generic_large_build WHERE a < 600) USING (id)"
        ),
        "floor": {1: 1.00, 4: 1.00},
        "ceiling": {1: 666_200_000, 4: 687_600_000},
        "compiled": {1: True, 4: True},
    },
    {
        "name": "scan_flat_string_in_list",
        "setup_sql": FLAT_STRING_SETUP_SQL,
        "sql": (
            "SELECT count(*), sum(id) FROM __jit_generic_flat_string "
            "WHERE quantity >= 10 AND quantity < 90 AND status IN ('MAIL', 'SHIP')"
        ),
        "floor": {1: 1.27, 4: 1.29},
        "ceiling": {1: 366_500_000, 4: 369_100_000},
        "compiled": {1: True, 4: True},
    },
    {
        "name": "scan_flat_string_prefix",
        "setup_sql": FLAT_STRING_SETUP_SQL,
        "sql": (
            "SELECT count(*), sum(id) FROM __jit_generic_flat_string "
            "WHERE quantity >= 10 AND quantity < 90 AND status LIKE 'REG%'"
        ),
        "floor": {1: 1.04, 4: 1.05},
        "ceiling": {1: 404_500_000, 4: 407_300_000},
        "compiled": {1: True, 4: True},
    },
    {
        "name": "scan_like_fragments",
        "setup_sql": (
            "CREATE OR REPLACE TABLE __jit_generic_like_fragments(id BIGINT NOT NULL, comment VARCHAR NOT NULL); "
            "INSERT INTO __jit_generic_like_fragments "
            "SELECT i, CASE WHEN i % 100 = 0 "
            "THEN 'ordinary package with special shipping requests included ' || CAST(i AS VARCHAR) "
            "ELSE 'ordinary shipping package comment with several common words ' || CAST(i AS VARCHAR) END "
            "FROM range(4000000) tbl(i);"
        ),
        "sql": (
            "SELECT sum(id * 31) AS value FROM __jit_generic_like_fragments "
            "WHERE comment NOT LIKE '%special%requests%'"
        ),
        # Multi-fragment LIKE patterns: exact-candidate verification, selection
        # compaction and paired vector scans with an overlapping tail.
        "floor": {1: 3.98, 4: 3.91},
        "ceiling": {1: 570_200_000, 4: 573_200_000},
        "compiled": {1: True, 4: True},
    },
    {
        "name": "scan_low_cardinality_like",
        "setup_sql": (
            "CREATE OR REPLACE TABLE __jit_generic_low_cardinality_like("
            "id BIGINT NOT NULL, comment VARCHAR NOT NULL); "
            "INSERT INTO __jit_generic_low_cardinality_like "
            "SELECT i, CASE WHEN i % 100 = 0 "
            "THEN 'ordinary package with special shipping requests included' "
            "ELSE 'ordinary shipping package comment with several common words' END "
            "FROM range(16000000) tbl(i);"
        ),
        "sql": (
            "SELECT sum(id * 31) AS value FROM __jit_generic_low_cardinality_like "
            "WHERE comment NOT LIKE '%special%requests%'"
        ),
        # The native dictionary filter evaluates the pattern once per distinct comment, which leaves a compiled
        # filter nothing to save: the floor bounds what compiling this shape may cost.
        "floor": {1: 1.36, 4: 1.39},
        "ceiling": {1: 329_900_000, 4: 332_200_000},
        "compiled": {1: True, 4: True},
    },
    {
        "name": "scan_compare_columns",
        "setup_sql": (
            "CREATE OR REPLACE TABLE __jit_generic_compare_input AS "
            "SELECT i::INTEGER AS a, "
            "(i + CASE WHEN i % 17 = 0 THEN -1 ELSE 1 END)::INTEGER AS b "
            "FROM range(30000000) tbl(i);"
        ),
        "sql": ("SELECT sum(a) AS value FROM __jit_generic_compare_input " "WHERE a < b"),
        "floor": {1: 1.42, 4: 1.46},
        "ceiling": {1: 451_400_000, 4: 452_800_000},
        "compiled": {1: True, 4: True},
    },
    {
        "name": "scan_nullable",
        "setup_sql": (
            "CREATE OR REPLACE TABLE __jit_generic_nullable_input AS "
            "SELECT CASE WHEN i % 13 = 0 THEN NULL ELSE i END AS value "
            "FROM range(20000000) tbl(i);"
        ),
        "sql": (
            "SELECT sum(coalesce(value, 7) * 31 + coalesce(value % 97, 0)) AS value "
            "FROM __jit_generic_nullable_input"
        ),
        "floor": {1: 3.78, 4: 3.76},
        "ceiling": {1: 718_000_000, 4: 721_200_000},
        "compiled": {1: True, 4: True},
    },
    {
        "name": "scan_nullable_multi",
        "setup_sql": (
            "CREATE OR REPLACE TABLE __jit_generic_nullable_multi AS "
            "SELECT CASE WHEN i % 13 = 0 THEN NULL ELSE i END AS a, "
            "CASE WHEN i % 17 = 0 THEN NULL ELSE i * 3 END AS b, "
            "i AS fallback FROM range(20000000) tbl(i);"
        ),
        "sql": (
            "SELECT sum(coalesce(a, fallback) * 31 + "
            "coalesce(b % 97, fallback % 97)) AS value "
            "FROM __jit_generic_nullable_multi"
        ),
        "floor": {1: 3.14, 4: 3.15},
        "ceiling": {1: 913_200_000, 4: 916_200_000},
        "compiled": {1: True, 4: True},
    },
    {
        "name": "grouped_dense_multi_aggregate",
        "setup_sql": (
            "CREATE OR REPLACE TABLE __jit_generic_dense_multi AS " "SELECT i::BIGINT AS i FROM range(20000000) tbl(i);"
        ),
        "sql": (
            "SELECT (i % 8)::SMALLINT AS key, "
            "sum(i * 31 + i % 97) AS total, "
            "sum(CASE WHEN i % 7 = 3 THEN i ELSE 0 END) AS selected, "
            "count(*) AS row_count "
            "FROM __jit_generic_dense_multi GROUP BY key ORDER BY key"
        ),
        "floor": {1: 1.99, 4: 2.00},
        "ceiling": {1: 1_621_600_000, 4: 1_623_800_000},
        "compiled": {1: True, 4: True},
    },
    {
        "name": "grouped_non_null_string_multi_aggregate",
        "setup_sql": (
            "CREATE OR REPLACE TABLE __jit_generic_non_null_string_groups("
            "group_flag VARCHAR NOT NULL, group_status VARCHAR NOT NULL, "
            "quantity DECIMAL(15,2) NOT NULL, price DECIMAL(15,2) NOT NULL, "
            "discount DECIMAL(15,2) NOT NULL, tax DECIMAL(15,2) NOT NULL); "
            "INSERT INTO __jit_generic_non_null_string_groups "
            "SELECT CASE i % 3 WHEN 0 THEN 'A' WHEN 1 THEN 'N' ELSE 'R' END, "
            "CASE i % 2 WHEN 0 THEN 'F' ELSE 'O' END, "
            "CAST(1 + i % 50 AS DECIMAL(15,2)), CAST(100 + i % 1000 AS DECIMAL(15,2)), "
            "CAST(i % 10 AS DECIMAL(15,2)), CAST(i % 8 AS DECIMAL(15,2)) "
            "FROM range(8000000) tbl(i);"
        ),
        "sql": (
            "SELECT group_flag, group_status, sum(quantity), sum(price), "
            "sum(price * (1.00::DECIMAL(15,2) - discount)), "
            "sum(price * (1.00::DECIMAL(15,2) - discount) * (1.00::DECIMAL(15,2) + tax)), "
            "sum(discount), count(*) "
            "FROM __jit_generic_non_null_string_groups "
            "WHERE quantity > 10.00::DECIMAL(15,2) "
            "GROUP BY group_flag, group_status ORDER BY group_flag, group_status"
        ),
        "floor": {1: 1.72, 4: 1.71},
        "ceiling": {1: 586_800_000, 4: 590_600_000},
        "compiled": {1: True, 4: True},
    },
    {
        "name": "grouped_non_null_string_reference_aggregate",
        "setup_sql": (
            "CREATE OR REPLACE TABLE __jit_generic_non_null_string_groups("
            "group_flag VARCHAR NOT NULL, group_status VARCHAR NOT NULL, "
            "quantity DECIMAL(15,2) NOT NULL, price DECIMAL(15,2) NOT NULL, "
            "discount DECIMAL(15,2) NOT NULL, tax DECIMAL(15,2) NOT NULL); "
            "INSERT INTO __jit_generic_non_null_string_groups "
            "SELECT CASE i % 3 WHEN 0 THEN 'A' WHEN 1 THEN 'N' ELSE 'R' END, "
            "CASE i % 2 WHEN 0 THEN 'F' ELSE 'O' END, "
            "CAST(1 + i % 50 AS DECIMAL(15,2)), CAST(100 + i % 1000 AS DECIMAL(15,2)), "
            "CAST(i % 10 AS DECIMAL(15,2)), CAST(i % 8 AS DECIMAL(15,2)) "
            "FROM range(8000000) tbl(i);"
        ),
        "sql": (
            "SELECT group_flag, group_status, sum(quantity), sum(price), sum(discount), sum(tax), count(*) "
            "FROM __jit_generic_non_null_string_groups "
            "GROUP BY group_flag, group_status ORDER BY group_flag, group_status"
        ),
        "floor": {1: 1.10, 4: 1.12},
        "ceiling": {1: 522_900_000, 4: 526_700_000},
        "compiled": {1: True, 4: True},
    },
    {
        "name": "grouped_selective_multi_aggregate",
        "setup_sql": GROUPED_SELECTIVE_MULTI_AGGREGATE_SETUP_SQL,
        "sql": (
            "SELECT group_flag, group_status, sum(quantity), sum(price), "
            "sum(price * (1.00::DECIMAL(15,2) - discount)), "
            "sum(price * (1.00::DECIMAL(15,2) - discount) * (1.00::DECIMAL(15,2) + tax)), "
            "sum(discount), count(*) "
            "FROM __jit_generic_selective_groups WHERE event_date <= DATE '2024-01-04' "
            "GROUP BY group_flag, group_status ORDER BY group_flag, group_status"
        ),
        "floor": {1: 1.67, 4: 1.66},
        "ceiling": {1: 489_700_000, 4: 494_900_000},
        "compiled": {1: True, 4: True},
    },
    {
        "name": "grouped_selective_conjunction_multi_aggregate",
        "setup_sql": GROUPED_SELECTIVE_MULTI_AGGREGATE_SETUP_SQL,
        "sql": (
            "SELECT group_flag, group_status, sum(quantity), sum(price), "
            "sum(price * (1.00::DECIMAL(15,2) - discount)), "
            "sum(price * (1.00::DECIMAL(15,2) - discount) * (1.00::DECIMAL(15,2) + tax)), "
            "sum(discount), count(*) "
            "FROM __jit_generic_selective_groups "
            "WHERE event_date <= DATE '2024-01-04' AND tax <= 3.00::DECIMAL(15,2) "
            "GROUP BY group_flag, group_status ORDER BY group_flag, group_status"
        ),
        "floor": {1: 1.73, 4: 1.69},
        "ceiling": {1: 394_000_000, 4: 399_200_000},
        "compiled": {1: True, 4: True},
    },
    {
        "name": "grouped_selective_three_way_conjunction_multi_aggregate",
        "setup_sql": GROUPED_SELECTIVE_MULTI_AGGREGATE_SETUP_SQL,
        "sql": (
            "SELECT group_flag, group_status, sum(quantity), sum(price), "
            "sum(price * (1.00::DECIMAL(15,2) - discount)), "
            "sum(price * (1.00::DECIMAL(15,2) - discount) * (1.00::DECIMAL(15,2) + tax)), "
            "sum(discount), count(*) "
            "FROM __jit_generic_selective_groups "
            "WHERE event_date <= DATE '2024-01-04' "
            "AND tax <= 3.00::DECIMAL(15,2) "
            "AND quantity <= 25.00::DECIMAL(15,2) "
            "GROUP BY group_flag, group_status ORDER BY group_flag, group_status"
        ),
        "floor": {1: 1.75, 4: 1.71},
        "ceiling": {1: 363_200_000, 4: 367_700_000},
        "compiled": {1: True, 4: True},
    },
    {
        "name": "grouped_sorted_runs",
        "setup_sql": GROUPED_SORTED_RUNS_SETUP_SQL,
        "sql": (
            "SELECT sum(group_sum) AS value FROM ("
            "SELECT group_id, sum(value) AS group_sum "
            "FROM __jit_generic_sorted_runs GROUP BY group_id"
            ") grouped"
        ),
        "floor": {1: 3.59, 4: 3.85},
        "ceiling": {1: 412_600_000, 4: 425_800_000},
        "compiled": {1: True, 4: True},
    },
    {
        "name": "grouped_affine_sorted_runs",
        "setup_sql": GROUPED_SORTED_RUNS_SETUP_SQL,
        "sql": (
            "SELECT sum(group_sum) AS value FROM ("
            "SELECT group_id + group_offset AS grouped_value, sum(value) AS group_sum "
            "FROM __jit_generic_sorted_runs GROUP BY group_id + group_offset"
            ") grouped"
        ),
        "floor": {1: 3.47, 4: 3.78},
        "ceiling": {1: 422_300_000, 4: 435_400_000},
        "compiled": {1: True, 4: True},
    },
    {
        "name": "grouped_sparse_sorted_runs",
        "setup_sql": GROUPED_SORTED_RUNS_SETUP_SQL,
        "sql": (
            "SELECT sum(group_sum) AS value FROM ("
            "SELECT sparse_group_id, sum(value) AS group_sum "
            "FROM __jit_generic_sorted_runs GROUP BY sparse_group_id"
            ") grouped"
        ),
        # More than one interval per vector crosses the bounded uniqueness-summary
        # budget. Coalescing is a proof representation change, not a reason to
        # rehash a locally monotonic stream during finalization.
        # Producer-owned monotonic summaries and progression-boundary publication
        # keep parallel finalization from rehashing.
        "floor": {1: 3.51, 4: 3.81},
        "ceiling": {1: 413_200_000, 4: 427_400_000},
        "compiled": {1: True, 4: True},
    },
    {
        "name": "grouped_nullable_sorted_runs",
        "setup_sql": GROUPED_SORTED_RUNS_SETUP_SQL,
        "sql": (
            "SELECT sum(group_sum) AS value, sum(group_count) AS value_count FROM ("
            "SELECT group_id, sum(nullable_value) AS group_sum, "
            "count(nullable_value) AS group_count "
            "FROM __jit_generic_sorted_runs GROUP BY group_id"
            ") grouped"
        ),
        "floor": {1: 3.13, 4: 3.41},
        "ceiling": {1: 523_200_000, 4: 538_100_000},
        "compiled": {1: True, 4: True},
    },
    {
        "name": "grouped_wide_sorted_runs",
        "setup_sql": GROUPED_SORTED_RUNS_SETUP_SQL,
        "sql": (
            f"SELECT {GROUPED_WIDE_SORTED_RUN_OUTER_AGGREGATES} FROM ("
            f"SELECT group_id, {GROUPED_WIDE_SORTED_RUN_INNER_AGGREGATES} "
            "FROM __jit_generic_sorted_runs GROUP BY group_id"
            ") grouped"
        ),
        # Wide scaled reductions (DuckDB folds sums of value + constant into one sum and a count) share one source run and expand directly into
        # final aggregate states. Canonical machine-word batches classify once
        # and use a raw-pointer progression writer, while wide values keep the
        # exact general path. Append-only ownership skips pointer-table resize
        # and capacity-abandon work once uniqueness is proven.
        "floor": {1: 7.05, 4: 6.68},
        "ceiling": {1: 874_900_000, 4: 882_300_000},
        "compiled": {1: True, 4: True},
    },
    {
        "name": "grouped_wide_key_encoded_runs",
        "setup_sql": GROUPED_ENCODED_RUNS_SETUP_SQL,
        "sql": (
            "SELECT count(*) AS groups, sum(group_sum) AS value FROM ("
            "SELECT wide_key, sum(value) AS group_sum FROM __jit_generic_encoded_runs GROUP BY wide_key"
            ") grouped"
        ),
        "floor": {1: 1.72, 4: 1.52},
        "ceiling": {1: 156_400_000, 4: 184_100_000},
        "compiled": {1: True, 4: True},
    },
    {
        "name": "grouped_string_key_encoded_runs",
        "setup_sql": GROUPED_ENCODED_RUNS_SETUP_SQL,
        "sql": (
            "SELECT count(*) AS groups, sum(group_sum) AS value FROM ("
            "SELECT string_key, sum(value) AS group_sum FROM __jit_generic_encoded_runs GROUP BY string_key"
            ") grouped"
        ),
        "floor": {1: 1.60, 4: 1.49},
        "ceiling": {1: 169_900_000, 4: 198_800_000},
        "compiled": {1: True, 4: True},
    },
    {
        "name": "grouped_dense_key_encoded_runs",
        "setup_sql": GROUPED_ENCODED_DENSE_RUNS_SETUP_SQL,
        "sql": (
            "SELECT count(*) AS groups, sum(group_sum) AS value FROM ("
            "SELECT key, sum(value) AS group_sum, count(*) FROM __jit_generic_encoded_dense_runs GROUP BY key"
            ") grouped"
        ),
        "floor": {1: 2.50, 4: 2.37},
        "ceiling": {1: 137_700_000, 4: 147_300_000},
        "compiled": {1: True, 4: True},
    },
    {
        "name": "grouped_computed_key_encoded_runs",
        "setup_sql": GROUPED_ENCODED_DENSE_RUNS_SETUP_SQL,
        "sql": "SELECT key % 1000 AS bucket, sum(value) AS value, count(*) FROM __jit_generic_encoded_dense_runs GROUP BY bucket",
        "floor": {1: 1.37, 4: 1.35},
        "ceiling": {1: 143_700_000, 4: 146_800_000},
        "compiled": {1: True, 4: True},
    },
    {
        "name": "grouped_filtered_string_key_encoded_runs",
        "setup_sql": GROUPED_ENCODED_RUNS_SETUP_SQL,
        "sql": (
            "SELECT count(*) AS groups, sum(group_sum) AS value FROM ("
            "SELECT string_key, sum(value) AS group_sum FROM __jit_generic_encoded_runs "
            "WHERE value < 80 GROUP BY string_key"
            ") grouped"
        ),
        "floor": {1: 1.13, 4: 1.03},
        "ceiling": {1: 268_100_000, 4: 294_600_000},
        "compiled": {1: True, 4: True},
    },
    {
        "name": "grouped_distinct",
        "setup_sql": (
            "CREATE OR REPLACE TABLE __jit_generic_distinct_input AS "
            "SELECT (i % 127)::INTEGER AS group_id, (i % 1009)::INTEGER AS value_id "
            "FROM range(2000000) tbl(i); "
            "CREATE OR REPLACE TABLE __jit_generic_distinct_blocked AS "
            "SELECT (i * 17 % 1009)::INTEGER AS value_id FROM range(29) tbl(i);"
        ),
        "sql": (
            "SELECT group_id, count(DISTINCT value_id) AS value_count "
            "FROM __jit_generic_distinct_input "
            "WHERE value_id NOT IN (SELECT value_id FROM __jit_generic_distinct_blocked) "
            "GROUP BY group_id ORDER BY group_id"
        ),
        "floor": {1: 1.46, 4: 1.97},
        "ceiling": {1: 227_500_000, 4: 356_200_000},
        "compiled": {1: True, 4: True},
    },
    {
        # the probe key repeats in runs of 64 rows, which the scan hands over as a dictionary: the probe looks each run
        # up once
        "name": "join_clustered_probe_keys",
        "setup_sql": (
            "CREATE OR REPLACE TABLE __jit_generic_run_fact AS "
            "SELECT (i // 64) * 1000003 AS join_key, (i // 64)::BIGINT AS group_id, (i % 100)::INTEGER AS value "
            "FROM range(4000000) tbl(i); "
            "CREATE OR REPLACE TABLE __jit_generic_run_dim AS "
            "SELECT i * 1000003 AS join_key, (i % 13)::INTEGER AS category FROM range(62500) tbl(i);"
        ),
        "sql": (
            "SELECT group_id, sum(value) AS value FROM __jit_generic_run_fact "
            "JOIN __jit_generic_run_dim USING (join_key) WHERE category < 7 GROUP BY group_id"
        ),
        "floor": {1: 1.45, 4: 1.45},
        "ceiling": {1: 235_800_000, 4: 251_700_000},
        "compiled": {1: True, 4: True},
    },
    {
        # the probe key's rows follow each other in runs of four, as an order's lines do, in a column that is no
        # dictionary: the probe finds the runs in the keys' values and looks each up once
        "name": "join_short_run_probe_keys",
        "setup_sql": (
            "CREATE OR REPLACE TABLE __jit_generic_short_run_fact AS "
            "SELECT ((i // 4) * 7919 % 1000000) * 1000003 AS join_key, (i % 100)::INTEGER AS value "
            "FROM range(4000000) tbl(i); "
            "CREATE OR REPLACE TABLE __jit_generic_short_run_dim AS "
            "SELECT i * 1000003 AS join_key, (i % 13)::INTEGER AS category FROM range(1000000) tbl(i);"
        ),
        "sql": (
            "SELECT category, count(*) AS value FROM __jit_generic_short_run_fact "
            "JOIN __jit_generic_short_run_dim USING (join_key) GROUP BY category"
        ),
        "floor": {1: 1.45, 4: 1.34},
        "ceiling": {1: 542_400_000, 4: 561_300_000},
        "compiled": {1: True, 4: True},
    },
    {
        # a 128-bit comparison whose rows pass in no order, inside the grouped update
        "name": "scattered_decimal_filter_groups",
        "setup_sql": (
            "CREATE OR REPLACE TABLE __jit_generic_scattered_decimals AS "
            "SELECT (hash(i * 3) % 100000)::DECIMAL(38, 2) AS amount, (i % 1000)::BIGINT AS value, "
            "(hash(i * 11) % 100)::INTEGER AS bucket FROM range(10000000) tbl(i);"
        ),
        "sql": (
            "SELECT bucket, sum(value) AS total FROM __jit_generic_scattered_decimals "
            "WHERE amount <= 50000 GROUP BY bucket"
        ),
        "floor": {1: 1.11, 4: 1.15},
        "ceiling": {1: 377_100_000, 4: 379_300_000},
        "compiled": {1: True, 4: True},
    },
    {
        # rows an OR keeps in no order, appended to a selection for a sink DuckDB runs
        "name": "scattered_float_or_distinct",
        "setup_sql": (
            "CREATE OR REPLACE TABLE __jit_generic_scattered_floats AS "
            "SELECT (hash(i * 3) % 100000)::FLOAT AS amount, (hash(i * 5) % 1000)::INTEGER AS code, "
            "(i % 1000)::BIGINT * 1000003 AS value FROM range(10000000) tbl(i);"
        ),
        "sql": (
            "SELECT count(*) AS value_count, sum(value) AS total FROM (SELECT DISTINCT value "
            "FROM __jit_generic_scattered_floats WHERE amount <= 50000 OR code = 3)"
        ),
        "floor": {1: 1.05, 4: 1.05},
        "ceiling": {1: 675_200_000, 4: 680_700_000},
        "compiled": {1: True, 4: True},
    },
    {
        # a search of strings longer than string_t inlines, which hold its first byte at several places
        "name": "long_string_search",
        "setup_sql": (
            "CREATE OR REPLACE TABLE __jit_generic_long_strings AS "
            "SELECT 'the ' || ['quick', 'special', 'pending', 'final'][(hash(i * 3) % 4)::INTEGER + 1] || ' deposits ' || "
            "(hash(i * 5) % 1000) || ' sleep ' || ['requests', 'foxes', 'accounts'][(hash(i * 7) % 3)::INTEGER + 1] || "
            "' furiously ' || (hash(i * 11) % 1000) AS note, (i % 1000)::INTEGER AS code "
            "FROM range(2000000) tbl(i);"
        ),
        "sql": (
            "SELECT sum(code) AS total, count(*) AS row_count FROM __jit_generic_long_strings "
            "WHERE note LIKE '%foxes%' OR code = 3"
        ),
        "floor": {1: 1.10, 4: 1.08},
        "ceiling": {1: 868_000_000, 4: 871_300_000},
        "compiled": {1: True, 4: True},
    },
    {
        # grouped updates of values whose NULLs come in no order
        "name": "scattered_null_groups",
        "setup_sql": (
            "CREATE OR REPLACE TABLE __jit_generic_scattered_null_groups AS "
            "SELECT CASE WHEN hash(i) % 2 = 0 THEN NULL ELSE (i % 100)::INTEGER END AS half, "
            "(hash(i * 11) % 100)::INTEGER AS bucket FROM range(10000000) tbl(i);"
        ),
        "sql": (
            "SELECT bucket, sum(half) AS half_sum, count(half) AS halves "
            "FROM __jit_generic_scattered_null_groups GROUP BY bucket"
        ),
        "floor": {1: 3.42, 4: 3.44},
        "ceiling": {1: 494_600_000, 4: 497_200_000},
        "compiled": {1: True, 4: True},
    },
    {
        # the NULLs come in no order: a branch on each would mispredict
        "name": "scattered_null_sums",
        "setup_sql": (
            "CREATE OR REPLACE TABLE __jit_generic_scattered_nulls AS "
            "SELECT CASE WHEN hash(i) % 2 = 0 THEN NULL ELSE (i % 100)::INTEGER END AS half, "
            "CASE WHEN hash(i * 7) % 3 = 0 THEN NULL ELSE (i % 1000)::INTEGER END AS third, "
            "(i % 97)::INTEGER AS value FROM range(10000000) tbl(i);"
        ),
        "sql": (
            "SELECT sum(half + value) AS half_sum, sum(third) AS third_sum, count(half) AS halves "
            "FROM __jit_generic_scattered_nulls"
        ),
        "floor": {1: 4.21, 4: 4.10},
        "ceiling": {1: 677_400_000, 4: 679_000_000},
        "compiled": {1: True, 4: True},
    },
    {
        # the rows of the join are the probe rows in place, those without a match beside NULLs
        "name": "join_left_half_matching_sums",
        "setup_sql": OUTER_JOIN_SETUP_SQL,
        "sql": (
            "SELECT sum(cat) AS value, count(cat) AS matches FROM __jit_generic_outer_fact "
            "LEFT JOIN (FROM __jit_generic_outer_dim WHERE cat < 5) USING (fk)"
        ),
        "floor": {1: 1.41, 4: 1.36},
        "ceiling": {1: 406_300_000, 4: 408_800_000},
        "compiled": {1: True, 4: True},
    },
    {
        "name": "join_left_half_matching_groups",
        "setup_sql": OUTER_JOIN_SETUP_SQL,
        "sql": (
            "SELECT cat, sum(v) AS value FROM __jit_generic_outer_fact "
            "LEFT JOIN (SELECT fk, cat FROM __jit_generic_outer_dim WHERE cat < 6) USING (fk) GROUP BY cat"
        ),
        "floor": {1: 1.96, 4: 1.80},
        "ceiling": {1: 528_700_000, 4: 532_500_000},
        "compiled": {1: True, 4: True},
    },
    {
        "name": "join_left_all_matching_groups",
        "setup_sql": OUTER_JOIN_SETUP_SQL,
        "sql": (
            "SELECT cat, sum(v) AS value FROM __jit_generic_outer_fact "
            "LEFT JOIN __jit_generic_outer_dim USING (fk) GROUP BY cat"
        ),
        "floor": {1: 1.14, 4: 1.15},
        "ceiling": {1: 498_700_000, 4: 502_500_000},
        "compiled": {1: True, 4: True},
    },
    {
        "name": "join_anti_half_matching",
        "setup_sql": OUTER_JOIN_SETUP_SQL,
        "sql": (
            "SELECT count(*) AS value FROM __jit_generic_outer_fact "
            "WHERE fk NOT IN (SELECT fk FROM __jit_generic_outer_dim WHERE cat < 6)"
        ),
        "floor": {1: 1.00, 4: 1.00},
        "ceiling": {1: 300_900_000, 4: 303_800_000},
        "compiled": {1: True, 4: True},
    },
    {
        "name": "join_mark_beside_filter",
        "setup_sql": OUTER_JOIN_SETUP_SQL,
        "sql": (
            "SELECT count(*) AS value FROM __jit_generic_outer_fact "
            "WHERE fk IN (SELECT fk FROM __jit_generic_outer_dim WHERE cat < 6) OR v = 3"
        ),
        "floor": {1: 1.22, 4: 1.18},
        "ceiling": {1: 299_700_000, 4: 301_100_000},
        "compiled": {1: True, 4: True},
    },
    {
        "name": "join_exact_filter_build",
        "setup_sql": (
            "CREATE OR REPLACE TABLE __jit_generic_exact_fact AS "
            "SELECT (i % 500000)::INTEGER AS filter_key, i::BIGINT AS join_key, "
            "(i % 97)::BIGINT AS payload FROM range(8000000) tbl(i); "
            "CREATE OR REPLACE TABLE __jit_generic_exact_filter AS "
            "SELECT ((i * 251) % 500000)::INTEGER AS filter_key FROM range(2000) tbl(i); "
            "CREATE OR REPLACE TABLE __jit_generic_exact_probe AS "
            "SELECT i::BIGINT AS join_key FROM range(8000000) tbl(i);"
        ),
        "sql": (
            "SELECT sum(selected.payload) AS value FROM __jit_generic_exact_probe probe "
            "JOIN (SELECT fact.join_key, fact.payload "
            "      FROM __jit_generic_exact_fact fact "
            "      JOIN __jit_generic_exact_filter filter USING (filter_key)) selected "
            "USING (join_key)"
        ),
        # The outer regular probe reduces dictionary-backed RHS values directly
        # into the ungrouped aggregate state: no match selection, RHS gather,
        # projection, or payload vector is published. The finalized filter view
        # is bound once and holds no owning materialization state.
        "floor": {1: 1.38, 4: 1.39},
        "ceiling": {1: 80_500_000, 4: 86_800_000},
        "compiled": {1: True, 4: True},
        "required_runtime_paths": (
            "hash_join_probe.regular_probe.direct_ungrouped_aggregate_consumer=",
            "aggregate_update.join_output_probe_consumer_ungrouped_aggregate.dictionary_source=",
        ),
    },
    {
        "name": "join_string_complementary_grouped_sum",
        "setup_sql": JOIN_STRING_COMPLEMENTARY_SETUP_SQL,
        "sql": (
            "SELECT shipment.ship_mode, "
            "sum(CASE WHEN orders.priority = '1-URGENT' OR orders.priority = '2-HIGH' "
            "THEN 1 ELSE 0 END) AS high_priority_count, "
            "sum(CASE WHEN orders.priority <> '1-URGENT' AND orders.priority <> '2-HIGH' "
            "THEN 1 ELSE 0 END) AS low_priority_count "
            "FROM __jit_generic_shipments shipment "
            "JOIN __jit_generic_orders orders USING (order_id) "
            "WHERE shipment.ship_mode IN ('MAIL', 'SHIP') "
            "GROUP BY shipment.ship_mode ORDER BY shipment.ship_mode"
        ),
        # The direct lookup probes the build rows by key, and the complementary
        # counts read each match's string through its row pointer: no match
        # selection, RHS gather or payload vector is published.
        "floor": {1: 1.51, 4: 1.46},
        "ceiling": {1: 674_300_000, 4: 696_100_000},
        "compiled": {1: True, 4: True},
        "required_runtime_paths": (
            "hash_join_probe.unchecked_key_cast=",
            "hash_join_probe.regular_probe.direct_aggregate_consumer=",
            "aggregate_update.join_input_row_pointer_preaggregated_complementary_count_update=",
        ),
    },
    {
        "name": "join_string_complementary_medium_groups",
        "setup_sql": JOIN_STRING_COMPLEMENTARY_SETUP_SQL,
        "sql": (
            "SELECT shipment.route_group, "
            "sum(CASE WHEN orders.priority = '1-URGENT' OR orders.priority = '2-HIGH' "
            "THEN 1 ELSE 0 END) AS high_priority_count, "
            "sum(CASE WHEN orders.priority <> '1-URGENT' AND orders.priority <> '2-HIGH' "
            "THEN 1 ELSE 0 END) AS low_priority_count "
            "FROM __jit_generic_shipments shipment "
            "JOIN __jit_generic_orders orders USING (order_id) "
            "GROUP BY shipment.route_group ORDER BY shipment.route_group"
        ),
        # Nine recurring groups cross the direct-tier boundary and prove that
        # the runtime-observed ninth key switches the exact accumulator to hash
        # lookup even when persisted NDV statistics underestimate the domain.
        "floor": {1: 1.45, 4: 1.45},
        "ceiling": {1: 761_500_000, 4: 783_100_000},
        "compiled": {1: True, 4: True},
    },
)

# Columns as real tables store them: NULLs, dictionary-compressed strings, narrow integers, decimals and doubles, a
# small dimension table to join, and randomly ordered grouping keys.
ENCODINGS_SETUP_SQL = (
    "CREATE OR REPLACE TABLE __jit_encodings_facts AS "
    "SELECT i AS id, i % 97 AS g, (i * 7919) % 1000 AS k, "
    "CASE WHEN i % 13 = 0 THEN NULL ELSE i % 10007 END AS n, "
    "(i % 100000)::DECIMAL(15,2) AS price, ((i % 50)::DECIMAL(4,2)) / 100 AS disc, "
    "DATE '1992-01-01' + (i % 2500)::INTEGER AS dt, "
    "['AIR','MAIL','SHIP','RAIL','TRUCK','FOB','REG AIR'][(i % 7) + 1] AS mode, "
    "'cust#' || (i % 50000)::VARCHAR AS name, "
    "(i % 1000)::DOUBLE / 3 AS dbl, (i % 127)::TINYINT AS ti, (i % 30000)::SMALLINT AS si, "
    "hash(i) % 65536 AS rk, hash(i * 3) % 64 AS ra, (hash(i * 7) % 1000)::INTEGER AS rv, "
    "((hash(i * 11) % 1000000) / 100.0)::DECIMAL(15,2) AS rd "
    "FROM range(8000000) tbl(i); "
    "CREATE OR REPLACE TABLE __jit_encodings_dim AS "
    "SELECT i AS k, 'dim' || i::VARCHAR AS label, CASE WHEN i % 5 = 0 THEN NULL ELSE i % 37 END AS nk, "
    "i % 3 AS cat FROM range(1000) tbl(i);"
)

# name -> (sql, whether the JIT compiles it per thread count it is qualified for). Workloads that sum doubles are
# qualified on one thread only: the native engine adds doubles in a thread-dependent order, which rounding the result
# cannot fully hide.
ENCODINGS_QUERIES = {
    "decimal_double_product": (
        "SELECT round(sum(price * (1 - disc)), -3) FROM __jit_encodings_facts WHERE disc > 0.05",
        {1: True},
    ),
    "decimal_grouped": (
        "SELECT g, round(sum(price * (1 - disc)), -2), round(avg(price), 4) FROM __jit_encodings_facts GROUP BY g",
        {1: True},
    ),
    "date_range": (
        "SELECT sum(price) FROM __jit_encodings_facts WHERE dt >= DATE '1994-01-01' AND dt < DATE '1995-01-01'",
        {1: True, 4: True},
    ),
    "date_year_groups": (
        "SELECT year(dt), count(*) FROM __jit_encodings_facts GROUP BY ALL",
        {1: True, 4: True},
    ),
    "dictionary_case": (
        "SELECT sum(CASE WHEN mode = 'AIR' THEN price ELSE 0 END), sum(price) FROM __jit_encodings_facts",
        {1: True, 4: True},
    ),
    "dictionary_contains": (
        "SELECT count(*) FROM __jit_encodings_facts WHERE name LIKE '%99%'",
        {1: True, 4: True},
    ),
    "dictionary_groups": (
        "SELECT mode, sum(id) FROM __jit_encodings_facts GROUP BY mode",
        {1: True, 4: True},
    ),
    "dictionary_groups_filtered": (
        "SELECT mode, count(*) FROM __jit_encodings_facts WHERE k < 500 GROUP BY mode",
        {1: True, 4: True},
    ),
    "nullable_groups": (
        "SELECT g, sum(n), count(n) FROM __jit_encodings_facts GROUP BY g",
        {1: True, 4: True},
    ),
    "nullable_min_max": (
        "SELECT min(n), max(n) FROM __jit_encodings_facts WHERE k > 100",
        {1: True, 4: True},
    ),
    "narrow_integers": (
        "SELECT sum(ti::INTEGER * si) FROM __jit_encodings_facts WHERE ti > 10",
        {1: True, 4: True},
    ),
    "double_filter": (
        "SELECT round(sum(dbl * 2), -2) FROM __jit_encodings_facts WHERE dbl > 100.5",
        {1: True},
    ),
    "double_range": (
        "SELECT sum(id) FROM __jit_encodings_facts WHERE disc BETWEEN 0.05 AND 0.07",
        {1: True, 4: True},
    ),
    "dimension_join": (
        "SELECT sum(f.id) FROM __jit_encodings_facts f JOIN __jit_encodings_dim d ON f.k = d.k WHERE d.cat = 1",
        {1: True, 4: True},
    ),
    "dimension_string_groups": (
        "SELECT d.label, sum(f.price) FROM __jit_encodings_facts f JOIN __jit_encodings_dim d ON f.k = d.k GROUP BY d.label",
        {1: True, 4: True},
    ),
    "semi_join": (
        "SELECT count(*) FROM __jit_encodings_facts WHERE k IN (SELECT k FROM __jit_encodings_dim WHERE cat = 2)",
        {1: True, 4: True},
    ),
    "anti_join": (
        "SELECT count(*) FROM __jit_encodings_facts WHERE k NOT IN (SELECT k FROM __jit_encodings_dim WHERE cat = 2)",
        {1: True, 4: True},
    ),
    "selective_string_beside_arithmetic": (
        "SELECT sum(id), sum(g) FROM __jit_encodings_facts WHERE rv + ti < 1000 AND mode IN ('AIR', 'RAIL')",
        {1: True, 4: True},
    ),
    "integer_in_list": (
        "SELECT sum(id) FROM __jit_encodings_facts WHERE g IN (1, 5, 17, 33, 90)",
        {1: True, 4: True},
    ),
    "dictionary_or_nullable": (
        "SELECT count(*) FROM __jit_encodings_facts WHERE mode = 'AIR' OR n < 50",
        {1: True, 4: True},
    ),
    "nullable_coalesce": (
        "SELECT sum(coalesce(n, 0) + k) FROM __jit_encodings_facts",
        {1: True, 4: True},
    ),
    "modulo_groups": (
        "SELECT k % 10, sum(id) FROM __jit_encodings_facts WHERE g < 50 GROUP BY 1",
        {1: True, 4: True},
    ),
    "distinct_count": (
        "SELECT count(DISTINCT g) FROM __jit_encodings_facts WHERE k < 900",
        {1: True, 4: True},
    ),
    "filtered_top_n": (
        "SELECT id, price FROM __jit_encodings_facts WHERE k = 7 ORDER BY price DESC, id LIMIT 10",
        {1: False, 4: False},
    ),
    "dictionary_prefix": (
        "SELECT count(*) FROM __jit_encodings_facts WHERE name LIKE 'cust#12%'",
        {1: True, 4: True},
    ),
    "integer_case": (
        "SELECT sum(CASE WHEN k < 300 THEN id ELSE -id END) FROM __jit_encodings_facts",
        {1: True, 4: True},
    ),
    "double_case": (
        "SELECT round(sum(CASE WHEN k < 300 THEN dbl ELSE -dbl END), -2) FROM __jit_encodings_facts",
        {1: True, 4: True},
    ),
    "case_null_sums": (
        "SELECT sum(CASE WHEN k < 300 THEN price END), sum(CASE WHEN k > 600 THEN id END) FROM __jit_encodings_facts",
        {1: True, 4: True},
    ),
    "case_null_groups": (
        "SELECT g, sum(CASE WHEN k < 300 THEN price END) FROM __jit_encodings_facts GROUP BY g",
        {1: True, 4: True},
    ),
    "case_null_counts": (
        "SELECT g, count(CASE WHEN k < 300 THEN 1 END) FROM __jit_encodings_facts GROUP BY g",
        {1: True, 4: True},
    ),
    "case_null_count_sums": (
        "SELECT count(CASE WHEN k < 300 THEN 1 END), sum(CASE WHEN k > 600 THEN id END), count(*) "
        "FROM __jit_encodings_facts",
        {1: True, 4: True},
    ),
    "aggregate_filter_groups": (
        "SELECT g, sum(id) FILTER (WHERE k < 300), count(*) FILTER (WHERE k > 600) FROM __jit_encodings_facts "
        "GROUP BY g",
        {1: True, 4: True},
    ),
    "aggregate_filter_sums": (
        "SELECT sum(id) FILTER (WHERE k < 300), count(*) FILTER (WHERE k > 600), count(*) FROM __jit_encodings_facts",
        {1: True, 4: True},
    ),
    # rv is random: a branch on its filter mispredicts every other row
    "aggregate_filter_random_groups": (
        "SELECT g, sum(id) FILTER (WHERE rv < 500), count(*) FILTER (WHERE rv >= 750) FROM __jit_encodings_facts "
        "GROUP BY g",
        {1: True, 4: True},
    ),
    "aggregate_filter_random_sums": (
        "SELECT sum(id) FILTER (WHERE rv < 500), count(*) FILTER (WHERE rv >= 750), count(*) FROM __jit_encodings_facts",
        {1: True, 4: True},
    ),
    # a predicate that keeps half the rows at random: updates by its outcome, not a mispredicted branch
    "random_filter_sums": (
        "SELECT sum(price), count(*) FROM __jit_encodings_facts WHERE rv < 500 AND g <> 3",
        {1: True, 4: True},
    ),
    # a packed filter whose lane masks vary at random: compacts every group without a branch
    "random_filter_distinct": (
        "SELECT count(DISTINCT g) FROM __jit_encodings_facts WHERE rd > 5000",
        {1: True, 4: True},
    ),
    # a grouped aggregate whose predicate keeps half the rows at random: updates its groups by the outcome
    "random_filter_groups": (
        "SELECT g, sum(rv), count(*) FROM __jit_encodings_facts WHERE rd > 5000 GROUP BY g",
        {1: True, 4: True},
    ),
    # a column read only through IS NOT NULL beside a predicate that keeps half the rows at random: its NULLs leave the
    # rows on the loops without NULLs
    "validity_only_filter_sums": (
        "SELECT sum(price), count(*) FROM __jit_encodings_facts WHERE n IS NOT NULL AND rd > 5000",
        {1: True, 4: True},
    ),
    # the only filter tests a column for NULL: storage keeps it, which decides it from the validity a word of rows at
    # a time, and nothing is left for the JIT to compile
    "validity_only_filter": (
        "SELECT sum(price), count(*) FROM __jit_encodings_facts WHERE n IS NOT NULL",
        {1: False, 4: False},
    ),
    # a perfect hash aggregate over an expression key of 16 bits
    "expression_key_groups": (
        "SELECT id % 50000 AS gg, sum(id) FROM __jit_encodings_facts GROUP BY gg",
        {1: True, 4: True},
    ),
    # random conditions for the FILTERs of a perfect hash aggregate over an expression key of 16 bits
    "expression_key_filter_counts": (
        "SELECT id % 50000 AS gg, count(*) FILTER (WHERE rv < 500), count(*) FILTER (WHERE rv >= 750) "
        "FROM __jit_encodings_facts GROUP BY gg",
        {1: True, 4: True},
    ),
    "narrow_between": (
        "SELECT sum(id) FROM __jit_encodings_facts WHERE si BETWEEN 100 AND 2000",
        {1: True, 4: True},
    ),
    "nullable_key_join": (
        "SELECT count(*) FROM __jit_encodings_facts f JOIN __jit_encodings_dim d ON f.g = d.nk",
        {1: True, 4: True},
    ),
    "random_key_groups": (
        "SELECT rk, sum(id) FROM __jit_encodings_facts GROUP BY rk",
        {1: True, 4: True},
    ),
    "random_key_counts": (
        "SELECT rk, count(*) FROM __jit_encodings_facts GROUP BY rk",
        {1: True, 4: True},
    ),
    "random_multi_key_groups": (
        "SELECT ra, rk, sum(id) FROM __jit_encodings_facts GROUP BY ra, rk",
        {1: True, 4: True},
    ),
}

# name -> (floor, ceiling) per thread count
ENCODINGS_THRESHOLDS = {
    "decimal_double_product": ({1: 1.92}, {1: 289_100_000}),
    "decimal_grouped": ({1: 1.67}, {1: 508_500_000}),
    "date_range": ({1: 1.62, 4: 1.57}, {1: 89_300_000, 4: 91_600_000}),
    "date_year_groups": ({1: 1.65, 4: 1.61}, {1: 257_000_000, 4: 259_500_000}),
    "dictionary_case": ({1: 1.14, 4: 1.16}, {1: 170_700_000, 4: 172_500_000}),
    "dictionary_contains": ({1: 4.79, 4: 4.66}, {1: 474_700_000, 4: 476_900_000}),
    "dictionary_groups": ({1: 1.40, 4: 1.40}, {1: 212_900_000, 4: 216_300_000}),
    "dictionary_groups_filtered": ({1: 1.07, 4: 1.08}, {1: 307_400_000, 4: 311_200_000}),
    "nullable_groups": ({1: 1.47, 4: 1.54}, {1: 324_000_000, 4: 326_900_000}),
    "nullable_min_max": ({1: 1.47, 4: 1.47}, {1: 348_600_000, 4: 350_400_000}),
    "narrow_integers": ({1: 2.89, 4: 2.85}, {1: 97_100_000, 4: 99_100_000}),
    "double_filter": ({1: 1.13}, {1: 248_200_000}),
    "double_range": ({1: 0.96, 4: 1.02}, {1: 147_600_000, 4: 150_100_000}),
    "dimension_join": ({1: 0.98, 4: 0.99}, {1: 265_800_000, 4: 268_700_000}),
    "dimension_string_groups": ({1: 1.01, 4: 1.07}, {1: 342_700_000, 4: 349_800_000}),
    "semi_join": ({1: 1.00, 4: 1.03}, {1: 205_000_000, 4: 207_300_000}),
    "anti_join": ({1: 1.37, 4: 1.44}, {1: 128_700_000, 4: 131_900_000}),
    "selective_string_beside_arithmetic": ({1: 1.02, 4: 1.06}, {1: 298_700_000, 4: 301_500_000}),
    "integer_in_list": ({1: 1.00, 4: 1.00}, {1: 169_900_000, 4: 173_900_000}),
    "dictionary_or_nullable": ({1: 1.12, 4: 1.13}, {1: 314_400_000, 4: 316_000_000}),
    "nullable_coalesce": ({1: 1.78, 4: 1.81}, {1: 205_000_000, 4: 207_400_000}),
    "modulo_groups": ({1: 1.60, 4: 1.60}, {1: 283_800_000, 4: 286_600_000}),
    "distinct_count": ({1: 1.40, 4: 1.42}, {1: 280_700_000, 4: 282_700_000}),
    "filtered_top_n": ({1: 0.91, 4: 0.90}, {1: 255_100_000, 4: 257_900_000}),
    "dictionary_prefix": ({1: 3.72, 4: 3.67}, {1: 447_700_000, 4: 452_900_000}),
    "integer_case": ({1: 1.65, 4: 1.60}, {1: 170_800_000, 4: 173_100_000}),
    "double_case": ({1: 1.64, 4: 1.62}, {1: 254_100_000, 4: 256_600_000}),
    "case_null_sums": ({1: 1.56, 4: 1.58}, {1: 174_700_000, 4: 176_800_000}),
    "case_null_groups": ({1: 1.37, 4: 1.36}, {1: 325_100_000, 4: 327_300_000}),
    "case_null_counts": ({1: 1.56, 4: 1.58}, {1: 242_100_000, 4: 244_200_000}),
    "case_null_count_sums": ({1: 1.60, 4: 1.61}, {1: 133_800_000, 4: 135_800_000}),
    "aggregate_filter_groups": ({1: 1.53, 4: 1.56}, {1: 377_400_000, 4: 380_100_000}),
    "aggregate_filter_sums": ({1: 1.59, 4: 1.65}, {1: 133_500_000, 4: 135_800_000}),
    "aggregate_filter_random_groups": ({1: 1.56, 4: 1.58}, {1: 374_200_000, 4: 376_900_000}),
    "aggregate_filter_random_sums": ({1: 1.34, 4: 1.38}, {1: 112_500_000, 4: 114_600_000}),
    "validity_only_filter_sums": ({1: 1.29, 4: 1.33}, {1: 320_300_000, 4: 322_200_000}),
    "random_filter_groups": ({1: 1.72, 4: 1.70}, {1: 284_300_000, 4: 287_500_000}),
    "random_filter_distinct": ({1: 1.36, 4: 1.41}, {1: 253_500_000, 4: 255_600_000}),
    "validity_only_filter": ({1: 1.00, 4: 1.00}, {1: 141_700_000, 4: 143_500_000}),
    "random_filter_sums": ({1: 1.77, 4: 1.79}, {1: 157_500_000, 4: 159_900_000}),
    "expression_key_groups": ({1: 1.69, 4: 1.67}, {1: 288_000_000, 4: 307_300_000}),
    "expression_key_filter_counts": ({1: 1.82, 4: 1.78}, {1: 389_200_000, 4: 408_600_000}),
    "narrow_between": ({1: 1.76, 4: 1.86}, {1: 54_900_000, 4: 55_500_000}),
    "nullable_key_join": ({1: 1.69, 4: 1.70}, {1: 1_385_000_000, 4: 1_389_600_000}),
    "random_key_groups": ({1: 1.51, 4: 1.44}, {1: 225_200_000, 4: 253_900_000}),
    "random_key_counts": ({1: 1.59, 4: 1.59}, {1: 179_400_000, 4: 203_500_000}),
    "random_multi_key_groups": ({1: 1.18, 4: 0.89}, {1: 1_509_800_000, 4: 3_184_800_000}),
}

ENCODINGS_WORKLOADS = tuple(
    {
        "name": name,
        "setup_sql": ENCODINGS_SETUP_SQL,
        "sql": sql,
        "floor": ENCODINGS_THRESHOLDS[name][0],
        "ceiling": ENCODINGS_THRESHOLDS[name][1],
        "compiled": compiled,
    }
    for name, (sql, compiled) in ENCODINGS_QUERIES.items()
)

# TPC-H at scale factor 10: query -> (floors, ceilings) by thread count
TPCH_THRESHOLDS = {
    "q01": ({1: 2.05, 8: 2.01}, {1: 4_998_400_000, 8: 5_008_900_000}),
    "q02": ({1: 0.98, 8: 0.89}, {1: 357_700_000, 8: 422_400_000}),
    "q03": ({1: 1.06, 8: 1.05}, {1: 3_063_200_000, 8: 3_175_500_000}),
    "q04": ({1: 1.12, 8: 1.16}, {1: 2_372_800_000, 8: 2_393_800_000}),
    "q05": ({1: 1.16, 8: 1.18}, {1: 2_770_400_000, 8: 2_858_700_000}),
    "q06": ({1: 1.46, 8: 1.48}, {1: 1_569_400_000, 8: 1_571_300_000}),
    "q07": ({1: 1.12, 8: 1.14}, {1: 3_014_700_000, 8: 3_099_700_000}),
    "q08": ({1: 1.02, 8: 1.12}, {1: 2_715_200_000, 8: 2_693_500_000}),
    "q09": ({1: 1.25, 8: 1.20}, {1: 6_048_600_000, 8: 6_209_800_000}),
    "q10": ({1: 1.10, 8: 1.08}, {1: 4_445_100_000, 8: 4_828_300_000}),
    "q11": ({1: 1.28, 8: 1.14}, {1: 522_600_000, 8: 686_200_000}),
    "q12": ({1: 1.21, 8: 1.25}, {1: 3_155_100_000, 8: 3_197_300_000}),
    "q13": ({1: 4.84, 8: 3.86}, {1: 3_306_000_000, 8: 4_378_200_000}),
    "q14": ({1: 1.09, 8: 1.13}, {1: 1_897_200_000, 8: 1_974_600_000}),
    "q15": ({1: 1.35, 8: 1.36}, {1: 1_231_200_000, 8: 1_300_000_000}),
    "q16": ({1: 0.98, 8: 0.95}, {1: 1_419_900_000, 8: 2_478_600_000}),
    "q17": ({1: 1.03, 8: 1.08}, {1: 2_531_300_000, 8: 2_580_200_000}),
    "q18": ({1: 2.56, 8: 2.55}, {1: 5_798_300_000, 8: 5_955_500_000}),
    "q19": ({1: 1.59, 8: 1.59}, {1: 966_400_000, 8: 1_036_500_000}),
    "q20": ({1: 1.13, 8: 1.05}, {1: 1_820_600_000, 8: 1_978_500_000}),
    "q21": ({1: 0.98, 8: 0.97}, {1: 7_248_900_000, 8: 7_369_600_000}),
    "q22": ({1: 1.01, 8: 1.00}, {1: 2_022_800_000, 8: 2_050_800_000}),
}
# Queries the cost model leaves to DuckDB's operators on a thread count: held to native instructions instead of a floor
TPCH_DECLINED: set[tuple[str, int]] = set()
TPCH_QUERY_DIRECTORY = Path(__file__).resolve().parents[2] / "extension" / "tpch" / "dbgen" / "queries"

TPCH_WORKLOADS = tuple(
    {
        "name": query,
        "setup_sql": "CALL dbgen(sf=10);",
        "sql": (TPCH_QUERY_DIRECTORY / f"{query}.sql").read_text(encoding="utf-8").strip().rstrip(";"),
        "floor": floors,
        "ceiling": ceilings,
        "compiled": {threads: (query, threads) not in TPCH_DECLINED for threads in floors},
    }
    for query, (floors, ceilings) in TPCH_THRESHOLDS.items()
)

# The suite and thread count of every performance gate the guard runs
PERFORMANCE_GATES = (("generic", 1), ("generic", 4), ("encodings", 1), ("encodings", 4), ("tpch", 1), ("tpch", 8))
