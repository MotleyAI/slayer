"""Byte-equivalence golden snapshots.

Per Codex finding #4, the existing ``TestMultiDialectGeneration`` suite
in ``tests/test_sql_generator.py`` mostly checks substrings, not full SQL
equality. This file pins **full** emitted SQL for representative queries
on each Tier-1 dialect.

Snapshots are captured from the **typed pipeline** (``SlayerQueryEngine``
via :func:`tests._engine_helpers._engine_generate`), which is the sole
supported code path now that the legacy generator stack is gone. They
must remain unchanged unless emission is deliberately altered.

If a snapshot ever drifts, something has accidentally changed emitted
SQL — which would silently break downstream consumers that have stored
explain plans, materialised views keyed on SQL hashes, or parsed-AST
caches.
"""

from __future__ import annotations

import re

import pytest

from slayer.core.enums import DataType, TimeGranularity
from slayer.core.field_expression import DialectEntry, ExpressionObject
from slayer.core.models import DatasetField, SlayerDataset
from slayer.core.query import QueryDimension, QueryMetric, SlayerQuery, TimeDimension

from tests._engine_helpers import _engine_generate


async def _gen(dialect: str, query: SlayerQuery, dataset: SlayerDataset) -> str:
    return await _engine_generate(query=query, dataset=dataset, dialect=dialect)


# ---------------------------------------------------------------------------
# Basic aggregation — COUNT(*), SUM(...), GROUP BY dim
# ---------------------------------------------------------------------------


_BASIC_QUERY = SlayerQuery(
    population="orders",
    metrics=[QueryMetric(metric="count(orders.*)"), QueryMetric(metric="sum(orders.revenue)")],
    dimensions=[QueryDimension(field="orders.status")],
)


@pytest.mark.parametrize(
    "dialect,expected",
    [
        # Inferred integer results retain native range; the DOUBLE source
        # still drives the existing floating-point result cast.
        (
            "postgres",
            'SELECT\n'
            '  orders.status AS "orders.status",\n'
            '  COUNT(*) AS "orders._count",\n'
            '  CAST(SUM(orders.amount) AS DOUBLE PRECISION) AS "orders.revenue_sum"\n'
            'FROM public.orders AS orders\n'
            'GROUP BY\n'
            '  orders.status\n'
            'ORDER BY\n'
            '  "orders.status" ASC',
        ),
        (
            "sqlite",
            'SELECT\n'
            '  orders.status AS "orders.status",\n'
            '  COUNT(*) AS "orders._count",\n'
            '  CAST(SUM(orders.amount) AS REAL) AS "orders.revenue_sum"\n'
            'FROM public.orders AS orders\n'
            'GROUP BY\n'
            '  orders.status\n'
            'ORDER BY\n'
            '  "orders.status" ASC NULLS LAST',
        ),
        (
            "duckdb",
            'SELECT\n'
            '  orders.status AS "orders.status",\n'
            '  COUNT(*) AS "orders._count",\n'
            '  CAST(SUM(orders.amount) AS DOUBLE) AS "orders.revenue_sum"\n'
            'FROM public.orders AS orders\n'
            'GROUP BY\n'
            '  orders.status\n'
            'ORDER BY\n'
            '  "orders.status" ASC',
        ),
        (
            "clickhouse",
            'SELECT\n'
            '  orders.status AS "orders.status",\n'
            '  COUNT(*) AS "orders._count",\n'
            '  CAST(SUM(orders.amount) AS Nullable(Float64)) AS "orders.revenue_sum"\n'
            'FROM public.orders AS orders\n'
            'GROUP BY\n'
            '  orders.status\n'
            'ORDER BY\n'
            '  orders.status ASC',
        ),
        (
            "mysql",
            "SELECT\n"
            "  orders.status AS `orders.status`,\n"
            "  COUNT(*) AS `orders._count`,\n"
            "  CAST(SUM(orders.amount) AS DOUBLE) AS `orders.revenue_sum`\n"
            "FROM public.orders AS orders\n"
            "GROUP BY\n"
            "  orders.status\n"
            'ORDER BY\n'
            '  CASE WHEN `orders.status` IS NULL THEN 1 ELSE 0 END ASC,\n'
            '  `orders.status` ASC',
        ),
        (
            # T-SQL bracketed dotted aliases are mangled
            # via TsqlDialect.rewrite_emitted_sql so T-SQL's ORDER BY
            # resolver can match the SELECT alias. ``orders.status``
            # encodes to ``orders___status``; ``orders._count`` (with
            # its literal leading underscore) encodes to
            # ``orders____count`` (3 underscores from the dot + 1
            # literal leading underscore).
            "tsql",
            "SELECT\n"
            "  orders.status AS [orders___status],\n"
            "  COUNT(*) AS [orders____count],\n"
            "  CAST(SUM(orders.amount) AS FLOAT) AS [orders___revenue_sum]\n"
            "FROM public.orders AS orders\n"
            "GROUP BY\n"
            "  orders.status\n"
            'ORDER BY\n'
            '  [orders___status] ASC',
        ),
    ],
)
async def test_byte_equivalence_basic_query(
    dialect: str, expected: str, orders_dataset: SlayerDataset
) -> None:
    sql = await _gen(dialect, _BASIC_QUERY, orders_dataset)
    assert sql == expected


# ---------------------------------------------------------------------------
# DATE_TRUNC by month — covers SQLite STRFTIME, T-SQL DATETRUNC, MySQL CONCAT
# ---------------------------------------------------------------------------


_TRUNC_QUERY = SlayerQuery(
    population="orders",
    metrics=[QueryMetric(metric="sum(orders.revenue)")],
    time_dimensions=[TimeDimension(field="orders.created_at", granularity=TimeGranularity.MONTH)],
)


@pytest.mark.parametrize(
    "dialect,expected",
    [
        (
            "postgres",
            'SELECT\n'
            '  DATE_TRUNC(\'MONTH\', CAST(orders.created_at AS TIMESTAMP)) AS "orders.created_at",\n'
            '  CAST(SUM(orders.amount) AS DOUBLE PRECISION) AS "orders.revenue_sum"\n'
            'FROM public.orders AS orders\n'
            'GROUP BY\n'
            '  DATE_TRUNC(\'MONTH\', CAST(orders.created_at AS TIMESTAMP))\n'
            'ORDER BY\n'
            '  "orders.created_at" ASC',
        ),
        (
            "sqlite",
            'SELECT\n'
            '  STRFTIME(\'%Y-%m-01 00:00:00\', orders.created_at) AS "orders.created_at",\n'
            '  CAST(SUM(orders.amount) AS REAL) AS "orders.revenue_sum"\n'
            'FROM public.orders AS orders\n'
            'GROUP BY\n'
            '  STRFTIME(\'%Y-%m-01 00:00:00\', orders.created_at)\n'
            'ORDER BY\n'
            '  "orders.created_at" ASC NULLS LAST',
        ),
        (
            "duckdb",
            'SELECT\n'
            '  DATE_TRUNC(\'MONTH\', CAST(orders.created_at AS TIMESTAMP)) AS "orders.created_at",\n'
            '  CAST(SUM(orders.amount) AS DOUBLE) AS "orders.revenue_sum"\n'
            'FROM public.orders AS orders\n'
            'GROUP BY\n'
            '  DATE_TRUNC(\'MONTH\', CAST(orders.created_at AS TIMESTAMP))\n'
            'ORDER BY\n'
            '  "orders.created_at" ASC',
        ),
        (
            # ClickHouse accepts both ``dateTrunc`` and ``DATE_TRUNC``; sqlglot
            # now emits the canonical lowercase ClickHouse form.
            "clickhouse",
            'SELECT\n'
            '  toDateTime64(dateTrunc(\'MONTH\', toDateTime64(orders.created_at, 6)), 6) AS "orders.created_at",\n'
            '  CAST(SUM(orders.amount) AS Nullable(Float64)) AS "orders.revenue_sum"\n'
            'FROM public.orders AS orders\n'
            'GROUP BY\n'
            '  toDateTime64(dateTrunc(\'MONTH\', toDateTime64(orders.created_at, 6)), 6)\n'
            'ORDER BY\n'
            '  toDateTime64(dateTrunc(\'MONTH\', toDateTime64(orders.created_at, 6)), 6) ASC',
        ),
        (
            "mysql",
            "SELECT\n"
            "  CAST(STR_TO_DATE(\n"
            "    CONCAT(YEAR(CAST(orders.created_at AS DATETIME)), ' ', MONTH(CAST(orders.created_at AS DATETIME)), ' 1'),\n"
            "    '%Y %c %e'\n"
            "  ) AS DATETIME) AS `orders.created_at`,\n"
            "  CAST(SUM(orders.amount) AS DOUBLE) AS `orders.revenue_sum`\n"
            "FROM public.orders AS orders\n"
            "GROUP BY\n"
            "  CAST(STR_TO_DATE(\n"
            "    CONCAT(YEAR(CAST(orders.created_at AS DATETIME)), ' ', MONTH(CAST(orders.created_at AS DATETIME)), ' 1'),\n"
            "    '%Y %c %e'\n"
            "  ) AS DATETIME)\n"
            'ORDER BY\n'
            "  CASE WHEN `orders.created_at` IS NULL THEN 1 ELSE 0 END ASC,\n"
            "  `orders.created_at` ASC",
        ),
        (
            # Bracketed dotted aliases mangled.
            "tsql",
            "SELECT\n"
            "  DATETRUNC(month, orders.created_at) AS [orders___created_at],\n"
            "  CAST(SUM(orders.amount) AS FLOAT) AS [orders___revenue_sum]\n"
            "FROM public.orders AS orders\n"
            "GROUP BY\n"
            "  DATETRUNC(month, orders.created_at)\n"
            'ORDER BY\n'
            '  [orders___created_at] ASC',
        ),
    ],
)
async def test_byte_equivalence_date_trunc_month(
    dialect: str, expected: str, orders_dataset: SlayerDataset
) -> None:
    sql = await _gen(dialect, _TRUNC_QUERY, orders_dataset)
    assert sql == expected


# ---------------------------------------------------------------------------
# Median — sqlite/duckdb/clickhouse all use sqlglot transpilation of exp.Median;
# postgres uses PERCENTILE_CONT(0.5) WITHIN GROUP; MySQL/T-SQL read a window subquery.
# ---------------------------------------------------------------------------


_MEDIAN_QUERY = SlayerQuery(
    population="orders",
    metrics=[QueryMetric(metric="median(orders.revenue)")],
    dimensions=[QueryDimension(field="orders.status")],
)


@pytest.mark.parametrize(
    "dialect,expected",
    [
        (
            "postgres",
            'SELECT\n'
            '  orders.status AS "orders.status",\n'
            '  CAST(PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY\n'
            '    orders.amount) AS DOUBLE PRECISION) AS "orders.revenue_median"\n'
            'FROM public.orders AS orders\n'
            'GROUP BY\n'
            '  orders.status\n'
            'ORDER BY\n'
            '  "orders.status" ASC',
        ),
        (
            "sqlite",
            'SELECT\n'
            '  orders.status AS "orders.status",\n'
            '  CAST(PERCENTILE_CONT(orders.amount, 0.5) AS REAL) AS "orders.revenue_median"\n'
            'FROM public.orders AS orders\n'
            'GROUP BY\n'
            '  orders.status\n'
            'ORDER BY\n'
            '  "orders.status" ASC NULLS LAST',
        ),
        (
            "duckdb",
            'SELECT\n'
            '  orders.status AS "orders.status",\n'
            '  CAST(QUANTILE_CONT(CAST(orders.amount AS DOUBLE), 0.5\n'
            '  ORDER BY\n'
            '    CAST(orders.amount AS DOUBLE)) AS DOUBLE) AS "orders.revenue_median"\n'
            'FROM public.orders AS orders\n'
            'GROUP BY\n'
            '  orders.status\n'
            'ORDER BY\n'
            '  "orders.status" ASC',
        ),
        (
            "clickhouse",
            'SELECT\n'
            '  orders.status AS "orders.status",\n'
            '  CAST(CASE\n'
            '    WHEN COUNT(orders.amount) = 0\n'
            '    THEN NULL\n'
            '    ELSE quantileExactInclusive(0.5)(orders.amount)\n'
            '  END AS Nullable(Float64)) AS "orders.revenue_median"\n'
            'FROM public.orders AS orders\n'
            'GROUP BY\n'
            '  orders.status\n'
            'ORDER BY\n'
            '  orders.status ASC',
        ),
        (
            "mysql",
            'SELECT\n'
            '  __slayer_os.__slayer_o0 AS `orders.status`,\n'
            '  CAST(MAX(\n'
            '    CASE\n'
            '      WHEN __slayer_os.__slayer_o1 = FLOOR(1 + 0.5 * (\n'
            '        __slayer_os.__slayer_o2 - 1\n'
            '      ))\n'
            '      AND NOT __slayer_os.__slayer_o3 IS NULL\n'
            '      THEN __slayer_os.__slayer_o3\n'
            '    END\n'
            '  ) + (\n'
            '    1 + 0.5 * (\n'
            '      MAX(__slayer_os.__slayer_o2) - 1\n'
            '    ) - FLOOR(1 + 0.5 * (\n'
            '      MAX(__slayer_os.__slayer_o2) - 1\n'
            '    ))\n'
            '  ) * (\n'
            '    MAX(\n'
            '      CASE\n'
            '        WHEN __slayer_os.__slayer_o1 = CEIL(1 + 0.5 * (\n'
            '          __slayer_os.__slayer_o2 - 1\n'
            '        ))\n'
            '        AND NOT __slayer_os.__slayer_o3 IS NULL\n'
            '        THEN __slayer_os.__slayer_o3\n'
            '      END\n'
            '    ) - MAX(\n'
            '      CASE\n'
            '        WHEN __slayer_os.__slayer_o1 = FLOOR(1 + 0.5 * (\n'
            '          __slayer_os.__slayer_o2 - 1\n'
            '        ))\n'
            '        AND NOT __slayer_os.__slayer_o3 IS NULL\n'
            '        THEN __slayer_os.__slayer_o3\n'
            '      END\n'
            '    )\n'
            '  ) AS DOUBLE) AS `orders.revenue_median`\n'
            'FROM (\n'
            '  SELECT\n'
            '    orders.status AS __slayer_o0,\n'
            '    ROW_NUMBER() OVER (\n'
            '      PARTITION BY orders.status, CASE WHEN orders.amount IS NULL THEN 1 ELSE 0 END\n'
            '      ORDER BY orders.amount\n'
            '    ) AS __slayer_o1,\n'
            '    COUNT(orders.amount) OVER (PARTITION BY orders.status) AS __slayer_o2,\n'
            '    orders.amount AS __slayer_o3\n'
            '  FROM public.orders AS orders\n'
            ') AS __slayer_os\n'
            'GROUP BY\n'
            '  __slayer_os.__slayer_o0\n'
            'ORDER BY\n'
            '  CASE WHEN `orders.status` IS NULL THEN 1 ELSE 0 END ASC,\n'
            '  `orders.status` ASC',
        ),
        (
            "tsql",
            'SELECT\n'
            '  __slayer_os.__slayer_o0 AS [orders___status],\n'
            '  CAST(MAX(__slayer_os.__slayer_o1) AS FLOAT) AS [orders___revenue_median]\n'
            'FROM (\n'
            '  SELECT\n'
            '    orders.status AS __slayer_o0,\n'
            '    PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY\n'
            '      orders.amount) OVER (PARTITION BY orders.status) AS __slayer_o1\n'
            '  FROM public.orders AS orders\n'
            ') AS __slayer_os\n'
            'GROUP BY\n'
            '  __slayer_os.__slayer_o0\n'
            'ORDER BY\n'
            '  [orders___status] ASC',
        ),
    ],
)
async def test_byte_equivalence_median(
    dialect: str, expected: str, orders_dataset: SlayerDataset
) -> None:
    sql = await _gen(dialect, _MEDIAN_QUERY, orders_dataset)
    assert sql == expected




# ---------------------------------------------------------------------------
# Percentile — same dialect divergence as median, different p value
# ---------------------------------------------------------------------------


_PCT_QUERY = SlayerQuery(
    population="orders",
    metrics=[QueryMetric(metric="percentile(orders.revenue, p=0.95)")],
    dimensions=[QueryDimension(field="orders.status")],
)


@pytest.mark.parametrize(
    "dialect,expected",
    [
        (
            "postgres",
            'SELECT\n'
            '  orders.status AS "orders.status",\n'
            '  CAST(PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY\n'
            '    orders.amount) AS DOUBLE PRECISION) AS "orders.revenue_percentile_p_0_95"\n'
            'FROM public.orders AS orders\n'
            'GROUP BY\n'
            '  orders.status\n'
            'ORDER BY\n'
            '  "orders.status" ASC',
        ),
        (
            "sqlite",
            'SELECT\n'
            '  orders.status AS "orders.status",\n'
            '  CAST(PERCENTILE_CONT(orders.amount, 0.95) AS REAL) AS "orders.revenue_percentile_p_0_95"\n'
            'FROM public.orders AS orders\n'
            'GROUP BY\n'
            '  orders.status\n'
            'ORDER BY\n'
            '  "orders.status" ASC NULLS LAST',
        ),
        (
            "duckdb",
            'SELECT\n'
            '  orders.status AS "orders.status",\n'
            '  CAST(QUANTILE_CONT(CAST(orders.amount AS DOUBLE), 0.95\n'
            '  ORDER BY\n'
            '    CAST(orders.amount AS DOUBLE)) AS DOUBLE) AS "orders.revenue_percentile_p_0_95"\n'
            'FROM public.orders AS orders\n'
            'GROUP BY\n'
            '  orders.status\n'
            'ORDER BY\n'
            '  "orders.status" ASC',
        ),
        (
            "clickhouse",
            'SELECT\n'
            '  orders.status AS "orders.status",\n'
            '  CAST(CASE\n'
            '    WHEN COUNT(orders.amount) = 0\n'
            '    THEN NULL\n'
            '    ELSE quantileExactInclusive(0.95)(orders.amount)\n'
            '  END AS Nullable(Float64)) AS "orders.revenue_percentile_p_0_95"\n'
            'FROM public.orders AS orders\n'
            'GROUP BY\n'
            '  orders.status\n'
            'ORDER BY\n'
            '  orders.status ASC',
        ),
    ],
)
async def test_byte_equivalence_percentile(
    dialect: str, expected: str, orders_dataset: SlayerDataset
) -> None:
    sql = await _gen(dialect, _PCT_QUERY, orders_dataset)
    assert sql == expected


# ---------------------------------------------------------------------------
# CORR — covers native (postgres/sqlite/duckdb/clickhouse) vs decomposition
# formula (mysql/tsql with different stddev/var names).
# ---------------------------------------------------------------------------


_CORR_QUERY = SlayerQuery(
    population="orders",
    metrics=[QueryMetric(metric="corr(orders.revenue, other=orders.quantity)")],
    dimensions=[QueryDimension(field="orders.status")],
)


@pytest.mark.parametrize("dialect", ["postgres", "sqlite", "duckdb", "clickhouse"])
async def test_byte_equivalence_corr_native(
    dialect: str, orders_dataset: SlayerDataset
) -> None:
    """All 4 dialects emit native ``CORR(amount, quantity)`` directly —
    no variance-decomposition fallback."""
    sql = await _gen(dialect, _CORR_QUERY, orders_dataset)
    assert "CORR(orders.amount, orders.quantity)" in sql


async def test_byte_equivalence_corr_mysql_decomposition(
    orders_dataset: SlayerDataset,
) -> None:
    """MySQL emits the full variance-decomposition formula. Pin the
    structural shape: VAR_SAMP triplet, STDDEV_SAMP product, NULLIF guard."""
    sql = await _gen("mysql", _CORR_QUERY, orders_dataset)
    # Triplet of VAR_SAMP calls for the (x+y), x, y legs
    assert sql.count("VAR_SAMP(") == 3
    # Pair of STDDEV_SAMP calls in the denominator
    assert sql.count("STDDEV_SAMP(") == 2
    # NULLIF guards against zero denominator
    assert "NULLIF(" in sql
    # NULL-cross-guard pattern
    assert "IS NULL" in sql
    # Division by literal 2 (the formula constant)
    assert "/ 2" in sql


async def test_byte_equivalence_corr_tsql_decomposition(
    orders_dataset: SlayerDataset,
) -> None:
    """T-SQL emits the same decomposition formula but with VAR / STDEV
    (T-SQL canonical names) instead of MySQL's VAR_SAMP / STDDEV_SAMP."""
    sql = await _gen("tsql", _CORR_QUERY, orders_dataset)
    # T-SQL VAR (sample) — 3 calls for (x+y), x, y
    assert sql.count("VAR(") == 3
    # T-SQL STDEV (sample) — 2 calls in the denominator
    assert sql.count("STDEV(") == 2
    assert "NULLIF(" in sql
    # T-SQL must NOT use the Postgres-canonical names
    assert "STDDEV_SAMP" not in sql
    assert "VAR_SAMP" not in sql


# ---------------------------------------------------------------------------
# Time-shift CTE — covers shifted sub-query with dialect-specific
# INTERVAL (Postgres) / DATE-modifier (SQLite) / DATEADD (T-SQL) arithmetic.
# ---------------------------------------------------------------------------


_TIME_SHIFT_QUERY = SlayerQuery(
    population="orders",
    metrics=[
        QueryMetric(metric="time_shift(sum(orders.revenue), -1, 'month')", alias="rev_prev"),
    ],
    time_dimensions=[
        TimeDimension(field="orders.created_at", granularity=TimeGranularity.MONTH),
    ],
)


async def test_byte_equivalence_time_shift_postgres(orders_dataset: SlayerDataset) -> None:
    sql = await _gen("postgres", _TIME_SHIFT_QUERY, orders_dataset)
    # Postgres uses INTERVAL '1 MONTH' arithmetic
    assert "INTERVAL '1 MONTH'" in sql
    assert "DATE_TRUNC('MONTH'" in sql
    # The shifted CTE is named after the metric
    assert "shifted_rev_prev AS (" in sql
    # Self-join CTE wires base ↔ shifted by the time-dim alias
    assert "LEFT JOIN shifted_rev_prev" in sql


async def test_byte_equivalence_time_shift_sqlite(orders_dataset: SlayerDataset) -> None:
    sql = await _gen("sqlite", _TIME_SHIFT_QUERY, orders_dataset)
    # SQLite offsets through the month-end-clamping slayer_date_add UDF — no INTERVAL keyword.
    # The join-back offsets the base's (already truncated) bucket start.
    assert """SLAYER_DATE_ADD(base."orders.created_at", -1, 'month')""" in sql
    assert "INTERVAL" not in sql
    assert "STRFTIME('%Y-%m-01 00:00:00'" in sql


async def test_byte_equivalence_time_shift_tsql(orders_dataset: SlayerDataset) -> None:
    sql = await _gen("tsql", _TIME_SHIFT_QUERY, orders_dataset)
    # T-SQL uses DATEADD(unit, val, col) — no INTERVAL. The join-back offsets
    # the base's (already truncated) bucket start.
    assert "DATEADD(MONTH, -1, base.[orders___created_at])" in sql
    assert "INTERVAL" not in sql
    # T-SQL accepts WITH only as a statement prefix, so the
    # CTE chain must be hoisted onto the outer statement rather than left
    # inside ``FROM (...) AS _outer``.
    assert "DATETRUNC(month, " in sql
    assert sql.lstrip().upper().startswith("WITH "), sql
    assert not re.search(r"FROM\s*\(\s*WITH", sql, re.IGNORECASE), sql


# ---------------------------------------------------------------------------
# Cumsum (window-function trailing aggregate) — covers OVER (ORDER BY ...) emission
# ---------------------------------------------------------------------------


_CUMSUM_QUERY = SlayerQuery(
    population="orders",
    metrics=[
        QueryMetric(metric="cumsum(sum(orders.revenue))", alias="cum_rev"),
    ],
    time_dimensions=[
        TimeDimension(field="orders.created_at", granularity=TimeGranularity.MONTH),
    ],
)


@pytest.mark.parametrize(
    "dialect,expected_window",
    [
        # Postgres / SQLite quote with ANSI double quotes.
        # A NULL time bucket is a series of its own (semantics Axiom 11.3).
        ("postgres", 'SUM("orders.revenue_sum") OVER (\n      PARTITION BY CASE WHEN "orders.created_at" IS NULL '
                     'THEN 1 ELSE 0 END\n      ORDER BY "orders.created_at"\n    )'),
        ("sqlite", 'SUM("orders.revenue_sum") OVER (\n      PARTITION BY CASE WHEN "orders.created_at" IS NULL '
                   'THEN 1 ELSE 0 END\n      ORDER BY "orders.created_at"\n    )'),
        # T-SQL quotes with brackets AND mangles the
        # dotted aliases to underscore form so the ORDER BY resolver
        # can match the SELECT alias.
        ("tsql", "SUM([orders___revenue_sum]) OVER (\n      PARTITION BY CASE WHEN [orders___created_at] IS NULL "
                 "THEN 1 ELSE 0 END\n      ORDER BY [orders___created_at]\n    )"),
    ],
)
async def test_byte_equivalence_cumsum_window_emission(
    dialect: str, expected_window: str, orders_dataset: SlayerDataset
) -> None:
    """Cumsum emits the same OVER (ORDER BY ...) window shape on every
    dialect; only the identifier quoting (and alias mangling on T-SQL)
    differs."""
    sql = await _gen(dialect, _CUMSUM_QUERY, orders_dataset)
    assert expected_window in sql


# ---------------------------------------------------------------------------
# json_extract via DatasetField.sql — covers SQLite JSON-rewrite + the per-dialect
# emission differences (Postgres JSON_EXTRACT_PATH, T-SQL ISNULL(JSON_QUERY/VALUE))
# ---------------------------------------------------------------------------


@pytest.fixture
def orders_dataset_with_json() -> SlayerDataset:
    return SlayerDataset(
        name="orders",
        sql_table="public.orders",
        data_source="test",
        default_time_dimension="created_at",
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.FLOAT, primary_key=True),
            DatasetField(name="created_at", expression="created_at", datatype=DataType.DATETIME),
            DatasetField(
                name="json_data",
                expression=ExpressionObject(nonportable_dialects=[DialectEntry(dialect=d, expression="json_extract(blob, '$.k')") for d in ("POSTGRES", "SQLITE", "TSQL")]),
                datatype=DataType.STRING,
            ),
        ],
    )


_JSON_QUERY = SlayerQuery(
    population="orders",
    metrics=[QueryMetric(metric="count(orders.*)")],
    dimensions=[QueryDimension(field="orders.json_data")],
)


async def test_byte_equivalence_json_extract_sqlite_uses_function_form(
    orders_dataset_with_json: SlayerDataset,
) -> None:
    """SQLite's JSON-extract rewrite produces the
    JSON_EXTRACT(orders.blob, '$.k') function form (not the ``->``
    operator) — required so equality matches against bare-string literals
    work.

    The typed pipeline qualifies bare column references inside
    ``DatasetField.sql`` with the owning dataset's alias, so the argument is
    ``orders.blob`` rather than the legacy generator's unqualified
    ``blob``. Same column, same table — ``FROM public.orders AS orders``
    is the only relation in scope."""
    sql = await _gen("sqlite", _JSON_QUERY, orders_dataset_with_json)
    assert "JSON_EXTRACT(orders.blob, '$.k')" in sql
    # SQLite ``->`` operator must NOT appear (would silently return quoted form)
    assert " -> " not in sql


async def test_byte_equivalence_json_extract_postgres_uses_path_form(
    orders_dataset_with_json: SlayerDataset,
) -> None:
    """Postgres emits JSON_EXTRACT_PATH(orders.blob, 'k') — sqlglot's
    translation, with the typed pipeline's dataset-alias qualification on
    the bare ``blob`` reference."""
    sql = await _gen("postgres", _JSON_QUERY, orders_dataset_with_json)
    assert "JSON_EXTRACT_PATH(orders.blob, 'k')" in sql


async def test_byte_equivalence_json_extract_tsql_uses_isnull_pair(
    orders_dataset_with_json: SlayerDataset,
) -> None:
    """T-SQL emits ISNULL(JSON_QUERY(...), JSON_VALUE(...)) — handles both
    object and scalar paths. As on the other dialects, the typed pipeline
    qualifies the bare ``blob`` reference with the dataset alias.

    NOTE: the typed pipeline currently emits this pair wrapped in a
    redundant outer ``ISNULL(<pair>, <pair>)``. That doubling is a
    sqlglot T-SQL round-trip artefact (``exp.JSONExtract`` renders to
    ``ISNULL(JSON_QUERY, JSON_VALUE)``, which re-parses to
    ``Coalesce(JSONExtract, JSONExtractScalar)`` and re-renders doubled),
    NOT intended emission — it is deliberately *not* asserted here so a
    fix does not have to touch this test."""
    sql = await _gen("tsql", _JSON_QUERY, orders_dataset_with_json)
    assert (
        "ISNULL(JSON_QUERY(orders.blob, '$.k'), JSON_VALUE(orders.blob, '$.k'))"
        in sql
    )
