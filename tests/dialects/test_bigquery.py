"""BigqueryDialect unit tests."""

from __future__ import annotations

import json
import math
import re
import tempfile
from typing import Any, Optional, cast
from unittest.mock import patch

import duckdb
import pytest
import sqlglot
from sqlglot import exp
from sqlglot.expressions.core import Expr, Expression

from slayer.core.enums import DataType, TimeGranularity
from slayer.core.errors import ExplainUnsupportedError, FieldExpressionError, WindowFunctionError
from slayer.core.models import Aggregation, DatasetField, DatasourceConfig, SlayerDataset
from slayer.core.query import OrderItem, QueryDimension, QueryMetric, SlayerQuery, TimeDimension
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.database.engine_factory import client_cache_key
from slayer.sql.dialects import (
    BigqueryDialect,
    PostgresDialect,
    SqlDialect,
    dialect_for_ds_type,
    get_dialect,
)
from slayer.database.client import DelegatingSqlClient, ExecutionResult, ResultColumnType, SlayerSQLClient
from slayer.sql.template_type import template_result_type
from slayer.storage.yaml_storage import YAMLStorage

from tests import _emitted_reparse_law as emitted_reparse_law
from tests._dev1915_fixtures import gen as dev1915_gen, month_td as dev1915_month_td, q as dev1915_q
from tests._dev1965_fixtures import cumsum_chain, gen, outer_order, parse
from tests._engine_helpers import _engine_generate
from tests._name_encoding import encoded_sql


# Registry / scalar config


def test_registry_lookup_by_sqlglot_name() -> None:
    """``get_dialect("bigquery")`` returns a ``BigqueryDialect`` instance."""
    assert isinstance(get_dialect("bigquery"), BigqueryDialect)


def test_bigquery_dialect_lives_in_dedicated_module() -> None:
    """BigqueryDialect lives in its own module."""
    assert BigqueryDialect.__module__ == "slayer.sql.dialects.bigquery", (
        f"BigqueryDialect must live in slayer.sql.dialects.bigquery — got "
        f"{BigqueryDialect.__module__!r}. Tier-1 promotion plan item 2."
    )


def test_registry_lookup_by_ds_type() -> None:
    """``dialect_for_ds_type("bigquery")`` returns the same singleton."""
    assert isinstance(dialect_for_ds_type("bigquery"), BigqueryDialect)


def test_sqlglot_name() -> None:
    assert BigqueryDialect().sqlglot_name == "bigquery"


def test_ds_type_aliases() -> None:
    assert "bigquery" in BigqueryDialect().ds_type_aliases


def test_explain_prefix_is_none() -> None:
    """BigQuery has no SQL-level EXPLAIN; ``explain_prefix is None`` signals ``explain_statements`` to raise."""
    assert BigqueryDialect().explain_prefix is None


def test_log_native_flags() -> None:
    d = BigqueryDialect()
    assert d.should_use_native_log(10) is True
    assert d.should_use_native_log(2) is False


def test_explain_statements_raise() -> None:
    d = BigqueryDialect()
    with pytest.raises(ExplainUnsupportedError):
        d.explain_statements("SELECT 1")


# build_date_trunc — WEEK_SUNDAY override


def test_bigquery_build_date_trunc_week_sunday_native() -> None:
    """BigQuery's native ``DATE_TRUNC(x, WEEK)`` is Sunday-based, so the generic +1d/-1d shift would double-count."""
    d = BigqueryDialect()
    col = exp.column("ordered_at")
    out = d.build_date_trunc(col_expr=col, granularity=TimeGranularity.WEEK_SUNDAY, operand=DataType.DATETIME)
    sql = out.sql(dialect="bigquery")
    assert "WEEK(SUNDAY)" in sql, f"WEEK(SUNDAY) dropped on emit: {sql}"
    assert "DATE_TRUNC" in sql.upper()
    # Must NOT be the wrong-bucketing shift form.
    assert "INTERVAL" not in sql.upper()


def test_bigquery_build_date_trunc_week_is_monday_anchored() -> None:
    """ISO ``week`` must not use BigQuery's Sunday-based bare ``WEEK``."""
    out = BigqueryDialect().build_date_trunc(
        col_expr=exp.column("ordered_at"), granularity=TimeGranularity.WEEK, operand=DataType.DATETIME,
    )
    assert out.sql(dialect="bigquery") == "DATE_TRUNC(ordered_at, WEEK(MONDAY))"


def test_bigquery_build_date_trunc_non_week_delegates_to_base() -> None:
    """Non-WEEK_SUNDAY granularities fall through to the base DATE_TRUNC."""
    d = BigqueryDialect()
    col = exp.column("ordered_at")
    out = d.build_date_trunc(col_expr=col, granularity=TimeGranularity.MONTH, operand=DataType.DATETIME)
    up = out.sql(dialect="bigquery").upper()
    assert "DATE_TRUNC" in up
    assert "MONTH" in up
    assert "WEEK(SUNDAY)" not in out.sql(dialect="bigquery")


async def test_bigquery_week_sunday_survives_rewrite_emitted_sql() -> None:
    """Emission leaves ``WEEK(SUNDAY)`` untouched and encodes the dotted alias."""
    with tempfile.TemporaryDirectory() as tmp:
        storage = YAMLStorage(base_dir=tmp)
        await storage.save_datasource(DatasourceConfig(name="bq", type="bigquery", database="proj.dataset"))
        await storage.save_dataset(SlayerDataset(name="orders", source="proj.dataset.orders_t", data_source="bq", primary_key=["id"], fields=[
            DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
            DatasetField(name="ordered_at", expression="ordered_at", datatype=DataType.DATE)]))
        engine = SlayerQueryEngine(storage=storage)
        try:
            response = await engine.execute(SlayerQuery(population="orders", time_dimensions=[
                TimeDimension(field="orders.ordered_at", granularity=TimeGranularity.WEEK_SUNDAY)]), dry_run=True)
        finally:
            await engine.aclose()
    assert response.sql is not None
    assert "WEEK(SUNDAY)" in response.sql
    assert "`orders___ordered_at`" in response.sql


# rewrite_emitted_sql — write-side hook


def test_rewrite_emitted_sql_mangles_dotted_alias() -> None:
    """A single dot inside a backticked alias is mangled to ``___``."""
    d = BigqueryDialect()
    sql = "SELECT 1 AS `orders.count`"
    out = encoded_sql(d, sql)
    assert "`orders___count`" in out
    # The dotted form must NOT appear in any backticked identifier.
    assert "`orders.count`" not in out


def test_rewrite_emitted_sql_multi_hop_alias() -> None:
    """Multi-hop aliases like ``orders.products.category`` are fully mangled."""
    d = BigqueryDialect()
    sql = "SELECT 1 AS `orders.products.category`"
    out = encoded_sql(d, sql)
    assert "`orders___products___category`" in out


def test_rewrite_emitted_sql_leaves_non_dotted_backticks_untouched() -> None:
    """Backticked identifiers with no dot are not modified."""
    d = BigqueryDialect()
    sql = "SELECT col FROM `my_table`"
    assert d.rewrite_emitted_sql(sql) == sql


def test_rewrite_emitted_sql_leaves_segmented_fq_table_refs_untouched() -> None:
    """Hyphen-segmented FQ paths are untouched (dots live outside the backticks)."""
    d = BigqueryDialect()
    sql = "SELECT col FROM `bigquery-public-data`.thelook_ecommerce.orders"
    assert d.rewrite_emitted_sql(sql) == sql


def test_rewrite_emitted_sql_false_positive_on_single_backticked_dotted_path() -> None:
    """A single-backticked dotted table path names a physical table: it is read as written."""
    d = BigqueryDialect()
    sql = "SELECT 1 FROM `my_dataset.my_table`"
    assert encoded_sql(d, sql) == sql


def test_rewrite_emitted_sql_idempotent_on_already_mangled() -> None:
    """An already-mangled alias (no dots inside backticks) is left alone."""
    d = BigqueryDialect()
    sql = "SELECT 1 AS `orders___count`"
    assert d.rewrite_emitted_sql(sql) == sql


# decode_result_keys — read-side hook


def test_decode_result_keys_reverses_mangle() -> None:
    """Mangled keys are decoded back to SLayer's dotted alias shape."""
    d = BigqueryDialect()
    rows = [{"orders___count": 42, "orders___products___category": "shoes"}]
    out = d.decode_result_keys(rows)
    assert out == [{"orders.count": 42, "orders.products.category": "shoes"}]


def test_decode_result_keys_empty_rows() -> None:
    """An empty input returns an empty list (cheap fast-path via comprehension)."""
    assert BigqueryDialect().decode_result_keys([]) == []


def test_decode_result_keys_keys_without_separator_are_identity() -> None:
    """Keys that contain neither ``___`` nor a dot are passed through."""
    d = BigqueryDialect()
    rows = [{"plain_col": 1, "another_col": "x"}]
    assert d.decode_result_keys(rows) == rows


def test_decode_corrupts_no_dot_key_with_triple_underscore() -> None:
    """``decode_result_keys`` inverts ``rewrite_emitted_sql`` only on its image."""
    d = BigqueryDialect()
    rows = [{"my___metric": 42}]
    # Documented corruption: ``___`` is decoded to ``.``.
    assert d.decode_result_keys(rows) == [{"my.metric": 42}]


# Round-trip bijection on SLayer's realistic alias space


@pytest.mark.parametrize(
    "original",
    [
        "orders._count",                # simple
        "orders.products.category",     # multi-hop
        "orders.my___metric",           # ___ in leaf (user-named metric)
        "a.b.c___d",                    # ___ mid-string
        "orders.customers.regions.population_sum",  # multi-hop cross-dataset
    ],
)
def test_round_trip_preserves_legitimate_underscores(original: str) -> None:
    """Encode/decode is a bijection on SLayer's dotted alias space."""
    d = BigqueryDialect()
    sql = f"SELECT 1 AS `{original}`"
    mangled = encoded_sql(d, sql)
    m = re.search(r"AS `([^`]+)`", mangled)
    assert m is not None, f"could not find alias in mangled SQL: {mangled}"
    decoded = d.decode_result_keys([{m.group(1): 1}])
    assert decoded == [{original: 1}]


# Base class defaults must remain identity (regression-pin)


def test_base_default_rewrite_emitted_sql_is_identity() -> None:
    """``SqlDialect.rewrite_emitted_sql`` is identity."""
    assert SqlDialect().rewrite_emitted_sql('SELECT 1 AS "orders.count"') == 'SELECT 1 AS "orders.count"'


def test_base_default_decode_result_keys_is_identity() -> None:
    """``SqlDialect.decode_result_keys`` is identity."""
    rows = [{"orders.count": 42, "orders.products.category": "shoes"}, {}]
    assert SqlDialect().decode_result_keys(rows) == rows


# Outer-wrap identifier quoting is dialect-driven: backticks on BigQuery.


async def test_bigquery_outer_wrap_uses_backticks_for_aliases() -> None:
    top = parse(await gen(cumsum_chain(), dialect="bigquery"), "bigquery")
    projected = [e.sql(dialect="bigquery") for e in top.expressions]
    assert "`orders___created_at`" in projected, projected
    assert not [p for p in projected if '"' in p], projected


# Ordered-set aggregates: BigQuery has no WITHIN GROUP aggregate; each node is lowered in place to a sorted
# ARRAY_AGG read over the query's own GROUP BY. Spec: aggregations/distinct-and-percentiles.


def _tickets_dataset() -> SlayerDataset:
    return SlayerDataset(
        name="tickets", source="ds.tickets", data_source="test", primary_key=["id"],
        fields=[
            DatasetField(name="id", datatype=DataType.INTEGER),
            DatasetField(name="team", datatype=DataType.STRING),
            DatasetField(name="rate", datatype=DataType.FLOAT),
            DatasetField(name="hours", datatype=DataType.FLOAT),
            DatasetField(name="flag", datatype=DataType.BOOLEAN),
        ],
        aggregations=[
            Aggregation(name="q25", expression="PERCENTILE_CONT(0.25) WITHIN GROUP (ORDER BY {value})"),
            Aggregation(name="q25d", expression="PERCENTILE_CONT(0.25) WITHIN GROUP (ORDER BY {value} DESC)"),
            Aggregation(name="d25", expression="PERCENTILE_DISC(0.25) WITHIN GROUP (ORDER BY {value})"),
            Aggregation(name="d25d", expression="PERCENTILE_DISC(0.25) WITHIN GROUP (ORDER BY {value} DESC)"),
            Aggregation(name="d0d", expression="PERCENTILE_DISC(0) WITHIN GROUP (ORDER BY {value} DESC)"),
            Aggregation(name="dwin", expression="PERCENTILE_DISC(0.5) WITHIN GROUP (ORDER BY {value}) OVER ()"),
            Aggregation(name="qf", expression="PERCENTILE_CONT(0.25) WITHIN GROUP (ORDER BY {value}) FILTER (WHERE {value} > 1)"),
            Aggregation(name="dfd", expression="PERCENTILE_DISC(0.25) WITHIN GROUP (ORDER BY {value} DESC) FILTER (WHERE {value} > 1)"),
            Aggregation(name="dfwin", expression="PERCENTILE_DISC(0.5) WITHIN GROUP (ORDER BY {value}) FILTER (WHERE {value} > 1) OVER ()"),
        ],
    )


async def _tickets_sql(metrics: list[str], *, dimensions: Optional[list[str]] = None, **extra: object) -> str:
    query = SlayerQuery.model_validate({
        "population": "tickets", "metrics": [{"metric": m} for m in metrics], "dimensions": dimensions or [], **extra,
    })
    return await _engine_generate(query=query, dataset=_tickets_dataset(), dialect="bigquery")


def _sorted_arrays(sql: str) -> list[str]:
    """Every ``ARRAY_AGG(… IGNORE NULLS …)`` in ``sql``, rendered for BigQuery."""
    tree = sqlglot.parse_one(sql, dialect="bigquery")
    return [n.sql(dialect="bigquery") for n in tree.find_all(exp.IgnoreNulls) if isinstance(n.this, exp.ArrayAgg)]


def _assert_inline(sql: str, *arrays: str) -> Expr:
    """``sql`` parses as BigQuery, holds no ordered-set or window form, and reads each sorted ``arrays``."""
    tree = sqlglot.parse_one(sql, dialect="bigquery")
    assert tree.find(exp.WithinGroup) is None, sql
    assert tree.find(exp.Window) is None, sql
    assert "SAFE_OFFSET(" in sql, sql
    for array in arrays:
        assert array in _sorted_arrays(sql), sql
    return tree


_HOURS = "ARRAY_AGG(tickets.hours IGNORE NULLS ORDER BY tickets.hours)"
_HOURS_DESC = "ARRAY_AGG(tickets.hours IGNORE NULLS ORDER BY tickets.hours DESC)"
_SHAPES = pytest.mark.parametrize(
    "dimensions", [[], ["tickets.team"], ["tickets.rate"]], ids=["scalar", "grouped", "float_key"])


@_SHAPES
async def test_median_and_percentile_emit_inline_array_agg(dimensions: list[str]) -> None:
    sql = await _tickets_sql(
        ["median(tickets.hours)", "percentile(tickets.hours, p=0.9)", "sum(tickets.hours)"], dimensions=dimensions,
        order=[{"field": "median(tickets.hours)", "direction": "desc"}])
    _assert_inline(sql, _HOURS)


@_SHAPES
async def test_percentile_disc_emits_an_inline_array_pick(dimensions: list[str]) -> None:
    tree = _assert_inline(await _tickets_sql(["percentile_disc(tickets.hours, p=0.5)"], dimensions=dimensions), _HOURS)
    assert tree.find(exp.Greatest) is not None, tree.sql(dialect="bigquery")


async def test_boolean_median_and_percentile_sort_numeric_values() -> None:
    sql = await _tickets_sql(["median(tickets.flag)", "percentile(tickets.flag, p=0.5)"])
    numeric = "CAST(tickets.flag AS INT64)"
    _assert_inline(sql, f"ARRAY_AGG({numeric} IGNORE NULLS ORDER BY {numeric})")
    assert len(_sorted_arrays(sql)) >= 2, sql
    assert all(numeric in a for a in _sorted_arrays(sql)), sql


@pytest.mark.parametrize(
    ("kw", "array"),
    [
        ({"time_dimensions": dev1915_month_td(),
          "metrics": [QueryMetric(metric="median(orders.amount, window='90d')", alias="w")]},
         "ARRAY_AGG(_src._w_value IGNORE NULLS ORDER BY _src._w_value)"),
        ({"dimensions": ["customers.tier"], "metrics": [QueryMetric(metric="median(customers.spend)", alias="w")]},
         "ARRAY_AGG(customers.spend IGNORE NULLS ORDER BY customers.spend)"),
    ],
    ids=["trailing_window", "cross_model"],
)
async def test_producer_medians_render_inline_on_bigquery(kw: dict, array: str) -> None:
    sql = await dev1915_gen(dev1915_q(**kw), dialect="bigquery")
    tree = _assert_inline(sql, array)
    casts = [c for c in tree.find_all(exp.Cast) if c.to.is_type(exp.DataType.Type.DOUBLE) and c.find(exp.ArrayAgg)]
    assert casts, sql


@pytest.mark.parametrize(("metric", "array"), [
    ("q25(tickets.hours)", _HOURS), ("q25d(tickets.hours)", _HOURS_DESC),
    ("d25(tickets.hours)", _HOURS), ("d25d(tickets.hours)", _HOURS_DESC), ("d0d(tickets.hours)", _HOURS_DESC),
])
@pytest.mark.parametrize("dimensions", [[], ["tickets.rate"]], ids=["scalar", "float_key"])
async def test_author_ordered_set_formulas_are_lowered(metric: str, array: str, dimensions: list[str]) -> None:
    _assert_inline(await _tickets_sql([metric], dimensions=dimensions), array)


@pytest.mark.parametrize("metric", ["dwin(tickets.hours)", "dfwin(tickets.hours)"], ids=["plain", "filtered"])
async def test_an_author_ordered_set_formula_under_over_is_refused(metric: str) -> None:
    with pytest.raises(WindowFunctionError) as refused:
        await _tickets_sql([metric])
    assert "PERCENTILE_DISC" in str(refused.value).upper(), refused.value
    assert "BigQuery" in str(refused.value), refused.value


_MASKED = "IF(tickets.hours > 1, tickets.hours, NULL)"


@pytest.mark.parametrize(("metric", "array"), [
    ("qf(tickets.hours)", f"ARRAY_AGG({_MASKED} IGNORE NULLS ORDER BY {_MASKED})"),
    ("dfd(tickets.hours)", f"ARRAY_AGG({_MASKED} IGNORE NULLS ORDER BY {_MASKED} DESC)"),
], ids=["cont", "disc_desc"])
async def test_an_author_filter_clause_masks_count_and_array_agg(metric: str, array: str) -> None:
    sql = await _tickets_sql([metric], dimensions=["tickets.team"])
    tree = _assert_inline(sql, array)
    assert tree.find(exp.Filter) is None, sql
    assert all("tickets.hours > 1" in n.sql(dialect="bigquery") for n in tree.find_all(exp.Count)), sql


async def test_a_filter_mask_sits_inside_count_and_array_agg() -> None:
    sql = await _tickets_sql([
        "median(tickets.hours) FILTER (WHERE tickets.team = 'a')",
        "percentile_disc(tickets.hours, p=0.5) FILTER (WHERE tickets.team = 'a')",
    ], dimensions=["tickets.team"])
    tree = _assert_inline(sql)
    reads = [*tree.find_all(exp.Count), *tree.find_all(exp.ArrayAgg)]
    assert any(isinstance(n, exp.Count) for n in reads), sql
    assert any(isinstance(n, exp.ArrayAgg) for n in reads), sql
    assert all("tickets.team = 'a'" in n.sql(dialect="bigquery") for n in reads), sql


async def test_a_filter_on_a_median_metric_reads_the_inline_aggregate() -> None:
    sql = await _tickets_sql(["median(tickets.hours)"], dimensions=["tickets.team"],
                             filters=["median(tickets.hours) > 2"])
    tree = _assert_inline(sql, _HOURS)
    assert any(gt.expression.sql() == "2" for gt in tree.find_all(exp.GT)), sql


_ORDERED_SET_TYPINGS = [
    *(("PERCENTILE_CONT", t) for t in (DataType.INTEGER, DataType.DECIMAL, DataType.BOOLEAN)),
    *(("PERCENTILE_DISC", t) for t in (DataType.INTEGER, DataType.DECIMAL, DataType.BOOLEAN, DataType.STRING,
                                       DataType.DATE)),
]


@pytest.mark.parametrize(("function", "value"), _ORDERED_SET_TYPINGS, ids=lambda v: getattr(v, "value", v))
@pytest.mark.parametrize("descending", [False, True], ids=["asc", "desc"])
def test_an_author_ordered_set_formula_is_typed_as_on_postgres(function: str, value: DataType, descending: bool) -> None:
    template = f"{function}(0.25) WITHIN GROUP (ORDER BY {{value}}{' DESC' if descending else ''})"
    on_postgres = template_result_type(template=template, bindings={"value": value}, dialect="postgres")
    assert on_postgres is (DataType.FLOAT if function == "PERCENTILE_CONT" else value)
    assert template_result_type(template=template, bindings={"value": value}, dialect="bigquery") is on_postgres


@pytest.mark.parametrize("crash_type", [AttributeError, ValueError, IndexError])
def test_an_annotator_crash_is_a_typed_error(crash_type: type[Exception]) -> None:
    def crash(*_args: object, **_kwargs: object) -> None:
        raise crash_type("annotator crashed")

    template = f"SUM({{value}}) + 0.125 + {len(crash_type.__name__)}"  # unique per case: the typing is cached
    with patch("slayer.sql.template_type.annotate_types", crash), pytest.raises(FieldExpressionError) as refused:
        template_result_type(template=template, bindings={"value": DataType.INTEGER}, dialect="bigquery")
    assert "datatype" in str(refused.value)


def test_a_window_over_a_grouped_median_stays_valid() -> None:
    select = sqlglot.parse_one(
        "SELECT g, SUM(PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY x)) OVER () FROM t GROUP BY g", read="postgres")
    assert isinstance(select, exp.Select)
    lowered = BigqueryDialect().rewrite_statement(select)
    assert lowered.find(exp.WithinGroup) is None, lowered.sql(dialect="bigquery")
    window = lowered.find(exp.Window)
    assert window is not None
    assert window.this.find(exp.ArrayAgg) is not None, lowered.sql(dialect="bigquery")


# Value oracle: the builder's node lowered by ``rewrite_statement``, transpiled to DuckDB, equals DuckDB's quantiles.

_ORACLE_ROWS = [
    ("a", 1.0), ("a", 4.0), ("a", 2.0), ("a", None), ("a", 7.5),
    ("b", None), ("b", None),
    ("c", 3.0),
    ("d", -2.5), ("d", 10.0), ("d", 0.0), ("d", 0.0),
]
_ORACLE_MASK = "t.g = 'a' AND t.v > 1"
_ORACLE_SHAPES = pytest.mark.parametrize(("grouped", "where_false", "mask"), [
    (False, False, None), (True, False, None), (False, True, None), (True, True, None), (True, False, _ORACLE_MASK),
], ids=["scalar", "grouped", "scalar_no_rows", "grouped_no_rows", "filter_misses_groups"])


def _ordered_set(kind: str, p: float, value: Expression, *, descending: bool) -> Expression:
    dialect, fraction = BigqueryDialect(), exp.Literal.number(str(p))
    if kind == "median":
        node = dialect.build_median(value, input_type=DataType.FLOAT)
    elif kind == "cont":
        node = dialect.build_percentile(p=fraction, col_expr=value, input_type=DataType.FLOAT)
    else:
        node = dialect.build_percentile_disc(p=fraction, col_expr=value, input_type=DataType.FLOAT)
    ordered = node.find(exp.Ordered)
    assert ordered is not None, node.sql(dialect="bigquery")
    ordered.set("desc", descending)
    return node


def _oracle(select: exp.Select, native: str) -> tuple[list[tuple[Any, ...]], list[tuple[Any, ...]]]:
    """(lowered rows, native rows); the lowered statement is an inline array read, no window."""
    lowered = BigqueryDialect().rewrite_statement(select)
    assert lowered.find(exp.WithinGroup) is None, lowered.sql(dialect="bigquery")
    assert lowered.find(exp.Window) is None, lowered.sql(dialect="bigquery")
    assert lowered.find(exp.ArrayAgg) is not None, lowered.sql(dialect="bigquery")
    con = duckdb.connect()
    try:
        con.execute("CREATE TABLE t (g VARCHAR, v DOUBLE)")
        con.executemany("INSERT INTO t VALUES (?, ?)", _ORACLE_ROWS)
        return con.execute(lowered.sql(dialect="duckdb")).fetchall(), con.execute(native).fetchall()
    finally:
        con.close()


def _same(got: Optional[float], expected: Optional[float]) -> bool:
    return got is None if expected is None else got is not None and math.isclose(got, expected, abs_tol=1e-9)


def _assert_rows(got: list[tuple[Any, ...]], expected: list[tuple[Any, ...]]) -> None:
    keyed_got, keyed_expected = ({r[:-1]: r[-1] for r in rows} for rows in (got, expected))
    assert len(got) == len(expected), (got, expected)
    assert keyed_got.keys() == keyed_expected.keys(), (got, expected)
    assert all(_same(keyed_got[k], v) for k, v in keyed_expected.items()), (got, expected)


def _shaped(
    kind: str, p: float, *, descending: bool, grouped: bool, where_false: bool, mask: Optional[str],
    filter_clause: bool = False,
) -> tuple[exp.Select, str]:
    """(the ordered-set statement, its native DuckDB form) over ``t`` in one oracle shape; ``filter_clause`` puts
    ``mask`` in a ``FILTER (WHERE …)`` instead of the value."""
    value: Expression = exp.column("v", table="t")
    if mask is not None and not filter_clause:
        value = exp.Case(ifs=[exp.If(this=sqlglot.parse_one(mask), true=value)])
    node = _ordered_set(kind, p, value, descending=descending)
    if mask is not None and filter_clause:
        node = exp.Filter(this=node, expression=exp.Where(this=sqlglot.parse_one(mask)))
    keys = [exp.column("g", table="t")] if grouped else []
    select = exp.select(*keys, exp.alias_(node, "r")).from_("t")
    if where_false:
        select = select.where(exp.false())
    if grouped:
        select = select.group_by(*keys)
    # A descending pick is the ascending one over the negated values.
    sign = "-" if descending else ""
    function = "quantile_cont" if kind == "median" else f"quantile_{kind}"
    native_filter = f" FILTER (WHERE {mask})" if mask else ""
    native = (f"SELECT {'t.g, ' if grouped else ''}{sign}({function}({sign}t.v, {p}){native_filter}) FROM t"
              f"{' WHERE FALSE' if where_false else ''}{' GROUP BY t.g' if grouped else ''}")
    return select, native


@pytest.mark.parametrize("p", [0, 0.25, 0.5, 0.9, 1], ids=["p0", "p025", "p05", "p09", "p1"])
@pytest.mark.parametrize(("kind", "descending"), [("cont", False), ("cont", True), ("disc", False), ("disc", True)],
                         ids=["cont", "cont_desc", "disc", "disc_desc"])
@_ORACLE_SHAPES
def test_inline_percentile_equals_duckdb_quantile(
    kind: str, descending: bool, p: float, grouped: bool, where_false: bool, mask: Optional[str],
) -> None:
    _assert_rows(*_oracle(*_shaped(kind, p, descending=descending, grouped=grouped, where_false=where_false,
                                   mask=mask)))


@pytest.mark.parametrize("p", [0, 0.25, 0.9], ids=["p0", "p025", "p09"])
@pytest.mark.parametrize(("kind", "descending"), [("cont", False), ("cont", True), ("disc", False), ("disc", True)],
                         ids=["cont", "cont_desc", "disc", "disc_desc"])
@pytest.mark.parametrize("grouped", [False, True], ids=["scalar", "grouped"])
def test_a_filter_clause_on_an_inline_percentile_equals_duckdb_quantile(
    kind: str, descending: bool, p: float, grouped: bool,
) -> None:
    _assert_rows(*_oracle(*_shaped(kind, p, descending=descending, grouped=grouped, where_false=False,
                                   mask=_ORACLE_MASK, filter_clause=True)))


@_ORACLE_SHAPES
def test_inline_median_equals_duckdb_quantile(grouped: bool, where_false: bool, mask: Optional[str]) -> None:
    _assert_rows(*_oracle(*_shaped("median", 0.5, descending=False, grouped=grouped, where_false=where_false,
                                   mask=mask)))


def test_a_filter_on_an_inline_median_keeps_exactly_its_groups() -> None:
    value, key = exp.column("v", table="t"), exp.column("g", table="t")
    median = _ordered_set("median", 0.5, value, descending=False)
    select = (exp.select(key, exp.alias_(median, "r")).from_("t").group_by(key)
              .having(exp.GT(this=median.copy(), expression=exp.Literal.number(2))))
    got, expected = _oracle(select, "SELECT t.g, quantile_cont(t.v, 0.5) FROM t GROUP BY t.g "
                                    "HAVING quantile_cont(t.v, 0.5) > 2")
    assert {g for g, _ in expected} == {"a", "c"}
    _assert_rows(got, expected)


# Generic-hook dispatch — prove the generator/engine call the dialect hook,
# not a hard-coded ``if dialect == "bigquery":`` branch. Codex HIGH #1.


def _minimal_orders_dataset() -> SlayerDataset:
    """Helper: the two-field dataset the generator-dispatch test renders."""
    return SlayerDataset(
        name="orders",
        source="public.orders",
        data_source="test",
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
            DatasetField(name="status", expression="status", datatype=DataType.STRING),
        ], primary_key=['id'],
    )


async def test_generator_dispatches_through_fit_emitted_hook() -> None:
    """``SQLGenerator.generate()`` dispatches to the dialect's ``fit_emitted``."""
    query = SlayerQuery(
        population="orders",
        dimensions=[QueryDimension(field="orders.status")],
    )
    with patch.object(
        PostgresDialect,
        "fit_emitted",
        autospec=True,
        side_effect=lambda self, text, **kw: text,
    ) as spy:
        await _engine_generate(
            query=query, dataset=_minimal_orders_dataset(), dialect="postgres",
        )
    assert spy.called, (
        "SQLGenerator.generate() must dispatch through self._dialect."
        "rewrite_emitted_sql — a hard-coded `if dialect == ...:` would "
        "bypass this. Plan item 5."
    )


async def test_engine_dispatches_through_decode_result_keys_hook() -> None:
    """``SlayerQueryEngine.execute()`` dispatches to the dialect's ``decode_result_keys``."""
    tmp = tempfile.TemporaryDirectory()
    try:
        storage = YAMLStorage(base_dir=tmp.name)
        ds = DatasourceConfig(name="pg", type="postgres", database=":memory:")
        await storage.save_datasource(ds)
        model = SlayerDataset(
            name="orders",
            source="orders_t",
            data_source="pg",
            fields=[
                DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
                DatasetField(name="status", expression="status", datatype=DataType.STRING),
            ], primary_key=['id'],
        )
        await storage.save_dataset(model)
        engine = SlayerQueryEngine(storage=storage)
        engine._sql_clients[client_cache_key(ds)] = _FakeBigQueryClient(
            rows=[{"orders.status": "paid"}], datasource=ds,
        )
        with patch.object(
            PostgresDialect,
            "decode_result_keys",
            autospec=True,
            side_effect=lambda self, rows, **kw: rows,
        ) as spy:
            await engine.execute(SlayerQuery(
                population="orders",
                dimensions=[QueryDimension(field="orders.status")],
            ))
        assert spy.called, (
            "SlayerQueryEngine.execute() must dispatch through the active "
            "dialect's decode_result_keys — a hard-coded `if dialect == "
            "...:` would bypass this. Plan item 6."
        )
    finally:
        tmp.cleanup()


# Engine-level integration: SlayerResponse round-trip for the BigQuery dialect


class _FakeBigQueryClient(DelegatingSqlClient):
    """Stub SQL client that returns BigQuery-mangled row keys."""

    def __init__(self, rows: list[dict], *, datasource: DatasourceConfig) -> None:
        super().__init__(inner=SlayerSQLClient(datasource=datasource))
        self._rows = rows

    async def execute(self, sql: str) -> ExecutionResult:  # noqa: ARG002 — stub signature  # NOSONAR(S7503) — must remain async to match SlayerSQLClient.execute (awaited by engine.execute)
        return ExecutionResult(rows=[dict(row) for row in self._rows])


async def _build_bigquery_engine(rows: list[dict]) -> tuple[SlayerQueryEngine, tempfile.TemporaryDirectory, DatasourceConfig]:
    """Build an engine pointing at a fake BigQuery datasource whose SQL client is pre-stubbed with ``rows``."""
    tmp = tempfile.TemporaryDirectory()
    storage = YAMLStorage(base_dir=tmp.name)
    ds = DatasourceConfig(
        name="bq",
        type="bigquery",
        database="proj.dataset",
    )
    await storage.save_datasource(ds)
    model = SlayerDataset(
        name="orders",
        source="proj.dataset.orders_t",
        data_source="bq",
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
            DatasetField(name="status", expression="status", datatype=DataType.STRING),
        ], primary_key=['id'],
    )
    await storage.save_dataset(model)
    engine = SlayerQueryEngine(storage=storage)
    engine._sql_clients[client_cache_key(ds)] = _FakeBigQueryClient(rows, datasource=ds)
    return engine, tmp, ds


class TestEngineDecodeIntegration:
    """End-to-end: stub client returns mangled keys; engine decodes them before packaging into ``SlayerResponse``."""

    async def test_non_empty_rows_decoded_in_response(self) -> None:
        # ``count(*)`` metric has alias ``orders._count`` (canonical, with
        # leading underscore). Encoding: ``.`` -> ``___``, no other change
        # (no pre-existing ``___`` to escape). Result: ``orders____count``
        # (3 underscores from the dot + 1 from ``_count`` = 4 underscores).
        # Status dimension alias ``orders.status`` encodes to
        # ``orders___status`` (3 underscores).
        rows = [{"orders____count": 42, "orders___status": "paid"}]
        engine, tmp, _ = await _build_bigquery_engine(rows)
        try:
            query = SlayerQuery.model_validate({
                "population": "orders",
                "metrics": [{"metric": "count(orders.*)"}],
                "dimensions": ["orders.status"],
            })
            resp = await engine.execute(query)
            # Keys must be decoded back to dotted form on the response.
            assert resp.data == [{"orders._count": 42, "orders.status": "paid"}]
        finally:
            tmp.cleanup()

    async def test_empty_rows_response_falls_back_to_expected_columns(self) -> None:
        """When rows are empty, ``columns = expected_columns`` per the engine's response shape contract."""
        engine, tmp, _ = await _build_bigquery_engine(rows=[])
        try:
            query = SlayerQuery.model_validate({
                "population": "orders",
                "metrics": [{"metric": "count(orders.*)"}],
                "dimensions": ["orders.status"],
            })
            resp = await engine.execute(query)
            assert resp.data == []
            # Expected-columns fallback fires when rows is empty.
            assert "orders._count" in resp.columns
            assert "orders.status" in resp.columns
        finally:
            tmp.cleanup()


class _RecordingBigQueryClient(_FakeBigQueryClient):
    def __init__(self, *, datasource: DatasourceConfig) -> None:
        super().__init__(rows=[], datasource=datasource)
        self.sent: list[str] = []

    async def execute(self, sql: str) -> ExecutionResult:
        self.sent.append(sql)
        return await super().execute(sql)


async def test_a_windowed_ordered_set_formula_is_refused_before_any_sql_is_sent(tmp_path) -> None:
    storage = YAMLStorage(base_dir=str(tmp_path))
    ds = DatasourceConfig(name="test", type="bigquery", database="proj.dataset")
    await storage.save_datasource(ds)
    await storage.save_dataset(_tickets_dataset())
    engine = SlayerQueryEngine(storage=storage)
    client = _RecordingBigQueryClient(datasource=ds)
    engine._sql_clients[client_cache_key(ds)] = client
    query = SlayerQuery.model_validate({"population": "tickets", "metrics": [{"metric": "dwin(tickets.hours)"}]})
    with pytest.raises(WindowFunctionError):
        await engine.execute(query)
    assert client.sent == []


# build_engine — inline service-account JSON


def test_build_engine_without_credentials_json_returns_none() -> None:
    """No ``credentials_json`` returns ``None`` (default engine, ADC)."""
    ds = DatasourceConfig(name="bq", type="bigquery", database="my-project")
    dialect = BigqueryDialect()
    assert dialect.build_engine(ds, connection_string="bigquery://my-project") is None


def test_build_engine_with_credentials_json_passes_info_to_create_engine() -> None:
    """``credentials_json`` → ``create_engine(..., credentials_info=<dict>)``."""
    sa_info = {
        "type": "service_account",
        "project_id": "my-project",
        "private_key_id": "abc",
        "private_key": "-----BEGIN PRIVATE KEY-----\nFAKE\n-----END PRIVATE KEY-----\n",
        "client_email": "svc@my-project.iam.gserviceaccount.com",
        "client_id": "123",
        "auth_uri": "https://accounts.google.com/o/oauth2/auth",
        "token_uri": "https://oauth2.googleapis.com/token",
    }
    ds = DatasourceConfig(
        name="bq",
        type="bigquery",
        database="my-project",
        credentials_json=json.dumps(sa_info),
    )
    dialect = BigqueryDialect()
    captured: dict = {}

    def fake_create_engine(url, **kwargs):
        captured["url"] = url
        captured["kwargs"] = kwargs
        return object()  # opaque sentinel; we only check call args

    with patch("slayer.sql.dialects.bigquery.sa.create_engine", side_effect=fake_create_engine):
        engine = dialect.build_engine(ds, connection_string="bigquery://my-project")

    assert engine is not None
    assert captured["url"] == "bigquery://my-project"
    assert captured["kwargs"]["credentials_info"] == sa_info
    assert "pool_pre_ping" not in captured["kwargs"]


def test_build_engine_with_invalid_credentials_json_raises() -> None:
    """Invalid ``credentials_json`` raises a clear error."""
    ds = DatasourceConfig(
        name="bq", type="bigquery", database="my-project",
        credentials_json="this is not JSON",
    )
    dialect = BigqueryDialect()
    with pytest.raises(ValueError, match="credentials_json is not valid JSON"):
        dialect.build_engine(ds, connection_string="bigquery://my-project")


@pytest.mark.parametrize("payload", ["[]", "null", '"key"', "42"])
def test_build_engine_with_non_object_credentials_json_raises(payload: str) -> None:
    """Non-object JSON ``credentials_json`` is rejected."""
    ds = DatasourceConfig(
        name="bq", type="bigquery", database="my-project",
        credentials_json=payload,
    )
    dialect = BigqueryDialect()
    with pytest.raises(ValueError, match="credentials_json must be a JSON object"):
        dialect.build_engine(ds, connection_string="bigquery://my-project")


# Engine-level metadata
# reconciliation + decode scoping for the mangling dialect.


async def _build_labeled_bigquery_engine(
    rows: list[dict],
) -> tuple[SlayerQueryEngine, tempfile.TemporaryDirectory, DatasourceConfig]:
    """Like ``_build_bigquery_engine`` but the ``status`` field carries a label."""
    tmp = tempfile.TemporaryDirectory()
    storage = YAMLStorage(base_dir=tmp.name)
    ds = DatasourceConfig(name="bq", type="bigquery", database="proj.dataset")
    await storage.save_datasource(ds)
    model = SlayerDataset(
        name="orders",
        source="proj.dataset.orders_t",
        data_source="bq",
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
            DatasetField(name="status", expression="status", datatype=DataType.STRING, label="Order Status"),
        ], primary_key=['id'],
    )
    await storage.save_dataset(model)
    engine = SlayerQueryEngine(storage=storage)
    engine._sql_clients[client_cache_key(ds)] = _FakeBigQueryClient(rows, datasource=ds)
    return engine, tmp, ds


async def test_bigquery_attributes_survive_alias_mangling() -> None:
    """Mangled expected_columns are decoded so dimension labels survive."""
    rows = [{"orders___status": "paid"}]
    engine, tmp, _ = await _build_labeled_bigquery_engine(rows)
    try:
        query = SlayerQuery(population="orders", dimensions=["orders.status"])
        resp = await engine.execute(query)
        assert "orders.status" in resp.attributes.dimensions, (
            f"BigQuery attributes lost the dimension after mangling: "
            f"{resp.attributes.dimensions!r}"
        )
        assert resp.attributes.dimensions["orders.status"].label == "Order Status"
    finally:
        tmp.cleanup()


class _EchoTypesClient(DelegatingSqlClient):
    """Stub client echoing the probe SQL's mangled column names as types."""

    def __init__(self, *, datasource: DatasourceConfig) -> None:
        super().__init__(inner=SlayerSQLClient(datasource=datasource))

    async def execute(self, sql: str) -> ExecutionResult:  # noqa: ARG002  # NOSONAR(S7503)
        return ExecutionResult(rows=[])

    async def get_result_column_types(self, sql: str) -> dict[str, ResultColumnType]:
        with emitted_reparse_law.as_database():
            probed = cast(exp.Select, sqlglot.parse_one(sql, dialect="bigquery").args["from_"].this.this)
        return {name: ResultColumnType(type=DataType.FLOAT) for name in probed.named_selects}


async def test_get_result_column_types_decodes_bigquery_mangled_probe_keys() -> None:
    """The mangled type-probe keys are decoded back."""
    tmp = tempfile.TemporaryDirectory()
    try:
        storage = YAMLStorage(base_dir=tmp.name)
        ds = DatasourceConfig(name="bq", type="bigquery", database="proj.dataset")
        await storage.save_datasource(ds)
        model = SlayerDataset(
            name="orders",
            source="proj.dataset.orders_t",
            data_source="bq",
            fields=[
                DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
                DatasetField(name="amount", expression="amount", datatype=DataType.FLOAT),
            ], primary_key=['id'],
        )
        await storage.save_dataset(model)
        engine = SlayerQueryEngine(storage=storage)
        engine._sql_clients[client_cache_key(ds)] = _EchoTypesClient(datasource=ds)
        types = await engine.get_result_column_types("orders")
        # Without the decode fix, the mangled probe keys never match the dotted
        # ``full`` lookups and this is empty for BigQuery.
        assert types, f"expected a non-empty type map, got {types!r}"
    finally:
        tmp.cleanup()


async def test_virtual_model_wrapped_refs_match_mangled_inner_bigquery() -> None:
    """The virtual dataset's rename wrapper references the mangled inner aliases."""
    engine, tmp, _ = await _build_bigquery_engine(rows=[])
    try:
        model = SlayerDataset(
            name="qb_orders",
            data_source="bq",
            source_queries=[SlayerQuery.model_validate({
                "population": "orders",
                "metrics": [{"metric": "count(orders.*)"}],
                "dimensions": ["orders.status"],
            })],
        )
        vmodel = await engine._expand_query_backed_dataset(
            dataset=model,
            runtime_kwarg=None,
        )
        wrapped = vmodel.source_query()
        # No ANSI-quoted dotted identifier survives (would be a string literal
        # on BigQuery and reference a non-existent column).
        assert '"orders.' not in wrapped, f"ANSI dotted ref leaked:\n{wrapped}"
        # Both the inner projection AND the outer rename reference the mangled
        # form. ``orders.status`` -> ``orders___status``; ``orders._count`` ->
        # ``orders____count`` (3 underscores from the dot + 1 leading).
        assert "orders___status" in wrapped, wrapped
        assert "orders____count" in wrapped, wrapped
        # The outer rename exposes the flat bind names downstream stages use.
        assert [c.name for c in vmodel.fields] == ["status", "_count"], vmodel.fields
    finally:
        tmp.cleanup()


async def test_bigquery_dry_run_does_not_decode_data_rows() -> None:
    """Row decode does not run on dry_run."""
    data_rows = [{"orders___status": "paid"}]
    engine, tmp, _ = await _build_bigquery_engine(rows=data_rows)
    try:
        query = SlayerQuery(population="orders", dimensions=["orders.status"])
        with patch.object(
            BigqueryDialect, "decode_result_keys", autospec=True,
            side_effect=lambda self, rows, **kw: rows,
        ) as spy:
            await engine.execute(query, dry_run=True)
        decoded_args = [call.args[-1] for call in spy.call_args_list]
        assert data_rows not in decoded_args, (
            "dry_run must not decode the fetched data rows."
        )
    finally:
        tmp.cleanup()
# build_engine — per-end-user OAuth grant. Every credentials kwarg the driver
# has routes to service_account.Credentials, so grants go through its
# user_supplied_client escape hatch; these pin that wiring.


def _oauth_info(**overrides) -> dict:
    info = {  # NOSONAR(S2068) — test fixture; placeholder grant, not real credentials
        "type": "authorized_user",
        "client_id": "cid.apps.googleusercontent.com",
        "client_secret": "csecret",
        "refresh_token": "rtok-alice",
        "token": "access-token-1",
        "token_uri": "https://oauth2.googleapis.com/token",
    }
    info.update(overrides)
    return info


def _oauth_ds(name: str = "bq", **overrides) -> DatasourceConfig:
    return DatasourceConfig(
        name=name,
        type="bigquery",
        oauth_credentials_json=json.dumps(_oauth_info(**overrides)),
    )


def test_build_engine_oauth_uses_user_supplied_client() -> None:
    """Needs the ``user_supplied_client`` flag and the client in ``connect_args``."""
    pytest.importorskip("google.cloud.bigquery")
    pytest.importorskip("google.oauth2.credentials")
    dialect = BigqueryDialect()
    captured: dict = {}

    def fake_create_engine(url, **kwargs):
        captured["url"] = url
        captured["kwargs"] = kwargs
        return object()

    fake_client = object()
    with (
        patch("slayer.sql.dialects.bigquery.sa.create_engine", side_effect=fake_create_engine),
        patch("google.cloud.bigquery.Client", return_value=fake_client) as mk_client,
        patch("google.oauth2.credentials.Credentials.from_authorized_user_info") as mk_creds,
    ):
        engine = dialect.build_engine(
            _oauth_ds(), connection_string="bigquery://my-project/my_dataset",
        )

    assert engine is not None
    assert captured["url"].query["user_supplied_client"] == "true"
    assert captured["kwargs"]["connect_args"] == {"client": fake_client}
    assert "pool_pre_ping" not in captured["kwargs"]
    # No ``credentials_info`` — that kwarg would send us back through
    # ``service_account.Credentials`` and defeat the whole path.
    assert "credentials_info" not in captured["kwargs"]
    assert mk_client.call_args.kwargs["project"] == "my-project"
    assert mk_client.call_args.kwargs["credentials"] is mk_creds.return_value
    assert mk_creds.call_args.args[0] == _oauth_info()


def test_build_engine_oauth_without_project_raises() -> None:
    """A grant carries no project, so omitting it is a config error rather than a confusing downstream 404."""
    dialect = BigqueryDialect()
    ds = _oauth_ds()
    with pytest.raises(ValueError, match="must be given in the connection string"):
        dialect.build_engine(ds, connection_string="bigquery://")


def test_build_engine_oauth_falls_back_to_quota_project() -> None:
    """``quota_project_id`` supplies the project when the URL doesn't."""
    dialect = BigqueryDialect()
    with (
        patch("slayer.sql.dialects.bigquery.sa.create_engine", return_value=object()),
        patch("google.cloud.bigquery.Client", return_value=object()) as mk_client,
        patch("google.oauth2.credentials.Credentials.from_authorized_user_info"),
    ):
        dialect.build_engine(
            _oauth_ds(quota_project_id="quota-proj"), connection_string="bigquery://",
        )
    assert mk_client.call_args.kwargs["project"] == "quota-proj"


def test_build_engine_rejects_both_credential_kinds() -> None:
    """Guessing between the two is how a per-user query quietly runs as the shared service account."""
    ds = DatasourceConfig(
        name="bq",
        type="bigquery",
        credentials_json=json.dumps({"type": "service_account"}),
        oauth_credentials_json=json.dumps(_oauth_info()),
    )
    dialect = BigqueryDialect()
    with pytest.raises(ValueError, match="mutually exclusive"):
        dialect.build_engine(ds, connection_string="bigquery://p/d")


def test_build_engine_rejects_oauth_grant_in_credentials_json() -> None:
    """The driver hands ``credentials_json`` to ``from_service_account_info``, so a grant there cannot work."""
    ds = DatasourceConfig(
        name="bq", type="bigquery", credentials_json=json.dumps(_oauth_info()),
    )
    dialect = BigqueryDialect()
    with pytest.raises(ValueError, match="Put OAuth grants in oauth_credentials_json"):
        dialect.build_engine(ds, connection_string="bigquery://p/d")


@pytest.mark.parametrize(
    argnames="payload,message",
    argvalues=[
        ("not json at all", "oauth_credentials_json is not valid JSON"),
        ("[]", "oauth_credentials_json must be a JSON object"),
    ],
)
def test_build_engine_oauth_malformed_raises(payload: str, message: str) -> None:
    ds = DatasourceConfig(name="bq", type="bigquery", oauth_credentials_json=payload)
    dialect = BigqueryDialect()
    with pytest.raises(ValueError, match=message):
        dialect.build_engine(ds, connection_string="bigquery://p/d")


# credential_fingerprint — cached engines must not cross identities


def test_credential_fingerprint_empty_without_credentials() -> None:
    """ADC datasources keep the empty fingerprint."""
    ds = DatasourceConfig(name="bq", type="bigquery", database="p")
    assert BigqueryDialect().credential_fingerprint(ds) == ""


def test_credential_fingerprint_differs_between_oauth_users() -> None:
    """Two end users on the same project must never share a cached engine."""
    dialect = BigqueryDialect()
    alice = dialect.credential_fingerprint(_oauth_ds(refresh_token="rtok-alice"))
    bob = dialect.credential_fingerprint(_oauth_ds(refresh_token="rtok-bob"))
    assert alice != bob
    # Neither may collapse to the empty "no credentials" fingerprint, which
    # would drop both users into the Application-Default-Credentials bucket.
    assert alice != ""
    assert bob != ""


def test_credential_fingerprint_differs_between_oauth_and_service_account() -> None:
    dialect = BigqueryDialect()
    oauth = dialect.credential_fingerprint(_oauth_ds())
    svc = dialect.credential_fingerprint(DatasourceConfig(
        name="bq", type="bigquery",
        credentials_json=json.dumps({"type": "service_account", "project_id": "p"}),
    ))
    assert oauth != svc


def test_credential_fingerprint_stable_across_token_refresh() -> None:
    """Same user. Keying on the token would leak a fresh engine per refresh."""
    dialect = BigqueryDialect()
    before = dialect.credential_fingerprint(_oauth_ds(token="access-1", expiry="2026-01-01"))
    after = dialect.credential_fingerprint(_oauth_ds(token="access-2", expiry="2026-01-02"))
    assert before == after


def test_credential_fingerprint_keeps_token_when_no_refresh_token() -> None:
    """Without a refresh token the access token stays in the digest."""
    dialect = BigqueryDialect()
    info = _oauth_info()
    info.pop("refresh_token")
    def ds_for(token: str) -> DatasourceConfig:
        return DatasourceConfig(
            name="bq", type="bigquery",
            oauth_credentials_json=json.dumps({**info, "token": token}),
        )
    assert dialect.credential_fingerprint(ds_for("tok-alice")) != dialect.credential_fingerprint(ds_for("tok-bob"))


def test_credential_fingerprint_leaks_no_secret_material() -> None:
    """It lands in cache keys and logs, so it must not be reversible."""
    fp = BigqueryDialect().credential_fingerprint(_oauth_ds())
    for secret in ("rtok-alice", "csecret", "access-token-1"):
        assert secret not in fp


def test_credential_fingerprint_tolerates_malformed_oauth_json() -> None:
    """An unparseable grant yields a digest rather than raising."""
    ds = DatasourceConfig(
        name="bq", type="bigquery", oauth_credentials_json="not json at all",
    )
    assert BigqueryDialect().credential_fingerprint(ds)


def test_credential_fingerprint_distinguishes_malformed_payloads() -> None:
    """Two unparseable grants are still two different identities."""
    dialect = BigqueryDialect()

    def ds_for(payload: str) -> DatasourceConfig:
        return DatasourceConfig(name="bq", type="bigquery", oauth_credentials_json=payload)

    assert dialect.credential_fingerprint(ds_for("garbage-alice")) != dialect.credential_fingerprint(ds_for("garbage-bob"))


def test_build_engine_oauth_validates_before_importing_optional_driver() -> None:
    """Config errors surface without the optional 'bigquery' extra."""
    ds = DatasourceConfig(name="bq", type="bigquery", oauth_credentials_json="not json")
    dialect = BigqueryDialect()
    with (
        patch.dict("sys.modules", {"google.cloud": None, "google.oauth2.credentials": None}),
        pytest.raises(ValueError, match="is not valid JSON"),
    ):
        dialect.build_engine(ds, connection_string="bigquery://p/d")


# Outer-wrap ORDER BY — BigQuery parses a quoted dotted alias into one part
# per segment, so the ORDER BY must name the whole carried alias.


@pytest.mark.parametrize(
    ("column", "alias"),
    [("orders.created_at", "orders___created_at"), ("max(orders.amount)", "orders___amount_max")],
)
async def test_bigquery_outer_wrap_order_by_keeps_full_alias(column: str, alias: str) -> None:
    """No empty backtick qualifier; the alias keeps its dataset prefix (public or hidden)."""
    sql = await gen(cumsum_chain(order=[{"field": column, "direction": "desc"}]),
                    dialect="bigquery")
    assert "``" not in sql, f"empty identifier emitted: {sql}"
    assert outer_order(sql, "bigquery") == [(alias, "", True)], sql


async def test_bigquery_computed_measure_with_order_by_resolves() -> None:
    """A computed metric ordered by time renders a valid BigQuery outer wrap."""
    model = SlayerDataset(
        name="orders",
        source="orders",
        data_source="bq",
        default_time_dimension="created_at",
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.FLOAT),
            DatasetField(name="created_at", expression="created_at", datatype=DataType.DATETIME),
            DatasetField(name="revenue", expression="amount", datatype=DataType.FLOAT),
            DatasetField(name="quantity", expression="quantity", datatype=DataType.FLOAT),
        ], primary_key=['id'],
    )
    query = SlayerQuery(
        population="orders",
        time_dimensions=[
            TimeDimension(field="orders.created_at", granularity=TimeGranularity.MONTH)
        ],
        metrics=[QueryMetric(metric="sum(orders.revenue) / sum(orders.quantity)", alias="aov")],
        order=[OrderItem(field="orders.created_at", direction="desc")],
        limit=6,
    )
    sql = await _engine_generate(query=query, dataset=model, dialect="bigquery")
    assert "``" not in sql, f"empty identifier emitted: {sql}"
    # BigQuery bans dots in output aliases, so the dotted result key
    # ``orders.created_at`` is mangled to ``orders___created_at`` and must
    # match across SELECT / GROUP BY / ORDER BY.
    assert "ORDER BY\n  `orders___created_at` DESC" in sql, sql
