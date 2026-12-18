"""The Spark family's SQL: Spark and Databricks share one grammar, valid on Spark 3.5 and Spark 4 alike."""

from __future__ import annotations

import re
from typing import Any

import pytest
import sqlglot
from sqlglot import exp

from slayer.core.enums import DataType
from slayer.core.errors import ScalarArgumentError, UnsupportedServerFunctionError, WindowFunctionError
from slayer.core.models import DatasetField, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.sql.dialects import dialect_for_ds_type
from tests._dev2015_fixtures import DS_GRANULARITIES, TWO_FACTS, spine_datasets, spine_td
from tests._dev2101_fixtures import emit
from tests._dev2120_fixtures import emit_lib, lib_query
from tests._dev2137_fixtures import all_datasets
from tests._dev2457_fixtures import raw, window_datasets
from tests._engine_helpers import _engine_generate
from tests._time_points_fixtures import PinnedClock

FAMILY = ("spark", "databricks")
GRANULARITIES = ("second", "minute", "hour", "day", "week", "week_sunday", "month", "quarter", "year")

ORDERS = SlayerDataset(
    name="orders", sql_table="orders", data_source="test",
    fields=[
        DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
        DatasetField(name="amount", datatype=DataType.FLOAT),
        DatasetField(name="refunds", datatype=DataType.INTEGER),
        DatasetField(name="status", datatype=DataType.STRING),
        DatasetField(name="order_date", datatype=DataType.DATE),
        DatasetField(name="created_at", datatype=DataType.DATETIME),
    ],
)


async def _orders(dialect: str, **body: Any) -> str:
    """Whitespace-normalised SQL of an ``orders`` query."""
    query = SlayerQuery.model_validate({"population": "orders", **body})
    return " ".join((await _engine_generate(query=query, dataset=ORDERS, dialect=dialect)).split())


async def _metric(dialect: str, expression: str) -> str:
    return _unquoted(await _orders(dialect, metrics=[{"metric": expression, "alias": "v"}]))


async def _dimension(dialect: str, expression: str) -> str:
    return _unquoted(await _orders(dialect, dimensions=["orders.id", {"field": expression, "alias": "v"}]))


def _unquoted(sql: str) -> str:
    """``sql`` upper-cased without its quoted identifiers."""
    return re.sub(r"`[^`]*`", "", sql).upper()


def _calls(sql: str, *names: str) -> bool:
    """Whether ``sql`` calls one of ``names`` (never a longer name ending in it)."""
    return re.search(rf"(?<![A-Z0-9_])({'|'.join(names)})\s*\(", sql.upper()) is not None


async def _lists(dialect: str, **body: Any) -> str:
    return await emit(SlayerQuery.model_validate(body), dialect=dialect, datasets=all_datasets())


# --------------------------------------------------------------------------- #
# Percentiles (spec: aggregations/distinct-and-percentiles › Percentiles are exact on Spark and Databricks)
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("dialect", FAMILY)
class TestPercentiles:
    @pytest.mark.parametrize("expression", ["median(orders.amount)", "percentile(orders.amount, p=0.25)"])
    async def test_median_and_percentile_are_exact(self, dialect: str, expression: str) -> None:
        """Spec: aggregations/distinct-and-percentiles › Exact median; Databricks median."""
        sql = await _metric(dialect, expression)
        assert "APPROX" not in sql, sql

    @pytest.mark.parametrize("field", ["order_date", "status", "created_at"])
    async def test_a_discrete_percentile_of_a_non_number_is_ranked(self, dialect: str, field: str) -> None:
        """Spec: aggregations/distinct-and-percentiles › A discrete percentile of a date and of text."""
        sql = await _metric(dialect, f"percentile_disc(orders.{field}, p=0.5)")
        assert "APPROX" not in sql, sql
        assert not _calls(sql, "PERCENTILE_DISC"), sql

    async def test_percentile_approx_is_the_native_function_as_a_float(self, dialect: str) -> None:
        sql = await _metric(dialect, "percentile_approx(orders.amount, p=0.5)")
        assert _calls(sql, "PERCENTILE_APPROX", "APPROX_PERCENTILE"), sql
        assert "AS DOUBLE)" in sql, sql


# --------------------------------------------------------------------------- #
# Dates (spec: queries/date-functions › Date functions agree on Spark and Databricks)
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("dialect", FAMILY)
class TestDates:
    @pytest.mark.parametrize("granularity", GRANULARITIES)
    async def test_a_timestamp_bucket_is_date_trunc(self, dialect: str, granularity: str) -> None:
        """Spec: queries/date-functions › Day and hour buckets; Databricks buckets."""
        sql = _unquoted(await _orders(dialect, metrics=[{"metric": "count(orders.*)"}], time_dimensions=[
            {"field": "orders.created_at", "granularity": granularity}]))
        assert _calls(sql, "DATE_TRUNC"), sql
        assert not _calls(sql, "TRUNC"), sql

    async def test_date_trunc_of_a_day_is_not_trunc(self, dialect: str) -> None:
        sql = await _dimension(dialect, "date_trunc('day', orders.created_at)")
        assert _calls(sql, "DATE_TRUNC"), sql
        assert not _calls(sql, "TRUNC"), sql

    @pytest.mark.parametrize("part", ["isoyear", "isodow", "week", "epoch"])
    @pytest.mark.parametrize("field", ["order_date", "created_at"])
    async def test_a_part_names_a_field_the_server_extracts(self, dialect: str, field: str, part: str) -> None:
        """Spec: queries/date-functions › ISO parts and the epoch."""
        sql = await _dimension(dialect, f"date_part('{part}', orders.{field})")
        assert not re.search(r"\b(ISOYEAR|ISODOW|EPOCH)\s+FROM\b", sql), sql

    async def test_a_day_difference_is_not_a_date_subtraction(self, dialect: str) -> None:
        sql = await _dimension(dialect, "date_diff('day', orders.order_date, orders.created_at)")
        assert not re.search(r"AS DATE\)\s*-\s*CAST\(", sql), sql

    @pytest.mark.parametrize("expression", [
        "date_diff('hour', orders.created_at, orders.order_date)", "date_diff('month', orders.order_date, orders.created_at)",
        "date_add(orders.order_date, 2, 'hour')", "date_add(orders.created_at, -1, 'month')",
        "date_add(orders.order_date, 3, 'day')",
    ])
    async def test_date_arithmetic_emits(self, dialect: str, expression: str) -> None:
        assert await _dimension(dialect, expression)

    @pytest.mark.parametrize("size", [1, 40, 30_000])
    def test_an_integer_sequence_is_not_recursive(self, dialect: str, size: int) -> None:
        sql = dialect_for_ds_type(dialect).build_integer_sequence(size=size).sql(dialect=dialect).upper()
        assert "RECURSIVE" not in sql, sql
        assert _calls(sql, "SEQUENCE"), sql

    async def test_the_time_spine_has_no_recursive_cte(self, dialect: str) -> None:
        """Spec: queries/date-functions › The time spine on Spark 3.5."""
        models = spine_datasets()
        sql = await _engine_generate(
            query=SlayerQuery.model_validate({"metrics": TWO_FACTS, "time_dimensions": [spine_td(granularity="day")]}),
            dataset=models[0], extra_datasets=models[1:], dialect=dialect, validate=False, clock=PinnedClock(),
            datasource_fields=DS_GRANULARITIES,
        )
        assert "RECURSIVE" not in sql.upper(), sql


@pytest.mark.parametrize("expression", [
    "date_trunc('day', orders.created_at)", "date_add(orders.order_date, 2, 'hour')",
    "CAST(orders.order_date AS TIMESTAMP)", "TIMESTAMP '2024-01-02 03:04:05'",
])
async def test_a_naive_timestamp_spark_produces_is_not_an_instant(expression: str) -> None:
    """Spec: queries/time-zones › A Spark TIMESTAMP column is an instant."""
    sql = await _dimension("spark", expression)
    assert "TIMESTAMP_NTZ" in sql, sql
    assert not re.search(r"AS TIMESTAMP\)", sql), sql


async def test_a_naive_spark_bucket_is_not_an_instant() -> None:
    """Spec: queries/time-zones › A Spark TIMESTAMP column is an instant."""
    sql = _unquoted(await _orders("spark", metrics=[{"metric": "count(orders.*)"}], time_dimensions=[
        {"field": "orders.order_date", "granularity": "hour"}]))
    assert not re.search(r"AS TIMESTAMP\)", sql), sql


# --------------------------------------------------------------------------- #
# The portable library (spec: queries/scalar-functions)
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("dialect", FAMILY)
class TestLibrary:
    @pytest.mark.parametrize(("expression", "function"), [
        ("regexp_extract(lib.notes, 'paid(.*)late', 1)", "REGEXP_EXTRACT"),
        ("json_value(lib.payload, '$.a.b')", "GET_JSON_OBJECT"),
        ("TRY_CAST(lib.num_txt AS INT)", "TRY_CAST"),
        ("regexp_count(lib.tag, '[0-9]')", "REGEXP_COUNT"),
        ("split_part(lib.s, '/', 2)", "SPLIT_PART"),
    ])
    async def test_own_functions(self, dialect: str, expression: str, function: str) -> None:
        """Spec: queries/scalar-functions › Databricks gets the family's SQL."""
        sql = await emit_lib(lib_query(expression), dialect=dialect)
        assert _calls(sql, function), sql

    async def test_strpos_is_not_spelled_strpos(self, dialect: str) -> None:
        sql = await emit_lib(lib_query("strpos(lib.s, lib.p)"), dialect=dialect)
        assert not _calls(sql, "STRPOS"), sql

    async def test_text_meets_a_number_through_try_cast(self, dialect: str) -> None:
        """Spec: queries/scalar-functions › Coercion runs on Spark."""
        sql = await emit_lib(lib_query(filter=["lib.num_txt > 100"]), dialect=dialect)
        assert _calls(sql, "TRY_CAST"), sql

    async def test_a_quote_is_backslash_escaped(self, dialect: str) -> None:
        """Spec: queries/scalar-functions › A quote in a string literal."""
        sql = await _orders(dialect, dimensions=["orders.id"], filter=["orders.status = 'O''Brien'"])
        assert r"'O\'Brien'" in sql, sql
        assert "O''Brien" not in sql, sql

    async def test_a_ratio_guards_its_denominator(self, dialect: str) -> None:
        """Spec: queries/scalar-functions › Division by zero under both settings."""
        sql = _unquoted(await _orders(dialect, metrics=[
            {"metric": "sum(orders.amount) / count(orders.refunds)", "alias": "v"}]))
        assert _calls(sql, "NULLIF", "TRY_DIVIDE"), sql

    async def test_regexp_count_of_an_empty_matching_pattern_is_refused(self, dialect: str) -> None:
        """Spec: queries/scalar-functions › Spark runs the whole library."""
        query = lib_query("regexp_count(lib.tag, 'x*')")
        with pytest.raises(ScalarArgumentError) as info:
            await emit_lib(query, dialect=dialect)
        assert dialect_for_ds_type(dialect).database_name in str(info.value), str(info.value)


@pytest.mark.parametrize("text", ["current_time()", "CURRENT_TIME"])
async def test_databricks_refuses_the_clock(text: str) -> None:
    """Spec: queries/scalar-functions › Databricks gets the family's SQL."""
    query = lib_query(text)
    with pytest.raises(UnsupportedServerFunctionError) as info:
        await emit_lib(query, dialect="databricks")
    assert "Databricks" in str(info.value), str(info.value)
    assert "current_time" in str(info.value).lower(), str(info.value)


# --------------------------------------------------------------------------- #
# Lists (spec: models/list-columns, queries/list-functions, aggregations/collect)
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("dialect", FAMILY)
class TestLists:
    async def test_element_access_reads_the_elements(self, dialect: str) -> None:
        """Spec: models/list-columns › Element access on Databricks."""
        sql = await _lists(dialect, population="contractors", dimensions=["contractors.skills.value"])
        assert "EXPLODE" in sql.upper(), sql

    @pytest.mark.parametrize("expression", ["length(contractors.skills)", "length(['go', 'sql'])"])
    async def test_a_length_is_null_safe(self, dialect: str, expression: str) -> None:
        """Spec: queries/scalar-functions › An empty or NULL list's length."""
        sql = await _lists(dialect, population="contractors",
                           dimensions=["contractors.id", {"field": expression, "alias": "v"}])
        assert _calls(sql, "ARRAY_SIZE"), sql
        assert not _calls(sql, "SIZE", "CARDINALITY"), sql

    @pytest.mark.parametrize("body", [
        {"population": "contractors", "metrics": [{"metric": "count(contractors.*)", "alias": "n"}],
         "filter": ["contractors.skills.value = 'go'"]},
        {"population": "assignments", "dimensions": ["assignments.id"], "filter": ["contractors.skills.value = 'sql'"]},
    ], ids=["own-list", "joined-list"])
    async def test_an_element_filter_is_a_lambda(self, dialect: str, body: dict[str, Any]) -> None:
        """Spec: models/list-columns › An element filter in a correlated position on Spark."""
        sql = await _lists(dialect, **body)
        assert "->" in sql, sql
        tree = sqlglot.parse_one(sql, dialect=dialect)
        assert not [e for e in tree.find_all(exp.Exists) if e.find(exp.Explode)], sql  # an internal error on 3.5

    @pytest.mark.parametrize(("expression", "function"), [
        ("contains(contractors.skills, 'go')", "ARRAY_CONTAINS"),
        ("contains_any(contractors.skills, ['go', 'sql'])", "ARRAYS_OVERLAP"),
        ("contains_all(contractors.skills, contractors.required)", "ARRAY_EXCEPT"),
    ])
    async def test_a_list_function_is_the_servers_own(self, dialect: str, expression: str, function: str) -> None:
        sql = await _lists(dialect, population="contractors", dimensions=["contractors.id"], filter=[expression])
        assert _calls(sql, function), sql

    async def test_grouping_by_a_list_emits(self, dialect: str) -> None:
        assert await _lists(dialect, population="contractors", dimensions=["contractors.skills"],
                            metrics=[{"metric": "count(contractors.*)", "alias": "n"}])

    @pytest.mark.parametrize("measure", ["collect(contractors.city)", "collect(contractors.skills.value)"])
    async def test_collect_gathers_a_list(self, dialect: str, measure: str) -> None:
        sql = await _lists(dialect, population="contractors", dimensions=["contractors.team"],
                           metrics=[{"metric": measure, "alias": "c"}])
        assert _calls(sql, "COLLECT_LIST", "ARRAY_AGG"), sql


# --------------------------------------------------------------------------- #
# Windows (spec: queries/window-functions › Spark runs the required windows and the windowed median and percentile)
# --------------------------------------------------------------------------- #
async def _window(dialect: str, expression: str) -> str:
    models = window_datasets()
    query = SlayerQuery.model_validate(raw("orders", expression))
    return await _engine_generate(query=query, dataset=models[0], extra_datasets=models[1:], dialect=dialect,
                                  validate=False)


@pytest.mark.parametrize("dialect", FAMILY)
class TestWindows:
    @pytest.mark.parametrize("expression", [
        "MEDIAN(orders.amount) OVER ()", "MEDIAN(orders.amount) OVER (PARTITION BY orders.region)",
        "PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY orders.amount) OVER (PARTITION BY orders.region)",
    ])
    async def test_a_windowed_median_and_percentile_emit(self, dialect: str, expression: str) -> None:
        """Spec: queries/window-functions › A windowed median."""
        sql = _unquoted(await _window(dialect, expression))
        assert re.search(r"\bOVER\s*\(", sql), sql
        assert "APPROX" not in sql, sql

    async def test_a_windowed_distinct_count_is_refused(self, dialect: str) -> None:
        """Spec: queries/window-functions › A windowed distinct count is refused."""
        with pytest.raises(WindowFunctionError) as info:
            await _window(dialect, "COUNT(DISTINCT orders.region) OVER ()")
        message = str(info.value)
        assert "COUNT(DISTINCT" in message, message
        assert dialect_for_ds_type(dialect).database_name in message, message
