"""The Spark family's SQL: Spark and Databricks share one grammar, valid on Spark 3.5 and Spark 4 alike."""

from __future__ import annotations

import re
from typing import Any

import pytest
import sqlglot
from sqlglot import exp
from sqlglot.expressions.core import Expression

from slayer.core.enums import DataType
from slayer.core.errors import ScalarArgumentError, UnsupportedServerFunctionError, WindowFunctionError
from slayer.core.models import DatasetField, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.sql.dialects import dialect_for_ds_type
from slayer.sql.dialects.base import LIST_POSITION, LIST_VALUE
from tests._array_agg_fixtures import body as array_agg_body
from tests._array_agg_fixtures import orders_dataset as array_agg_orders
from tests._dev2015_fixtures import DS_GRANULARITIES, TWO_FACTS, spine_datasets, spine_td
from tests._dev2101_fixtures import emit
from tests._dev2120_fixtures import emit_lib, lib_query
from tests._dev2137_fixtures import all_datasets
from tests._dev2457_fixtures import raw, window_datasets
from tests._engine_helpers import _engine_generate
from tests._exact_decimal_fixtures import d as decimal_d
from tests._exact_decimal_fixtures import emit as decimal_emit
from tests._exact_decimal_fixtures import m as decimal_m
from tests._exact_decimal_fixtures import q as decimal_q
from tests._time_points_fixtures import PinnedClock

FAMILY = ("spark", "databricks")
GRANULARITIES = ("second", "minute", "hour", "day", "week", "week_sunday", "month", "quarter", "year")

ORDERS = SlayerDataset(
    name="orders", source="orders", primary_key=["id"], data_source="test",
    fields=[
        DatasetField(name="id", datatype=DataType.INTEGER),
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


def _truncs_dates_only(sql: str) -> bool:
    """Whether every ``TRUNC`` takes a ``CAST(… AS DATE)``: of a timestamp it is NULL below a week."""
    text = sql.upper()
    every = re.findall(r"(?<![A-Z0-9_])TRUNC\(", text)
    of_dates = re.findall(r"(?<![A-Z0-9_])TRUNC\(CAST\([^']*? AS DATE\), '", text)
    return len(every) == len(of_dates)


async def _lists(dialect: str, **body: Any) -> str:
    return await emit(SlayerQuery.model_validate(body), dialect=dialect, datasets=all_datasets())


#: List queries by the relation they expand the list with: joined to its parent, and with each element's position.
LIST_ELEMENT_QUERIES: dict[str, dict[str, Any]] = {
    "joined": {"population": "contractors", "dimensions": ["contractors.skills.value"]},
    "positioned": {"population": "assignments", "dimensions": ["assignments.id"],
                   "metrics": [{"metric": "count(contractors.skills.*)", "alias": "n"}]},
}


def _generators(tree: exp.Expr) -> list[exp.Explode]:
    return list(tree.find_all(exp.Explode))


def _projecting_select(generator: exp.Explode) -> exp.Select | None:
    """The SELECT whose list holds ``generator`` (under its alias), else None."""
    node: exp.Expr = generator
    while isinstance(node.parent, (exp.Alias, exp.Aliases)):
        node = node.parent
    parent = node.parent
    return parent if isinstance(parent, exp.Select) and node.arg_key == "expressions" else None


def _function_tables(tree: exp.Expr) -> list[str]:
    return [t.sql() for t in tree.find_all(exp.Table) if isinstance(t.this, exp.Func)]


def _list_relation(dialect: str, *, leading: bool, positioned: bool) -> exp.Expr:
    """The dialect's list relation over ``orders.tags``, rendered and read back."""
    relation = dialect_for_ds_type(dialect).list_relation(
        exp.column("tags", table="orders"), alias=exp.to_identifier("t"), element=DataType.STRING, leading=leading,
        positioned=positioned).relation
    statement = exp.select(exp.Literal.number(1)).from_(relation) if leading else exp.select(
        exp.column(LIST_VALUE, table="t")).from_("orders").join(relation, join_type="CROSS")
    return sqlglot.parse_one(statement.sql(dialect=dialect), dialect=dialect)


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
    async def test_a_timestamp_bucket_is_built_in_civil_time(self, dialect: str, granularity: str) -> None:
        """Spec: queries/date-functions › Day and hour buckets; Databricks buckets; A naive time in a daylight-saving
        gap."""
        sql = _unquoted(await _orders(dialect, metrics=[{"metric": "count(orders.*)"}], time_dimensions=[
            {"field": "orders.created_at", "granularity": granularity}]))
        assert not _calls(sql, "DATE_TRUNC"), sql
        assert _truncs_dates_only(sql), sql

    async def test_date_trunc_of_a_day_is_not_trunc(self, dialect: str) -> None:
        sql = await _dimension(dialect, "date_trunc('day', orders.created_at)")
        assert not _calls(sql, "DATE_TRUNC"), sql
        assert _truncs_dates_only(sql), sql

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
        sql = await emit_lib(lib_query(filters=["lib.num_txt > 100"]), dialect=dialect)
        assert _calls(sql, "TRY_CAST"), sql

    async def test_a_quote_is_backslash_escaped(self, dialect: str) -> None:
        """Spec: queries/scalar-functions › A quote in a string literal."""
        sql = await _orders(dialect, dimensions=["orders.id"], filters=["orders.status = 'O''Brien'"])
        assert r"'O\'Brien'" in sql, sql
        assert "O''Brien" not in sql, sql

    async def test_a_ratio_guards_its_denominator(self, dialect: str) -> None:
        """Spec: queries/scalar-functions › Division by zero under both settings."""
        sql = _unquoted(await _orders(dialect, metrics=[
            {"metric": "sum(orders.amount) / count(orders.refunds)", "alias": "v"}]))
        assert _calls(sql, "NULLIF", "TRY_DIVIDE"), sql

    async def test_a_json_key_holding_a_question_mark_is_refused(self, dialect: str) -> None:
        """Spark 3.5 reads a bracket-quoted key holding ``?`` as NULL."""
        query = lib_query("json_value(lib.payload, '$.\"a?b\"')")
        with pytest.raises(ScalarArgumentError, match=r"a quote, a bracket or a \?"):
            await emit_lib(query, dialect=dialect)

    async def test_a_root_json_number_is_read_through_a_wrapping_object(self, dialect: str) -> None:
        """``from_json`` takes no scalar schema: the root is a member of an object."""
        sql = await emit_lib(lib_query("json_value(lib.payload, '$' RETURNING INT)"), dialect=dialect)
        assert not re.search(r"'(double|bigint|int)'", sql, re.IGNORECASE), sql
        assert "struct<v:" in sql, sql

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

    @pytest.mark.parametrize("shape", sorted(LIST_ELEMENT_QUERIES))
    async def test_a_list_is_expanded_in_a_select_list(self, dialect: str, shape: str) -> None:
        """Spec: sql/forced-filters › A list's elements are scoped on Spark."""
        sql = await _lists(dialect, **LIST_ELEMENT_QUERIES[shape])
        tree = sqlglot.parse_one(sql, dialect=dialect)
        generators = _generators(tree)
        assert generators, sql
        assert all(_projecting_select(g) is not None for g in generators), sql
        assert _function_tables(tree) == [], sql
        assert any(isinstance(g, exp.Posexplode) for g in generators) == (shape == "positioned"), sql

    @pytest.mark.parametrize("leading", [True, False], ids=["leading", "joined"])
    def test_a_plain_list_relation_projects_explode_as_the_value(self, dialect: str, leading: bool) -> None:
        tree = _list_relation(dialect, leading=leading, positioned=False)
        [generator] = _generators(tree)
        assert not isinstance(generator, exp.Posexplode)
        assert _projecting_select(generator) is not None, tree.sql(dialect=dialect)
        assert generator.parent is not None
        assert generator.parent.alias == LIST_VALUE, tree.sql(dialect=dialect)
        assert _function_tables(tree) == []

    @pytest.mark.parametrize("leading", [True, False], ids=["leading", "joined"])
    def test_a_positioned_list_relation_wraps_posexplode(self, dialect: str, leading: bool) -> None:
        """``POSEXPLODE(…) AS (p, value)`` in an inner SELECT; its wrapper numbers the position from 1."""
        tree = _list_relation(dialect, leading=leading, positioned=True)
        [generator] = _generators(tree)
        assert isinstance(generator, exp.Posexplode)
        inner = _projecting_select(generator)
        assert inner is not None, tree.sql(dialect=dialect)
        aliases = generator.parent
        assert isinstance(aliases, exp.Aliases), tree.sql(dialect=dialect)
        assert [a.name for a in aliases.expressions][1] == LIST_VALUE
        assert isinstance(inner.parent, exp.Subquery), tree.sql(dialect=dialect)
        wrapper = inner.parent.parent_select
        assert wrapper is not None, tree.sql(dialect=dialect)
        assert set(wrapper.named_selects) == {LIST_VALUE, LIST_POSITION}, tree.sql(dialect=dialect)
        position = next(e for e in wrapper.expressions if e.alias == LIST_POSITION).this
        assert isinstance(position, exp.Add), tree.sql(dialect=dialect)
        assert position.expression.sql() == "1"
        assert _function_tables(tree) == []

    @pytest.mark.parametrize("positioned", [False, True], ids=["plain", "positioned"])
    def test_a_joined_list_relation_is_lateral_and_a_leading_one_is_not(self, dialect: str, positioned: bool) -> None:
        assert list(_list_relation(dialect, leading=False, positioned=positioned).find_all(exp.Lateral))
        assert not list(_list_relation(dialect, leading=True, positioned=positioned).find_all(exp.Lateral))

    @pytest.mark.parametrize("positioned", [False, True], ids=["plain", "positioned"])
    @pytest.mark.parametrize("leading", [True, False], ids=["leading", "joined"])
    def test_a_list_relation_keeps_non_null_elements_only(self, dialect: str, leading: bool, positioned: bool) -> None:
        [generator] = _generators(_list_relation(dialect, leading=leading, positioned=positioned))
        assert generator.this.sql(dialect=dialect).upper().startswith("FILTER("), generator.sql(dialect=dialect)

    @pytest.mark.parametrize("expression", ["length(contractors.skills)", "length(['go', 'sql'])"])
    async def test_a_length_is_null_safe(self, dialect: str, expression: str) -> None:
        """Spec: queries/scalar-functions › An empty or NULL list's length."""
        sql = await _lists(dialect, population="contractors",
                           dimensions=["contractors.id", {"field": expression, "alias": "v"}])
        assert _calls(sql, "ARRAY_SIZE"), sql
        assert not _calls(sql, "SIZE", "CARDINALITY"), sql

    @pytest.mark.parametrize("body", [
        {"population": "contractors", "metrics": [{"metric": "count(contractors.*)", "alias": "n"}],
         "filters": ["contractors.skills.value = 'go'"]},
        {"population": "assignments", "dimensions": ["assignments.id"], "filters": ["contractors.skills.value = 'sql'"]},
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
        sql = await _lists(dialect, population="contractors", dimensions=["contractors.id"], filters=[expression])
        assert _calls(sql, function), sql

    async def test_grouping_by_a_list_emits(self, dialect: str) -> None:
        assert await _lists(dialect, population="contractors", dimensions=["contractors.skills"],
                            metrics=[{"metric": "count(contractors.*)", "alias": "n"}])

    @pytest.mark.parametrize("measure", ["collect(contractors.city)", "collect(contractors.skills.value)"])
    async def test_collect_gathers_a_list(self, dialect: str, measure: str) -> None:
        sql = await _lists(dialect, population="contractors", dimensions=["contractors.team"],
                           metrics=[{"metric": measure, "alias": "c"}])
        assert _calls(sql, "COLLECT_LIST", "ARRAY_AGG"), sql


@pytest.mark.parametrize("shape", sorted(LIST_ELEMENT_QUERIES))
async def test_databricks_renders_the_spark_list_expansion(shape: str) -> None:
    body = LIST_ELEMENT_QUERIES[shape]
    assert await _lists("databricks", **body) == await _lists("spark", **body)


# --------------------------------------------------------------------------- #
# ARRAY_AGG (spec: aggregations/array-agg › ARRAY_AGG runs where the database can hold its value)
# --------------------------------------------------------------------------- #
async def _array_agg(dialect: str, expression: str, *, filters: tuple[str, ...] = (), raw: bool = False) -> str:
    query = SlayerQuery.model_validate(array_agg_body(expression, filters=filters))
    sql = " ".join((await _engine_generate(query=query, dataset=array_agg_orders(), dialect=dialect)).split())
    return sql if raw else _unquoted(sql)


def _guards_an_empty_list(sql: str, *, dialect: str) -> bool:
    """Whether ``sql`` compares a list's size with 0 (Spark gathers ``[]`` over no values)."""
    comparisons = sqlglot.parse_one(sql, dialect=dialect).find_all(exp.EQ, exp.NEQ, exp.GT, exp.GTE, exp.LT, exp.LTE)
    return any({type(side) for side in (c.this, c.expression)} >= {exp.ArraySize, exp.Literal}
               and any(isinstance(side, exp.Literal) and side.name == "0" for side in (c.this, c.expression))
               for c in comparisons)


#: ``ORDER BY`` two keys, the second under each NULL placement.
TWO_KEY_ORDERS = ("orders.status", "orders.status DESC", "orders.status NULLS FIRST", "orders.status DESC NULLS LAST")


@pytest.mark.parametrize("dialect", FAMILY)
class TestArrayAgg:
    @pytest.mark.parametrize("expression", [
        "ARRAY_AGG(orders.status)", "ARRAY_AGG(DISTINCT orders.status)",
        "ARRAY_AGG(orders.status) FILTER (WHERE orders.amount > 45)",
    ])
    async def test_null_inputs_are_wrapped_before_gathering(self, dialect: str, expression: str) -> None:
        """Spec: aggregations/array-agg › Spark keeps NULL elements; Databricks renders the Spark SQL."""
        sql = await _array_agg(dialect, expression)
        assert _calls(sql, "COLLECT_SET" if "DISTINCT" in expression else "COLLECT_LIST"), sql
        assert _calls(sql, "STRUCT", "NAMED_STRUCT"), sql
        assert not _calls(sql, "ARRAY_AGG"), sql  # drops NULL inputs

    async def test_a_filter_selects_the_gathered_rows(self, dialect: str) -> None:
        sql = await _array_agg(dialect, "ARRAY_AGG(orders.status) FILTER (WHERE orders.amount > 45)")
        assert "> 45" in sql, sql

    @pytest.mark.parametrize("expression", ["ARRAY_AGG(orders.status)", "ARRAY_AGG(DISTINCT orders.status)"])
    async def test_no_element_is_null(self, dialect: str, expression: str) -> None:
        """A gathered list with no element (no rows, or a filter keeping none) is NULL."""
        sql = await _array_agg(dialect, expression, filters=("orders.amount > 1000",), raw=True)
        assert _guards_an_empty_list(sql, dialect=dialect), sql

    @pytest.mark.parametrize("second", TWO_KEY_ORDERS)
    async def test_an_order_is_a_comparator_sort(self, dialect: str, second: str) -> None:
        sql = await _array_agg(dialect, f"ARRAY_AGG(orders.status ORDER BY orders.region DESC, {second})")
        assert _calls(sql, "ARRAY_SORT"), sql
        assert "->" in sql, sql

    async def test_each_null_placement_renders_its_own_order(self, dialect: str) -> None:
        texts = {await _array_agg(dialect, f"ARRAY_AGG(orders.status ORDER BY orders.region DESC, {second})")
                 for second in TWO_KEY_ORDERS}
        assert len(texts) == len(TWO_KEY_ORDERS), texts


@pytest.mark.parametrize("expression", [
    "ARRAY_AGG(DISTINCT orders.status ORDER BY orders.status)", "ARRAY_AGG(orders.status ORDER BY orders.placed DESC)",
])
async def test_databricks_renders_the_spark_array_agg(expression: str) -> None:
    """Spec: aggregations/array-agg › Databricks renders the Spark SQL."""
    assert await _array_agg("databricks", expression) == await _array_agg("spark", expression)


# --------------------------------------------------------------------------- #
# Rounding (spec: queries/scalar-functions › Spark divides and rounds as every Tier-1 dialect does)
# --------------------------------------------------------------------------- #
def _constant(node: Expression) -> bool:
    return isinstance(node, exp.Literal) or (isinstance(node, exp.Neg) and isinstance(node.this, exp.Literal))


def _rounds_to_constant_digits(sql: str, *, dialect: str) -> bool:
    """Whether every ``ROUND`` in ``sql`` takes a constant digit count (Spark's ``round`` takes no other)."""
    return all(r.args.get("decimals") is None or _constant(r.args["decimals"])
               for r in sqlglot.parse_one(sql, dialect=dialect).find_all(exp.Round))


def _reads(sql: str, *columns: str) -> bool:
    return all(f"lib.{c}" in sql.lower() for c in columns)


@pytest.mark.parametrize("dialect", FAMILY)
class TestRounding:
    @pytest.mark.parametrize(("expression", "columns"), [
        ("round(lib.fh, lib.k - 1)", ("fh", "k")), ("round(lib.g, lib.k - 1)", ("g", "k")),
        ("round(lib.x / 3, lib.n)", ("x", "n")), ("round(lib.i, lib.k - 6)", ("i", "k")),
    ])
    async def test_a_column_digit_count_is_emulated(self, dialect: str, expression: str,
                                                    columns: tuple[str, ...]) -> None:
        """Spec: queries/scalar-functions › A digits argument read from a column."""
        sql = await emit_lib(lib_query(expression), dialect=dialect)
        assert _rounds_to_constant_digits(sql, dialect=dialect), sql
        assert _reads(sql, *columns), sql
        assert _calls(sql, "POWER", "POW"), sql  # the exact-tie form scales by a power of ten

    async def test_a_double_with_constant_digits_takes_the_reference_round(self, dialect: str) -> None:
        """Spark's ``ROUND`` rounds a DOUBLE by its shortest decimal text (``1.005`` to ``1.01``)."""
        sql = await emit_lib(lib_query("round(lib.fh, 2)"), dialect=dialect)
        assert not _calls(sql, "ROUND"), sql
        assert _calls(sql, "FLOOR"), sql

    async def test_a_decimal_with_constant_digits_keeps_round(self, dialect: str) -> None:
        sql = await decimal_emit(decimal_q(dimensions=[decimal_d("round(big.small, 2)")]), dialect=dialect)
        assert _calls(sql, "ROUND"), sql

    @pytest.mark.parametrize(("expression", "columns"), [
        ("trunc(lib.g, 2)", ("g",)), ("trunc(lib.g, -1)", ("g",)), ("trunc(lib.x, lib.n)", ("x", "n")),
        ("trunc(lib.x / 3, 2)", ("x",)),
    ])
    async def test_a_numeric_trunc_is_emulated(self, dialect: str, expression: str, columns: tuple[str, ...]) -> None:
        """Spec: queries/scalar-functions › trunc to digits."""
        sql = await emit_lib(lib_query(expression), dialect=dialect)
        assert not _calls(sql, "TRUNC", "TRUNCATE"), sql  # Spark's trunc takes a date
        assert _rounds_to_constant_digits(sql, dialect=dialect), sql
        assert _reads(sql, *columns), sql
        assert _calls(sql, "ROUND", "FLOOR", "CEIL", "CEILING"), sql


@pytest.mark.parametrize("dialect", FAMILY)
async def test_a_decimal_trunc_stays_decimal(dialect: str) -> None:
    """Spark's ``SIGN`` is a DOUBLE: a truncated decimal quotient steps back by an integer sign."""
    sql = await decimal_emit(decimal_q(metrics=[decimal_m("trunc(sum(big.small) / sum(big.qty), 2)")]), dialect=dialect)
    assert not _calls(sql, "SIGN", "SIGNUM"), sql


@pytest.mark.parametrize("expression", ["round(lib.fh, lib.k - 1)", "trunc(lib.g, 2)", "trunc(lib.x, lib.n)"])
async def test_databricks_renders_the_spark_rounding(expression: str) -> None:
    """Spec: queries/scalar-functions › Spark divides and rounds as every Tier-1 dialect does."""
    query = lib_query(expression)
    assert await emit_lib(query, dialect="databricks") == await emit_lib(query, dialect="spark")


# --------------------------------------------------------------------------- #
# Exact decimals (spec: queries/exact-decimals › Decimals are exact on Spark and Databricks)
# --------------------------------------------------------------------------- #
def _decimal_type(node: Expression) -> tuple[int, int] | None:
    """``(precision, scale)`` of a divide operand typed by a DECIMAL cast, through a ``NULLIF`` guard."""
    while isinstance(node, (exp.Paren, exp.Nullif)):
        node = node.this
    if not (isinstance(node, exp.Cast) and node.to.this is exp.DataType.Type.DECIMAL and len(node.to.expressions) == 2):
        return None
    precision, scale = (int(e.this.name) for e in node.to.expressions)
    return precision, scale


def _spark_quotient_scale(dividend: tuple[int, int], divisor: tuple[int, int]) -> int:
    """The scale Spark gives ``DECIMAL(p1,s1) / DECIMAL(p2,s2)``, cut where the precision would pass 38."""
    (p1, s1), (p2, s2) = dividend, divisor
    scale = max(6, s1 + p2 + 1)
    int_digits = p1 - s1 + s2
    return scale if int_digits + scale <= 38 else max(38 - int_digits, min(scale, 6))


#: A rounded quotient over a fractional divisor whose operands and ``n + 10`` digits fit 38; Spark's own division
#: keeps 10 fractional digits here.
FRACTIONAL_QUOTIENT = "round(CAST(big.small AS DECIMAL(12,2)) / CAST(big.qty AS DECIMAL(7,2)), 2)"


@pytest.mark.parametrize("dialect", FAMILY)
async def test_a_rounded_quotient_reaches_n_plus_10_digits(dialect: str) -> None:
    """Spec: queries/exact-decimals › A quotient over a fractional divisor."""
    sql = await decimal_emit(decimal_q(dimensions=[decimal_d(FRACTIONAL_QUOTIENT)]), dialect=dialect)
    quotients = [r.this.find(exp.Div) for r in sqlglot.parse_one(sql, dialect=dialect).find_all(exp.Round)]
    quotient = next((q for q in quotients if q is not None), None)
    assert quotient is not None, sql
    dividend, divisor = _decimal_type(quotient.this), _decimal_type(quotient.expression)
    assert dividend is not None, sql
    assert divisor is not None, sql
    assert _spark_quotient_scale(dividend, divisor) >= 12, sql


@pytest.mark.parametrize("expression", ["round(sum(big.small) / sum(big.qty), 2)",
                                        "round(sum(big.amount) / sum(big.small), 2)"])
async def test_databricks_renders_the_spark_decimal_quotient(expression: str) -> None:
    """Spec: queries/exact-decimals › Databricks renders the Spark SQL."""
    query = decimal_q(metrics=[decimal_m(expression)])
    assert await decimal_emit(query, dialect="databricks") == await decimal_emit(query, dialect="spark")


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
