"""``ARRAY_AGG`` with SQL's meaning (spec: aggregations/array-agg, aggregations/functional-form,
aggregations/distinct-and-percentiles); data in ``tests/_array_agg_fixtures.py``."""

from __future__ import annotations

import datetime as dt
import json
import re
from pathlib import Path
from typing import Any

import pytest
import sqlglot
from mcp.types import TextContent
from sqlglot import exp

from slayer.core.enums import BUILTIN_AGGREGATIONS, DataType
from slayer.core.errors import QueryTypeError, SlayerError, WindowFunctionError
from slayer.core.models import Aggregation, DatasetField, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.core.syntax import AggCall, canonical_metric_text, parse_expr
from slayer.mcp.server import create_mcp_server
from tests._array_agg_fixtures import (
    CASE_IDS,
    CASES,
    NO_ROWS,
    REFUSING_DATABASES,
    TWO_KEYS,
    TWO_KEYS_VALUE,
    Case,
    as_list,
    imported_orders,
    orders_document,
    body,
    check_array_agg,
    multiset,
    orders_dataset,
    orders_engine,
    per_region,
    run,
)
from tests._dev2137_fixtures import list_engine, query
from tests._dev1737_fixtures import TableSpec, seed_backend
from tests._engine_helpers import _engine_generate, seeded_exec_engine
from tests._mcp_results import text_blocks

N_ONLY = ("orders.region = 'N'",)


@pytest.fixture(scope="module")
async def engine():
    async with orders_engine() as e:
        yield e


async def _value(engine, expression: str, *, filters: tuple[str, ...] = N_ONLY) -> Any:
    resp = await run(engine, body(expression, grouped=False, filters=filters))
    assert len(resp.data) == 1, resp.data
    return resp.data[0]["v0"]


# --------------------------------------------------------------------------- #
# ARRAY_AGG returns SQL's value
# --------------------------------------------------------------------------- #
class TestValue:
    async def test_distinct_keeps_one_null_element(self, engine) -> None:
        """Spec: DISTINCT keeps one NULL element."""
        assert multiset(await _value(engine, "ARRAY_AGG(DISTINCT orders.status)")) == ["open", "paid", None]

    async def test_plain_keeps_duplicates_and_nulls(self, engine) -> None:
        """Spec: Plain ARRAY_AGG keeps duplicates and NULLs."""
        assert multiset(await _value(engine, "ARRAY_AGG(orders.status)")) == ["open", "paid", "paid", None]

    async def test_no_input_rows_give_null(self, engine) -> None:
        """Spec: No input rows give NULL."""
        resp = await run(engine, body("ARRAY_AGG(orders.status)", grouped=False, filters=(NO_ROWS,)))
        assert [r["v0"] for r in resp.data] == [None]

    @pytest.mark.parametrize("spelling", ["array_agg(distinct orders.status)", "Array_Agg(Distinct orders.status)",
                                          "ARRAY_AGG(  DISTINCT  /* c */ orders.status)"])
    async def test_callee_and_distinct_match_case_insensitively(self, engine, spelling: str) -> None:
        assert multiset(await _value(engine, spelling)) == ["open", "paid", None]

    @pytest.mark.parametrize("case", CASES, ids=CASE_IDS)
    async def test_value_matrix(self, engine, case: Case) -> None:
        resp = await run(engine, body(case.expression))
        expected = {k: (v if case.ordered or v is None else multiset(v)) for k, v in case.expected.items()}
        assert per_region(resp, ordered=case.ordered) == expected, resp.sql

    async def test_check_passes_on_duckdb(self, engine) -> None:
        await check_array_agg(engine)

    async def test_the_sql_emits_no_sort_without_order_by(self, engine) -> None:
        resp = await run(engine, body("ARRAY_AGG(orders.status)"))
        assert resp.sql is not None
        calls = list(sqlglot.parse_one(resp.sql, read="duckdb").find_all(exp.ArrayAgg))
        assert calls, resp.sql
        assert not [c for c in calls if c.find(exp.Order)], resp.sql


# --------------------------------------------------------------------------- #
# ARRAY_AGG orders as written
# --------------------------------------------------------------------------- #
class TestOrder:
    async def test_ordered_by_another_key(self, engine) -> None:
        """Spec: Ordered by another key."""
        got = await _value(engine, "ARRAY_AGG(orders.status ORDER BY orders.placed DESC)")
        assert as_list(got) == ["open", None, "paid", "paid"]

    async def test_default_null_placement(self, engine) -> None:
        """Spec: Default NULL placement."""
        asc = await _value(engine, "ARRAY_AGG(DISTINCT orders.status ORDER BY orders.status)")
        desc = await _value(engine, "ARRAY_AGG(DISTINCT orders.status ORDER BY orders.status DESC)")
        assert (as_list(asc), as_list(desc)) == (["open", "paid", None], [None, "paid", "open"])

    async def test_explicit_null_placement(self, engine) -> None:
        """Spec: Explicit NULL placement."""
        got = await _value(engine, "ARRAY_AGG(DISTINCT orders.status ORDER BY orders.status NULLS FIRST)")
        assert as_list(got) == [None, "open", "paid"]

    @pytest.mark.parametrize("text", ["ARRAY_AGG(DISTINCT orders.status ORDER BY status DESC)",
                                      "ARRAY_AGG(DISTINCT status ORDER BY orders.status DESC)"])
    async def test_distinct_ordered_by_its_argument_root_qualified_once(self, engine, text: str) -> None:
        assert as_list(await _value(engine, text)) == [None, "paid", "open"]

    async def test_explicit_asc_nulls_last(self, engine) -> None:
        got = await _value(engine, "ARRAY_AGG(DISTINCT orders.status ORDER BY orders.status ASC NULLS LAST)")
        assert as_list(got) == ["open", "paid", None]

    async def test_two_keys(self, engine) -> None:
        resp = await run(engine, body(TWO_KEYS, grouped=False))
        assert as_list(resp.data[0]["v0"]) == TWO_KEYS_VALUE

    @pytest.mark.parametrize("text", ["ARRAY_AGG(DISTINCT orders.status ORDER BY orders.placed)",
                                      "ARRAY_AGG(DISTINCT orders.status ORDER BY orders.status, orders.placed)"])
    def test_distinct_ordered_by_another_key(self, text: str) -> None:
        """Spec: DISTINCT ordered by another key."""
        with pytest.raises(ValueError, match=r"(?is)distinct.*argument"):
            parse_expr(text)

    async def test_distinct_ordered_by_another_key_in_a_query(self, engine) -> None:
        query = body("ARRAY_AGG(DISTINCT orders.status ORDER BY orders.placed)")
        with pytest.raises(SlayerError, match=r"(?is)distinct.*argument"):
            await engine.execute(query)

    @pytest.mark.parametrize("text", ["SUM(amount ORDER BY placed)", "count(amount ORDER BY placed)",
                                      "collect(status ORDER BY status)", "upper(status ORDER BY status)"])
    def test_order_by_in_another_call(self, text: str) -> None:
        """Spec: ORDER BY in another call."""
        with pytest.raises(ValueError):
            parse_expr(text)


# --------------------------------------------------------------------------- #
# FILTER excludes rows from ARRAY_AGG
# --------------------------------------------------------------------------- #
class TestFilter:
    async def test_a_filtered_out_row_is_no_element(self, engine) -> None:
        """Spec: A filtered-out row is no element."""
        resp = await run(engine, body("ARRAY_AGG(orders.status) FILTER (WHERE orders.amount >= 30)"))
        assert per_region(resp, ordered=False) == {"N": ["open", None], "S": ["zzz"]}

    async def test_a_group_with_no_filtered_rows_keeps_its_row(self, engine) -> None:
        """Spec: A group with no filtered rows keeps its row."""
        resp = await run(engine, body("ARRAY_AGG(orders.status) FILTER (WHERE orders.amount > 45)"))
        assert per_region(resp) == {"N": None, "S": ["zzz"]}

    async def test_filter_with_distinct_and_order(self, engine) -> None:
        resp = await run(engine, body(
            "ARRAY_AGG(DISTINCT orders.status ORDER BY orders.status DESC) FILTER (WHERE orders.amount >= 20)"))
        assert per_region(resp) == {"N": [None, "paid", "open"], "S": ["zzz"]}

    async def test_a_filtered_aggregate_beside_another(self, engine) -> None:
        resp = await run(engine, body("ARRAY_AGG(orders.status) FILTER (WHERE orders.amount > 45)",
                                      "sum(orders.amount)"))
        assert {r["r"]: (as_list(r["v0"]), int(r["v1"])) for r in resp.data} == {"N": (None, 100),
                                                                                  "S": (["zzz"], 50)}


# --------------------------------------------------------------------------- #
# ARRAY_AGG takes scalar inputs and returns a list
# --------------------------------------------------------------------------- #
class TestListResult:
    def test_is_a_builtin(self) -> None:
        assert "array_agg" in BUILTIN_AGGREGATIONS
        assert "collect" in BUILTIN_AGGREGATIONS

    async def test_list_functions_over_the_result(self, engine) -> None:
        """Spec: List functions over the result."""
        resp = await run(engine, body("length(ARRAY_AGG(orders.status))", "contains(ARRAY_AGG(orders.status), 'open')"))
        assert {r["r"]: (int(r["v0"]), bool(r["v1"])) for r in resp.data} == {"N": (2, True), "S": (1, False)}

    async def test_list_functions_over_a_null_list(self, engine) -> None:
        resp = await run(engine, body("length(ARRAY_AGG(orders.status) FILTER (WHERE orders.amount > 45))"))
        assert {r["r"]: r["v0"] for r in resp.data} == {"N": None, "S": 1}

    async def test_a_later_stage_reads_a_list_column(self, engine) -> None:
        stages: list[Any] = [
            {"name": "s", **body("ARRAY_AGG(orders.status)")},
            {"population": "s", "distinct_dimension_values": False,
             "dimensions": [{"field": "s.r", "alias": "r"}, {"field": "length(s.v0)", "alias": "n"},
                            {"field": "contains(s.v0, 'paid')", "alias": "p"}]},
        ]
        resp = await engine.execute(stages)
        assert {r["r"]: (int(r["n"]), bool(r["p"])) for r in resp.data} == {"N": (2, True), "S": (1, False)}

    async def test_json_result(self, engine) -> None:
        """Spec: JSON result."""
        server = create_mcp_server(storage=engine.storage)
        blocks = text_blocks(await server.call_tool(name="query", arguments={
            "query": body("ARRAY_AGG(DISTINCT orders.status ORDER BY orders.status)", grouped=False, filters=N_ONLY),
            "format": "json"}))
        block = next(iter(blocks))
        assert isinstance(block, TextContent), block
        decoded = json.loads(block.text)
        rows = decoded["data"] if isinstance(decoded, dict) else decoded
        assert [r["v0"] for r in rows] == [["open", "paid", None]]

    async def test_json_null_list(self, engine) -> None:
        server = create_mcp_server(storage=engine.storage)
        blocks = text_blocks(await server.call_tool(name="query", arguments={
            "query": body("ARRAY_AGG(orders.status)", grouped=False, filters=(NO_ROWS,)), "format": "json"}))
        block = next(iter(blocks))
        assert isinstance(block, TextContent), block
        decoded = json.loads(block.text)
        rows = decoded["data"] if isinstance(decoded, dict) else decoded
        assert [r["v0"] for r in rows] == [None]

    async def test_array_agg_of_a_list(self) -> None:
        """Spec: ARRAY_AGG of a list."""
        async with list_engine() as eng:
            q = query(dimensions=["contractors.team"],
                      metrics=[{"metric": "ARRAY_AGG(contractors.skills)", "alias": "c"}])
            with pytest.raises(QueryTypeError, match="skills"):
                await eng.execute(q)

    @pytest.mark.parametrize("text", ["ARRAY_AGG(orders.status) OVER (PARTITION BY orders.region)",
                                      "ARRAY_AGG(DISTINCT orders.status) OVER (PARTITION BY orders.region)",
                                      "ARRAY_AGG(orders.status ORDER BY orders.placed) OVER ()"])
    async def test_array_agg_under_over(self, engine, text: str) -> None:
        """Spec: ARRAY_AGG under OVER."""
        with pytest.raises(WindowFunctionError):
            await run(engine, {"population": "orders", "distinct_dimension_values": False,
                               "dimensions": [{"field": "orders.id", "alias": "id"}, {"field": text, "alias": "w"}]})

    @pytest.mark.parametrize("text", ["ARRAY_AGG(orders.status)", "ARRAY_AGG(DISTINCT orders.status)"])
    async def test_rejected_as_a_dimension(self, engine, text: str) -> None:
        with pytest.raises(QueryTypeError):
            await run(engine, {"population": "orders", "dimensions": [{"field": text, "alias": "d"}]})


# --------------------------------------------------------------------------- #
# ARRAY_AGG runs where the database can hold its value
# --------------------------------------------------------------------------- #
def _refusal_pattern(database: str) -> str:
    return rf"(?is)(?=.*array_agg)(?=.*{re.escape(database)})(?=.*collect\((orders\.)?status\))"


class TestDatabaseSupport:
    @pytest.mark.parametrize("dialect", ["clickhouse", "bigquery"])
    async def test_refused_on_clickhouse_and_bigquery(self, dialect: str) -> None:
        """Spec: Refused on ClickHouse and BigQuery."""
        q = SlayerQuery.model_validate(body("ARRAY_AGG(DISTINCT orders.status)"))
        dataset = orders_dataset()
        with pytest.raises(SlayerError, match=_refusal_pattern(REFUSING_DATABASES[dialect])):
            await _engine_generate(query=q, dataset=dataset, dialect=dialect)

    @pytest.mark.parametrize("dialect", sorted(REFUSING_DATABASES))
    async def test_collect_is_offered_only_where_it_runs(self, dialect: str) -> None:
        q = SlayerQuery.model_validate(body("ARRAY_AGG(orders.status)"))
        dataset = orders_dataset()
        with pytest.raises(SlayerError) as caught:
            await _engine_generate(query=q, dataset=dataset, dialect=dialect)
        offered = "is the list aggregate that runs" in str(caught.value)
        assert offered is (dialect in ("clickhouse", "bigquery")), str(caught.value)

    async def test_refused_without_lists(self) -> None:
        """Spec: Refused without lists."""
        query = SlayerQuery.model_validate(body("ARRAY_AGG(orders.status)"))
        async with orders_engine("sqlite") as eng:
            with pytest.raises(SlayerError, match=_refusal_pattern("SQLite")):
                await eng.execute(query)

    @pytest.mark.parametrize("dialect", sorted(REFUSING_DATABASES))
    @pytest.mark.parametrize("expression", ["ARRAY_AGG(orders.status)", "ARRAY_AGG(DISTINCT orders.status)",
                                            "ARRAY_AGG(orders.status ORDER BY orders.placed)",
                                            "ARRAY_AGG(orders.status) FILTER (WHERE orders.amount > 1)"])
    async def test_every_refusing_database(self, dialect: str, expression: str) -> None:
        q = SlayerQuery.model_validate(body(expression))
        dataset = orders_dataset()
        with pytest.raises(SlayerError, match=_refusal_pattern(REFUSING_DATABASES[dialect])):
            await _engine_generate(query=q, dataset=dataset, dialect=dialect)

    @pytest.mark.parametrize("dialect", ["duckdb", "postgres", "trino", "presto", "snowflake"])
    async def test_supporting_databases_emit(self, dialect: str) -> None:
        q = SlayerQuery.model_validate(body(*(c.expression for c in CASES)))
        sql = await _engine_generate(query=q, dataset=orders_dataset(), dialect=dialect)
        assert "ARRAY_AGG" in sql.upper(), sql

    @pytest.mark.parametrize("dialect", ["duckdb", "postgres", "trino", "presto"])
    async def test_native_filter_on_rows(self, dialect: str) -> None:
        q = SlayerQuery.model_validate(body("ARRAY_AGG(orders.status) FILTER (WHERE orders.amount > 45)"))
        sql = re.sub(r"\s+", " ", await _engine_generate(query=q, dataset=orders_dataset(), dialect=dialect)).upper()
        assert re.search(r"ARRAY_AGG\([^()]*\) FILTER ?\(WHERE", sql), sql
        assert "IS NOT NULL" not in sql, sql

    async def test_snowflake_keeps_null_inputs_as_json_nulls(self) -> None:
        q = SlayerQuery.model_validate(body("ARRAY_AGG(orders.status) FILTER (WHERE orders.amount > 45)"))
        sql = re.sub(r"\s+", " ", await _engine_generate(query=q, dataset=orders_dataset(), dialect="snowflake"))
        upper = sql.upper()
        assert "PARSE_JSON('NULL')" in upper, sql
        assert "COUNT_IF" in upper, sql
        assert " FILTER " not in upper, sql

    @pytest.mark.parametrize(("order", "move"), [
        ("orders.status NULLS FIRST", "ARRAY_PREPEND"), ("orders.status DESC NULLS LAST", "ARRAY_APPEND"),
        ("orders.status", None), ("orders.status DESC", None)])
    async def test_snowflake_distinct_moves_a_json_null_against_its_sort(self, order: str, move: str | None) -> None:
        """A JSON null sorts last ascending, first descending: another placement moves it."""
        q = SlayerQuery.model_validate(body(f"ARRAY_AGG(DISTINCT orders.status ORDER BY {order})"))
        upper = (await _engine_generate(query=q, dataset=orders_dataset(), dialect="snowflake")).upper()
        assert [m for m in ("ARRAY_PREPEND", "ARRAY_APPEND") if m in upper] == ([move] if move else []), upper

    async def test_snowflake_orders_within_group(self) -> None:
        q = SlayerQuery.model_validate(body("ARRAY_AGG(orders.status ORDER BY orders.placed DESC)"))
        sql = re.sub(r"\s+", " ", await _engine_generate(query=q, dataset=orders_dataset(), dialect="snowflake"))
        assert "WITHIN GROUP (ORDER BY" in sql.upper(), sql


# --------------------------------------------------------------------------- #
# A model's own array_agg is its aggregation
# --------------------------------------------------------------------------- #
def _own_array_agg(*, name: str = "orders") -> Any:
    own = Aggregation.model_validate({"name": "array_agg", "expression": "SUM({value})"})
    return orders_dataset(aggregations=[own]).model_copy(update={"name": name})


class TestOwnArrayAgg:
    async def test_custom_array_agg_keeps_answering(self) -> None:
        """Spec: Custom array_agg keeps answering."""
        async with orders_engine("sqlite", datasets=[_own_array_agg()]) as eng:
            resp = await run(eng, body("array_agg(orders.amount)", grouped=False))
            assert int(resp.data[0]["v0"]) == 150

    async def test_distinct_and_order_by_take_the_builtin(self) -> None:
        async with orders_engine(datasets=[_own_array_agg()]) as eng:
            own = await run(eng, body("array_agg(orders.amount)", grouped=False))
            builtin = await run(eng, body("array_agg(DISTINCT orders.amount ORDER BY orders.amount DESC)",
                                          grouped=False))
            assert int(own.data[0]["v0"]) == 150
            assert as_list(builtin.data[0]["v0"]) == [50, 40, 30, 20, 10]

    async def test_another_model_gets_the_builtin(self) -> None:
        other = orders_dataset().model_copy(update={"name": "plain_orders"})
        async with orders_engine(datasets=[_own_array_agg(), other]) as eng:
            resp = await eng.execute(SlayerQuery.model_validate({
                "population": "plain_orders",
                "metrics": [{"metric": "ARRAY_AGG(plain_orders.amount ORDER BY plain_orders.amount)", "alias": "v"},
                            {"metric": "ARRAY_AGG(plain_orders.amount)", "alias": "plain"}]}))
            assert as_list(resp.data[0]["v"]) == [10, 20, 30, 40, 50]
            assert multiset(resp.data[0]["plain"]) == [10, 20, 30, 40, 50]


# --------------------------------------------------------------------------- #
# Functional form: array_agg(distinct x) is not collect(x)
# --------------------------------------------------------------------------- #
class TestFunctionalForm:
    async def test_array_agg_distinct_is_not_collect(self, engine) -> None:
        """Spec: array_agg(distinct) is not collect."""
        resp = await run(engine, body("array_agg(distinct orders.status)", "collect(orders.status)",
                                      grouped=False, filters=N_ONLY))
        row = resp.data[0]
        assert (multiset(row["v0"]), as_list(row["v1"])) == (["open", "paid", None], ["open", "paid"])

    async def test_collect_is_unchanged(self, engine) -> None:
        resp = await run(engine, body("collect(orders.status)", "collect(orders.status) FILTER (WHERE orders.amount > 45)"))
        assert {r["r"]: (as_list(r["v0"]), as_list(r["v1"])) for r in resp.data} == {
            "N": (["open", "paid"], []), "S": (["zzz"], ["zzz"])}

    def test_parse_is_not_collect(self) -> None:
        parsed = parse_expr("array_agg(distinct status)")
        assert isinstance(parsed, AggCall)
        assert parsed.agg == "array_agg"
        assert parsed != parse_expr("collect(status)")
        assert parsed != parse_expr("array_agg(status)")

    @pytest.mark.parametrize("text", [
        "ARRAY_AGG(status)", "ARRAY_AGG(DISTINCT status)", "ARRAY_AGG(status ORDER BY placed DESC)",
        "ARRAY_AGG(DISTINCT status ORDER BY status NULLS FIRST)", "ARRAY_AGG(status ORDER BY region DESC, placed)",
        "ARRAY_AGG(status) FILTER (WHERE amount > 1)", "ARRAY_AGG(status ORDER BY placed) FILTER (WHERE amount > 1)",
    ])
    def test_canonical_text_round_trips(self, text: str) -> None:
        canonical = canonical_metric_text(parse_expr(text))
        assert "array_agg" in canonical.lower()
        assert "collect" not in canonical.lower()
        assert parse_expr(canonical) == parse_expr(text)

    @pytest.mark.parametrize(("left", "right"), [
        ("ARRAY_AGG(status ORDER BY placed)", "ARRAY_AGG(status ORDER BY placed DESC)"),
        ("ARRAY_AGG(status ORDER BY placed)", "ARRAY_AGG(status ORDER BY placed NULLS FIRST)"),
        ("ARRAY_AGG(status ORDER BY placed)", "ARRAY_AGG(status)"),
        ("ARRAY_AGG(status ORDER BY placed, region)", "ARRAY_AGG(status ORDER BY region, placed)"),
    ])
    def test_order_is_part_of_identity(self, left: str, right: str) -> None:
        assert parse_expr(left) != parse_expr(right)

    async def test_distinct_and_plain_have_distinct_result_keys(self, engine) -> None:
        resp = await run(engine, {"population": "orders", "metrics": [
            "ARRAY_AGG(orders.status)", "ARRAY_AGG(DISTINCT orders.status)",
            "ARRAY_AGG(orders.status ORDER BY orders.placed)"]})
        assert len(set(resp.columns)) == 3, resp.columns


# --------------------------------------------------------------------------- #
# Every producer path keeps ORDER BY and the row-excluding FILTER
# --------------------------------------------------------------------------- #
#: ``regions`` → ``orders`` is to-many: N's orders are paid, paid, NULL, open (placed 1–4); W has none.
_ORDERED_BY_PLACED = {"N": ["open", None, "paid", "paid"], "S": ["zzz"], "W": None}


def _array_agg_calls(sql: str | None) -> list[exp.ArrayAgg]:
    assert sql is not None
    return list(sqlglot.parse_one(sql, read="duckdb").find_all(exp.ArrayAgg))


async def test_a_joined_dataset_metric_orders_its_own_rows(tmp_path: Path) -> None:
    text = orders_document({"name": "ordered", "expression": {"sql": "ARRAY_AGG(status ORDER BY placed DESC)"}},
                           with_regions=True)
    async with imported_orders(tmp_path, backend="duckdb", text=text) as (eng, _):
        resp = await eng.execute({"population": "regions", "dimensions": [{"field": "regions.code", "alias": "r"}],
                                  "metrics": [{"metric": "orders.ordered", "alias": "s"}]})
    assert {r["r"]: as_list(r["s"]) for r in resp.data} == _ORDERED_BY_PLACED, resp.sql


@pytest.mark.parametrize(("metric", "expected"), [
    ("ARRAY_AGG(regions.code ORDER BY regions.code)", ["N", "W"]),
    ("ARRAY_AGG(regions.code ORDER BY regions.code DESC)", ["W", "N"]),
    ("ARRAY_AGG(DISTINCT regions.code ORDER BY regions.code DESC)", ["W", "N"]),
    ("ARRAY_AGG(regions.code) FILTER (WHERE regions.code <> 'N')", ["W"]),
])
async def test_an_association_producer_keeps_order_and_filter(tmp_path: Path, metric: str,
                                                             expected: list[Any]) -> None:
    """A to-many dimension repeats a region per order status: each region is read once."""
    async with imported_orders(tmp_path, backend="duckdb", text=orders_document(with_regions=True)) as (eng, _):
        resp = await eng.execute({"population": "regions", "dimensions": [{"field": "orders.status", "alias": "st"}],
                                  "metrics": [{"metric": metric, "alias": "s"}]})
    by_status = {r["st"]: as_list(r["s"]) for r in resp.data}
    assert by_status[None] == expected, resp.sql
    if "ORDER BY" in metric:
        assert all(c.find(exp.Order) for c in _array_agg_calls(resp.sql)), resp.sql
    if "FILTER" in metric:
        assert by_status["open"] is None, resp.sql


_EVENTS = TableSpec(name="ev", columns=[("id", "INT"), ("d", "DATE"), ("status", "TEXT")],
                    rows=[(1, dt.date(2024, 1, 1), "a"), (2, dt.date(2024, 1, 2), None), (3, dt.date(2024, 1, 5), "b")])
_EVENTS_DATASET = SlayerDataset(name="ev", sql_table="ev", data_source="test", fields=[
    DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
    DatasetField(name="d", datatype=DataType.DATE), DatasetField(name="status", datatype=DataType.STRING)])


@pytest.mark.parametrize(("metric", "expected"), [
    ("ARRAY_AGG(ev.status, window='2d')", {"2024-01-01": ["a"], "2024-01-02": ["a", None], "2024-01-05": ["b"]}),
    ("ARRAY_AGG(ev.status, window='2d') FILTER (WHERE ev.id > 1)",
     {"2024-01-01": None, "2024-01-02": [None], "2024-01-05": ["b"]}),
])
async def test_a_trailing_window_reads_only_its_interval_rows(metric: str, expected: dict[str, Any]) -> None:
    """An interval with no passing row is NULL, never a NULL element."""
    async with seeded_exec_engine(dialect="duckdb", seed=lambda p: seed_backend("duckdb", p, [_EVENTS]),
                                  datasets=[_EVENTS_DATASET]) as (eng, _):
        resp = await eng.execute({"population": "ev", "metrics": [{"metric": metric, "alias": "v"}],
                                  "time_dimensions": [{"field": "ev.d", "granularity": "day", "alias": "t"}]})
    assert {str(r["t"])[:10]: as_list(r["v"]) for r in resp.data} == expected, resp.sql
