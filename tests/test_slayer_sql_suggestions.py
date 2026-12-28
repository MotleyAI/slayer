"""Spec: lang/relations › A name that names nothing suggests the closest visible name; lang/statements › A keyword where
a relation name stands suggests the fix; An unknown function is refused at its call."""

from __future__ import annotations

import contextlib
import re
from collections.abc import AsyncGenerator
from pathlib import Path
from typing import Any

import pytest
import pytest_asyncio
import yaml

from slayer.core.errors import SlayerSqlSyntaxError, UnknownFunctionError
from slayer.core.syntax import parse_statement
from slayer.engine.query_engine import SlayerQueryEngine
from tests._ossie_gate import IN_PROCESS
from tests._ossie_gate_fixtures import QUERY_DS
from tests._slayer_sql_fixtures import (
    COLUMN_ERROR, MODULE_LOOP, RELATION_ERROR, SYNTAX_ERROR, Backend, assert_rows, refused, run, seal_database,
)
from tests._slayer_sql_suggestion_fixtures import MANY, OTHER_DS, Shop, caller, shop_engine
from tests._slayer_sql_surfaces import store_dir

SCOTT = {"emp", "dept", "salgrade", "pet", "bonus"}


def suggestion(error: Any) -> Any:
    return getattr(error, "suggestion")


def guessed(error: Any, name: str) -> None:
    """``error`` suggests ``name``, on its attribute and in its message."""
    assert suggestion(error) == f"Did you mean '{name}'?", str(error)
    assert f"Did you mean '{name}'?" in str(error)


def unguessed(error: Any) -> None:
    assert suggestion(error) is None, str(error)
    assert "Did you mean" not in str(error)


def last_segments(error: Any) -> set[str]:
    return {c.rsplit(".", 1)[-1] for c in error.candidates}


def listed_text(error: Any) -> str:
    """The error's message without its guess."""
    return re.sub(r"Did you mean '[^']*'\?", "", str(error))


@pytest.fixture(scope="module", params=IN_PROCESS, name="backend")
def backend_fixture(request: pytest.FixtureRequest) -> str:
    return request.param


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def shop(backend: Backend, tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[SlayerQueryEngine]:
    async with shop_engine(backend, tmp_path_factory.mktemp(f"suggest_{backend}")) as engine:
        yield engine


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def variant(tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[Any]:
    """``variant(shop)``: a DuckDB engine over that variant, one per variant for the module."""
    engines: dict[str, SlayerQueryEngine] = {}
    async with contextlib.AsyncExitStack() as stack:

        async def make(shop: Shop) -> SlayerQueryEngine:
            key = shop.model_dump_json()
            if key not in engines:
                engines[key] = await stack.enter_async_context(
                    shop_engine("duckdb", tmp_path_factory.mktemp("suggest_variant"), shop))
            return engines[key]

        yield make


async def refused_function(engine: SlayerQueryEngine, text: str) -> UnknownFunctionError:
    with pytest.MonkeyPatch.context() as patch:
        seal_database(patch)
        with pytest.raises(UnknownFunctionError) as raised:
            await run(engine, text)
    return raised.value


# --------------------------------------------------------------------------- #
# An unknown relation
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_a_misspelled_bare_relation(shop: SlayerQueryEngine) -> None:
    error = await refused(shop, "SELECT SUM(order_total) FROM ordrs", RELATION_ERROR)
    assert error.name == "ordrs"
    guessed(error, "orders")
    assert {"orders", "customers"} | SCOTT <= last_segments(error)


@MODULE_LOOP
async def test_a_misspelled_model(shop: SlayerQueryEngine) -> None:
    error = await refused(shop, "SELECT AGG(emp_count) AS n FROM scott_modl.emp", RELATION_ERROR)
    assert error.name == "scott_modl.emp"
    guessed(error, "scott_model.emp")


@MODULE_LOOP
async def test_an_unknown_dataset_of_a_model_lists_that_models_datasets(shop: SlayerQueryEngine) -> None:
    error = await refused(shop, "SELECT 1 AS x FROM scott_model.emq", RELATION_ERROR)
    guessed(error, "scott_model.emp")
    assert last_segments(error) == SCOTT


@MODULE_LOOP
@pytest.mark.parametrize("text", ["SELECT 1 AS x FROM zzzz", "SELECT qqqq FROM orders"], ids=["relation", "column"])
async def test_no_close_match_no_guess(shop: SlayerQueryEngine, text: str) -> None:
    error = await refused(shop, text, RELATION_ERROR if "zzzz" in text else COLUMN_ERROR)
    unguessed(error)


@MODULE_LOOP
async def test_a_quoted_name_of_another_case(shop: SlayerQueryEngine) -> None:
    error = await refused(shop, 'SELECT COUNT(*) AS n FROM "ORDERS"', RELATION_ERROR)
    guessed(error, "orders")


@MODULE_LOOP
@pytest.mark.parametrize(("text", "name"), [
    ("WITH totals AS (SELECT 1 AS x) SELECT x FROM totls", "totals"),
    ("SELECT timestamp FROM time_spin", "time_spine"),
], ids=["cte", "time spine"])
async def test_a_cte_and_the_time_spine_are_guessed(shop: SlayerQueryEngine, text: str, name: str) -> None:
    guessed(await refused(shop, text, RELATION_ERROR), name)


@MODULE_LOOP
async def test_a_name_not_regular_is_guessed_double_quoted(variant: Any) -> None:
    engine = await variant(Shop(spaced=True))
    error = await refused(engine, 'SELECT 1 AS x FROM "order line"', RELATION_ERROR)
    guessed(error, '"order lines"')


@MODULE_LOOP
@pytest.mark.parametrize(("text", "name"), [
    ("SELECT COUNT(*) AS n FROM ordr", '"order"'),
    ("SELECT COUNT(*) AS n FROM query.ordr", 'query."order"'),
], ids=["bare", "qualified"])
async def test_a_keyword_relation_is_guessed_double_quoted(variant: Any, text: str, name: str) -> None:
    guessed(await refused(await variant(Shop(order_dataset=True)), text, RELATION_ERROR), name)


@MODULE_LOOP
async def test_a_keyword_column_is_guessed_double_quoted(variant: Any) -> None:
    error = await refused(await variant(Shop(keyword_field=True)), "SELECT limt FROM orders", COLUMN_ERROR)
    guessed(error, '"limit"')


# --------------------------------------------------------------------------- #
# An unknown column
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_a_misspelled_column(shop: SlayerQueryEngine) -> None:
    error = await refused(shop, "SELECT SUM(order_totl) FROM orders", COLUMN_ERROR)
    assert error.name == "order_totl"
    guessed(error, "order_total")
    assert {"order_total", "ordered_at", "price", "cost", "revenue"} <= set(error.candidates)


@MODULE_LOOP
@pytest.mark.parametrize(("text", "name"), [
    ("SELECT o.order_totl FROM orders o", "order_total"),
    ("SELECT dnam FROM scott_model.emp e JOIN scott_model.dept d USING (deptno)", "dname"),
], ids=["qualified", "joined"])
async def test_a_qualified_and_a_joined_column_miss(shop: SlayerQueryEngine, text: str, name: str) -> None:
    guessed(await refused(shop, text, COLUMN_ERROR), name)


@MODULE_LOOP
async def test_a_select_alias_is_guessed_where_the_clause_reads_aliases(shop: SlayerQueryEngine) -> None:
    error = await refused(shop, "SELECT deptno, AGG(emp_count) AS headcount FROM scott_model.emp GROUP BY deptno "
                                "ORDER BY headcont", COLUMN_ERROR)
    guessed(error, "headcount")


# --------------------------------------------------------------------------- #
# What may be guessed and listed
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(("text", "kind", "name"), [
    ("SELECT 1 AS x FROM ordrs", RELATION_ERROR, "orders"),
    (f"SELECT 1 AS x FROM {QUERY_DS}.ordrs", RELATION_ERROR, f"{QUERY_DS}.orders"),
    ("SELECT SUM(cots) FROM orders", COLUMN_ERROR, "cost"),
    ("SELECT AGG(internal_margn) FROM orders", COLUMN_ERROR, "internal_margin"),
], ids=["dataset", "model dataset", "field", "measure"])
@MODULE_LOOP
async def test_a_hidden_name_is_guessed_never_listed(variant: Any, text: str, kind: str, name: str) -> None:
    error = await refused(await variant(Shop(hidden=True)), text, kind)
    guessed(error, name)
    for hidden in ("orders", "cost", "internal_margin"):
        assert hidden not in last_segments(error), error.candidates
        assert re.search(rf"\b{hidden}\b", listed_text(error)) is None, str(error)


async def test_a_name_the_caller_cannot_see_is_never_suggested(tmp_path: Path) -> None:
    text = "SELECT 1 AS x FROM hrr"
    async with shop_engine("duckdb", tmp_path / "with_hr") as everything:
        guessed(await refused(everything, text, RELATION_ERROR), "hr")
    async with shop_engine("duckdb", tmp_path / "without_hr", Shop(hr=False)) as without:
        expected = await refused(without, text, RELATION_ERROR)
    with caller(tmp_path / "with_hr", tags={"fin"}) as fin:
        error = await refused(fin, text, RELATION_ERROR)
    unguessed(error)
    assert "hr" not in last_segments(error)
    assert (str(error), error.candidates) == (str(expected), expected.candidates)


@MODULE_LOOP
async def test_a_dataset_of_another_datasource_is_never_suggested(variant: Any) -> None:
    engine = await variant(Shop(data_source=OTHER_DS))
    error = await refused(engine, "SELECT 1 AS x FROM ordrs", RELATION_ERROR, data_source=QUERY_DS)
    unguessed(error)
    assert "orders" not in last_segments(error)
    assert re.search(r"\borders\b", listed_text(error)) is None, str(error)
    assert SCOTT <= last_segments(error)


@MODULE_LOOP
async def test_a_join_miss_is_guessed_in_the_statements_datasource(variant: Any) -> None:
    engine = await variant(Shop(data_source=OTHER_DS))
    error = await refused(engine, "SELECT 1 AS x FROM scott_model.emp JOIN ordrs ON TRUE", RELATION_ERROR)
    unguessed(error)
    assert "orders" not in last_segments(error)
    assert SCOTT <= last_segments(error)


async def test_a_dataset_that_does_not_load_is_never_listed(tmp_path: Path) -> None:
    async with shop_engine("duckdb", tmp_path) as engine:
        broken = store_dir(tmp_path) / "models" / QUERY_DS / "broken.yaml"
        broken.parent.mkdir(parents=True, exist_ok=True)
        broken.write_text(yaml.safe_dump({"version": 14, "name": "broken", "data_source": QUERY_DS,
                                          "columns": [{"name": "id"}]}), encoding="utf-8")  # no source: never loads
        error = await refused(engine, "SELECT 1 AS x FROM ordrs", RELATION_ERROR)
    guessed(error, "orders")
    assert "broken" not in last_segments(error)
    assert {"orders", "customers"} <= last_segments(error)


@MODULE_LOOP
async def test_many_datasets_are_not_listed(variant: Any) -> None:
    error = await refused(await variant(Shop(fillers=MANY)), "SELECT 1 AS x FROM ordrs", RELATION_ERROR)
    guessed(error, "orders")
    assert error.candidates == []


# --------------------------------------------------------------------------- #
# A keyword where a relation name stands
# --------------------------------------------------------------------------- #
@MODULE_LOOP
@pytest.mark.parametrize("text", ["SELECT SUM(order_total) FROM order",
                                  "SELECT 1 AS x FROM customers JOIN order ON TRUE", "DESCRIBE order"],
                         ids=["from", "join", "describe"])
async def test_a_keyword_near_a_dataset_name(shop: SlayerQueryEngine, text: str) -> None:
    error = await refused(shop, text, SYNTAX_ERROR)
    assert error.position == text.index(" order") + 1
    assert getattr(error, "relation_word") == "order"
    guessed(error, "orders")


@MODULE_LOOP
async def test_a_keyword_that_names_a_dataset(variant: Any) -> None:
    text = "SELECT COUNT(*) AS n FROM order"
    error = await refused(await variant(Shop(order_dataset=True)), text, SYNTAX_ERROR)
    assert error.position == text.index(" order") + 1
    assert '"order"' in suggestion(error), str(error)
    assert "Did you mean" not in str(error)


@MODULE_LOOP
async def test_a_keyword_hint_quotes_the_declared_spelling(variant: Any) -> None:
    error = await refused(await variant(Shop(order_dataset=True)), "SELECT COUNT(*) AS n FROM ORDER", SYNTAX_ERROR)
    assert suggestion(error) == 'Write "order" in double quotes: ORDER is a keyword.'


@MODULE_LOOP
async def test_a_keyword_with_no_close_dataset_has_no_suggestion(shop: SlayerQueryEngine) -> None:
    error = await refused(shop, "SELECT 1 AS x FROM limit", SYNTAX_ERROR)
    assert getattr(error, "relation_word") == "limit"
    unguessed(error)


@pytest.mark.parametrize("text", ["SELECT 1 AS x FROM order", "SELECT 1 AS x FROM customers JOIN order ON TRUE",
                                  "DESCRIBE order"], ids=["from", "join", "describe"])
def test_a_parse_names_the_refused_relation_word(text: str) -> None:
    with pytest.raises(SlayerSqlSyntaxError) as raised:
        parse_statement(text)
    assert getattr(raised.value, "relation_word") == "order"


def test_a_syntax_error_away_from_a_relation_has_no_relation_word() -> None:
    with pytest.raises(SlayerSqlSyntaxError) as raised:
        parse_statement("SELECT FROM WHERE")
    assert getattr(raised.value, "relation_word") is None


# --------------------------------------------------------------------------- #
# An unknown function
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_an_unknown_function_under_a_group_by_ordinal(shop: SlayerQueryEngine) -> None:
    error = await refused_function(shop, "SELECT DATEPART('month', ordered_at), COUNT(*) FROM orders GROUP BY 1")
    assert error.name == "DATEPART"
    assert error.location == "SELECT"
    assert "Did you mean 'date_part'?" in str(error)


@MODULE_LOOP
@pytest.mark.parametrize(("text", "clause"), [
    ("SELECT COUNT(*) AS n FROM orders WHERE DATEPART('month', ordered_at) = 1", "WHERE"),
    ("SELECT COUNT(*) AS n FROM orders HAVING DATEPART('month', ordered_at) = 1", "HAVING"),
    ("SELECT COUNT(*) AS n FROM orders ORDER BY DATEPART('month', ordered_at)", "ORDER BY"),
    ("SELECT COUNT(*) AS n FROM orders GROUP BY DATEPART('month', ordered_at)", "GROUP BY"),
], ids=["where", "having", "order by", "group by"])
async def test_an_unknown_function_in_every_clause(shop: SlayerQueryEngine, text: str, clause: str) -> None:
    error = await refused_function(shop, text)
    assert error.name == "DATEPART"
    assert error.location == clause


@MODULE_LOOP
async def test_no_close_function_no_guess(shop: SlayerQueryEngine) -> None:
    error = await refused_function(shop, "SELECT XYZZY(order_total) AS x FROM orders")
    assert error.name == "XYZZY"
    assert error.location == "SELECT"
    assert "Did you mean" not in str(error)


@MODULE_LOOP
@pytest.mark.parametrize("text", [
    "SELECT my_agg(price) AS t FROM orders",
    "WITH EXTEND orders (METRIC my_top AS my_agg(price)) SELECT AGG(orders.my_top) AS t FROM orders",
], ids=["direct", "extension metric"])
async def test_custom_aggregations_still_run(shop: SlayerQueryEngine, backend: str, text: str) -> None:
    assert_rows(await run(shop, text), [(57.0,)], backend=backend)
