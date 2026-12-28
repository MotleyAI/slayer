"""The SQL flavour's ``query``-toolset texts: no query-object term, refusals in the statement's language, a
recommendation that names ``FROM``, and the three rules of the ``query`` description holding.

Spec: mcp/flavours › The SQL flavour's query-toolset texts name no query-object construct; › Function names are
documented where the flavour's agent reads them (An unknown function lists the known ones). mcp/tool-surface ›
Server instructions hold the workflow and the one-query rule; › The query tool description fits its flavour; ›
Every tool parameter is described in the input schema; › The search tool describes kinds and help.
"""

from __future__ import annotations

import json
import re
from collections.abc import AsyncIterator
from typing import Any

import pytest
from mcp.server.mcpserver.exceptions import ToolError

from slayer.core.enums import ALL_TRANSFORMS, BUILTIN_AGGREGATIONS
from slayer.core.keys import SCALAR_SPECS
from slayer.engine.query_engine import SlayerQueryEngine
from tests._help_fixtures import KINDS, topic
from tests._mcp_flavours import (
    QUERY_TOOLSET, call, catalog, flavoured_server, holds_json_query, leaked_terms, surface,
)
from tests._repeated_rows import assert_none, assert_one
from tests._sql_reference_fixtures import ORDERS_TOTAL, ORDERS_TOTAL_PER_ITEM, make_reference_engine

PREFIX = "Error executing tool query: "
#: A statement refused for each reason, over the reference datasets.
REFUSED = {
    "missing time axis": "SELECT change(SUM(orders.amount)) AS c FROM orders",
    "ungrouped field": "SELECT orders.status, SUM(orders.amount) + orders.amount AS x FROM orders GROUP BY 1",
    "unknown field": "SELECT SUM(orders.nope) AS s FROM orders",
    "unknown function": "SELECT no_such_function(orders.amount) AS s FROM orders",
    "rank without a direction": "SELECT orders.status, rank(SUM(orders.amount)) AS r FROM orders GROUP BY 1",
    "aggregate over a list": "SELECT SUM(order_items.tags) AS s FROM order_items",
}
ITEMS = ["orders.amount", "customers.name"]
ENGINE_FUNCTIONS = frozenset(BUILTIN_AGGREGATIONS) | frozenset(ALL_TRANSFORMS) | frozenset(SCALAR_SPECS)


def _sql_texts(toolset: str = "query", read_only: bool = False) -> dict[str, str]:
    """The instructions and every description of the ``query``-toolset tools of a SQL-flavour server."""
    texts = surface("sql", toolset, read_only).texts()
    return {where: text for where, text in texts.items()
            if where == "instructions" or where.split(" ", 1)[0] in QUERY_TOOLSET}


@pytest.fixture
async def engine() -> AsyncIterator[SlayerQueryEngine]:
    async for e in make_reference_engine():
        yield e


async def _refusal(server: Any, **arguments: Any) -> str:
    with pytest.raises(ToolError) as raised:
        await call(server, "query", **arguments)
    return str(raised.value).removeprefix(PREFIX)


async def _json(server: Any, sql: str) -> tuple[list[dict[str, Any]], list[Any]]:
    payload = json.loads(await call(server, "query", sql=sql, format="json"))
    return (payload, []) if isinstance(payload, list) else (payload.get("data", []), payload.get("warnings", []))


# --------------------------------------------------------------------------- #
# Descriptions
# --------------------------------------------------------------------------- #
def test_the_sql_argument_carries_no_description() -> None:
    assert not (surface("sql", "query").tools["query"].input_schema["properties"]["sql"].get("description") or "")


@pytest.mark.parametrize(("tool", "argument"), [
    ("inspect", "entity_type"), ("inspect", "reference"), ("search", "entities"), ("search", "kinds"),
    ("save_memory", "linked_entities"),
])
def test_what_a_name_does_not_say_is_described(tool: str, argument: str) -> None:
    prop = surface("sql", "query").tools[tool].input_schema["properties"][argument]
    assert (prop.get("description") or "").strip()


@pytest.mark.parametrize("flavour", ["json", "sql"])
def test_the_kinds_description_lists_the_eight_kinds(flavour: str) -> None:
    text = surface(flavour, "query").tools["search"].input_schema["properties"]["kinds"].get("description") or ""
    assert [k for k in KINDS if not re.search(rf"\b{k}\b", text)] == []


def test_the_json_search_description_points_at_help() -> None:
    text = surface("json").tools["search"].description or ""
    assert len(text) <= 2048
    for word in ("kinds", "help", "entity_type='help'"):
        assert word in text.replace('"', "'"), word


# --------------------------------------------------------------------------- #
# No query-object term
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("toolset", ["all", "query"])
def test_no_text_names_a_query_object_term(toolset: str) -> None:
    texts = {**_sql_texts(toolset), "help:sql_queries": topic(catalog("sql"), "sql_queries").body}
    assert {where: leaked_terms(text) for where, text in texts.items() if leaked_terms(text)} == {}


def test_no_text_holds_a_json_query() -> None:
    texts = {**_sql_texts(), "help:sql_queries": topic(catalog("sql"), "sql_queries").body}
    assert [where for where, text in texts.items() if holds_json_query(text)] == []


def test_the_sql_datasets_topic_names_no_query_object() -> None:
    body = topic(catalog("sql"), "datasets").body
    assert "query object" not in body.lower()
    assert not holds_json_query(body)


@pytest.mark.parametrize("reason", sorted(REFUSED))
async def test_a_refusal_stays_in_the_statements_language(engine: SlayerQueryEngine, reason: str) -> None:
    text = await _refusal(flavoured_server(engine.storage, flavor="sql"), sql=REFUSED[reason])
    assert leaked_terms(text) == [], text


async def test_an_unknown_function_lists_the_known_ones(engine: SlayerQueryEngine) -> None:
    text = await _refusal(flavoured_server(engine.storage, flavor="sql"), sql=REFUSED["unknown function"])
    assert "no_such_function" in text
    for listed in ("aggregations", "scalar functions", "transforms"):
        assert listed in text, listed
    named = set(re.findall(r"'([a-z_][a-z0-9_]*)'", text))
    assert sorted(ENGINE_FUNCTIONS - named) == []


# --------------------------------------------------------------------------- #
# recommend_population speaks of FROM
# --------------------------------------------------------------------------- #
def test_the_recommendation_description_names_from() -> None:
    text = surface("sql", "query").tools["recommend_population"].description or ""
    assert "FROM" in text
    assert leaked_terms(text) == []


async def test_the_recommendation_names_the_from_dataset(engine: SlayerQueryEngine) -> None:
    markdown = await call(flavoured_server(engine.storage, flavor="sql"), "recommend_population", items=ITEMS)
    assert re.search(r"FROM\b[^\n]*`?orders`?", markdown), markdown
    assert "population" not in markdown.replace("recommend_population", "").lower(), markdown
    on_sql = json.loads(await call(flavoured_server(engine.storage, flavor="sql"), "recommend_population",
                                   items=ITEMS, format="json"))
    on_json = json.loads(await call(flavoured_server(engine.storage, flavor="json"), "recommend_population",
                                    items=ITEMS, format="json"))
    assert on_sql == on_json
    assert on_sql["population"] == "orders"


# --------------------------------------------------------------------------- #
# The description's rules hold
# --------------------------------------------------------------------------- #
async def test_a_bare_aggregate_through_a_written_join(engine: SlayerQueryEngine) -> None:
    found, warnings = await _json(flavoured_server(engine.storage, flavor="sql"),
                                  "SELECT SUM(o.amount) AS s FROM orders o JOIN order_items i ON i.order_id = o.id")
    assert [r["s"] for r in found] == [ORDERS_TOTAL_PER_ITEM]
    assert_one(warnings, texts=("AGG",))


async def test_agg_through_a_written_join(engine: SlayerQueryEngine) -> None:
    found, warnings = await _json(
        flavoured_server(engine.storage, flavor="sql"),
        "SELECT AGG(SUM(o.amount)) AS s FROM orders o JOIN order_items i ON i.order_id = o.id")
    assert [r["s"] for r in found] == [ORDERS_TOTAL]
    assert_none(warnings)
    assert warnings == []


async def test_a_path_reads_the_related_field(engine: SlayerQueryEngine) -> None:
    found, warnings = await _json(flavoured_server(engine.storage, flavor="sql"),
                                  "SELECT orders.id, customers.regions.name AS region FROM orders ORDER BY 1")
    assert {r["id"]: r["region"] for r in found} == {
        1: "North", 2: "North", 3: "South", 4: "North", 5: "North", 6: "South", 7: "North", 8: "North",
        9: "North", 10: "South", 11: "North"}
    assert warnings == []
