"""The SQL flavour lists fewer arguments on the six companion tools of the ``query`` toolset and accepts every one.

Spec: mcp/flavours › The SQL flavour lists a reduced set of arguments.
"""

from __future__ import annotations

import json
import tempfile
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import pytest
from mcp.server.mcpserver.exceptions import ToolError

from slayer.engine.query_engine import SlayerQueryEngine
from slayer.storage.base import resolve_storage
from tests._mcp_flavours import QUERY_TOOLSET, SQL_LISTED, call, flavoured_server, surface
from tests._sql_reference_fixtures import make_reference_engine

#: Tool -> its argument whose description names the flavour's query language.
_QUERY_ARGUMENT = {"create_dataset": "query", "edit_dataset": "source_queries"}


@pytest.fixture
async def engine() -> AsyncIterator[SlayerQueryEngine]:
    async for e in make_reference_engine():
        yield e


def _accepted(flavour: str) -> dict[str, frozenset[str]]:
    with tempfile.TemporaryDirectory() as scratch:
        server = flavoured_server(resolve_storage(str(Path(scratch) / "store")), flavor=flavour, toolset="query")
        return dict(getattr(server, "accepted_arguments"))


# --------------------------------------------------------------------------- #
# The listed arguments
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("toolset", ["all", "query"])
@pytest.mark.parametrize("tool", sorted(SQL_LISTED))
def test_the_listed_arguments(toolset: str, tool: str) -> None:
    assert set(surface("sql", toolset).tools[tool].input_schema["properties"]) == SQL_LISTED[tool]


@pytest.mark.parametrize("tool", sorted(SQL_LISTED))
def test_the_json_flavour_lists_every_argument(tool: str) -> None:
    listed = set(surface("json", "query").tools[tool].input_schema["properties"])
    assert listed == set(_accepted("json")[tool])


@pytest.mark.parametrize("tool", sorted(SQL_LISTED))
def test_the_sql_flavour_accepts_what_the_json_one_does(tool: str) -> None:
    assert _accepted("sql")[tool] == _accepted("json")[tool]
    assert SQL_LISTED[tool] <= _accepted("sql")[tool]


def _without_query_descriptions(name: str, schema: dict[str, Any]) -> dict[str, Any]:
    copied = json.loads(json.dumps(schema))
    argument = _QUERY_ARGUMENT.get(name)
    if argument is not None:
        copied["properties"][argument].pop("description", None)
    return copied


def test_the_other_tools_list_the_same_schema_in_both_flavours() -> None:
    json_tools, sql_tools = surface("json").tools, surface("sql").tools
    others = sorted(set(json_tools) - QUERY_TOOLSET)
    assert len(others) == 21
    assert {n: _without_query_descriptions(n, sql_tools[n].input_schema) for n in others} == {
        n: _without_query_descriptions(n, json_tools[n].input_schema) for n in others}


# --------------------------------------------------------------------------- #
# Every unlisted argument still answers
# --------------------------------------------------------------------------- #
async def _reply(server: Any, tool: str, **arguments: Any) -> str:
    try:
        return await call(server, tool, **arguments)
    except ToolError as exc:
        return f"refused: {exc}"


_UNLISTED: list[Any] = [
    pytest.param("inspect", {"reference": "orders", "entity_type": "dataset", "num_rows": 2,
                             "sections": ["fields", "samples"], "show_sql": True, "descriptions_max_chars": 40},
                 id="inspect"),
    pytest.param("inspect", {"reference": "orders", "entity_type": "dataset", "format": "json"}, id="inspect-json"),
    pytest.param("search", {"question": "order amounts", "max_results": 50, "datasource": "test", "compact": False},
                 id="search"),
    pytest.param("search", {"query": "SELECT orders.status, SUM(orders.amount) AS s FROM orders GROUP BY 1"},
                 id="search-statement"),
    pytest.param("datasets_summary", {"datasource_name": "test", "format": "json", "descriptions_max_chars": 20},
                 id="datasets_summary"),
    pytest.param("recommend_population", {"items": ["orders.amount", "customers.name"], "root_hint": "orders",
                                          "data_source": "test", "format": "json"}, id="recommend_population"),
]


@pytest.mark.parametrize(("tool", "arguments"), _UNLISTED)
async def test_an_unlisted_argument_answers_as_on_a_json_server(engine: SlayerQueryEngine, tool: str,
                                                                arguments: dict[str, Any]) -> None:
    await _reply(flavoured_server(engine.storage, flavor="json"), tool, **arguments)  # a first search ranks cold
    on_sql = await _reply(flavoured_server(engine.storage, flavor="sql"), tool, **arguments)
    on_json = await _reply(flavoured_server(engine.storage, flavor="json"), tool, **arguments)
    assert not on_sql.startswith("refused"), on_sql
    assert _comparable(on_sql) == _comparable(on_json)


def _comparable(text: str) -> Any:
    """A reply, a search's tied hits in a fixed order."""
    try:
        payload = json.loads(text)
    except ValueError:
        return text
    if isinstance(payload, dict) and isinstance(payload.get("results"), list):
        payload["results"] = sorted(payload["results"], key=lambda h: (h.get("kind", ""), h.get("id", "")))
    return payload


async def test_save_memory_takes_id_and_description(engine: SlayerQueryEngine) -> None:
    arguments = {"learning": "orders.status is 'paid' or 'open'", "linked_entities": ["orders.status"],
                 "id": "kb.status", "description": "Order statuses"}
    replies = []
    for flavour in ("json", "sql"):
        server = flavoured_server(engine.storage, flavor=flavour)
        replies.append(await _reply(server, "save_memory", **arguments))
        stored = await engine.storage.get_memory("kb.status")
        assert stored is not None, flavour
        assert stored.description == "Order statuses"
        assert not (await _reply(server, "forget_memory", id="kb.status")).startswith("refused")
    assert not replies[0].startswith("refused"), replies[0]
    assert replies[0] == replies[1]
