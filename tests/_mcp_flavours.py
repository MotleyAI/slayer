"""MCP servers per flavour, toolset and storage mode, their listed surface, and tool calls on them."""

from __future__ import annotations

import asyncio
import json
import re
import tempfile
from collections.abc import Iterator
from concurrent.futures import ThreadPoolExecutor
from functools import cache
from itertools import product
from pathlib import Path
from typing import Any

import pytest
from mcp.client import Client
from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import Tool
from pydantic import BaseModel, ConfigDict

from slayer.help import HelpCatalog, builtin_catalog
from slayer.mcp.server import create_mcp_server
from slayer.storage.base import StorageBackend, resolve_storage
from tests._mcp_results import text_blocks
from tests.test_mcp_tool_metadata import TOOLS

FLAVOURS = ("json", "sql")
TOOLSETS = ("all", "query")
QUERY_TOOLSET = frozenset({
    "query", "inspect", "search", "datasets_summary", "recommend_population", "save_memory", "forget_memory",
})
_WRAPPERS = frozenset({"variables", "data_source", "show_sql", "dry_run", "explain", "format"})
#: The ``query`` arguments each flavour lists.
ADVERTISED = {"sql": frozenset({"sql", "data_source", "format"}), "json": _WRAPPERS | {"query", "refine"}}
#: Every argument the SQL flavour's ``query`` takes, listed or not.
SQL_QUERY_ACCEPTED = _WRAPPERS | {"sql", "parameters", "conformance"}
#: The arguments each companion tool of the ``query`` toolset lists on a SQL-flavour server.
SQL_LISTED: dict[str, frozenset[str]] = {
    "inspect": frozenset({"entity_type", "reference", "compact"}),
    "search": frozenset({"question", "entities", "kinds"}),
    "datasets_summary": frozenset({"datasource_name", "compact"}),
    "recommend_population": frozenset({"items"}),
    "save_memory": frozenset({"learning", "linked_entities"}),
    "forget_memory": frozenset({"id"}),
}
SHAPE_TOPIC = {"json": "json_queries", "sql": "sql_queries"}
#: Built-in topics only the JSON set holds; on a SQL catalog each reads as ``sql_queries``.
JSON_ONLY_TOPICS = ("intro", "workflow", "aggregations", "transforms", "time", "relationships", "json_queries")
NINE_TOPICS = ("intro", "datasets", "workflow", "aggregations", "transforms", "time", "relationships",
               "json_queries", "sql_queries")
SQL_TOPICS = ("sql_queries", "datasets")
#: Terms only the query object has; none may reach a SQL-flavour agent.
QUERY_OBJECT_TERMS = ("population", "time_dimensions", "partition_by", "refine", "extensions", "query object")
FLAVOUR_ENV = "SLAYER_MCP_FLAVOR"
TOOLSET_ENV = "SLAYER_MCP_TOOLSET"
#: (flavour, toolset, read-only storage)
COMBOS = list(product(FLAVOURS, TOOLSETS, (False, True)))
COMBO_IDS = [f"{flavour}-{toolset}-{'read_only' if ro else 'writable'}" for flavour, toolset, ro in COMBOS]
HELP_REF = re.compile(r"help:([A-Za-z_]\w*(?:\.\w+)*)")
_INSPECT_CALL = re.compile(r"inspect\((.*?)\)", re.S)
_FENCE = re.compile(r"^```(\w*)[^\n]*\n(.*?)^```[ \t]*$", re.S | re.M)
_QUERY_KEYS = frozenset({"population", "dimensions", "time_dimensions", "metrics", "filters", "order"})


class Surface(BaseModel):
    """What a client sees after ``initialize`` and ``tools/list``."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    instructions: str
    description: str
    tools: dict[str, Tool]

    def texts(self) -> dict[str, str]:
        """Label -> text: the server description, the instructions, each tool description and schema description."""
        out = {"server description": self.description, "instructions": self.instructions}
        for name, tool in self.tools.items():
            out[f"{name} description"] = tool.description or ""
            out.update({f"{name} schema {'/'.join(path)}": text
                        for path, text in schema_descriptions(tool.input_schema)})
        return out


def served_names(*, toolset: str, read_only: bool) -> frozenset[str]:
    names = frozenset(TOOLS) if toolset == "all" else QUERY_TOOLSET
    return frozenset(n for n in names if TOOLS[n][1]) if read_only else names


def flavoured_server(storage: StorageBackend, *, flavor: str = "json", toolset: str = "all",
                     read_only: bool = False, help_catalog: HelpCatalog | None = None,
                     function_names: bool | None = None, capability_list: bool | None = None) -> Any:
    """``function_names`` and ``capability_list``: the ablation switches, unset unless given."""
    return create_mcp_server(storage=storage, flavor=flavor, toolset=toolset, read_only_storage=read_only,
                             help_catalog=help_catalog, function_names=function_names,
                             capability_list=capability_list)


async def _listed(flavor: str, toolset: str, read_only: bool, switches: tuple[tuple[str, bool], ...]) -> Surface:
    with tempfile.TemporaryDirectory() as scratch:
        path = str(Path(scratch) / "store")
        resolve_storage(path)
        given = dict(switches)
        server = flavoured_server(resolve_storage(path, read_only=read_only), flavor=flavor, toolset=toolset,
                                  read_only=read_only, function_names=given.get("function_names"),
                                  capability_list=given.get("capability_list"))
        try:
            async with Client(server, mode="legacy") as client:
                tools = (await client.list_tools()).tools
                info = client.server_info
                return Surface(instructions=client.instructions or "",
                               description=(info.description if info is not None else None) or "",
                               tools={t.name: t for t in tools})
        finally:
            await getattr(server, "_slayer_engine").aclose()


@cache
def surface(flavor: str = "json", toolset: str = "all", read_only: bool = False, **switches: bool) -> Surface:
    """The listed surface of a server over an empty store; from inside a running loop, built on a worker thread."""
    listed = _listed(flavor, toolset, read_only, tuple(sorted(switches.items())))
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return asyncio.run(listed)
    with ThreadPoolExecutor(max_workers=1) as pool:
        return pool.submit(asyncio.run, listed).result()


def schema_descriptions(node: Any, path: tuple[str, ...] = ()) -> Iterator[tuple[tuple[str, ...], str]]:
    """Every string ``description`` in a JSON schema, with its path."""
    if isinstance(node, dict):
        for key, child in node.items():
            if key == "description" and isinstance(child, str):
                yield path, child
            else:
                yield from schema_descriptions(child, (*path, key))
    elif isinstance(node, list):
        for i, child in enumerate(node):
            yield from schema_descriptions(child, (*path, str(i)))


def help_calls(text: str) -> list[list[str]]:
    """The ``help:<topic>`` ids of each ``inspect(..., entity_type='help')`` call in ``text``."""
    return [HELP_REF.findall(call) for call in _INSPECT_CALL.findall(text)
            if re.search(r"""entity_type\s*=\s*['"]help['"]""", call)]


def catalog(flavor: str) -> HelpCatalog:
    return builtin_catalog(flavor=flavor)


def fences(text: str) -> list[tuple[str, str]]:
    """``(language, body)`` of every fenced block of ``text``."""
    return [(m.group(1).lower(), m.group(2)) for m in _FENCE.finditer(text)]


def leaked_terms(text: str) -> list[str]:
    """The query-object terms ``text`` holds, the tool name ``recommend_population`` excepted."""
    scrubbed = text.replace("recommend_population", "")
    return [t for t in QUERY_OBJECT_TERMS if re.search(rf"\b{re.escape(t)}\b", scrubbed, re.I)]


def holds_json_query(text: str) -> bool:
    """Whether ``text`` holds a JSON query example: a query-object fence or an inline query-object key."""
    return bool(query_object_fences(text)) or bool(re.search(
        r"""["'](population|dimensions|time_dimensions|metrics|filters)["']\s*:""", text))


def is_query_object(value: Any) -> bool:
    """Whether a decoded JSON value is a query object or a list of stages."""
    stages = value if isinstance(value, list) else [value]
    return bool(stages) and all(isinstance(s, dict) and bool((_QUERY_KEYS | {"operation"}) & s.keys())
                                for s in stages)


def query_object_fences(text: str) -> list[Any]:
    out = []
    for language, body in fences(text):
        if language != "json":
            continue
        value = json.loads(body)
        if is_query_object(value):
            out.append(value)
    return out


def statement_fences(text: str) -> list[str]:
    return [body.strip() for language, body in fences(text) if language == "sql"]


async def call(server: Any, tool: str, **arguments: Any) -> str:
    """The text reply of one tool call."""
    return text_blocks(await server.call_tool(name=tool, arguments=arguments))[0].text


async def refusal(server: Any, tool: str, **arguments: Any) -> str:
    """The text of a refused tool call, whether raised or returned."""
    try:
        text = await call(server, tool, **arguments)
    except ToolError as exc:
        return str(exc)
    assert text.startswith("Error"), text
    return text


async def rows(server: Any, **arguments: Any) -> list[dict[str, Any]]:
    """The rows of a ``query`` call."""
    payload = json.loads(await call(server, "query", format="json", **arguments))
    return payload if isinstance(payload, list) else payload.get("data", [])


def clean_switch_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in (FLAVOUR_ENV, TOOLSET_ENV, "SLAYER_READ_ONLY_STORAGE", "SLAYER_MCP_ALWAYS_LOAD_QUERY",
                 "SLAYER_INGEST_ON_STARTUP", "SLAYER_STORAGE"):
        monkeypatch.delenv(name, raising=False)
