"""A read-only MCP server lists only the read-only tools, names no other tool in what it tells agents, and serves the
help topics from its catalog, ignoring stored help rows."""

from __future__ import annotations

import contextlib
import re
from collections.abc import AsyncGenerator
from pathlib import Path
from typing import Any

import pytest
from mcp.client import Client
from mcp.types import CallToolResult, TextContent, Tool

import slayer.api.server as api_server
from slayer.api.server import create_app
from slayer.core.errors import ReadOnlyStorageError
from slayer.core.models import DatasetField, DatasourceConfig, SlayerDataset
from slayer.core.enums import DataType
from slayer.help import builtin_catalog
from slayer.mcp.server import MAX_TOOL_DESCRIPTION_CHARS, create_mcp_server
from slayer.storage.base import StorageBackend
from tests._read_only_storage_fixtures import (
    DS,
    READ_ONLY_TOOLS,
    changed,
    read_only,
    seed_store,
    snapshot,
    store_root,
    writable,
)
from tests.test_mcp_tool_metadata import TOOLS

HIDDEN_TOOLS = set(TOOLS) - READ_ONLY_TOOLS
_HIDDEN = re.compile(r"\b(" + "|".join(sorted(HIDDEN_TOOLS)) + r")\b")
_HELP = {topic.id: topic for topic in builtin_catalog().topics}
#: Retired built-in topics an earlier version seeded.
_RETIRED = "help.filters"


@contextlib.asynccontextmanager
async def _client(storage: StorageBackend) -> AsyncGenerator[Client, None]:
    server = create_mcp_server(storage=storage, read_only_storage=True)
    try:
        async with Client(server, mode="legacy") as connected:
            yield connected
    finally:
        await getattr(server, "_slayer_engine").aclose()


def _text(result: CallToolResult) -> str:
    (block,) = result.content
    assert isinstance(block, TextContent)
    return block.text


def _tail(topic_id: str) -> str:
    return _HELP[topic_id].body.strip()[-60:]


def _hidden_named(text: str) -> list[str]:
    return sorted(set(_HIDDEN.findall(text)))


def _schema_descriptions(node: Any) -> list[str]:
    if isinstance(node, dict):
        return [v for k, v in node.items() if k == "description" and isinstance(v, str)] + [
            d for k, v in node.items() if k != "description" for d in _schema_descriptions(v)]
    if isinstance(node, list):
        return [d for v in node for d in _schema_descriptions(v)]
    return []


@pytest.fixture
async def seeded(tmp_path: Path) -> Path:
    return await seed_store("yaml", tmp_path)


# --------------------------------------------------------------------------- #
# The tool set
# --------------------------------------------------------------------------- #
class TestToolSet:
    async def test_lists_exactly_the_read_only_rows(self, seeded: Path) -> None:
        async with _client(read_only("yaml", seeded)) as client:
            tools = {t.name: t for t in (await client.list_tools()).tools}
        assert set(tools) == READ_ONLY_TOOLS
        for name, tool in tools.items():
            title, *hints = TOOLS[name]
            assert tool.title == title, name
            assert tool.annotations is not None, name
            served = [tool.annotations.read_only_hint, tool.annotations.destructive_hint,
                      tool.annotations.idempotent_hint, tool.annotations.open_world_hint]
            assert served == hints, name

    async def test_mounted_server_lists_exactly_the_read_only_rows(self, seeded: Path,
                                                                   monkeypatch: pytest.MonkeyPatch) -> None:
        built: list[Any] = []

        def spy(**kwargs: Any) -> Any:
            server = create_mcp_server(**kwargs)
            built.append(server)
            return server

        monkeypatch.setattr(api_server, "create_mcp_server", spy)
        create_app(storage=read_only("yaml", seeded), read_only_storage=True)
        (server,) = built
        tools: list[Tool] = await server.list_tools()
        assert {t.name for t in tools} == READ_ONLY_TOOLS

    async def test_a_hidden_tool_is_unknown(self, tmp_path: Path, seeded: Path) -> None:
        before = snapshot(store_root("yaml", tmp_path))
        async with _client(read_only("yaml", seeded)) as client:
            result = await client.call_tool("save_memory", {"learning": "x", "linked_entities": [], "id": "kb.x"})
        assert result.is_error
        assert "unknown tool" in _text(result).lower()
        assert changed(before, snapshot(store_root("yaml", tmp_path))) == []

    async def test_a_refused_write_is_a_tool_error(self, seeded: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        storage = read_only("yaml", seeded)

        async def refusing() -> list[str]:
            raise ReadOnlyStorageError(str(seeded))

        monkeypatch.setattr(storage, "list_datasources", refusing)
        async with _client(storage) as client:
            result = await client.call_tool("list_datasources", {})
        assert result.is_error
        assert str(seeded) in _text(result)


# --------------------------------------------------------------------------- #
# Agent-facing text
# --------------------------------------------------------------------------- #
class TestAgentText:
    async def test_server_text_names_no_hidden_tool(self, seeded: Path) -> None:
        async with _client(read_only("yaml", seeded)) as client:
            instructions = client.instructions or ""
            description = client.server_info.description if client.server_info else ""
            tools = (await client.list_tools()).tools
        assert _hidden_named(instructions) == []
        assert _hidden_named(description or "") == []
        for tool in tools:
            texts = [tool.description or "", *_schema_descriptions(tool.input_schema)]
            assert _hidden_named("\n".join(texts)) == [], tool.name

    async def test_instructions_fit_the_budget_and_carry_the_help_call(self, seeded: Path) -> None:
        async with _client(read_only("yaml", seeded)) as client:
            instructions = client.instructions or ""
        assert len(instructions) <= MAX_TOOL_DESCRIPTION_CHARS
        assert re.search(r"inspect\(reference=\[?'help:intro'.*?entity_type='help'", instructions)

    async def test_describe_datasource_names_no_hidden_tool(self, seeded: Path) -> None:
        async with _client(read_only("yaml", seeded)) as client:
            text = _text(await client.call_tool("describe_datasource", {"name": DS}))
        assert "Connection: OK" in text
        assert "orders" in text
        assert _hidden_named(text) == []

    async def test_empty_datasource_collection_names_no_hidden_tool(self, tmp_path: Path) -> None:
        store = tmp_path / "empty"
        writable("yaml", store)
        async with _client(read_only("yaml", store)) as client:
            text = _text(await client.call_tool("inspect", {"entity_type": "datasource"}))
        assert text
        assert _hidden_named(text) == []

    async def test_ambiguous_recommendation_names_no_hidden_tool(self, tmp_path: Path) -> None:
        store = tmp_path / "two"
        storage = writable("yaml", store)
        for name in ("east", "west"):
            await storage.save_datasource(DatasourceConfig(name=name, type="sqlite", database=":memory:"))
            await storage.save_dataset(SlayerDataset(
                name="orders", source="orders", data_source=name,
                fields=[DatasetField(name="order_id", datatype=DataType.INTEGER),
                        DatasetField(name="amount", datatype=DataType.FLOAT)], primary_key=['order_id'],
            ))
        async with _client(read_only("yaml", store)) as client:
            text = _text(await client.call_tool("recommend_population", {"items": ["orders.amount"]}))
        assert "east" in text
        assert "west" in text
        assert _hidden_named(text) == []


# --------------------------------------------------------------------------- #
# Help topics come from the catalog; stored help rows are ignored
# --------------------------------------------------------------------------- #
class TestHelpTopics:
    async def test_help_on_a_store_that_never_held_it(self, tmp_path: Path, seeded: Path) -> None:
        before = snapshot(store_root("yaml", tmp_path))
        async with _client(read_only("yaml", seeded)) as client:
            text = _text(await client.call_tool("inspect", {"reference": "help:intro", "entity_type": "help"}))
        assert _tail("intro") in text
        assert not (seeded / "memories" / "help.intro.md").exists()
        assert changed(before, snapshot(store_root("yaml", tmp_path))) == []

    async def test_outdated_and_retired_help_rows_are_ignored(self, tmp_path: Path, seeded: Path) -> None:
        storage = writable("yaml", seeded)
        await storage.save_memory(id="help.intro", learning="An outdated intro body.", description="old",
                                  entities=[])
        await storage.save_memory(id=_RETIRED, learning="A retired topic body.", description="retired", entities=[])
        before = snapshot(store_root("yaml", tmp_path))
        async with _client(read_only("yaml", seeded)) as client:
            intro = _text(await client.call_tool("inspect", {"reference": "help:intro", "entity_type": "help"}))
            gone = await client.call_tool("inspect", {"reference": f"memory:{_RETIRED}", "entity_type": "memory"})
            listed = _text(await client.call_tool("search", {"max_results": 50}))
        assert _tail("intro") in intro
        assert "An outdated intro body." not in intro
        assert "A retired topic body." not in _text(gone)
        assert "An outdated intro body." not in listed
        assert _RETIRED not in listed
        assert changed(before, snapshot(store_root("yaml", tmp_path))) == []

    async def test_an_unreadable_stored_topic_is_ignored(self, tmp_path: Path, seeded: Path) -> None:
        (seeded / "memories" / "help.intro.md").write_text("---\nid: [unclosed\n---\nbody\n")
        before = snapshot(store_root("yaml", tmp_path))
        async with _client(read_only("yaml", seeded)) as client:
            result = await client.call_tool("inspect", {"reference": "help:intro", "entity_type": "help"})
        assert _tail("intro") in _text(result)
        assert changed(before, snapshot(store_root("yaml", tmp_path))) == []

    async def test_every_topic_reads(self, tmp_path: Path, seeded: Path) -> None:
        before = snapshot(store_root("yaml", tmp_path))
        async with _client(read_only("yaml", seeded)) as client:
            text = _text(await client.call_tool("inspect", {
                "reference": [f"help:{topic_id}" for topic_id in _HELP], "entity_type": "help"}))
        for topic_id in _HELP:
            assert _tail(topic_id) in text, topic_id
        assert changed(before, snapshot(store_root("yaml", tmp_path))) == []

    async def test_search_without_an_embeddings_file(self, tmp_path: Path, seeded: Path) -> None:
        (seeded / "embeddings.db").unlink()
        before = snapshot(store_root("yaml", tmp_path))
        async with _client(read_only("yaml", seeded)) as client:
            result = await client.call_tool("search", {"question": "customer names"})
        assert not result.is_error, _text(result)
        assert "customers" in _text(result)
        assert not (seeded / "embeddings.db").exists()
        assert changed(before, snapshot(store_root("yaml", tmp_path))) == []

    async def test_search_finds_a_topic(self, tmp_path: Path, seeded: Path) -> None:
        before = snapshot(store_root("yaml", tmp_path))
        async with _client(read_only("yaml", seeded)) as client:
            text = _text(await client.call_tool("search", {
                "question": "running total, period-over-period change, time shift, lag/lead, ranking",
                "kinds": ["help"]}))
        assert "help:transforms" in text
        assert changed(before, snapshot(store_root("yaml", tmp_path))) == []


def test_a_writable_store_is_refused(seeded: Path) -> None:
    storage = writable("yaml", seeded)
    before = snapshot(store_root("yaml", seeded))
    with pytest.raises(ValueError, match="opened read-only"):
        create_mcp_server(storage=storage, read_only_storage=True)
    assert changed(before, snapshot(store_root("yaml", seeded))) == []
