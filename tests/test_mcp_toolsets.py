"""The ``query`` toolset lists seven tools, five under read-only storage, with the annotation table's rows.

Spec: mcp/flavours › A server has one toolset.
"""

from __future__ import annotations

from pathlib import Path

import pytest
from mcp.client import Client

from tests._mcp_flavours import FLAVOURS, QUERY_TOOLSET, flavoured_server, served_names, surface
from tests._mcp_results import text_blocks
from tests._read_only_storage_fixtures import changed, read_only, seed_store, snapshot, store_root, writable
from tests.test_mcp_tool_metadata import TOOLS

READ_ONLY_QUERY_TOOLSET = {"query", "inspect", "search", "datasets_summary", "recommend_population"}


@pytest.mark.parametrize("flavour", FLAVOURS)
def test_the_query_toolset(flavour: str) -> None:
    assert set(surface(flavour, "query").tools) == QUERY_TOOLSET


@pytest.mark.parametrize("flavour", FLAVOURS)
def test_the_query_toolset_on_a_read_only_server(flavour: str) -> None:
    assert set(surface(flavour, "query", True).tools) == READ_ONLY_QUERY_TOOLSET
    assert served_names(toolset="query", read_only=True) == READ_ONLY_QUERY_TOOLSET


@pytest.mark.parametrize("flavour", FLAVOURS)
def test_the_full_toolset_is_every_tool(flavour: str) -> None:
    assert set(surface(flavour, "all").tools) == set(TOOLS)


@pytest.mark.parametrize("flavour", FLAVOURS)
@pytest.mark.parametrize("read_only_storage", [False, True])
def test_titles_and_hints_are_the_annotation_table_rows(flavour: str, read_only_storage: bool) -> None:
    for name, tool in surface(flavour, "query", read_only_storage).tools.items():
        title, *hints = TOOLS[name]
        assert tool.title == title, name
        assert tool.annotations is not None, name
        served = [tool.annotations.read_only_hint, tool.annotations.destructive_hint,
                  tool.annotations.idempotent_hint, tool.annotations.open_world_hint]
        assert served == hints, name


async def test_an_unlisted_tool_is_unknown(tmp_path: Path) -> None:
    path = await seed_store("yaml", tmp_path)
    before = snapshot(store_root("yaml", tmp_path))
    server = flavoured_server(writable("yaml", path), toolset="query")
    try:
        async with Client(server, mode="legacy") as client:
            result = await client.call_tool("create_dataset", {"name": "extra", "source": "orders",
                                                               "data_source": "shop"})
    finally:
        await getattr(server, "_slayer_engine").aclose()
    assert result.is_error
    assert "unknown tool" in text_blocks(result)[0].text.lower()
    assert changed(before, snapshot(store_root("yaml", tmp_path))) == []


async def test_a_write_tool_of_the_toolset_is_unknown_on_a_read_only_server(tmp_path: Path) -> None:
    path = await seed_store("yaml", tmp_path)
    server = flavoured_server(read_only("yaml", path), toolset="query", read_only=True)
    try:
        async with Client(server, mode="legacy") as client:
            result = await client.call_tool("save_memory", {"learning": "x", "linked_entities": ["orders.amount"]})
    finally:
        await getattr(server, "_slayer_engine").aclose()
    assert result.is_error
    assert "unknown tool" in text_blocks(result)[0].text.lower()
