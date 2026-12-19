"""A read-only server, REST with its mounted MCP and standalone MCP, persists nothing from startup to shutdown."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient
from mcp.client import Client

import slayer.api.server as api_server
from slayer.api.server import create_app
from slayer.mcp.server import create_mcp_server
from tests._graphql_fixtures import rebuilt
from tests._read_only_storage_fixtures import (
    DS,
    KINDS,
    MEMORY_ID,
    READ_ONLY_TOOLS,
    READ_REQUESTS,
    answer,
    changed,
    read_only,
    seed_store,
    snapshot,
    store_root,
)

#: Arguments for every read tool; ``inspect`` and ``search`` reach unsampled fields and help topics.
TOOL_CALLS: list[tuple[str, dict[str, Any]]] = [
    ("query", {"query": {"population": "orders", "metrics": ["sum(orders.amount)"]}}),
    ("inspect", {"entity_type": "dataset", "reference": "customers", "compact": False}),
    ("inspect", {"entity_type": "field", "reference": f"{DS}.customers.name", "compact": False}),
    ("inspect", {"entity_type": "help", "reference": "help:intro"}),
    ("inspect", {"entity_type": "memory", "reference": f"memory:{MEMORY_ID}"}),
    ("inspect", {"entity_type": "dataset"}),
    ("search", {"question": "customer names"}),
    ("search", {"question": "running total, period-over-period change", "kinds": ["help"]}),
    ("search", {"entities": ["customers"]}),
    ("describe_datasource", {"name": DS}),
    ("validate_datasets", {"data_source": DS}),
    ("datasets_summary", {"datasource_name": DS, "compact": False}),
    ("list_datasources", {}),
    ("get_datasource_priority", {}),
    ("recommend_population", {"items": ["orders.amount", "customers.name"]}),
]


def test_tool_calls_cover_every_read_tool() -> None:
    assert {name for name, _ in TOOL_CALLS} == READ_ONLY_TOOLS


async def _call_every_read_tool(server: Any) -> None:
    async with Client(server, mode="legacy") as client:
        for name, arguments in TOOL_CALLS:
            result = await client.call_tool(name, arguments)
            assert not result.is_error, (name, arguments, result.content)


@pytest.mark.parametrize("kind", KINDS)
async def test_standalone_mcp_server_persists_nothing(tmp_path: Path, kind: str) -> None:
    path = await seed_store(kind, tmp_path)
    before = snapshot(store_root(kind, tmp_path))
    server = create_mcp_server(storage=read_only(kind, path), read_only_storage=True)
    try:
        await _call_every_read_tool(server)
    finally:
        await getattr(server, "_slayer_engine").aclose()
    assert changed(before, snapshot(store_root(kind, tmp_path))) == []


@pytest.mark.parametrize("kind", KINDS)
async def test_rest_server_with_its_mounted_mcp_persists_nothing(tmp_path: Path, kind: str,
                                                                 monkeypatch: pytest.MonkeyPatch) -> None:
    path = await seed_store(kind, tmp_path)
    before = snapshot(store_root(kind, tmp_path))
    mounted: list[Any] = []

    def spy(**kwargs: Any) -> Any:
        mounted.append(create_mcp_server(**kwargs))
        return mounted[-1]

    monkeypatch.setattr(api_server, "create_mcp_server", spy)
    app = create_app(storage=read_only(kind, path), read_only_storage=True)
    with TestClient(app) as client:
        rebuilt(client)
        for method, route, body in READ_REQUESTS:
            status, body_out = answer(client, method=method, path=route, body=body)
            assert status == 200, (method, route, body_out)
        (server,) = mounted
        assert client.portal is not None
        client.portal.call(_call_every_read_tool, server)  # on the app's loop, before its shutdown
    assert changed(before, snapshot(store_root(kind, tmp_path))) == []
