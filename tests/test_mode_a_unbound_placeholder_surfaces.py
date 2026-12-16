"""Every surface that runs queries refuses a read Mode-A placeholder with no value (spec: queries/variables)."""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient
from mcp.server.mcpserver.exceptions import ToolError

from slayer.api.server import create_app
from slayer.database.client import SlayerSQLClient
from slayer.mcp.server import create_mcp_server
from tests._graphql_fixtures import build_parameter_shop, region_customers

BODIES = [
    {"population": "customers", "metrics": ["count(customers.*)"]},
    {"population": "orders", "dimensions": ["orders.customers.region"], "metrics": ["count(orders.*)"]},
]


@pytest.fixture
def executed(monkeypatch: pytest.MonkeyPatch) -> list[Any]:
    """Every statement sent to a database; sending one fails the test."""
    found: list[Any] = []

    async def _spy(self: Any, *args: Any, **kwargs: Any) -> Any:
        found.append(args)
        raise AssertionError("SQL executed")

    monkeypatch.setattr(SlayerSQLClient, "execute", _spy)
    return found


@pytest.mark.parametrize("body", BODIES, ids=["population", "related"])
def test_post_query_answers_400(tmp_path: Path, body: dict[str, Any], executed: list[Any]) -> None:
    client = TestClient(create_app(storage=build_parameter_shop(tmp_path, customers=region_customers())))
    response = client.post("/query", json=body)
    assert response.status_code == 400, response.text
    assert "Undefined variable 'region'" in response.text
    assert executed == []


@pytest.mark.parametrize("body", BODIES, ids=["population", "related"])
async def test_the_mcp_query_tool_gives_the_same_error(tmp_path: Path, body: dict[str, Any],
                                                       executed: list[Any]) -> None:
    storage = await asyncio.to_thread(build_parameter_shop, tmp_path, customers=region_customers())
    server = create_mcp_server(storage=storage, _seed_help=False)
    with pytest.raises(ToolError, match="Undefined variable 'region'"):
        await server.call_tool(name="query", arguments={"query": body})
    assert executed == []
