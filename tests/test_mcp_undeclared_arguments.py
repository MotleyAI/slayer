"""A raw ``tools/call`` carrying an argument its tool does not declare is refused, for every tool.

Spec: mcp/tool-surface › An undeclared tool argument is refused.
"""

from __future__ import annotations

import contextlib
import json
from collections.abc import AsyncGenerator
from pathlib import Path
from typing import Any

import pytest
from mcp.client import Client
from mcp.shared.exceptions import MCPError
from mcp.types import TextContent

from slayer.core.models import SlayerDataset
from slayer.mcp.server import create_mcp_server
from slayer.storage.base import StorageBackend
from tests._deprecated_input_helpers import recorded
from tests._ossie_vocabulary_fixtures import shop_customers, shop_orders, shop_store
from tests._stored_upgrade_fixtures import DS

EXTRA = "no_such_argument"
#: Values for required arguments that name something in the store.
REFERENCES: dict[str, Any] = {
    "datasource_name": DS,
    "data_source": DS,
    "dataset_name": "orders",
    "entity_type": "dataset",
    "items": ["orders.revenue"],
    "priority": [DS],
    "learning": "orders hold one row per order",
    "linked_entities": [f"{DS}.orders"],
    "query": {"population": "orders", "metrics": ["count(orders.*)"]},
    "sql": "SELECT COUNT(*) AS n FROM orders",
    "type": "sqlite",
}
_BY_TYPE: dict[str, Any] = {"string": "x", "integer": 0, "number": 0, "boolean": False, "array": [], "object": {}}


async def seeded(base: Path) -> StorageBackend:
    storage = await shop_store(backend="yaml", base=str(base))
    await storage.save_dataset(SlayerDataset.model_validate(shop_customers()))
    await storage.save_dataset(SlayerDataset.model_validate(shop_orders()))
    return storage


@contextlib.asynccontextmanager
async def connected(storage: StorageBackend, *, flavor: str = "json") -> AsyncGenerator[Client, None]:
    """An MCP client session over in-memory JSON-RPC streams to a server of ``flavor`` over ``storage``."""
    server = create_mcp_server(storage=storage, _seed_help=False, flavor=flavor)
    try:
        async with Client(server, mode="legacy") as client:
            yield client
    finally:
        await getattr(server, "_slayer_engine").aclose()


async def raw_call(client: Client, tool: str, arguments: dict[str, Any]) -> tuple[bool, str]:
    """``(refused, text)`` of a ``tools/call`` sent with ``arguments`` verbatim."""
    try:
        result = await client.call_tool(tool, arguments)
    except MCPError as exc:
        return True, str(exc)
    text = "\n".join(b.text for b in result.content if isinstance(b, TextContent))
    return bool(result.is_error), text


def _sample(schema: dict[str, Any]) -> Any:
    """A value of ``schema``'s first JSON type."""
    if "type" in schema:
        kind = schema["type"]
        return _BY_TYPE[kind[0] if isinstance(kind, list) else kind]
    options = schema.get("anyOf") or schema.get("oneOf")
    return _sample(options[0]) if options else "x"


def required_arguments(*, tool: str, schema: dict[str, Any]) -> dict[str, Any]:
    """Minimal valid values for ``tool``'s required arguments."""
    out: dict[str, Any] = {}
    for name in schema.get("required", []):
        if name in REFERENCES:
            out[name] = REFERENCES[name]
        elif name == "name":
            out[name] = DS if "datasource" in tool else "orders" if "dataset" in tool else "x"
        else:
            out[name] = _sample(schema["properties"][name])
    return out


async def test_an_unknown_argument_is_refused(tmp_path: Path) -> None:
    """Spec scenario: An unknown argument is refused."""
    storage = await seeded(tmp_path)
    async with connected(storage) as client:
        refused, text = await raw_call(client, "create_dataset", {
            "name": "orders_copy", "source": "orders", "data_source": DS,
            "fields": [{"name": "order_id", "datatype": "Integer"}], "primaryKey": ["order_id"],
        })
    assert refused, text
    assert "primaryKey" in text, text
    assert "create_dataset" in text, text
    assert await storage.get_dataset("orders_copy", data_source=DS) is None


@pytest.mark.parametrize("flavor", ["json", "sql"])
async def test_every_tool_refuses(tmp_path: Path, flavor: str) -> None:
    """Spec scenario: Every tool refuses."""
    async with connected(await seeded(tmp_path / "listing"), flavor=flavor) as client:
        tools = (await client.list_tools()).tools
    assert {"create_dataset", "edit_dataset", "query"} <= {t.name for t in tools}
    accepted: dict[str, str] = {}
    for tool in tools:
        arguments = {**required_arguments(tool=tool.name, schema=tool.input_schema), EXTRA: 1}
        # A fresh store each: a tool that runs anyway must not change the next one's.
        async with connected(await seeded(tmp_path / tool.name), flavor=flavor) as client:
            with recorded():
                refused, text = await raw_call(client, tool.name, arguments)
        if not (refused and EXTRA in text and tool.name in text):
            accepted[tool.name] = text[:200]
    assert not accepted, json.dumps(accepted, indent=2)


async def test_a_converted_old_argument_is_not_refused(tmp_path: Path) -> None:
    """Spec scenario: A converted old argument is not refused."""
    field = {"name": "big", "expression": "amount > 30", "datatype": "Boolean"}
    old_store, new_store = await seeded(tmp_path / "old"), await seeded(tmp_path / "new")
    with recorded():
        async with connected(old_store) as client:
            old = await raw_call(client, "edit_dataset", {"model_name": "orders", "data_source": DS, "columns": [field]})
        async with connected(new_store) as client:
            new = await raw_call(client, "edit_dataset", {"dataset_name": "orders", "data_source": DS, "fields": [field]})
    assert not old[0], old[1]
    assert json.loads(old[1])["changes"] == json.loads(new[1])["changes"], (old, new)
    old_dataset = await old_store.get_dataset("orders", data_source=DS)
    new_dataset = await new_store.get_dataset("orders", data_source=DS)
    assert old_dataset is not None
    assert new_dataset is not None
    assert old_dataset.fields == new_dataset.fields
