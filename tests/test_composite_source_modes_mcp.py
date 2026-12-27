"""A composite is one source mode among `source`, `source_queries` and `query` on the MCP dataset tools."""

from __future__ import annotations

from pathlib import Path

import pytest

from tests._composite_shop import SHOP_DS, Backend, customer_def, shop_engine
from tests._dataset_access_fixtures import mcp_text

ONE: Backend = "sqlite"
STAGES = [{"population": "profiles", "dimensions": ["profiles.id", "profiles.plan"]}]


async def test_create_from_a_query_refuses_a_composite_too(tmp_path: Path) -> None:
    async with shop_engine(backend=ONE, base=tmp_path, composites=[]) as engine:
        reply = await mcp_text(engine.storage, "create_dataset", name="customer", query=STAGES[0],
                               composite=customer_def()["composite"])
        stored = await engine.storage.get_dataset("customer", data_source=SHOP_DS)
    assert reply.startswith("Error"), reply
    assert "composite" in reply
    assert stored is None


async def test_edit_refuses_a_composite_with_source_queries(tmp_path: Path) -> None:
    async with shop_engine(backend=ONE, base=tmp_path, composites=[customer_def()]) as engine:
        reply = await mcp_text(engine.storage, "edit_dataset", dataset_name="customer", data_source=SHOP_DS,
                               composite=customer_def()["composite"], source_queries=STAGES)
        stored = await engine.storage.get_dataset("customer", data_source=SHOP_DS)
    assert "composite" in reply
    assert '"success": true' not in reply, reply
    assert stored is not None
    assert stored.composite is not None


async def test_edit_switches_a_composite_to_source_queries(tmp_path: Path) -> None:
    async with shop_engine(backend=ONE, base=tmp_path, composites=[customer_def()]) as engine:
        reply = await mcp_text(engine.storage, "edit_dataset", dataset_name="customer", data_source=SHOP_DS,
                               source_queries=STAGES)
        stored = await engine.storage.get_dataset("customer", data_source=SHOP_DS)
    assert '"success": true' in reply, reply
    assert stored is not None
    assert stored.composite is None
    assert stored.source_queries is not None


async def test_edit_switches_a_composite_to_a_table(tmp_path: Path) -> None:
    async with shop_engine(backend=ONE, base=tmp_path, composites=[customer_def()]) as engine:
        with pytest.warns((DeprecationWarning, FutureWarning), match="sql_table"):
            reply = await mcp_text(engine.storage, "edit_dataset", dataset_name="customer", data_source=SHOP_DS,
                                   sql_table="profiles", remove={"fields": ["plan", "channel", "zone"]})
        stored = await engine.storage.get_dataset("customer", data_source=SHOP_DS)
    assert '"success": true' in reply, reply
    assert stored is not None
    assert stored.composite is None
    assert stored.source == "profiles"
