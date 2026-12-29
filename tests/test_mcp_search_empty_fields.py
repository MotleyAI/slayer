"""Spec: mcp/tool-surface › Search hits leave out their empty fields."""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import pytest
import pytest_asyncio
from fastapi.testclient import TestClient

from slayer.api.server import create_app
from slayer.core.enums import DataType
from slayer.core.models import DatasetField, DatasourceConfig, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.mcp.server import create_mcp_server
from slayer.search.service import SearchHit, SearchResponse, SearchService
from slayer.storage.base import StorageBackend, resolve_storage
from tests._mcp_results import text_blocks

FLAVOURS = ("json", "sql")
#: The fields a compact entity hit with nothing to show leaves out.
EMPTY_ON_A_BARE_HIT = ("text", "description", "instructions", "query", "query_statement", "section",
                       "matched_entities", "heading_trail")
TOP_LEVEL = {"results", "resolved_input_entities", "warnings"}
QUERY = SlayerQuery.model_validate({"population": "revenue", "dimensions": ["revenue.id"]})


@pytest_asyncio.fixture
async def storage(tmp_path: Path) -> AsyncIterator[StorageBackend]:
    storage = resolve_storage(str(tmp_path / "store"))
    await storage.save_datasource(DatasourceConfig(name="warehouse", type="sqlite", database=":memory:"))
    await storage.save_dataset(SlayerDataset(
        name="revenue", source="revenue", data_source="warehouse", primary_key=["id"],
        fields=[DatasetField(name="id", datatype=DataType.INTEGER),
                DatasetField(name="amount", datatype=DataType.FLOAT)]))
    await storage.save_memory(learning="Gross bookings are summed per region weekly.", entities=[], query=QUERY)
    yield storage


async def _search(storage: StorageBackend, flavor: str, **arguments: Any) -> dict[str, Any]:
    server = create_mcp_server(storage=storage, flavor=flavor)
    try:
        return json.loads(text_blocks(await server.call_tool(name="search", arguments=arguments))[0].text)
    finally:
        await getattr(server, "_slayer_engine").aclose()


@pytest.mark.parametrize("flavor", FLAVOURS)
async def test_a_compact_entity_hit(storage: StorageBackend, flavor: str) -> None:
    payload = await _search(storage, flavor, question="revenue")
    (hit,) = [h for h in payload["results"] if h["kind"] == "dataset"]
    assert {"kind", "id", "score"} <= hit.keys()
    assert [k for k in EMPTY_ON_A_BARE_HIT if k in hit] == []


@pytest.mark.parametrize("flavor", FLAVOURS)
async def test_a_memory_hit_with_a_query(storage: StorageBackend, flavor: str) -> None:
    payload = await _search(storage, flavor, question="gross bookings", compact=False)
    (hit,) = [h for h in payload["results"] if h["kind"] == "memory"]
    assert "matched_entities" not in hit
    assert hit["text"]
    if flavor == "json":
        assert hit["query"]["population"] == "revenue"
        assert hit["query"]["whole_periods_only"] is False
    else:
        assert hit["query"].startswith("SELECT"), hit["query"]


@pytest.mark.parametrize("flavor", FLAVOURS)
async def test_zero_and_a_kept_values_nested_empties_stay(storage: StorageBackend, monkeypatch: pytest.MonkeyPatch, flavor: str) -> None:
    async def fake_search(self: Any, **kwargs: Any) -> SearchResponse:
        return SearchResponse(results=[SearchHit(kind="dataset", id="warehouse.revenue", score=0.0, text="",
                                                 heading_trail=["", "Intro"])])

    monkeypatch.setattr(SearchService, "search", fake_search)
    (hit,) = (await _search(storage, flavor, question="revenue"))["results"]
    assert hit["score"] == 0
    assert hit["heading_trail"] == ["", "Intro"]
    assert "text" not in hit


@pytest.mark.parametrize("flavor", FLAVOURS)
async def test_an_empty_reply_keeps_its_shape(storage: StorageBackend, flavor: str) -> None:
    payload = await _search(storage, flavor, question="zzzqqqxx")
    assert TOP_LEVEL <= payload.keys()
    assert payload["results"] == []
    assert payload["resolved_input_entities"] == []


async def test_rest_search_is_unchanged(storage: StorageBackend) -> None:
    client = TestClient(create_app(storage=storage))
    response = await asyncio.to_thread(client.post, "/search", json={"question": "revenue"})
    assert response.status_code == 200, response.text
    hits = [h for h in response.json()["results"] if h["kind"] == "dataset"]
    assert hits
    assert all(h["description"] is None and h["matched_entities"] == [] for h in hits)
