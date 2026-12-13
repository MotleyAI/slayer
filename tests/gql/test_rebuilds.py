"""A rebuild repeats only what changed: returned types are kept per dataset, a write that changes no model builds no
schema, and metrics that need a time dimension are typed apart."""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import Iterator
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from fastapi.testclient import TestClient
from graphql import get_named_type

import slayer.graphql.route as route
import slayer.graphql.schema as schema_module
from slayer.api.server import create_app
from slayer.core.enums import DataType
from slayer.core.models import DatasetField, DatasetMetric, SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.storage.yaml_storage import YAMLStorage
from tests._graphql_fixtures import build_shop, customers_dataset, gql, live_schema, on_loop, orders_dataset, rebuilt


@pytest.fixture
def planned(monkeypatch: pytest.MonkeyPatch) -> list[tuple[str, int]]:
    """Each request to the engine for returned types: the dataset and the number of metrics."""
    calls: list[tuple[str, int]] = []
    plan = SlayerQueryEngine.returned_column_types

    async def counted(self: SlayerQueryEngine, query: Any, **kwargs: Any) -> Any:
        calls.append((query["population"], len(query["metrics"])))
        return await plan(self, query, **kwargs)

    monkeypatch.setattr(SlayerQueryEngine, "returned_column_types", counted)
    return calls


@pytest.fixture
def served(shop: YAMLStorage) -> Iterator[TestClient]:
    with TestClient(create_app(storage=shop)) as client:
        on_loop(client, live_schema(client).wait_built)
        yield client


def test_an_unrelated_save(served: TestClient, shop: YAMLStorage, planned: list[tuple[str, int]]) -> None:
    planned.clear()
    asyncio.run(shop.save_dataset(customers_dataset().model_copy(update={"name": "products"})))
    rebuilt(served)
    fields = gql(served, '{ __type(name: "Namespace_shop") { fields { name } } }').json()["data"]["__type"]["fields"]
    assert "products" in {f["name"] for f in fields}
    assert {dataset for dataset, _ in planned} == {"products"}


def test_a_saved_memory(
    served: TestClient, shop: YAMLStorage, planned: list[tuple[str, int]], monkeypatch: pytest.MonkeyPatch,
) -> None:
    introspection = '{ __type(name: "shop_orders") { name } }'
    assert gql(served, introspection).status_code == 200
    before = on_loop(served, live_schema(served).get)
    planned.clear()
    executed = {"n": 0}
    execute = route.execute

    def counting(*args: Any, **kwargs: Any) -> Any:
        executed["n"] += 1
        return execute(*args, **kwargs)

    monkeypatch.setattr(route, "execute", counting)
    asyncio.run(shop.save_memory(learning="orders are paid in EUR", entities=["orders"]))
    assert gql(served, introspection).json() == {"data": {"__type": {"name": "shop_orders"}}}
    rebuilt(served)
    assert gql(served, introspection).json() == {"data": {"__type": {"name": "shop_orders"}}}
    assert planned == []
    assert on_loop(served, live_schema(served).get) is before
    assert executed["n"] == 0


def _type_of(built: Any, *, type_name: str, field: str) -> str:
    return get_named_type(built.graphql_schema.get_type(type_name).fields[field].type).name


def test_a_metric_that_needs_a_time_dimension(shop: YAMLStorage, planned: list[tuple[str, int]]) -> None:
    asyncio.run(shop.save_dataset(orders_dataset().model_copy(update={
        "default_time_dimension": "ordered_at",
        "metrics": [*orders_dataset().metrics, DatasetMetric(name="running", expression="cumsum(revenue)")]})))
    built = asyncio.run(create_app(storage=shop).state.graphql_schema.get())
    assert len([dataset for dataset, _ in planned if dataset == "orders"]) == 2
    assert _type_of(built, type_name="shop_orders", field="running") != "Value"
    assert _type_of(built, type_name="shop_orders", field="running") == _type_of(
        built, type_name="shop_orders", field="revenue")


class _NoFingerprint(YAMLStorage):
    async def graph_fingerprint(self) -> str | None:
        return None


def test_a_time_metric_with_no_time_dimension(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture,
) -> None:
    storage = _NoFingerprint(base_dir=str(build_shop(tmp_path).base_dir))
    asyncio.run(storage.save_dataset(SlayerDataset(
        name="regions", sql_table="customers", data_source="shop",
        fields=[DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
                DatasetField(name="region", datatype=DataType.STRING)],
        metrics=[DatasetMetric(name="total", expression="count(*)"),
                 DatasetMetric(name="running", expression="cumsum(total)")])))
    now = [time.monotonic()]
    monkeypatch.setattr(schema_module, "time", SimpleNamespace(monotonic=lambda: now[0]))
    live = create_app(storage=storage).state.graphql_schema

    async def twice() -> Any:
        await live.get()
        now[0] += 3600
        await live.get()
        await live.wait_built()
        return await live.get()

    with caplog.at_level(logging.DEBUG):
        built = asyncio.run(twice())
    assert _type_of(built, type_name="shop_regions", field="running") == "Value"
    assert len([r for r in caplog.records if r.levelno >= logging.INFO and "running" in r.getMessage()]) == 1
