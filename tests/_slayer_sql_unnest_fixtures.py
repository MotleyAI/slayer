"""The shop tables with the list field ``customers.tags`` (DuckDB only) and the one-to-many relationship
``customers.orders``: the operands of ``UNNEST`` and of the native ``unnest`` join."""

from __future__ import annotations

import contextlib
from collections.abc import AsyncGenerator
from pathlib import Path
from typing import Any

import pytest
import pytest_asyncio

from slayer.core.enums import DataType, RelationshipCardinality
from slayer.core.models import DatasetField, DatasetMetric, DatasetRelationship, SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine
from tests._ossie_gate import IN_PROCESS
from tests._ossie_gate_fixtures import file_provider, gate_engine
from tests._slayer_sql_fixtures import Backend
from tests._slayer_sql_shop import CUSTOMERS, ORDERS

SHOP_DS = "shop"
#: Customer id → its ``tags``: ``[a, b]``, ``[b, b, NULL]``, ``[]`` and ``NULL``.
TAGS = {1: "['a', 'b']", 2: "['b', 'b', NULL]", 3: "[]::VARCHAR[]", 4: "NULL"}
#: Backends whose ``customers`` carries ``tags``: lists run there.
LIST_BACKENDS = ("duckdb",)


def _f(name: str, datatype: DataType, **extra: Any) -> DatasetField:
    return DatasetField(name=name, datatype=datatype, **extra)


def unnest_datasets(*, lists: bool, hidden_key: bool = False) -> list[SlayerDataset]:
    """``customers`` (with ``tags`` when ``lists``, its key ``id`` hidden when ``hidden_key``) and ``orders``;
    ``customers.orders`` reaches a customer's orders."""
    tags = [_f("tags", DataType.ARRAY, element_type=DataType.STRING)] if lists else []
    customers = SlayerDataset(
        name="customers", source="customers", data_source=SHOP_DS, primary_key=["id"],
        fields=[_f("id", DataType.INTEGER, hidden=hidden_key), _f("region", DataType.STRING),
                _f("tier", DataType.STRING), *tags],
        metrics=[DatasetMetric(name="customer_count", expression="count(*)")],
        relationships=[DatasetRelationship(to="orders", from_columns=["id"], to_columns=["customer_id"],
                                           cardinality=RelationshipCardinality.ONE_TO_MANY)])
    orders = SlayerDataset(
        name="orders", source="orders", data_source=SHOP_DS, primary_key=["id"],
        fields=[_f("id", DataType.INTEGER), _f("customer_id", DataType.INTEGER), _f("status", DataType.STRING),
                _f("amount", DataType.FLOAT), _f("discount", DataType.FLOAT), _f("created_at", DataType.DATETIME)],
        metrics=[DatasetMetric(name="revenue", expression="sum(amount)"),
                 DatasetMetric(name="order_count", expression="count(*)")])
    return [customers, orders]


@contextlib.asynccontextmanager
async def unnest_engine(backend: Backend, base: Path, *, hidden_key: bool = False) -> AsyncGenerator[SlayerQueryEngine]:
    """The shop tables on ``backend``; on a list backend ``customers`` holds ``tags``."""
    provider = file_provider(backend, base / "db", [ORDERS, CUSTOMERS])
    lists = backend in LIST_BACKENDS
    if lists:
        provider.run(["ALTER TABLE customers ADD COLUMN tags VARCHAR[]",
                      *(f"UPDATE customers SET tags = {value} WHERE id = {key}" for key, value in TAGS.items())])
    async with gate_engine(provider, base / "engine", data_source=SHOP_DS,
                           datasets=unnest_datasets(lists=lists, hidden_key=hidden_key)) as engine:
        yield engine


def unnest_fixtures() -> tuple[Any, Any]:
    """Module fixtures ``backend`` (each in-process engine) and ``shop`` (the unnest engine on it)."""

    @pytest.fixture(scope="module", params=IN_PROCESS, name="backend")
    def backend(request: pytest.FixtureRequest) -> str:
        return request.param

    @pytest_asyncio.fixture(scope="module", loop_scope="module", name="shop")
    async def shop(backend: Backend, tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[SlayerQueryEngine]:
        async with unnest_engine(backend, tmp_path_factory.mktemp(f"unnest_{backend}")) as engine:
            yield engine

    return backend, shop


def lists_only(backend: str) -> None:
    """Skips a list scenario on a backend that runs no lists."""
    if backend not in LIST_BACKENDS:
        pytest.skip(f"{backend} runs no lists")
