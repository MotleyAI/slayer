"""A two-table shop (``customers``, ``orders``) on SQLite and DuckDB, and the scott door store, for statement tests."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator, Sequence
from pathlib import Path
from typing import Any

import pytest
import pytest_asyncio

from slayer.core.enums import DataType, RelationshipCardinality
from slayer.core.models import DatasetField, DatasetRelationship, SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine
from tests._ossie_gate import IN_PROCESS
from tests._ossie_gate_fixtures import Table, file_provider, gate_engine
from tests._slayer_sql_fixtures import Backend
from tests._slayer_sql_surfaces import scott_store

SHOP = "shop"
KINDS = {"INT": DataType.INTEGER, "TEXT": DataType.STRING, "DOUBLE": DataType.FLOAT}
CUSTOMERS = Table(name="customers", columns=(("id", "INT"), ("name", "TEXT"), ("tier", "TEXT")),
                  rows=((1, "Ann", "gold"), (2, "Bob", "silver"), (3, "Cy", "gold")))
ORDERS = Table(name="orders", columns=(("id", "INT"), ("customer_id", "INT"), ("amount", "DOUBLE")),
               rows=((1, 1, 10.0), (2, 2, 20.0), (3, 3, 5.0)))
TO_CUSTOMERS = DatasetRelationship(to="customers", from_columns=["customer_id"], to_columns=["id"],
                                   cardinality=RelationshipCardinality.MANY_TO_ONE)


def dataset(table: Table, **extra: Any) -> SlayerDataset:
    """The dataset over ``table``, keyed by ``id``."""
    return SlayerDataset(name=table.name, source=table.name, data_source=SHOP, primary_key=["id"],
                         fields=[DatasetField(name=name, datatype=KINDS[kind]) for name, kind in table.columns],
                         **extra)


def shop_fixtures(*, datasets: Sequence[SlayerDataset] = (), related: bool = False) -> tuple[Any, Any]:
    """Module fixtures ``backend`` and ``shop``: the shop engine plus ``datasets``; ``related`` joins orders to customers."""

    @pytest.fixture(scope="module", params=IN_PROCESS, name="backend")
    def backend(request: pytest.FixtureRequest) -> Backend:
        return request.param

    @pytest_asyncio.fixture(scope="module", loop_scope="module", name="shop")
    async def shop(backend: Backend, tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[SlayerQueryEngine]:
        base = tmp_path_factory.mktemp(f"shop_{backend}")
        provider = file_provider(backend, base / "db", [CUSTOMERS, ORDERS])
        orders = dataset(ORDERS, relationships=[TO_CUSTOMERS]) if related else dataset(ORDERS)
        async with gate_engine(provider, base / "engine", data_source=SHOP,
                               datasets=[dataset(CUSTOMERS), orders, *datasets]) as engine:
            yield engine

    return backend, shop


def door_store_fixture() -> Any:
    """Module fixture ``scott_base``: a directory holding the scott store the doors read."""

    @pytest.fixture(scope="module", name="scott_base")
    def scott_base(tmp_path_factory: pytest.TempPathFactory) -> Path:
        base = tmp_path_factory.mktemp("statement_doors")
        asyncio.run(scott_store(base))
        return base

    return scott_base
