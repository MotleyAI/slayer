"""A catalog for the printer round trips, on DuckDB or SQLite: two related datasets, model-scoped metrics, a custom granularity."""

from __future__ import annotations

import contextlib
import datetime
from collections.abc import AsyncGenerator
from pathlib import Path
from typing import Literal

from slayer.engine.query_engine import SlayerQueryEngine
from tests._dev2243_fixtures import dataset, document_text, field, metric, relationship
from tests._ossie_gate_fixtures import Table, file_provider, gate_engine

SHOP_DS = "shop"
FORTNIGHT = {"name": "fortnight", "base": "week", "multiple": 2}


def _at(month: int, day: int) -> datetime.datetime:
    return datetime.datetime(2024, month, day, 9, 30)


ORDERS = Table(name="orders", columns=(
    ("id", "INT"), ("customer_id", "INT"), ("status", "TEXT"), ("amount", "DOUBLE"), ("discount", "DOUBLE"),
    ("created_at", "TIMESTAMP")), rows=(
    (1, 1, "paid", 40.0, None, _at(1, 3)), (2, 1, "paid", 75.5, 5.0, _at(1, 20)), (3, 2, "void", 12.0, None, _at(2, 2)),
    (4, 2, "paid", 120.0, 10.0, _at(2, 14)), (5, 3, "open", 60.0, None, _at(3, 9)), (6, 3, "paid", 8.0, 1.0, _at(4, 1)),
    (7, 4, "open", 210.0, None, _at(5, 18)), (8, None, "paid", 33.0, 2.0, _at(6, 30))))
CUSTOMERS = Table(name="customers", columns=(("id", "INT"), ("region", "TEXT"), ("tier", "TEXT")), rows=(
    (1, "EU", "gold"), (2, "EU", None), (3, "US", "silver"), (4, "APAC", "gold")))
SHOP_MODEL = document_text(
    name="shop_model",
    datasets=[
        dataset("orders", primary_key=["id"], fields=[
            field("id", datatype="Integer"), field("customer_id", datatype="Integer"), field("status"),
            field("amount", datatype="Float"), field("discount", datatype="Float"),
            field("created_at", datatype="DateTime")],
            metrics=[metric("revenue", "SUM(amount)"), metric("order_count", "COUNT(*)")]),
        dataset("customers", primary_key=["id"], fields=[
            field("id", datatype="Integer"), field("region"), field("tier")],
            metrics=[metric("customer_count", "COUNT(*)")]),
    ],
    relationships=[relationship("orders_to_customers", src="orders", to="customers", from_columns=["customer_id"],
                                to_columns=["id"])],
    metrics=[metric("revenue_per_customer", "AGG(orders.revenue) / AGG(customers.customer_count)")],
)


@contextlib.asynccontextmanager
async def shop_engine(base: Path, *, backend: Literal["sqlite", "duckdb"] = "duckdb",
                      ) -> AsyncGenerator[SlayerQueryEngine]:
    """The shop catalog on ``backend`` under ``base``, with the custom granularity ``fortnight``."""
    provider = file_provider(backend, base / "db", [ORDERS, CUSTOMERS])
    async with gate_engine(provider, base / "engine", data_source=SHOP_DS, documents=[SHOP_MODEL],
                           datasource_fields={"granularities": [FORTNIGHT]}) as engine:
        yield engine
