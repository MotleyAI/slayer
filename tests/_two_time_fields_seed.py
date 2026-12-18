"""One ``orders`` dataset with two time fields and a custom aggregation, on SQLite or DuckDB.

``orders`` (id, status, amount, created_at, shipped_at)::

    1 paid 40 01-03 01-05 | 2 paid 75.5 01-20 02-02 | 3 void 12 02-02 02-03 | 4 paid 120 02-14 03-01
    5 open 60 03-09 03-10 | 6 paid 8 04-01 05-02    | 7 open 210 05-18 05-20 | 8 paid 33 06-30 07-02

All in 2024. ``total`` is the custom aggregation ``SUM({value})``.
"""

from __future__ import annotations

import contextlib
from collections.abc import AsyncGenerator

from slayer.core.enums import DataType
from slayer.core.models import Aggregation, DatasetField, SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine
from tests._dev1737_fixtures import TableSpec, exec_engine

ORDERS = TableSpec(
    name="orders",
    columns=[("id", "INT"), ("status", "TEXT"), ("amount", "DOUBLE"), ("created_at", "TIMESTAMP"),
             ("shipped_at", "TIMESTAMP")],
    rows=[(1, "paid", 40.0, "2024-01-03 09:30:00", "2024-01-05 10:00:00"),
          (2, "paid", 75.5, "2024-01-20 09:30:00", "2024-02-02 10:00:00"),
          (3, "void", 12.0, "2024-02-02 09:30:00", "2024-02-03 10:00:00"),
          (4, "paid", 120.0, "2024-02-14 09:30:00", "2024-03-01 10:00:00"),
          (5, "open", 60.0, "2024-03-09 09:30:00", "2024-03-10 10:00:00"),
          (6, "paid", 8.0, "2024-04-01 09:30:00", "2024-05-02 10:00:00"),
          (7, "open", 210.0, "2024-05-18 09:30:00", "2024-05-20 10:00:00"),
          (8, "paid", 33.0, "2024-06-30 09:30:00", "2024-07-02 10:00:00")],
)


def orders_dataset() -> SlayerDataset:
    return SlayerDataset(
        name="orders", source="orders", data_source="test", primary_key=["id"],
        fields=[DatasetField(name="id", datatype=DataType.INTEGER), DatasetField(name="status", datatype=DataType.STRING),
                DatasetField(name="amount", datatype=DataType.FLOAT),
                DatasetField(name="created_at", datatype=DataType.DATETIME),
                DatasetField(name="shipped_at", datatype=DataType.DATETIME)],
        aggregations=[Aggregation(name="total", expression="SUM({value})")],
    )


@contextlib.asynccontextmanager
async def orders_engine(backend: str) -> AsyncGenerator[SlayerQueryEngine]:
    async with exec_engine(backend, tables=[ORDERS], datasets=[orders_dataset()]) as engine:
        yield engine
