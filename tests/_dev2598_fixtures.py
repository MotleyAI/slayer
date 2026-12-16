"""Fixtures for the one-namer tests: ``orders → customers → regions``, the last edge named ``hr``.

``orders`` (id, customer_id, region, city, status, amount, created_at, shipped_at):
   1 1 North A ok  45 2024-01-05 2024-01-07
   2 1 North B ok  20 2024-01-15 -
   3 2 North B new 20 2024-02-10 2024-02-12
   4 2 North B ok  20 2024-02-20 2024-03-02
   5 3 South C new 25 2024-01-25 -
   6 3 South C ok  25 2024-03-01 2024-03-03
   7 3 South D ok  60 2024-03-15 2024-03-16
``customers`` (id, name, region_id): 1 ann 1 · 2 bob 1 · 3 cat 2. ``regions`` (id, name, population): 1 north 100 · 2 south 200.

sum(amount): North 105, South 110; ok 170, new 45. sum(amount - 1) * 2: North 202, South 214.
"""

from __future__ import annotations

import hashlib
import re
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

import pytest

from slayer.core.enums import DataType, RelationshipCardinality
from slayer.core.models import Aggregation, AggregationParam, DatasetField, DatasetMetric, DatasetRelationship, SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine
from tests._engine_helpers import seed_tables, seeded_exec_engine

BACKENDS = ("sqlite", "duckdb")
M2O = RelationshipCardinality.MANY_TO_ONE

ORDERS_ROWS = [
    (1, 1, "North", "A", "ok", 45.0, "2024-01-05", "2024-01-07"),
    (2, 1, "North", "B", "ok", 20.0, "2024-01-15", None),
    (3, 2, "North", "B", "new", 20.0, "2024-02-10", "2024-02-12"),
    (4, 2, "North", "B", "ok", 20.0, "2024-02-20", "2024-03-02"),
    (5, 3, "South", "C", "new", 25.0, "2024-01-25", None),
    (6, 3, "South", "C", "ok", 25.0, "2024-03-01", "2024-03-03"),
    (7, 3, "South", "D", "ok", 60.0, "2024-03-15", "2024-03-16"),
]
CUSTOMERS_ROWS = [(1, "ann", 1), (2, "bob", 1), (3, "cat", 2)]
REGIONS_ROWS = [(1, "north", 100), (2, "south", 200)]


def orders_dataset() -> SlayerDataset:
    return SlayerDataset(
        name="orders", data_source="test", sql_table="orders", default_time_dimension="created_at",
        fields=[
            DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
            DatasetField(name="customer_id", datatype=DataType.INTEGER),
            DatasetField(name="region", datatype=DataType.STRING),
            DatasetField(name="city", datatype=DataType.STRING),
            DatasetField(name="status", datatype=DataType.STRING),
            DatasetField(name="amount", datatype=DataType.FLOAT),
            DatasetField(name="created_at", datatype=DataType.DATETIME),
            DatasetField(name="shipped_at", datatype=DataType.DATETIME),
        ],
        metrics=[
            DatasetMetric(name="rev", expression="sum(amount)"),
            DatasetMetric(name="grp", expression="status"),
            DatasetMetric(name="wt", expression="id"),
        ],
        aggregations=[Aggregation(name="wsum", expression="SUM({value} * {weight})",
                                  params=[AggregationParam(name="weight", sql="id")])],
        relationships=[DatasetRelationship(to="customers", from_columns=["customer_id"], to_columns=["id"],
                                           cardinality=M2O)],
    )


def customers_dataset() -> SlayerDataset:
    return SlayerDataset(
        name="customers", data_source="test", sql_table="customers",
        fields=[
            DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
            DatasetField(name="name", datatype=DataType.STRING),
            DatasetField(name="region_id", datatype=DataType.INTEGER),
        ],
        metrics=[DatasetMetric(name="ncust", expression="count(*)")],
        relationships=[DatasetRelationship(to="regions", name="hr", from_columns=["region_id"], to_columns=["id"],
                                           cardinality=M2O)],
    )


def regions_dataset() -> SlayerDataset:
    return SlayerDataset(
        name="regions", data_source="test", sql_table="regions",
        fields=[
            DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
            DatasetField(name="name", datatype=DataType.STRING),
            DatasetField(name="population", datatype=DataType.INTEGER),
        ],
    )


def datasets() -> list[SlayerDataset]:
    return [orders_dataset(), customers_dataset(), regions_dataset()]


def datasets_by_name() -> dict[str, SlayerDataset]:
    return {d.name: d for d in datasets()}


def _seed(db_path: str) -> None:
    ts = "TIMESTAMP" if db_path.endswith(".duckdb") else "TEXT"
    seed_tables(db_path, {
        "orders": (f"id INTEGER, customer_id INTEGER, region VARCHAR, city VARCHAR, status VARCHAR, amount DOUBLE, "
                   f"created_at {ts}, shipped_at {ts}", ORDERS_ROWS),
        "customers": ("id INTEGER, name VARCHAR, region_id INTEGER", CUSTOMERS_ROWS),
        "regions": ("id INTEGER, name VARCHAR, population INTEGER", REGIONS_ROWS),
    })


@asynccontextmanager
async def namer_engine(dialect: str) -> AsyncGenerator[SlayerQueryEngine]:
    if dialect == "duckdb":
        pytest.importorskip("duckdb")
    async with seeded_exec_engine(dialect=dialect, seed=_seed, datasets=datasets()) as (engine, _db):
        yield engine


def folded(name: str) -> str:
    """``name`` as emitted: over 48 characters, ``<head28>_<sha256 of name, 8 hex>_<tail8>``, no ``__`` at a join."""
    if len(name) <= 48:
        return name
    digest = hashlib.sha256(name.encode("utf-8")).hexdigest()[:8]
    return f"{name[:28].rstrip('_')}_{digest}_{name[-8:].lstrip('_')}"


_HASH = re.compile(r"_[0-9a-f]{8}_")


def hash_count(name: str) -> int:
    return len(_HASH.findall(name))
