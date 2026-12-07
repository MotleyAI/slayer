"""Shared fixtures for the functional time-granularity tests."""
from slayer.storage.sqlite_conn import transaction
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Any

from slayer.core.enums import DataType
from slayer.core.models import DatasetField, DatasourceConfig, DatasetRelationship, SlayerDataset
from slayer.core.query import SlayerQuery, TimeDimension
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.storage.yaml_storage import YAMLStorage
from tests._engine_helpers import seeded_exec_engine


def q(**kw: Any) -> SlayerQuery:
    """Build a ``SlayerQuery``; dict/string field values are coerced by validators (keeps type-checkers off the shorthand)."""
    return SlayerQuery(**kw)


def td(**kw: Any) -> TimeDimension:
    """Build a ``TimeDimension`` from shorthand (string ``field``/``granularity`` coerced by validators)."""
    return TimeDimension(**kw)


def dataset(**kw: Any) -> SlayerDataset:
    """Build a ``SlayerDataset`` from shorthand kwargs (dict fields/aggregations coerced by validators)."""
    return SlayerDataset(**kw)

# Orders span three month buckets across two years so month vs year bucketing
# is observable: 2024-01 -> 10.0, 2024-02 -> 60.0, 2025-03 -> 5.0.
ORDER_ROWS = [
    (1, 100, "paid", "2024-01-15", 10.0),
    (2, 100, "paid", "2024-02-02", 40.0),
    (3, 101, "open", "2024-02-20", 20.0),
    (4, 101, "open", "2025-03-01", 5.0),
]
MONTH_SUMS = {"2024-01-01 00:00:00": 10.0, "2024-02-01 00:00:00": 60.0, "2025-03-01 00:00:00": 5.0}


def datasets() -> list[SlayerDataset]:
    return [SlayerDataset(
        name="customers", sql_table="customers", data_source="test",
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.INTEGER, primary_key=True),
            DatasetField(name="region", expression="region", datatype=DataType.STRING),
            DatasetField(name="created_at", expression="created_at", datatype=DataType.DATETIME),
        ],
    ), SlayerDataset(
        name="orders", sql_table="orders", data_source="test",
        fields=[
            DatasetField(name="id", expression="id", datatype=DataType.INTEGER, primary_key=True),
            DatasetField(name="customer_id", expression="customer_id", datatype=DataType.INTEGER),
            DatasetField(name="status", expression="status", datatype=DataType.STRING),
            DatasetField(name="created_at", expression="created_at", datatype=DataType.DATETIME),
            DatasetField(name="amount", expression="amount", datatype=DataType.FLOAT),
        ],
        relationships=[DatasetRelationship(to="customers", from_columns=["customer_id"], to_columns=["id"])],
    )]


async def save_datasets(storage: YAMLStorage) -> None:
    for model in datasets():
        await storage.save_dataset(model)


def seed_db(db_path: str) -> None:
    with transaction(db_path) as conn:
        conn.executescript(
            """
            CREATE TABLE customers (id INTEGER PRIMARY KEY, region TEXT, created_at TEXT);
            CREATE TABLE orders (id INTEGER PRIMARY KEY, customer_id INTEGER,
                                 status TEXT, created_at TEXT, amount REAL);
            INSERT INTO customers VALUES (100,'West','2023-05-10'),(101,'East','2024-07-20');
            """
        )
        conn.executemany("INSERT INTO orders VALUES (?, ?, ?, ?, ?)", ORDER_ROWS)


async def build_engine(tmp_path) -> SlayerQueryEngine:
    """Dry-run engine over an in-memory datasource."""
    storage = YAMLStorage(base_dir=str(tmp_path / "store"))
    await storage.save_datasource(
        DatasourceConfig(name="test", type="sqlite", database=":memory:")
    )
    await save_datasets(storage)
    return SlayerQueryEngine(storage=storage)


@asynccontextmanager
async def exec_engine() -> AsyncGenerator[SlayerQueryEngine]:
    """Engine over a private copy of the seeded on-disk SQLite database."""
    async with seeded_exec_engine(dialect="sqlite", seed=seed_db, datasets=datasets(), validate=True) as (engine, _):
        yield engine
