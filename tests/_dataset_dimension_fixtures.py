"""The twins seed of queries/dataset-dimensions: two customers alike in every shown column.

``customers`` (pk id): (1, Ann, N), (2, Ann, N), (3, Bob, S).
``orders`` (pk id; id, customer_id, amount, note_id): (1, 1, 10, 1), (2, 1, 20, 1), (3, 2, 5, 2), (4, 3, 7, NULL).
``notes`` (keyless; note_id, body): (1, a), (2, b). ``orders.customers`` and ``orders.notes`` are many-to-one.
"""

from __future__ import annotations

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Any

import pytest

from slayer.core.enums import DataType, RelationshipCardinality
from slayer.core.models import DatasetField, DatasetRelationship, SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine
from tests._engine_helpers import seed_tables, seeded_exec_engine

BACKENDS = ("sqlite", "duckdb")
M2O = RelationshipCardinality.MANY_TO_ONE
INT, S, F = DataType.INTEGER, DataType.STRING, DataType.FLOAT


def twins_seed(db_path: str) -> None:
    seed_tables(db_path, {
        "customers": ("id INTEGER, name VARCHAR, region VARCHAR", [(1, "Ann", "N"), (2, "Ann", "N"), (3, "Bob", "S")]),
        "orders": ("id INTEGER, customer_id INTEGER, amount DOUBLE, note_id INTEGER",
                   [(1, 1, 10.0, 1), (2, 1, 20.0, 1), (3, 2, 5.0, 2), (4, 3, 7.0, None)]),
        "notes": ("note_id INTEGER, body VARCHAR", [(1, "a"), (2, "b")]),
    })


def twins_datasets(*, hidden_key: bool = False) -> list[SlayerDataset]:
    """The seed's datasets; ``hidden_key`` marks ``customers.id`` hidden."""
    return [
        SlayerDataset(name="customers", data_source="test", source="customers", primary_key=["id"],
                      fields=[DatasetField(name="id", datatype=INT, hidden=hidden_key),
                              DatasetField(name="name", datatype=S), DatasetField(name="region", datatype=S)]),
        SlayerDataset(name="orders", data_source="test", source="orders", primary_key=["id"],
                      fields=[DatasetField(name="id", datatype=INT), DatasetField(name="customer_id", datatype=INT),
                              DatasetField(name="amount", datatype=F), DatasetField(name="note_id", datatype=INT)],
                      relationships=[
                          DatasetRelationship(to="customers", from_columns=["customer_id"], to_columns=["id"],
                                              cardinality=M2O),
                          DatasetRelationship(to="notes", from_columns=["note_id"], to_columns=["note_id"],
                                              cardinality=M2O)]),
        SlayerDataset(name="notes", data_source="test", source="notes",
                      fields=[DatasetField(name="note_id", datatype=INT), DatasetField(name="body", datatype=S)]),
    ]


@asynccontextmanager
async def twins_engine(dialect: str, *, hidden_key: bool = False) -> AsyncGenerator[SlayerQueryEngine]:
    """An executing engine over the twins seed."""
    if dialect == "duckdb":
        pytest.importorskip("duckdb")
    async with seeded_exec_engine(dialect=dialect, seed=twins_seed,
                                  datasets=twins_datasets(hidden_key=hidden_key)) as (engine, _db):
        yield engine


#: The query of "Rows alike in every shown column stay apart".
TWINS: dict[str, Any] = {"population": "orders", "dimensions": ["orders.customers.*", "orders.customers.name"],
                         "metrics": ["sum(orders.amount)"]}
#: Its rows, in default order.
TWIN_ROWS = [("Ann", 30.0), ("Ann", 5.0), ("Bob", 7.0)]
