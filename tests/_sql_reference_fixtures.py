"""A seeded DuckDB engine for the SQL flavour's texts and help set: the idiom datasets plus ``order_items``.

``regions``, ``customers`` and ``orders`` are the idiom tables (``tests._mcp_idiom_fixtures``); ``orders`` adds the
saved metric ``revenue`` = ``SUM(amount)``. ``order_items`` (id, order_id, product, qty, tags) relates many-to-one to
``orders``; orders 1 and 4 have two items each, every other order one, so a sum of ``orders.amount`` over a written
join counts 600 against 490. ``tags`` is a list field.
"""

from __future__ import annotations

from collections.abc import AsyncIterator

import pytest

from slayer.core.enums import DataType
from slayer.core.models import DatasetField, DatasetMetric, DatasetRelationship, SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine
from tests._engine_helpers import seeded_exec_engine
from tests._mcp_idiom_fixtures import idiom_datasets, idiom_seed_statements

ORDERS_TOTAL = 490
ORDERS_TOTAL_PER_ITEM = 600
#: (id, order_id, product, qty, tags)
_ITEM_ROWS = [
    (1, 1, "pen", 2, "['office', 'gift']"), (2, 1, "ink", 1, "['office']"), (3, 2, "pad", 1, "[]"),
    (4, 3, "pen", 3, "['gift']"), (5, 4, "pen", 1, "['office']"), (6, 4, "pad", 2, "NULL"),
    (7, 5, "ink", 1, "['office']"), (8, 6, "pen", 4, "['gift']"), (9, 7, "pad", 1, "['office']"),
    (10, 8, "pen", 2, "['office']"), (11, 9, "ink", 1, "[]"), (12, 10, "pad", 5, "['gift']"),
    (13, 11, "pen", 1, "['office']"),
]


def reference_datasets(*, data_source: str = "test") -> list[SlayerDataset]:
    datasets = idiom_datasets(data_source=data_source)
    orders = next(d for d in datasets if d.name == "orders")
    datasets[datasets.index(orders)] = orders.model_copy(
        update={"metrics": [DatasetMetric(name="revenue", expression="SUM(amount)")]})
    return [*datasets, SlayerDataset(
        name="order_items", source="order_items", data_source=data_source,
        fields=[
            DatasetField(name="id", datatype=DataType.INTEGER),
            DatasetField(name="order_id", datatype=DataType.INTEGER),
            DatasetField(name="product", datatype=DataType.STRING),
            DatasetField(name="qty", datatype=DataType.INTEGER),
            DatasetField(name="tags", datatype=DataType.ARRAY, element_type=DataType.STRING),
        ], primary_key=["id"],
        relationships=[DatasetRelationship(to="orders", from_columns=["order_id"], to_columns=["id"])],
    )]


def _seed(db_path: str) -> None:
    duckdb = pytest.importorskip("duckdb")
    items = ", ".join(f"({i}, {o}, '{p}', {q}, {t})" for i, o, p, q, t in _ITEM_ROWS)
    con = duckdb.connect(db_path)
    for stmt in (*idiom_seed_statements(),
                 "CREATE TABLE order_items (id INTEGER PRIMARY KEY, order_id INTEGER, product VARCHAR, qty INTEGER, "
                 "tags VARCHAR[])",
                 f"INSERT INTO order_items VALUES {items}"):
        con.execute(stmt)
    con.close()


async def make_reference_engine() -> AsyncIterator[SlayerQueryEngine]:
    pytest.importorskip("duckdb")
    async with seeded_exec_engine(dialect="duckdb", seed=_seed, datasets=reference_datasets()) as (engine, _):
        yield engine
