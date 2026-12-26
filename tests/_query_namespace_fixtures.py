"""A TPC-H-shaped seed for one query namespace and dataset partition keys.

``orders`` (id, status, amount, quantity, ordered_at, shipped_at, note_id, amount_sum):
   1 ok   45 3 2023-11-05 2023-11-07 1  1
   2 ok   20 1 2024-01-10 2024-01-12 1  1
   3 new  20 2 2024-01-20 NULL       2 -1
   4 ok   20 5 2024-02-20 2024-03-02 2 -1
   5 new  25 4 2024-03-25 NULL       - -1
   6 ok   25 2 2025-01-15 2025-01-16 3 -1
   7 ok   60 6 2025-02-15 2025-02-28 3 -1
``notes`` (keyless): 1 a, 2 b, 3 c. ``returns``: (1, order 1, 5), (2, order 4, 10).
``part`` (pk part_key): 1 M1, 2 M1, 3 M2. ``partsupp`` (pk part_key, supp_key; supply_cost):
(1,10) 5, (1,11) 7, (2,10) 3, (2,12) 4, (3,11) 9, (3,12) 8.
``lineitem`` (id, order_id, part_key, supp_key, quantity, extended_price, discount, ship_mode):
   1 1 1 10 5 100 0.1  AIR     5 4 3 12 4 80 0.25 AIR
   2 1 2 10 3  50 0    AIR     6 6 2 12 1 10 0    SHIP
   3 2 1 11 7  70 0    SHIP    7 7 1 10 6 60 0    AIR
   4 3 3 11 2  40 0.5  SHIP
"""

from __future__ import annotations

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Any

import pytest

from slayer.core import errors
from slayer.core.enums import DataType, RelationshipCardinality
from slayer.core.models import DatasetField, DatasetMetric, DatasetRelationship, SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine
from tests._engine_helpers import seed_tables, seeded_exec_engine

BACKENDS = ("sqlite", "duckdb")
M2O = RelationshipCardinality.MANY_TO_ONE

ORDERS_ROWS = [
    (1, "ok", 45.0, 3, "2023-11-05", "2023-11-07", 1, 1.0),
    (2, "ok", 20.0, 1, "2024-01-10", "2024-01-12", 1, 1.0),
    (3, "new", 20.0, 2, "2024-01-20", None, 2, -1.0),
    (4, "ok", 20.0, 5, "2024-02-20", "2024-03-02", 2, -1.0),
    (5, "new", 25.0, 4, "2024-03-25", None, None, -1.0),
    (6, "ok", 25.0, 2, "2025-01-15", "2025-01-16", 3, -1.0),
    (7, "ok", 60.0, 6, "2025-02-15", "2025-02-28", 3, -1.0),
]
LINEITEM_ROWS = [
    (1, 1, 1, 10, 5, 100.0, 0.1, "AIR"),
    (2, 1, 2, 10, 3, 50.0, 0.0, "AIR"),
    (3, 2, 1, 11, 7, 70.0, 0.0, "SHIP"),
    (4, 3, 3, 11, 2, 40.0, 0.5, "SHIP"),
    (5, 4, 3, 12, 4, 80.0, 0.25, "AIR"),
    (6, 6, 2, 12, 1, 10.0, 0.0, "SHIP"),
    (7, 7, 1, 10, 6, 60.0, 0.0, "AIR"),
]


def _seed(db_path: str) -> None:
    ts = "TIMESTAMP" if db_path.endswith(".duckdb") else "TEXT"
    seed_tables(db_path, {
        "orders": (f"id INTEGER, status VARCHAR, amount DOUBLE, quantity INTEGER, ordered_at {ts}, shipped_at {ts}, "
                   "note_id INTEGER, amount_sum DOUBLE", ORDERS_ROWS),
        "notes": ("note_id INTEGER, body VARCHAR", [(1, "a"), (2, "b"), (3, "c")]),
        "returns": ("id INTEGER, order_id INTEGER, amount DOUBLE", [(1, 1, 5.0), (2, 4, 10.0)]),
        "part": ("part_key INTEGER, manufacturer VARCHAR, name VARCHAR", [(1, "M1", "p1"), (2, "M1", "p2"),
                                                                          (3, "M2", "p3")]),
        "partsupp": ("part_key INTEGER, supp_key INTEGER, supply_cost DOUBLE",
                     [(1, 10, 5.0), (1, 11, 7.0), (2, 10, 3.0), (2, 12, 4.0), (3, 11, 9.0), (3, 12, 8.0)]),
        "lineitem": ("id INTEGER, order_id INTEGER, part_key INTEGER, supp_key INTEGER, quantity INTEGER, "
                     "extended_price DOUBLE, discount DOUBLE, ship_mode VARCHAR", LINEITEM_ROWS),
    })


def _f(name: str, datatype: DataType) -> DatasetField:
    return DatasetField(name=name, datatype=datatype)


def _rel(to: str, cols: list[str], to_cols: list[str] | None = None) -> DatasetRelationship:
    return DatasetRelationship(to=to, name=to, from_columns=cols, to_columns=to_cols or cols, cardinality=M2O)


S, INT, F, T = DataType.STRING, DataType.INTEGER, DataType.FLOAT, DataType.DATETIME


def datasets(*, orders_amount_sum_field: bool = False, orders_short_form_metrics: bool = False,
             notes_unique_key: bool = False) -> list[SlayerDataset]:
    """The seed's datasets; ``orders_amount_sum_field`` declares the ``orders.amount_sum`` column as a field,
    ``orders_short_form_metrics`` metrics named like derived keys: ``amount_sum`` (a count) and ``_count`` (a sum),
    ``notes_unique_key`` the unique key ``note_id`` on ``notes``."""
    orders_fields = [_f("id", INT), _f("status", S), _f("amount", F), _f("quantity", INT), _f("ordered_at", T),
                     _f("shipped_at", T), _f("note_id", INT)]
    if orders_amount_sum_field:
        orders_fields.append(_f("amount_sum", F))
    return [
        SlayerDataset(name="orders", data_source="test", source="orders", default_time_dimension="ordered_at",
                      primary_key=["id"], fields=orders_fields, relationships=[_rel("notes", ["note_id"])],
                      metrics=[DatasetMetric(name="total_revenue", expression="sum(amount)"),
                               *([DatasetMetric(name="amount_sum", expression="count(*)"),
                                  DatasetMetric(name="_count", expression="sum(amount)")]
                                 if orders_short_form_metrics else [])]),
        SlayerDataset(name="notes", data_source="test", source="notes",
                      unique_keys=[["note_id"]] if notes_unique_key else [],
                      fields=[_f("note_id", INT), _f("body", S)]),
        SlayerDataset(name="returns", data_source="test", source="returns", primary_key=["id"],
                      fields=[_f("id", INT), _f("order_id", INT), _f("amount", F)],
                      relationships=[_rel("orders", ["order_id"], ["id"])]),
        SlayerDataset(name="part", data_source="test", source="part", primary_key=["part_key"],
                      fields=[_f("part_key", INT), _f("manufacturer", S), _f("name", S)]),
        SlayerDataset(name="partsupp", data_source="test", source="partsupp", primary_key=["part_key", "supp_key"],
                      fields=[_f("part_key", INT), _f("supp_key", INT), _f("supply_cost", F)],
                      relationships=[_rel("part", ["part_key"])]),
        SlayerDataset(name="lineitem", data_source="test", source="lineitem", primary_key=["id"],
                      fields=[_f("id", INT), _f("order_id", INT), _f("part_key", INT), _f("supp_key", INT),
                              _f("quantity", INT), _f("extended_price", F), _f("discount", F), _f("ship_mode", S)],
                      relationships=[_rel("orders", ["order_id"], ["id"]), _rel("part", ["part_key"]),
                                     _rel("partsupp", ["part_key", "supp_key"])],
                      metrics=[DatasetMetric(name="revenue", expression="sum(extended_price * (1 - discount))")]),
    ]


@asynccontextmanager
async def tpch_engine(dialect: str, *, orders_amount_sum_field: bool = False, orders_short_form_metrics: bool = False,
                      notes_unique_key: bool = False) -> AsyncGenerator[SlayerQueryEngine]:
    """An executing engine over the seed."""
    if dialect == "duckdb":
        pytest.importorskip("duckdb")
    async with seeded_exec_engine(dialect=dialect, seed=_seed,
                                  datasets=datasets(orders_amount_sum_field=orders_amount_sum_field,
                                                    orders_short_form_metrics=orders_short_form_metrics,
                                                    notes_unique_key=notes_unique_key)) as (engine, _db):
        yield engine


def m(expression: str, alias: str) -> dict[str, str]:
    return {"metric": expression, "alias": alias}


def error(name: str) -> type[Exception]:
    """A typed error of ``slayer.core.errors``, looked up when the test runs."""
    return getattr(errors, name)


def rule_warnings(resp: Any, rule_id: str) -> list[Any]:
    return [w for w in (resp.warnings or []) if getattr(w, "rule_id", None) == rule_id]
