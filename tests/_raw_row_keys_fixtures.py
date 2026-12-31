"""A shop for the keys of a stage that does not group, on SQLite and DuckDB.

Physical tables::

    cells         (month, region, target)       primary key [month, region], both NOT NULL
    sales         (id, month, region, amount)   primary key [id]
    orders        (id, customer_id, amount)     primary key [id]; order 4 has no line
    lines         (id, order_id, qty)           primary key [id]
    customers     (id, tier, region)            primary key [id]; customers 4 and 5 have no order
    customers_dup the same rows, customer 1 twice (north and south)
    people        (id, email, phone, city)      primary key [id]; unique [email] (not_null), unique [phone]
    accounts      (email, plan)                 primary key [email]
    profiles      (customer_id, bio)            primary key [customer_id]; customers 4 and 5 have none
    events        (ts, kind)                    primary key [ts], a UTC timestamp
    days          (day, kind)                   primary key [day], a date
    notes         (body)                        no key

Stored edges: ``orders → customers``, ``profiles → customers`` and ``people → accounts`` (each many_to_one).
"""

from __future__ import annotations

import datetime
from collections.abc import AsyncGenerator, Sequence
from contextlib import asynccontextmanager
from typing import Any

import pytest

from slayer.core.enums import DataType, JoinType, RelationshipCardinality
from slayer.core.errors import DatasetKeyError
from slayer.core.models import DatasetField, DatasetRelationship, SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from slayer.engine.slayer_sql import dataset_input
from tests._deprecated_input_helpers import errors_in
from tests._engine_helpers import seed_tables, seeded_exec_engine

DS = "test"
BACKENDS = ["sqlite", "duckdb"]
JAN, FEB = datetime.date(2026, 1, 1), datetime.date(2026, 2, 1)

_TABLES: dict[str, tuple[str, list[tuple[Any, ...]]]] = {
    "cells": ("month DATE NOT NULL, region VARCHAR NOT NULL, target DOUBLE, PRIMARY KEY (month, region)", [
        ("2026-01-01", "north", 10.0), ("2026-01-01", "south", 20.0), ("2026-02-01", "north", 30.0)]),
    "sales": ("id BIGINT PRIMARY KEY, month DATE, region VARCHAR, amount DOUBLE", [
        (1, "2026-01-01", "north", 5.0), (2, "2026-01-01", "north", 7.0), (3, "2026-02-01", "north", 1.0)]),
    "orders": ("id INTEGER, customer_id INTEGER, amount DOUBLE", [
        (1, 1, 10.0), (2, 1, 20.0), (3, 2, 30.0), (4, 3, 5.0)]),
    "lines": ("id INTEGER, order_id INTEGER, qty INTEGER", [(1, 1, 2), (2, 1, 3), (3, 2, 1), (4, 3, 4)]),
    "customers": ("id INTEGER, tier VARCHAR, region VARCHAR", [
        (1, "gold", "north"), (2, "silver", "south"), (3, "gold", "north"), (4, "bronze", "east"),
        (5, "silver", "south")]),
    "customers_dup": ("id INTEGER, tier VARCHAR, region VARCHAR", [
        (1, "gold", "north"), (1, "gold", "south"), (2, "silver", "south"), (3, "gold", "north"),
        (4, "bronze", "east"), (5, "silver", "south")]),
    "people": ("id INTEGER, email VARCHAR, phone VARCHAR, city VARCHAR", [
        (1, "a@x", "111", "Oslo"), (2, "b@x", "222", "Bern"), (3, "c@x", None, "Oslo")]),
    "accounts": ("email VARCHAR, plan VARCHAR", [("a@x", "pro"), ("b@x", "free"), ("c@x", "pro")]),
    "profiles": ("customer_id INTEGER, bio VARCHAR", [(1, "a"), (2, "b"), (3, "c")]),
    "events": ("ts TIMESTAMP, kind VARCHAR", [("2026-01-01 00:30:00", "a"), ("2026-01-01 01:30:00", "b")]),
    "days": ("day DATE, kind VARCHAR", [("2026-01-01", "a"), ("2026-01-02", "b")]),
    "notes": ("body VARCHAR", [("x",), ("x",)]),
}

#: The issue's statement: ``cells`` left-joined to a stage grouping ``sales`` on the cell's key.
CELL_TOTALS = """
WITH totals AS (
  SELECT s.month, s.region, SUM(s.amount) AS amount FROM sales s GROUP BY 1, 2
)
SELECT c.month AS month, c.region AS region, c.target AS target, coalesce(t.amount, 0) AS amount
FROM cells c
LEFT JOIN totals t ON t.month = c.month AND t.region = c.region
"""
#: A projection of ``cells``.
PLAIN = "SELECT c.month AS month, c.region AS region, c.target AS target FROM cells c"
#: ``CELL_TOTALS``'s rows: one per cell, ``amount`` 12, 0 and 1.
CELL_TOTAL_ROWS = [(JAN, "north", 10.0, 12.0), (JAN, "south", 20.0, 0.0), (FEB, "north", 30.0, 1.0)]
#: ``orders`` left-joined to ``lines``; order 4 has no line.
ORDER_LINES = ("SELECT o.id AS order_id, l.id AS line_id, l.qty AS qty "
               "FROM orders o LEFT JOIN lines l ON l.order_id = o.id")


def _sqlite_ddl(columns: str) -> str:
    return columns.replace("TIMESTAMP", "TEXT").replace("DATE ", "TEXT ").replace("DATE,", "TEXT,")


def seed_sqlite(db_path: str) -> None:
    seed_tables(db_path, {n: (_sqlite_ddl(c), rows) for n, (c, rows) in _TABLES.items()})


def seed_duckdb(db_path: str) -> None:
    seed_tables(db_path, _TABLES)


def _f(name: str, datatype: DataType, **extra: Any) -> DatasetField:
    return DatasetField(name=name, datatype=datatype, **extra)


def _to_one(target: str, pairs: Sequence[tuple[str, str]]) -> DatasetRelationship:
    return DatasetRelationship(to=target, from_columns=[a for a, _ in pairs], to_columns=[b for _, b in pairs],
                               join_type=JoinType.LEFT, cardinality=RelationshipCardinality.MANY_TO_ONE)


def customers(*, source: str = "customers", enforced: bool = False) -> SlayerDataset:
    return SlayerDataset(
        name="customers", source=source, data_source=DS, primary_key=["id"],
        enforced_keys=[["id"]] if enforced else [],
        fields=[_f("id", DataType.INTEGER), _f("tier", DataType.STRING), _f("region", DataType.STRING)])


def base_datasets() -> list[SlayerDataset]:
    i, s, f = DataType.INTEGER, DataType.STRING, DataType.FLOAT
    return [
        SlayerDataset(name="cells", source="cells", data_source=DS, primary_key=["month", "region"], fields=[
            _f("month", DataType.DATE, not_null=True), _f("region", s, not_null=True), _f("target", f)]),
        SlayerDataset(name="sales", source="sales", data_source=DS, primary_key=["id"], fields=[
            _f("id", i), _f("month", DataType.DATE), _f("region", s), _f("amount", f)]),
        SlayerDataset(name="orders", source="orders", data_source=DS, primary_key=["id"],
                      fields=[_f("id", i), _f("customer_id", i), _f("amount", f)],
                      relationships=[_to_one("customers", [("customer_id", "id")])]),
        SlayerDataset(name="lines", source="lines", data_source=DS, primary_key=["id"],
                      fields=[_f("id", i), _f("order_id", i), _f("qty", i)]),
        customers(),
        SlayerDataset(name="people", source="people", data_source=DS, primary_key=["id"],
                      unique_keys=[["email"], ["phone"]],
                      fields=[_f("id", i), _f("email", s, not_null=True), _f("phone", s), _f("city", s)],
                      relationships=[_to_one("accounts", [("email", "email")])]),
        SlayerDataset(name="accounts", source="accounts", data_source=DS, primary_key=["email"],
                      fields=[_f("email", s), _f("plan", s)]),
        SlayerDataset(name="profiles", source="profiles", data_source=DS, primary_key=["customer_id"],
                      fields=[_f("customer_id", i), _f("bio", s)],
                      relationships=[_to_one("customers", [("customer_id", "id")])]),
        SlayerDataset(name="events", source="events", data_source=DS, primary_key=["ts"],
                      fields=[_f("ts", DataType.DATETIME, time_zone="UTC"), _f("kind", s)]),
        SlayerDataset(name="days", source="days", data_source=DS, primary_key=["day"],
                      fields=[_f("day", DataType.DATE), _f("kind", s)]),
        SlayerDataset(name="notes", source="notes", data_source=DS, fields=[_f("body", s)]),
    ]


def with_datasets(*replacements: SlayerDataset) -> list[SlayerDataset]:
    """``base_datasets()`` with same-named datasets replaced."""
    by_name = {d.name: d for d in replacements}
    return [by_name.pop(d.name, d) for d in base_datasets()] + list(by_name.values())


@asynccontextmanager
async def keys_engine(backend: str, datasets: list[SlayerDataset] | None = None,
                      ) -> AsyncGenerator[SlayerQueryEngine]:
    if backend == "duckdb":
        pytest.importorskip("duckdb")
    async with seeded_exec_engine(dialect=backend, seed=seed_duckdb if backend == "duckdb" else seed_sqlite,
                                  datasets=datasets if datasets is not None else base_datasets(),
                                  datasource=DS) as (engine, _db):
        yield engine


async def save_statement(engine: SlayerQueryEngine, name: str, statement: str, *, data_source: str = DS,
                         **attributes: Any) -> SlayerDataset:
    """Save ``statement`` as the query-backed dataset ``name``; the dataset storage then holds."""
    data = await dataset_input(engine, {"name": name, "data_source": data_source, "source_statement": statement,
                                        **attributes})
    await engine.save_dataset(SlayerDataset.model_validate(data))
    stored = await engine.storage.get_dataset(name, data_source=data_source)
    assert stored is not None
    return stored


async def save_query(engine: SlayerQueryEngine, name: str, query: Any, **attributes: Any) -> SlayerDataset:
    """Save the native ``query`` (one stage or a list) as the query-backed dataset ``name``; the stored dataset."""
    created = await engine.create_dataset_from_query(query, name, attributes=attributes or None)
    stored = await engine.storage.get_dataset(name, data_source=created.data_source)
    assert stored is not None
    return stored


async def key_refusal(engine: SlayerQueryEngine, name: str, statement: str, **attributes: Any) -> DatasetKeyError:
    """The ``DatasetKeyError`` saving ``statement`` as ``name`` with ``attributes`` raises; nothing is stored."""
    with pytest.raises(Exception) as caught:  # noqa: PT011 — asserted typed below
        await save_statement(engine, name, statement, **attributes)
    assert await engine.storage.get_dataset(name, data_source=DS) is None
    [error] = [e for e in errors_in(caught.value) if isinstance(e, DatasetKeyError)]
    return error


def keys_of(dataset: SlayerDataset) -> tuple[list[str], set[frozenset[str]]]:
    """``dataset``'s primary key and its unique keys, each as a set of members."""
    return list(dataset.primary_key), {frozenset(k) for k in dataset.unique_keys}


def warning_kinds(response: SlayerResponse) -> set[str]:
    return {getattr(w, "kind", "") for w in response.warnings or []} - {"deprecated_input"}


def composite(name: str, row_definition: dict[str, Any], fields: Sequence[dict[str, Any]] = ()) -> SlayerDataset:
    return SlayerDataset.model_validate({"name": name, "data_source": DS, "composite": row_definition,
                                         "fields": list(fields)})
