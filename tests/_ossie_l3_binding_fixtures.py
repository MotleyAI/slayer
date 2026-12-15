"""Shared queries, datasets and accessors for the strict binding's result bindings, declines and positional runs."""

from __future__ import annotations

import contextlib
import sqlite3
from collections.abc import AsyncGenerator, Callable, Sequence
from pathlib import Path
from typing import Any

import httpx
import pytest
from fastapi.testclient import TestClient

from slayer.core.enums import DataType
from slayer.core.format import NumberFormat, NumberFormatType
from slayer.core.models import DatasetField, DatasetMetric, DatasetRelationship, DatasourceConfig, SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.storage.base import StorageBackend
from tests._dev2217_fixtures import DS, fixture_texts, load_sql
from tests._dev2243_fixtures import dataset, document_text, field, make_storage, store_document
from tests._engine_helpers import owned_query_engine

SQL_BINDING = "sql"
JSON_BINDING = "json"
#: Two metrics of one declared name on two datasets (upstream's ``a27``).
SAME_NAME: dict[str, Any] = {"dimensions": ["customers.region"],
                             "metrics": ["orders.total_amount", "returns.total_amount"]}
SAME_NAME_ROWS = [("EAST", 350.0, 25.0), ("NORTH", None, 10.0), ("WEST", 300.0, None)]

#: A dataset and field whose declared names are not regular identifiers.
QUOTED_SQL = """
CREATE TABLE order_lines (line_id VARCHAR PRIMARY KEY, amount INTEGER);
INSERT INTO order_lines VALUES ('L1', 10), ('L2', 20);
"""
QUOTED = document_text(name="lines", datasets=[
    dataset("Order Lines", source="order_lines", primary_key=["line id"],
            fields=[field("line id", "line_id"), field("amount", datatype="Integer")],
            metrics=[{"name": "total", "datatype": "Integer", "expression": {"sql": "SUM(amount)"}}]),
])

#: Two metrics whose formats differ: a currency sum and an integer count.
FORMATTED_SQL = """
CREATE TABLE customers (id VARCHAR PRIMARY KEY, region VARCHAR);
INSERT INTO customers VALUES ('C1', 'EAST'), ('C2', 'WEST');
CREATE TABLE orders (id VARCHAR PRIMARY KEY, customer_id VARCHAR, amount INTEGER);
INSERT INTO orders VALUES ('O1', 'C1', 100), ('O2', 'C1', 50), ('O3', 'C2', 7);
"""
FORMATTED = [
    SlayerDataset(name="customers", sql_table="customers", data_source=DS, fields=[
        DatasetField(name="id", datatype=DataType.STRING, primary_key=True),
        DatasetField(name="region", datatype=DataType.STRING, label="Region")]),
    SlayerDataset(name="orders", sql_table="orders", data_source=DS, fields=[
        DatasetField(name="id", datatype=DataType.STRING, primary_key=True),
        DatasetField(name="customer_id", datatype=DataType.STRING),
        DatasetField(name="amount", datatype=DataType.INTEGER,
                     format=NumberFormat(type=NumberFormatType.CURRENCY, precision=2))],
        metrics=[DatasetMetric(name="revenue", expression="sum(amount)", label="Revenue"),
                 DatasetMetric(name="order_count", expression="count(*)", label="Orders")],
        relationships=[DatasetRelationship(to="customers", from_columns=["customer_id"], to_columns=["id"])]),
]
#: Both formatted metrics aliased ``amount``.
TWO_AMOUNTS: dict[str, Any] = {"dimensions": ["customers.region"],
                               "metrics": [{"metric": "orders.revenue", "alias": "amount"},
                                           {"metric": "orders.order_count", "alias": "amount"}]}


#: A dataset-scoped windowed metric SQLite cannot window (``COUNT(DISTINCT …) OVER``), the native error a
#: ``WindowFunctionError``.
WINDOWED_SQL = """
CREATE TABLE orders (id INTEGER PRIMARY KEY, region TEXT, amount INTEGER);
INSERT INTO orders VALUES (1, 'EAST', 10), (2, 'WEST', 20), (3, 'EAST', 30);
"""
WINDOWED = SlayerDataset(name="orders", sql_table="orders", data_source=DS, fields=[
    DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
    DatasetField(name="region", datatype=DataType.STRING),
    DatasetField(name="amount", datatype=DataType.INTEGER)],
    metrics=[DatasetMetric(name="regions_seen", expression="count(distinct region) OVER ()"),
             DatasetMetric(name="total", expression="sum(amount)")])
DECLINED: dict[str, Any] = {"dimensions": ["orders.region"], "metrics": ["orders.regions_seen"]}


@contextlib.asynccontextmanager
async def sqlite_engine(base: Path, *, sql: str, datasets: Sequence[SlayerDataset],
                        database: Path | None = None) -> AsyncGenerator[SlayerQueryEngine]:
    """An executing SQLite engine over ``sql`` (at ``database``, when given, else a fresh file)."""
    path = database or base / f"{DS}.sqlite"
    if database is None:
        connection = sqlite3.connect(path)
        try:
            connection.executescript(sql)
        finally:
            connection.close()
    storage = make_storage("yaml", base)
    async with owned_query_engine(storage=storage, datasources=[
            DatasourceConfig(name=DS, type="sqlite", database=str(path))]) as engine:
        for item in datasets:
            await storage.save_dataset(item, _validate=False)
        yield engine


async def retail_store(base: Path) -> StorageBackend:
    """A YAML store under ``base`` holding the retail fixture's datasource and document."""
    sql, model = fixture_texts("retail")
    database = base / f"{DS}.duckdb"
    load_sql(sql, database)
    storage = make_storage("yaml", base)
    await storage.save_datasource(DatasourceConfig(name=DS, type="duckdb", database=str(database)))
    await store_document(storage, model, data_source=DS)
    return storage


async def formatted_store(base: Path) -> StorageBackend:
    """A YAML store under ``base`` holding the formatted datasets over DuckDB."""
    database = base / f"{DS}.duckdb"
    load_sql(FORMATTED_SQL, database)
    storage = make_storage("yaml", base)
    await storage.save_datasource(DatasourceConfig(name=DS, type="duckdb", database=str(database)))
    for item in FORMATTED:
        await storage.save_dataset(item)
    return storage


async def declined_store(base: Path) -> StorageBackend:
    """A YAML store under ``base`` holding the windowed dataset over SQLite."""
    database = base / f"{DS}.sqlite"
    database.parent.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(database)
    try:
        connection.executescript(WINDOWED_SQL)
    finally:
        connection.close()
    storage = make_storage("yaml", base)
    await storage.save_datasource(DatasourceConfig(name=DS, type="sqlite", database=str(database)))
    await storage.save_dataset(WINDOWED, _validate=False)
    return storage


def routed(monkeypatch: pytest.MonkeyPatch, app: Any) -> None:
    """Route the remote client's httpx traffic to ``app`` in process."""
    async_client = httpx.AsyncClient
    sync_factory: Callable[..., Any] = lambda *_a, **_k: TestClient(app)  # noqa: E731
    async_factory: Callable[..., Any] = lambda *_a, **_k: async_client(  # noqa: E731
        transport=httpx.ASGITransport(app=app), base_url="http://testserver")
    monkeypatch.setattr(httpx, "Client", sync_factory)
    monkeypatch.setattr(httpx, "AsyncClient", async_factory)


def table_lines(text: str, *, separator: str) -> list[list[str]]:
    """A rendered table's cells per line: markdown (``|``), CLI table (`` | ``) or CSV (``,``); others skipped."""
    out = []
    for line in text.splitlines():
        if separator == "|" and line.startswith("|") and not set(line) <= set("|- "):
            out.append([c.strip() for c in line.strip().strip("|").split("|")])
        elif separator != "|" and line and not line.startswith("#") and separator in line:
            out.append([c.strip() for c in line.split(separator)])
    return out


def json_columns_and_rows(parsed: Any) -> tuple[list[str], list[list[Any]]]:
    """A JSON output's column names and positional rows: ``{"columns", "rows"}``, or rows keyed by name."""
    if isinstance(parsed, dict) and "rows" in parsed:
        return list(parsed["columns"]), [list(r) for r in parsed["rows"]]
    data = parsed["data"] if isinstance(parsed, dict) else parsed
    names = list(data[0]) if data else []
    return names, [[row[n] for n in names] for row in data]


def _plain(value: Any) -> Any:
    if value is None or isinstance(value, (str, bool)):
        return value
    try:
        return float(value)
    except (TypeError, ValueError):
        return value


def positional(response: Any) -> list[tuple[Any, ...]]:
    """The SQL result binding's positional rows, numbers as floats, sorted."""
    return sorted((tuple(_plain(v) for v in row) for row in response.rows), key=repr)


def described(response: Any) -> list[tuple[str, str, str]]:
    """Each result column's name, expression and SQL name, in order."""
    return [(c.name, c.expression, c.sql_name) for c in response.result_columns]


def keyed_by_columns(response: Any) -> bool:
    """Every row is keyed by exactly the column names, in order."""
    return all(list(row) == list(response.columns) for row in response.data)
