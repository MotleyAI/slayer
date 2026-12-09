"""Small DuckDB-backed stores the Postgres-wire tests serve: ``jaffle`` (orders, customers) and ``hr`` (employees)."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Sequence
from pathlib import Path

import duckdb

from slayer.core.models import DatasourceConfig
from slayer.storage.yaml_storage import YAMLStorage
from tests._dev2172_fixtures import FacadeStore
from tests._engine_helpers import owned_query_engine

JAFFLE = "jaffle"
HR = "hr"

#: Order 2 has an empty status; order 3's status holds a quote.
JAFFLE_STATEMENTS = (
    "CREATE TABLE orders (id INTEGER PRIMARY KEY, revenue DOUBLE, status VARCHAR, ordered_at TIMESTAMP, "
    "order_date DATE, is_paid BOOLEAN)",
    "INSERT INTO orders VALUES (1, 100.0, 'completed', '2000-01-01 00:00:01', '2000-01-02', TRUE), "
    "(2, 50.0, '', '2024-03-01 10:00:00', '2024-03-01', FALSE), "
    "(3, 7.5, 'O''Brien', '2024-03-02 11:30:00', '2024-03-02', TRUE)",
    "CREATE TABLE customers (id INTEGER PRIMARY KEY, name VARCHAR)",
    "INSERT INTO customers VALUES (1, 'Ann'), (2, '')",
)
HR_STATEMENTS = (
    "CREATE TABLE employees (id INTEGER PRIMARY KEY, name VARCHAR)",
    "INSERT INTO employees VALUES (7, 'Eve')",
)


def _seed(path: Path, statements: Sequence[str]) -> None:
    with contextlib.closing(duckdb.connect(str(path))) as connection:
        for statement in statements:
            connection.execute(statement)


async def _ingest(storage: YAMLStorage, datasource: DatasourceConfig) -> None:
    await storage.save_datasource(datasource)
    async with owned_query_engine(storage=storage) as ingester:
        for dataset in await ingester.ingest(datasource):
            await storage.save_dataset(dataset)


def build_store(base: Path, *, hr: bool = False, hr_schema: str | None = None, jaffle: bool = True) -> FacadeStore:
    """A store holding ``jaffle`` and, when asked, ``hr`` (advertised before under ``hr_schema``)."""
    base.mkdir(parents=True, exist_ok=True)
    storage = YAMLStorage(base_dir=str(base / "store"))
    sources = []
    if jaffle:
        _seed(base / "jaffle.duckdb", JAFFLE_STATEMENTS)
        sources.append(DatasourceConfig(name=JAFFLE, type="duckdb", database=str(base / "jaffle.duckdb")))
    if hr:
        _seed(base / "hr.duckdb", HR_STATEMENTS)
        sources.append(DatasourceConfig(name=HR, type="duckdb", database=str(base / "hr.duckdb"),
                                        postgres_schema=hr_schema))

    async def build() -> None:
        for source in sources:
            await _ingest(storage, source)

    asyncio.run(build())
    return FacadeStore(storage=storage, datasource=sources[0])
