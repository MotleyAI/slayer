"""The dotted schema of ``tests._dotted_schema`` on the in-process databases: a DuckDB file whose catalog is
``memory``, and a SQLite database with a file attached as ``"sales.v1"``."""

from __future__ import annotations

from collections.abc import AsyncGenerator, Generator, Sequence
from contextlib import asynccontextmanager, contextmanager
from pathlib import Path
from typing import Any

import duckdb
from pydantic import BaseModel
from sqlalchemy import event

from slayer.core.models import DatasourceConfig
from slayer.database import engine_factory
from slayer.database.client import SlayerSQLClient
from slayer.storage.sqlite_conn import transaction
from tests._dotted_schema import QUOTED, seed_statements

#: The DuckDB catalog of a file named ``memory.duckdb``.
DUCK_CATALOG = "memory"


def run_duck(path: str, statements: Sequence[str]) -> None:
    con = duckdb.connect(path)
    try:
        for statement in statements:
            con.execute(statement)
    finally:
        con.close()


def duck_datasource(directory: Path, *, extra: Sequence[str] = (), seed: bool = True, **kw: Any) -> DatasourceConfig:
    """A DuckDB file (catalog ``memory``) holding ``main.in_main``, the seeded dotted schema and ``extra``."""
    directory.mkdir(parents=True, exist_ok=True)
    path = str(directory / f"{DUCK_CATALOG}.duckdb")
    run_duck(path, ["CREATE TABLE in_main (x INTEGER)", *(seed_statements() if seed else []), *extra])
    return DatasourceConfig(name="ds", type="duckdb", database=path, **kw)


@asynccontextmanager
async def client_for(ds: DatasourceConfig) -> AsyncGenerator[SlayerSQLClient]:
    client = SlayerSQLClient(datasource=ds)
    try:
        yield client
    finally:
        await client.aclose()
        client.close()
        engine_factory.invalidate_engine(ds)


class SqliteAttached(BaseModel):
    datasource: DatasourceConfig
    attached_path: str


def sqlite_attached(directory: Path) -> SqliteAttached:
    """A SQLite database holding ``in_main``, with a seeded file to attach as ``"sales.v1"``."""
    directory.mkdir(parents=True, exist_ok=True)
    main, attached = directory / "main.db", directory / "dotted.db"
    with transaction(str(main)) as conn:
        conn.execute("CREATE TABLE in_main (x INTEGER)")
    with transaction(str(attached)) as conn:
        for statement in seed_statements(schema=None, comment=False):
            conn.execute(statement)
    return SqliteAttached(datasource=DatasourceConfig(name="ds", type="sqlite", database=str(main)),
                          attached_path=str(attached))


@contextmanager
def attaching(db: SqliteAttached) -> Generator[None]:
    """Every connection of ``db``'s factory engine attaches the seeded file as ``"sales.v1"``."""
    engine_factory.invalidate_engine(db.datasource)
    engine = engine_factory.get_engine(db.datasource)

    @event.listens_for(engine, "connect", insert=True)  # before SLayer's query_only
    def _attach(dbapi_conn: Any, _rec: Any) -> None:
        dbapi_conn.execute(f"ATTACH DATABASE '{db.attached_path}' AS {QUOTED}")

    try:
        yield
    finally:
        engine_factory.invalidate_engine(db.datasource)
