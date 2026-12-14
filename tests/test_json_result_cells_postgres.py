"""A Postgres JSON-typed result cell is the server's JSON text through every driver, sync and async
(spec: results/value-encoding)."""

from __future__ import annotations

import asyncio
from collections.abc import Iterator
from typing import Any

import pytest
from pytest_postgresql import factories
from sqlalchemy.engine import make_url

from slayer.core.format import JsonText
from slayer.core.models import DatasourceConfig
from slayer.database import engine_factory
from slayer.database.client import SlayerSQLClient
from tests._pg_helpers import pg_database

postgresql_proc = factories.postgresql_proc(port=None, postgres_options="-c unix_socket_directories=")

_SQL = (
    "SELECT '{\"a\":1}'::json AS j, '{\"a\":1}'::jsonb AS b, 'null'::json AS jn, 'null'::jsonb AS bn, "
    "NULL::json AS js, NULL::jsonb AS bs, '\"abc\"'::json AS jstr, '\"abc\"'::jsonb AS bstr, "
    "'12345678901234567890.12'::json AS jnum, '12345678901234567890.12'::jsonb AS bnum, "
    "ARRAY['{\"b\":2}'::json, 'null'::json, NULL] AS ja, ARRAY['{\"b\":2}'::jsonb, 'null'::jsonb, NULL] AS ba"
)
#: Column → the server's JSON text (``jsonb`` is stored normalised); ``None``: SQL NULL.
_TEXTS: dict[str, str | None] = {
    "j": '{"a":1}', "b": '{"a": 1}', "jn": "null", "bn": "null", "js": None, "bs": None,
    "jstr": '"abc"', "bstr": '"abc"', "jnum": "12345678901234567890.12", "bnum": "12345678901234567890.12",
}
_LISTS: dict[str, list[str | None]] = {"ja": ['{"b":2}', "null", None], "ba": ['{"b": 2}', "null", None]}


@pytest.fixture(scope="module")
def pg_base(postgresql_proc: Any) -> Iterator[DatasourceConfig]:
    with pg_database(postgresql_proc, statements=[], name="json_cells") as ds:
        yield ds


def _with_driver(base: DatasourceConfig, driver: str) -> DatasourceConfig:
    url = make_url(base.get_connection_string()).set(drivername=f"postgresql+{driver}")
    return base.model_copy(update={"name": f"json_{driver}",
                                   "connection_string": url.render_as_string(hide_password=False)})


def _assert_row(row: dict[str, Any]) -> None:
    for name, text in _TEXTS.items():
        if text is None:
            assert row[name] is None, name
        else:
            assert isinstance(row[name], JsonText), (name, type(row[name]), row[name])
            assert row[name] == text, name
    for name, texts in _LISTS.items():
        assert isinstance(row[name], list), (name, row[name])
        assert row[name] == texts, name
        assert all(isinstance(e, JsonText) for e in row[name] if e is not None), name


@pytest.mark.parametrize("driver", ["psycopg", "psycopg2", "pg8000"])
def test_sync_drivers(pg_base: DatasourceConfig, driver: str) -> None:
    ds = _with_driver(pg_base, driver)
    client = SlayerSQLClient(ds)
    try:
        (row,) = client.execute_sync(_SQL).rows
    finally:
        client.close()
        engine_factory.invalidate_engine(ds)
    _assert_row(row)


@pytest.mark.parametrize("driver", ["psycopg", "asyncpg"])
def test_async_drivers(pg_base: DatasourceConfig, driver: str) -> None:
    ds = _with_driver(pg_base, driver)
    client = SlayerSQLClient(ds)

    async def run() -> dict[str, Any]:
        try:
            (row,) = (await client.execute(_SQL)).rows
            assert client._running_loop_async_engine() is not None
            return row
        finally:
            await client.aclose()

    try:
        row = asyncio.run(run())
    finally:
        client.close()
        engine_factory.invalidate_engine(ds)
    _assert_row(row)


@pytest.mark.parametrize("driver", ["psycopg2", "pg8000"])
def test_sync_only_drivers_through_execute(pg_base: DatasourceConfig, driver: str) -> None:
    ds = _with_driver(pg_base, driver)
    client = SlayerSQLClient(ds)

    async def run() -> dict[str, Any]:
        try:
            (row,) = (await client.execute(_SQL)).rows
            return row
        finally:
            await client.aclose()

    try:
        row = asyncio.run(run())
    finally:
        client.close()
        engine_factory.invalidate_engine(ds)
    _assert_row(row)
