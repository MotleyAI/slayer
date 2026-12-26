"""Every statement on a ``motherduck`` datasource runs in a transaction begun read-only (spec: database/execution)."""

from __future__ import annotations

import asyncio
from collections.abc import Iterator
from typing import Any

import pytest

from slayer.core.enums import DataType
from slayer.database import engine_factory
from slayer.database.client import SlayerSQLClient
from slayer.sql import connection_policy
from slayer.sql.dialects import dialect_for_ds_type
from slayer.sql.dialects.base import SET_TRANSACTION_READ_ONLY
from slayer.sql.dialects.reflection import TableLocation
from tests import _motherduck_fake as fake
from tests._motherduck_fake import datasource

SQL = "SELECT 1 AS x"
_TEXT_OID = 25
_BOOL_OID = 16
_COLUMN_ROWS = [("id", "BIGINT", None, False), ("amount", "DECIMAL(18,3)", "the amount", True)]


@pytest.fixture(autouse=True)
def _fresh_engines() -> Iterator[None]:
    engine_factory.reset_cache()
    yield
    engine_factory.reset_cache()


@pytest.fixture
def server(monkeypatch: pytest.MonkeyPatch) -> fake.FakeServer:
    server = fake.install(monkeypatch)
    server.answers(
        "duckdb_columns",
        columns=[("column_name", _TEXT_OID), ("data_type", _TEXT_OID), ("comment", _TEXT_OID),
                 ("is_nullable", _BOOL_OID)],
        rows=_COLUMN_ROWS,
    )
    return server


def _own(server: fake.FakeServer) -> list[fake.Sent]:
    """The client's statements: everything sent but the driver's setup and the connection's ``USE``."""
    return [s for s in server.statements() if not s.sql.strip().upper().startswith("USE ")]


def _assert_all_read_only(sent: list[fake.Sent]) -> None:
    assert sent
    for statement in sent:
        assert statement.in_read_only_transaction, statement.sql
        assert not statement.autocommit, statement.sql


# ---------------------------------------------------------------------------
# Engine arguments
# ---------------------------------------------------------------------------


def test_the_engine_begins_each_transaction_read_only() -> None:
    ds = datasource()
    kwargs = connection_policy.engine_kwargs(
        url=ds.get_connection_string(), dialect=dialect_for_ds_type("motherduck"), datasource=ds,
    )
    kwargs.pop("slayer_dialect")
    assert kwargs == {"plugins": ["slayer_connection_policy"], "execution_options": {"postgresql_readonly": True}}


def test_its_connections_never_run_in_driver_autocommit() -> None:
    assert dialect_for_ds_type("motherduck").transaction_mode == "driver"
    engine = engine_factory.get_engine(datasource())
    options = dict(engine.get_execution_options())
    assert options.get("postgresql_readonly") is True
    assert options.get("isolation_level") != "AUTOCOMMIT"


def test_no_session_statement_makes_it_read_only() -> None:
    """The endpoint refuses ``default_transaction_read_only`` as a startup option."""
    ds = datasource()
    read_only = dialect_for_ds_type("motherduck").read_only_engine_args(
        url=engine_factory.get_engine(ds).url, datasource=ds, connect_args={},
    )
    assert read_only.connect_args == {}


def test_the_probe_guard_starts_a_read_only_transaction() -> None:
    """``SET TRANSACTION READ ONLY`` does not parse on the endpoint."""
    guard = dialect_for_ds_type("motherduck").read_only_transaction_sql
    assert guard is not None
    assert guard != SET_TRANSACTION_READ_ONLY
    assert " ".join(guard.upper().split()) in ("START TRANSACTION READ ONLY", "BEGIN TRANSACTION READ ONLY")


# ---------------------------------------------------------------------------
# A query, a metadata read and the type probe
# ---------------------------------------------------------------------------


def _query_sync(client: SlayerSQLClient) -> Any:
    return client.execute_sync(SQL).rows


def _query_async(client: SlayerSQLClient) -> Any:
    return asyncio.run(client.execute(SQL)).rows


@pytest.mark.parametrize("run", [_query_sync, _query_async], ids=["sync", "async"])
def test_a_query_runs_in_a_read_only_transaction(server: fake.FakeServer, run: Any) -> None:
    assert run(SlayerSQLClient(datasource(schema_name="shop"))) == [{"x": 1}]
    assert [s.sql for s in _own(server)] == [SQL]
    _assert_all_read_only(_own(server))


def test_a_metadata_read_runs_in_a_read_only_transaction(server: fake.FakeServer) -> None:
    client = SlayerSQLClient(datasource(schema_name="shop"))
    columns = asyncio.run(client.reflect_columns(TableLocation(name="orders", schema_name="shop")))
    assert [c.name for c in columns] == ["id", "amount"]
    assert any("duckdb_columns" in s.sql for s in _own(server))
    _assert_all_read_only(_own(server))


def test_a_ping_runs_in_a_read_only_transaction(server: fake.FakeServer) -> None:
    asyncio.run(SlayerSQLClient(datasource()).ping())
    _assert_all_read_only(_own(server))


def test_the_type_probe_runs_in_a_read_only_transaction(server: fake.FakeServer) -> None:
    client = SlayerSQLClient(datasource(schema_name="shop"))
    types = asyncio.run(client.get_result_column_types(SQL))
    assert types["x"].type is DataType.INTEGER
    sent = _own(server)
    _assert_all_read_only(sent)
    assert SET_TRANSACTION_READ_ONLY not in [s.sql.upper() for s in sent]
    assert not any("statement_timeout" in s.sql.lower() for s in sent)


def test_a_query_after_the_type_probe_is_still_read_only(server: fake.FakeServer) -> None:
    client = SlayerSQLClient(datasource())
    asyncio.run(client.get_result_column_types(SQL))
    client.execute_sync("SELECT 2 AS x")
    assert len(server.connections) == 1
    _assert_all_read_only(server.of("SELECT 2 AS x"))


def test_a_replacement_connection_is_read_only(server: fake.FakeServer) -> None:
    ds = datasource()
    client = SlayerSQLClient(ds)
    client.execute_sync(SQL)
    engine_factory.get_engine(ds).dispose()
    client.execute_sync("SELECT 2 AS x")
    assert len(server.connections) == 2
    _assert_all_read_only(server.of("SELECT 2 AS x"))
