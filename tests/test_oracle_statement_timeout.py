"""The client itself cancels an over-time statement on an ``oracle`` datasource (spec: database/execution › Statement
timeout is applied per dialect)."""

from __future__ import annotations

import asyncio
import threading
import time
import warnings
from collections.abc import Callable, Iterator
from typing import Any

import pytest

from slayer.core.warnings import SlayerStatementTimeoutSkippedWarning
from slayer.database import client as client_module
from slayer.database import engine_factory
from slayer.database.client import ExecutionResult, SlayerSQLClient
from slayer.database.errors import SqlClientError, StatementTimedOut
from slayer.sql.dialects import dialect_for_ds_type
from slayer.sql.dialects.base import SqlDialect
from slayer.sql.dialects.oracle import OracleDialect
from tests import _oracle_fake as fake
from tests._oracle_fake import datasource

SQL = "SELECT 1 AS x FROM dual"
SLOW = "SELECT COUNT(*) AS x FROM all_objects a CROSS JOIN all_objects b"
#: Far longer than any test waits: a statement that ends only by being cancelled.
_FOREVER = 4.0
#: The bound on anything that should happen "at once".
_PROMPT = 2.0
#: Releases that acknowledge a cancel, and the one that does not.
ACKNOWLEDGING = {"21c": "21.3.0.0.0", "23ai": "23.4.0.24.5"}
DEAF = "18.4.0.0.0"

Runner = Callable[[SlayerSQLClient, str, float], ExecutionResult]


@pytest.fixture(autouse=True)
def _fresh_engines() -> Iterator[None]:
    engine_factory.reset_cache()
    yield
    engine_factory.reset_cache()


@pytest.fixture(params=list(ACKNOWLEDGING.values()), ids=list(ACKNOWLEDGING))
def server(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch) -> fake.FakeServer:
    return fake.install(monkeypatch, version=request.param)


@pytest.fixture
def deaf_server(monkeypatch: pytest.MonkeyPatch) -> fake.FakeServer:
    """18c: the server stops the statement but never acknowledges the cancel."""
    monkeypatch.setattr(OracleDialect, "connect_limit", lambda _self, _datasource: 0.1)
    monkeypatch.setattr(OracleDialect, "abort_connection", lambda _self, conn: conn.break_transport())
    server = fake.install(monkeypatch, version=DEAF)
    server.acknowledges_cancel = False
    return server


def _sync(client: SlayerSQLClient, sql: str, timeout: float) -> ExecutionResult:
    return client.execute_sync(sql, timeout_seconds=timeout)  # pyright: ignore[reportArgumentType]


def _async(client: SlayerSQLClient, sql: str, timeout: float) -> ExecutionResult:
    return asyncio.run(client.execute(sql, timeout_seconds=timeout))  # pyright: ignore[reportArgumentType]


@pytest.fixture(params=[_sync, _async], ids=["sync", "async"])
def run(request: pytest.FixtureRequest) -> Runner:
    return request.param


def _until(predicate: Callable[[], Any], *, bound: float = _PROMPT) -> None:
    ends = time.monotonic() + bound
    while not predicate():
        assert time.monotonic() < ends, "the awaited state never came"
        time.sleep(0.005)


def _timed_out(run: Runner, client: SlayerSQLClient, *, timeout: float) -> tuple[StatementTimedOut, float]:
    """The timeout error ``SLOW`` raises under ``timeout``, and how long the call took."""
    started = time.monotonic()
    with pytest.raises(StatementTimedOut) as raised:
        run(client, SLOW, timeout)
    return raised.value, time.monotonic() - started


# ---------------------------------------------------------------------------
# The dialect's hooks
# ---------------------------------------------------------------------------


class TestHooks:
    def test_the_client_enforces_the_timeout(self) -> None:
        assert dialect_for_ds_type("oracle").client_side_timeout is True

    def test_engines_are_synchronous(self) -> None:
        assert dialect_for_ds_type("oracle").builds_sync_engines is True

    def test_no_timeout_statement(self) -> None:
        dialect = dialect_for_ds_type("oracle")
        assert dialect.statement_timeout(120) is None
        assert dialect.transaction_local_statement_timeout(120) is None

    @pytest.mark.parametrize("hook", ["cancel_statement", "abort_connection"])
    def test_cancel_and_abort_are_oracles_own(self, hook: str) -> None:
        assert getattr(OracleDialect, hook) is not getattr(SqlDialect, hook)

    def test_cancel_reaches_the_driver(self, monkeypatch: pytest.MonkeyPatch) -> None:
        server = fake.install(monkeypatch)
        conn = server.connect()
        dialect_for_ds_type("oracle").cancel_statement(conn, limit=1.0)
        assert len(server.cancels) == 1


# ---------------------------------------------------------------------------
# No timeout statement is sent
# ---------------------------------------------------------------------------


def test_no_timeout_statement_and_no_warning(server: fake.FakeServer, run: Runner) -> None:
    with warnings.catch_warnings(record=True) as record:
        warnings.simplefilter("always")
        result = run(SlayerSQLClient(datasource()), SQL, 120)
    sent = server.texts()
    assert SQL in sent
    assert not [s for s in sent if "TIMEOUT" in s.upper() or "RESOURCE" in s.upper()], sent
    assert result.rows == [{"x": 1}]
    assert result.warnings == []
    assert not [w for w in record if isinstance(w.message, SlayerStatementTimeoutSkippedWarning)]
    assert server.cancels == []


# ---------------------------------------------------------------------------
# The client cancels at the timeout
# ---------------------------------------------------------------------------


def test_an_over_time_statement_is_cancelled_at_its_timeout(server: fake.FakeServer, run: Runner) -> None:
    server.takes(SLOW, seconds=_FOREVER)
    client = SlayerSQLClient(datasource("ora_slow"))
    started = time.monotonic()
    error, took = _timed_out(run, client, timeout=0.07)
    assert isinstance(error, SqlClientError)
    assert "ora_slow" in str(error)
    assert "0.07" in str(error)
    assert took < _PROMPT
    (sent,) = server.of(SLOW)
    (cancel,) = server.cancels
    assert cancel.statement_running
    assert cancel.connection == sent.connection
    # From the call's start: the timer is armed before the statement is sent, so the send can lag it.
    assert 0.07 / 2 <= cancel.at - started < _PROMPT


def test_a_timed_out_statement_is_sent_once(server: fake.FakeServer, run: Runner) -> None:
    server.takes(SLOW, seconds=_FOREVER)
    _timed_out(run, SlayerSQLClient(datasource()), timeout=0.05)
    time.sleep(0.1)
    assert len(server.of(SLOW)) == 1
    assert len(server.cancels) == 1


def test_the_connection_serves_the_next_statement(server: fake.FakeServer, run: Runner) -> None:
    server.takes(SLOW, seconds=_FOREVER)
    client = SlayerSQLClient(datasource())
    _timed_out(run, client, timeout=0.05)
    assert run(client, SQL, 120).rows == [{"x": 1}]
    assert len(server.connections) == 1
    assert server.connections[0].closed is False
    assert len(server.cancels) == 1


def test_a_finished_statements_timer_cancels_nothing_later(server: fake.FakeServer, run: Runner) -> None:
    server.takes(SLOW, seconds=0.3)
    client = SlayerSQLClient(datasource())
    assert run(client, SQL, 0.05).rows == [{"x": 1}]
    assert run(client, SLOW, 30).rows == [{"x": 1}]
    time.sleep(0.1)
    assert len(server.connections) == 1
    assert server.cancels == []


# ---------------------------------------------------------------------------
# Before 21c: the cancel is never acknowledged and the connection is discarded
# ---------------------------------------------------------------------------


def test_an_unacknowledged_cancel_fails_the_call_and_discards_the_connection(
    deaf_server: fake.FakeServer, run: Runner,
) -> None:
    deaf_server.takes(SLOW, seconds=_FOREVER)
    client = SlayerSQLClient(datasource("ora_18c"))
    error, took = _timed_out(run, client, timeout=0.05)
    assert "ora_18c" in str(error)
    assert "0.05" in str(error)
    assert 0.14 <= took < _PROMPT
    assert len(deaf_server.cancels) == 1
    assert len(deaf_server.of(SLOW)) == 1
    _until(lambda: deaf_server.connections[0].closed)
    assert run(client, SQL, 120).rows == [{"x": 1}]
    assert len(deaf_server.connections) == 2
    assert deaf_server.of(SQL)[0].connection == 1


def test_the_running_statements_connection_is_not_closed_from_another_thread(
    deaf_server: fake.FakeServer, monkeypatch: pytest.MonkeyPatch,
) -> None:
    closers: list[str] = []
    close = fake.FakeConnection.close

    def _close(self: fake.FakeConnection) -> None:
        closers.append(threading.current_thread().name)
        close(self)

    monkeypatch.setattr(fake.FakeConnection, "close", _close)
    deaf_server.takes(SLOW, seconds=_FOREVER)
    _timed_out(_sync, SlayerSQLClient(datasource()), timeout=0.05)
    assert deaf_server.connections[0].broken
    assert closers == [threading.current_thread().name]


# ---------------------------------------------------------------------------
# An abandoned statement still times out
# ---------------------------------------------------------------------------


async def test_an_abandoned_statement_is_still_cancelled_at_its_timeout(server: fake.FakeServer) -> None:
    server.takes(SLOW, seconds=_FOREVER)
    client = SlayerSQLClient(datasource())
    timeout = 0.3
    started = time.monotonic()
    task = asyncio.create_task(client.execute(SLOW, timeout_seconds=timeout))  # pyright: ignore[reportArgumentType]
    ends = time.monotonic() + _PROMPT
    while not server.of(SLOW):
        assert not task.done(), "the statement finished before the server received it"
        assert time.monotonic() < ends, "the server never received the statement"
        await asyncio.sleep(0.005)
    abandoned = time.monotonic()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert time.monotonic() - abandoned < timeout / 2
    while not server.cancels:
        assert time.monotonic() - abandoned < _PROMPT
        await asyncio.sleep(0.005)
    assert len(server.of(SLOW)) == 1
    (cancel,) = server.cancels
    assert cancel.statement_running
    assert cancel.at - started >= timeout / 2


# ---------------------------------------------------------------------------
# The type probe
# ---------------------------------------------------------------------------


def test_the_type_probe_is_cancelled_by_the_client(server: fake.FakeServer, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(client_module, "_TYPE_PROBE_TIMEOUT_SECONDS", 0.05)
    server.takes("_types", seconds=_FOREVER)
    client = SlayerSQLClient(datasource("ora_probe"))
    probe = client.get_result_column_types(SQL)
    started = time.monotonic()
    with pytest.raises(StatementTimedOut) as raised:
        asyncio.run(probe)
    assert time.monotonic() - started < _PROMPT
    assert "ora_probe" in str(raised.value)
    (cancel,) = server.cancels
    assert cancel.statement_running
    assert len([s for s in server.statements() if "_types" in s.sql]) == 1
    assert asyncio.run(client.execute(SQL)).rows == [{"x": 1}]
