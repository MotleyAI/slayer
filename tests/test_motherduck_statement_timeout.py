"""The client itself cancels an over-time statement on a ``motherduck`` datasource (spec: database/execution)."""

from __future__ import annotations

import asyncio
import contextlib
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
from tests import _motherduck_fake as fake
from tests._motherduck_fake import datasource

SQL = "SELECT 1 AS x"
SLOW = "SELECT count(*) AS x FROM range(4000000000)"
#: Far longer than any test waits: a statement that ends only by being cancelled.
_FOREVER = 30.0
#: The bound on anything that should happen "at once".
_PROMPT = 2.0

Runner = Callable[[SlayerSQLClient, str, float], ExecutionResult]


@pytest.fixture(autouse=True)
def _fresh_engines() -> Iterator[None]:
    engine_factory.reset_cache()
    yield
    engine_factory.reset_cache()


@pytest.fixture
def server(monkeypatch: pytest.MonkeyPatch) -> fake.FakeServer:
    return fake.install(monkeypatch)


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
# No timeout statement is sent
# ---------------------------------------------------------------------------


def test_no_timeout_statement_and_no_warning(server: fake.FakeServer, run: Runner) -> None:
    with warnings.catch_warnings(record=True) as record:
        warnings.simplefilter("always")
        result = run(SlayerSQLClient(datasource()), SQL, 120)
    assert server.texts() == [SQL]
    assert result.rows == [{"x": 1}]
    assert result.warnings == []
    assert not [w for w in record if isinstance(w.message, SlayerStatementTimeoutSkippedWarning)]
    assert server.cancels == []


def test_the_dialect_declares_no_timeout_statement() -> None:
    dialect = dialect_for_ds_type("motherduck")
    assert dialect.statement_timeout(120) is None
    assert dialect.transaction_local_statement_timeout(120) is None


# ---------------------------------------------------------------------------
# The client cancels at the timeout
# ---------------------------------------------------------------------------


def test_an_over_time_statement_is_cancelled_at_its_timeout(server: fake.FakeServer, run: Runner) -> None:
    server.takes(SLOW, seconds=_FOREVER)
    client = SlayerSQLClient(datasource("md_slow"))
    started = time.monotonic()
    error, took = _timed_out(run, client, timeout=0.07)
    assert isinstance(error, SqlClientError)
    assert "md_slow" in str(error)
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


# ---------------------------------------------------------------------------
# A finished statement's timer cancels nothing
# ---------------------------------------------------------------------------


def test_a_finished_statements_timer_cancels_nothing_later(server: fake.FakeServer, run: Runner) -> None:
    server.takes(SLOW, seconds=0.3)
    client = SlayerSQLClient(datasource())
    assert run(client, SQL, 0.05).rows == [{"x": 1}]
    assert run(client, SLOW, 30).rows == [{"x": 1}]
    time.sleep(0.1)
    assert len(server.connections) == 1
    assert server.cancels == []


def test_no_timer_thread_outlives_its_call(server: fake.FakeServer) -> None:
    server.takes(SLOW, seconds=_FOREVER)
    client = SlayerSQLClient(datasource())
    before = set(threading.enumerate())
    _sync(client, SQL, 3600)
    _timed_out(_sync, client, timeout=0.05)
    _until(lambda: not [t for t in set(threading.enumerate()) - before if t.is_alive()])


# ---------------------------------------------------------------------------
# An unacknowledged cancel discards the connection
# ---------------------------------------------------------------------------


def test_an_unacknowledged_cancel_fails_the_call_and_discards_the_connection(
    server: fake.FakeServer, run: Runner, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(type(dialect_for_ds_type("motherduck")), "connect_limit", lambda _self, _datasource: 0.1)
    server.acknowledges_cancel = False
    server.takes(SLOW, seconds=_FOREVER)
    client = SlayerSQLClient(datasource("md_deaf"))
    error, took = _timed_out(run, client, timeout=0.05)
    assert "md_deaf" in str(error)
    assert "0.05" in str(error)
    assert 0.14 <= took < _PROMPT
    assert len(server.cancels) == 1
    assert len(server.of(SLOW)) == 1
    _until(lambda: server.connections[0].closed)
    assert run(client, SQL, 120).rows == [{"x": 1}]
    assert len(server.connections) == 2
    assert server.of(SQL)[0].connection == 1
    assert len(server.of(SLOW)) == 1


def test_the_running_statements_connection_is_not_closed_from_another_thread(
    server: fake.FakeServer, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Closing frees the driver's connection under the thread still running the statement."""
    closers: list[str] = []
    close = fake.FakeConnection.close

    def _close(self: fake.FakeConnection) -> None:
        closers.append(threading.current_thread().name)
        close(self)

    monkeypatch.setattr(fake.FakeConnection, "close", _close)
    monkeypatch.setattr(type(dialect_for_ds_type("motherduck")), "connect_limit", lambda _self, _datasource: 0.1)
    server.acknowledges_cancel = False
    server.takes(SLOW, seconds=_FOREVER)
    _timed_out(_sync, SlayerSQLClient(datasource()), timeout=0.05)
    assert server.connections[0].broken
    assert closers == [threading.current_thread().name]


def test_a_driver_without_the_bounded_cancel_still_cancels(
    server: fake.FakeServer, run: Runner, monkeypatch: pytest.MonkeyPatch,
) -> None:
    """psycopg before 3.2 has only ``cancel``."""
    monkeypatch.delattr(fake.FakeConnection, "cancel_safe")
    server.takes(SLOW, seconds=_FOREVER)
    client = SlayerSQLClient(datasource())
    _timed_out(run, client, timeout=0.05)
    assert len(server.cancels) == 1
    assert run(client, SQL, 120).rows == [{"x": 1}]
    assert len(server.connections) == 1


def test_a_cancel_that_hangs_still_fails_the_call(
    server: fake.FakeServer, run: Runner, monkeypatch: pytest.MonkeyPatch,
) -> None:
    released = threading.Event()
    monkeypatch.setattr(type(dialect_for_ds_type("motherduck")), "connect_limit", lambda _self, _datasource: 0.1)
    monkeypatch.setattr(fake.FakeConnection, "cancel_safe", lambda _self, *, timeout: released.wait(_FOREVER))
    server.takes(SLOW, seconds=_FOREVER)
    client = SlayerSQLClient(datasource("md_hung"))
    try:
        error, took = _timed_out(run, client, timeout=0.05)
    finally:
        released.set()
    assert "md_hung" in str(error)
    assert 0.14 <= took < _PROMPT
    _until(lambda: server.connections[0].closed)
    assert run(client, SQL, 120).rows == [{"x": 1}]
    assert server.of(SQL)[0].connection == 1


# ---------------------------------------------------------------------------
# An abandoned statement still times out
# ---------------------------------------------------------------------------


async def _until_dispatched(task: asyncio.Task[Any], server: fake.FakeServer) -> None:
    """Until the server receives ``SLOW``, within ``_PROMPT``; a task that ends first is awaited, raising its error."""
    ends = time.monotonic() + _PROMPT
    while not server.of(SLOW):
        if task.done():
            await task
            pytest.fail("the statement finished before the server received it")
        assert time.monotonic() < ends, "the server never received the statement"
        await asyncio.sleep(0.005)


async def _settled(task: asyncio.Task[Any]) -> None:
    """Await ``task`` to its end, whatever it ends with."""
    if not task.done():
        task.cancel()
    with contextlib.suppress(Exception, asyncio.CancelledError):
        await task


async def test_an_abandoned_statement_is_still_cancelled_at_its_timeout(server: fake.FakeServer) -> None:
    server.takes(SLOW, seconds=_FOREVER)
    client = SlayerSQLClient(datasource())
    timeout = 0.3
    started = time.monotonic()
    task = asyncio.create_task(client.execute(SLOW, timeout_seconds=timeout))  # pyright: ignore[reportArgumentType]
    try:
        await _until_dispatched(task, server)
        abandoned = time.monotonic()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    finally:
        await _settled(task)
    assert time.monotonic() - abandoned < timeout / 2
    assert server.cancels == []
    while not server.cancels:
        assert time.monotonic() - abandoned < _PROMPT
        await asyncio.sleep(0.005)
    assert len(server.of(SLOW)) == 1
    (cancel,) = server.cancels
    assert cancel.statement_running
    assert cancel.at - started >= timeout / 2
    while [t for t in threading.enumerate() if t.name.startswith("slayer-blocking")]:
        assert time.monotonic() - abandoned < 2 * _PROMPT
        await asyncio.sleep(0.005)
    assert len(server.of(SLOW)) == 1


async def test_the_dispatch_wait_raises_an_early_failure_at_once(
    server: fake.FakeServer, monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def _fails(_self: SlayerSQLClient, **_kwargs: Any) -> ExecutionResult:
        raise RuntimeError("failed before dispatch")

    monkeypatch.setattr(SlayerSQLClient, "_execute", _fails)
    task = asyncio.create_task(SlayerSQLClient(datasource()).execute(SLOW))
    started = time.monotonic()
    try:
        with pytest.raises(RuntimeError, match="failed before dispatch"):
            await _until_dispatched(task, server)
    finally:
        await _settled(task)
    assert time.monotonic() - started < _PROMPT
    assert server.of(SLOW) == []


# ---------------------------------------------------------------------------
# The type probe
# ---------------------------------------------------------------------------


def test_the_type_probe_is_bounded_at_sixty_seconds() -> None:
    assert client_module._TYPE_PROBE_TIMEOUT_SECONDS == 60


def test_the_type_probe_is_cancelled_by_the_client(server: fake.FakeServer, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(client_module, "_TYPE_PROBE_TIMEOUT_SECONDS", 0.05)
    server.takes("_types", seconds=_FOREVER)
    client = SlayerSQLClient(datasource("md_probe"))
    probing = client.get_result_column_types(SQL)
    started = time.monotonic()
    with pytest.raises(StatementTimedOut) as raised:
        asyncio.run(probing)
    assert time.monotonic() - started < _PROMPT
    assert "md_probe" in str(raised.value)
    (cancel,) = server.cancels
    assert cancel.statement_running
    probes = [s for s in server.statements() if "_types" in s.sql]
    assert len(probes) == 1
    assert probes[0].in_read_only_transaction
    assert not any("statement_timeout" in s.sql.lower() for s in server.statements())
    assert asyncio.run(client.execute(SQL)).rows == [{"x": 1}]
