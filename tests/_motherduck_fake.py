"""A fake MotherDuck Postgres endpoint behind ``psycopg.connect``: what it was sent, and statements that run long."""

from __future__ import annotations

import select
import socket
import threading
import time
from collections.abc import Sequence
from typing import Any

import psycopg
import pytest
from psycopg.adapt import AdaptersMap
from psycopg.pq import Format, TransactionStatus
from pydantic import BaseModel, ConfigDict

from slayer.core.models import DatasourceConfig
from tests import _tier2_connect

FIELDS: dict[str, Any] = _tier2_connect.FIELDS["motherduck"]
TOKEN: str = FIELDS["password"]
HOST = f"pg.{FIELDS['region']}-aws.motherduck.com"
VERIFYING_URL = _tier2_connect.RAW_URLS["motherduck"]

BIGINT_OID = 20

# SQLAlchemy's own first-connect reads, and what the endpoint answers them.
_DRIVER_SETUP = {
    "select pg_catalog.version()": "PostgreSQL 18.2 on MotherDuck running DuckDB v2.0.1",
    "select current_schema()": "main",
    "show transaction isolation level": "read committed",
    "show standard_conforming_strings": "on",
}
_TEXT_OID = 25
_READ_ONLY_START = ("START TRANSACTION READ ONLY", "BEGIN TRANSACTION READ ONLY", "BEGIN READ ONLY")


def datasource(name: str = "md", /, **overrides: Any) -> DatasourceConfig:
    return DatasourceConfig(name=name, **{**FIELDS, **overrides})


class Sent(BaseModel):
    """One statement the endpoint received, and the transaction state it arrived in."""

    model_config = ConfigDict(frozen=True)

    sql: str
    connection: int
    at: float
    autocommit: bool
    read_only: bool

    @property
    def in_read_only_transaction(self) -> bool:
        return self.read_only and not self.autocommit


class Cancel(BaseModel):
    """One cancel request: when it arrived and whether a statement was running on its connection."""

    model_config = ConfigDict(frozen=True)

    connection: int
    at: float
    statement_running: bool


class _Answer(BaseModel):
    columns: list[tuple[str, int]]
    rows: list[tuple[Any, ...]]


class _Info:
    transaction_status = TransactionStatus.IDLE


class FakeCursor:
    def __init__(self, connection: FakeConnection) -> None:
        self._connection = connection
        self.description: list[tuple[Any, ...]] | None = None
        self.rowcount = -1
        self._rows: list[tuple[Any, ...]] = []

    def execute(self, sql: Any, params: Any = None, **_kwargs: Any) -> FakeCursor:
        answer = self._connection.run(str(sql))
        self.description = [(name, oid, None, None, None, None, None) for name, oid in answer.columns]
        oids = [oid for _, oid in answer.columns]
        self._rows = [tuple(self._connection.load(oid, cell) for oid, cell in zip(oids, row)) for row in answer.rows]
        self.rowcount = len(self._rows)
        return self

    def fetchone(self) -> tuple[Any, ...] | None:
        return self._rows.pop(0) if self._rows else None

    def fetchmany(self, size: int = 1) -> list[tuple[Any, ...]]:
        taken, self._rows = self._rows[:size], self._rows[size:]
        return taken

    def fetchall(self) -> list[tuple[Any, ...]]:
        rows, self._rows = self._rows, []
        return rows

    def close(self) -> None:
        self._rows = []

    def __enter__(self) -> FakeCursor:
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()


class FakeConnection:
    """One connection: psycopg's transaction attributes, ``cancel`` as another thread may call it, and a socket
    another thread may shut down."""

    def __init__(self, server: FakeServer, number: int, *, context: Any = None) -> None:
        self._server = server
        self.number = number
        self.adapters = AdaptersMap(context.adapters if context is not None else psycopg.adapters)
        self.autocommit = False
        self.read_only: bool | None = None
        self.isolation_level: Any = None
        self.deferrable: Any = None
        self.closed = False
        self.broken = False
        self.info = _Info()
        self._started_read_only = False
        self._running = threading.Event()
        self._cancelled = threading.Event()
        self._closed = threading.Event()
        self._socket, self._peer = socket.socketpair()

    def fileno(self) -> int:
        return self._socket.fileno()

    def load(self, oid: int, cell: Any) -> Any:
        """A wire-text (``bytes``) cell read by this connection's loader for ``oid``, as psycopg reads it."""
        if not isinstance(cell, bytes):
            return cell
        loader = self.adapters.get_loader(oid, Format.TEXT)
        return cell.decode() if loader is None else loader(oid, self.adapters).load(cell)

    def _transport_down(self) -> bool:
        readable, _, _ = select.select([self._socket], [], [], 0)
        return bool(readable) and self._socket.recv(1, socket.MSG_PEEK) == b""

    def add_notice_handler(self, _handler: Any) -> None:
        return None

    def cursor(self, *_args: Any, **_kwargs: Any) -> FakeCursor:
        return FakeCursor(self)

    def execute(self, sql: Any, params: Any = None, **kwargs: Any) -> FakeCursor:
        return self.cursor().execute(sql, params, **kwargs)

    def run(self, sql: str) -> _Answer:
        if self.closed:
            raise psycopg.OperationalError("the connection is closed")
        if sql.strip().upper().startswith(_READ_ONLY_START) and not self.autocommit:
            self._started_read_only = True
        self._server.sent.append(Sent(
            sql=sql, connection=self.number, at=time.monotonic(), autocommit=bool(self.autocommit),
            read_only=self.read_only is True or self._started_read_only,
        ))
        seconds = self._server.duration_of(sql)
        if seconds:
            self._wait(seconds)
        return self._server.answer_of(sql)

    def _wait(self, seconds: float) -> None:
        """Run for ``seconds``, unless cancelled (and the server acknowledges) or closed first."""
        self._cancelled.clear()
        self._running.set()
        try:
            ends = time.monotonic() + seconds
            while time.monotonic() < ends:
                if self._closed.is_set():
                    raise psycopg.OperationalError("the connection is closed")
                if self._transport_down():
                    self.broken = True
                    raise psycopg.OperationalError("server closed the connection unexpectedly")
                if self._cancelled.is_set() and self._server.acknowledges_cancel:
                    raise psycopg.errors.QueryCanceled("canceling statement due to user request")
                time.sleep(0.002)
        finally:
            self._running.clear()

    def cancel(self) -> None:
        self._server.cancels.append(Cancel(
            connection=self.number, at=time.monotonic(), statement_running=self._running.is_set(),
        ))
        self._cancelled.set()

    def cancel_safe(self, *, timeout: float = 30.0) -> None:
        self.cancel()

    def commit(self) -> None:
        self._started_read_only = False

    def rollback(self) -> None:
        self._started_read_only = False

    def close(self) -> None:
        self.closed = True
        self._closed.set()
        self._socket.close()
        self._peer.close()


class FakeServer:
    """The endpoint: every connect's arguments, every statement and cancel, scripted answers and durations."""

    def __init__(self) -> None:
        self.connects: list[dict[str, Any]] = []
        self.connections: list[FakeConnection] = []
        self.sent: list[Sent] = []
        self.cancels: list[Cancel] = []
        self.acknowledges_cancel = True
        self.connect_error: Exception | None = None
        self._answers: list[tuple[str, _Answer]] = []
        self._durations: list[tuple[str, float]] = []

    def connect(self, *_args: Any, **kwargs: Any) -> FakeConnection:
        self.connects.append(kwargs)
        if self.connect_error is not None:
            raise self.connect_error
        connection = FakeConnection(self, len(self.connections), context=kwargs.get("context"))
        self.connections.append(connection)
        return connection

    def answers(self, containing: str, *, columns: Sequence[tuple[str, int]], rows: Sequence[tuple[Any, ...]]) -> None:
        """A statement containing ``containing`` returns ``rows`` under ``columns`` (name, type OID); a ``bytes``
        cell is wire text."""
        self._answers.append((containing, _Answer(columns=list(columns), rows=list(rows))))

    def takes(self, containing: str, *, seconds: float) -> None:
        """A statement containing ``containing`` runs for ``seconds``."""
        self._durations.append((containing, seconds))

    def answer_of(self, sql: str) -> _Answer:
        setup = _DRIVER_SETUP.get(sql.strip().lower())
        if setup is not None:
            return _Answer(columns=[("setting", _TEXT_OID)], rows=[(setup,)])
        for containing, answer in self._answers:
            if containing in sql:
                return answer
        return _Answer(columns=[("x", BIGINT_OID)], rows=[(1,)])

    def duration_of(self, sql: str) -> float:
        return next((seconds for containing, seconds in self._durations if containing in sql), 0.0)

    def statements(self) -> list[Sent]:
        """What SLayer sent: everything but the driver's own first-connect reads."""
        return [s for s in self.sent if s.sql.strip().lower() not in _DRIVER_SETUP]

    def texts(self) -> list[str]:
        return [s.sql for s in self.statements()]

    def of(self, sql: str) -> list[Sent]:
        return [s for s in self.sent if s.sql == sql]


def install(monkeypatch: pytest.MonkeyPatch) -> FakeServer:
    """Route every psycopg connection to a fresh ``FakeServer``."""
    server = FakeServer()
    monkeypatch.setattr(psycopg, "connect", server.connect)
    return server
