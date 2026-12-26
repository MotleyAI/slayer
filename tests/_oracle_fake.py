"""A fake Oracle server behind ``oracledb.connect``: what it was sent, cancels, and statements that run long."""

from __future__ import annotations

import threading
import time
from collections.abc import Sequence
from typing import Any

import oracledb
import pytest
from pydantic import BaseModel, ConfigDict

from slayer.core.models import DatasourceConfig
from tests import _tier2_connect

FIELDS: dict[str, Any] = _tier2_connect.FIELDS["oracle"]
CANCELLED = "ORA-01013: user requested cancel of current operation"
CLOSED = "DPY-4011: the database or network closed the connection"

# SQLAlchemy's own first-connect reads (lower-cased, whitespace-collapsed fragments), and what the server answers.
_DRIVER_SETUP: tuple[tuple[str, tuple[Any, ...] | None], ...] = (
    ("dbms_transaction.local_transaction_id", None),
    ("from v$transaction", ("READ COMMITTED",)),
    ("select 1.1 from dual", ("1.1",)),
    ("from v$parameter", ("19.0.0",)),
    ("sys_context( 'userenv', 'current_schema' )", ("U",)),
    ("sys_context('userenv', 'current_schema')", ("U",)),
)


def datasource(name: str = "ora", /, **overrides: Any) -> DatasourceConfig:
    return DatasourceConfig(name=name, **{**FIELDS, **overrides})


def _setup_answer(sql: str) -> tuple[bool, tuple[Any, ...] | None]:
    text = " ".join(sql.lower().split())
    for fragment, row in _DRIVER_SETUP:
        if fragment in text:
            return True, row
    return False, None


class Sent(BaseModel):
    """One statement the server received."""

    model_config = ConfigDict(frozen=True)

    sql: str
    connection: int
    at: float


class Cancel(BaseModel):
    """One cancel request: when it arrived and whether a statement was running on its connection."""

    model_config = ConfigDict(frozen=True)

    connection: int
    at: float
    statement_running: bool


class Column(BaseModel):
    """One result column as thin-mode ``cursor.description`` reports it."""

    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)

    name: str
    type_code: Any = oracledb.DB_TYPE_NUMBER
    precision: int | None = None
    scale: int | None = None

    def description(self) -> tuple[Any, ...]:
        return (self.name, self.type_code, None, None, self.precision, self.scale, True)


class _Var:
    def __init__(self, value: Any = None) -> None:
        self._value = value

    def getvalue(self) -> Any:
        return self._value

    def setvalue(self, _pos: int, value: Any) -> None:
        self._value = value


class FakeCursor:
    def __init__(self, connection: FakeConnection) -> None:
        self._connection = connection
        self.description: list[tuple[Any, ...]] | None = None
        self.rowcount = -1
        self.arraysize = 100
        self.prefetchrows = 2
        self.outputtypehandler: Any = None
        self.inputtypehandler: Any = None
        self._rows: list[tuple[Any, ...]] = []

    def var(self, _type: Any, *_args: Any, **_kwargs: Any) -> _Var:
        return _Var()

    def setinputsizes(self, *_args: Any, **_kwargs: Any) -> None:
        return None

    def execute(self, sql: Any, params: Any = None, **_kwargs: Any) -> FakeCursor:
        text = str(sql)
        if isinstance(params, dict) and "trans_id" in params:
            params["trans_id"].setvalue(0, "1.2.3")
        columns, rows = self._connection.run(text)
        self.description = [column.description() for column in columns] or None
        self._rows = list(rows)
        self.rowcount = len(self._rows)
        return self

    def fetchone(self) -> tuple[Any, ...] | None:
        return self._rows.pop(0) if self._rows else None

    def fetchmany(self, size: int | None = None) -> list[tuple[Any, ...]]:
        size = size or self.arraysize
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
    """One thin-mode connection: ``cancel`` as another thread may call it, and a transport ``break_transport`` drops."""

    thin = True
    max_identifier_length = 128
    stmtcachesize = 20

    def __init__(self, server: FakeServer, number: int) -> None:
        self._server = server
        self.number = number
        self.version = server.version
        self.autocommit = False
        self.outputtypehandler: Any = None
        self.inputtypehandler: Any = None
        self.closed = False
        self.broken = False
        self._running = threading.Event()
        self._cancelled = threading.Event()

    def cursor(self, *_args: Any, **_kwargs: Any) -> FakeCursor:
        return FakeCursor(self)

    def run(self, sql: str) -> tuple[list[Column], list[tuple[Any, ...]]]:
        if self.closed or self.broken:
            raise oracledb.DatabaseError(CLOSED)
        self._server.sent.append(Sent(sql=sql, connection=self.number, at=time.monotonic()))
        setup, row = _setup_answer(sql)
        if setup:
            return ([Column(name="VALUE", type_code=oracledb.DB_TYPE_VARCHAR)], [row]) if row is not None else ([], [])
        seconds = self._server.duration_of(sql)
        if seconds:
            self._wait(seconds)
        return self._server.answer_of(sql)

    def _wait(self, seconds: float) -> None:
        """Run for ``seconds``, unless cancelled (and the server acknowledges) or the transport drops first."""
        self._cancelled.clear()
        self._running.set()
        try:
            ends = time.monotonic() + seconds
            while time.monotonic() < ends:
                if self.broken or self.closed:
                    raise oracledb.DatabaseError(CLOSED)
                if self._cancelled.is_set() and self._server.acknowledges_cancel:
                    raise oracledb.DatabaseError(CANCELLED)
                time.sleep(0.002)
        finally:
            self._running.clear()

    def cancel(self) -> None:
        self._server.cancels.append(Cancel(
            connection=self.number, at=time.monotonic(), statement_running=self._running.is_set(),
        ))
        self._cancelled.set()

    def break_transport(self) -> None:
        self.broken = True

    def ping(self) -> None:
        if self.closed or self.broken:
            raise oracledb.DatabaseError(CLOSED)

    def commit(self) -> None:
        return None

    def rollback(self) -> None:
        return None

    def close(self) -> None:
        self.closed = True


class FakeServer:
    """The server: every statement and cancel, scripted answers and durations, and its release."""

    def __init__(self, *, version: str) -> None:
        self.version = version
        self.connections: list[FakeConnection] = []
        self.sent: list[Sent] = []
        self.cancels: list[Cancel] = []
        self.acknowledges_cancel = True
        self._answers: list[tuple[str, list[Column], list[tuple[Any, ...]]]] = []
        self._durations: list[tuple[str, float]] = []

    def connect(self, *_args: Any, **_kwargs: Any) -> FakeConnection:
        connection = FakeConnection(self, len(self.connections))
        self.connections.append(connection)
        return connection

    def answers(self, containing: str, *, columns: Sequence[Column], rows: Sequence[tuple[Any, ...]]) -> None:
        """A statement containing ``containing`` returns ``rows`` under ``columns``."""
        self._answers.append((containing, list(columns), list(rows)))

    def takes(self, containing: str, *, seconds: float) -> None:
        """A statement containing ``containing`` runs for ``seconds``."""
        self._durations.append((containing, seconds))

    def answer_of(self, sql: str) -> tuple[list[Column], list[tuple[Any, ...]]]:
        for containing, columns, rows in self._answers:
            if containing in sql:
                return columns, rows
        return [Column(name="X", precision=0, scale=-127)], [(1,)]

    def duration_of(self, sql: str) -> float:
        return next((seconds for containing, seconds in self._durations if containing in sql), 0.0)

    def statements(self) -> list[Sent]:
        """What SLayer sent: everything but SQLAlchemy's own first-connect reads."""
        return [s for s in self.sent if not _setup_answer(s.sql)[0]]

    def texts(self) -> list[str]:
        return [s.sql for s in self.statements()]

    def of(self, sql: str) -> list[Sent]:
        return [s for s in self.sent if s.sql == sql]


def install(monkeypatch: pytest.MonkeyPatch, *, version: str = "23.4.0.24.5") -> FakeServer:
    """Route every oracledb connection to a fresh ``FakeServer`` of release ``version``."""
    server = FakeServer(version=version)
    monkeypatch.setattr(oracledb, "connect", server.connect)
    return server
