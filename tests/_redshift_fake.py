"""A fake ``redshift_connector`` server: every statement each connection sends, in order."""

from __future__ import annotations

from typing import Any, Optional

import pytest
import redshift_connector

from slayer.core.models import DatasourceConfig

HOST = "wg.example.eu-central-1.redshift-serverless.amazonaws.com"
PASSWORD = "s3cret-pw"
URL = f"redshift+redshift_connector://u:{PASSWORD}@{HOST}:5439/dev"
CONNECT = "<connect>"
ROLLBACK = "<rollback>"
COMMIT = "<commit>"
_VERSION = ("PostgreSQL 8.0.2 on i686-pc-linux-gnu, compiled by GCC gcc (GCC) 3.4.2 20041017 (Red Hat 3.4.2-6.fc3), "
            "Redshift 1.0.613398")
INT4_OID = 23
SUPER_OID = 4000


class _Cursor:
    def __init__(self, server: "FakeServer") -> None:
        self._server = server
        self._rows: list[tuple[Any, ...]] = []
        self.description: Optional[list[tuple[Any, ...]]] = None
        self.rowcount = -1

    def execute(self, sql: str, *_args: Any, **_kwargs: Any) -> None:
        self._server.log.append(sql)
        if self._server.rejects(sql):
            raise redshift_connector.ProgrammingError("unrecognized configuration parameter")
        lowered = sql.strip().lower()
        answer = self._server.answer_for(sql)
        if answer is not None:
            self.description, self._rows = answer
            self.rowcount = len(self._rows)
            return
        if "version()" in lowered:
            self._rows = [(_VERSION,)]
        elif lowered.startswith("show"):
            self._rows = [("off",)]
        elif lowered.startswith("set"):
            self._rows, self.description = [], None
            return
        else:
            self._rows = [(1,)]
        self.description = [("x", INT4_OID, None, None, None, None, None)]
        self.rowcount = len(self._rows)

    def fetchall(self) -> list[tuple[Any, ...]]:
        return self._rows

    def fetchone(self) -> Optional[tuple[Any, ...]]:
        return self._rows[0] if self._rows else None

    def fetchmany(self, size: int = 1) -> list[tuple[Any, ...]]:
        return self._rows[:size]

    def close(self) -> None:
        pass


class Socket:
    """The driver's socket, whose timeout ``redshift_connector`` sets to the connect limit."""

    def __init__(self, timeout: Optional[float]) -> None:
        self.timeout = timeout

    def settimeout(self, timeout: Optional[float]) -> None:
        self.timeout = timeout


class _Connection:
    def __init__(self, server: "FakeServer", *, timeout: Optional[float]) -> None:
        self._server = server
        self._usock = Socket(timeout)
        self.py_types: dict[Any, Any] = {str: object()}
        self.autocommit = False

    def cursor(self) -> _Cursor:
        return _Cursor(self._server)

    def commit(self) -> None:
        self._server.log.append(COMMIT)

    def rollback(self) -> None:
        self._server.log.append(ROLLBACK)

    def close(self) -> None:
        pass


class FakeServer:
    """``log`` holds ``CONNECT`` per new connection, every statement, and each commit / rollback."""

    def __init__(self) -> None:
        self.log: list[str] = []
        self.connect_kwargs: list[dict[str, Any]] = []
        self.sockets: list[Socket] = []
        self.reject_prefix: Optional[str] = None
        self.connect_error: Optional[BaseException] = None
        #: (text the statement contains, its result columns, its rows); the first match answers.
        self.answers: list[tuple[str, list[tuple[str, int]], list[tuple[Any, ...]]]] = []

    def answer(self, marker: str, *, columns: list[tuple[str, int]], rows: list[tuple[Any, ...]]) -> None:
        """Statements containing ``marker`` return ``rows`` under ``columns`` (name, type OID)."""
        self.answers.append((marker, columns, rows))

    def answer_for(self, sql: str) -> Optional[tuple[list[tuple[Any, ...]], list[tuple[Any, ...]]]]:
        for marker, columns, rows in self.answers:
            if marker in sql:
                return [(c, oid, None, None, None, None, None) for c, oid in columns], rows
        return None

    def rejects(self, sql: str) -> bool:
        return self.reject_prefix is not None and sql.lower().startswith(self.reject_prefix.lower())

    def connect(self, *_args: Any, **kwargs: Any) -> _Connection:
        if self.connect_error is not None:
            raise self.connect_error
        self.connect_kwargs.append(kwargs)
        self.log.append(CONNECT)
        connection = _Connection(self, timeout=kwargs.get("timeout"))
        self.sockets.append(connection._usock)
        return connection

    def after_connect(self, n: int = 1) -> list[str]:
        """The statements of the ``n``-th connection (1-based)."""
        starts = [i for i, s in enumerate(self.log) if s == CONNECT]
        start = starts[n - 1] + 1
        end = starts[n] if n < len(starts) else len(self.log)
        return self.log[start:end]


def install(monkeypatch: pytest.MonkeyPatch) -> FakeServer:
    server = FakeServer()
    monkeypatch.setattr(redshift_connector, "connect", server.connect)
    return server


def datasource(name: str = "rs", **overrides: Any) -> DatasourceConfig:
    """A typed-field ``redshift`` datasource on ``HOST``."""
    fields: dict[str, Any] = {"host": HOST, "database": "dev", "username": "u", "password": PASSWORD, **overrides}
    return DatasourceConfig(name=name, type="redshift", **{k: v for k, v in fields.items() if v is not None})


def raw(url: str = URL, *, name: str = "rs_raw", **overrides: Any) -> DatasourceConfig:
    return DatasourceConfig(name=name, type="redshift", connection_string=url, **overrides)
