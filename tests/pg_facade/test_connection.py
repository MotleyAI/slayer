"""Tests for slayer.pg_facade.connection — the PgConnection state machine.

Driven over an in-memory asyncio stream pair, against DuckDB-backed stores and a real engine.
"""

from __future__ import annotations

import asyncio
import datetime as dt
import struct
import time
from collections.abc import Iterator
from typing import TYPE_CHECKING, Any

import pytest

from slayer.core.enums import DataType
from slayer.database.client import SlayerSQLClient
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.pg_facade import protocol as proto
from slayer.pg_facade.connection import PgConnection, _engine_error_fields
from slayer.pg_facade.probes import SESSION_SETTING_SEED
from slayer.storage.yaml_storage import YAMLStorage
from tests.pg_facade._stores import build_store

if TYPE_CHECKING:
    from tests._otel_helpers import OtelCapture


# --- stores and engines ------------------------------------------------------

#: Store name → its storage: ``jaffle`` alone, ``jaffle`` + ``hr``, the same with ``hr`` once advertised as
#: ``people``, and ``hr`` alone.
_STORES: dict[str, YAMLStorage] = {}
OID_BYTEA = 17


@pytest.fixture(scope="module", autouse=True)
def _stores(tmp_path_factory: pytest.TempPathFactory) -> Iterator[None]:
    base = tmp_path_factory.mktemp("pg_connection")
    _STORES["jaffle"] = build_store(base / "jaffle").storage
    _STORES["both"] = build_store(base / "both", hr=True).storage
    _STORES["people"] = build_store(base / "people", hr=True, hr_schema="people").storage
    _STORES["hr"] = build_store(base / "hr", hr=True, jaffle=False).storage
    yield
    _STORES.clear()


class _FakeWriter:
    def __init__(self) -> None:
        self.buffer = bytearray()
        self.transport = object()
        self.closed = False

    def write(self, data: bytes) -> None:
        self.buffer.extend(data)

    async def drain(self) -> None:  # NOSONAR(S7503) — async to satisfy the awaited interface
        return None

    def close(self) -> None:
        self.closed = True

    async def wait_closed(self) -> None:  # NOSONAR(S7503) — async to satisfy the awaited interface
        return None


def _storage() -> YAMLStorage:
    return _STORES["jaffle"]


class _IdleEngine:
    """An engine no statement of the test reaches."""


async def _release(engine: SlayerQueryEngine) -> None:
    await engine.aclose()
    engine.close()


# --- client-message builders -------------------------------------------------


def _frame(type_char: bytes, body: bytes) -> bytes:
    return type_char + struct.pack(">i", len(body) + 4) + body


def _startup(**params: str) -> bytes:
    body = struct.pack(">i", proto.PROTOCOL_VERSION_3)
    for k, v in params.items():
        body += k.encode() + b"\x00" + v.encode() + b"\x00"
    body += b"\x00"
    return struct.pack(">i", len(body) + 4) + body


def _ssl_request() -> bytes:
    return struct.pack(">ii", 8, proto.SSL_REQUEST_CODE)


def _gssenc_request() -> bytes:
    return struct.pack(">ii", 8, proto.GSSENC_REQUEST_CODE)


def _cancel_request() -> bytes:
    return struct.pack(">iiii", 16, proto.CANCEL_REQUEST_CODE, 1, 0)


def _bad_version() -> bytes:
    body = struct.pack(">i", 12345) + b"\x00"
    return struct.pack(">i", len(body) + 4) + body


def _query(sql: str) -> bytes:
    return _frame(b"Q", sql.encode() + b"\x00")


def _password(pw: str) -> bytes:
    return _frame(b"p", pw.encode() + b"\x00")


def _terminate() -> bytes:
    return _frame(b"X", b"")


def _parse(name: str, sql: str, oids: tuple[int, ...] = ()) -> bytes:
    body = name.encode() + b"\x00" + sql.encode() + b"\x00" + struct.pack(">h", len(oids))
    for o in oids:
        body += struct.pack(">i", o)
    return _frame(b"P", body)


def _bind(
    portal: str, stmt: str, *,
    values: tuple[bytes | None, ...] = (),
    param_formats: tuple[int, ...] = (),
    result_formats: tuple[int, ...] = (),
) -> bytes:
    body = portal.encode() + b"\x00" + stmt.encode() + b"\x00"
    body += struct.pack(">h", len(param_formats))
    for f in param_formats:
        body += struct.pack(">h", f)
    body += struct.pack(">h", len(values))
    for v in values:
        if v is None:
            body += struct.pack(">i", -1)
        else:
            body += struct.pack(">i", len(v)) + v
    body += struct.pack(">h", len(result_formats))
    for f in result_formats:
        body += struct.pack(">h", f)
    return _frame(b"B", body)


def _describe(kind: str, name: str) -> bytes:
    return _frame(b"D", kind.encode() + name.encode() + b"\x00")


def _execute(portal: str, max_rows: int = 0) -> bytes:
    return _frame(b"E", portal.encode() + b"\x00" + struct.pack(">i", max_rows))


def _sync() -> bytes:
    return _frame(b"S", b"")


def _close(kind: str, name: str) -> bytes:
    return _frame(b"C", kind.encode() + name.encode() + b"\x00")


# --- session driver + output parsing -----------------------------------------


async def _run(
    input_bytes: bytes, *, token: str | None = None, storage=None, engine=None,
    tls_ctx=None,
) -> _FakeWriter:
    writer, _conn = await _run_conn(input_bytes, storage=storage or _storage(), engine=engine, token=token,
                                    tls_ctx=tls_ctx)
    return writer


async def _run_conn(input_bytes, *, storage, engine=None, storage_provider=None, engine_factory=None,
                    token: str | None = None, tls_ctx=None) -> tuple[_FakeWriter, PgConnection]:
    """One session over ``storage``; an engine made here is released afterwards."""
    reader = asyncio.StreamReader()
    reader.feed_data(input_bytes)
    reader.feed_eof()
    writer = _FakeWriter()
    own = SlayerQueryEngine(storage=storage) if engine is None else None
    conn = PgConnection(
        reader, writer, engine=engine or own, storage=storage, token=token, tls_ctx=tls_ctx,
        storage_provider=storage_provider, engine_factory=engine_factory,
    )
    try:
        await conn.run()
    finally:
        if own is not None:
            await _release(own)
    return writer, conn


def _messages(buf: bytes | bytearray, *, leading_raw: int = 0) -> list[tuple[str, bytes]]:
    return proto.split_messages(bytes(buf[leading_raw:]))


def _types(msgs: list[tuple[str, bytes]]) -> list[str]:
    return [t for t, _ in msgs]


def _data_rows(msgs: list[tuple[str, bytes]]) -> list[list[bytes | None]]:
    """Each DataRow's raw column values."""
    rows = []
    for kind, body in msgs:
        if kind != "D":
            continue
        (count,) = struct.unpack_from(">h", body, 0)
        at, row = 2, []
        for _ in range(count):
            (length,) = struct.unpack_from(">i", body, at)
            at += 4
            row.append(None if length < 0 else body[at:at + length])
            at += max(length, 0)
        rows.append(row)
    return rows


def _parameter_oids(msgs: list[tuple[str, bytes]]) -> list[int]:
    """The OIDs of the one ParameterDescription."""
    (body,) = [b for t, b in msgs if t == "t"]
    (count,) = struct.unpack_from(">h", body, 0)
    return [struct.unpack_from(">i", body, 2 + 4 * i)[0] for i in range(count)]


def _extended(sql: str, *, values: tuple[bytes | None, ...] = (), oids: tuple[int, ...] = (),
              param_formats: tuple[int, ...] = (), describe: bool = False) -> bytes:
    """Startup, then one statement parsed, bound, executed and synced, text results."""
    return (
        _startup(user="u", database="jaffle")
        + _parse("", sql, oids=oids)
        + (_describe("S", "") if describe else b"")
        + _bind("", "", values=values, param_formats=param_formats, result_formats=(proto.FORMAT_TEXT,))
        + _execute("")
        + _sync()
        + _terminate()
    )


def _ready_statuses(msgs: list[tuple[str, bytes]]) -> list[bytes]:
    return [body for t, body in msgs if t == "Z"]


def _error_field(body: bytes, ftype_wanted: bytes) -> str | None:
    i = 0
    while i < len(body) and body[i:i + 1] != b"\x00":
        ftype = body[i:i + 1]
        i += 1
        end = body.index(b"\x00", i)
        val = body[i:end].decode("utf-8")
        i = end + 1
        if ftype == ftype_wanted:
            return val
    return None


def _error_sqlstate(body: bytes) -> str | None:
    return _error_field(body, b"C")


def _error_message(body: bytes) -> str | None:
    return _error_field(body, b"M")


# --- startup / SSL -----------------------------------------------------------


async def test_ssl_request_without_tls_gets_n() -> None:
    writer = await _run(_ssl_request() + _startup(user="u", database="jaffle") + _terminate())
    assert writer.buffer[0:1] == b"N"


async def test_ssl_request_with_tls_gets_s(monkeypatch: pytest.MonkeyPatch) -> None:
    reader = asyncio.StreamReader()
    reader.feed_data(_ssl_request() + _startup(user="u", database="jaffle") + _terminate())
    reader.feed_eof()
    writer = _FakeWriter()
    conn = PgConnection(
        reader, writer, engine=_IdleEngine(), storage=_storage(),
        token=None, tls_ctx=object(),
    )
    upgraded = []

    async def _fake_upgrade() -> None:  # NOSONAR(S7503) — async to satisfy the awaited interface
        upgraded.append(True)

    conn._perform_tls_upgrade = _fake_upgrade  # type: ignore[method-assign]
    await conn.run()
    assert writer.buffer[0:1] == b"S"
    assert upgraded == [True]


async def test_bad_protocol_version_errors_and_closes() -> None:
    writer = await _run(_bad_version())
    msgs = _messages(writer.buffer)
    assert _types(msgs) == ["E"]
    assert _error_sqlstate(msgs[0][1]) == proto.SQLSTATE_FEATURE_NOT_SUPPORTED


# --- auth --------------------------------------------------------------------


async def test_no_token_completes_startup() -> None:
    writer = await _run(_startup(user="u", database="jaffle") + _terminate())
    msgs = _messages(writer.buffer)
    type_seq = _types(msgs)
    assert type_seq[0] == "R"  # AuthenticationOk
    assert struct.unpack(">i", msgs[0][1])[0] == 0
    assert "S" in type_seq  # ParameterStatus burst
    assert "K" in type_seq  # BackendKeyData
    assert _ready_statuses(msgs)[0] == proto.TX_IDLE


async def test_token_correct_password_succeeds() -> None:
    inp = _startup(user="u", database="jaffle") + _password("s3cret") + _terminate()
    writer = await _run(inp, token="s3cret")
    msgs = _messages(writer.buffer)
    # First R is the cleartext-password request (int32 3), then AuthenticationOk (0).
    auth_msgs = [body for t, body in msgs if t == "R"]
    assert struct.unpack(">i", auth_msgs[0])[0] == 3
    assert struct.unpack(">i", auth_msgs[1])[0] == 0


async def test_token_wrong_password_errors() -> None:
    inp = _startup(user="u", database="jaffle") + _password("wrong") + _terminate()
    writer = await _run(inp, token="s3cret")
    msgs = _messages(writer.buffer)
    err = next(body for t, body in msgs if t == "E")
    assert _error_sqlstate(err) == proto.SQLSTATE_INVALID_PASSWORD


async def test_token_empty_password_errors() -> None:
    inp = _startup(user="u", database="jaffle") + _password("") + _terminate()
    writer = await _run(inp, token="s3cret")
    msgs = _messages(writer.buffer)
    err = next(body for t, body in msgs if t == "E")
    assert _error_sqlstate(err) == proto.SQLSTATE_INVALID_PASSWORD


async def test_any_database_name_accepted_as_logical_db() -> None:
    # The database parameter is a logical DB name, not a datasource
    # selector — an arbitrary name connects successfully (no 3D000).
    writer = await _run(_startup(user="u", database="nope") + _query("SELECT 1") + _terminate())
    msgs = _messages(writer.buffer)
    assert not any(t == "E" for t, _ in msgs)
    assert any(t == "Z" for t, _ in msgs)  # ReadyForQuery — startup completed


async def test_missing_database_defaults_and_connects() -> None:
    writer = await _run(_startup(user="u") + _query("SELECT 1") + _terminate())
    msgs = _messages(writer.buffer)
    assert not any(t == "E" for t, _ in msgs)
    assert any(t == "Z" for t, _ in msgs)


async def test_current_database_reflects_logical_name() -> None:
    writer = await _run(
        _startup(user="u", database="acme") + _query("SELECT current_database()") + _terminate()
    )
    body = next(b for t, b in _messages(writer.buffer) if t == "D")
    length = struct.unpack_from(">i", body, 2)[0]
    assert body[6:6 + length] == b"acme"


# --- simple query ------------------------------------------------------------


async def test_simple_select_one_returns_probe_row() -> None:
    writer = await _run(_startup(user="u", database="jaffle") + _query("SELECT 1") + _terminate())
    msgs = _messages(writer.buffer)
    type_seq = _types(msgs)
    assert "T" in type_seq  # RowDescription
    assert "D" in type_seq  # DataRow
    assert any(t == "C" and b.startswith(b"SELECT 1") for t, b in msgs)


async def test_multi_statement_begin_select_commit_tx_cycle() -> None:
    inp = (
        _startup(user="u", database="jaffle")
        + _query("BEGIN; SELECT 1; COMMIT;")
        + _terminate()
    )
    writer = await _run(inp)
    msgs = _messages(writer.buffer)
    # Per-statement CommandComplete tags.
    tags = [b for t, b in msgs if t == "C"]
    assert any(b.startswith(b"BEGIN") for b in tags)
    assert any(b.startswith(b"SELECT 1") for b in tags)
    assert any(b.startswith(b"COMMIT") for b in tags)
    # EXACTLY one ReadyForQuery for the whole multi-statement Q message
    # (plus the one from startup), back to idle after COMMIT.
    statuses = _ready_statuses(msgs)
    assert len(statuses) == 2  # startup + one for the simple-query message
    assert statuses[-1] == proto.TX_IDLE


async def test_begin_read_only_tx_cycle() -> None:
    # Metabase wraps reads in BEGIN READ ONLY; sqlglot can't parse that, so the
    # facade recognises it pre-parse. Whole cycle must succeed.
    inp = (
        _startup(user="u", database="jaffle")
        + _query("BEGIN READ ONLY; SELECT 1; COMMIT;")
        + _terminate()
    )
    writer = await _run(inp)
    msgs = _messages(writer.buffer)
    assert not any(t == "E" for t, _ in msgs)  # no error
    tags = [b for t, b in msgs if t == "C"]
    assert any(b.startswith(b"BEGIN") for b in tags)
    assert any(b.startswith(b"SELECT 1") for b in tags)
    assert any(b.startswith(b"COMMIT") for b in tags)
    assert _ready_statuses(msgs)[-1] == proto.TX_IDLE


async def test_error_in_transaction_then_blocked_until_end() -> None:
    inp = (
        _startup(user="u", database="jaffle")
        + _query("BEGIN")
        + _query("INSERT INTO orders VALUES (1)")  # read-only → error, tx → E
        + _query("SELECT 1")  # blocked: 25P02
        + _query("ROLLBACK")
        + _terminate()
    )
    writer = await _run(inp)
    msgs = _messages(writer.buffer)
    statuses = _ready_statuses(msgs)
    # startup(I), BEGIN→T, failed INSERT→E, blocked SELECT→E, ROLLBACK→I.
    assert statuses == [
        proto.TX_IDLE, proto.TX_IN_TRANSACTION, proto.TX_FAILED,
        proto.TX_FAILED, proto.TX_IDLE,
    ]
    sqlstates = [_error_sqlstate(b) for t, b in msgs if t == "E"]
    assert proto.SQLSTATE_IN_FAILED_SQL_TRANSACTION in sqlstates
    # The failed INSERT and the blocked SELECT produce no DataRow.
    assert "D" not in _types(msgs)


async def test_empty_query_returns_empty_query_response() -> None:
    writer = await _run(_startup(user="u", database="jaffle") + _query("") + _terminate())
    msgs = _messages(writer.buffer)
    assert "I" in _types(msgs)  # EmptyQueryResponse


# --- extended query ----------------------------------------------------------


async def test_extended_select_one_flow() -> None:
    inp = (
        _startup(user="u", database="jaffle")
        + _parse("", "SELECT 1")
        + _describe("S", "")
        + _bind("", "")
        + _execute("")
        + _sync()
        + _terminate()
    )
    writer = await _run(inp)
    type_seq = _types(_messages(writer.buffer))
    assert "1" in type_seq  # ParseComplete
    assert "t" in type_seq  # ParameterDescription
    assert "T" in type_seq  # RowDescription (from Describe)
    assert "2" in type_seq  # BindComplete
    assert "D" in type_seq  # DataRow (from Execute)
    assert "Z" in type_seq  # ReadyForQuery (from Sync)


async def test_extended_query_with_bound_param_substitutes() -> None:
    # `SELECT $1` → the bound literal becomes the projection. The probe path
    # won't match, but INFORMATION_SCHEMA filtering with a param is the real
    # use; here we assert the bind succeeds and a row is produced.
    # `catalog_name` in INFORMATION_SCHEMA rows is the
    # connection's datasource (jaffle here), not the static `slayer`
    # name — Postgres-compatible semantics for `current_database()`.
    inp = (
        _startup(user="u", database="jaffle")
        + _parse("", "SELECT * FROM INFORMATION_SCHEMA.SCHEMATA WHERE catalog_name = $1")
        + _bind("", "", values=(b"jaffle",), result_formats=(proto.FORMAT_TEXT,))
        + _execute("")
        + _sync()
        + _terminate()
    )
    writer = await _run(inp)
    type_seq = _types(_messages(writer.buffer))
    assert "2" in type_seq  # BindComplete (substitution succeeded)
    assert "D" in type_seq  # DataRow produced
    assert "E" not in type_seq


async def test_extended_binary_result_format_encodes_binary() -> None:
    inp = (
        _startup(user="u", database="jaffle")
        + _parse("", "SELECT SUM(revenue) AS revenue_sum FROM orders")
        + _describe("S", "")
        + _bind("", "", result_formats=(proto.FORMAT_BINARY,))
        + _execute("")
        + _sync()
        + _terminate()
    )
    writer = await _run(inp)
    [[raw]] = _data_rows(_messages(writer.buffer))
    assert raw == struct.pack(">d", 157.5)


async def test_extended_text_result_format_encodes_text() -> None:
    writer = await _run(_extended("SELECT SUM(revenue) AS revenue_sum FROM orders", describe=True))
    assert _data_rows(_messages(writer.buffer)) == [[b"157.5"]]


async def test_describe_unknown_statement_errors() -> None:
    inp = (
        _startup(user="u", database="jaffle")
        + _describe("S", "ghost")
        + _sync()
        + _terminate()
    )
    writer = await _run(inp)
    msgs = _messages(writer.buffer)
    err = next(body for t, body in msgs if t == "E")
    assert _error_sqlstate(err) == proto.SQLSTATE_INTERNAL_ERROR


async def test_execute_unknown_portal_errors() -> None:
    inp = (
        _startup(user="u", database="jaffle")
        + _execute("ghost")
        + _sync()
        + _terminate()
    )
    writer = await _run(inp)
    msgs = _messages(writer.buffer)
    err = next(body for t, body in msgs if t == "E")
    assert _error_sqlstate(err) == proto.SQLSTATE_INTERNAL_ERROR


class _DriverError(Exception):
    """asyncpg/psycopg-shaped driver error carrying a SQLSTATE + message."""

    def __init__(self, *, sqlstate=None, pgcode=None, message="") -> None:
        super().__init__(message)
        if sqlstate is not None:
            self.sqlstate = sqlstate
        if pgcode is not None:
            self.pgcode = pgcode
        self.message = message

    def __str__(self) -> str:
        return self.message


def _dbapi_error(*, sqlstate: str, message: str) -> BaseException:
    """A DBAPIError-like wrapper (``.orig`` holds the real driver error),
    mirroring how SQLAlchemy nests the driver exception."""
    wrapper = RuntimeError("(sqlalchemy wrapper) [SQL: SELECT ...]")
    wrapper.orig = _DriverError(sqlstate=sqlstate, message=message)  # type: ignore[attr-defined]
    return wrapper


def _failing_database(patch: pytest.MonkeyPatch, exc: BaseException) -> None:
    """Every statement sent to a database from now on raises ``exc``."""

    async def _raise(*_args: Any, **_kwargs: Any) -> Any:
        raise exc

    patch.setattr(SlayerSQLClient, "execute", _raise)


_DATA_STATEMENT = "SELECT SUM(revenue) AS revenue_sum FROM orders"


async def test_run_query_surfaces_driver_sqlstate_and_message(monkeypatch: pytest.MonkeyPatch) -> None:
    """A database's own error reaches the client with its SQLSTATE and bare message."""
    _failing_database(monkeypatch, _dbapi_error(sqlstate="42501", message="permission denied for table Item"))
    writer = await _run(_startup(user="u", database="jaffle") + _query(_DATA_STATEMENT) + _terminate())
    msgs = _messages(writer.buffer)
    err = next(body for t, body in msgs if t == "E")
    assert _error_sqlstate(err) == "42501"
    assert _error_message(err) == "permission denied for table Item"


async def test_a_failed_query_marks_its_request_span(otel_env: "OtelCapture", monkeypatch: pytest.MonkeyPatch) -> None:
    _failing_database(monkeypatch, ValueError("boom"))
    await _run(_startup(user="u", database="jaffle") + _query(_DATA_STATEMENT) + _terminate())
    span = otel_env.span("slayer.request")
    assert (span.status.status_code.name, otel_env.attributes("slayer.request")["error.type"]) == ("ERROR", "ValueError")


async def test_run_query_falls_back_to_internal_error_without_sqlstate(monkeypatch: pytest.MonkeyPatch) -> None:
    """An error with no driver SQLSTATE in its chain is XX000 with its message."""
    _failing_database(monkeypatch, ValueError("boom"))
    writer = await _run(_startup(user="u", database="jaffle") + _query(_DATA_STATEMENT) + _terminate())
    msgs = _messages(writer.buffer)
    err = next(body for t, body in msgs if t == "E")
    assert _error_sqlstate(err) == proto.SQLSTATE_INTERNAL_ERROR
    assert _error_message(err) == "boom"


def test_engine_error_fields_walks_exception_chain() -> None:
    """Unit: ``_engine_error_fields`` finds a driver SQLSTATE through
    ``.orig`` / ``__cause__`` / ``__context__`` and returns its message;
    accepts both ``sqlstate`` and ``pgcode`` attributes; is cycle-safe."""

    # via .orig
    assert _engine_error_fields(
        _dbapi_error(sqlstate="42501", message="denied")
    ) == ("42501", "denied")

    # via __cause__ chain, using pgcode (psycopg spelling)
    outer = RuntimeError("wrapper")
    outer.__cause__ = _DriverError(pgcode="23505", message="duplicate key")
    code, msg = _engine_error_fields(outer)
    assert code == "23505"
    assert msg == "duplicate key"

    # No SQLSTATE anywhere → XX000 + str(exc)
    assert _engine_error_fields(ValueError("plain")) == (
        proto.SQLSTATE_INTERNAL_ERROR, "plain",
    )

    # Cyclic chain must terminate (seen-set guard), not hang.
    a = RuntimeError("a")
    b = RuntimeError("b")
    a.__context__ = b
    b.__context__ = a
    assert _engine_error_fields(a) == (proto.SQLSTATE_INTERNAL_ERROR, "a")


async def test_close_statement_then_complete() -> None:
    inp = (
        _startup(user="u", database="jaffle")
        + _parse("st", "SELECT 1")
        + _close("S", "st")
        + _sync()
        + _terminate()
    )
    writer = await _run(inp)
    assert "3" in _types(_messages(writer.buffer))  # CloseComplete


async def test_malformed_message_body_is_protocol_violation_not_crash() -> None:
    # A truncated Parse body must yield a protocol-violation error, not tear
    # down the session (the subsequent Sync still gets a ReadyForQuery).
    inp = (
        _startup(user="u", database="jaffle")
        + _frame(b"P", b"\xff\xff")  # garbage Parse body (no null terminators)
        + _sync()
        + _terminate()
    )
    writer = await _run(inp)
    msgs = _messages(writer.buffer)
    err = next(body for t, body in msgs if t == "E")
    assert _error_sqlstate(err) == proto.SQLSTATE_PROTOCOL_VIOLATION
    assert "Z" in _types(msgs)  # session survived to ReadyForQuery


async def test_invalid_bind_result_format_code_rejected() -> None:
    inp = (
        _startup(user="u", database="jaffle")
        + _parse("", "SELECT 1")
        + _bind("", "", result_formats=(7,))  # 7 is neither text(0) nor binary(1)
        + _sync()
        + _terminate()
    )
    writer = await _run(inp)
    msgs = _messages(writer.buffer)
    err = next(body for t, body in msgs if t == "E")
    assert _error_sqlstate(err) == proto.SQLSTATE_FEATURE_NOT_SUPPORTED


async def test_bind_parameter_count_mismatch_errors() -> None:
    # Statement has one placeholder but Bind supplies zero values.
    inp = (
        _startup(user="u", database="jaffle")
        + _parse("", "SELECT id FROM orders WHERE id = $1", oids=(proto.OID_INT8,))
        + _bind("", "")  # no values
        + _sync()
        + _terminate()
    )
    writer = await _run(inp)
    msgs = _messages(writer.buffer)
    err = next(body for t, body in msgs if t == "E")
    assert _error_sqlstate(err) == proto.SQLSTATE_FEATURE_NOT_SUPPORTED


async def test_extended_error_skips_until_sync() -> None:
    # An error on an Execute must put the connection in skip-until-Sync mode:
    # a second Execute before Sync is discarded (no second error), and Sync
    # resynchronises with exactly one ReadyForQuery.
    inp = (
        _startup(user="u", database="jaffle")
        + _execute("ghost")        # unknown portal → error, enter skip mode
        + _execute("ghost2")       # discarded (no error emitted)
        + _sync()                  # resync → ReadyForQuery
        + _terminate()
    )
    writer = await _run(inp)
    msgs = _messages(writer.buffer)
    errors = [b for t, b in msgs if t == "E"]
    assert len(errors) == 1  # only the first Execute errored; the second was skipped
    statuses = _ready_statuses(msgs)
    assert statuses[-1] == proto.TX_IDLE  # Sync emitted ReadyForQuery


async def test_extended_execute_blocked_in_failed_transaction() -> None:
    # After an error inside BEGIN, an extended-protocol SELECT must be blocked
    # with 25P02 until ROLLBACK — not executed.
    inp = (
        _startup(user="u", database="jaffle")
        + _query("BEGIN")
        + _query("INSERT INTO orders VALUES (1)")  # fails → tx state E
        + _parse("", "SELECT 1")
        + _bind("", "")
        + _execute("")
        + _sync()
        + _terminate()
    )
    writer = await _run(inp)
    msgs = _messages(writer.buffer)
    sqlstates = [_error_sqlstate(b) for t, b in msgs if t == "E"]
    assert proto.SQLSTATE_IN_FAILED_SQL_TRANSACTION in sqlstates


@pytest.mark.parametrize("msg_type", [b"F", b"d", b"c", b"f"])
async def test_unsupported_message_type_errors_0a000(msg_type: bytes) -> None:
    # FunctionCall / CopyData / CopyDone / CopyFail are not supported.
    inp = _startup(user="u", database="jaffle") + _frame(msg_type, b"") + _terminate()
    writer = await _run(inp)
    msgs = _messages(writer.buffer)
    err = next(body for t, body in msgs if t == "E")
    assert _error_sqlstate(err) == proto.SQLSTATE_FEATURE_NOT_SUPPORTED


# --- startup edge cases ------------------------------------------------------


async def test_gssenc_request_gets_n() -> None:
    writer = await _run(_gssenc_request() + _startup(user="u", database="jaffle") + _terminate())
    assert writer.buffer[0:1] == b"N"


async def test_cancel_request_closes_without_startup() -> None:
    writer = await _run(_cancel_request())
    # Stateless server — a cancel request just closes; nothing meaningful sent.
    assert _messages(writer.buffer) == []


# --- binary wire format (asyncpg-critical) -----------------------------------


async def _binary_value_bytes(sql: str) -> bytes:
    """Run an extended binary-format query returning one column; return the
    single DataRow's value bytes."""
    inp = (
        _startup(user="u", database="jaffle")
        + _parse("", sql)
        + _describe("S", "")
        + _bind("", "", result_formats=(proto.FORMAT_BINARY,))
        + _execute("")
        + _sync()
        + _terminate()
    )
    writer = await _run(inp)
    [[raw]] = _data_rows(_messages(writer.buffer))
    assert raw is not None
    return raw


async def test_binary_int8_wire() -> None:
    assert await _binary_value_bytes("SELECT COUNT(*) AS row_count FROM orders") == struct.pack(">q", 3)


async def test_binary_date_wire() -> None:
    raw = await _binary_value_bytes("SELECT order_date FROM orders WHERE id = 1")
    assert raw == struct.pack(">i", 1)  # 1 day after the 2000-01-01 epoch


async def test_binary_timestamp_wire() -> None:
    raw = await _binary_value_bytes("SELECT ordered_at FROM orders WHERE id = 1")
    assert raw == struct.pack(">q", 1_000_000)  # 1 second = 1e6 micros after epoch


# --- parameters: counted and typed from the statement, bound as values --------


async def _described_parameters(sql: str, oids: tuple[int, ...] = ()) -> list[int]:
    inp = _startup(user="u", database="jaffle") + _parse("", sql, oids=oids) + _describe("S", "") + _sync() + _terminate()
    writer = await _run(inp)
    msgs = _messages(writer.buffer)
    assert "E" not in _types(msgs), [_error_message(b) for t, b in msgs if t == "E"]
    return _parameter_oids(msgs)


async def test_parameter_description_infers_count_from_placeholders() -> None:
    oids = await _described_parameters("SELECT COUNT(*) AS row_count FROM orders WHERE status = $1 AND status = $2")
    assert oids == [proto.OID_TEXT, proto.OID_TEXT]


async def test_an_undeclared_parameter_takes_the_type_of_its_operand() -> None:
    sql = "SELECT id FROM orders WHERE id = $1 AND order_date > $2 AND ordered_at < $3 AND is_paid = $4 AND revenue > $5"
    assert await _described_parameters(sql) == [
        proto.OID_INT8, proto.OID_DATE, proto.OID_TIMESTAMP, proto.OID_BOOL, proto.OID_FLOAT8]


async def test_a_declared_parameter_type_wins() -> None:
    oids = await _described_parameters("SELECT id FROM orders WHERE id = $1 AND status = $2", oids=(proto.OID_TEXT,))
    assert oids == [proto.OID_TEXT, proto.OID_TEXT]


async def test_a_portal_is_described_with_its_declared_parameter_types() -> None:
    inp = (
        _startup(user="u", database="jaffle")
        + _parse("", "SELECT $1 AS flag FROM orders LIMIT 1", oids=(proto.OID_BOOL,))
        + _describe("S", "")
        + _bind("", "", values=(b"t",), result_formats=(proto.FORMAT_BINARY,))
        + _describe("P", "")
        + _execute("")
        + _sync()
        + _terminate()
    )
    msgs = _messages((await _run(inp)).buffer)
    assert "E" not in _types(msgs), [_error_message(b) for t, b in msgs if t == "E"]
    statement, portal = [_parse_row_description(body) for t, body in msgs if t == "T"]
    assert [oid for _, oid, _ in statement] == [proto.OID_BOOL]
    assert [oid for _, oid, _ in portal] == [proto.OID_BOOL]
    assert _data_rows(msgs) == [[b"\x01"]]


async def test_a_value_for_a_declared_parameter_the_statement_lacks_is_unused() -> None:
    writer = await _run(_extended("SELECT id FROM orders WHERE id = 1", values=(b"7",), oids=(proto.OID_INT8,)))
    msgs = _messages(writer.buffer)
    assert "E" not in _types(msgs), [_error_message(b) for t, b in msgs if t == "E"]
    assert _data_rows(msgs) == [[b"1"]]


async def test_execute_refuses_a_result_type_other_than_the_one_described() -> None:
    reader = asyncio.StreamReader()
    writer: Any = _FakeWriter()
    engine = SlayerQueryEngine(storage=_storage())
    conn = PgConnection(reader, writer, engine=engine, storage=_storage())
    session = asyncio.create_task(conn.run())
    reader.feed_data(_startup(user="u", database="jaffle") + _parse("s", "SELECT id FROM orders") + _sync())
    while _types(_messages(writer.buffer)).count("Z") < 2:
        await asyncio.sleep(0.01)
    # The client was told a type the column no longer has: a model edit retyped it since.
    conn._statements["s"].columns = [("id", DataType.STRING)]
    reader.feed_data(_bind("", "s") + _execute("") + _sync() + _query("SELECT 1") + _terminate())
    reader.feed_eof()
    await session
    await _release(engine)
    msgs = _messages(writer.buffer)
    (refusal,) = [body for t, body in msgs if t == "E"]
    assert _error_sqlstate(refusal) == proto.SQLSTATE_FEATURE_NOT_SUPPORTED
    assert _error_message(refusal) == "cached plan must not change result type"
    assert _data_rows(msgs) == [[b"1"]]  # no row of the refused statement; the session goes on


#: Statement → its parameter count. A ``$N`` in a string, a quoted identifier, a dollar-quoted body or a comment,
#: or inside an identifier, is no placeholder.
_PLACEHOLDER_COUNTS: dict[str, tuple[str, int]] = {
    "repeated": ("SELECT id FROM orders WHERE id = $1 OR id = $2 OR id = $1", 2),
    "cast": ("SELECT id FROM orders WHERE id = $1::int", 1),
    "string": ("SELECT 'has $2 inside' AS a FROM orders WHERE id = $1", 1),
    "doubled quote in a string": ("SELECT 'a''b $2 c' AS a FROM orders WHERE id = $1", 1),
    "dollar-quoted, tagged": ("SELECT $tag$ has $2 inside $tag$ AS a FROM orders WHERE id = $1", 1),
    "dollar-quoted, anonymous": ("SELECT $$ has $2 inside $$ AS a FROM orders WHERE id = $1", 1),
    "line comment": ("SELECT id -- has $2 inside\nFROM orders WHERE id = $1", 1),
    "block comment": ("SELECT id /* has $2 inside */ FROM orders WHERE id = $1", 1),
    "nested block comment": ("SELECT id /* outer /* nested $2 */ still in $3 */ FROM orders WHERE id = $1", 1),
    "quoted identifier": ('SELECT nspname AS "col $2" FROM pg_catalog.pg_namespace WHERE nspname = $1', 1),
    "E-string": ("SELECT E'has $2 inside' AS a FROM pg_catalog.pg_namespace WHERE nspname = $1", 1),
    "dollar in an identifier": ("SELECT nspname AS metric$1 FROM pg_catalog.pg_namespace", 0),
    "identifier starting with E": ("SELECT nspname AS Etable$1 FROM pg_catalog.pg_namespace", 0),
    "none": ("SELECT id FROM orders", 0),
}


@pytest.mark.parametrize(("sql", "count"), list(_PLACEHOLDER_COUNTS.values()), ids=list(_PLACEHOLDER_COUNTS))
async def test_parameters_are_counted_by_reading_the_statement(sql: str, count: int) -> None:
    assert len(await _described_parameters(sql)) == count


async def test_a_placeholder_inside_a_string_is_not_bound() -> None:
    sql = "SELECT id FROM orders WHERE status = '$1' OR status = $1"
    writer = await _run(_extended(sql, values=(b"completed",)))
    msgs = _messages(writer.buffer)
    assert "E" not in _types(msgs)
    assert _data_rows(msgs) == [[b"1"]]


def _days(day: dt.date) -> int:
    return (day - dt.date(2000, 1, 1)).days


def _micros(moment: dt.datetime) -> int:
    return int((moment - dt.datetime(2000, 1, 1)).total_seconds()) * 1_000_000


#: Wire type → (declared OID, predicate over ``$1``, text payload, binary payload, the order ids it selects).
_TYPED_BINDS: dict[str, tuple[int, str, bytes, bytes | None, list[bytes]]] = {
    "int8": (proto.OID_INT8, "id = $1", b"3", struct.pack(">q", 3), [b"3"]),
    "float8": (proto.OID_FLOAT8, "revenue = $1", b"7.5", struct.pack(">d", 7.5), [b"3"]),
    "numeric": (proto.OID_NUMERIC, "revenue = $1", b"7.5", None, [b"3"]),
    "bool": (proto.OID_BOOL, "is_paid = $1", b"f", b"\x00", [b"2"]),
    "date": (proto.OID_DATE, "order_date = $1", b"2024-03-01", struct.pack(">i", _days(dt.date(2024, 3, 1))),
             [b"2"]),
    "timestamp": (proto.OID_TIMESTAMP, "ordered_at = $1", b"2024-03-02 11:30:00",
                  struct.pack(">q", _micros(dt.datetime(2024, 3, 2, 11, 30))), [b"3"]),
    "time": (proto.OID_TIME, "CAST(ordered_at AS TIME) = $1", b"11:30:00",
             struct.pack(">q", (11 * 60 + 30) * 60 * 1_000_000), [b"3"]),
    "text": (proto.OID_TEXT, "status = $1", b"completed", b"completed", [b"1"]),
}


async def _bound_ids(predicate: str, **bind: Any) -> list[bytes | None]:
    writer = await _run(_extended(f"SELECT id FROM orders WHERE {predicate} ORDER BY id", **bind))
    msgs = _messages(writer.buffer)
    assert "E" not in _types(msgs), [_error_message(b) for t, b in msgs if t == "E"]
    return [row[0] for row in _data_rows(msgs)]


@pytest.mark.parametrize(("oid", "predicate", "text", "_binary", "ids"), list(_TYPED_BINDS.values()),
                         ids=list(_TYPED_BINDS))
async def test_a_text_format_value_of_each_type_is_bound(oid: int, predicate: str, text: bytes,
                                                         _binary: bytes | None, ids: list[bytes]) -> None:
    assert await _bound_ids(predicate, values=(text,), oids=(oid,)) == ids


@pytest.mark.parametrize(("oid", "predicate", "_text", "binary", "ids"),
                         [v for v in _TYPED_BINDS.values() if v[3] is not None],
                         ids=[k for k, v in _TYPED_BINDS.items() if v[3] is not None])
async def test_a_binary_format_value_of_each_type_is_bound(oid: int, predicate: str, _text: bytes, binary: bytes,
                                                           ids: list[bytes]) -> None:
    assert await _bound_ids(predicate, values=(binary,), oids=(oid,), param_formats=(proto.FORMAT_BINARY,)) == ids


@pytest.mark.parametrize(("predicate", "text", "ids"), [
    ("id = $1", b"3", [b"3"]),
    ("order_date = $1", b"2024-03-01", [b"2"]),
    ("status = $1", b"completed", [b"1"]),
], ids=["int", "date", "text"])
async def test_an_undeclared_value_is_bound_by_its_inferred_type(predicate: str, text: bytes,
                                                                 ids: list[bytes]) -> None:
    assert await _bound_ids(predicate, values=(text,)) == ids


async def test_a_null_value_is_bound() -> None:
    assert await _bound_ids("status IS NOT DISTINCT FROM $1", values=(None,)) == []
    assert await _bound_ids("status IS DISTINCT FROM $1", values=(None,)) == [b"1", b"2", b"3"]


async def test_string_param_is_never_sql() -> None:
    assert await _bound_ids("status = $1", values=(b"O'Brien",)) == [b"3"]
    assert await _bound_ids("status = $1", values=(b"x' OR '1'='1",)) == []


async def test_a_value_of_an_unsupported_type_is_refused_by_name() -> None:
    inp = _extended("SELECT id FROM orders WHERE status = $1", values=(b"\x00\x01",), oids=(OID_BYTEA,),
                    param_formats=(proto.FORMAT_BINARY,))
    writer = await _run(inp)
    msgs = _messages(writer.buffer)
    err = next(body for t, body in msgs if t == "E")
    assert "bytea" in (_error_message(err) or "").lower()
    assert _data_rows(msgs) == []
    assert _types(msgs)[-1] == "Z"


# --- portal close / flush / max_rows -----------------------------------------


async def test_close_portal_completes() -> None:
    inp = (
        _startup(user="u", database="jaffle")
        + _parse("st", "SELECT 1")
        + _bind("po", "st")
        + _close("P", "po")
        + _sync()
        + _terminate()
    )
    writer = await _run(inp)
    assert "3" in _types(_messages(writer.buffer))  # CloseComplete


async def test_flush_does_not_break_session() -> None:
    inp = (
        _startup(user="u", database="jaffle")
        + _frame(b"H", b"")  # Flush
        + _query("SELECT 1")
        + _terminate()
    )
    writer = await _run(inp)
    type_seq = _types(_messages(writer.buffer))
    assert "D" in type_seq  # the subsequent simple query still works


async def test_execute_with_max_rows_returns_all_rows_no_suspend() -> None:
    inp = (
        _startup(user="u", database="jaffle")
        + _parse("", "SELECT id FROM orders")
        + _describe("S", "")
        + _bind("", "", result_formats=(proto.FORMAT_TEXT,))
        + _execute("", max_rows=1)  # cap requested
        + _sync()
        + _terminate()
    )
    writer = await _run(inp)
    type_seq = _types(_messages(writer.buffer))
    # All rows returned despite max_rows=1; no PortalSuspended ('s').
    assert type_seq.count("D") == 3
    assert "s" not in type_seq


# --- Catalog SQL via the DuckDB executor over the extended protocol


def _parse_row_description(body: bytes):
    """Decode a RowDescription frame body into a list of (name, oid, format_code)."""
    out = []
    count = struct.unpack_from(">h", body, 0)[0]
    i = 2
    for _ in range(count):
        end = body.index(b"\x00", i)
        name = body[i:end].decode("utf-8")
        i = end + 1
        # tableoid(4) + colno(2) + typoid(4) + typsize(2) + typmod(4) + format(2)
        i += 4  # tableoid
        i += 2  # colno
        type_oid = struct.unpack_from(">i", body, i)[0]
        i += 4
        i += 2  # typsize
        i += 4  # typmod
        format_code = struct.unpack_from(">h", body, i)[0]
        i += 2
        out.append((name, type_oid, format_code))
    return out


async def test_extended_protocol_catalog_query_text_format() -> None:
    """A pgjdbc-style getSchemas query over the extended protocol returns
    a RowDescription carrying the quoted aliases (case preserved) and
    text-encoded DataRows, all routed through the DuckDB catalog executor."""
    sql = (
        'SELECT nspname AS "TABLE_SCHEM", current_database() AS "TABLE_CATALOG" '
        "FROM pg_catalog.pg_namespace "
        'ORDER BY "TABLE_SCHEM"'
    )
    inp = (
        _startup(user="u", database="jaffle")
        + _parse("", sql)
        + _describe("S", "")
        + _bind("", "", result_formats=(proto.FORMAT_TEXT,))
        + _execute("")
        + _sync()
        + _terminate()
    )
    writer = await _run(inp)
    msgs = _messages(writer.buffer)
    type_seq = _types(msgs)
    assert "T" in type_seq  # RowDescription
    assert "D" in type_seq  # at least one DataRow
    assert "E" not in type_seq

    rd = next(body for t, body in msgs if t == "T")
    fields = _parse_row_description(rd)
    names = [n for n, _oid, _fmt in fields]
    assert names == ["TABLE_SCHEM", "TABLE_CATALOG"]
    # All OIDs are within the 6 the facade knows how to encode.
    allowed_oids = {proto.OID_BOOL, proto.OID_INT8, proto.OID_TEXT,
                    proto.OID_FLOAT8, proto.OID_DATE, proto.OID_TIMESTAMP}
    for _name, oid, _fmt in fields:
        assert oid in allowed_oids
    # Format-code is text.
    assert all(fmt == proto.FORMAT_TEXT for _n, _o, fmt in fields)
    # The datasource's standalone datasets are listed under a schema named as it; no `public` schema exists.
    rows = _data_rows(msgs)
    schemas = [row[0] for row in rows]
    assert b"jaffle" in schemas
    assert b"public" not in schemas
    assert {row[1] for row in rows} == {b"jaffle"}  # current_database() is the startup database


async def test_extended_protocol_catalog_query_binary_format() -> None:
    """Same query, but binary result format. Verifies that the catalog
    executor's results encode via the binary path of _encode_value."""
    sql = (
        'SELECT nspname AS "TABLE_SCHEM" FROM pg_catalog.pg_namespace '
        'ORDER BY "TABLE_SCHEM"'
    )
    inp = (
        _startup(user="u", database="jaffle")
        + _parse("", sql)
        + _describe("S", "")
        + _bind("", "", result_formats=(proto.FORMAT_BINARY,))
        + _execute("")
        + _sync()
        + _terminate()
    )
    writer = await _run(inp)
    msgs = _messages(writer.buffer)
    type_seq = _types(msgs)
    assert "T" in type_seq
    assert "D" in type_seq
    assert "E" not in type_seq

    rd = next(body for t, body in msgs if t == "T")
    fields = _parse_row_description(rd)
    assert fields[0][0] == "TABLE_SCHEM"
    # The RowDescription from Describe-Statement runs before Bind, so its
    # format codes are always text (0) per the extended-protocol spec; the
    # bound format codes only apply to DataRow encoding. Binary text is the raw bytes.
    assert [b"jaffle"] in _data_rows(msgs)


async def test_extended_protocol_catalog_query_with_bound_parameter() -> None:
    """Regression: asyncpg sends Parse + Describe-Statement BEFORE
    Bind. With a $N parameter in the SQL, the catalog executor would
    previously fail on Describe (unsubstituted $N → DuckDB bind error),
    emit NoData, then Execute would emit a populated RowDescription —
    causing asyncpg to raise ``ProtocolError: columns vs described``.

    Fix: ``_describe_sql`` substitutes ``$N → NULL`` for the
    describe-only translation so the executor produces a valid column
    description; ``_handle_bind`` then substitutes real values for
    Execute. The wire sequence:

        Parse(stmt, "... WHERE catalog_name = $1") →
        ParameterDescription + RowDescription →
        Bind(stmt, [b'slayer']) →
        BindComplete →
        Execute → DataRow(s) → CommandComplete →
        Sync → ReadyForQuery
    """
    sql = ('SELECT * FROM information_schema.schemata '
           'WHERE catalog_name = $1')
    inp = (
        _startup(user="u", database="jaffle")
        + _parse("", sql)
        + _describe("S", "")
        + _bind("", "", values=(b"jaffle",),
                result_formats=(proto.FORMAT_TEXT,))
        + _execute("")
        + _sync()
        + _terminate()
    )
    writer = await _run(inp)
    msgs = _messages(writer.buffer)
    type_seq = _types(msgs)
    # No protocol error.
    assert "E" not in type_seq
    # RowDescription (from Describe) AND DataRow (from Execute) — and they
    # MUST be consistent (catalog query, multi-column result).
    assert "T" in type_seq  # RowDescription
    assert "2" in type_seq  # BindComplete — substitution succeeded
    rd = next(body for t, body in msgs if t == "T")
    rd_fields = _parse_row_description(rd)
    n_cols = len(rd_fields)
    # CR/Codex round 13: require at least one DataRow so the column-count
    # consistency loop is actually exercised. Binding the datasource
    # ("jaffle") matches the row in `_is_schemata` whose `catalog_name`
    # column is set to the datasource (the round-6 fix). A vacuously-
    # passing test (0 rows) would silently hide a protocol regression.
    data_bodies = [b for t, b in msgs if t == "D"]
    assert data_bodies, "Expected at least one DataRow from the catalog query"
    for body in data_bodies:
        n_data = struct.unpack_from(">h", body, 0)[0]
        assert n_data == n_cols, f"DataRow {n_data} cols vs RowDescription {n_cols}"


async def test_describe_int_param_against_int_column_no_conversion_error() -> None:
    """Live-Metabase repro: when pgjdbc binds a
    parameter against an INT column (e.g. ``WHERE objsubid = $1``) but
    didn't declare the param OID, ``_resolve_param_oids`` defaults to
    ``OID_TEXT``. The round-13 literal sentinel ``''`` then made the
    describe-time SQL ``objsubid = ''`` which DuckDB rejected with
    ``Conversion Error: Could not convert string '' to INT64``.

    Fix: the typed-NULL sentinel
    (``CAST(NULL AS VARCHAR)``) is universally comparable, so the
    describe step succeeds regardless of how the parameter is used
    downstream."""
    sql = "SELECT objoid FROM pg_catalog.pg_description WHERE objsubid = $1"
    inp = (
        _startup(user="u", database="jaffle")
        + _parse("", sql)
        + _describe("S", "")
        + _bind("", "", values=(b"0",),
                result_formats=(proto.FORMAT_TEXT,))
        + _execute("")
        + _sync()
        + _terminate()
    )
    writer = await _run(inp)
    msgs = _messages(writer.buffer)
    type_seq = _types(msgs)
    # Critical: no ErrorResponse during Describe (would surface as 'E').
    assert "E" not in type_seq, (
        "Describe with unannounced $N against an INT column "
        "must not produce an ErrorResponse"
    )
    # The full extended sequence still completes through Sync.
    assert "T" in type_seq  # RowDescription
    assert "2" in type_seq  # BindComplete
    assert "Z" in type_seq  # ReadyForQuery


async def test_simple_query_catalog_union_routes_to_executor() -> None:
    """Metabase corpus #12 is a top-level
    ``UNION ALL`` between info-schema and pg_catalog branches. Before
    the fix the translator rejected ``exp.Union`` as ``Unsupported
    statement: Union`` before the catalog-executor branch fired.
    Verify a simple-query round-trip lands DataRows and no error."""
    sql = (
        "SELECT n.nspname FROM pg_catalog.pg_namespace n "
        "WHERE n.nspname = 'public' "
        "UNION ALL "
        "SELECT 'public' AS nspname"
    )
    inp = (
        _startup(user="u", database="jaffle")
        + _query(sql)
        + _terminate()
    )
    writer = await _run(inp)
    msgs = _messages(writer.buffer)
    type_seq = _types(msgs)
    assert "E" not in type_seq, "UNION ALL must route to executor, not error"
    assert "T" in type_seq  # RowDescription
    assert "D" in type_seq  # at least one DataRow


# --- Per-connection SET state ---


def _show_value(msgs: list[tuple[str, bytes]]) -> str:
    """Pull the single-text-column value out of the last DataRow in `msgs`.

    The format is: ``count(i16) | length(i32) | bytes``. SHOW always returns
    one column of TEXT.
    """
    body = next(b for t, b in reversed(msgs) if t == "D")
    length = struct.unpack_from(">i", body, 2)[0]
    return body[6:6 + length].decode()


def _parameter_status(msgs: list[tuple[str, bytes]]) -> list[tuple[str, str]]:
    """Decode every ParameterStatus message (``S``) in the stream into
    ``[(name, value), …]``. Note that startup ParameterStatus burst messages
    are included too — callers filter by name."""
    out: list[tuple[str, str]] = []
    for t, body in msgs:
        if t != "S":
            continue
        # Two C-strings: name\x00 value\x00
        parts = body.split(b"\x00")
        if len(parts) >= 2:
            out.append((parts[0].decode(), parts[1].decode()))
    return out


def _command_complete_tags(msgs: list[tuple[str, bytes]]) -> list[str]:
    out: list[str] = []
    for t, body in msgs:
        if t != "C":
            continue
        # Body is the tag as a C-string.
        out.append(body.rstrip(b"\x00").decode())
    return out


async def test_set_show_round_trip_returns_set_value() -> None:
    """A single connection: SET app_name='foo' then SHOW app_name returns 'foo'.

    Pins the core fix: the per-connection map must persist the SET value.
    """
    inp = (
        _startup(user="u", database="jaffle")
        + _query("SET application_name = 'foo'")
        + _query("SHOW application_name")
        + _terminate()
    )
    writer = await _run(inp)
    msgs = _messages(writer.buffer)
    assert _show_value(msgs) == "foo"


async def test_set_to_spelling_round_trip() -> None:
    """`SET name TO 'value'` (Postgres docs spelling)."""
    inp = (
        _startup(user="u", database="jaffle")
        + _query("SET application_name TO 'bar'")
        + _query("SHOW application_name")
        + _terminate()
    )
    writer = await _run(inp)
    msgs = _messages(writer.buffer)
    assert _show_value(msgs) == "bar"


async def test_set_unquoted_var_round_trip() -> None:
    """`SET client_encoding TO UTF8` (unquoted rhs — pgjdbc default)."""
    inp = (
        _startup(user="u", database="jaffle")
        + _query("SET client_encoding TO UTF16")
        + _query("SHOW client_encoding")
        + _terminate()
    )
    writer = await _run(inp)
    msgs = _messages(writer.buffer)
    assert _show_value(msgs) == "UTF16"


async def test_show_returns_seeded_default_on_fresh_connection() -> None:
    """Without any SET, SHOW returns the seeded default (search_path here)."""
    inp = (
        _startup(user="u", database="jaffle")
        + _query("SHOW search_path")
        + _terminate()
    )
    writer = await _run(inp)
    msgs = _messages(writer.buffer)
    assert _show_value(msgs) == '"$user", public'


async def test_show_unknown_setting_returns_empty_string() -> None:
    """Cut: unknown settings return '' (current behavior preserved)."""
    inp = (
        _startup(user="u", database="jaffle")
        + _query("SHOW some_made_up_thing")
        + _terminate()
    )
    writer = await _run(inp)
    msgs = _messages(writer.buffer)
    assert _show_value(msgs) == ""


async def test_set_followed_by_show_in_one_simple_query_burst() -> None:
    """A single Q message containing `SET ...; SHOW ...;` — the second
    statement must see the first's write."""
    inp = (
        _startup(user="u", database="jaffle")
        + _query("SET application_name = 'one-q'; SHOW application_name;")
        + _terminate()
    )
    writer = await _run(inp)
    msgs = _messages(writer.buffer)
    assert _show_value(msgs) == "one-q"


async def test_set_then_set_overwrites() -> None:
    inp = (
        _startup(user="u", database="jaffle")
        + _query("SET application_name = 'first'")
        + _query("SET application_name = 'second'")
        + _query("SHOW application_name")
        + _terminate()
    )
    writer = await _run(inp)
    msgs = _messages(writer.buffer)
    assert _show_value(msgs) == "second"


async def test_set_then_current_setting_through_connection() -> None:
    """current_setting() consults the per-connection map, not the seed."""
    inp = (
        _startup(user="u", database="jaffle")
        + _query("SET application_name = 'metabase'")
        + _query("SELECT current_setting('application_name')")
        + _terminate()
    )
    writer = await _run(inp)
    msgs = _messages(writer.buffer)
    assert _show_value(msgs) == "metabase"


async def test_two_connections_have_isolated_session_settings() -> None:
    """In-process xfail-flip target: two PgConnections set distinct values,
    each reads its own back. The integration test pins the cross-asyncio
    version of this."""
    inp_a = (
        _startup(user="u", database="jaffle")
        + _query("SET application_name = 'conn-A'")
        + _query("SHOW application_name")
        + _terminate()
    )
    inp_b = (
        _startup(user="u", database="jaffle")
        + _query("SET application_name = 'conn-B'")
        + _query("SHOW application_name")
        + _terminate()
    )
    writer_a, writer_b = await asyncio.gather(_run(inp_a), _run(inp_b))
    assert _show_value(_messages(writer_a.buffer)) == "conn-A"
    assert _show_value(_messages(writer_b.buffer)) == "conn-B"


async def test_two_connections_isolated_for_current_setting() -> None:
    inp_a = (
        _startup(user="u", database="jaffle")
        + _query("SET application_name = 'cs-A'")
        + _query("SELECT current_setting('application_name')")
        + _terminate()
    )
    inp_b = (
        _startup(user="u", database="jaffle")
        + _query("SET application_name = 'cs-B'")
        + _query("SELECT current_setting('application_name')")
        + _terminate()
    )
    writer_a, writer_b = await asyncio.gather(_run(inp_a), _run(inp_b))
    assert _show_value(_messages(writer_a.buffer)) == "cs-A"
    assert _show_value(_messages(writer_b.buffer)) == "cs-B"


async def test_reset_named_setting_restores_seed() -> None:
    """RESET <name> for a seeded setting reverts to the seeded value."""
    inp = (
        _startup(user="u", database="jaffle")
        + _query("SET search_path = 'mything'")
        + _query("RESET search_path")
        + _query("SHOW search_path")
        + _terminate()
    )
    writer = await _run(inp)
    msgs = _messages(writer.buffer)
    assert _show_value(msgs) == '"$user", public'


async def test_reset_unseeded_setting_clears() -> None:
    """RESET <name> for a custom-non-seeded name clears (SHOW returns '')."""
    inp = (
        _startup(user="u", database="jaffle")
        + _query("SET my_custom = 'x'")
        + _query("RESET my_custom")
        + _query("SHOW my_custom")
        + _terminate()
    )
    writer = await _run(inp)
    msgs = _messages(writer.buffer)
    assert _show_value(msgs) == ""


async def test_reset_all_restores_all_seeds() -> None:
    inp = (
        _startup(user="u", database="jaffle")
        + _query("SET application_name = 'x'")
        + _query("SET search_path = 'y'")
        + _query("RESET ALL")
        + _query("SHOW application_name")
        + _query("SHOW search_path")
        + _terminate()
    )
    writer = await _run(inp)
    msgs = _messages(writer.buffer)
    data_rows = [b for t, b in msgs if t == "D"]
    # Two DataRow messages after RESET ALL.
    assert len(data_rows) >= 2
    # First SHOW (application_name) → seeded "".
    app_body = data_rows[-2]
    app_length = struct.unpack_from(">i", app_body, 2)[0]
    assert app_body[6:6 + app_length].decode() == ""
    # Second SHOW (search_path) → seeded '"$user", public'.
    sp_body = data_rows[-1]
    sp_length = struct.unpack_from(">i", sp_body, 2)[0]
    assert sp_body[6:6 + sp_length].decode() == '"$user", public'


async def test_set_pushes_parameter_status_for_application_name() -> None:
    """After SET of a GUC_REPORT setting, a ParameterStatus message must be
    pushed to the client. Real-Postgres behaviour; asyncpg / pgjdbc latch
    onto this for connection identity."""
    inp = (
        _startup(user="u", database="jaffle")
        + _query("SET application_name = 'datadog-tagger'")
        + _terminate()
    )
    writer = await _run(inp)
    msgs = _messages(writer.buffer)
    pushes = _parameter_status(msgs)
    # Filter out startup-burst ParameterStatus messages (which DON'T include
    # `application_name` since the seed is empty).
    post_set = [(n, v) for (n, v) in pushes if n == "application_name"]
    assert post_set == [("application_name", "datadog-tagger")]


async def test_set_does_not_push_parameter_status_for_non_reportable() -> None:
    """`work_mem` is NOT in the GUC_REPORT class — no ParameterStatus push."""
    inp = (
        _startup(user="u", database="jaffle")
        + _query("SET work_mem = '64MB'")
        + _terminate()
    )
    writer = await _run(inp)
    msgs = _messages(writer.buffer)
    pushes = _parameter_status(msgs)
    post_set = [(n, v) for (n, v) in pushes if n == "work_mem"]
    assert post_set == []


async def test_set_datestyle_pushes_canonical_wire_case() -> None:
    """`SET datestyle = ...` pushes ParameterStatus with the canonical
    Postgres wire-case name `DateStyle` (not the lowercased internal key)."""
    inp = (
        _startup(user="u", database="jaffle")
        + _query("SET datestyle = 'ISO, DMY'")
        + _terminate()
    )
    writer = await _run(inp)
    msgs = _messages(writer.buffer)
    pushes = _parameter_status(msgs)
    # The wire name must be the canonical `DateStyle`, value the just-SET value.
    # Filter out the startup burst (which already includes DateStyle=ISO, MDY).
    post = [(n, v) for (n, v) in pushes if n == "DateStyle"]
    # Two: the startup burst + the post-SET push.
    assert post[-1] == ("DateStyle", "ISO, DMY")


async def test_set_timezone_pushes_canonical_wire_case() -> None:
    """`SET timezone = ...` pushes ParameterStatus with the canonical
    Postgres wire-case name `TimeZone`."""
    inp = (
        _startup(user="u", database="jaffle")
        + _query("SET timezone = 'America/New_York'")
        + _terminate()
    )
    writer = await _run(inp)
    msgs = _messages(writer.buffer)
    pushes = _parameter_status(msgs)
    post = [(n, v) for (n, v) in pushes if n == "TimeZone"]
    assert post[-1] == ("TimeZone", "America/New_York")


async def test_command_form_set_time_zone_is_silent_noop() -> None:
    """`SET TIME ZONE 'X'` (Command-form fallback) acknowledges with
    CommandComplete but does NOT capture; subsequent SHOW returns the
    seeded default."""
    inp = (
        _startup(user="u", database="jaffle")
        + _query("SET TIME ZONE 'America/New_York'")
        + _query("SHOW timezone")
        + _terminate()
    )
    writer = await _run(inp)
    msgs = _messages(writer.buffer)
    # SET acknowledged.
    assert any(tag.startswith("SET") for tag in _command_complete_tags(msgs))
    # No ParameterStatus push for TimeZone (because Command-form not captured).
    pushes = _parameter_status(msgs)
    post = [(n, v) for (n, v) in pushes if n == "TimeZone"]
    # Only the startup burst — no post-SET push.
    assert len(post) == 1
    # SHOW returns the seeded value (UTC), not 'America/New_York'.
    assert _show_value(msgs) == "UTC"


async def test_set_session_qualifier_round_trip() -> None:
    """`SET SESSION name = value` round-trips identically to bare SET."""
    inp = (
        _startup(user="u", database="jaffle")
        + _query("SET SESSION application_name = 'sess'")
        + _query("SHOW application_name")
        + _terminate()
    )
    writer = await _run(inp)
    msgs = _messages(writer.buffer)
    assert _show_value(msgs) == "sess"


async def test_set_local_treated_as_session_scope() -> None:
    """Scope cut: `SET LOCAL` is NOT restored at transaction end. Pins the
    current behavior — transaction-bound SET is not implemented."""
    inp = (
        _startup(user="u", database="jaffle")
        + _query("SET LOCAL application_name = 'localval'")
        + _query("SHOW application_name")
        + _terminate()
    )
    writer = await _run(inp)
    msgs = _messages(writer.buffer)
    assert _show_value(msgs) == "localval"


async def test_set_then_rollback_does_not_revert() -> None:
    """Scope cut: real Postgres rolls back `SET` inside BEGIN; ROLLBACK; we don't.
    Pins the cut so a future change here is intentional."""
    inp = (
        _startup(user="u", database="jaffle")
        + _query("BEGIN")
        + _query("SET application_name = 'in_tx'")
        + _query("ROLLBACK")
        + _query("SHOW application_name")
        + _terminate()
    )
    writer = await _run(inp)
    msgs = _messages(writer.buffer)
    assert _show_value(msgs) == "in_tx"


async def test_show_all_returns_empty_for_unknown_setting() -> None:
    """Scope cut: `SHOW ALL` falls into the unknown-setting silent-empty path
    (key 'all' → ''). Documents the current behaviour."""
    inp = (
        _startup(user="u", database="jaffle")
        + _query("SHOW ALL")
        + _terminate()
    )
    writer = await _run(inp)
    msgs = _messages(writer.buffer)
    assert _show_value(msgs) == ""


async def test_session_settings_isolated_after_first_use() -> None:
    """Two fresh connections both seed from SESSION_SETTING_SEED. Setting on
    one doesn't pollute the other's view, even later in the same test."""
    seed_snapshot = dict(SESSION_SETTING_SEED)

    inp_a = (
        _startup(user="u", database="jaffle")
        + _query("SET application_name = 'A'")
        + _terminate()
    )
    inp_b = (
        _startup(user="u", database="jaffle")
        + _query("SHOW application_name")
        + _terminate()
    )
    _, writer_b = await asyncio.gather(_run(inp_a), _run(inp_b))
    # B's SHOW returns seeded "" (NOT 'A').
    assert _show_value(_messages(writer_b.buffer)) == ""
    # Module-level seed unchanged.
    assert SESSION_SETTING_SEED == seed_snapshot


async def test_extended_query_set_round_trip() -> None:
    """SET via the extended-query protocol (Parse/Bind/Execute) must update
    the connection's session settings just like a simple Q SET."""
    inp = (
        _startup(user="u", database="jaffle")
        + _parse("st", "SET application_name = 'extp'")
        + _bind("", "st")
        + _execute("")
        + _sync()
        + _query("SHOW application_name")
        + _terminate()
    )
    writer = await _run(inp)
    msgs = _messages(writer.buffer)
    assert _show_value(msgs) == "extp"


async def test_extended_query_describe_does_not_mutate_session_settings() -> None:
    """The riskiest extended-protocol path: Parse + Describe for a
    `SELECT set_config(...)` triggers a translator pass that could
    in-principle mutate the session_settings map. The spec is: Describe
    is pure; mutation only happens on Execute.
    """
    # Parse + Describe-Statement runs translate() → match_pg_probe; the
    # mutation hint MUST NOT be applied until Execute.
    inp = (
        _startup(user="u", database="jaffle")
        + _parse(
            "st",
            "SELECT set_config('application_name', 'via_set_config', false)",
        )
        + _describe("S", "st")
        + _sync()
        + _query("SHOW application_name")
        + _terminate()
    )
    writer = await _run(inp)
    msgs = _messages(writer.buffer)
    # After Describe (no Execute), SHOW returns the seeded default "".
    assert _show_value(msgs) == ""


async def test_extended_query_set_config_round_trip() -> None:
    """`SELECT set_config(...)` via Parse/Bind/Execute mutates the connection's
    session settings AND returns the new value."""
    inp = (
        _startup(user="u", database="jaffle")
        + _parse("sc", "SELECT set_config('application_name', 'via_exec', false)")
        + _bind("", "sc")
        + _execute("")
        + _sync()
        + _query("SHOW application_name")
        + _terminate()
    )
    writer = await _run(inp)
    msgs = _messages(writer.buffer)
    assert _show_value(msgs) == "via_exec"


async def test_simple_query_set_config_then_show_through_connection() -> None:
    """`SELECT set_config(...)` in simple-Q mode mutates the per-connection
    map AND pushes ParameterStatus for reportable settings."""
    inp = (
        _startup(user="u", database="jaffle")
        + _query("SELECT set_config('application_name', 'sq_cfg', false)")
        + _query("SHOW application_name")
        + _terminate()
    )
    writer = await _run(inp)
    msgs = _messages(writer.buffer)
    assert _show_value(msgs) == "sq_cfg"
    # ParameterStatus push since application_name is GUC_REPORT-class.
    pushes = _parameter_status(msgs)
    post = [(n, v) for (n, v) in pushes if n == "application_name"]
    assert post == [("application_name", "sq_cfg")]


async def test_two_connections_isolated_under_set_config() -> None:
    """set_config-driven mutation is per-connection."""
    inp_a = (
        _startup(user="u", database="jaffle")
        + _query("SELECT set_config('application_name', 'sc-A', false)")
        + _query("SHOW application_name")
        + _terminate()
    )
    inp_b = (
        _startup(user="u", database="jaffle")
        + _query("SELECT set_config('application_name', 'sc-B', false)")
        + _query("SHOW application_name")
        + _terminate()
    )
    writer_a, writer_b = await asyncio.gather(_run(inp_a), _run(inp_b))
    assert _show_value(_messages(writer_a.buffer)) == "sc-A"
    assert _show_value(_messages(writer_b.buffer)) == "sc-B"


# --- SET state: edge cases ---


def _index_of_first(msgs: list[tuple[str, bytes]], pred) -> int:
    for i, (t, body) in enumerate(msgs):
        if pred(t, body):
            return i
    return -1


async def test_set_wire_order_command_complete_then_param_status_then_ready() -> None:
    """Pins the wire order for a simple-Q `SET application_name = 'x'`:

      ... CommandComplete -> ParameterStatus(application_name) -> ReadyForQuery

    (Real Postgres allows ParameterStatus at any time, but we pin the
    specific position so future refactors don't accidentally drop the push
    before ReadyForQuery.)
    """
    inp = (
        _startup(user="u", database="jaffle")
        + _query("SET application_name = 'wire'")
        + _terminate()
    )
    writer = await _run(inp)
    msgs = _messages(writer.buffer)
    # Find the indices of the post-SET CC, the post-SET ParameterStatus, and
    # the trailing ReadyForQuery for this simple-Q message.
    cc_idx = _index_of_first(
        msgs, lambda t, b: t == "C" and b.startswith(b"SET"),
    )
    ps_idx = _index_of_first(
        msgs, lambda t, b: t == "S" and b.split(b"\x00")[0] == b"application_name"
                                     and b.split(b"\x00")[1] == b"wire",
    )
    z_idx = max(i for i, (t, _b) in enumerate(msgs) if t == "Z")
    assert cc_idx != -1, "missing CommandComplete for SET"
    assert ps_idx != -1, "missing ParameterStatus(application_name=wire)"
    assert cc_idx < ps_idx < z_idx, (
        f"wire order wrong: CC@{cc_idx} PS@{ps_idx} Z@{z_idx}"
    )


async def test_reset_named_pushes_parameter_status_to_seed() -> None:
    """RESET <reportable_name> pushes ParameterStatus(name, seeded_value).

    After SET application_name = 'x' then RESET application_name, the
    second push reports the seeded "" value.
    """
    inp = (
        _startup(user="u", database="jaffle")
        + _query("SET application_name = 'x'")
        + _query("RESET application_name")
        + _terminate()
    )
    writer = await _run(inp)
    msgs = _messages(writer.buffer)
    pushes = _parameter_status(msgs)
    post = [(n, v) for (n, v) in pushes if n == "application_name"]
    # Expect TWO post-startup pushes: SET → 'x', then RESET → '' (seed).
    assert post == [("application_name", "x"), ("application_name", "")]


async def test_reset_all_pushes_parameter_status_for_each_reportable() -> None:
    """RESET ALL pushes ParameterStatus for every reportable name with its
    seeded value. Drivers latch onto these for cache invalidation."""
    inp = (
        _startup(user="u", database="jaffle")
        + _query("SET application_name = 'x'")
        + _query("SET timezone = 'America/New_York'")
        + _query("RESET ALL")
        + _terminate()
    )
    writer = await _run(inp)
    msgs = _messages(writer.buffer)
    # After RESET ALL, look at the messages that follow it.
    reset_idx = _index_of_first(
        msgs, lambda t, b: t == "C" and b.startswith(b"RESET"),
    )
    assert reset_idx != -1, "missing CommandComplete for RESET ALL"
    after_reset = msgs[reset_idx:]
    pushes_after = []
    for t, body in after_reset:
        if t != "S":
            continue
        parts = body.split(b"\x00")
        if len(parts) >= 2:
            pushes_after.append((parts[0].decode(), parts[1].decode()))
    # Among them, both application_name and TimeZone should be reset-pushed
    # back to their seeded values.
    names_after = [n for (n, _v) in pushes_after]
    assert "application_name" in names_after
    assert "TimeZone" in names_after
    # Values: application_name → "", TimeZone → "UTC".
    by_name = dict(pushes_after)
    assert by_name["application_name"] == ""
    assert by_name["TimeZone"] == "UTC"


async def test_extended_query_describe_does_not_apply_set_setting() -> None:
    """Describe-statement for a SET must NOT apply the mutation. The plan
    requires _describe_sql to be pure for both NoOpResult.set_setting and
    ProbeResult.settings_mutation."""
    inp = (
        _startup(user="u", database="jaffle")
        + _parse("st", "SET application_name = 'via_describe'")
        + _describe("S", "st")
        + _sync()
        + _query("SHOW application_name")
        + _terminate()
    )
    writer = await _run(inp)
    msgs = _messages(writer.buffer)
    # Subsequent SHOW returns the SEED, not 'via_describe' — because Describe
    # alone (no Execute) must not apply.
    assert _show_value(msgs) == ""


async def test_extended_query_execute_set_config_pushes_param_status() -> None:
    """Mirror simple-Q set_config-pushes-ParameterStatus through the
    extended-protocol path (Parse/Bind/Execute)."""
    inp = (
        _startup(user="u", database="jaffle")
        + _parse(
            "sc", "SELECT set_config('application_name', 'extp_cfg', false)",
        )
        + _bind("", "sc")
        + _execute("")
        + _sync()
        + _terminate()
    )
    writer = await _run(inp)
    msgs = _messages(writer.buffer)
    pushes = _parameter_status(msgs)
    post = [(n, v) for (n, v) in pushes if n == "application_name"]
    assert post == [("application_name", "extp_cfg")]


async def test_extended_query_reset_round_trip() -> None:
    """RESET via Parse/Bind/Execute reverts to seed."""
    inp = (
        _startup(user="u", database="jaffle")
        + _query("SET application_name = 'pre_reset'")
        + _parse("rs", "RESET application_name")
        + _bind("", "rs")
        + _execute("")
        + _sync()
        + _query("SHOW application_name")
        + _terminate()
    )
    writer = await _run(inp)
    msgs = _messages(writer.buffer)
    assert _show_value(msgs) == ""


async def test_set_server_version_silently_accepted() -> None:
    """Scope cut: real Postgres rejects `SET server_version`. We silently
    accept it (the facade is read-only-to-SLayer; `server_version` ends up
    in the per-connection map and SHOW returns the new value). Pins the
    cut."""
    inp = (
        _startup(user="u", database="jaffle")
        + _query("SET server_version = '99.0'")
        + _query("SHOW server_version")
        + _terminate()
    )
    writer = await _run(inp)
    msgs = _messages(writer.buffer)
    # No ERROR; CommandComplete for SET emitted.
    assert "E" not in _types(msgs), (
        f"unexpected error: {[ _error_sqlstate(b) for t, b in msgs if t == 'E' ]}"
    )
    # SHOW reflects the mutated value (since server_version IS in the seed).
    assert _show_value(msgs) == "99.0"


async def test_set_search_path_comma_values_round_trip() -> None:
    """`SET search_path = public, extensions` (Command-form, comma-separated
    values — pgjdbc / Metabase default) round-trips through SHOW correctly.
    Codex round 1 finding F1."""
    inp = (
        _startup(user="u", database="jaffle")
        + _query("SET search_path = public, extensions")
        + _query("SHOW search_path")
        + _terminate()
    )
    writer = await _run(inp)
    msgs = _messages(writer.buffer)
    assert _show_value(msgs) == "public, extensions"


async def test_reset_multi_word_alias_resolves_to_seed_key() -> None:
    """`RESET TIME ZONE` must alias-resolve to the seeded `timezone` key
    before restoring. Codex round 1 finding F2."""
    inp = (
        _startup(user="u", database="jaffle")
        + _query("SET timezone = 'America/New_York'")
        + _query("RESET TIME ZONE")
        + _query("SHOW timezone")
        + _terminate()
    )
    writer = await _run(inp)
    msgs = _messages(writer.buffer)
    # After RESET TIME ZONE, SHOW timezone returns the seeded UTC.
    assert _show_value(msgs) == "UTC"


async def test_reset_session_authorization_alias_resolves() -> None:
    """`RESET SESSION AUTHORIZATION` aliases to `session_authorization`."""
    inp = (
        _startup(user="u", database="jaffle")
        + _query("SET session_authorization = 'someuser'")
        + _query("RESET SESSION AUTHORIZATION")
        + _query("SHOW session_authorization")
        + _terminate()
    )
    writer = await _run(inp)
    msgs = _messages(writer.buffer)
    assert _show_value(msgs) == "slayer"


async def test_set_config_with_cast_value_mutates_session() -> None:
    """`SELECT set_config('app', $1::text, false)` (asyncpg cast form) must
    still mutate per-connection state. Codex round 1 finding F3."""
    inp = (
        _startup(user="u", database="jaffle")
        + _query("SELECT set_config('application_name', 'cast_value'::text, false)")
        + _query("SHOW application_name")
        + _terminate()
    )
    writer = await _run(inp)
    msgs = _messages(writer.buffer)
    assert _show_value(msgs) == "cast_value"


async def test_set_config_with_is_local_true_does_not_mutate() -> None:
    """`set_config('app', 'x', true)` must NOT persist — `is_local=true` is
    not supported."""
    inp = (
        _startup(user="u", database="jaffle")
        + _query("SELECT set_config('application_name', 'transient', true)")
        + _query("SHOW application_name")
        + _terminate()
    )
    writer = await _run(inp)
    msgs = _messages(writer.buffer)
    # SHOW returns the seeded "" — the transient set_config didn't persist.
    assert _show_value(msgs) == ""


@pytest.mark.parametrize(
    ("set_sql", "expected_name", "expected_value"),
    [
        ("SET client_encoding = 'UTF16'", "client_encoding", "UTF16"),
        ("SET server_encoding = 'UTF16'", "server_encoding", "UTF16"),
        ("SET server_version = '15.0'", "server_version", "15.0"),
        ("SET session_authorization = 'newuser'", "session_authorization", "newuser"),
        ("SET standard_conforming_strings = 'off'", "standard_conforming_strings", "off"),
        ("SET intervalstyle = 'iso_8601'", "IntervalStyle", "iso_8601"),
    ],
)
async def test_set_pushes_parameter_status_for_all_reportable_names(
    set_sql: str, expected_name: str, expected_value: str,
) -> None:
    """Sweep over the rest of the _GUC_REPORT_NAMES mapping (the application_name
    / datestyle / timezone cases live in dedicated tests above)."""
    inp = (
        _startup(user="u", database="jaffle")
        + _query(set_sql)
        + _terminate()
    )
    writer = await _run(inp)
    msgs = _messages(writer.buffer)
    pushes = _parameter_status(msgs)
    post = [(n, v) for (n, v) in pushes if n == expected_name]
    # The startup ParameterStatus burst may have pushed the same name with
    # the seed value; only the LAST push for this name should be the SET.
    assert len(post) >= 1
    assert post[-1] == (expected_name, expected_value)
# --- An empty string bound to a non-text parameter is NULL ---------------------


async def _bind_empty(sql: str, *, values: tuple[bytes | None, ...] = (b"",), **bind: Any) -> list[tuple[str, bytes]]:
    writer = await _run(_extended(sql, values=values, **bind))
    return _messages(writer.buffer)


def _no_error(msgs: list[tuple[str, bytes]]) -> None:
    assert "E" not in _types(msgs), [_error_message(b) for t, b in msgs if t == "E"]
    assert "2" in _types(msgs)  # BindComplete
    assert _types(msgs)[-1] == "Z"


_OBJSUBID = "SELECT objoid FROM pg_catalog.pg_description WHERE objsubid"


async def test_bind_empty_string_to_int_column_in_pg_catalog_no_error() -> None:
    """pgjdbc sends an empty string for a null text value; against an int column it compares with NULL."""
    msgs = await _bind_empty(f"{_OBJSUBID} = $1", describe=True)
    _no_error(msgs)
    assert "T" in _types(msgs)  # RowDescription
    assert _data_rows(msgs) == []


async def test_bind_empty_string_to_text_column_keeps_empty_string() -> None:
    _no_error(await _bind_empty("SELECT relname FROM pg_catalog.pg_class WHERE relname = $1"))
    msgs = await _bind_empty("SELECT id FROM orders WHERE status = $1")
    _no_error(msgs)
    assert _data_rows(msgs) == [[b"2"]]


async def test_bind_empty_string_to_boolean_column_is_null() -> None:
    _no_error(await _bind_empty("SELECT relname FROM pg_catalog.pg_class WHERE relhasindex = $1"))


@pytest.mark.parametrize("column", ["id", "order_date", "ordered_at", "is_paid", "revenue"])
async def test_bind_empty_string_to_a_non_text_dataset_column_is_null(column: str) -> None:
    msgs = await _bind_empty(f"SELECT id FROM orders WHERE {column} = $1")
    _no_error(msgs)
    assert _data_rows(msgs) == []


async def test_bind_empty_string_binary_format_is_null() -> None:
    """An undeclared parameter sent in binary format with no bytes is read the same."""
    _no_error(await _bind_empty(f"{_OBJSUBID} = $1", param_formats=(proto.FORMAT_BINARY,)))


async def test_bind_empty_string_in_between_nulls_only_the_empty_bound() -> None:
    _no_error(await _bind_empty(f"{_OBJSUBID} BETWEEN $1 AND $2", values=(b"", b"5")))
    msgs = await _bind_empty("SELECT id FROM orders WHERE id BETWEEN $1 AND $2", values=(b"1", b""))
    _no_error(msgs)
    assert _data_rows(msgs) == []
    filled = await _bind_empty("SELECT id FROM orders WHERE id BETWEEN $1 AND $2", values=(b"1", b"1"))
    assert _data_rows(filled) == [[b"1"]]


async def test_bind_empty_string_in_list_nulls_only_the_empty_bound() -> None:
    _no_error(await _bind_empty(f"{_OBJSUBID} IN ($1, $2)", values=(b"", b"5")))


async def test_bind_empty_string_for_a_parameter_on_a_non_text_and_a_text_column() -> None:
    sql = (
        "SELECT * FROM pg_catalog.pg_description AS d "
        "INNER JOIN pg_catalog.pg_class AS c ON c.oid = d.objoid "
        "WHERE d.objsubid = $1 OR c.relname = $1"
    )
    msgs = await _bind_empty(sql)
    _no_error(msgs)
    assert _data_rows(msgs) == []


async def test_bind_nonempty_string_against_int_column_is_not_null() -> None:
    """Only an empty string is read as NULL: a filled one that is no integer fails."""
    msgs = await _bind_empty("SELECT id FROM orders WHERE id = $1", values=(b"abc",))
    assert "E" in _types(msgs)
    assert _data_rows(msgs) == []


async def test_bind_empty_string_declared_oid_int8_is_bind_error() -> None:
    """A parameter the client declared as int8 takes no empty string."""
    msgs = await _bind_empty(f"{_OBJSUBID} = $1", oids=(proto.OID_INT8,))
    assert "E" in _types(msgs)


async def test_bind_empty_string_in_subquery_predicate_is_null() -> None:
    sql = (
        "SELECT * FROM pg_catalog.pg_class "
        "WHERE oid IN ("
        "  SELECT objoid FROM pg_catalog.pg_description WHERE objsubid = $1"
        ")"
    )
    msgs = await _bind_empty(sql)
    _no_error(msgs)
    assert _data_rows(msgs) == []


# --- Multi-datasource catalog + per-connection scoping -------------


class _Delegating:
    """A storage of its own identity reading through to ``inner``; a test may hang ``aclose`` on it."""

    def __init__(self, inner: Any) -> None:
        self._inner = inner

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)


_EMPLOYEES = "SELECT id FROM employees"


def _no_errors(writer: _FakeWriter) -> list[tuple[str, bytes]]:
    msgs = _messages(writer.buffer)
    assert not any(t == "E" for t, _ in msgs), [_error_message(b) for t, b in msgs if t == "E"]
    return msgs


async def test_multi_datasource_query_routes_to_owning_datasource() -> None:
    inp = _startup(user="u", database="acme") + _query(_EMPLOYEES) + _query("SELECT id FROM orders WHERE id = 1") + _terminate()
    writer, _ = await _run_conn(inp, storage=_STORES["both"])
    assert _data_rows(_no_errors(writer)) == [[b"7"], [b"1"]]


async def test_custom_postgres_schema_separates_and_routes() -> None:
    inp = (
        _startup(user="u", database="acme")
        + _query("SELECT id FROM people.employees")
        + _terminate()
    )
    writer, _ = await _run_conn(inp, storage=_STORES["people"])
    assert _data_rows(_no_errors(writer)) == [[b"7"]]


async def test_storage_provider_scopes_connection_after_auth() -> None:
    # Static storage has only jaffle; the provider swaps in an hr-only store
    # post-auth. Querying employees succeeds only if the provider's store won.
    scoped_storage = _Delegating(_STORES["hr"])

    async def provider(principal):
        return scoped_storage

    inp = _startup(user="u", database="acme") + _query(_EMPLOYEES) + _terminate()
    writer, conn = await _run_conn(
        inp, storage=_storage(), engine=_IdleEngine(),
        storage_provider=provider, engine_factory=lambda storage: SlayerQueryEngine(storage=storage),
    )
    assert _data_rows(_no_errors(writer)) == [[b"7"]]
    assert conn._storage is scoped_storage


async def test_scoped_catalog_reads_the_scoped_engine_storage_view() -> None:
    async def provider(principal):
        return _Delegating(_storage())

    inp = _startup(user="u", database="acme") + _query(_EMPLOYEES) + _terminate()
    writer, _ = await _run_conn(
        inp, storage=_storage(), engine=_IdleEngine(),
        storage_provider=provider, engine_factory=lambda storage: SlayerQueryEngine(storage=_STORES["hr"]),
    )
    assert _data_rows(_no_errors(writer)) == [[b"7"]]


async def test_storage_provider_storage_closed_on_connection_end() -> None:
    scoped_storage = _Delegating(_STORES["hr"])
    closed = {"called": False}

    async def _aclose():
        closed["called"] = True

    scoped_storage.aclose = _aclose  # type: ignore[attr-defined]
    engine = _IdleEngine()

    async def provider(principal):
        return scoped_storage

    inp = _startup(user="u", database="acme") + _query("SELECT 1") + _terminate()
    await _run_conn(
        inp, storage=_storage(), engine=engine,
        storage_provider=provider, engine_factory=lambda storage: engine,
    )
    assert closed["called"] is True


async def test_static_storage_not_closed() -> None:
    # No storage_provider → the static storage's aclose (if any) is never called.
    storage = _Delegating(_storage())
    closed = {"called": False}

    async def _aclose():
        closed["called"] = True

    storage.aclose = _aclose  # type: ignore[attr-defined]
    inp = _startup(user="u", database="acme") + _query("SELECT 1") + _terminate()
    await _run_conn(inp, storage=storage, engine=_IdleEngine())
    assert closed["called"] is False


# --- Review #1: scoped engine is also disposed on connection end ------------


async def test_storage_provider_engine_disposed_on_connection_end() -> None:
    """``_close_scoped_storage`` must dispose the engine ``_resolve_scope``
    built — without this, a long-lived facade with ``storage_provider``
    leaks one engine's worth of async SQL-client pools per session."""
    scoped_storage = _Delegating(_STORES["hr"])
    aclosed = {"engine": False, "storage": False}

    async def _storage_aclose():
        aclosed["storage"] = True

    async def _engine_aclose():
        aclosed["engine"] = True

    scoped_storage.aclose = _storage_aclose  # type: ignore[attr-defined]
    engine = _IdleEngine()
    engine.aclose = _engine_aclose  # type: ignore[attr-defined]

    async def provider(principal):
        return scoped_storage

    inp = _startup(user="u", database="acme") + _query("SELECT 1") + _terminate()
    await _run_conn(
        inp, storage=_storage(), engine=_IdleEngine(),
        storage_provider=provider, engine_factory=lambda storage: engine,
    )
    assert aclosed["engine"] is True, "engine.aclose must run on connection end"
    assert aclosed["storage"] is True, "storage.aclose must run on connection end"


async def test_scoped_engine_closes_even_when_its_release_fails() -> None:
    scoped_storage = _Delegating(_STORES["hr"])
    closed = {"engine": False}

    async def _failing_aclose():
        raise RuntimeError("release failed")

    def _close():
        closed["engine"] = True

    engine = _IdleEngine()
    engine.aclose = _failing_aclose  # type: ignore[attr-defined]
    engine.close = _close  # type: ignore[attr-defined]

    async def provider(principal):
        return scoped_storage

    inp = _startup(user="u", database="acme") + _query("SELECT 1") + _terminate()
    await _run_conn(
        inp, storage=_storage(), engine=_IdleEngine(),
        storage_provider=provider, engine_factory=lambda storage: engine,
    )
    assert closed["engine"] is True


# --- Review #2: static aclose-able storage not touched on early auth failure


async def test_static_storage_aclose_not_called_when_scope_swap_did_not_run() -> None:
    """When ``storage_provider`` is configured but ``_resolve_scope`` never
    runs, the originally-passed static storage's ``aclose`` must NOT be
    called — the host owns its lifecycle. Asserts the ``_owns_scoped_resources``
    gate by constructing the connection directly and checking the flag
    stays False until the swap actually happens."""
    static_storage = _Delegating(_storage())
    static_aclosed = {"called": False}

    async def _storage_aclose():
        static_aclosed["called"] = True

    static_storage.aclose = _storage_aclose  # type: ignore[attr-defined]

    async def provider(principal):
        raise AssertionError("provider must not run before scope-resolve")

    reader = asyncio.StreamReader()
    writer = _FakeWriter()
    conn = PgConnection(
        reader, writer, engine=_IdleEngine(), storage=static_storage,
        storage_provider=provider, engine_factory=lambda storage: None,
    )
    # Flag starts False; teardown is a no-op until the swap.
    assert conn._owns_scoped_resources is False
    await conn._close_scoped_storage()
    assert static_aclosed["called"] is False, (
        "static storage's aclose must not be called when scope-swap never ran"
    )


# --- on-demand catalog refresh (TTL) ----------------------------------------


class _RefreshableStorage(_Delegating):
    """The jaffle storage under a fingerprint a test moves."""

    def __init__(self, *, fingerprint: str) -> None:
        super().__init__(_storage())
        self.fingerprint = fingerprint

    async def graph_fingerprint(self) -> str:  # NOSONAR(S7503) — async to satisfy the awaited interface
        return self.fingerprint


def _refresh_conn(storage) -> PgConnection:
    # ttl 0.0 => the window is always "elapsed", so every call re-checks the
    # cheap fingerprint (the change-gate is what decides whether to rebuild).
    conn = PgConnection(
        asyncio.StreamReader(), _FakeWriter(),
        engine=_IdleEngine(), storage=storage,
        catalog_ttl_seconds=0.0,
    )
    conn._storage = storage
    return conn


async def _seed_catalog(conn: PgConnection, storage) -> None:
    conn._catalog = await conn._build_catalog()
    conn._catalog_fingerprint = storage.fingerprint
    conn._catalog_checked_at = 0.0


async def test_refresh_rebuilds_catalog_when_fingerprint_changes() -> None:
    storage = _RefreshableStorage(fingerprint="v1")
    conn = _refresh_conn(storage)
    await _seed_catalog(conn, storage)
    before = conn._catalog

    storage.fingerprint = "v2"

    await conn._maybe_refresh_catalog()

    assert conn._catalog is not before  # rebuilt
    assert conn._catalog_fingerprint == "v2"


async def test_refresh_skips_when_fingerprint_unchanged() -> None:
    storage = _RefreshableStorage(fingerprint="v1")
    conn = _refresh_conn(storage)
    await _seed_catalog(conn, storage)
    before = conn._catalog

    await conn._maybe_refresh_catalog()

    assert conn._catalog is before  # NOT rebuilt


async def test_refresh_skips_mid_transaction() -> None:
    storage = _RefreshableStorage(fingerprint="v1")
    conn = _refresh_conn(storage)
    await _seed_catalog(conn, storage)
    before = conn._catalog

    storage.fingerprint = "v2"  # changed, but...
    conn._tx_state = proto.TX_IN_TRANSACTION  # ...we're inside a transaction

    await conn._maybe_refresh_catalog()

    assert conn._catalog is before  # never shift the catalog mid-transaction


async def test_refresh_disabled_by_default_never_rebuilds() -> None:
    storage = _RefreshableStorage(fingerprint="v1")
    conn = PgConnection(
        asyncio.StreamReader(), _FakeWriter(),
        engine=_IdleEngine(), storage=storage,
    )  # no catalog_ttl_seconds -> static catalog (historical behavior)
    conn._storage = storage
    conn._catalog = await conn._build_catalog()
    before = conn._catalog
    storage.fingerprint = "v2"

    await conn._maybe_refresh_catalog()

    assert conn._catalog is before


async def test_refresh_swallows_fingerprint_error_and_keeps_catalog() -> None:
    class _BoomFingerprint(_RefreshableStorage):
        async def graph_fingerprint(self) -> str:
            raise RuntimeError("storage unreachable")  # not an OSError

    storage = _BoomFingerprint(fingerprint="v1")
    conn = _refresh_conn(storage)
    await _seed_catalog(conn, storage)
    before = conn._catalog

    # Best-effort: the error must be swallowed, not propagate to _run_statement.
    await conn._maybe_refresh_catalog()

    assert conn._catalog is before  # current catalog retained


async def test_refresh_swallows_build_error_and_keeps_catalog() -> None:
    storage = _RefreshableStorage(fingerprint="v1")
    conn = _refresh_conn(storage)
    await _seed_catalog(conn, storage)
    before = conn._catalog

    # Fingerprint moves (forces a rebuild attempt), but the rebuild itself fails.
    storage.fingerprint = "v2"

    async def _boom():
        raise RuntimeError("rebuild failed")

    conn._build_catalog = _boom  # type: ignore[assignment]

    await conn._maybe_refresh_catalog()  # must not raise

    assert conn._catalog is before  # half-built/None never swapped in
    # Fingerprint not advanced -> the next TTL window retries the rebuild.
    assert conn._catalog_fingerprint == "v1"


async def test_describe_triggers_catalog_refresh() -> None:
    # Regression: Describe advertises the RowDescription, so it must refresh
    # too — not only Execute — or a mid-window edit could make the later
    # Execute's rows disagree with the already-sent RowDescription.
    storage = _RefreshableStorage(fingerprint="v1")
    conn = _refresh_conn(storage)  # ttl 0.0 -> always re-checks
    await _seed_catalog(conn, storage)
    before = conn._catalog

    storage.fingerprint = "v2"

    # Missing statement still exercises the refresh at the top of _handle_describe.
    await conn._handle_describe(proto.DescribeMessage(kind="S", name="nope"))

    assert conn._catalog is not before  # refreshed at Describe
    assert conn._catalog_fingerprint == "v2"


async def test_describe_pins_execute_to_same_catalog_within_window() -> None:
    ttl = 30.0  # realistic window (NOT 0)
    storage = _RefreshableStorage(fingerprint="v1")
    conn = PgConnection(
        asyncio.StreamReader(), _FakeWriter(),
        engine=_IdleEngine(), storage=storage,
        catalog_ttl_seconds=ttl,
    )
    conn._storage = storage
    conn._catalog = await conn._build_catalog()
    conn._catalog_fingerprint = "v1"
    # Last checked more than the TTL ago, relative to the live monotonic clock,
    # so the first check treats the window as expired regardless of process
    # uptime. (A literal 0.0 would fail on a young process where monotonic() < ttl.)
    conn._catalog_checked_at = time.monotonic() - (ttl + 1.0)

    # Edit lands before Describe -> Describe rebuilds to the v2 snapshot.
    storage.fingerprint = "v2"
    await conn._handle_describe(proto.DescribeMessage(kind="S", name="nope"))
    pinned = conn._catalog
    assert conn._catalog_fingerprint == "v2"

    # A further edit lands, but Execute (via _maybe_refresh_catalog) is inside
    # the same TTL window Describe just stamped, so it must NOT shift the
    # catalog underneath the RowDescription Describe advertised.
    storage.fingerprint = "v3"
    await conn._maybe_refresh_catalog()
    assert conn._catalog is pinned
    assert conn._catalog_fingerprint == "v2"


_UNTOKENIZABLE = "SELECT revenue_sum FROM orders WHERE status = 'x'\";--'"


async def test_untokenizable_simple_query_is_a_syntax_error() -> None:
    writer = await _run(_startup(user="u", database="jaffle") + _query(_UNTOKENIZABLE) + _query("SELECT 1") + _terminate())
    msgs = _messages(writer.buffer)
    err = next(body for t, body in msgs if t == "E")
    assert _error_sqlstate(err) == proto.SQLSTATE_SYNTAX_ERROR
    assert _types(msgs).count("Z") >= 3


async def test_untokenizable_extended_query_errors_and_session_continues() -> None:
    writer = await _run(
        _startup(user="u", database="jaffle")
        + _parse("", _UNTOKENIZABLE) + _bind("", "") + _execute("") + _sync()
        + _query("SELECT 1") + _terminate(),
    )
    msgs = _messages(writer.buffer)
    assert any(t == "E" for t, _ in msgs)
    assert _types(msgs)[-1] == "Z"
