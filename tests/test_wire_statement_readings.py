"""Spec: facade/statements › The Postgres wire reads a refused statement that has one reading."""

from __future__ import annotations

import contextlib
from collections.abc import Generator
from typing import Any, LiteralString, cast

import psycopg
import pyarrow as pa
import pytest
from pydantic import BaseModel

from slayer.flight import handlers as flight_handlers
from slayer.pg_facade import connection as pg_connection
from tests._list_fix_fixtures import LIST_DS
from tests._readings_fixtures import BY_BUYER, BY_TIER, CALL, HEAD, READ_E, STILL_REFUSED, TAG_COUNTS, TO_MANY, VALUE, wire_fixture
from tests._wire_fixtures import OSSIE, Servers, _checked, flight_run, flight_schema, pg_connect

servers = wire_fixture()

DEPRECATED_FEATURE = "01P01"
UNDEFINED_COLUMN = "42703"
Connection = psycopg.Connection[tuple[Any, ...]]
PARSED = "SELECT tier, SUM(orders.amount) AS s FROM customers WHERE id > $1 GROUP BY 1 ORDER BY 1"
#: int2, int4, int8: an integer parameter.
INTEGER_OIDS = (21, 23, 20)
TEXT_OIDS = (25, 1043)
FLOAT_OIDS = (700, 701, 1700)


class _Notice(BaseModel):
    """A notice's fields, read while its handler runs: psycopg frees them once it returns."""

    sqlstate: str | None
    message_primary: str | None


@contextlib.contextmanager
def _connection(servers: Servers, *, conformance: str = "slayer") -> Generator[tuple[Connection, list[_Notice]]]:
    """A connection to the list model and every notice it receives."""
    with pg_connect(servers.pg_port, dbname=LIST_DS, conformance=conformance) as connection:
        notices: list[_Notice] = []
        connection.add_notice_handler(lambda diagnostic: notices.append(
            _Notice(sqlstate=diagnostic.sqlstate, message_primary=diagnostic.message_primary)))
        yield connection, notices


def _rows(connection: Connection, sql: str) -> list[tuple[Any, ...]]:
    return [tuple(row) for row in connection.execute(cast(LiteralString, sql)).fetchall()]


def _floats(rows: list[tuple[Any, ...]]) -> list[tuple[Any, ...]]:
    return [(key, float(value)) for key, value in rows]


# --------------------------------------------------------------------------- #
# Simple protocol
# --------------------------------------------------------------------------- #
def test_a_statement_is_read_over_the_wire(servers: Servers) -> None:
    """Spec scenario: A statement is read over the wire."""
    with _connection(servers) as (connection, notices):
        assert _floats(_rows(connection, TO_MANY)) == BY_TIER
    (notice,) = notices
    assert notice.sqlstate == DEPRECATED_FEATURE
    message = notice.message_primary or ""
    assert "SUM(orders.amount)" in message.replace("AGG(SUM(orders.amount))", ""), message
    assert "AGG(SUM(orders.amount))" in message, message


@pytest.mark.parametrize(("text", "rows", "spellings"), [
    (CALL, TAG_COUNTS, ("UNNEST(tags)", "CROSS JOIN UNNEST(tags) AS e")),
    (VALUE, TAG_COUNTS, ("e.value",)),
    (HEAD, BY_BUYER, ("buyer.name", "o.buyer.name")),
], ids=["unnest call", "value member", "relationship head"])
def test_each_reading_runs_over_the_wire(servers: Servers, text: str, rows: list[tuple[Any, ...]],
                                         spellings: tuple[str, ...]) -> None:
    """Spec scenario: Each reading runs over the wire."""
    with _connection(servers) as (connection, notices):
        assert _rows(connection, text) == rows
    (notice,) = notices
    assert notice.sqlstate == DEPRECATED_FEATURE
    for spelling in spellings:
        assert spelling in (notice.message_primary or ""), notice.message_primary


def test_two_readings_two_notices(servers: Servers) -> None:
    """Spec scenario: Two readings, two notices."""
    with _connection(servers) as (connection, notices):
        assert _rows(connection, "SELECT MAX(buyer.id) AS m FROM orders o CROSS JOIN products p") == [(2,)]
    assert [n.sqlstate for n in notices] == [DEPRECATED_FEATURE, DEPRECATED_FEATURE]
    messages = sorted(n.message_primary or "" for n in notices)
    assert any("AGG(MAX(o.buyer.id))" in m for m in messages), messages
    assert any("o.buyer.id" in m and "AGG(" not in m for m in messages), messages


def test_a_statement_still_refused_keeps_its_sqlstate(servers: Servers) -> None:
    """Spec scenario: A statement still refused keeps its SQLSTATE."""
    sql = cast(LiteralString, STILL_REFUSED)
    with _connection(servers) as (connection, notices):
        with pytest.raises(psycopg.Error) as raised:
            connection.execute(sql)
    assert raised.value.sqlstate == UNDEFINED_COLUMN
    assert READ_E in str(raised.value), raised.value
    assert notices == []


def test_the_strict_conformance_over_the_wire(servers: Servers) -> None:
    """Spec scenario: The strict conformance over the wire."""
    text = cast(LiteralString, "SELECT buyer.name, COUNT(*) AS n FROM orders o CROSS JOIN products p GROUP BY 1")
    with _connection(servers, conformance=OSSIE) as (connection, notices):
        with pytest.raises(psycopg.Error) as raised:
            connection.execute(text)
    assert "o.buyer.name" in str(raised.value), raised.value
    assert notices == []


# --------------------------------------------------------------------------- #
# Extended protocol
# --------------------------------------------------------------------------- #
def test_the_extended_protocol(servers: Servers) -> None:
    """Spec scenario: The extended protocol."""
    with _connection(servers) as (connection, notices):
        pgconn = connection.pgconn
        pgconn.send_prepare(b"s", PARSED.encode(), None)
        _checked(connection)
        pgconn.send_describe_prepared(b"s")
        info = _checked(connection)
        (parameter,) = [info.param_type(i) for i in range(info.nparams)]
        assert parameter in INTEGER_OIDS, parameter
        assert [(info.fname(i) or b"").decode() for i in range(info.nfields)] == ["tier", "s"]
        assert info.ftype(0) in TEXT_OIDS
        assert info.ftype(1) in FLOAT_OIDS
        assert notices == []
        with psycopg.RawCursor(connection) as cursor:
            for run in (1, 2):
                rows = cursor.execute(cast(LiteralString, PARSED), [0], prepare=True).fetchall()
                assert _floats([tuple(r) for r in rows]) == BY_TIER
                assert [n.sqlstate for n in notices] == [DEPRECATED_FEATURE] * run
                assert "AGG(SUM(orders.amount))" in (notices[-1].message_primary or ""), notices[-1]


# --------------------------------------------------------------------------- #
# Flight SQL refuses
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("ask", ["run", "schema"])
def test_flight_sql_refuses(servers: Servers, ask: str) -> None:
    """Spec scenario: Flight SQL refuses."""
    text = "SELECT tier, SUM(orders.amount) AS s FROM customers GROUP BY 1"
    with pytest.raises(pa.ArrowInvalid) as raised:
        (flight_run if ask == "run" else flight_schema)(servers.flight_port, text)
    shown = str(raised.value)
    assert "DistinctDimensionValuesError" in shown, shown
    assert "AGG(SUM(orders.amount))" in shown, shown


def test_flight_sql_refuses_the_value_member(servers: Servers) -> None:
    with pytest.raises(pa.ArrowInvalid) as raised:
        flight_run(servers.flight_port, "SELECT e.value AS t FROM customers CROSS JOIN UNNEST(tags) AS e")
    assert READ_E in str(raised.value), raised.value


# --------------------------------------------------------------------------- #
# Who passes forgiving
# --------------------------------------------------------------------------- #
ENTRY_POINTS = ("execute_slayer_sql", "describe_slayer_sql", "describe_slayer_sql_parameters")


def _spy(monkeypatch: pytest.MonkeyPatch, module: Any) -> dict[str, list[bool]]:
    """``forgiving`` of each entry-point call ``module`` makes from now on, by entry point."""
    seen: dict[str, list[bool]] = {name: [] for name in ENTRY_POINTS}
    for name in ENTRY_POINTS:
        original = getattr(module, name)

        async def recorded(*args: Any, _name: str = name, _original: Any = original, **kwargs: Any) -> Any:
            seen[_name].append(bool(kwargs.get("forgiving", False)))
            return await _original(*args, **kwargs)

        monkeypatch.setattr(module, name, recorded)
    return seen


def test_the_postgres_wire_passes_forgiving(servers: Servers, monkeypatch: pytest.MonkeyPatch) -> None:
    seen = _spy(monkeypatch, pg_connection)
    with _connection(servers) as (connection, notices):
        assert _floats(_rows(connection, TO_MANY)) == BY_TIER
        with psycopg.RawCursor(connection) as cursor:
            rows = cursor.execute(cast(LiteralString, PARSED), [0], prepare=True).fetchall()
        assert _floats([tuple(r) for r in rows]) == BY_TIER
    assert len(notices) == 2, notices
    assert all(seen.values()), seen
    assert {flag for flags in seen.values() for flag in flags} == {True}, seen


@pytest.mark.parametrize("ask", ["run", "schema"])
def test_flight_sql_never_passes_forgiving(servers: Servers, monkeypatch: pytest.MonkeyPatch, ask: str) -> None:
    seen = _spy(monkeypatch, flight_handlers)
    with pytest.raises(pa.ArrowInvalid) as raised:
        (flight_run if ask == "run" else flight_schema)(servers.flight_port, TO_MANY)
    assert "AGG(SUM(orders.amount))" in str(raised.value), raised.value
    assert any(seen.values()), seen
    assert {flag for flags in seen.values() for flag in flags} == {False}, seen
