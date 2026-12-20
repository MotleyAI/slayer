"""Spec: facade/conformance › a connection selects the conformance its data statements are read under."""

from __future__ import annotations

import logging
from typing import Any, LiteralString, cast

import psycopg
import pyarrow as pa
import pytest

from slayer.facade.statements import startup_settings
from tests._slayer_sql_surfaces import names_ossie
from tests._wire_fixtures import (
    OSSIE,
    SLAYER,
    Servers,
    _checked,
    flight_rows,
    flight_run,
    pg_connect,
    pg_error,
    pg_run,
    scott_wire_fixture,
)

servers = scott_wire_fixture()

BARE = "SELECT deptno, sum_sal FROM scott_model.emp ORDER BY deptno"
AGG = "SELECT deptno, AGG(sum_sal) FROM scott_model.emp GROUP BY deptno"
PAYROLL = [(10, 8750.0), (20, 10875.0), (30, 9400.0)]
COLUMNS = ("SELECT table_name, column_name, data_type, column_kind FROM information_schema.columns "
           "WHERE table_schema = 'scott_model' ORDER BY table_name, ordinal_position")
#: A refused statement (``facade/statements`` › Errors carry a SQLSTATE by error type).
REFUSED = "42000"
INVALID_VALUE = "22023"


def _payroll(rows: list[tuple[Any, ...]]) -> list[tuple[int, float]]:
    return sorted((int(deptno), float(total)) for deptno, total in rows)


def _one(connection: psycopg.Connection[tuple[Any, ...]], sql: str) -> Any:
    row = connection.execute(cast(LiteralString, sql)).fetchone()
    assert row is not None
    return row[0]


def _connect_and_run(port: int, *, options: str) -> None:
    """Connect with startup ``options`` and run a statement: an option the server refuses fails at one or the other."""
    with pg_connect(port, options=options) as connection:
        connection.execute(cast(LiteralString, BARE))


def _shown(connection: psycopg.Connection[tuple[Any, ...]]) -> str:
    return _one(connection, "SHOW slayer.conformance")


def _reads_bare_measures(connection: psycopg.Connection[tuple[Any, ...]]) -> bool:
    """Whether the connection's statements are read under ``slayer``."""
    try:
        rows = connection.execute(cast(LiteralString, BARE)).fetchall()
    except psycopg.Error as failure:
        assert failure.sqlstate == REFUSED, failure
        return False
    assert _payroll(rows) == PAYROLL
    return True


# --------------------------------------------------------------------------- #
# Postgres wire
# --------------------------------------------------------------------------- #
def test_the_default_evaluates_a_bare_measure(servers: Servers) -> None:
    assert _payroll(pg_run(servers.pg_port, BARE).rows) == PAYROLL
    with pg_connect(servers.pg_port) as connection:
        assert _shown(connection) == SLAYER


def test_a_startup_option_selects_ossie(servers: Servers) -> None:
    refusal = pg_error(servers.pg_port, BARE, conformance=OSSIE)
    assert refusal.sqlstate == REFUSED
    assert "AGG(sum_sal)" in str(refusal)
    assert _payroll(pg_run(servers.pg_port, AGG, conformance=OSSIE).rows) == PAYROLL


def test_set_show_and_reset(servers: Servers) -> None:
    with pg_connect(servers.pg_port) as connection:
        connection.execute("SET slayer.conformance = 'ossie'")
        first = _shown(connection)
        assert not _reads_bare_measures(connection)
        connection.execute("RESET slayer.conformance")
        assert (first, _shown(connection)) == (OSSIE, SLAYER)
        assert _reads_bare_measures(connection)


@pytest.mark.parametrize("statement", [
    "SET slayer.conformance = 'ossie'",
    "SET slayer.conformance TO 'ossie'",
    "SET slayer.conformance = ossie",
    "SET slayer.conformance TO ossie",
    "SET slayer.conformance = 'OSSIE'",
    "set SLAYER.CONFORMANCE to 'Ossie'",
])
def test_every_set_spelling_selects_ossie(servers: Servers, statement: str) -> None:
    with pg_connect(servers.pg_port) as connection:
        connection.execute(cast(LiteralString, statement))
        assert _shown(connection).lower() == OSSIE
        assert not _reads_bare_measures(connection)


@pytest.mark.parametrize("statement", ["SET slayer.conformance = slayer", "SET slayer.conformance TO 'SLAYER'"])
def test_set_selects_slayer_over_a_startup_option(servers: Servers, statement: str) -> None:
    with pg_connect(servers.pg_port, conformance=OSSIE) as connection:
        assert not _reads_bare_measures(connection)
        connection.execute(cast(LiteralString, statement))
        assert _reads_bare_measures(connection)


def test_reset_restores_the_startup_value(servers: Servers) -> None:
    with pg_connect(servers.pg_port, conformance=OSSIE) as connection:
        connection.execute("SET slayer.conformance = 'slayer'")
        assert _shown(connection) == SLAYER
        connection.execute("RESET slayer.conformance")
        assert _shown(connection) == OSSIE
        assert not _reads_bare_measures(connection)


def test_current_setting_returns_the_conformance(servers: Servers) -> None:
    with pg_connect(servers.pg_port) as connection:
        before = _one(connection, "SELECT current_setting('slayer.conformance')")
        connection.execute("SET slayer.conformance = 'ossie'")
        assert (before, _one(connection, "SELECT current_setting('slayer.conformance')")) == (SLAYER, OSSIE)


def test_the_conformance_is_per_connection(servers: Servers) -> None:
    with pg_connect(servers.pg_port) as one, pg_connect(servers.pg_port) as other:
        one.execute("SET slayer.conformance = 'ossie'")
        assert (_shown(one), _shown(other)) == (OSSIE, SLAYER)
        assert _reads_bare_measures(other)


def test_a_prepared_statement_runs_under_the_conformance_at_execute(servers: Servers) -> None:
    """Prepared under ``slayer``, which reads it; run after the connection selects ``ossie``, which does not."""
    with pg_connect(servers.pg_port) as connection:
        connection.pgconn.send_prepare(b"s", b"SELECT deptno, sum_sal FROM scott_model.emp WHERE deptno = $1")
        _checked(connection)
        connection.execute("SET slayer.conformance = 'ossie'")
        connection.pgconn.send_query_prepared(b"s", [b"10"])
        with pytest.raises(psycopg.Error) as raised:
            _checked(connection)
    assert raised.value.sqlstate == REFUSED


def test_an_escaped_space_stays_in_its_startup_option() -> None:
    options = r"--application-name=report\ --slayer.conformance=ossie -c slayer.conformance=slayer"
    assert startup_settings(options) == {
        "application_name": "report --slayer.conformance=ossie", "slayer.conformance": "slayer"}


@pytest.mark.parametrize("value", ["ossie-l3", "strict", ""])
def test_an_unknown_value_is_refused_and_changes_nothing(servers: Servers, value: str) -> None:
    with pg_connect(servers.pg_port) as connection:
        connection.execute("SET slayer.conformance = 'ossie'")
        statement = cast(LiteralString, f"SET slayer.conformance = '{value}'")
        with pytest.raises(psycopg.Error) as raised:
            connection.execute(statement)
        assert raised.value.sqlstate == INVALID_VALUE
        assert SLAYER in str(raised.value)
        assert OSSIE in str(raised.value)
        assert _shown(connection) == OSSIE
        assert not _reads_bare_measures(connection)


#: The doors an ``ossie-l3`` refusal names.
LAYER3_DOORS = ("REST", "MCP", "Python client", "CLI")


def test_ossie_l3_is_refused_naming_the_doors_that_take_it(servers: Servers) -> None:
    with pg_connect(servers.pg_port) as connection:
        connection.execute("SET slayer.conformance = 'ossie'")
        with pytest.raises(psycopg.Error) as raised:
            connection.execute("SET slayer.conformance = 'ossie-l3'")
        assert raised.value.sqlstate == INVALID_VALUE
        for door in LAYER3_DOORS:
            assert door in str(raised.value), str(raised.value)
        assert _shown(connection) == OSSIE


def test_flight_refuses_ossie_l3_naming_the_doors_that_take_it(servers: Servers) -> None:
    with pytest.raises(pa.ArrowInvalid) as raised:
        flight_run(servers.flight_port, AGG, conformance="ossie-l3")
    for door in LAYER3_DOORS:
        assert door in str(raised.value), str(raised.value)


def test_the_ossie_l3_refusal_names_the_missing_sql_query_representation(servers: Servers) -> None:
    with pg_connect(servers.pg_port) as connection, pytest.raises(psycopg.Error) as raised:
        connection.execute("SET slayer.conformance = 'ossie-l3'")
    assert "no SQL query representation" in str(raised.value)
    with pytest.raises(pa.ArrowInvalid) as flight:
        flight_run(servers.flight_port, AGG, conformance="ossie-l3")
    assert "no SQL query representation" in str(flight.value)


def test_an_unknown_startup_value_is_refused(servers: Servers) -> None:
    with pytest.raises(psycopg.Error) as raised:
        _connect_and_run(servers.pg_port, options="-c slayer.conformance=ossie-l3")
    assert SLAYER in str(raised.value)
    assert OSSIE in str(raised.value)


# --------------------------------------------------------------------------- #
# Flight SQL
# --------------------------------------------------------------------------- #
def test_a_flight_header_selects_the_conformance_per_call(servers: Servers) -> None:
    with pytest.raises(pa.ArrowInvalid, match=r"AGG\(sum_sal\)"):
        flight_run(servers.flight_port, BARE, conformance=OSSIE)
    assert _payroll(flight_rows(flight_run(servers.flight_port, BARE))) == PAYROLL
    assert _payroll(flight_rows(flight_run(servers.flight_port, AGG, conformance=OSSIE))) == PAYROLL


def test_a_flight_header_is_read_in_any_letter_case(servers: Servers) -> None:
    with pytest.raises(pa.ArrowInvalid, match=r"AGG\(sum_sal\)"):
        flight_run(servers.flight_port, BARE, conformance="OSSIE")


def test_flight_refuses_an_unknown_value(servers: Servers) -> None:
    with pytest.raises(pa.ArrowInvalid) as raised:
        flight_run(servers.flight_port, AGG, conformance="ossie-l3")
    assert SLAYER in str(raised.value)
    assert OSSIE in str(raised.value)


# --------------------------------------------------------------------------- #
# The catalog does not vary
# --------------------------------------------------------------------------- #
def test_the_postgres_catalog_is_the_same_under_each_conformance(servers: Servers) -> None:
    default = pg_run(servers.pg_port, COLUMNS).rows
    assert ("emp", "sum_sal") in {(table, column) for table, column, _, _ in default}
    assert pg_run(servers.pg_port, COLUMNS, conformance=OSSIE).rows == default


def test_the_flight_catalog_is_the_same_under_each_conformance(servers: Servers) -> None:
    default = flight_run(servers.flight_port, COLUMNS).to_pylist()
    assert ("emp", "sum_sal") in {(row["table_name"], row["column_name"]) for row in default}
    assert flight_run(servers.flight_port, COLUMNS, conformance=OSSIE).to_pylist() == default


# --------------------------------------------------------------------------- #
# The deprecated spelling
# --------------------------------------------------------------------------- #
def test_the_deprecated_spelling_on_the_postgres_wire(servers: Servers) -> None:
    """``ossie-l2`` is read as ``ossie``, its ``SET`` answered with one NOTICE naming ``ossie``."""
    notices: list[str] = []
    with pg_connect(servers.pg_port) as connection:
        connection.add_notice_handler(lambda diagnostic: notices.append(diagnostic.message_primary or ""))
        connection.execute("SET slayer.conformance = 'ossie-l2'")
        assert len(notices) == 1, notices
        assert names_ossie(notices[0].replace("ossie-l2", "")), notices
        assert _shown(connection) == "ossie"
        assert _one(connection, "SELECT current_setting('slayer.conformance')") == "ossie"
        assert not _reads_bare_measures(connection)


def test_the_deprecated_spelling_on_flight_is_logged(servers: Servers, caplog: pytest.LogCaptureFixture) -> None:
    with caplog.at_level(logging.WARNING), pytest.raises(pa.ArrowInvalid, match=r"AGG\(sum_sal\)"):
        flight_run(servers.flight_port, BARE, conformance="ossie-l2")
    logged = [r.getMessage() for r in caplog.records if "ossie-l2" in r.getMessage()]
    assert len(logged) == 1, logged
    assert names_ossie(logged[0].replace("ossie-l2", ""))
