"""Spec: facade/session-settings › a Postgres-wire connection sets defaults for the query settings of its statements."""

from __future__ import annotations

import datetime
from collections.abc import Iterator
from typing import Any, LiteralString, cast

import psycopg
import pytest

from tests._dev2243_fixtures import dataset, document_text, field
from tests._ossie_gate_fixtures import Table
from tests._wire_fixtures import Servers, _checked, pg_connect, scott_servers

SETTINGS = ("main_time_dimension", "whole_periods_only", "distinct_dimension_values", "to_many_handling", "time_zone",
            "variables", "population_inferred", "native_names")
#: A value each setting takes.
VALUES = {"main_time_dimension": "hiredate", "whole_periods_only": "on", "distinct_dimension_values": "off",
          "to_many_handling": "error", "time_zone": "Europe/Berlin", "variables": "d = 10",
          "population_inferred": "off", "native_names": "on"}
INVALID_VALUE = "22023"
COUNTED = "SELECT COUNT(*) AS n FROM scott_model.emp WHERE deptno = {d}"
PIN = "2025-07-15T12:00:00"
#: Two June rows (a whole month at the pin) and one July row (the month in progress).
EV = Table(name="ev", columns=(("id", "INT"), ("ts", "TIMESTAMP")),
           rows=((1, "2025-06-03 10:00:00"), (2, "2025-06-20 10:00:00"), (3, "2025-07-02 10:00:00")))
EV_MODEL = document_text(name="ev_model", datasets=[dataset(
    "ev", primary_key=["id"], fields=[field("id", datatype="Integer"), field("ts", datatype="DateTime")])])
MONTHS = "SELECT date_trunc('month', ts) AS m, COUNT(*) AS n FROM ev_model.ev GROUP BY 1"


@pytest.fixture(scope="module")
def servers(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Servers]:
    with pytest.MonkeyPatch.context() as patch:
        patch.setenv("SLAYER_NOW", PIN)
        with scott_servers(tmp_path_factory.mktemp("session_settings"), tables=[EV],
                           documents=[EV_MODEL]) as running:
            yield running


def _one(connection: psycopg.Connection[tuple[Any, ...]], sql: str) -> Any:
    row = connection.execute(cast(LiteralString, sql)).fetchone()
    assert row is not None
    return row[0]


def _rows(connection: psycopg.Connection[tuple[Any, ...]], sql: str) -> list[tuple[Any, ...]]:
    return connection.execute(cast(LiteralString, sql)).fetchall()


def _shown(connection: psycopg.Connection[tuple[Any, ...]], setting: str) -> str:
    return _one(connection, f"SHOW slayer.{setting}")


def _error(connection: psycopg.Connection[tuple[Any, ...]], sql: str) -> psycopg.Error:
    statement = cast(LiteralString, sql)
    with pytest.raises(psycopg.Error) as raised:
        connection.execute(statement)
    return raised.value


# --------------------------------------------------------------------------- #
# A connection sets query-setting defaults
# --------------------------------------------------------------------------- #
def test_set_show_and_reset(servers: Servers) -> None:
    with pg_connect(servers.pg_port, options="-c slayer.time_zone=UTC") as connection:
        connection.execute("SET slayer.time_zone = 'Europe/Berlin'")
        first = _shown(connection, "time_zone")
        connection.execute("RESET slayer.time_zone")
        assert (first, _shown(connection, "time_zone"), _shown(connection, "whole_periods_only")) == (
            "Europe/Berlin", "UTC", "")


@pytest.mark.parametrize("reset", ["RESET ALL", "DISCARD ALL"])
def test_reset_all_and_discard_all_keep_startup_values(servers: Servers, reset: str) -> None:
    with pg_connect(servers.pg_port, options="--slayer.whole_periods_only=on") as connection:
        connection.execute("SET slayer.whole_periods_only = off")
        connection.execute("SET slayer.time_zone = 'UTC'")
        connection.execute(cast(LiteralString, reset))
        assert (_shown(connection, "whole_periods_only"), _shown(connection, "time_zone")) == ("on", "")


@pytest.mark.parametrize("setting", SETTINGS)
def test_every_setting_is_set_shown_and_read_by_current_setting(servers: Servers, setting: str) -> None:
    value = VALUES[setting]
    with pg_connect(servers.pg_port) as connection:
        assert _shown(connection, setting) == ""
        connection.execute(cast(LiteralString, f"SET slayer.{setting} = '{value}'"))
        assert _shown(connection, setting) == value
        assert _one(connection, f"SELECT current_setting('slayer.{setting}')") == value


@pytest.mark.parametrize("statement", [
    "SET slayer.time_zone = 'UTC'", "SET slayer.time_zone TO 'UTC'", "SET slayer.time_zone = UTC",
    "SET slayer.time_zone TO UTC", "set SLAYER.TIME_ZONE to 'UTC'",
])
def test_every_set_spelling(servers: Servers, statement: str) -> None:
    with pg_connect(servers.pg_port) as connection:
        connection.execute(cast(LiteralString, statement))
        assert _shown(connection, "time_zone") == "UTC"


@pytest.mark.parametrize("options", ["-c slayer.time_zone=UTC", "--slayer.time_zone=UTC"])
def test_both_startup_spellings(servers: Servers, options: str) -> None:
    with pg_connect(servers.pg_port, options=options) as connection:
        assert _shown(connection, "time_zone") == "UTC"


@pytest.mark.parametrize("flag", ["on", "off", "true", "false", "yes", "no", "1", "0", "ON", "True", "YES"])
def test_a_flag_takes_postgres_boolean_spellings(servers: Servers, flag: str) -> None:
    with pg_connect(servers.pg_port) as connection:
        connection.execute(cast(LiteralString, f"SET slayer.native_names = '{flag}'"))
        assert _one(connection, "SELECT 1") == 1


@pytest.mark.parametrize("statement", [
    "SET slayer.whole_periods_only = 'maybe'", "SET slayer.variables = 'a = '", "SET slayer.name = 'q'",
    "SET slayer.nope = 1", pytest.param(f"SET slayer.variables = 'a = {'[' * 3000}1{']' * 3000}'", id="deep"),
])
def test_refused_values_and_names(servers: Servers, statement: str) -> None:
    with pg_connect(servers.pg_port, options="-c slayer.whole_periods_only=on") as connection:
        connection.execute("SET slayer.variables = 'd = 10'")
        refusal = _error(connection, statement)
        assert refusal.sqlstate == INVALID_VALUE
        for setting in SETTINGS:
            assert (setting in str(refusal)) == (setting != "native_names"), str(refusal)
        assert (_shown(connection, "whole_periods_only"), _shown(connection, "variables")) == ("on", "d = 10")


def test_an_empty_with_is_refused_beside_a_default(servers: Servers) -> None:
    statement = "SELECT COUNT(*) AS n FROM scott_model.emp WITH ()"
    with pg_connect(servers.pg_port) as connection:
        bare = str(_error(connection, statement))
    with pg_connect(servers.pg_port, options="-c slayer.time_zone=UTC") as connection:
        assert str(_error(connection, statement)) == bare
    assert "WITH (…) takes at least one key" in bare


def test_a_refused_startup_value(servers: Servers) -> None:
    with pytest.raises(psycopg.Error) as raised, \
            pg_connect(servers.pg_port, options="-c slayer.whole_periods_only=maybe") as connection:
        connection.execute("SELECT deptno FROM scott_model.emp")
    assert "whole_periods_only" in str(raised.value)


# --------------------------------------------------------------------------- #
# A default acts as the statement's own setting unless the statement sets it
# --------------------------------------------------------------------------- #
def test_a_default_and_an_override(servers: Servers) -> None:
    with pg_connect(servers.pg_port) as connection:
        connection.execute("SET slayer.variables = 'd = 10'")
        assert _rows(connection, COUNTED) == [(3,)]
        assert _rows(connection, COUNTED + " WITH (variables = (d = 20))") == [(5,)]


def test_the_statements_variables_win_as_a_whole_map(servers: Servers) -> None:
    with pg_connect(servers.pg_port) as connection:
        connection.execute("SET slayer.variables = 'd = 10, j = ''CLERK'''")
        refusal = _error(connection, COUNTED + " AND job = {j} WITH (variables = (d = 20))")
        assert "Undefined variable 'j'" in str(refusal)


def test_a_default_reaches_an_extended_statement(servers: Servers) -> None:
    with pg_connect(servers.pg_port) as connection:
        connection.execute("SET slayer.variables = 'd = 10'")
        with psycopg.RawCursor(connection) as cursor:
            assert cursor.execute(cast(LiteralString, COUNTED + " AND sal > $1"), [0], prepare=True).fetchall() == [
                (3,)]


def _describe(connection: psycopg.Connection[tuple[Any, ...]], sql: str) -> list[str]:
    pgconn = connection.pgconn
    pgconn.send_prepare(b"d", sql.encode())
    _checked(connection)
    pgconn.send_describe_prepared(b"d")
    info = _checked(connection)
    return [(info.fname(i) or b"").decode() for i in range(info.nfields)]


def test_describe_reads_the_defaults(servers: Servers) -> None:
    sql = "SELECT emp.deptno, sum(emp.sal) AS total FROM scott_model.emp GROUP BY 1"
    with pg_connect(servers.pg_port) as connection:
        connection.execute("SET slayer.native_names = on")
        described = _describe(connection, sql)
        cursor = connection.execute(cast(LiteralString, sql))
        executed = [d.name for d in cursor.description or []]
    assert described == executed == ["deptno", "total"]


def test_describe_reads_a_default_variable(servers: Servers) -> None:
    with pg_connect(servers.pg_port) as connection:
        connection.execute("SET slayer.variables = 'd = 10'")
        assert _describe(connection, COUNTED) == ["n"]


CANNOT_TAKE = "SELECT hiredate, AGG(emp_count) FROM scott_model.emp GROUP BY hiredate"


def _code_and_message(error: psycopg.Error) -> tuple[str | None, str | None]:
    return error.sqlstate, error.diag.message_primary


def _reference_error(servers: Servers) -> tuple[str | None, str | None]:
    with pg_connect(servers.pg_port) as connection:
        return _code_and_message(_error(connection, CANNOT_TAKE + " WITH (to_many_handling = 'nope')"))


def test_a_default_a_statement_cannot_take(servers: Servers) -> None:
    want = _reference_error(servers)
    with pg_connect(servers.pg_port) as connection:
        connection.execute("SET slayer.to_many_handling = 'nope'")
        simple = _error(connection, CANNOT_TAKE)
        assert _code_and_message(simple) == want
        connection.pgconn.send_prepare(b"p", CANNOT_TAKE.encode())
        with pytest.raises(psycopg.Error) as parsed:
            _checked(connection)
        assert _code_and_message(parsed.value) == want
        statement = cast(LiteralString, CANNOT_TAKE)
        with psycopg.RawCursor(connection) as cursor, pytest.raises(psycopg.Error) as executed:
            cursor.execute(statement, [], prepare=True)
        assert _code_and_message(executed.value) == want


def test_the_outermost_query_reads_the_default(servers: Servers) -> None:
    with pg_connect(servers.pg_port) as connection:
        assert len(_rows(connection, MONTHS)) == 2
        assert len(_rows(connection, MONTHS + " WITH (whole_periods_only = TRUE)")) == 1
        connection.execute("SET slayer.whole_periods_only = on")
        months = _rows(connection, MONTHS)
    assert [(m.date() if isinstance(m, datetime.datetime) else m, n) for m, n in months] == [
        (datetime.date(2025, 6, 1), 2)]


def test_ctes_keep_their_own_settings(servers: Servers) -> None:
    sql = (f"WITH c AS ({MONTHS} WITH (whole_periods_only = FALSE)) "
           "SELECT COUNT(*) AS months FROM c")
    with pg_connect(servers.pg_port) as connection:
        connection.execute("SET slayer.whole_periods_only = on")
        assert _rows(connection, sql) == [(2,)]
        assert len(_rows(connection, MONTHS)) == 1


def test_the_settings_are_per_connection(servers: Servers) -> None:
    with pg_connect(servers.pg_port) as one, pg_connect(servers.pg_port) as other:
        one.execute("SET slayer.variables = 'd = 10'")
        assert _rows(one, COUNTED) == [(3,)]
        assert _shown(other, "variables") == ""
        assert "Undefined variable 'd'" in str(_error(other, COUNTED))


def test_startup_then_set_then_with(servers: Servers) -> None:
    with pg_connect(servers.pg_port, options="-c slayer.whole_periods_only=on") as connection:
        assert len(_rows(connection, MONTHS)) == 1
        connection.execute("SET slayer.whole_periods_only = off")
        assert len(_rows(connection, MONTHS)) == 2
        assert len(_rows(connection, MONTHS + " WITH (whole_periods_only = TRUE)")) == 1
        connection.execute("RESET slayer.whole_periods_only")
        assert len(_rows(connection, MONTHS)) == 1
        assert len(_rows(connection, MONTHS + " WITH (whole_periods_only = FALSE)")) == 2


#: Setting → (its ``SET`` value, the same value in a statement's ``WITH``).
EQUIVALENTS = {
    "main_time_dimension": ("'hiredate'", "'hiredate'"), "whole_periods_only": ("on", "TRUE"),
    "distinct_dimension_values": ("off", "FALSE"), "to_many_handling": ("'error'", "'error'"),
    "time_zone": ("'Europe/Berlin'", "'Europe/Berlin'"), "population_inferred": ("off", "FALSE"),
    "native_names": ("on", "TRUE"),
}
JOINED = ("SELECT dept.dname, date_trunc('year', hiredate) AS y, COUNT(*) AS n FROM scott_model.emp "
          "GROUP BY 1, 2 ORDER BY 1, 2")


def _outcome(connection: psycopg.Connection[tuple[Any, ...]], sql: str) -> tuple[Any, ...]:
    """The statement's columns and rows, or its refusal's SQLSTATE and message."""
    try:
        cursor = connection.execute(cast(LiteralString, sql))
    except psycopg.Error as refusal:
        return refusal.sqlstate, refusal.diag.message_primary
    return [d.name for d in cursor.description or []], cursor.fetchall()


@pytest.mark.parametrize("setting", list(EQUIVALENTS))
def test_a_default_reads_as_the_statements_own_setting(servers: Servers, setting: str) -> None:
    value, literal = EQUIVALENTS[setting]
    with pg_connect(servers.pg_port) as connection:
        own = _outcome(connection, f"{JOINED} WITH ({setting} = {literal})")
        connection.execute(cast(LiteralString, f"SET slayer.{setting} = {value}"))
        assert _outcome(connection, JOINED) == own
