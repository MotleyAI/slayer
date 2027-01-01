"""Spec: facade/session-settings › A connection sets query-setting defaults (The deprecated setting)."""

from __future__ import annotations

from typing import Any, LiteralString, cast

import psycopg
import pytest

from tests._wire_fixtures import Servers, pg_connect, scott_wire_fixture

servers = scott_wire_fixture()

SETTING = "slayer.native_names"
KEY = "native_names"
INVALID_VALUE = "22023"
BY_DEPT = "SELECT emp.deptno, sum(emp.sal) AS total FROM scott_model.emp GROUP BY 1 ORDER BY 1"
#: A statement the setting read differently: ``sal`` is a column of ``emp`` and the grouping key's alias.
READ_DIFFERENTLY = "SELECT emp.deptno AS sal, COUNT(*) AS n FROM scott_model.emp GROUP BY sal ORDER BY 1, 2"
#: The settings a connection takes.
TAKEN = ("main_time_dimension", "whole_periods_only", "distinct_dimension_values", "to_many_handling", "time_zone",
         "variables", "population_inferred")
Connection = psycopg.Connection[tuple[Any, ...]]


def _ran(connection: Connection, sql: str) -> tuple[list[str], list[tuple[Any, ...]]]:
    """The statement's column names and rows."""
    cursor = connection.execute(cast(LiteralString, sql))
    return [d.name for d in cursor.description or []], cursor.fetchall()


def _noticed(connection: Connection) -> list[str]:
    """The list every notice of ``connection`` is added to from now on."""
    notices: list[str] = []
    connection.add_notice_handler(lambda diagnostic: notices.append(diagnostic.message_primary or ""))
    return notices


def test_the_deprecated_setting(servers: Servers) -> None:
    """Spec scenario: The deprecated setting."""
    with pg_connect(servers.pg_port) as connection:
        connection.execute(cast(LiteralString, f"SET {SETTING} = on"))
        assert _ran(connection, f"SHOW {SETTING}")[1] == [("on",)]
        notices = _noticed(connection)
        while_on = _ran(connection, BY_DEPT)
        warned = [n for n in notices if KEY in n]
        connection.execute(cast(LiteralString, f"RESET {SETTING}"))
        assert _ran(connection, f"SHOW {SETTING}")[1] == [("",)]
        notices.clear()
        after_reset = _ran(connection, BY_DEPT)
        assert while_on == after_reset
        assert while_on[0] == ["deptno", "total"]
        assert len(while_on[1]) == 3
        assert len(warned) == 1, warned
        assert "3.0" in warned[0]
        assert [n for n in notices if KEY in n] == []


def test_the_deprecated_setting_changes_no_reading(servers: Servers) -> None:
    with pg_connect(servers.pg_port) as connection:
        plain = _ran(connection, READ_DIFFERENTLY)
        connection.execute(cast(LiteralString, f"SET {SETTING} = on"))
        assert _ran(connection, READ_DIFFERENTLY) == plain


def test_the_deprecated_setting_as_a_startup_option(servers: Servers) -> None:
    with pg_connect(servers.pg_port, options=f"-c {SETTING}=on") as connection:
        assert _ran(connection, f"SHOW {SETTING}")[1] == [("on",)]
        notices = _noticed(connection)
        assert len(_ran(connection, BY_DEPT)[1]) == 3
        assert len([n for n in notices if KEY in n]) == 1, notices


def _refusal(servers: Servers, statement: str) -> psycopg.Error:
    text = cast(LiteralString, statement)
    with pg_connect(servers.pg_port) as connection:
        with pytest.raises(psycopg.Error) as raised:
            connection.execute(text)
    return raised.value


@pytest.mark.parametrize("statement", ["SET slayer.nope = 1", "SET slayer.whole_periods_only = 'maybe'"])
def test_a_refusal_does_not_list_the_deprecated_setting(servers: Servers, statement: str) -> None:
    refusal = _refusal(servers, statement)
    assert refusal.sqlstate == INVALID_VALUE
    for setting in TAKEN:
        assert f"slayer.{setting}" in str(refusal), str(refusal)
    assert KEY not in str(refusal), str(refusal)


def test_the_deprecated_setting_takes_a_flag_only(servers: Servers) -> None:
    assert _refusal(servers, f"SET {SETTING} = 'maybe'").sqlstate == INVALID_VALUE
