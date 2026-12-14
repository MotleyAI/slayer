"""Spec: facade/parameters › a value bound on the Postgres wire or Flight SQL is a typed literal of the statement."""

from __future__ import annotations

import datetime as dt
from decimal import Decimal
from typing import Any

import pyarrow as pa
import pyarrow.flight as fl
import pytest
from google.protobuf.any_pb2 import Any as PbAny
from psycopg.types.numeric import Int8

from slayer.core.enums import DataType
from slayer.flight import _flight_sql_pb2 as fsql_pb
from slayer.pg_facade import protocol as proto
from slayer.pg_facade.types import datatype_to_oid
from tests._wire_fixtures import (
    Prepared,
    Servers,
    flight_client,
    flight_rows,
    pg_connect,
    pg_describe,
    pg_error,
    pg_run,
    scott_wire_fixture,
)

servers = scott_wire_fixture()

DEPT_10 = [("CLARK",), ("KING",), ("MILLER",)]
DEPT_20 = [("ADAMS",), ("FORD",), ("JONES",), ("SCOTT",), ("SMITH",)]
HIRED_FROM_1982 = [("ADAMS",), ("MILLER",), ("SCOTT",)]
PAID_OVER_2975 = [("FORD",), ("KING",), ("SCOTT",)]
UTC = dt.timezone.utc

#: One placeholder ``{p}`` per statement, the value bound to it, and the rows a literal of that value selects.
TYPED_VALUES: list[tuple[str, str, Any, list[tuple[Any, ...]]]] = [
    ("integer", "SELECT ename FROM scott_model.emp WHERE deptno = {p} ORDER BY ename", 10, DEPT_10),
    ("numeric", "SELECT ename FROM scott_model.emp WHERE sal > {p} ORDER BY ename", Decimal("2975.00"),
     PAID_OVER_2975),
    ("float", "SELECT ename FROM scott_model.emp WHERE sal > {p} ORDER BY ename", 2975.5, PAID_OVER_2975),
    ("boolean", "SELECT ename FROM scott_model.emp WHERE (comm IS NULL) = {p} AND deptno = 30 ORDER BY ename",
     True, [("BLAKE",), ("JAMES",)]),
    ("text", "SELECT ename FROM scott_model.emp WHERE job = {p} ORDER BY ename", "ANALYST", [("FORD",), ("SCOTT",)]),
    ("date", "SELECT ename FROM scott_model.emp WHERE hiredate >= {p} ORDER BY ename", dt.date(1982, 1, 1),
     HIRED_FROM_1982),
    ("timestamp", "SELECT ename FROM scott_model.emp WHERE CAST(hiredate AS TIMESTAMP) >= {p} ORDER BY ename",
     dt.datetime(1982, 1, 1), HIRED_FROM_1982),
    ("timestamptz", "SELECT ename FROM scott_model.emp WHERE hiredate >= {p} ORDER BY ename",
     dt.datetime(1982, 1, 1, tzinfo=UTC), HIRED_FROM_1982),
    ("time", "SELECT COUNT(*) AS n FROM scott_model.emp WHERE CAST('12:30:00' AS TIME) > {p}", dt.time(12, 0),
     [(14,)]),
]
TYPED_IDS = [name for name, _, _, _ in TYPED_VALUES]

EACH_TYPE = ("SELECT ename FROM scott_model.emp WHERE deptno = {0} AND hiredate >= {1} AND job = {2} "
             "ORDER BY ename")
LIMIT_IN_NULL = ("SELECT ename FROM scott_model.emp WHERE deptno IN ({0}, {1}) AND comm IS NOT DISTINCT FROM {2} "
                 "ORDER BY ename LIMIT {3}")


def _dollars(template: str) -> str:
    return template.format(*(f"${n}" for n in range(1, 10)))


def _marks(template: str) -> str:
    return template.format(*("?" for _ in range(9)))


def _close(port: int, handle: bytes) -> None:
    request = fsql_pb.ActionClosePreparedStatementRequest()  # pyright: ignore[reportAttributeAccessIssue]
    request.prepared_statement_handle = handle
    wrapped = PbAny()
    wrapped.type_url = "type.googleapis.com/arrow.flight.protocol.sql.ActionClosePreparedStatementRequest"
    wrapped.value = request.SerializeToString()
    with flight_client(port) as client:
        list(client.do_action(fl.Action("ClosePreparedStatement",  # pyright: ignore[reportPrivateImportUsage]
                                        wrapped.SerializeToString())))


def _bind_and_execute(prepared: Prepared, rows: pa.Table) -> pa.Table:
    """Bind ``rows`` and execute: a bind the server refuses fails at one step or the other."""
    return prepared.execute(prepared.bind(rows))


def _one_row(prepared: Prepared, *values: Any) -> pa.Table:
    fields = list(prepared.parameter_schema)
    return pa.table([pa.array([v], type=f.type) for f, v in zip(fields, values)], names=[f.name for f in fields])


# --------------------------------------------------------------------------- #
# A bound value is a literal of the statement
# --------------------------------------------------------------------------- #
class TestValuesOfEachType:
    def test_postgres_binds_an_integer_a_date_and_a_text(self, servers: Servers) -> None:
        got = pg_run(servers.pg_port, _dollars(EACH_TYPE), [20, dt.date(1981, 1, 1), "ANALYST"])
        assert got.rows == [("FORD",), ("SCOTT",)]

    def test_flight_binds_an_integer_a_date_and_a_text(self, servers: Servers) -> None:
        got = Prepared(servers.flight_port, _marks(EACH_TYPE)).run(20, dt.date(1981, 1, 1), "ANALYST")
        assert flight_rows(got) == [("FORD",), ("SCOTT",)]

    @pytest.mark.parametrize(("sql", "value", "want"), [v[1:] for v in TYPED_VALUES], ids=TYPED_IDS)
    def test_postgres_accepts_every_result_type(self, servers: Servers, sql: str, value: Any,
                                                want: list[tuple[Any, ...]]) -> None:
        assert pg_run(servers.pg_port, sql.format(p="$1"), [value]).rows == want

    @pytest.mark.parametrize(("sql", "value", "want"), [v[1:] for v in TYPED_VALUES], ids=TYPED_IDS)
    def test_flight_accepts_every_result_type(self, servers: Servers, sql: str, value: Any,
                                              want: list[tuple[Any, ...]]) -> None:
        prepared = Prepared(servers.flight_port, sql.format(p="?"))
        (field,) = list(prepared.parameter_schema)
        row = pa.table([pa.array([value], type=pa.array([value]).type)], names=[field.name])
        assert flight_rows(prepared.execute(prepared.bind(row))) == want

    def test_postgres_accepts_an_int8(self, servers: Servers) -> None:
        sql = "SELECT ename FROM scott_model.emp WHERE deptno = $1 ORDER BY ename"
        assert pg_run(servers.pg_port, sql, [Int8(10)]).rows == DEPT_10

    def test_postgres_binds_null(self, servers: Servers) -> None:
        sql = "SELECT COUNT(*) AS n FROM scott_model.emp WHERE comm IS NOT DISTINCT FROM $1 AND deptno = 10"
        assert pg_run(servers.pg_port, sql, [None]).rows == [(3,)]

    def test_flight_binds_null(self, servers: Servers) -> None:
        sql = "SELECT COUNT(*) AS n FROM scott_model.emp WHERE comm IS NOT DISTINCT FROM ? AND deptno = 10"
        assert flight_rows(Prepared(servers.flight_port, sql).run(None)) == [(3,)]

    def test_a_function_argument_and_between_bounds(self, servers: Servers) -> None:
        sql = "SELECT upper($1) AS u FROM scott_model.emp WHERE deptno BETWEEN $2 AND $3 AND ename = 'KING'"
        assert pg_run(servers.pg_port, sql, ["ab", 10, 10]).rows == [("AB",)]

    def test_limit_and_offset(self, servers: Servers) -> None:
        sql = "SELECT ename FROM scott_model.emp ORDER BY ename LIMIT $1 OFFSET $2"
        assert pg_run(servers.pg_port, sql, [2, 1]).rows == [("ALLEN",), ("BLAKE",)]

    def test_flight_limit_and_offset(self, servers: Servers) -> None:
        sql = "SELECT ename FROM scott_model.emp ORDER BY ename LIMIT ? OFFSET ?"
        assert flight_rows(Prepared(servers.flight_port, sql).run(2, 1)) == [("ALLEN",), ("BLAKE",)]


class TestAPlaceholderInTextIsNotOne:
    SQL = "SELECT '$1' AS a, ename /* $2 */ FROM scott_model.emp WHERE deptno = $1 -- $3"

    def test_a_string_and_comments_hold_no_placeholder(self, servers: Servers) -> None:
        assert len(pg_describe(servers.pg_port, self.SQL).param_oids) == 1
        got = pg_run(servers.pg_port, self.SQL, [10])
        assert got.columns == ["a", "ename"]
        assert sorted(got.rows) == [("$1", "CLARK"), ("$1", "KING"), ("$1", "MILLER")]

    def test_a_dollar_quoted_body_holds_no_placeholder(self, servers: Servers) -> None:
        sql = "SELECT nspname, $$ $2 $$ AS a FROM pg_catalog.pg_namespace WHERE nspname = $1"
        assert len(pg_describe(servers.pg_port, sql).param_oids) == 1
        assert pg_run(servers.pg_port, sql, ["pg_catalog"]).rows == [("pg_catalog", " $2 ")]

    def test_a_dollar_quoted_body_is_not_split_or_bound_in_a_simple_query(self, servers: Servers) -> None:
        sql = "SELECT $$ a; $1 $$ AS a FROM pg_catalog.pg_namespace WHERE nspname = 'pg_catalog'; SELECT 1"
        with pg_connect(servers.pg_port) as connection:
            cursor = connection.execute(sql)
            first = cursor.fetchall()
            assert cursor.nextset()
            assert (first, cursor.fetchall()) == ([(" a; $1 ",)], [(1,)])

    def test_a_quoted_identifier_holds_no_placeholder(self, servers: Servers) -> None:
        sql = 'SELECT nspname AS "col $2" FROM pg_catalog.pg_namespace WHERE nspname = $1'
        described = pg_describe(servers.pg_port, sql)
        assert (len(described.param_oids), described.columns) == (1, ["col $2"])

    def test_a_question_mark_in_a_string_is_text_on_flight(self, servers: Servers) -> None:
        sql = "SELECT '?' AS a FROM scott_model.emp WHERE deptno = ? AND ename = 'KING' -- ?"
        prepared = Prepared(servers.flight_port, sql)
        assert len(prepared.parameter_schema) == 1
        assert flight_rows(prepared.run(10)) == [("?",)]


class TestATextValueIsNeverSql:
    INJECTION = "x' OR '1'='1"

    def test_postgres(self, servers: Servers) -> None:
        got = pg_run(servers.pg_port, "SELECT ename FROM scott_model.emp WHERE job = $1", [self.INJECTION])
        assert (got.columns, got.rows) == (["ename"], [])

    def test_flight(self, servers: Servers) -> None:
        got = Prepared(servers.flight_port, "SELECT ename FROM scott_model.emp WHERE job = ?").run(self.INJECTION)
        assert (got.column_names, got.num_rows) == (["ename"], 0)

    def test_a_quote_in_a_value_matches_itself(self, servers: Servers) -> None:
        sql = "SELECT $1 AS v FROM scott_model.emp WHERE ename = 'KING'"
        assert pg_run(servers.pg_port, sql, ["O'Brien"]).rows == [("O'Brien",)]


def test_repeated_and_reordered_numbers(servers: Servers) -> None:
    sql = "SELECT ename FROM scott_model.emp WHERE sal > $2 AND deptno = $1 AND mgr <> $1 ORDER BY ename"
    assert len(pg_describe(servers.pg_port, sql).param_oids) == 2
    assert pg_run(servers.pg_port, sql, [10, 2000]).rows == [("CLARK",)]


class TestLimitInListAndNull:
    def test_postgres(self, servers: Servers) -> None:
        got = pg_run(servers.pg_port, _dollars(LIMIT_IN_NULL), [10, 20, None, 2])
        assert got.rows == [("ADAMS",), ("CLARK",)]

    def test_flight(self, servers: Servers) -> None:
        got = Prepared(servers.flight_port, _marks(LIMIT_IN_NULL)).run(10, 20, None, 2)
        assert flight_rows(got) == [("ADAMS",), ("CLARK",)]


class TestAnUnsupportedValueType:
    def test_postgres_refuses_bytea_by_name(self, servers: Servers) -> None:
        failure = pg_error(servers.pg_port, "SELECT ename FROM scott_model.emp WHERE job = $1", [b"\x00\x01"])
        assert "bytea" in str(failure).lower()

    def test_flight_refuses_a_binary_value_by_name(self, servers: Servers) -> None:
        prepared = Prepared(servers.flight_port, "SELECT ename FROM scott_model.emp WHERE job = ?")
        (field,) = list(prepared.parameter_schema)
        row = pa.table([pa.array([b"\x00\x01"], type=pa.binary())], names=[field.name])
        with pytest.raises(pa.ArrowException, match="(?i)binary"):
            _bind_and_execute(prepared, row)


# --------------------------------------------------------------------------- #
# Parameters are counted and typed from the statement
# --------------------------------------------------------------------------- #
class TestParametersAreCountedAndTypedFromTheStatement:
    SQL = "SELECT ename, sal FROM scott_model.emp WHERE deptno = $1 AND hiredate > $2"

    def test_describe_before_bind(self, servers: Servers) -> None:
        described = pg_describe(servers.pg_port, self.SQL)
        assert described.param_oids == [proto.OID_INT8, proto.OID_DATE]
        assert described.columns == ["ename", "sal"]
        assert described.type_codes == [proto.OID_TEXT, datatype_to_oid(DataType.DECIMAL)]

    def test_the_described_columns_are_those_of_the_bound_statement(self, servers: Servers) -> None:
        described = pg_describe(servers.pg_port, self.SQL)
        ran = pg_run(servers.pg_port, self.SQL + " ORDER BY ename", [10, dt.date(1981, 7, 1)])
        assert (ran.columns, ran.type_codes) == (described.columns, described.type_codes)
        assert [name for name, _ in ran.rows] == ["KING", "MILLER"]

    def test_a_declared_type_wins(self, servers: Servers) -> None:
        described = pg_describe(servers.pg_port, self.SQL, declared=[proto.OID_TEXT, proto.OID_TIMESTAMP])
        assert described.param_oids == [proto.OID_TEXT, proto.OID_TIMESTAMP]

    def test_an_undeclared_parameter_with_no_typed_operand_is_text(self, servers: Servers) -> None:
        described = pg_describe(servers.pg_port, "SELECT $1 AS v FROM scott_model.emp")
        assert described.param_oids == [proto.OID_TEXT]

    def test_the_count_is_the_highest_number(self, servers: Servers) -> None:
        described = pg_describe(servers.pg_port, "SELECT ename FROM scott_model.emp WHERE deptno = $3")
        assert len(described.param_oids) == 3

    def test_flight_counts_question_marks(self, servers: Servers) -> None:
        prepared = Prepared(servers.flight_port, _marks(EACH_TYPE))
        kinds = [f.type for f in prepared.parameter_schema]
        assert len(kinds) == 3
        assert (pa.types.is_integer(kinds[0]), pa.types.is_date(kinds[1]), pa.types.is_string(kinds[2])) == (
            True, True, True)
        assert prepared.result_schema.names == ["ename"]

    def test_flight_refuses_a_missing_value_by_number(self, servers: Servers) -> None:
        prepared = Prepared(servers.flight_port, "SELECT ename FROM scott_model.emp WHERE deptno = ?")
        with pytest.raises(pa.ArrowInvalid, match=r"\b1\b|\$1"):
            prepared.execute()


def test_an_empty_string_bound_to_a_date_is_null(servers: Servers) -> None:
    sql = "SELECT COUNT(*) AS n FROM scott_model.emp WHERE hiredate > $1"
    assert pg_run(servers.pg_port, sql, [""]).rows == [(0,)]


def test_an_empty_string_bound_to_a_text_parameter_stays_text(servers: Servers) -> None:
    sql = "SELECT COUNT(*) AS n FROM scott_model.emp WHERE job <> $1"
    assert pg_run(servers.pg_port, sql, [""]).rows == [(14,)]


# --------------------------------------------------------------------------- #
# Flight SQL binds parameters
# --------------------------------------------------------------------------- #
class TestFlightBindsParameters:
    SQL = "SELECT ename FROM scott_model.emp WHERE deptno = ? ORDER BY ename"

    def test_prepare_bind_execute(self, servers: Servers) -> None:
        prepared = Prepared(servers.flight_port, self.SQL)
        (field,) = list(prepared.parameter_schema)
        assert pa.types.is_integer(field.type)
        assert flight_rows(prepared.run(10)) == DEPT_10

    def test_rebinding(self, servers: Servers) -> None:
        prepared = Prepared(servers.flight_port, self.SQL)
        assert flight_rows(prepared.run(10)) == DEPT_10
        assert flight_rows(prepared.run(20)) == DEPT_20

    def test_a_bound_handle_serves_any_number_of_calls(self, servers: Servers) -> None:
        prepared = Prepared(servers.flight_port, self.SQL)
        ten, twenty = prepared.bind(_one_row(prepared, 10)), prepared.bind(_one_row(prepared, 20))
        assert [flight_rows(prepared.execute(h)) for h in (ten, twenty, ten)] == [DEPT_10, DEPT_20, DEPT_10]

    def test_a_handle_outlives_another_clients_close(self, servers: Servers) -> None:
        mine, theirs = Prepared(servers.flight_port, self.SQL), Prepared(servers.flight_port, self.SQL)
        bound = mine.bind(_one_row(mine, 10))
        _close(servers.flight_port, theirs.handle)
        _close(servers.flight_port, theirs.bind(_one_row(theirs, 20)))
        assert flight_rows(mine.execute(bound)) == DEPT_10
        assert flight_rows(mine.run(20)) == DEPT_20

    def test_two_rows_are_refused(self, servers: Servers) -> None:
        prepared = Prepared(servers.flight_port, self.SQL)
        (field,) = list(prepared.parameter_schema)
        rows = pa.table([pa.array([10, 20], type=field.type)], names=[field.name])
        with pytest.raises(pa.ArrowException, match="(?i)one row"):
            _bind_and_execute(prepared, rows)

    def test_no_row_is_refused(self, servers: Servers) -> None:
        prepared = Prepared(servers.flight_port, self.SQL)
        (field,) = list(prepared.parameter_schema)
        rows = pa.table([pa.array([], type=field.type)], names=[field.name])
        with pytest.raises(pa.ArrowException, match="(?i)one row"):
            _bind_and_execute(prepared, rows)

    def test_a_row_of_the_wrong_width_names_both_counts(self, servers: Servers) -> None:
        prepared = Prepared(servers.flight_port, self.SQL)
        row = pa.table([pa.array([10]), pa.array([20])], names=["a", "b"])
        with pytest.raises(pa.ArrowException, match=r"(?s)\b1\b.*\b2\b|\b2\b.*\b1\b"):
            _bind_and_execute(prepared, row)

