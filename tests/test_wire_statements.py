"""Spec: facade/statements › how the Postgres wire and Flight SQL route a statement, run a data statement as SLayer
SQL, type its columns and report its errors."""

from __future__ import annotations

import asyncio
import contextlib
import datetime
from collections.abc import Generator, Iterator, Sequence
from decimal import Decimal
from pathlib import Path
from typing import Any, LiteralString, cast

import psycopg
import pyarrow as pa
import pyarrow.flight as fl
import pytest
from psycopg import generators, pq
from pydantic import BaseModel

from slayer import usage_reporting
from slayer.async_utils import run_sync
from slayer.core.errors import SlayerError
from slayer.core.policy import ColumnFilterRuleset, SessionPolicy
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from slayer.pg_facade import protocol as proto
from tests._dev2172_fixtures import FacadeStore, serve
from tests._dev2243_fixtures import dataset, document_text, field
from tests._slayer_sql_fixtures import OSSIE_L2, SLAYER, assert_rows, run, seal_database
from tests._slayer_sql_shop import ORDERS
from tests._usage_reporting_helpers import end_process, quiet_config, show, usage
from tests._wire_fixtures import (
    EMP_FIELDS, EMP_MEASURES, MODEL, TYPE_NAME_KEY, Prepared, Servers, _checked, field_metadata, flight_rows, flight_run,
    flight_schema, flight_schemas, pg_connect, pg_describe, pg_error, pg_run, scott_servers, scott_store,
)

EMP = f"{MODEL}.emp"
DEPT = f"{MODEL}.dept"
WIRES = ("pg", "flight")
PAYROLL = [(10, 8750), (20, 10875), (30, 9400)]
BY_DEPARTMENT = f"SELECT deptno, AGG(sum_sal) AS s FROM {EMP} GROUP BY deptno ORDER BY deptno"
#: A model named like an earlier schema name.
PUBLIC_MODEL = document_text(name="public", datasets=[dataset(
    "orders", primary_key=["id"], fields=[field("id", datatype="Integer")])])


# --------------------------------------------------------------------------- #
# Servers, and the same statement through execute_slayer_sql
# --------------------------------------------------------------------------- #
@pytest.fixture(scope="module")
def store(tmp_path_factory: pytest.TempPathFactory) -> FacadeStore:
    return scott_store(tmp_path_factory.mktemp("wire_statements"))


@pytest.fixture(scope="module")
def servers(store: FacadeStore) -> Iterator[Servers]:
    with serve(store) as running:
        yield running


def reference(store: FacadeStore, sql: str, *, conformance: str = SLAYER,
              policy: SessionPolicy | None = None) -> SlayerResponse:
    """``sql`` through ``execute_slayer_sql`` on a fresh engine over the served store."""
    engine = SlayerQueryEngine(storage=store.storage, policy=policy)
    try:
        return run_sync(run(engine, sql, conformance=conformance))
    finally:
        engine.close()


def reference_error(store: FacadeStore, sql: str, *, conformance: str = SLAYER) -> Exception:
    with pytest.raises(Exception) as raised:  # noqa: PT011 — the wire test names the class by its SQLSTATE
        reference(store, sql, conformance=conformance)
    return raised.value


class Answer(BaseModel):
    columns: list[str]
    rows: list[tuple[Any, ...]]


def wire_run(servers: Servers, wire: str, sql: str, *, conformance: str = SLAYER) -> Answer:
    if wire == "pg":
        result = pg_run(servers.pg_port, sql, conformance=conformance)
        return Answer(columns=result.columns, rows=result.rows)
    table = flight_run(servers.flight_port, sql, conformance=conformance)
    return Answer(columns=table.column_names, rows=flight_rows(table))


def assert_as_executed(answer: Answer, expected: SlayerResponse, *, ordered: bool) -> None:
    """``answer`` holds the columns and rows ``execute_slayer_sql`` returned."""
    assert answer.columns == list(expected.columns)
    assert_rows(expected, answer.rows, backend="duckdb", ordered=ordered)


@contextlib.contextmanager
def sealed() -> Generator[None]:
    """Any database call the servers make fails."""
    with pytest.MonkeyPatch.context() as patch:
        seal_database(patch)
        yield


# --------------------------------------------------------------------------- #
# A wire protocol routes a statement and never converts one
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("wire", WIRES)
def test_a_data_statement_runs_as_slayer_sql(servers: Servers, wire: str) -> None:
    answer = wire_run(servers, wire, BY_DEPARTMENT)
    assert answer.columns == ["deptno", "s"]
    assert [(d, Decimal(str(s))) for d, s in answer.rows] == PAYROLL


EXTENSIONS = {
    "a trailing WITH": (f"SELECT deptno, AGG(sum_sal) AS s FROM {EMP} GROUP BY deptno WITH (time_zone = 'UTC')",
                        PAYROLL),
    "WITH EXTEND": (f"WITH EXTEND emp (METRIC top_sal AS max(sal)) SELECT deptno, AGG(top_sal) AS t FROM {EMP} "
                    "GROUP BY deptno", [(10, 5000), (20, 3000), (30, 2850)]),
    "METRIC": (f"SELECT deptno, METRIC(SUM(sal)) AS payroll FROM {EMP}", PAYROLL),
}


@pytest.mark.parametrize("wire", WIRES)
@pytest.mark.parametrize("form", EXTENSIONS)
def test_a_slayer_sql_extension_reaches_the_converter(servers: Servers, wire: str, form: str) -> None:
    sql, want = EXTENSIONS[form]
    answer = wire_run(servers, wire, sql)
    assert sorted((d, Decimal(str(v))) for d, v in answer.rows) == want


def test_a_name_placeholder_reaches_the_converter(servers: Servers, store: FacadeStore) -> None:
    sql = f"SELECT ename FROM {EMP} WHERE deptno = {{d}}"
    expected = reference_error(store, sql)
    assert "Undefined variable 'd'" in str(expected)
    assert pg_error(servers.pg_port, sql).diag.message_primary == str(expected)


def _result_sets(connection: psycopg.Connection[tuple[Any, ...]], sql: str) -> list[tuple[str | None, list[Any]]]:
    """Each result of one simple query: its command tag and its rows."""
    cursor = connection.execute(sql)  # pyright: ignore[reportArgumentType,reportCallIssue]
    sets = []
    while True:
        sets.append((cursor.statusmessage, cursor.fetchall() if cursor.description else []))
        if not cursor.nextset():
            return sets


def test_several_statements_in_one_string(servers: Servers) -> None:
    with pg_connect(servers.pg_port) as connection:
        sets = _result_sets(connection, f"BEGIN; SELECT ename FROM {EMP} WHERE ename = 'A;B' -- c;")
        assert connection.info.transaction_status == pq.TransactionStatus.INTRANS
    assert sets == [("BEGIN", []), ("SELECT 0", [])]


def test_a_statement_of_several_keeps_its_exact_text(servers: Servers) -> None:
    """A ``;`` inside a string and one inside a comment end no statement."""
    with pg_connect(servers.pg_port) as connection:
        sets = _result_sets(
            connection, f"BEGIN; SELECT 'A;B' AS a FROM {EMP} WHERE ename = 'KING' -- c;\n; SELECT 1")
    assert [rows for _, rows in sets] == [[], [("A;B",)], [(1,)]]


def test_a_line_comment_ends_at_a_carriage_return(servers: Servers) -> None:
    with pg_connect(servers.pg_port) as connection:
        sets = _result_sets(connection, "SELECT 1 -- c\r; SELECT 1")
    assert [rows for _, rows in sets] == [[(1,)], [(1,)]]


def test_an_unterminated_comment_after_a_statement_is_a_syntax_error(servers: Servers) -> None:
    assert pg_error(servers.pg_port, "SELECT 1; /* unfinished").sqlstate == "42601"


def test_a_statement_keeps_its_leading_whitespace(servers: Servers) -> None:
    assert "offset 9" in (pg_error(servers.pg_port, "  SELECT FROM").diag.message_primary or "")


def test_a_comment_on_statement_is_refused_as_read_only(servers: Servers) -> None:
    assert pg_error(servers.pg_port, f"COMMENT ON TABLE {EMP} IS 'Employees'").sqlstate == "25006"


def test_probes_noops_and_writes(servers: Servers) -> None:
    assert pg_run(servers.pg_port, "SELECT 1").rows == [(1,)]
    with pg_connect(servers.pg_port) as connection:
        assert _result_sets(connection, "SET client_encoding = 'UTF8'") == [("SET", [])]
    refusal = pg_error(servers.pg_port, f"DELETE FROM {EMP}")
    assert refusal.sqlstate == "25006"
    assert "read-only" in (refusal.diag.message_primary or "")


def _one(connection: psycopg.Connection[tuple[Any, ...]], sql: str) -> Any:
    row = connection.execute(cast(LiteralString, sql)).fetchone()
    assert row is not None
    return row[0]


def test_qualified_and_driver_probes(servers: Servers) -> None:
    with pg_connect(servers.pg_port) as connection:
        assert _one(connection, "select pg_catalog.version()") == _one(connection, "select version()")
        pid = _one(connection, "SELECT pg_backend_pid()")
        assert isinstance(pid, int)
        assert _one(connection, "SELECT pg_catalog.pg_backend_pid()") == pid
        assert _one(connection, "SHOW server_version_num") == "140000"
        assert _one(connection, "SELECT current_setting('server_version_num')") == "140000"
        assert _one(connection, "SELECT pg_catalog.current_setting('server_version_num')") == "140000"
        assert _one(connection, "SELECT setting FROM pg_catalog.pg_settings WHERE name = 'server_version_num'") \
            == "140000"


TEMPORARY_TABLES = (
    'SELECT * INTO TEMPORARY TABLE "#t" FROM (SELECT 1 AS col) AS c LIMIT 1',
    '-- statement does not return rows\nSELECT *\nINTO TEMPORARY TABLE "#t"\nFROM (SELECT 1 AS COL) AS CHECKTEMP\nLIMIT 1',
    'CREATE LOCAL TEMPORARY TABLE "#t" ("COL" INTEGER) ON COMMIT PRESERVE ROWS',
    'DROP TABLE "#t"',
)


@pytest.mark.parametrize("params", [None, []], ids=["simple", "extended"])
@pytest.mark.parametrize("sql", TEMPORARY_TABLES)
def test_temporary_tables_are_writes(servers: Servers, sql: str, params: list[Any] | None) -> None:
    refusal = pg_error(servers.pg_port, sql, params)
    assert refusal.sqlstate == "25006"
    assert "read-only" in (refusal.diag.message_primary or "")


def _extended_statuses(connection: psycopg.Connection[tuple[Any, ...]], sql: str) -> list[pq.ExecStatus]:
    """``Parse``, ``Bind``, ``Describe``, ``Execute`` and ``Sync`` of ``sql``: each result's status."""
    connection.pgconn.send_query_params(sql.encode(), None)
    return [pq.ExecStatus(result.status) for result in connection.wait(generators.execute(connection.pgconn))]


@pytest.mark.parametrize("sql", ["", "/* c */", "  -- c\n"])
def test_an_empty_statement_in_the_extended_protocol(servers: Servers, sql: str) -> None:
    with pg_connect(servers.pg_port) as connection:
        assert _extended_statuses(connection, sql) == [pq.ExecStatus.EMPTY_QUERY]
        assert _one(connection, "SELECT 1") == 1


@pytest.mark.parametrize("sql", ["", "/* c */"])
def test_an_empty_statement_in_the_simple_protocol(servers: Servers, sql: str) -> None:
    with pg_connect(servers.pg_port) as connection:
        connection.pgconn.send_query(sql.encode())
        statuses = [r.status for r in connection.wait(generators.execute(connection.pgconn))]
        assert statuses == [pq.ExecStatus.EMPTY_QUERY]


#: Statements whose native query fails the native model's validation.
NATIVE_INVALID = (
    f'WITH EXTEND emp (METRIC "__slayer_x" AS max(sal)) SELECT AGG("__slayer_x") AS n FROM {EMP}',
    f"SELECT hiredate, AGG(emp_count) FROM {EMP} GROUP BY hiredate WITH (to_many_handling = 'nope')",
    f"SELECT hiredate, AGG(emp_count) FROM {EMP} GROUP BY hiredate WITH (time_zone = 'Nope/Zone')",
)


@pytest.mark.parametrize("sql", NATIVE_INVALID)
def test_a_native_validation_failure_is_a_typed_error(store: FacadeStore, sql: str) -> None:
    with pytest.raises(Exception) as raised:  # noqa: PT011 — the class is the assertion
        reference(store, sql)
    assert isinstance(raised.value, SlayerError), type(raised.value)


@pytest.mark.parametrize("params", [None, []], ids=["simple", "extended"])
@pytest.mark.parametrize("sql", NATIVE_INVALID)
def test_a_native_validation_failure_is_never_xx000(servers: Servers, sql: str, params: list[Any] | None) -> None:
    refusal = pg_error(servers.pg_port, sql, params)
    assert refusal.sqlstate not in {None, "XX000"}, refusal


@pytest.mark.parametrize("sql", NATIVE_INVALID)
def test_describe_of_a_native_validation_failure_is_never_xx000(servers: Servers, sql: str) -> None:
    with pytest.raises(psycopg.Error) as raised:
        pg_describe(servers.pg_port, sql)
    assert raised.value.sqlstate not in {None, "XX000"}, raised.value


def test_flight_probes_and_writes(servers: Servers) -> None:
    assert flight_rows(flight_run(servers.flight_port, "SELECT 1")) == [(1,)]
    with pytest.raises(fl.FlightError, match="read-only"):  # pyright: ignore[reportPrivateImportUsage]
        flight_run(servers.flight_port, f"DELETE FROM {EMP}")


# --------------------------------------------------------------------------- #
# A data statement returns what execute_slayer_sql returns
# --------------------------------------------------------------------------- #
#: Form → (statement, whether its rows are ordered).
REFUSED_OR_DROPPED = {
    "two joins": (f"SELECT e.ename, d.dname, m.ename AS boss FROM {EMP} e JOIN {DEPT} d ON e.deptno = d.deptno "
                  f"JOIN {EMP} m ON e.mgr = m.empno ORDER BY e.ename", True),
    "an inner join": (f"SELECT d.dname, COUNT(*) AS n FROM {EMP} e INNER JOIN {DEPT} d ON e.deptno = d.deptno "
                      "GROUP BY d.dname ORDER BY d.dname", True),
    "distinct": (f"SELECT DISTINCT job FROM {EMP}", False),
    "limit all": (f"SELECT ename FROM {EMP} LIMIT ALL", False),
    "a CTE named like a dataset": ("WITH emp AS (SELECT 1 AS n) SELECT n FROM emp", False),
}


@pytest.mark.parametrize("wire", WIRES)
@pytest.mark.parametrize("form", REFUSED_OR_DROPPED)
def test_forms_the_old_translator_refused_or_dropped(servers: Servers, store: FacadeStore, wire: str,
                                                     form: str) -> None:
    sql, ordered = REFUSED_OR_DROPPED[form]
    assert_as_executed(wire_run(servers, wire, sql), reference(store, sql), ordered=ordered)


@pytest.mark.parametrize("wire", WIRES)
def test_a_cte_shadows_the_dataset_of_its_name(servers: Servers, wire: str) -> None:
    assert wire_run(servers, wire, "WITH emp AS (SELECT 1 AS n) SELECT n FROM emp").rows == [(1,)]


@pytest.mark.parametrize("wire", WIRES)
def test_distinct_and_limit_all_are_not_dropped(servers: Servers, wire: str) -> None:
    assert len(wire_run(servers, wire, f"SELECT DISTINCT job FROM {EMP}").rows) == 5
    assert len(wire_run(servers, wire, f"SELECT ename FROM {EMP} LIMIT ALL").rows) == 14


@pytest.mark.parametrize("wire", WIRES)
def test_nulls_first_is_not_dropped(servers: Servers, wire: str) -> None:
    """The four employees with a commission sort after the ten without one."""
    answer = wire_run(servers, wire, f"SELECT ename FROM {EMP} ORDER BY comm NULLS FIRST LIMIT 3")
    assert len(answer.rows) == 3
    assert not {name for (name,) in answer.rows} & {"ALLEN", "WARD", "MARTIN", "TURNER"}


@pytest.mark.parametrize("wire", WIRES)
def test_unaliased_result_names(servers: Servers, store: FacadeStore, wire: str) -> None:
    sql = f"SELECT job, COUNT(*) FROM {EMP} GROUP BY job"
    answer = wire_run(servers, wire, sql)
    assert answer.columns == ["job", "COUNT(*)"]
    assert_as_executed(answer, reference(store, sql), ordered=False)


JOB_COUNTS = [("ANALYST", 2), ("CLERK", 4), ("MANAGER", 3), ("PRESIDENT", 1), ("SALESMAN", 4)]
SUNDAY_WEEK = ("CAST((CAST(DATE_TRUNC('week', (\"emp\".\"hiredate\" + INTERVAL '1 day')) AS DATE) "
               "+ INTERVAL '-1 day') AS DATE)")
METABASE = {
    "three-part quoted": ('SELECT "scott_model"."emp"."job" AS "job", COUNT(*) AS "count" FROM "scott_model"."emp" '
                          'GROUP BY "scott_model"."emp"."job"'),
    "nested": ('SELECT "source"."job" AS "job", COUNT(*) AS "count" FROM (SELECT "emp"."job" AS "job" '
               'FROM "scott_model"."emp") AS "source" GROUP BY "source"."job"'),
}


@pytest.mark.parametrize("wire", WIRES)
@pytest.mark.parametrize("shape", METABASE)
def test_bi_shapes(servers: Servers, wire: str, shape: str) -> None:
    answer = wire_run(servers, wire, METABASE[shape])
    assert answer.columns == ["job", "count"]
    assert sorted(answer.rows) == JOB_COUNTS


def _sunday_on_or_before(day: datetime.date) -> datetime.date:
    return day - datetime.timedelta(days=(day.weekday() + 1) % 7)


@pytest.mark.parametrize("wire", WIRES)
def test_the_sunday_week_bucket(servers: Servers, store: FacadeStore, wire: str) -> None:
    sql = f'SELECT {SUNDAY_WEEK} AS "w", COUNT(*) AS "count" FROM "scott_model"."emp" GROUP BY {SUNDAY_WEEK}'
    hired = [row["hiredate"] for row in reference(store, f"SELECT hiredate FROM {EMP}").data]
    want: dict[datetime.date, int] = {}
    for day in hired:
        want[_sunday_on_or_before(day)] = want.get(_sunday_on_or_before(day), 0) + 1
    answer = wire_run(servers, wire, sql)
    assert {w if type(w) is datetime.date else w.date(): n for w, n in answer.rows} == want
    assert all(week.weekday() == 6 for week in want)


@pytest.mark.parametrize("wire", WIRES)
def test_a_session_policy_restricts_a_wire_statement(tmp_path: Path, wire: str) -> None:
    policy = SessionPolicy(ruleset=ColumnFilterRuleset(column="deptno", value=10))
    with scott_servers(tmp_path, policy=policy) as limited:
        answer = wire_run(limited, wire, f"SELECT AGG(emp_count) AS n FROM {EMP}")
    assert answer.rows == [(3,)]


# --------------------------------------------------------------------------- #
# A statement's columns are typed without running it
# --------------------------------------------------------------------------- #
INTEGER, NUMERIC, TEXT, DATE = "integer", "numeric", "text", "date"
PG_KINDS = {20: INTEGER, 21: INTEGER, 23: INTEGER, proto.OID_FLOAT8: NUMERIC, proto.OID_NUMERIC: NUMERIC,
            proto.OID_TEXT: TEXT, proto.OID_DATE: DATE}


def pg_kinds(oids: Sequence[int]) -> list[str]:
    return [PG_KINDS.get(oid, f"oid {oid}") for oid in oids]


def arrow_kind(kind: pa.DataType) -> str:
    if pa.types.is_integer(kind):
        return INTEGER
    if pa.types.is_floating(kind) or pa.types.is_decimal(kind):
        return NUMERIC
    if pa.types.is_string(kind) or pa.types.is_large_string(kind):
        return TEXT
    return DATE if pa.types.is_date(kind) else str(kind)


def value_kind(value: Any) -> str:
    if isinstance(value, bool):
        return "boolean"
    if isinstance(value, int):
        return INTEGER
    if isinstance(value, (float, Decimal)):
        return NUMERIC
    if isinstance(value, datetime.datetime):
        return "timestamp"
    return DATE if isinstance(value, datetime.date) else TEXT if isinstance(value, str) else type(value).__name__


def assert_values_have(rows: Sequence[Sequence[Any]], kinds: Sequence[str]) -> None:
    assert rows
    for row in rows:
        assert [value_kind(v) for v in row if v is not None] == [k for v, k in zip(row, kinds) if v is not None]


GROUPED = f"SELECT deptno, AGG(sum_sal) AS s, hiredate FROM {EMP} GROUP BY deptno, hiredate"


def test_describe_reads_no_database(servers: Servers) -> None:
    with sealed():
        described = pg_describe(servers.pg_port, GROUPED)
    assert described.columns == ["deptno", "s", "hiredate"]
    assert pg_kinds(described.type_codes) == [INTEGER, NUMERIC, DATE]


def test_flight_schemas_read_no_database(servers: Servers) -> None:
    with sealed():
        info = flight_schema(servers.flight_port, GROUPED)
        prepared = Prepared(servers.flight_port, GROUPED).result_schema
    for schema in (info, prepared):
        assert schema.names == ["deptno", "s", "hiredate"]
        assert [arrow_kind(f.type) for f in schema] == [INTEGER, NUMERIC, DATE]


def test_the_described_types_are_the_types_returned(servers: Servers) -> None:
    described = pg_describe(servers.pg_port, GROUPED)
    ran = pg_run(servers.pg_port, GROUPED)
    assert (described.columns, described.type_codes) == (ran.columns, ran.type_codes)
    assert_values_have(ran.rows, [INTEGER, NUMERIC, DATE])


SCALAR_SUBQUERY = f"SELECT ename, (SELECT dname FROM {DEPT}) AS d FROM {EMP}"


def test_a_scalar_subquery_is_not_evaluated_by_describe(servers: Servers) -> None:
    with sealed():
        described = pg_describe(servers.pg_port, SCALAR_SUBQUERY)
    assert described.columns == ["ename", "d"]
    assert pg_kinds(described.type_codes) == [TEXT, TEXT]
    assert pg_error(servers.pg_port, SCALAR_SUBQUERY).sqlstate == "21000"


def test_a_scalar_subquery_is_not_evaluated_by_a_flight_schema(servers: Servers) -> None:
    with sealed():
        assert flight_schema(servers.flight_port, SCALAR_SUBQUERY).names == ["ename", "d"]
    with pytest.raises(pa.ArrowInvalid, match="SubqueryCardinalityError"):
        flight_run(servers.flight_port, SCALAR_SUBQUERY)


#: Statement form → (statement, each column's type).
FORMS = {
    "a join": (f"SELECT e.ename, d.dname FROM {EMP} e LEFT JOIN {DEPT} d ON e.deptno = d.deptno", [TEXT, TEXT]),
    "a set operation": (f"SELECT deptno FROM {EMP} UNION ALL SELECT deptno FROM {DEPT}", [INTEGER]),
    "a rollup": (f"SELECT deptno, job, AGG(sum_sal) AS s FROM {EMP} GROUP BY ROLLUP (deptno, job)",
                 [INTEGER, TEXT, NUMERIC]),
    "a window function": (f"SELECT ename, RANK() OVER (ORDER BY sal DESC) AS r FROM {EMP}", [TEXT, INTEGER]),
    "arithmetic over aggregates": (
        f"SELECT deptno, AGG(sum_sal) / AGG(emp_count) AS per FROM {EMP} GROUP BY deptno", [INTEGER, NUMERIC]),
    "a CTE-staged statement": (f"WITH s AS (SELECT deptno, sum_sal AS payroll FROM {EMP}) "
                               "SELECT deptno, AGG(payroll) AS p FROM s GROUP BY deptno", [INTEGER, NUMERIC]),
    "casts": (f"SELECT CAST(sal AS INTEGER) AS i, CAST(hiredate AS VARCHAR) AS t FROM {EMP}", [INTEGER, TEXT]),
    "ordinary aggregates": (f"SELECT COUNT(*) AS n, MIN(hiredate) AS h, MAX(ename) AS e FROM {EMP} GROUP BY deptno",
                            [INTEGER, DATE, TEXT]),
}


@pytest.mark.parametrize("form", FORMS)
def test_every_statement_form_is_typed(servers: Servers, form: str) -> None:
    sql, kinds = FORMS[form]
    with sealed():
        described = pg_describe(servers.pg_port, sql)
    ran = pg_run(servers.pg_port, sql)
    assert pg_kinds(described.type_codes) == kinds
    assert (described.columns, described.type_codes) == (ran.columns, ran.type_codes)
    assert_values_have(ran.rows, kinds)


@pytest.mark.parametrize("form", FORMS)
def test_every_statement_form_is_typed_on_flight(servers: Servers, form: str) -> None:
    sql, kinds = FORMS[form]
    with sealed():
        schema = flight_schema(servers.flight_port, sql)
    table = flight_run(servers.flight_port, sql)
    assert [arrow_kind(f.type) for f in schema] == kinds
    assert [(f.name, f.type) for f in schema] == [(f.name, f.type) for f in table.schema]
    assert_values_have(flight_rows(table), kinds)


def test_a_measure_column_carries_the_marker_in_a_flight_schema(servers: Servers) -> None:
    schema = flight_schema(servers.flight_port, BY_DEPARTMENT)
    plain, measure = field_metadata(schema.field("deptno"), TYPE_NAME_KEY), field_metadata(schema.field("s"), TYPE_NAME_KEY)
    assert plain is not None
    assert not plain.endswith(" MEASURE")
    assert measure is not None
    assert measure.endswith(" MEASURE")
    assert arrow_kind(schema.field("s").type) == NUMERIC


ZERO_ROW_STARS = (f"SELECT * FROM {EMP} LIMIT 0", f"SELECT * FROM {EMP} WHERE 1=0")


@pytest.mark.parametrize("wire", WIRES)
@pytest.mark.parametrize("sql", ZERO_ROW_STARS)
def test_a_zero_row_star_projection(servers: Servers, wire: str, sql: str) -> None:
    answer = wire_run(servers, wire, sql)
    assert (answer.columns, answer.rows) == ([*EMP_FIELDS, *EMP_MEASURES], [])


@pytest.mark.parametrize("sql", ZERO_ROW_STARS)
def test_a_zero_row_star_is_typed_as_described(servers: Servers, sql: str) -> None:
    described = pg_describe(servers.pg_port, sql)
    ran = pg_run(servers.pg_port, sql)
    assert (described.columns, described.type_codes) == (ran.columns, ran.type_codes)
    listed = pg_describe(servers.pg_port, f"SELECT {', '.join((*EMP_FIELDS, *EMP_MEASURES))} FROM {EMP} LIMIT 0")
    assert ran.type_codes == listed.type_codes


def test_a_zero_row_measure_projection(servers: Servers) -> None:
    result = pg_run(servers.pg_port, f"SELECT sum_sal FROM {EMP} LIMIT 0")
    assert (result.columns, result.rows) == (["sum_sal"], [])
    assert pg_kinds(result.type_codes) == [NUMERIC]


def test_a_zero_row_measure_projection_on_flight(servers: Servers) -> None:
    table = flight_run(servers.flight_port, f"SELECT sum_sal FROM {EMP} LIMIT 0")
    assert (table.column_names, table.num_rows) == (["sum_sal"], 0)
    assert arrow_kind(table.schema.field(0).type) == NUMERIC


# --------------------------------------------------------------------------- #
# Earlier schema names keep resolving
# --------------------------------------------------------------------------- #
def _schemata(port: int) -> set[str]:
    return {name for (name,) in pg_run(port, "SELECT schema_name FROM information_schema.schemata").rows}


def test_public_keeps_resolving(servers: Servers) -> None:
    rows = pg_run(servers.pg_port, 'SELECT job FROM "public"."emp" LIMIT 1').rows
    assert len(rows) == 1
    assert rows[0][0] in {job for job, _ in JOB_COUNTS}
    assert MODEL in _schemata(servers.pg_port)
    assert "public" not in _schemata(servers.pg_port)


def test_the_datasource_name_keeps_resolving_on_flight(servers: Servers, store: FacadeStore) -> None:
    name = store.datasource.name
    rows = flight_rows(flight_run(servers.flight_port, f"SELECT job FROM {name}.emp LIMIT 1"))
    assert len(rows) == 1
    assert rows[0][0] in {job for job, _ in JOB_COUNTS}
    assert MODEL in flight_schemas(servers.flight_port)
    assert name not in flight_schemas(servers.flight_port)


def test_a_postgres_schema_keeps_resolving(tmp_path: Path) -> None:
    held = scott_store(tmp_path)
    legacy = held.datasource.model_copy(update={"postgres_schema": "legacy"})
    asyncio.run(held.storage.save_datasource(legacy))
    with serve(FacadeStore(storage=held.storage, datasource=legacy)) as running:
        rows = pg_run(running.pg_port, "SELECT job FROM legacy.emp LIMIT 1").rows
        schemata = _schemata(running.pg_port)
    assert len(rows) == 1
    assert MODEL in schemata
    assert "legacy" not in schemata


def test_a_model_named_like_an_earlier_schema_is_read_as_the_model(tmp_path: Path) -> None:
    with scott_servers(tmp_path, documents=[PUBLIC_MODEL], tables=[ORDERS]) as running:
        assert pg_run(running.pg_port, "SELECT id FROM public.orders ORDER BY id LIMIT 2").rows == [(1,), (2,)]
        assert pg_error(running.pg_port, "SELECT job FROM public.emp").sqlstate == "42P01"
        assert "public" in _schemata(running.pg_port)


# --------------------------------------------------------------------------- #
# Errors carry a SQLSTATE by error type
# --------------------------------------------------------------------------- #
#: Failure → (statement, conformance, SQLSTATE); each is refused before any database is read.
REFUSALS = {
    "a syntax error": ("SELECT FROM", SLAYER, "42601"),
    "an unknown relation": (f"SELECT x FROM {MODEL}.nope", SLAYER, "42P01"),
    "an unknown column": (f"SELECT nope FROM {EMP}", SLAYER, "42703"),
    "an ambiguous column": (f"SELECT deptno FROM {EMP} e JOIN {DEPT} d ON e.deptno = d.deptno", SLAYER, "42702"),
    "an ambiguous join key": (f"SELECT e.ename FROM {EMP} e JOIN {DEPT} d ON e.deptno = d.deptno "
                              f"JOIN {DEPT} x USING (deptno)", SLAYER, "42702"),
    "a set-operation column mismatch": (f"SELECT deptno FROM {EMP} UNION ALL SELECT ename FROM {EMP}", SLAYER,
                                        "42804"),
    "an invalid setting": (f"SELECT deptno FROM {EMP} WITH (nope = 1)", SLAYER, "22023"),
    "a form not supported yet": (f"SELECT AVG(AGG(sum_sal)) FROM {EMP}", SLAYER, "0A000"),
    "a measure used with no meaning": (f"SELECT AGG(sal) FROM {EMP}", SLAYER, "42000"),
    "a statement refused under ossie-l2": (f"SELECT deptno, sum_sal FROM {EMP}", OSSIE_L2, "42000"),
}


@pytest.mark.parametrize("failure", REFUSALS)
def test_a_typed_refusal_on_a_simple_query(servers: Servers, store: FacadeStore, failure: str) -> None:
    sql, conformance, code = REFUSALS[failure]
    expected = reference_error(store, sql, conformance=conformance)
    refusal = pg_error(servers.pg_port, sql, conformance=conformance)
    assert refusal.sqlstate == code
    assert refusal.diag.message_primary == str(expected)


def test_a_syntax_error_reports_its_position(servers: Servers) -> None:
    assert "offset 7" in (pg_error(servers.pg_port, "SELECT FROM").diag.message_primary or "")


@pytest.mark.parametrize("failure", REFUSALS)
def test_describe_reports_the_same_error(servers: Servers, failure: str) -> None:
    sql, conformance, code = REFUSALS[failure]
    with pytest.raises(psycopg.Error) as raised:
        pg_describe(servers.pg_port, sql, conformance=conformance)
    assert raised.value.sqlstate == code


def test_parse_reports_a_refusal_before_any_describe(servers: Servers) -> None:
    with pg_connect(servers.pg_port) as connection:
        connection.pgconn.send_prepare(b"s", f"SELECT nope FROM {EMP}".encode())
        with pytest.raises(psycopg.Error) as raised:
            _checked(connection)
        assert raised.value.sqlstate == "42703"
        assert connection.execute("SELECT 1").fetchall() == [(1,)]


@pytest.mark.parametrize("failure", REFUSALS)
def test_execute_reports_the_same_error(servers: Servers, failure: str) -> None:
    """The extended protocol: ``Parse``, ``Bind``, ``Execute``."""
    sql, conformance, code = REFUSALS[failure]
    assert pg_error(servers.pg_port, sql, [], conformance=conformance).sqlstate == code


def test_a_scalar_subquery_returning_several_rows(servers: Servers, store: FacadeStore) -> None:
    sql = f"SELECT ename, (SELECT dname FROM {DEPT}) FROM {EMP}"
    expected = reference_error(store, sql)
    for params in (None, []):
        refusal = pg_error(servers.pg_port, sql, params)
        assert (refusal.sqlstate, refusal.diag.message_primary) == ("21000", str(expected))


def test_a_databases_own_error_carries_its_message(servers: Servers) -> None:
    refusal = pg_error(servers.pg_port, f"SELECT CAST(ename AS INTEGER) AS i FROM {EMP}")
    assert "Could not convert" in str(refusal)


@pytest.mark.parametrize("failure", REFUSALS)
def test_flight_reports_a_refusal_as_invalid_argument(servers: Servers, store: FacadeStore, failure: str) -> None:
    sql, conformance, _ = REFUSALS[failure]
    expected = reference_error(store, sql, conformance=conformance)
    with pytest.raises(pa.ArrowInvalid) as raised:
        flight_run(servers.flight_port, sql, conformance=conformance)
    assert str(expected) in str(raised.value)
    with pytest.raises(pa.ArrowInvalid):
        Prepared(servers.flight_port, sql, conformance=conformance)


# --------------------------------------------------------------------------- #
# Wire queries are recorded as before
# --------------------------------------------------------------------------- #
COUNTED = f"SELECT job, COUNT(*) AS n FROM {EMP} WHERE deptno = 10 GROUP BY job"


@pytest.fixture
def started(usage_reporting_env: Any) -> None:
    quiet_config()
    usage_reporting.start()


@pytest.mark.parametrize("wire", WIRES)
def test_a_wire_query_is_counted(started: None, tmp_path: Path, wire: str) -> None:
    with scott_servers(tmp_path) as running:
        assert len(wire_run(running, wire, COUNTED).rows) == 3
        assert wire_run(running, wire, "SELECT 1").rows == [(1,)]
    end_process()
    report = show()
    assert usage(report, f"{wire}:query") == {"ok": 1, "errors": {}}
    assert usage(report, f"{wire}:probe") == {"ok": 1, "errors": {}}
    assert report["features"]["aggregations"] == {"count": 1}
    assert report["features"]["flags"]["filters"] == 1


@pytest.mark.parametrize("wire", WIRES)
def test_a_wire_query_is_a_request_span_over_the_query(otel_env: Any, tmp_path: Path, wire: str) -> None:
    with scott_servers(tmp_path) as running:
        wire_run(running, wire, COUNTED)
    requests = [dict(span.attributes or {}) for span in otel_env.spans() if span.name == "slayer.request"]
    assert requests
    assert all((r["slayer.surface"], r["slayer.operation"]) == (wire, "query") for r in requests)
    assert otel_env.parent_name("slayer.query") == "slayer.request"
