"""Spec: lang/statements › row-limit spellings, positional placeholders and the Postgres / BI spellings;
lang/conformance › an ordinary aggregate over a measure, a bound placeholder; lang/entry-point › ``parameters``."""

from __future__ import annotations

import asyncio
import datetime
import inspect
from decimal import Decimal
from typing import Any

import pytest

from slayer.core import syntax
from slayer.core.errors import SlayerError
from slayer.engine.query_engine import SlayerQueryEngine
from tests._slayer_sql_fixtures import (
    BASE_ERROR, CONFORMANCES, MODULE_LOOP, OSSIE_L2, OSSIE_L2_ERROR, SLAYER, SYNTAX_ERROR, assert_rows, error,
    parse_statement, refused, result_rows, run, scott_fixtures, seal_database,
)

backend, scott = scott_fixtures()

NAMES = "SELECT ename FROM scott_model.emp ORDER BY ename"
COUNT = "SELECT COUNT(*) AS n FROM scott_model.emp WHERE "
PAYROLL = [(10, 8750), (20, 10875), (30, 9400)]
SUM_OVER_MEASURE = "SELECT deptno, SUM(sum_sal) AS s FROM scott_model.emp GROUP BY deptno ORDER BY deptno"


async def outcome(engine: SlayerQueryEngine, text: str, *, conformance: str, **kwargs: Any) -> Any:
    """The statement's rows, or the type of the ``SlayerError`` it fails with."""
    try:
        return result_rows(await run(engine, text, conformance=conformance, **kwargs))
    except SlayerError as refusal:
        return type(refusal)


# --------------------------------------------------------------------------- #
# Row limits
# --------------------------------------------------------------------------- #
@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
@pytest.mark.parametrize("limit", ["LIMIT 2 OFFSET 1", "OFFSET 1 LIMIT 2", "OFFSET 1 ROWS FETCH FIRST 2 ROWS ONLY",
                                   "OFFSET 1 ROW FETCH NEXT 2 ROWS ONLY"])
async def test_row_limits_in_every_spelling(scott: SlayerQueryEngine, backend: str, limit: str,
                                            conformance: str) -> None:
    response = await run(scott, f"{NAMES} {limit}", conformance=conformance)
    assert_rows(response, [("ALLEN",), ("BLAKE",)], backend=backend)


@MODULE_LOOP
@pytest.mark.parametrize(("limit", "rows"), [
    ("FETCH FIRST 2 ROWS ONLY", [("ADAMS",), ("ALLEN",)]),
    ("FETCH NEXT 2 ROW ONLY", [("ADAMS",), ("ALLEN",)]),
    ("FETCH FIRST ROW ONLY", [("ADAMS",)]),
    ("OFFSET 12 ROWS", [("TURNER",), ("WARD",)]),
    ("OFFSET 12 LIMIT ALL", [("TURNER",), ("WARD",)]),
])
async def test_fetch_and_offset_alone(scott: SlayerQueryEngine, backend: str, limit: str,
                                      rows: list[tuple[str]]) -> None:
    assert_rows(await run(scott, f"{NAMES} {limit}"), rows, backend=backend)


@pytest.mark.parametrize("limits", ["LIMIT 2 FETCH FIRST 2 ROWS ONLY", "FETCH FIRST 2 ROWS ONLY LIMIT 2",
                                    "OFFSET 1 LIMIT 2 OFFSET 1"])
def test_two_row_limits_are_a_syntax_error(limits: str) -> None:
    assert parse_statement(f"{NAMES} FETCH FIRST 2 ROWS ONLY") is not None
    with pytest.raises(error(SYNTAX_ERROR)) as raised:
        parse_statement(f"{NAMES} {limits}")
    assert getattr(raised.value, "position") is not None


# --------------------------------------------------------------------------- #
# Positional placeholders
# --------------------------------------------------------------------------- #
@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_a_bound_statement(scott: SlayerQueryEngine, backend: str, conformance: str) -> None:
    text = "SELECT ename FROM scott_model.emp WHERE deptno = $1 AND sal > $2 ORDER BY ename LIMIT $3"
    response = await run(scott, text, conformance=conformance, parameters=[10, 2000, 1])
    assert_rows(response, [("CLARK",)], backend=backend)


@MODULE_LOOP
async def test_question_marks_are_numbered_in_text_order(scott: SlayerQueryEngine, backend: str) -> None:
    text = "SELECT ename FROM scott_model.emp WHERE deptno IN (?, ?) AND job = upper(?) ORDER BY ename"
    response = await run(scott, text, parameters=[10, 20, "clerk"])
    assert_rows(response, [("ADAMS",), ("MILLER",), ("SMITH",)], backend=backend)


@MODULE_LOOP
async def test_one_number_may_stand_twice_and_out_of_order(scott: SlayerQueryEngine, backend: str) -> None:
    text = "SELECT ename FROM scott_model.emp WHERE sal > $2 AND deptno = $1 AND mgr <> $1 ORDER BY ename"
    literal = "SELECT ename FROM scott_model.emp WHERE sal > 2000 AND deptno = 10 AND mgr <> 10 ORDER BY ename"
    want = result_rows(await run(scott, literal))
    assert want
    assert_rows(await run(scott, text, parameters=[10, 2000]), want, backend=backend)


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_a_value_is_a_literal_whatever_it_holds(scott: SlayerQueryEngine, conformance: str) -> None:
    text = "SELECT ename FROM scott_model.emp WHERE job = $1"
    response = await run(scott, text, conformance=conformance, parameters=["CLERK' OR '1'='1"])
    assert response.data == []


@MODULE_LOOP
@pytest.mark.parametrize("text", [
    "SELECT '$1' AS a FROM scott_model.emp LIMIT 1",
    "SELECT '?' AS a FROM scott_model.emp LIMIT 1",
    'SELECT ename AS "$1" FROM scott_model.emp /* $2 ? */ WHERE deptno = 10 -- $3',
])
async def test_a_placeholder_in_text_is_not_one(scott: SlayerQueryEngine, text: str) -> None:
    unbound = await run(scott, text)
    assert unbound.data
    if "AS a" in text:
        assert unbound.data[0]["a"] == text.split("'")[1]
    # No placeholder: a value has nothing to bind to.
    with pytest.raises(SlayerError) as raised:
        await run(scott, text, parameters=[1])
    assert not isinstance(raised.value, error(SYNTAX_ERROR))


@pytest.mark.parametrize("text", [
    "SELECT deptno FROM scott_model.emp WITH (time_zone = $1)",
    "SELECT deptno FROM scott_model.emp WITH (time_zone = ?)",
    "SELECT deptno WITH (label = $1) FROM scott_model.emp",
    "WITH EXTEND emp (METRIC top_sal AS max(sal) WITH (label = $1)) SELECT AGG(top_sal) FROM scott_model.emp",
    "WITH EXTEND emp (METRIC over AS count(sal > $1)) SELECT AGG(over) FROM scott_model.emp",
    "SELECT ename FROM scott_model.emp WHERE deptno = $1 AND sal > ?",
    "SELECT ename FROM scott_model.emp WHERE deptno = $0",
])
def test_placeholders_where_none_is_read(text: str) -> None:
    # The same statements with the placeholder as an operand are read.
    assert parse_statement("SELECT deptno WITH (label = 'x') FROM scott_model.emp WHERE deptno = $1 "
                           "WITH (time_zone = 'UTC')") is not None
    assert parse_statement("SELECT ename FROM scott_model.emp WHERE deptno = ? AND sal > ?") is not None
    with pytest.raises(error(SYNTAX_ERROR)) as raised:
        parse_statement(text)
    assert getattr(raised.value, "position") is not None


@pytest.mark.parametrize("text", [
    "SELECT ename FROM scott_model.emp WHERE deptno = $65536",
    "SELECT ename FROM scott_model.emp WHERE deptno = $" + "9" * 5000,
    f"SELECT ename FROM scott_model.emp WHERE deptno IN ({', '.join('?' * 65536)})",
], ids=["one past the limit", "thousands of digits", "too many question marks"])
def test_a_placeholder_number_out_of_range(text: str) -> None:
    assert parse_statement("SELECT ename FROM scott_model.emp WHERE deptno = $65535") is not None
    with pytest.raises(error(SYNTAX_ERROR)):
        parse_statement(text)


def _rewrites(monkeypatch: pytest.MonkeyPatch, *, depth: int) -> int:
    """How many nodes binding rewrites in a statement nesting ``NVL2`` ``depth`` deep."""
    inner = "ename"
    for _ in range(depth):
        inner = f"NVL2({inner}, 'y', 'n')"
    statement = parse_statement(f"SELECT ename FROM scott_model.emp WHERE {inner} = $1")
    seen: list[Any] = []
    original = syntax._Binding.rewritten

    def counted(self: Any, node: Any) -> Any:
        seen.append(node)
        return original(self, node)

    monkeypatch.setattr(syntax._Binding, "rewritten", counted)
    syntax.bind_positionals(statement, ["y"])
    return len(seen)


def test_binding_rewrites_a_node_two_fields_share_once(monkeypatch: pytest.MonkeyPatch) -> None:
    # A spelling's ``args`` and ``written_args`` share their nodes: the work grows with the depth, not as 2 ** depth.
    assert _rewrites(monkeypatch, depth=12) < 3 * _rewrites(monkeypatch, depth=6)


@MODULE_LOOP
async def test_an_unaliased_item_keeps_its_name_when_bound(scott: SlayerQueryEngine) -> None:
    text = "SELECT $1 FROM scott_model.emp LIMIT 1"
    described = await scott.describe_slayer_sql(text)
    response = await run(scott, text, parameters=["x"])
    assert [c.name for c in described] == ["$1"]
    assert list(response.columns) == ["$1"]


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_a_missing_value_names_its_placeholder(scott: SlayerQueryEngine, conformance: str) -> None:
    text = "SELECT ename FROM scott_model.emp WHERE deptno = $2"
    refusal = await refused(scott, text, BASE_ERROR, conformance=conformance, parameters=[10])
    assert not isinstance(refusal, error(SYNTAX_ERROR))
    assert "$2" in str(refusal)


@MODULE_LOOP
async def test_a_statement_run_with_no_values_names_its_first_placeholder(scott: SlayerQueryEngine) -> None:
    refusal = await refused(scott, "SELECT ename FROM scott_model.emp WHERE deptno = ?", BASE_ERROR)
    assert not isinstance(refusal, error(SYNTAX_ERROR))
    assert "1" in str(refusal)


@MODULE_LOOP
@pytest.mark.parametrize(("limit", "values"), [
    ("LIMIT $1 OFFSET $2", [3, 2]),
    ("OFFSET $1 LIMIT $2", [2, 3]),
    ("OFFSET $1 ROWS FETCH FIRST $2 ROWS ONLY", [2, 3]),
    ("OFFSET ? ROWS FETCH NEXT ? ROWS ONLY", [2, 3]),
])
async def test_row_counts_take_placeholders(scott: SlayerQueryEngine, backend: str, limit: str,
                                            values: list[int]) -> None:
    response = await run(scott, f"{NAMES} {limit}", parameters=values)
    assert_rows(response, [("BLAKE",), ("CLARK",), ("FORD",)], backend=backend)


@MODULE_LOOP
async def test_a_between_bound_and_a_function_argument(scott: SlayerQueryEngine, backend: str) -> None:
    text = "SELECT ename FROM scott_model.emp WHERE sal BETWEEN $1 AND $2 AND ename = upper($3)"
    literal = "SELECT ename FROM scott_model.emp WHERE sal BETWEEN 1000 AND 6000 AND ename = upper('king')"
    assert_rows(await run(scott, literal), [("KING",)], backend=backend)
    assert_rows(await run(scott, text, parameters=[1000, 6000, "king"]), [("KING",)], backend=backend)


#: Value type → (predicate over ``$1``, the value, the same predicate with a literal).
VALUES: dict[str, tuple[str, Any, str]] = {
    "integer": ("deptno = $1", 10, "deptno = 10"),
    "decimal": ("sal >= $1", Decimal("2975.00"), "sal >= 2975.00"),
    "float": ("sal > $1", 1250.5, "sal > 1250.5"),
    "text": ("ename = $1", "KING", "ename = 'KING'"),
    "boolean": ("(sal > 2000) = $1", True, "(sal > 2000) = TRUE"),
    "date": ("hiredate = $1", datetime.date(1981, 2, 20), "hiredate = DATE '1981-02-20'"),
    "time": ("CAST('12:00:00' AS TIME) > $1", datetime.time(11, 0), "CAST('12:00:00' AS TIME) > TIME '11:00:00'"),
    "timestamp": ("hiredate > $1", datetime.datetime(1981, 12, 3), "hiredate > TIMESTAMP '1981-12-03 00:00:00'"),
    "zoned timestamp": ("hiredate >= $1", datetime.datetime(1981, 6, 1, tzinfo=datetime.timezone.utc),
                        "hiredate >= CAST('1981-06-01 00:00:00Z' AS timestamptz)"),
    "null": ("comm IS NOT DISTINCT FROM $1", None, "comm IS NOT DISTINCT FROM NULL"),
    "null in a comparison": ("comm = $1", None, "comm = NULL"),
}


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
@pytest.mark.parametrize("kind", list(VALUES))
async def test_a_value_of_each_type_is_the_literal_of_its_type(scott: SlayerQueryEngine, kind: str,
                                                               conformance: str) -> None:
    predicate, value, literal = VALUES[kind]
    want = await outcome(scott, COUNT + literal, conformance=conformance)
    got = await outcome(scott, COUNT + predicate, conformance=conformance, parameters=[value])
    assert got == want, f"{kind}: bound {got}, literal {want}"
    if kind != "zoned timestamp":
        assert isinstance(want, list)


@MODULE_LOOP
async def test_variables_stand_beside_positional_placeholders(scott: SlayerQueryEngine, backend: str) -> None:
    text = "SELECT ename FROM scott_model.emp WHERE deptno = {d} AND sal > $1 ORDER BY ename"
    response = await run(scott, text, variables={"d": 10}, parameters=[2000])
    assert_rows(response, [("CLARK",), ("KING",)], backend=backend)


# --------------------------------------------------------------------------- #
# Postgres and BI spellings
# --------------------------------------------------------------------------- #
@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
@pytest.mark.parametrize("spelling", ["timestamp with time zone '1981-06-01 00:00:00Z'",
                                      "TIMESTAMP WITH TIME ZONE '1981-06-01 00:00:00Z'",
                                      "timestamptz '1981-06-01 00:00:00Z'"])
async def test_a_zoned_literal_is_read_as_the_cast_is(scott: SlayerQueryEngine, backend: str, spelling: str,
                                                      conformance: str) -> None:
    want = await outcome(scott, COUNT + "hiredate >= CAST('1981-06-01 00:00:00Z' AS timestamptz)",
                         conformance=conformance)
    assert await outcome(scott, COUNT + f"hiredate >= {spelling}", conformance=conformance) == want
    if backend == "duckdb" and conformance == SLAYER:
        assert want == [(9,)]
    if conformance == OSSIE_L2:
        assert want is error(OSSIE_L2_ERROR)


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_timestamp_without_time_zone_is_a_timestamp_literal(scott: SlayerQueryEngine, backend: str,
                                                                  conformance: str) -> None:
    text = COUNT + "hiredate >= timestamp without time zone '1981-06-01 00:00:00'"
    assert_rows(await run(scott, text, conformance=conformance), [(9,)], backend=backend)


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
@pytest.mark.parametrize("call", ["TIMESTAMP_TRUNC(hiredate, MONTH)", "timestamp_trunc(hiredate, month)"])
async def test_timestamp_trunc_is_date_trunc(scott: SlayerQueryEngine, backend: str, call: str,
                                             conformance: str) -> None:
    statement = "SELECT CAST({} AS DATE) AS m, COUNT(*) AS n FROM scott_model.emp GROUP BY 1 ORDER BY 1"
    want = result_rows(await run(scott, statement.format("date_trunc('month', hiredate)"), conformance=conformance))
    assert len(want) == 10
    assert_rows(await run(scott, statement.format(call), conformance=conformance), want, backend=backend)


def _day(value: Any) -> datetime.date:
    if isinstance(value, str):  # SQLite returns a date as its ISO text
        return datetime.date.fromisoformat(value[:10])
    return value.date() if isinstance(value, datetime.datetime) else value


#: 1981's hiring months in the scott fixture → their salary sums.
MONTHS_1981 = {datetime.date(1981, 1, 1): 2850, datetime.date(1981, 2, 1): 5825, datetime.date(1981, 6, 1): 2450,
               datetime.date(1981, 9, 1): 2750, datetime.date(1981, 11, 1): 5000, datetime.date(1981, 12, 1): 3950}


@MODULE_LOOP
async def test_supersets_time_range(scott: SlayerQueryEngine) -> None:
    text = ("SELECT DATE_TRUNC('MONTH', hiredate) AS hiredate, SUM(sal) AS \"SUM(sal)\" FROM scott_model.emp "
            "WHERE hiredate >= TO_DATE('1981-01-01', 'YYYY-MM-DD') AND hiredate < TO_DATE('1982-01-01', 'YYYY-MM-DD') "
            "GROUP BY DATE_TRUNC('MONTH', hiredate) ORDER BY \"SUM(sal)\" DESC")
    response = await run(scott, text)
    assert list(response.columns) == ["hiredate", "SUM(sal)"]
    rows = result_rows(response)
    assert {_day(month): float(total) for month, total in rows} == MONTHS_1981
    sums = [float(total) for _, total in rows]
    assert sums == sorted(sums, reverse=True)


JOB_PAYROLL = [("ANALYST", 6000), ("CLERK", 4150), ("MANAGER", 8275), ("PRESIDENT", 5000), ("SALESMAN", 5600)]


@MODULE_LOOP
async def test_tableaus_names(scott: SlayerQueryEngine, backend: str) -> None:
    measured = await run(scott, 'SELECT CAST("emp"."job" AS TEXT) AS "job", SUM("emp"."sal") AS "sum:sal:ok" '
                                'FROM "scott_model"."emp" "emp" GROUP BY 1')
    assert list(measured.columns) == ["job", "sum:sal:ok"]
    assert_rows(measured, JOB_PAYROLL, backend=backend, ordered=False)
    domain = await run(scott, 'SELECT "Custom SQL Query"."job" AS "TEMP(Domain)" FROM (SELECT job FROM scott_model.emp) '
                              '"Custom SQL Query" GROUP BY 1')
    assert list(domain.columns) == ["TEMP(Domain)"]
    assert_rows(domain, [(job,) for job, _ in JOB_PAYROLL], backend=backend, ordered=False)


@MODULE_LOOP
async def test_tableaus_week_arithmetic(scott: SlayerQueryEngine) -> None:
    text = ("SELECT CAST((DATE_TRUNC('day', CAST(hiredate AS DATE)) + (-EXTRACT(DOW FROM hiredate) * INTERVAL '1 DAY')) "
            "AS DATE) AS wk, COUNT(*) AS n FROM scott_model.emp GROUP BY 1")
    want: dict[datetime.date, int] = {}
    for (hired,) in result_rows(await run(scott, "SELECT hiredate FROM scott_model.emp")):
        sunday = _day(hired) - datetime.timedelta(days=(_day(hired).weekday() + 1) % 7)
        want[sunday] = want.get(sunday, 0) + 1
    got = {_day(week): int(n) for week, n in result_rows(await run(scott, text))}
    assert got == want
    assert all(week.weekday() == 6 for week in got)


# --------------------------------------------------------------------------- #
# An ordinary aggregate over a measure
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_a_sum_over_a_measure_is_the_native_metric(scott: SlayerQueryEngine, backend: str) -> None:
    native = await scott.execute({"population": "emp", "dimensions": ["emp.deptno"],
                                  "metrics": [{"metric": "sum(emp.sum_sal)", "alias": "s"}],
                                  "order": [{"field": "emp.deptno", "direction": "asc"}]})
    want = [(row["emp.deptno"], row["s"]) for row in native.data]
    response = await run(scott, SUM_OVER_MEASURE)
    assert response.columns == ["deptno", "s"]
    assert_rows(response, want, backend=backend)
    assert_rows(response, PAYROLL, backend=backend)


@MODULE_LOOP
@pytest.mark.parametrize(("aggregate", "metric"), [("MAX(avg_sal)", "max(emp.avg_sal)"),
                                                  ("COUNT(sum_sal)", "count(emp.sum_sal)")])
async def test_any_ordinary_aggregate_over_a_measure(scott: SlayerQueryEngine, backend: str, aggregate: str,
                                                     metric: str) -> None:
    native = await scott.execute({"population": "emp", "dimensions": ["emp.deptno"],
                                  "metrics": [{"metric": metric, "alias": "s"}]})
    want = [(row["emp.deptno"], row["s"]) for row in native.data]
    response = await run(scott, f"SELECT deptno, {aggregate} AS s FROM scott_model.emp GROUP BY deptno")
    assert_rows(response, want, backend=backend, ordered=False)


@MODULE_LOOP
async def test_an_aggregate_over_a_measure_in_having_and_order_by(scott: SlayerQueryEngine, backend: str) -> None:
    text = ("SELECT deptno FROM scott_model.emp GROUP BY deptno HAVING SUM(sum_sal) > 9000 "
            "ORDER BY SUM(sum_sal) DESC")
    assert_rows(await run(scott, text), [(20,), (30,)], backend=backend)


@MODULE_LOOP
@pytest.mark.parametrize(("text", "construct", "clause"), [
    (SUM_OVER_MEASURE, "SUM(sum_sal)", "SELECT"),
    ("SELECT deptno FROM scott_model.emp GROUP BY deptno HAVING SUM(sum_sal) > 9000", "SUM(sum_sal)", "HAVING"),
])
async def test_an_aggregate_over_a_measure_is_refused_under_ossie_l2(scott: SlayerQueryEngine, text: str,
                                                                     construct: str, clause: str) -> None:
    refusal = await refused(scott, text, OSSIE_L2_ERROR, conformance=OSSIE_L2)
    assert construct.replace(" ", "").lower() in str(refusal.construct).replace(" ", "").lower()
    assert refusal.clause == clause
    assert "AGG(sum_sal)" in refusal.hint


@MODULE_LOOP
async def test_a_positional_value_under_ossie_l2(scott: SlayerQueryEngine, backend: str) -> None:
    text = "SELECT deptno, AGG(sum_sal) AS s FROM scott_model.emp WHERE deptno = $1 GROUP BY deptno"
    response = await run(scott, text, conformance=OSSIE_L2, parameters=[10])
    assert_rows(response, [(10, 8750)], backend=backend)


# --------------------------------------------------------------------------- #
# The entry point
# --------------------------------------------------------------------------- #
BOUND_COUNT = "SELECT AGG(emp_count) AS n FROM scott_model.emp WHERE deptno = $1"


def test_parameters_is_keyword_only_and_optional() -> None:
    for name in ("execute_slayer_sql", "execute_slayer_sql_sync"):
        parameters = inspect.signature(getattr(SlayerQueryEngine, name)).parameters
        assert list(parameters)[:4] == ["self", "text", "variables", "parameters"]
        assert parameters["parameters"].default is None
        assert parameters["parameters"].kind is inspect.Parameter.KEYWORD_ONLY


@MODULE_LOOP
async def test_positional_values(scott: SlayerQueryEngine, backend: str) -> None:
    assert_rows(await run(scott, BOUND_COUNT, parameters=[10]), [(3,)], backend=backend)
    twin = getattr(scott, "execute_slayer_sql_sync")
    response = await asyncio.to_thread(twin, BOUND_COUNT, parameters=[20])
    assert_rows(response, [(5,)], backend=backend)


@MODULE_LOOP
async def test_more_values_than_placeholders_names_both_counts(scott: SlayerQueryEngine,
                                                               monkeypatch: pytest.MonkeyPatch) -> None:
    seal_database(monkeypatch)
    with pytest.raises(SlayerError) as raised:
        await run(scott, BOUND_COUNT, parameters=[10, 20])
    assert not isinstance(raised.value, error(SYNTAX_ERROR))
    message = str(raised.value)
    assert "1" in message
    assert "2" in message


@MODULE_LOOP
async def test_a_value_never_reaches_the_database_as_statement_text(scott: SlayerQueryEngine,
                                                                    monkeypatch: pytest.MonkeyPatch) -> None:
    seal_database(monkeypatch)
    literal = await run(scott, BOUND_COUNT.replace("$1", "10"), dry_run=True)
    bound = await run(scott, BOUND_COUNT, parameters=[10], dry_run=True)
    assert bound.sql == literal.sql
    assert bound.data == []
    quoted = await run(scott, "SELECT ename FROM scott_model.emp WHERE job = $1", parameters=["x' OR '1'='1"],
                       dry_run=True)
    assert "'x'' OR ''1''=''1'" in (quoted.sql or "")
