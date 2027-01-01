"""Spec: lang/conformance › ``slayer`` is a superset with its own readings; ``ossie`` accepts Layer 2 queries only."""

from __future__ import annotations

import datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest
from pydantic import BaseModel

from slayer.engine.query_engine import SlayerQueryEngine
from tests._dev2243_fixtures import dataset, document_text, field, metric, relationship
from tests._ossie_gate_fixtures import Table
from tests._slayer_sql_fixtures import Backend
from tests._slayer_sql_fixtures import (
    CONFORMANCES, MEASURE_ERROR, MODULE_LOOP, OSSIE, OSSIE_L2_ERROR, SLAYER, UNSUPPORTED_ERROR,
    assert_rows, converted, error, refused, result_rows, run, scott_engine, scott_fixtures, seal_database,
)

backend, scott = scott_fixtures()
PAYROLL = [(10, 8750), (20, 10875), (30, 9400)]


@MODULE_LOOP
async def test_a_layer2_query_returns_the_same_rows_columns_and_names(scott: SlayerQueryEngine, backend: str) -> None:
    text = ("SELECT deptno, AGG(sum_sal) AS sum_sal, AGG(emp_count) AS emp_count FROM scott_model.emp "
            "GROUP BY deptno ORDER BY deptno")
    for conformance in CONFORMANCES:
        response = await run(scott, text, conformance=conformance)
        assert response.columns == ["deptno", "sum_sal", "emp_count"]
        assert_rows(response, [(10, 8750, 3), (20, 10875, 5), (30, 9400, 6)], backend=backend)


# --------------------------------------------------------------------------- #
# The default conformance's readings, each refused under ossie
# --------------------------------------------------------------------------- #
class Reading(BaseModel):
    """A statement only ``slayer`` accepts: its rows there, and what ``ossie``'s refusal names."""

    text: str
    rows: list[tuple[Any, ...]]
    ordered: bool = True
    columns: list[str] | None = None
    constructs: tuple[str, ...]
    clause: str
    hint: str | None = None
    variables: dict[str, Any] | None = None


READINGS = {
    "a bare measure in an aggregated select": Reading(
        text="SELECT deptno, sum_sal FROM scott_model.emp GROUP BY deptno ORDER BY deptno", rows=PAYROLL,
        constructs=("sum_sal",), clause="SELECT", hint="AGG(sum_sal)"),
    "bare measures in arithmetic, having and order by": Reading(
        text="SELECT deptno, sum_sal + sum_comm AS total_pay FROM scott_model.emp GROUP BY deptno "
             "HAVING emp_count > 3 ORDER BY sum_sal DESC", rows=[(20, None), (30, 11600)],
        constructs=("sum_sal", "sum_comm", "emp_count"), clause="SELECT"),
    "a bare measure in having": Reading(
        text="SELECT deptno, AGG(sum_sal) AS s FROM scott_model.emp GROUP BY deptno HAVING emp_count > 3 "
             "ORDER BY deptno", rows=[(20, 10875), (30, 9400)], constructs=("emp_count",), clause="HAVING",
        hint="AGG(emp_count)"),
    "a bare measure in order by": Reading(
        text="SELECT deptno, AGG(sum_sal) AS s FROM scott_model.emp GROUP BY deptno ORDER BY emp_count",
        rows=[(10, 8750), (20, 10875), (30, 9400)], constructs=("emp_count",), clause="ORDER BY",
        hint="AGG(emp_count)"),
    "a missing group by": Reading(
        text="SELECT deptno, AGG(sum_sal) AS s FROM scott_model.emp ORDER BY deptno", rows=PAYROLL,
        constructs=("deptno",), clause="SELECT", hint="GROUP BY"),
    "an ungrouped item after the group by keys": Reading(
        text="SELECT deptno, job, AGG(emp_count) AS n FROM scott_model.emp GROUP BY deptno "
             "ORDER BY n DESC, deptno, job LIMIT 2", rows=[(30, "SALESMAN", 4), (20, "ANALYST", 2)],
        constructs=("job",), clause="SELECT", hint="GROUP BY"),
    "a top-level bare measure and no group by": Reading(
        text="SELECT deptno, sum_sal FROM scott_model.emp ORDER BY deptno", rows=PAYROLL,
        constructs=("sum_sal", "deptno"), clause="SELECT"),
    "a top-level star": Reading(
        text="SELECT * FROM scott_model.dept ORDER BY deptno",
        rows=[(10, "ACCOUNTING", "NEW YORK", 1), (20, "RESEARCH", "DALLAS", 1), (30, "SALES", "CHICAGO", 1),
              (40, "OPERATIONS", "BOSTON", 1)], columns=["deptno", "dname", "loc", "dept_count"], constructs=("*",),
        clause="SELECT"),
    "a top-level relation star": Reading(
        text="SELECT d.* FROM scott_model.dept d WHERE deptno = 10", rows=[(10, "ACCOUNTING", "NEW YORK", 1)],
        columns=["deptno", "dname", "loc", "dept_count"], constructs=("d.*",), clause="SELECT"),
    "distinct over a measure": Reading(
        text="SELECT DISTINCT deptno, sum_sal FROM scott_model.emp ORDER BY deptno", rows=PAYROLL,
        constructs=("DISTINCT", "sum_sal"), clause="SELECT"),
    "a measure in where": Reading(
        text="SELECT job, AGG(sum_sal) AS sum_sal FROM scott_model.emp WHERE emp_count > 2 GROUP BY job "
             "ORDER BY sum_sal DESC", rows=[("MANAGER", 8275), ("SALESMAN", 5600), ("CLERK", 4150)],
        constructs=("emp_count",), clause="WHERE", hint="HAVING"),
    "an aggregate in where": Reading(
        text="SELECT job FROM scott_model.emp WHERE AGG(emp_count) > 2 AND deptno = 30 GROUP BY job ORDER BY job",
        rows=[("SALESMAN",)], constructs=("AGG",), clause="WHERE", hint="HAVING"),
    "an ordinary aggregate in where": Reading(
        text="SELECT job FROM scott_model.emp WHERE COUNT(*) > 2 GROUP BY job ORDER BY job",
        rows=[("CLERK",), ("MANAGER",), ("SALESMAN",)], constructs=("COUNT",), clause="WHERE", hint="HAVING"),
    "a relationship path": Reading(
        text="SELECT dept.dname, AGG(sum_sal) AS s FROM scott_model.emp GROUP BY dept.dname ORDER BY dept.dname",
        rows=[("ACCOUNTING", 8750), ("RESEARCH", 10875), ("SALES", 9400)], constructs=("dept.dname",),
        clause="SELECT"),
    "a placeholder": Reading(
        text="SELECT AGG(emp_count) AS n FROM scott_model.emp WHERE deptno = {d}", rows=[(3,)],
        constructs=("{d}",), clause="WHERE", variables={"d": 10}),
    "a transform": Reading(
        text="SELECT date_trunc('year', hiredate) AS y, cumsum(AGG(emp_count)) AS running FROM scott_model.emp "
             "GROUP BY 1 ORDER BY y",
        rows=[(datetime.datetime(1980, 1, 1), 1), (datetime.datetime(1981, 1, 1), 11),
              (datetime.datetime(1982, 1, 1), 12), (datetime.datetime(1987, 1, 1), 14)],
        constructs=("cumsum",), clause="SELECT"),
    "a keyword argument": Reading(
        text="SELECT deptno, percentile(sal, p=0.5) AS median_sal FROM scott_model.emp WHERE deptno = 10 "
             "GROUP BY deptno", rows=[(10, 2450)], constructs=("p=",), clause="SELECT"),
}


@MODULE_LOOP
@pytest.mark.parametrize("name", sorted(READINGS))
async def test_the_default_conformance_reading(scott: SlayerQueryEngine, backend: str, name: str) -> None:
    reading = READINGS[name]
    response = await run(scott, reading.text, variables=reading.variables)
    if reading.columns is not None:
        assert response.columns == reading.columns
    assert_rows(response, reading.rows, backend=backend, ordered=reading.ordered)


@MODULE_LOOP
@pytest.mark.parametrize("name", sorted(READINGS))
async def test_each_default_reading_is_refused_under_ossie_l2(scott: SlayerQueryEngine, name: str) -> None:
    reading = READINGS[name]
    refusal = await refused(scott, reading.text, OSSIE_L2_ERROR, conformance=OSSIE, variables=reading.variables)
    assert any(c.lower() in refusal.construct.lower() for c in reading.constructs), refusal.construct
    assert refusal.clause == reading.clause
    if reading.hint is not None:
        assert reading.hint in refusal.hint


#: Statements whose select list holds a constant beside an aggregate → their one row under every conformance.
CONSTANTS = {
    "SELECT 'avg salary per emp' AS metric, AGG(avg_sal) AS amount FROM scott_model.emp": [
        ("avg salary per emp", 2073.21)],
    "SELECT 'x' AS k, AGG(emp_count) AS n FROM scott_model.emp": [("x", 14)],
    "SELECT 'x' AS k, AGG(emp_count) AS n FROM scott_model.emp WHERE deptno = 40": [("x", 0)],
    "SELECT 1 + 1 AS two, deptno, AGG(emp_count) AS n FROM scott_model.emp GROUP BY deptno ORDER BY deptno": [
        (2, 10, 3), (2, 20, 5), (2, 30, 6)],
}


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
@pytest.mark.parametrize("text", sorted(CONSTANTS))
async def test_a_constant_is_not_a_grouping_key(scott: SlayerQueryEngine, text: str, conformance: str) -> None:
    def rounded(row: tuple[Any, ...]) -> tuple[Any, ...]:
        return tuple(round(float(c), 2) if isinstance(c, (float, Decimal)) else c for c in row)

    response = await run(scott, text, conformance=conformance)
    assert [rounded(row) for row in result_rows(response)] == [rounded(row) for row in CONSTANTS[text]]


@MODULE_LOOP
async def test_to_measure_is_refused_under_ossie_l2(scott: SlayerQueryEngine) -> None:
    refusal = await refused(scott, "WITH v AS (SELECT deptno, SUM(sal) TO MEASURE AS payroll FROM scott_model.emp) "
                                   "SELECT deptno, AGG(payroll) AS p FROM v GROUP BY deptno", OSSIE_L2_ERROR,
                            conformance=OSSIE)
    assert "TO MEASURE" in refusal.construct.upper()
    assert "METRIC(SUM(sal)) AS payroll" in refusal.hint


@MODULE_LOOP
async def test_a_top_level_bare_measure_groups_and_a_plain_select_does_not(scott: SlayerQueryEngine) -> None:
    assert len((await run(scott, "SELECT deptno, sum_sal FROM scott_model.emp")).data) == 3
    assert len((await run(scott, "SELECT deptno FROM scott_model.emp")).data) == 14


@MODULE_LOOP
async def test_a_bare_measure_in_a_subquery_stays_unevaluated_under_the_default(scott: SlayerQueryEngine,
                                                                                backend: str) -> None:
    response = await run(scott, "SELECT deptno, AGG(s) AS s FROM (SELECT deptno, sum_sal AS s FROM scott_model.emp "
                                "WHERE job = 'CLERK') t GROUP BY deptno ORDER BY deptno")
    assert_rows(response, [(10, 1300), (20, 1900), (30, 950)], backend=backend)


@MODULE_LOOP
async def test_a_bare_measure_operand_in_a_subquery_is_evaluated(scott: SlayerQueryEngine, backend: str) -> None:
    response = await run(scott, "SELECT n FROM (SELECT deptno, emp_count + 0 AS n FROM scott_model.emp "
                                "GROUP BY deptno) t ORDER BY n")
    assert_rows(response, [(3,), (5,), (6,)], backend=backend)


@MODULE_LOOP
async def test_a_star_in_a_subquery_carries_measures_under_every_conformance(scott: SlayerQueryEngine,
                                                                             backend: str) -> None:
    for conformance in CONFORMANCES:
        response = await run(scott, "SELECT AGG(dept_count) AS n FROM (SELECT * FROM scott_model.dept) t",
                             conformance=conformance)
        assert_rows(response, [(4,)], backend=backend)


EMP_COLUMNS = ("empno", "ename", "job", "mgr", "hiredate", "sal", "comm", "deptno",
               "sum_sal", "avg_sal", "emp_count", "comm_count", "sum_comm", "avg_comm")
EMP_LIST = ", ".join(EMP_COLUMNS)
DEPT_LIST = "deptno, dname, loc, dept_count"
#: A statement with a top-level star → the same statement with each star written as its explicit list.
STARS = {
    "a star": ("SELECT * FROM scott_model.emp", f"SELECT {EMP_LIST} FROM scott_model.emp"),
    "distinct": ("SELECT DISTINCT * FROM scott_model.emp", f"SELECT DISTINCT {EMP_LIST} FROM scott_model.emp"),
    "a relation star over a join": (
        "SELECT d.* FROM scott_model.dept d JOIN scott_model.emp e ON d.deptno = e.deptno",
        "SELECT d.deptno, d.dname, d.loc, d.dept_count FROM scott_model.dept d JOIN scott_model.emp e "
        "ON d.deptno = e.deptno"),
    "a set operation": ("SELECT * FROM scott_model.dept UNION ALL SELECT * FROM scott_model.dept",
                        f"SELECT {DEPT_LIST} FROM scott_model.dept UNION ALL SELECT {DEPT_LIST} FROM scott_model.dept"),
    "a cte": ("WITH x AS (SELECT * FROM scott_model.dept) SELECT * FROM x",
              f"WITH x AS (SELECT {DEPT_LIST} FROM scott_model.dept) SELECT {DEPT_LIST} FROM x"),
    "limit 0": ("SELECT * FROM scott_model.emp LIMIT 0", f"SELECT {EMP_LIST} FROM scott_model.emp LIMIT 0"),
}


async def _answer(engine: SlayerQueryEngine, text: str) -> tuple[Any, ...]:
    """The statement's columns and sorted rows, or its refusal's class and message."""
    try:
        response = await run(engine, text)
    except Exception as exc:  # noqa: BLE001 — a refusal is compared whatever its class
        return type(exc), str(exc)
    return list(response.columns), sorted(result_rows(response), key=repr)


@MODULE_LOOP
@pytest.mark.parametrize("name", list(STARS))
async def test_a_star_means_its_explicit_list(scott: SlayerQueryEngine, name: str) -> None:
    star, explicit = STARS[name]
    assert await _answer(scott, star) == await _answer(scott, explicit)


@MODULE_LOOP
async def test_a_star_over_emp_returns_its_measure_columns(scott: SlayerQueryEngine) -> None:
    response = await run(scott, "SELECT * FROM scott_model.emp")
    assert list(response.columns) == list(EMP_COLUMNS)
    assert len(response.data) == 14


NOTES = Table(name="notes", columns=(("body", "TEXT"), ("n", "INT")), rows=(("same", 1), ("same", 1)))
NOTES_MODEL = document_text(name="notes_model", datasets=[dataset(
    "notes", fields=[field("body"), field("n", datatype="Integer")])])


async def test_a_star_over_a_relation_without_measures(backend: Backend, tmp_path: Path) -> None:
    async with scott_engine(backend, tmp_path, tables=[NOTES], documents=[NOTES_MODEL]) as engine:
        response = await run(engine, "SELECT * FROM notes_model.notes")
    assert list(response.columns) == ["body", "n"]
    assert_rows(response, [("same", 1), ("same", 1)], backend=backend)


async def _native_error(engine: SlayerQueryEngine, query: dict[str, Any]) -> type[Exception]:
    try:
        await engine.execute(query)
    except Exception as exc:  # noqa: BLE001 — the native error class, whatever it is
        return type(exc)
    raise AssertionError(f"the native query ran: {query}")


@MODULE_LOOP
async def test_a_mixed_predicate_has_the_native_outcome(scott: SlayerQueryEngine) -> None:
    # Groups of 4, 4 and 3 pass for some rows; ANALYST (2) and PRESIDENT (1) for none.
    query = {"population": "emp", "dimensions": ["emp.job"], "filter": ["count(*) * 1000 > emp.sal"]}
    text = "SELECT job FROM scott_model.emp WHERE COUNT(*) * 1000 > sal GROUP BY job"
    try:
        native = await scott.execute(query)
    except Exception as exc:  # noqa: BLE001 — the native error class, whatever it is
        with pytest.raises(type(exc)):
            await run(scott, text)
        return
    expected = sorted(result_rows(native), key=repr)
    assert expected
    assert sorted(result_rows(await run(scott, text)), key=repr) == expected


# --------------------------------------------------------------------------- #
# Native expressions under each conformance
# --------------------------------------------------------------------------- #
LAYER1 = {
    "SELECT deptno, SUM(sal) FILTER (WHERE job = 'CLERK') AS s FROM scott_model.emp GROUP BY deptno ORDER BY deptno":
        [(10, 1300), (20, 1900), (30, 950)],
    "SELECT ename, RANK() OVER (ORDER BY sal DESC) AS r FROM scott_model.emp ORDER BY r, ename LIMIT 3":
        [("KING", 1), ("FORD", 2), ("SCOTT", 2)],
}


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
@pytest.mark.parametrize("text", sorted(LAYER1))
async def test_layer1_expressions_pass_under_both(scott: SlayerQueryEngine, backend: str, text: str,
                                                  conformance: str) -> None:
    assert_rows(await run(scott, text, conformance=conformance), LAYER1[text], backend=backend)


@MODULE_LOOP
async def test_a_native_refusal_keeps_its_native_error(scott: SlayerQueryEngine) -> None:
    native = await _native_error(scott, {"population": "emp", "dimensions": ["emp.ename"],
                                         "filter": ["no_such_function(emp.sal) > 1"]})
    with pytest.raises(native):
        await run(scott, "SELECT ename FROM scott_model.emp WHERE no_such_function(sal) > 1")


DOUBLE_COLON = "SELECT ename FROM scott_model.emp WHERE sal::int > 2000"


#: A non-Layer-1 construct in each clause and expression position → (construct, clause).
class NotLayer1(BaseModel):
    """A statement with a SLayer-only construct: what ``ossie`` names, and the rows ``slayer`` returns."""

    construct: str
    clause: str
    rows: list[tuple[Any, ...]]
    ordered: bool = False


NOT_LAYER1 = {
    "SELECT iif(sal > 2000, 1, 0) AS hi FROM scott_model.emp": NotLayer1(
        construct="iif", clause="SELECT", rows=[(1,)] * 6 + [(0,)] * 8),
    "SELECT ename FROM scott_model.emp WHERE iif(job = 'CLERK', 1, 0) = 1": NotLayer1(
        construct="iif", clause="WHERE", rows=[("SMITH",), ("ADAMS",), ("JAMES",), ("MILLER",)]),
    "SELECT AGG(emp_count) AS n FROM scott_model.emp GROUP BY iif(sal > 2000, 'hi', 'lo')": NotLayer1(
        construct="iif", clause="GROUP BY", rows=[(6,), (8,)]),
    "SELECT deptno, AGG(emp_count) AS n FROM scott_model.emp GROUP BY deptno HAVING iif(COUNT(*) > 3, 1, 0) = 1":
        NotLayer1(construct="iif", clause="HAVING", rows=[(20, 5), (30, 6)]),
    DOUBLE_COLON: NotLayer1(
        construct="::", clause="WHERE", rows=[(n,) for n in ("JONES", "BLAKE", "CLARK", "SCOTT", "KING", "FORD")]),
    "SELECT ename FROM scott_model.emp ORDER BY sal ** 2, ename LIMIT 3": NotLayer1(
        construct="**", clause="ORDER BY", rows=[("SMITH",), ("JAMES",), ("ADAMS",)], ordered=True),
    "SELECT AGG(emp_count) AS n, SUM(iif(sal > 0, sal, 0)) AS s FROM scott_model.emp": NotLayer1(
        construct="iif", clause="SELECT", rows=[(14, 29025)]),
    "SELECT RANK() OVER (ORDER BY iif(sal > 2000, 0, 1)) AS r FROM scott_model.emp": NotLayer1(
        construct="iif", clause="SELECT", rows=[(1,)] * 6 + [(7,)] * 8),
    "WITH v AS (SELECT deptno, METRIC(SUM(iif(sal > 0, sal, 0))) AS m FROM scott_model.emp) "
    "SELECT deptno, AGG(m) AS m FROM v GROUP BY deptno": NotLayer1(
        construct="iif", clause="SELECT", rows=PAYROLL),
    "SELECT e.ename FROM scott_model.emp e JOIN scott_model.dept d ON iif(e.deptno = d.deptno, 1, 0) = 1": NotLayer1(
        construct="iif", clause="ON", rows=[(n,) for n in ("SMITH", "ALLEN", "WARD", "JONES", "MARTIN", "BLAKE",
                                                             "CLARK", "SCOTT", "KING", "TURNER", "ADAMS", "JAMES",
                                                             "FORD", "MILLER")]),
}


@MODULE_LOOP
@pytest.mark.parametrize("text", sorted(NOT_LAYER1))
async def test_a_non_layer1_construct_is_refused_under_ossie_l2(scott: SlayerQueryEngine, text: str) -> None:
    case = NOT_LAYER1[text]
    refusal = await refused(scott, text, OSSIE_L2_ERROR, conformance=OSSIE)
    assert case.construct.lower() in refusal.construct.lower()
    assert refusal.clause == case.clause


@MODULE_LOOP
@pytest.mark.parametrize("text", sorted(NOT_LAYER1))
async def test_a_non_layer1_construct_runs_under_the_default(scott: SlayerQueryEngine, backend: str,
                                                             text: str) -> None:
    case = NOT_LAYER1[text]
    assert_rows(await run(scott, text, conformance=SLAYER), case.rows, backend=backend, ordered=case.ordered)


@MODULE_LOOP
async def test_a_double_colon_cast_reads_as_cast_under_the_default(scott: SlayerQueryEngine, backend: str) -> None:
    """Spec scenario: A cast written with :: under ossie (its default half)."""
    cast = result_rows(await run(scott, DOUBLE_COLON.replace("sal::int", "CAST(sal AS INT)"), conformance=SLAYER))
    assert_rows(await run(scott, DOUBLE_COLON, conformance=SLAYER), cast, backend=backend, ordered=False)


@MODULE_LOOP
async def test_a_pass_through_measure_stays_legal_under_ossie_l2(scott: SlayerQueryEngine, backend: str) -> None:
    response = await run(scott, "WITH staff AS (SELECT deptno, sum_sal AS payroll, emp_count AS headcount "
                                "FROM scott_model.emp WHERE job IN ('CLERK', 'SALESMAN')) SELECT deptno, "
                                "AGG(payroll) AS payroll, AGG(headcount) AS headcount FROM staff GROUP BY deptno "
                                "ORDER BY deptno", conformance=OSSIE)
    assert_rows(response, [(10, 1300, 1), (20, 1900, 2), (30, 6550, 5)], backend=backend)


@MODULE_LOOP
async def test_the_measure_refusals_hold_under_ossie_l2(scott: SlayerQueryEngine) -> None:
    await refused(scott, "SELECT AGG(sal) FROM scott_model.emp", MEASURE_ERROR, conformance=OSSIE)


@MODULE_LOOP
async def test_an_ungrouped_field_beside_an_aggregate_is_refused_under_ossie_l2(scott: SlayerQueryEngine,
                                                                                backend: str) -> None:
    refusal = await refused(scott, "SELECT deptno + AGG(sum_sal) AS x FROM scott_model.emp GROUP BY job",
                            OSSIE_L2_ERROR, conformance=OSSIE)
    assert refusal.construct == "deptno"
    assert refusal.clause == "SELECT"
    grouped = await run(scott, "SELECT deptno, deptno + AGG(sum_sal) AS x FROM scott_model.emp GROUP BY deptno "
                               "ORDER BY deptno", conformance=OSSIE)
    assert_rows(grouped, [(10, 8760), (20, 10895), (30, 9430)], backend=backend)


@MODULE_LOOP
async def test_an_unquoted_relationship_path_ignores_case(scott: SlayerQueryEngine, backend: str) -> None:
    response = await run(scott, "SELECT DEPT.dname, AGG(sum_sal) AS s FROM scott_model.emp GROUP BY DEPT.dname "
                                "ORDER BY DEPT.dname")
    assert_rows(response, [("ACCOUNTING", 8750), ("RESEARCH", 10875), ("SALES", 9400)], backend=backend)


# --------------------------------------------------------------------------- #
# A model-scoped metric
# --------------------------------------------------------------------------- #
ORDERS = Table(name="orders", columns=(("id", "INT"), ("category", "TEXT"), ("quantity", "INT")),
               rows=((1, "toys", 2), (2, "toys", 3), (3, "books", 5)))
ORDERS_MODEL = document_text(name="a1_model", datasets=[dataset(
    "orders", primary_key=["id"],
    fields=[field("id", datatype="Integer"), field("category"), field("quantity", datatype="Integer")],
    metrics=[metric("total_quantity", "SUM(quantity)")])],
    metrics=[metric("total_twice", "AGG(orders.total_quantity) * 2")])


async def test_a_model_scoped_metric_by_bare_name(backend: Backend, tmp_path: Path) -> None:
    async with scott_engine(backend, tmp_path, tables=[ORDERS], documents=[ORDERS_MODEL]) as engine:
        assert_rows(await run(engine, "SELECT total_twice AS t FROM a1_model.orders"), [(20,)], backend=backend)
        assert_rows(await run(engine, "SELECT TOTAL_TWICE AS t FROM a1_model.orders"), [(20,)], backend=backend)
        assert_rows(await run(engine, 'SELECT "TOTAL_TWICE" AS t FROM a1_model.orders'), [(20,)], backend=backend)
        refusal = await refused(engine, "SELECT total_twice AS t FROM a1_model.orders", OSSIE_L2_ERROR,
                                conformance=OSSIE)
        assert "total_twice" in refusal.construct


# --------------------------------------------------------------------------- #
# METRIC and TO MEASURE under ossie
# --------------------------------------------------------------------------- #
METRIC_TEXT = ("WITH v AS (SELECT deptno, METRIC(SUM(sal)) AS payroll FROM scott_model.emp) "
               "SELECT deptno, AGG(payroll) AS p FROM v GROUP BY deptno ORDER BY deptno")


@MODULE_LOOP
async def test_metric_is_a_layer2_definition(scott: SlayerQueryEngine, backend: str) -> None:
    assert_rows(await run(scott, METRIC_TEXT, conformance=OSSIE), PAYROLL, backend=backend)


@MODULE_LOOP
async def test_an_expander_limit_slayer_answers(scott: SlayerQueryEngine, backend: str) -> None:
    """An unevaluated measure through a join: refused under ossie, the top-level reading under slayer."""
    text = "SELECT emp.sum_sal FROM scott_model.emp LEFT JOIN scott_model.dept ON emp.deptno = dept.deptno"
    refusal = await refused(scott, text, OSSIE_L2_ERROR, conformance=OSSIE)
    assert "sum_sal" in refusal.construct
    assert_rows(await run(scott, text), [(29025,)], backend=backend)


# --------------------------------------------------------------------------- #
# The remaining native forms, and the extensions under ossie
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_a_partition_by_aggregate_as_a_grouping_key(scott: SlayerQueryEngine, backend: str) -> None:
    text = ("SELECT iif(sum(emp.sal, partition_by=emp.deptno) > 9000, 'high', 'low') AS band, "
            "AGG(emp.emp_count) AS n FROM scott_model.emp GROUP BY 1 ORDER BY 1")
    native = {"population": "emp", "dimensions": [{"field": "iif(sum(emp.sal, partition_by=emp.deptno) > 9000, "
                                                            "'high', 'low')", "alias": "band"}],
              "metrics": [{"metric": "AGG(emp.emp_count)", "alias": "n"}], "order": [{"field": "band"}]}
    assert_rows(await run(scott, text), [("high", 11), ("low", 3)], backend=backend)
    assert_rows(await run(scott, text), result_rows(await scott.execute(native)), backend=backend)


async def test_an_aggregate_of_a_per_partition_aggregate_as_a_grouping_key(exec_engine: SlayerQueryEngine) -> None:
    last = "last(sum(orders.amount, partition_by=[orders.region, orders.ordered_at]))"
    text = (f"SELECT orders.region, {last} AS d, date_trunc('month', orders.ordered_at), "
            "AGG(sum(orders.amount)) AS v FROM orders GROUP BY 1, 2, 3")
    native = {"population": "orders", "dimensions": ["orders.region", {"field": last, "alias": "d"}],
              "time_dimensions": [{"field": "orders.ordered_at", "granularity": "month"}],
              "metrics": [{"metric": "sum(orders.amount)", "alias": "v"}]}
    assert (await converted(exec_engine, text))[-1]["dimensions"][1] == {"field": last, "alias": "d"}
    want = result_rows(await exec_engine.execute(native))
    assert want
    assert sorted(result_rows(await run(exec_engine, text)), key=repr) == sorted(want, key=repr)


@MODULE_LOOP
async def test_a_partition_by_aggregate_grouped_by_all(scott: SlayerQueryEngine) -> None:
    text = "SELECT sum(emp.sal, partition_by=emp.deptno) AS dept_total FROM scott_model.emp GROUP BY "
    by_all = await converted(scott, text + "ALL")
    assert by_all == await converted(scott, text + "1")
    assert "metrics" not in by_all[0]


#: Each extension → a statement carrying it, and what the ossie refusal names.
EXTENSIONS = {
    "trailing settings": ("SELECT AGG(emp_count) AS n FROM scott_model.emp WITH (time_zone = 'UTC')", "WITH"),
    "item metadata": ("SELECT AGG(emp_count) AS n WITH (label = 'x') FROM scott_model.emp", "WITH"),
    "with extend": ("WITH EXTEND emp (METRIC m AS max(sal)) SELECT AGG(emp_count) AS n FROM scott_model.emp",
                    "EXTEND"),
    "nulls default": ("SELECT deptno, AGG(sum_comm) AS c FROM scott_model.emp GROUP BY deptno "
                      "ORDER BY c DESC NULLS DEFAULT", "NULLS DEFAULT"),
    "nulls default in an ordering lowering drops": (
        "SELECT d.deptno FROM (SELECT deptno FROM scott_model.emp ORDER BY deptno NULLS DEFAULT) d", "NULLS DEFAULT"),
}


@MODULE_LOOP
@pytest.mark.parametrize("name", sorted(EXTENSIONS))
async def test_each_extension_is_refused_under_ossie_l2(scott: SlayerQueryEngine, name: str) -> None:
    text, construct = EXTENSIONS[name]
    await run(scott, text)
    refusal = await refused(scott, text, OSSIE_L2_ERROR, conformance=OSSIE)
    assert construct in refusal.construct.upper()


@MODULE_LOOP
async def test_no_from_is_refused_under_ossie_l2(scott: SlayerQueryEngine) -> None:
    refusal = await refused(scott, "SELECT AGG(emp.emp_count) AS n", UNSUPPORTED_ERROR, conformance=OSSIE)
    assert "FROM" in refusal.construct.upper()


#: Each new extension → a statement carrying it, and what the ossie refusal names.
NEW_EXTENSIONS = {
    "a nested aggregate": ("SELECT AVG(SUM(sal)) AS a FROM scott_model.emp", "AVG"),
    "per": ("SELECT AVG(SUM(sal) PER (job)) AS a FROM scott_model.emp", "PER"),
    "with fill": ("SELECT AVG(COALESCE(AGG(emp_count), 0) PER (deptno WITH FILL FROM (SELECT deptno "
                  "FROM scott_model.dept))) AS a FROM scott_model.emp", "FILL"),
    "partition by excluding": ("SELECT deptno, job, SUM(AGG(sum_sal)) OVER (PARTITION BY EXCLUDING job) AS t "
                               "FROM scott_model.emp GROUP BY deptno, job", "EXCLUDING"),
    "qualify": ("SELECT ename FROM scott_model.emp QUALIFY RANK() OVER (ORDER BY sal) = 1", "QUALIFY"),
    "unnest": ("SELECT 1 AS x FROM scott_model.emp e CROSS JOIN UNNEST(e.tags) AS u(tag)", "UNNEST"),
}


@MODULE_LOOP
@pytest.mark.parametrize("name", sorted(NEW_EXTENSIONS))
async def test_each_new_extension_is_refused_under_ossie_l2(scott: SlayerQueryEngine, name: str) -> None:
    text, construct = NEW_EXTENSIONS[name]
    refusal = await refused(scott, text, OSSIE_L2_ERROR, conformance=OSSIE)
    assert construct in refusal.construct.upper(), refusal.construct


# --------------------------------------------------------------------------- #
# GROUP BY a relation's rows
# --------------------------------------------------------------------------- #
TWIN_TABLES = [
    Table(name="customers", columns=(("id", "INT"), ("name", "TEXT"), ("region", "TEXT")),
          rows=((1, "Ann", "N"), (2, "Ann", "N"), (3, "Bob", "S"))),
    Table(name="orders", columns=(("id", "INT"), ("customer_id", "INT"), ("amount", "INT"), ("note_id", "INT")),
          rows=((1, 1, 10, 1), (2, 1, 20, 1), (3, 2, 5, 2), (4, 3, 7, None))),
    Table(name="notes", columns=(("note_id", "INT"), ("body", "TEXT")), rows=((1, "a"), (2, "b"))),
]
TWINS_MODEL = document_text(name="twins_model", datasets=[
    dataset("customers", primary_key=["id"],
            fields=[field("id", datatype="Integer"), field("name"), field("region")]),
    dataset("orders", primary_key=["id"],
            fields=[field("id", datatype="Integer"), field("customer_id", datatype="Integer"),
                    field("amount", datatype="Integer"), field("note_id", datatype="Integer")]),
    dataset("notes", fields=[field("note_id", datatype="Integer"), field("body")]),
], relationships=[
    relationship("customers", src="orders", to="customers", from_columns=["customer_id"], to_columns=["id"]),
    relationship("notes", src="orders", to="notes", from_columns=["note_id"], to_columns=["note_id"]),
])
BY_CUSTOMER_ROWS = ("SELECT customers.name, SUM(amount) AS total FROM twins_model.orders "
                    "GROUP BY customers.name, customers.*")


async def test_a_statement_groups_by_a_relations_rows(backend: Backend, tmp_path: Path) -> None:
    async with scott_engine(backend, tmp_path, tables=TWIN_TABLES, documents=[TWINS_MODEL]) as engine:
        response = await run(engine, BY_CUSTOMER_ROWS)
        native = await engine.execute({"population": "orders", "metrics": ["sum(orders.amount)"],
                                       "dimensions": ["orders.customers.*", "orders.customers.name"]})
    assert response.columns == ["name", "total"]
    assert_rows(response, [("Ann", 30), ("Ann", 5), ("Bob", 7)], backend=backend, ordered=False)
    assert sorted(result_rows(response), key=repr) == sorted(result_rows(native), key=repr)


async def test_select_distinct_dedups_rows_grouped_by_a_relations_rows(backend: Backend, tmp_path: Path) -> None:
    async with scott_engine(backend, tmp_path, tables=TWIN_TABLES, documents=[TWINS_MODEL]) as engine:
        response = await run(engine, "SELECT DISTINCT customers.name FROM twins_model.orders "
                                     "GROUP BY customers.name, customers.*")
    assert_rows(response, [("Ann",), ("Bob",)], backend=backend, ordered=False)


async def test_a_relation_without_a_row_identity_is_refused(backend: Backend, tmp_path: Path) -> None:
    async with scott_engine(backend, tmp_path, tables=TWIN_TABLES, documents=[TWINS_MODEL]) as engine:
        with pytest.MonkeyPatch.context() as patch:
            seal_database(patch)
            with pytest.raises(error("PartitionKeyWithoutPrimaryKeyError")) as raised:
                await run(engine, "SELECT notes.body, SUM(amount) AS total FROM twins_model.orders "
                                  "GROUP BY notes.body, notes.*")
    assert "'notes'" in str(raised.value)
    assert "primary_key" in str(raised.value)


async def test_ossie_refuses_a_relations_rows_as_a_grouping_key(backend: Backend, tmp_path: Path) -> None:
    async with scott_engine(backend, tmp_path, tables=TWIN_TABLES, documents=[TWINS_MODEL]) as engine:
        refusal = await refused(engine, BY_CUSTOMER_ROWS, OSSIE_L2_ERROR, conformance=OSSIE)
    assert "customers.*" in refusal.construct
    assert refusal.clause == "GROUP BY"
