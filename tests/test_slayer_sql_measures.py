"""Spec: lang/measures › AGG, GROUP BY ALL, measures through subqueries and joins, METRIC, and refusals in every
conformance."""

from __future__ import annotations

import datetime
import warnings
from pathlib import Path
from typing import Any

import pytest

from slayer.core.enums import DataType
from slayer.core.models import DatasetField, DatasetMetric, DatasetRelationship, SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine
from tests._ossie_gate_fixtures import QUERY_DS, Placement, Table
from tests._repeated_rows import assert_one
from tests._slayer_sql_fixtures import Backend
from tests._slayer_sql_roundtrip import round_trip_problem
from tests._slayer_sql_fixtures import (
    COLUMN_ERROR, CONFORMANCES, MEASURE_ERROR, MODULE_LOOP, OSSIE, OSSIE_L2_ERROR, assert_rows, refused,
    result_rows, run, scott_engine, scott_fixtures,
)

backend, scott = scott_fixtures()
STAFF = ("WITH staff AS (SELECT deptno, sum_sal AS payroll, emp_count AS headcount FROM scott_model.emp "
         "WHERE job IN ('CLERK', 'SALESMAN'))")
STAFF_ROWS = [(10, 1300, 1), (20, 1900, 2), (30, 6550, 5)]
BASE_MEASURE = ("WITH v AS (SELECT deptno, METRIC(SUM(sal)) AS payroll FROM scott_model.emp WHERE job = 'CLERK') "
                "SELECT deptno, AGG(payroll) AS payroll FROM v GROUP BY deptno ORDER BY deptno")
TO_MEASURE = BASE_MEASURE.replace("METRIC(SUM(sal)) AS payroll", "SUM(sal) TO MEASURE AS payroll")
CLERK_PAYROLL = [(10, 1300), (20, 1900), (30, 950)]
BASE_METRIC = BASE_MEASURE


# --------------------------------------------------------------------------- #
# AGG evaluates a measure over the rows of its group
# --------------------------------------------------------------------------- #
CASES = {
    "grand total": ("SELECT AGG(sum_sal) AS sum_sal, AGG(emp_count) AS emp_count FROM scott_model.emp",
                    [(29025, 14)]),
    "where filters the rows": ("SELECT AGG(emp_count) AS emp_count, AGG(sum_sal) AS sum_sal, AGG(avg_sal) AS avg_sal "
                               "FROM scott_model.emp WHERE deptno = 40", [(0, None, None)]),
    "having and order by an unselected measure": (
        "SELECT job, AGG(sum_sal) AS sum_sal FROM scott_model.emp GROUP BY job HAVING AGG(emp_count) > 2 "
        "ORDER BY AGG(sum_sal) DESC LIMIT 3", [("MANAGER", 8275), ("SALESMAN", 5600), ("CLERK", 4150)]),
    "scalar operations": ("SELECT deptno, AGG(sum_sal) + AGG(sum_comm) AS total_pay FROM scott_model.emp "
                          "GROUP BY deptno ORDER BY deptno", [(10, None), (20, None), (30, 11600)]),
    "an ordinary aggregate beside a measure": (
        "SELECT deptno, MAX(hiredate) AS last_hire, AGG(sum_sal) AS s FROM scott_model.emp GROUP BY deptno "
        "ORDER BY deptno", [(10, datetime.date(1982, 1, 23), 8750), (20, datetime.date(1987, 5, 23), 10875),
                            (30, datetime.date(1981, 12, 3), 9400)]),
    "qualified by alias": ("SELECT e.deptno, AGG(e.sum_sal) AS s FROM scott_model.emp e GROUP BY e.deptno "
                           "ORDER BY e.deptno", [(10, 8750), (20, 10875), (30, 9400)]),
    "group by all skips measures": (
        "SELECT EXTRACT(YEAR FROM hiredate) AS hire_year, AGG(emp_count) AS emp_count, AGG(sum_sal) AS sum_sal "
        "FROM scott_model.emp GROUP BY ALL ORDER BY hire_year",
        [(1980, 1, 800), (1981, 10, 22825), (1982, 1, 1300), (1987, 2, 4100)]),
    "the empty grouping": ("SELECT AGG(emp_count) AS n FROM scott_model.emp GROUP BY ()", [(14,)]),
    # Measures pass through subqueries unevaluated.
    "a cte renames and filters measures": (
        STAFF + " SELECT deptno, AGG(payroll) AS payroll, AGG(headcount) AS headcount FROM staff GROUP BY deptno "
                "ORDER BY deptno", STAFF_ROWS),
    "nested ctes and star": (
        STAFF + ", staff2 AS (SELECT deptno, payroll, headcount FROM staff), staff3 AS (SELECT * FROM staff2) "
                "SELECT deptno, AGG(payroll) AS payroll, AGG(headcount) AS headcount FROM staff3 GROUP BY deptno "
                "ORDER BY deptno", STAFF_ROWS),
    "a derived table": ("SELECT deptno, AGG(sum_sal) AS s FROM (SELECT deptno, sum_sal FROM scott_model.emp "
                        "WHERE job = 'CLERK') t GROUP BY deptno ORDER BY deptno", [(10, 1300), (20, 1900), (30, 950)]),
    "the evaluating where joins the inner one": (
        "SELECT deptno, AGG(sum_sal) AS s FROM (SELECT deptno, job, sum_sal FROM scott_model.emp "
        "WHERE job = 'CLERK') t WHERE deptno > 10 GROUP BY deptno ORDER BY deptno", [(20, 1900), (30, 950)]),
    "a row-limited subquery": (
        "SELECT deptno, AGG(sum_sal) AS s, AGG(emp_count) AS n FROM (SELECT * FROM scott_model.emp "
        "WHERE job IN ('CLERK', 'SALESMAN') ORDER BY sal DESC LIMIT 5) t GROUP BY deptno ORDER BY deptno",
        [(10, 1300, 1), (30, 5600, 4)]),
    "an offset subquery": (
        "SELECT AGG(emp_count) AS n, AGG(sum_sal) AS s FROM (SELECT * FROM scott_model.emp ORDER BY sal DESC, empno "
        "LIMIT 3 OFFSET 1) t", [(3, 8975)]),
    # METRIC defines a measure in a subquery.
    "a base measure": (BASE_MEASURE, CLERK_PAYROLL),
    "metric without as": ("WITH v AS (SELECT deptno, METRIC(SUM(sal)) payroll FROM scott_model.emp "
                          "WHERE job = 'CLERK') SELECT deptno, AGG(payroll) AS payroll FROM v GROUP BY deptno "
                          "ORDER BY deptno", CLERK_PAYROLL),
    # An ordinary aggregate reads a subquery's evaluated values.
    "an average of department payrolls": (
        "SELECT AVG(dept_sal) AS a FROM (SELECT deptno, AGG(sum_sal) AS dept_sal FROM scott_model.emp "
        "GROUP BY deptno) d", [(9675,)]),
    "a constant beside an aggregate over no rows": (
        "SELECT 'all' AS k, AGG(emp_count) AS n FROM scott_model.emp WHERE deptno = 40", [("all", 0)]),
    # DISTINCT and row limits apply to evaluated rows.
    "distinct over evaluated counts": (
        "SELECT DISTINCT n FROM (SELECT deptno, AGG(emp_count) AS n FROM scott_model.emp GROUP BY deptno) t "
        "ORDER BY n", [(3,), (5,), (6,)]),
    "the top departments": (
        "SELECT deptno, s FROM (SELECT deptno, AGG(sum_sal) AS s FROM scott_model.emp GROUP BY deptno "
        "ORDER BY s DESC LIMIT 2) t ORDER BY deptno", [(20, 10875), (30, 9400)]),
    "a limited cte of evaluated rows": (
        "WITH top AS (SELECT deptno, AGG(sum_sal) AS s FROM scott_model.emp GROUP BY deptno ORDER BY s DESC "
        "LIMIT 1 OFFSET 1) SELECT deptno, s FROM top", [(30, 9400)]),
    # AGG over a join counts each source row of its relation once.
    "a self-join counts each manager once": (
        "SELECT e.job, AGG(e.emp_count) AS emp_count, AGG(m.emp_count) AS managers, AGG(m.sum_sal) AS managers_sal "
        "FROM scott_model.emp AS e JOIN scott_model.emp AS m ON e.mgr = m.empno GROUP BY e.job ORDER BY e.job",
        [("ANALYST", 2, 1, 2975), ("CLERK", 4, 4, 11300), ("MANAGER", 3, 1, 5000), ("SALESMAN", 4, 1, 2850)]),
    "a one-side measure under fan-out, in having": (
        "SELECT e.job, AGG(d.dept_count) AS dept_count FROM scott_model.emp AS e JOIN scott_model.dept AS d "
        "ON e.deptno = d.deptno GROUP BY e.job HAVING AGG(d.dept_count) > 1 ORDER BY e.job",
        [("CLERK", 3), ("MANAGER", 3)]),
    "an ordinary aggregate counts the joined rows": (
        "SELECT SUM(m.sal) AS naive, AGG(m.sum_sal) AS m_sal FROM scott_model.emp AS e "
        "JOIN scott_model.emp AS m ON e.mgr = m.empno", [(43650, 19275)]),
    "a measure through a subquery operand": (
        "SELECT d.dname, AGG(t.payroll) AS payroll FROM scott_model.dept d LEFT JOIN (SELECT deptno, sum_sal AS payroll "
        "FROM scott_model.emp WHERE job = 'CLERK') t ON t.deptno = d.deptno GROUP BY d.dname ORDER BY d.dname",
        [("ACCOUNTING", 1300), ("OPERATIONS", None), ("RESEARCH", 1900), ("SALES", 950)]),
    "a derived measure over a join": (
        "WITH v AS (SELECT d.deptno, d.dname, METRIC(AGG(e.sum_sal) / AGG(d.dept_count)) AS sal_per_dept "
        "FROM scott_model.dept d LEFT JOIN scott_model.emp e ON e.deptno = d.deptno) "
        "SELECT dname, AGG(sal_per_dept) AS s FROM v GROUP BY dname ORDER BY dname",
        [("ACCOUNTING", 8750), ("OPERATIONS", None), ("RESEARCH", 10875), ("SALES", 9400)]),
}


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
@pytest.mark.parametrize("name", sorted(CASES))
async def test_measure_evaluation(scott: SlayerQueryEngine, backend: str, name: str, conformance: str) -> None:
    text, rows = CASES[name]
    assert_rows(await run(scott, text, conformance=conformance), rows, backend=backend, ordered="ORDER BY" in text)


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_an_ordinary_aggregate_over_the_joined_rows_is_warned(scott: SlayerQueryEngine,
                                                                    conformance: str) -> None:
    text = CASES["an ordinary aggregate counts the joined rows"][0]
    assert_one((await run(scott, text, conformance=conformance)).warnings, alias="m", texts=("SUM(m.sal)",))


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_a_derived_measure(scott: SlayerQueryEngine, conformance: str) -> None:
    response = await run(scott, "WITH v AS (SELECT deptno, METRIC(AGG(sum_sal) / AGG(emp_count)) AS avg_pay "
                                "FROM scott_model.emp) SELECT deptno, AGG(avg_pay) AS avg_pay FROM v GROUP BY deptno "
                                "ORDER BY deptno", conformance=conformance)
    assert [(r["deptno"], round(float(r["avg_pay"]), 2)) for r in response.data] == [
        (10, 2916.67), (20, 2175.0), (30, 1566.67)]


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_a_metric_definition_does_not_aggregate_its_subquery(scott: SlayerQueryEngine, backend: str,
                                                                    conformance: str) -> None:
    """The outer ``WHERE`` reads the subquery's rows: it is not grouped."""
    response = await run(scott, "WITH v AS (SELECT ename, deptno, METRIC(SUM(sal)) AS payroll FROM scott_model.emp) "
                                "SELECT AGG(payroll) AS p FROM v WHERE ename IN ('KING', 'FORD')",
                         conformance=conformance)
    assert_rows(response, [(8000,)], backend=backend)


@MODULE_LOOP
@pytest.mark.parametrize("pay", ["sal", "sal AS pay"], ids=["as itself", "aliased"])
async def test_a_metric_of_a_limited_subquery_reads_a_field_it_selects(scott: SlayerQueryEngine, backend: str,
                                                                      pay: str) -> None:
    """ADAMS, ALLEN and BLAKE."""
    response = await run(scott, f"WITH v AS (SELECT ename, {pay}, METRIC(SUM(sal)) AS payroll FROM scott_model.emp "
                                "ORDER BY ename LIMIT 3) SELECT AGG(payroll) AS p FROM v")
    assert_rows(response, [(5550,)], backend=backend)


def _deprecations(response: Any) -> list[Any]:
    return [w for w in response.warnings if "METRIC" in str(w)]


@MODULE_LOOP
async def test_to_measure_is_the_deprecated_spelling_of_metric(scott: SlayerQueryEngine, backend: str) -> None:
    response = await run(scott, TO_MEASURE)
    assert_rows(response, CLERK_PAYROLL, backend=backend)
    assert _deprecations(response)
    assert not _deprecations(await run(scott, BASE_MEASURE))


@MODULE_LOOP
async def test_a_derived_to_measure_still_runs_under_the_default(scott: SlayerQueryEngine) -> None:
    response = await run(scott, "WITH v AS (SELECT deptno, (AGG(sum_sal) / AGG(emp_count)) TO MEASURE AS avg_pay "
                                "FROM scott_model.emp) SELECT deptno, AGG(avg_pay) AS avg_pay FROM v GROUP BY deptno "
                                "ORDER BY deptno")
    assert [(r["deptno"], round(float(r["avg_pay"]), 2)) for r in response.data] == [
        (10, 2916.67), (20, 2175.0), (30, 1566.67)]
    assert _deprecations(response)


@MODULE_LOOP
async def test_to_measure_warns_once_however_often_its_subquery_is_lowered(scott: SlayerQueryEngine) -> None:
    rollup = TO_MEASURE.replace("GROUP BY deptno ORDER BY deptno", "GROUP BY ROLLUP (deptno)")
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        response = await run(scott, rollup)
    assert len(_deprecations(response)) == 1
    assert len([w for w in caught if issubclass(w.category, FutureWarning) and "METRIC" in str(w.message)]) == 1


BONUS = Table(schema_name="scott", name="bonus",
              columns=(("ename", "TEXT"), ("job", "TEXT"), ("sal", "DECIMAL"), ("comm", "DECIMAL")),
              rows=(("JONES", "MANAGER", 2975, 200), ("JONES", "MANAGER", 2975, 300), ("KING", "PRESIDENT", 5000, 1000),
                    ("SCOTT", "ANALYST", 3000, None)))


@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_a_row_limited_subquery_keeps_a_row_with_a_null_key_column(backend: Backend, tmp_path: Path,
                                                                         conformance: str) -> None:
    async with scott_engine(backend, tmp_path, tables=[BONUS]) as engine:
        response = await run(engine, "SELECT AGG(bonus_count) AS n FROM (SELECT * FROM bonus "
                                     "ORDER BY comm ASC NULLS FIRST LIMIT 2) t", conformance=conformance)
        assert_rows(response, [(2,)], backend=backend)


@MODULE_LOOP
async def test_an_unselected_measure_is_not_a_column(scott: SlayerQueryEngine) -> None:
    refusal = await refused(scott, "SELECT AGG(sum_sal) AS s FROM (SELECT deptno FROM scott_model.emp) t",
                            COLUMN_ERROR)
    assert refusal.name == "sum_sal"
    assert list(refusal.candidates) == ["deptno"]


# --------------------------------------------------------------------------- #
# Uses of a measure with no meaning are refused under every conformance
# --------------------------------------------------------------------------- #
#: Statement → (construct named, clause named).
REFUSALS = {
    "SELECT AGG(sal) FROM scott_model.emp": ("sal", "SELECT"),
    "SELECT AGG(sum_sal + sum_comm) FROM scott_model.emp": ("sum_sal + sum_comm", "SELECT"),
    "SELECT AGG(AGG(sum_sal)) FROM scott_model.emp": ("AGG(sum_sal)", "SELECT"),
    "SELECT deptno FROM scott_model.emp GROUP BY deptno HAVING AGG(deptno) > 1": ("deptno", "HAVING"),
    "WITH v AS (SELECT deptno, METRIC(sal) AS m FROM scott_model.emp) SELECT AGG(m) FROM v": ("sal", "SELECT"),
    "WITH v AS (SELECT deptno, METRIC(SUM(sal) + comm) AS m FROM scott_model.emp) SELECT AGG(m) FROM v": (
        "comm", "SELECT"),
    # METRIC out of place.
    "WITH v AS (SELECT deptno, METRIC(SUM(sal)) + 1 AS m FROM scott_model.emp) SELECT AGG(m) FROM v": (
        "METRIC(SUM(sal))", "SELECT"),
    "SELECT AGG(METRIC(SUM(sal))) FROM scott_model.emp": ("METRIC(SUM(sal))", "SELECT"),
    "WITH v AS (SELECT deptno, METRIC(SUM(sal) + METRIC(COUNT(*))) AS m FROM scott_model.emp) SELECT AGG(m) FROM v": (
        "METRIC(COUNT(*))", "SELECT"),
    "WITH v AS (SELECT deptno, METRIC(SUM(sal)) AS m FROM scott_model.emp GROUP BY deptno) SELECT AGG(m) FROM v": (
        "METRIC(SUM(sal))", "SELECT"),
    "WITH v AS (SELECT deptno, METRIC(METRIC(SUM(sal))) AS m FROM scott_model.emp) SELECT AGG(m) FROM v": (
        "METRIC", "SELECT"),
    "SELECT deptno FROM scott_model.emp GROUP BY sum_sal": ("sum_sal", "GROUP BY"),
    "SELECT deptno FROM scott_model.emp GROUP BY AGG(sum_sal)": ("AGG(sum_sal)", "GROUP BY"),
    "SELECT deptno FROM scott_model.emp GROUP BY deptno, COUNT(*)": ("COUNT(*)", "GROUP BY"),
    "SELECT deptno, AGG(sum_sal) FROM (SELECT DISTINCT deptno, sum_sal FROM scott_model.emp) t GROUP BY deptno": (
        "DISTINCT", "SELECT"),
}


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
@pytest.mark.parametrize("text", sorted(REFUSALS))
async def test_a_use_of_a_measure_with_no_meaning_is_refused(scott: SlayerQueryEngine, text: str,
                                                              conformance: str) -> None:
    construct, clause = REFUSALS[text]
    refusal = await refused(scott, text, MEASURE_ERROR, conformance=conformance)
    assert construct.lower() in refusal.construct.lower()
    assert refusal.clause == clause


# --------------------------------------------------------------------------- #
# FILTER on a measure: its definition filtered under slayer, refused under ossie
# Spec: lang/conformance › The default conformance accepts every native expression; ossie accepts Layer 2 only.
# --------------------------------------------------------------------------- #
CLERK_AVG_PAY = [(10, 1300), (20, 950), (30, 950)]
AVG_PAY = "WITH v AS (SELECT deptno, job, METRIC(AGG(sum_sal) / AGG(emp_count)) AS avg_pay FROM scott_model.emp) "
FILTERED_MEASURES = {
    "agg of a dataset measure": ("SELECT deptno, AGG(sum_sal) FILTER (WHERE job = 'CLERK') AS s FROM scott_model.emp "
                                 "GROUP BY deptno ORDER BY deptno", CLERK_PAYROLL),
    "agg of a dataset measure unaliased": ("SELECT deptno, AGG(sum_sal) FILTER (WHERE job = 'CLERK') "
                                           "FROM scott_model.emp GROUP BY deptno ORDER BY deptno", CLERK_PAYROLL),
    "a bare dataset measure": ("SELECT deptno, sum_sal FILTER (WHERE job = 'CLERK') AS s FROM scott_model.emp "
                               "GROUP BY deptno ORDER BY deptno", CLERK_PAYROLL),
    "an expression over measures": ("SELECT deptno, (AGG(sum_sal) / AGG(emp_count)) FILTER (WHERE job = 'CLERK') AS p "
                                    "FROM scott_model.emp GROUP BY deptno ORDER BY deptno", CLERK_AVG_PAY),
    "a measure a subquery defines": (AVG_PAY + "SELECT deptno, AGG(avg_pay) FILTER (WHERE job = 'CLERK') AS p FROM v "
                                               "GROUP BY deptno ORDER BY deptno", CLERK_AVG_PAY),
}


@MODULE_LOOP
@pytest.mark.parametrize("name", sorted(FILTERED_MEASURES))
async def test_filter_on_a_measure_filters_its_definition(scott: SlayerQueryEngine, backend: str, name: str) -> None:
    text, rows = FILTERED_MEASURES[name]
    response = await run(scott, text)
    assert [(r[0], round(float(r[1]), 2)) for r in result_rows(response)] == [(d, float(v)) for d, v in rows], (
        backend, response.sql)


@MODULE_LOOP
@pytest.mark.parametrize("name", sorted(FILTERED_MEASURES))
async def test_filter_on_a_measure_is_refused_under_ossie_l2(scott: SlayerQueryEngine, name: str) -> None:
    refusal = await refused(scott, FILTERED_MEASURES[name][0], OSSIE_L2_ERROR, conformance=OSSIE)
    named = ("filter", "sum_sal") if name == "a bare dataset measure" else ("filter",)  # R1 may name the bare measure
    assert any(n in refusal.construct.lower() for n in named), refusal.construct
    assert refusal.clause == "SELECT"


@MODULE_LOOP
@pytest.mark.parametrize("term", ["emp.sum_sal FILTER (WHERE emp.job = 'CLERK')",
                                  "AGG(emp.sum_sal) FILTER (WHERE emp.job = 'CLERK')"], ids=["bare", "agg"])
async def test_a_filtered_measure_round_trips_through_the_printer(scott: SlayerQueryEngine, term: str) -> None:
    query = {"population": "emp", "dimensions": ["emp.deptno"], "metrics": [{"metric": term, "alias": "s"}]}
    assert await round_trip_problem(scott, query) is None


@MODULE_LOOP
async def test_to_measure_over_a_non_aggregate_is_refused_under_the_default(scott: SlayerQueryEngine) -> None:
    refusal = await refused(scott, "WITH v AS (SELECT deptno, sal TO MEASURE AS m FROM scott_model.emp) "
                                   "SELECT AGG(m) FROM v", MEASURE_ERROR)
    assert "sal" in refusal.construct.lower()
    assert refusal.clause == "SELECT"


@MODULE_LOOP
async def test_agg_of_an_expression_suggests_agg_of_each_measure(scott: SlayerQueryEngine) -> None:
    refusal = await refused(scott, "SELECT AGG(sum_sal + sum_comm) FROM scott_model.emp", MEASURE_ERROR)
    assert "AGG(sum_sal) + AGG(sum_comm)" in refusal.hint


@MODULE_LOOP
async def test_distinct_over_an_unevaluated_measure_names_the_measure(scott: SlayerQueryEngine) -> None:
    refusal = await refused(scott, "SELECT deptno, AGG(sum_sal) FROM (SELECT DISTINCT deptno, sum_sal "
                                   "FROM scott_model.emp) t GROUP BY deptno", MEASURE_ERROR)
    assert "sum_sal" in str(refusal)


#: A dataset whose metric reads another dataset (a native one: a dataset-scoped Ossie metric cannot).
X_ORDERS = Table(name="x_orders", columns=(("id", "INT"), ("customer_id", "INT")), rows=((1, 1), (2, 1), (3, 2)))
X_CUSTOMERS = Table(name="x_customers", columns=(("customer_id", "INT"), ("region", "TEXT")),
                    rows=((1, "N"), (2, "S")))
CROSS = [
    SlayerDataset(name="x_customers", source="x_customers", data_source=QUERY_DS, fields=[
        DatasetField(name="customer_id", datatype=DataType.INTEGER),
        DatasetField(name="region", datatype=DataType.STRING)], primary_key=['customer_id']),
    SlayerDataset(name="x_orders", source="x_orders", data_source=QUERY_DS, fields=[
        DatasetField(name="id", datatype=DataType.INTEGER),
        DatasetField(name="customer_id", datatype=DataType.INTEGER)], primary_key=['id'],
        metrics=[DatasetMetric(name="regions", expression="count(DISTINCT x_customers.region)")],
        relationships=[DatasetRelationship(to="x_customers", from_columns=["customer_id"],
                                           to_columns=["customer_id"])]),
]


@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_a_row_limited_measure_reading_another_dataset(backend: Backend, tmp_path: Path,
                                                             conformance: str) -> None:
    """Orders 1 and 2 both belong to customer 1."""
    async with scott_engine(backend, tmp_path, tables=[X_ORDERS, X_CUSTOMERS], datasets=CROSS) as engine:
        assert_rows(await run(engine, "SELECT AGG(regions) AS r FROM x_orders"), [(2,)], backend=backend)
        response = await run(engine, "SELECT AGG(regions) AS r FROM (SELECT * FROM x_orders ORDER BY id LIMIT 2) t",
                             conformance=conformance)
        assert_rows(response, [(1,)], backend=backend)


def _xemp_datasets(backend: str) -> list[SlayerDataset]:
    """``xemp`` over scott's ``emp``, whose metric ``max_dname`` reads ``xdept`` over scott's ``dept``."""
    place = Placement(engine=backend)
    return [
        SlayerDataset(name="xdept", source=place.source("scott", "dept"), data_source=QUERY_DS, fields=[
            DatasetField(name="deptno", datatype=DataType.INTEGER),
            DatasetField(name="dname", datatype=DataType.STRING)], primary_key=['deptno']),
        SlayerDataset(name="xemp", source=place.source("scott", "emp"), data_source=QUERY_DS, fields=[
            DatasetField(name="empno", datatype=DataType.INTEGER),
            DatasetField(name="job", datatype=DataType.STRING), DatasetField(name="sal", datatype=DataType.DECIMAL),
            DatasetField(name="deptno", datatype=DataType.INTEGER)], primary_key=['empno'],
            metrics=[DatasetMetric(name="max_dname", expression="max(xdept.dname)")],
            relationships=[DatasetRelationship(to="xdept", from_columns=["deptno"], to_columns=["deptno"])]),
    ]


async def test_a_row_limited_subquery_whose_metric_reads_another_dataset(backend: Backend, tmp_path: Path) -> None:
    async with scott_engine(backend, tmp_path, datasets=_xemp_datasets(backend)) as engine:
        response = await run(engine, "SELECT deptno, AGG(max_dname) AS d FROM (SELECT * FROM xemp "
                                     "WHERE job IN ('CLERK', 'SALESMAN') ORDER BY sal DESC LIMIT 5) t "
                                     "GROUP BY deptno ORDER BY deptno")
        assert_rows(response, [(10, "ACCOUNTING"), (30, "SALES")], backend=backend)


# --------------------------------------------------------------------------- #
# AGG over a join, approximately
# --------------------------------------------------------------------------- #
@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_a_ratio_of_measures_from_two_relations_under_left_join(scott: SlayerQueryEngine,
                                                                      conformance: str) -> None:
    response = await run(scott, "SELECT AGG(d.dept_count) AS dept_count, AGG(e.emp_count) AS emp_count, "
                                "AGG(e.sum_sal) AS sum_sal, CAST(AGG(e.sum_sal) AS DOUBLE) / AGG(d.dept_count) "
                                "AS sal_per_dept FROM scott_model.dept AS d LEFT JOIN scott_model.emp AS e "
                                "ON e.deptno = d.deptno AND e.job = 'CLERK'", conformance=conformance)
    (row,) = result_rows(response)
    assert (row[0], row[1], float(row[2]), round(float(row[3]), 2)) == (4, 4, 4150.0, 1037.5)


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_a_measure_carried_through_a_subquery_operand_keeps_its_relation(scott: SlayerQueryEngine, backend: str,
                                                                              conformance: str) -> None:
    """``t``'s rows repeat department 30's clerk for each of its six employees; ``payroll`` counts him once."""
    response = await run(scott, "SELECT AGG(t.payroll) AS payroll, COUNT(*) AS n FROM scott_model.emp e "
                                "JOIN (SELECT deptno, sum_sal AS payroll FROM scott_model.emp WHERE job = 'CLERK' "
                                "AND deptno = 30) t ON t.deptno = e.deptno", conformance=conformance)
    assert_rows(response, [(950, 6)], backend=backend)


# --------------------------------------------------------------------------- #
# TO MEASURE under the slayer conformance
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_to_measure_reads_as_metric_with_a_deprecation(scott: SlayerQueryEngine, backend: str) -> None:
    text = BASE_METRIC.replace("METRIC(SUM(sal)) AS payroll", "SUM(sal) TO MEASURE AS payroll")
    with pytest.warns(Warning, match="METRIC") as caught:
        response = await run(scott, text)
    assert any("3.0" in str(w.message) for w in caught)
    assert_rows(response, [(10, 1300), (20, 1900), (30, 950)], backend=backend)


@MODULE_LOOP
async def test_to_measure_over_a_non_aggregate_is_refused(scott: SlayerQueryEngine) -> None:
    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        refusal = await refused(scott, "WITH v AS (SELECT deptno, sal TO MEASURE AS m FROM scott_model.emp) "
                                       "SELECT AGG(m) FROM v", MEASURE_ERROR)
    assert "sal" in refusal.construct.lower()


# --------------------------------------------------------------------------- #
# A measure in a join condition is refused under every conformance
# --------------------------------------------------------------------------- #
JOIN_KEY_REFUSALS = (
    "SELECT 1 AS x FROM scott_model.emp e JOIN scott_model.emp m ON e.sum_sal = m.sum_sal",
    "SELECT 1 AS x FROM scott_model.emp e JOIN scott_model.emp m ON AGG(e.sum_sal) > 0",
    "SELECT e.ename FROM scott_model.emp e JOIN (SELECT 1 AS sum_sal) t USING (sum_sal)",
    "SELECT e.ename FROM scott_model.emp e NATURAL JOIN (SELECT 1 AS sum_sal) t",
)


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
@pytest.mark.parametrize("text", JOIN_KEY_REFUSALS, ids=["a measure in on", "agg in on", "using", "natural"])
async def test_a_measure_as_a_join_key_is_refused(scott: SlayerQueryEngine, text: str, conformance: str) -> None:
    refusal = await refused(scott, text, MEASURE_ERROR, conformance=conformance)
    assert "sum_sal" in refusal.construct.lower()
    assert any(word in refusal.clause.upper() for word in ("ON", "USING", "JOIN")), refusal.clause
