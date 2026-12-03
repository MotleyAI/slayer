"""Spec: lang/result-names › result columns follow the select list and are named by alias, reference or text."""

from __future__ import annotations

import pytest

from slayer.engine.query_engine import SlayerQueryEngine
from tests._slayer_sql_fixtures import CONFORMANCES, MODULE_LOOP, SLAYER, assert_rows, run, scott_fixtures

backend, scott = scott_fixtures()

#: Statement → its result columns, under both conformances.
NAMES = {
    "SELECT AGG(emp_count) AS n, deptno, AGG(sum_sal) AS s FROM scott_model.emp GROUP BY deptno": ["n", "deptno", "s"],
    "SELECT e.deptno, AGG(e.sum_sal), AGG(emp_count) AS headcount FROM scott_model.emp e GROUP BY e.deptno": [
        "deptno", "sum_sal", "headcount"],
    "SELECT deptno, AGG(sum_sal)  /  AGG(emp_count) FROM scott_model.emp GROUP BY deptno": [
        "deptno", "AGG(sum_sal) / AGG(emp_count)"],
    "SELECT deptno, AGG(sum_sal) /* payroll */ +\n  AGG(sum_comm) FROM scott_model.emp GROUP BY deptno": [
        "deptno", "AGG(sum_sal) + AGG(sum_comm)"],
    "SELECT deptno, deptno, sal AS DEPTNO FROM scott_model.emp": ["deptno", "deptno_1", "DEPTNO_2"],
    "SELECT deptno_1, deptno, deptno FROM (SELECT deptno, deptno AS deptno_1 FROM scott_model.emp) t": [
        "deptno_1", "deptno", "deptno_2"],
    "SELECT deptno AS x, job AS x_1, ename AS X FROM scott_model.emp": ["x", "x_1", "X_2"],
    "SELECT DeptNo AS DeptNo, Ename FROM scott_model.emp": ["DeptNo", "Ename"],
    'SELECT "deptno" AS "Dept No" FROM scott_model.emp': ["Dept No"],
}


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
@pytest.mark.parametrize("text", sorted(NAMES))
async def test_result_column_names(scott: SlayerQueryEngine, text: str, conformance: str) -> None:
    response = await run(scott, text, conformance=conformance)
    assert response.columns == NAMES[text]
    assert all(list(row) == NAMES[text] for row in response.data)


@MODULE_LOOP
async def test_column_metadata_is_keyed_by_result_name(scott: SlayerQueryEngine) -> None:
    response = await run(scott, "SELECT deptno, PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY sal) AS p "
                                "FROM scott_model.emp GROUP BY deptno")
    assert list(response.attributes.metrics) == ["p"]
    assert set(response.attributes.dimensions) <= set(response.columns)
    distinct = await run(scott, "SELECT DISTINCT PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY sal) AS p "
                                "FROM scott_model.emp GROUP BY job")
    assert list(distinct.attributes.metrics) == ["p"]
    assert not distinct.attributes.dimensions


@MODULE_LOOP
@pytest.mark.parametrize(("text", "columns"), [
    ("SELECT loc AS place, * FROM scott_model.dept", ["place", "deptno", "dname", "loc"]),
    ("SELECT d.*, d.deptno FROM scott_model.dept d", ["deptno", "dname", "loc", "deptno_1"]),
], ids=["star", "relation star"])
async def test_a_star_expands_in_place(scott: SlayerQueryEngine, text: str, columns: list[str]) -> None:
    assert (await run(scott, text, conformance=SLAYER)).columns == columns


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_a_subquery_column_is_read_by_its_name(scott: SlayerQueryEngine, backend: str, conformance: str) -> None:
    response = await run(scott, "SELECT hire_year FROM (SELECT EXTRACT(YEAR FROM hiredate) AS hire_year "
                                "FROM scott_model.emp) t GROUP BY hire_year ORDER BY hire_year",
                         conformance=conformance)
    assert_rows(response, [(1980,), (1981,), (1982,), (1987,)], backend=backend)


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_an_unaliased_subquery_column_is_read_by_its_generated_name(scott: SlayerQueryEngine, backend: str,
                                                                          conformance: str) -> None:
    response = await run(scott, 'SELECT "AGG(sum_sal) / AGG(emp_count)" AS r FROM (SELECT deptno, AGG(sum_sal) / '
                                "AGG(emp_count) FROM scott_model.emp GROUP BY deptno) t WHERE deptno = 20",
                         conformance=conformance)
    assert_rows(response, [(2175,)], backend=backend)
