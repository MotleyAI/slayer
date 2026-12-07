"""Spec: lang/query-results › raw and aggregated rows, subqueries, ordering, limits and SQL date semantics."""

from __future__ import annotations

import datetime

import pytest

from slayer.engine.query_engine import SlayerQueryEngine
from tests._slayer_sql_fixtures import (
    COLUMN_ERROR, CONFORMANCES, MODULE_LOOP, assert_rows, refused, run, scott_fixtures,
)

backend, scott = scott_fixtures()

#: Name → (statement, rows, ordered); each runs under both conformances.
CASES = {
    # A statement with no aggregation returns the relation's rows.
    "raw rows keep duplicates": ("SELECT deptno FROM scott_model.emp", [(10,)] * 3 + [(20,)] * 5 + [(30,)] * 6, False),
    "a computed column per row": ("SELECT deptno, sal * 2 AS dbl FROM scott_model.emp WHERE job = 'CLERK'",
                                  [(20, 1600), (20, 2200), (30, 1900), (10, 2600)], False),
    "distinct": ("SELECT DISTINCT deptno FROM scott_model.emp ORDER BY deptno", [(10,), (20,), (30,)], True),
    "distinct over two columns": ("SELECT DISTINCT deptno, job FROM scott_model.emp WHERE deptno = 10",
                                  [(10, "CLERK"), (10, "MANAGER"), (10, "PRESIDENT")], False),
    # An aggregated statement returns one row per group.
    "a grouping key that is not selected": ("SELECT AGG(emp_count) AS n FROM scott_model.emp GROUP BY job",
                                            [(4,), (4,), (3,), (2,), (1,)], False),
    "having without group by, false": ("SELECT AGG(sum_sal) AS s FROM scott_model.emp HAVING COUNT(*) > 100", [], False),
    "having without group by, true": ("SELECT AGG(sum_sal) AS s FROM scott_model.emp HAVING COUNT(*) > 1",
                                      [(29025,)], False),
    "having with no aggregate": ("SELECT deptno FROM scott_model.emp GROUP BY deptno HAVING deptno > 10 ORDER BY deptno",
                                 [(20,), (30,)], True),
    "an expression as grouping key": ("SELECT AGG(emp_count) AS n FROM scott_model.emp "
                                      "GROUP BY EXTRACT(YEAR FROM hiredate) ORDER BY n", [(1,), (1,), (2,), (10,)], True),
    "an ordinary aggregate alone": ("SELECT COUNT(*) AS n, MAX(sal) AS m FROM scott_model.emp", [(14, 5000)], False),
    "group by with no aggregate": ("SELECT job FROM scott_model.emp GROUP BY job ORDER BY job",
                                   [("ANALYST",), ("CLERK",), ("MANAGER",), ("PRESIDENT",), ("SALESMAN",)], True),
    # A subquery or CTE is the relation its statement returns.
    "an aggregated subquery under an aggregated statement": (
        "SELECT job, COUNT(*) AS n, SUM(total) AS t FROM (SELECT deptno, job, AGG(sum_sal) AS total "
        "FROM scott_model.emp GROUP BY deptno, job) x GROUP BY job ORDER BY job",
        [("ANALYST", 1, 6000), ("CLERK", 3, 4150), ("MANAGER", 3, 8275), ("PRESIDENT", 1, 5000),
         ("SALESMAN", 1, 5600)], True),
    "an expression of a grouping key": ("SELECT deptno, deptno + 1 AS n FROM scott_model.emp GROUP BY 1 ORDER BY 1",
                                        [(10, 11), (20, 21), (30, 31)], True),
    # A window over the grouped rows: an aggregate among its keys is a group aggregate.
    "a window over an aggregate": (
        "SELECT deptno, RANK() OVER (ORDER BY SUM(sal) DESC) AS r FROM scott_model.emp GROUP BY deptno ORDER BY deptno",
        [(10, 3), (20, 1), (30, 2)], True),
    "a window aggregate over an aggregate": (
        "SELECT deptno, SUM(SUM(sal)) OVER () AS t FROM scott_model.emp GROUP BY deptno ORDER BY deptno",
        [(10, 29025), (20, 29025), (30, 29025)], True),
    "a CTE's unaliased aggregate over an expression": (
        "WITH s AS (SELECT job, SUM(sal * 2) FROM scott_model.emp GROUP BY job) SELECT * FROM s ORDER BY job",
        [("ANALYST", 12000), ("CLERK", 8300), ("MANAGER", 16550), ("PRESIDENT", 10000), ("SALESMAN", 11200)], True),
    "an outer filter on a computed column": (
        "SELECT ename FROM (SELECT ename, sal * 2 AS dbl FROM scott_model.emp) t WHERE dbl > 5900 ORDER BY ename",
        [("FORD",), ("JONES",), ("KING",), ("SCOTT",)], True),
    "a window computed before the outer filter": (
        "SELECT ename, r FROM (SELECT ename, deptno, RANK() OVER (ORDER BY sal DESC) AS r FROM scott_model.emp) t "
        "WHERE deptno = 30 ORDER BY r, ename",
        [("BLAKE", 5), ("ALLEN", 7), ("TURNER", 8), ("MARTIN", 10), ("WARD", 10), ("JAMES", 13)], True),
    "an inner alias shadowing a field": (
        "SELECT job FROM (SELECT ename AS job, job AS title FROM scott_model.emp WHERE job = 'PRESIDENT') t",
        [("KING",)], False),
    "a cte read by a later cte": (
        "WITH a AS (SELECT deptno, job FROM scott_model.emp WHERE sal > 2000), b AS (SELECT deptno FROM a "
        "WHERE job = 'MANAGER') SELECT deptno FROM b", [(10,), (20,), (30,)], False),
    "a cte read by the statement past a later cte": (
        "WITH a AS (SELECT deptno, job FROM scott_model.emp WHERE sal > 2000), b AS (SELECT deptno FROM a "
        "WHERE job = 'MANAGER') SELECT a.deptno FROM a WHERE a.job = 'ANALYST'", [(20,), (20,)], False),
    "an inner order by without limit has no effect": (
        "SELECT deptno FROM (SELECT deptno FROM scott_model.dept ORDER BY deptno DESC) t",
        [(10,), (20,), (30,), (40,)], False),
    "an aggregated cte read twice in a chain": (
        "WITH d AS (SELECT deptno, AGG(emp_count) AS n FROM scott_model.emp GROUP BY deptno), "
        "big AS (SELECT deptno FROM d WHERE n > 3) SELECT deptno FROM big ORDER BY deptno", [(20,), (30,)], True),
    # Ordering, limit and offset follow SQL.
    "order by an unselected expression": ("SELECT ename FROM scott_model.emp ORDER BY sal DESC, ename LIMIT 3",
                                          [("KING",), ("FORD",), ("SCOTT",)], True),
    "order by an unselected measure": ("SELECT deptno FROM scott_model.emp GROUP BY deptno ORDER BY AGG(sum_sal) DESC",
                                       [(20,), (30,), (10,)], True),
    "limit and offset": ("SELECT job, AGG(sum_sal) AS s FROM scott_model.emp GROUP BY job ORDER BY s DESC "
                         "LIMIT 2 OFFSET 1", [("ANALYST", 6000), ("SALESMAN", 5600)], True),
    "limit all": ("SELECT deptno FROM scott_model.dept ORDER BY deptno LIMIT ALL",
                  [(10,), (20,), (30,), (40,)], True),
    "offset alone": ("SELECT deptno FROM scott_model.dept ORDER BY deptno OFFSET 3", [(40,)], True),
    "limit zero": ("SELECT deptno FROM scott_model.emp LIMIT 0", [], False),
    "limit zero in a subquery": ("SELECT deptno FROM (SELECT deptno FROM scott_model.emp LIMIT 0) t", [], False),
    "distinct over groups with an unselected key": (
        "SELECT DISTINCT AGG(emp_count) AS n FROM scott_model.emp GROUP BY job ORDER BY n", [(1,), (2,), (3,), (4,)],
        True),
    "order by an ordinal, descending": ("SELECT dname, deptno FROM scott_model.dept ORDER BY 2 DESC LIMIT 2",
                                        [("OPERATIONS", 40), ("SALES", 30)], True),
    # BETWEEN and date functions keep their SQL meaning.
    "between on a date": ("SELECT AGG(emp_count) AS n FROM scott_model.emp "
                          "WHERE hiredate BETWEEN DATE '1981-01-01' AND DATE '1981-12-31'", [(10,)], False),
    "between beside a time bucket trims no bucket": (
        "SELECT date_trunc('month', hiredate) AS m, AGG(emp_count) AS n FROM scott_model.emp "
        "WHERE hiredate BETWEEN DATE '1981-02-10' AND DATE '1981-02-28' GROUP BY 1",
        [(datetime.datetime(1981, 2, 1), 2)], False),
    "a time bucket and an extraction": (
        "SELECT date_trunc('year', hiredate) AS y, EXTRACT(YEAR FROM hiredate) AS n, AGG(emp_count) AS c "
        "FROM scott_model.emp GROUP BY ALL ORDER BY n",
        [(datetime.datetime(1980, 1, 1), 1980, 1), (datetime.datetime(1981, 1, 1), 1981, 10),
         (datetime.datetime(1982, 1, 1), 1982, 1), (datetime.datetime(1987, 1, 1), 1987, 2)], True),
    "a date-part function is an extraction": (
        "SELECT month(hiredate) AS m, AGG(emp_count) AS c FROM scott_model.emp WHERE year(hiredate) = 1981 "
        "GROUP BY 1 ORDER BY m LIMIT 2", [(1, 1), (2, 3)], True),
}


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
@pytest.mark.parametrize("name", sorted(CASES))
async def test_query_result(scott: SlayerQueryEngine, backend: str, name: str, conformance: str) -> None:
    text, rows, ordered = CASES[name]
    assert_rows(await run(scott, text, conformance=conformance), rows, backend=backend, ordered=ordered)


@MODULE_LOOP
async def test_an_ordering_key_need_not_be_selected(scott: SlayerQueryEngine) -> None:
    for text in ("SELECT ename FROM scott_model.emp ORDER BY sal DESC, ename LIMIT 3",
                 "SELECT deptno FROM scott_model.emp GROUP BY deptno ORDER BY AGG(sum_sal) DESC"):
        assert len((await run(scott, text)).columns) == 1


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_a_name_two_select_items_carry(scott: SlayerQueryEngine, backend: str, conformance: str) -> None:
    text = "SELECT deptno, sal AS deptno FROM scott_model.emp ORDER BY "
    refusal = await refused(scott, text + "deptno", COLUMN_ERROR, conformance=conformance)
    assert refusal.name == "deptno"
    response = await run(scott, text + "2 DESC LIMIT 2", conformance=conformance)
    assert_rows(response, [(10, 5000), (20, 3000)], backend=backend)


@MODULE_LOOP
async def test_a_cte_with_two_columns_of_one_name(scott: SlayerQueryEngine) -> None:
    cte = "WITH s AS (SELECT deptno, sal AS deptno FROM scott_model.emp) "
    assert len((await run(scott, cte + "SELECT 1 AS one FROM s")).data) == 14
    await refused(scott, cte + "SELECT s.deptno FROM s", COLUMN_ERROR)


NULL_ORDER = "SELECT deptno, AGG(sum_comm) AS c FROM scott_model.emp GROUP BY deptno ORDER BY "


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
@pytest.mark.parametrize(("order", "deptnos"), [
    ("c, deptno", [30, 10, 20]),
    ("c DESC, deptno", [10, 20, 30]),
    ("c DESC NULLS LAST, deptno", [30, 10, 20]),
    ("c ASC NULLS FIRST, deptno", [10, 20, 30]),
], ids=["asc default", "desc default", "desc nulls last", "asc nulls first"])
async def test_null_placement(scott: SlayerQueryEngine, order: str, deptnos: list[int], conformance: str) -> None:
    response = await run(scott, NULL_ORDER + order, conformance=conformance)
    assert [row["deptno"] for row in response.data] == deptnos



@MODULE_LOOP
async def test_nulls_default_places_nulls_as_the_native_default(scott: SlayerQueryEngine) -> None:
    deptnos = [row["deptno"] for row in (await run(scott, NULL_ORDER + "c DESC NULLS DEFAULT, deptno")).data]
    assert deptnos == [30, 10, 20]
