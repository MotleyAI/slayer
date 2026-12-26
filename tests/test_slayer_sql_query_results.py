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
    "a window over the rows where keeps": (
        "SELECT deptno, SUM(sal) OVER (PARTITION BY deptno) AS t FROM scott_model.emp WHERE job = 'CLERK'",
        [(10, 1300), (20, 1900), (20, 1900), (30, 950)], False),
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


# --------------------------------------------------------------------------- #
# A statement over a join returns SQL's rows
# --------------------------------------------------------------------------- #
#: Name → (statement, rows, ordered); each runs under both conformances.
JOINED = {
    "a join reading only fields": (
        "SELECT emp.ename, dept.dname FROM scott_model.emp LEFT JOIN scott_model.dept ON emp.deptno = dept.deptno "
        "WHERE emp.sal > 2900 GROUP BY emp.ename, dept.dname ORDER BY emp.ename",
        [("FORD", "RESEARCH"), ("JONES", "RESEARCH"), ("KING", "ACCOUNTING"), ("SCOTT", "RESEARCH")], True),
    "on keeps what where removes, in on": (
        "SELECT AGG(d.dept_count) AS n FROM scott_model.dept d LEFT JOIN scott_model.emp e "
        "ON e.deptno = d.deptno AND e.job = 'CLERK'", [(4,)], False),
    "on keeps what where removes, in where": (
        "SELECT AGG(d.dept_count) AS n FROM scott_model.dept d LEFT JOIN scott_model.emp e "
        "ON e.deptno = d.deptno WHERE e.job = 'CLERK'", [(3,)], False),
    "raw joined rows keep duplicates": (
        "SELECT e.deptno FROM scott_model.emp e JOIN scott_model.emp m ON e.mgr = m.empno WHERE m.ename = 'BLAKE'",
        [(30,)] * 5, False),
    "a local subquery field named like an outer measure": (
        "SELECT e.ename, (SELECT sum_sal FROM (SELECT 1 AS sum_sal) t) AS n FROM scott_model.emp e "
        "JOIN scott_model.dept d ON e.deptno = d.deptno ORDER BY e.ename LIMIT 1", [("ADAMS", 1)], True),
}


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
@pytest.mark.parametrize("name", sorted(JOINED))
async def test_joined_query_result(scott: SlayerQueryEngine, backend: str, name: str, conformance: str) -> None:
    text, rows, ordered = JOINED[name]
    assert_rows(await run(scott, text, conformance=conformance), rows, backend=backend, ordered=ordered)


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_raw_joined_rows(scott: SlayerQueryEngine, conformance: str) -> None:
    """The 13 matched pairs and the 8 employees who manage nobody, each with a NULL ``ename``."""
    response = await run(scott, "SELECT e.ename, m.ename AS manager FROM scott_model.emp e "
                                "RIGHT JOIN scott_model.emp m ON e.mgr = m.empno", conformance=conformance)
    assert response.columns == ["ename", "manager"]
    rows = [(r["ename"], r["manager"]) for r in response.data]
    assert len(rows) == 21
    unmatched = sorted(manager for ename, manager in rows if ename is None)
    assert unmatched == ["ADAMS", "ALLEN", "JAMES", "MARTIN", "MILLER", "SMITH", "TURNER", "WARD"]


@MODULE_LOOP
@pytest.mark.parametrize(("kind", "count"), [("JOIN", 13), ("LEFT JOIN", 14), ("RIGHT JOIN", 21),
                                             ("FULL JOIN", 22), ("CROSS JOIN", 196)])
async def test_each_join_type_returns_sqls_rows(scott: SlayerQueryEngine, kind: str, count: int) -> None:
    on = "" if kind == "CROSS JOIN" else " ON e.mgr = m.empno"
    response = await run(scott, f"SELECT e.ename, m.ename AS manager FROM scott_model.emp e {kind} "
                                f"scott_model.emp m{on}")
    assert len(response.data) == count


# --------------------------------------------------------------------------- #
# A correlated subquery of any correlation is evaluated
# --------------------------------------------------------------------------- #
DEPT10 = "FROM scott_model.emp e WHERE e.deptno = 10 ORDER BY e.ename"
#: Name → (statement, rows); each ordered, each under both conformances.
CORRELATED = {
    "an inequality, a row matching nothing": (
        "SELECT e.ename, (SELECT AGG(x.emp_count) FROM scott_model.emp x WHERE x.hiredate < e.hiredate) AS earlier "
        "FROM scott_model.emp e WHERE e.deptno = 20 ORDER BY e.ename",
        [("ADAMS", 13), ("FORD", 9), ("JONES", 2), ("SCOTT", 12), ("SMITH", 0)]),
    "a correlation inside or, a null outer value": (
        "SELECT e.ename, (SELECT AGG(x.emp_count) FROM scott_model.emp x WHERE x.mgr = e.empno OR x.empno = e.mgr) "
        f"AS linked {DEPT10}", [("CLARK", 2), ("KING", 3), ("MILLER", 1)]),
    "an outer expression": (
        "SELECT d.deptno, (SELECT AGG(x.emp_count) FROM scott_model.emp x WHERE x.deptno = d.deptno + 10) "
        "AS next_dept FROM scott_model.dept d ORDER BY d.deptno", [(10, 5), (20, 6), (30, 0), (40, 0)]),
    "an outer reference in the select list": (
        "SELECT e.ename, (SELECT AGG(x.sum_sal) - e.sal FROM scott_model.emp x WHERE x.deptno = e.deptno) "
        f"AS others {DEPT10}", [("CLARK", 6300), ("KING", 3750), ("MILLER", 7450)]),
    "a correlation inside not": (
        "SELECT e.ename, (SELECT AGG(x.emp_count) FROM scott_model.emp x WHERE NOT (x.deptno = e.deptno)) "
        f"AS others {DEPT10}", [("CLARK", 11), ("KING", 11), ("MILLER", 11)]),
    "an outer reference in group by": (
        "SELECT e.ename, (SELECT AGG(x.emp_count) FROM scott_model.emp x WHERE x.job = e.job GROUP BY e.deptno) "
        f"AS n {DEPT10}", [("CLARK", 3), ("KING", 1), ("MILLER", 4)]),
    "an outer reference in having": (
        "SELECT e.ename, (SELECT AGG(x.emp_count) FROM scott_model.emp x WHERE x.deptno = e.deptno "
        f"HAVING AGG(x.sum_sal) > e.sal * 3) AS n {DEPT10}", [("CLARK", 3), ("KING", None), ("MILLER", 3)]),
    "an outer reference in order by": (
        "SELECT d.deptno, (SELECT x.ename FROM scott_model.emp x WHERE x.deptno = d.deptno "
        "ORDER BY ABS(x.sal - d.deptno * 100), x.ename LIMIT 1) AS closest FROM scott_model.dept d ORDER BY d.deptno",
        [(10, "MILLER"), (20, "ADAMS"), (30, "BLAKE"), (40, None)]),
    "a reference two levels out": (
        "SELECT d.dname, (SELECT AGG(e.emp_count) FROM scott_model.emp e WHERE e.deptno = d.deptno AND EXISTS "
        "(SELECT 1 FROM scott_model.emp x WHERE x.mgr = e.empno AND x.deptno <> d.deptno)) AS n "
        "FROM scott_model.dept d ORDER BY d.dname", [("ACCOUNTING", 1), ("OPERATIONS", 0), ("RESEARCH", 0), ("SALES", 0)]),
    "exists with an inequality": (
        "SELECT AGG(e.emp_count) AS n FROM scott_model.emp e WHERE EXISTS "
        "(SELECT 1 FROM scott_model.emp x WHERE x.sal > e.sal * 2)", [(9,)]),
    "in with an inequality": (
        "SELECT AGG(e.emp_count) AS n FROM scott_model.emp e WHERE e.deptno IN "
        "(SELECT x.deptno FROM scott_model.emp x WHERE x.sal > e.sal)", [(10,)]),
    "a row-valued not in": (
        "SELECT AGG(e.emp_count) AS n FROM scott_model.emp e WHERE (e.mgr, e.deptno) NOT IN "
        "(SELECT x.empno, x.deptno FROM scott_model.emp x WHERE x.job = 'MANAGER')", [(5,)]),
    "a row-valued in under or": (
        "SELECT AGG(e.emp_count) AS n FROM scott_model.emp e WHERE e.sal > 4000 OR (e.mgr, e.deptno) IN "
        "(SELECT x.empno, x.deptno FROM scott_model.emp x WHERE x.job = 'MANAGER')", [(9,)]),
}


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
@pytest.mark.parametrize("name", sorted(CORRELATED))
async def test_a_correlated_subquery(scott: SlayerQueryEngine, backend: str, name: str, conformance: str) -> None:
    text, rows = CORRELATED[name]
    assert_rows(await run(scott, text, conformance=conformance), rows, backend=backend)


# --------------------------------------------------------------------------- #
# A window over aggregates reads the statement's final groups
# --------------------------------------------------------------------------- #
#: Name → (statement, rows); each ordered.
FINAL_GROUPS = {
    "a window over the groups having keeps": (
        "SELECT deptno, AGG(sum_sal) AS s, RANK() OVER (ORDER BY AGG(sum_sal) DESC) AS r FROM scott_model.emp "
        "GROUP BY deptno HAVING AGG(sum_sal) < 10000 ORDER BY deptno", [(10, 8750, 2), (30, 9400, 1)]),
    "a window ordering the groups having keeps": (
        "SELECT deptno FROM scott_model.emp GROUP BY deptno HAVING AGG(sum_sal) < 10000 "
        "ORDER BY RANK() OVER (ORDER BY AGG(sum_sal) DESC) LIMIT 1", [(30,)]),
    "a window in having ranks every group": (
        "SELECT deptno FROM scott_model.emp GROUP BY deptno HAVING AGG(sum_sal) < 10000 "
        "AND RANK() OVER (ORDER BY AGG(sum_sal) DESC) = 2 ORDER BY deptno", [(30,)]),
    "a window over every grouping set's rows": (
        "SELECT deptno, AGG(sum_sal) AS s, RANK() OVER (ORDER BY AGG(sum_sal) DESC) AS r FROM scott_model.emp "
        "GROUP BY ROLLUP (deptno) ORDER BY deptno NULLS LAST",
        [(10, 8750, 4), (20, 10875, 2), (30, 9400, 3), (None, 29025, 1)]),
    "qualify over every grouping set's rows": (
        "SELECT deptno, AGG(sum_sal) AS s FROM scott_model.emp GROUP BY ROLLUP (deptno) "
        "QUALIFY RANK() OVER (ORDER BY AGG(sum_sal) DESC) <= 2 ORDER BY deptno NULLS LAST",
        [(20, 10875), (None, 29025)]),
    "a window over grouping sets with having and a limit": (
        "SELECT deptno, RANK() OVER (ORDER BY AGG(sum_sal) DESC) AS r FROM scott_model.emp "
        "GROUP BY ROLLUP (deptno) HAVING AGG(sum_sal) > 9000 ORDER BY r LIMIT 2", [(None, 1), (20, 2)]),
    "qualify over grouping sets with having": (
        "SELECT deptno FROM scott_model.emp GROUP BY ROLLUP (deptno) HAVING AGG(sum_sal) < 20000 "
        "QUALIFY RANK() OVER (ORDER BY AGG(sum_sal)) = 1", [(10,)]),
    "distinct over a window of the final groups": (
        "SELECT DISTINCT COUNT(*) OVER () AS n FROM scott_model.emp GROUP BY deptno HAVING AGG(sum_sal) < 10000",
        [(2,)]),
}


@MODULE_LOOP
@pytest.mark.parametrize("name", sorted(FINAL_GROUPS))
async def test_a_window_reads_the_final_groups(scott: SlayerQueryEngine, backend: str, name: str) -> None:
    text, rows = FINAL_GROUPS[name]
    assert_rows(await run(scott, text), rows, backend=backend)
