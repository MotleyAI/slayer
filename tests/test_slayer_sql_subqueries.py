"""Spec: lang/subqueries › scalar, EXISTS, IN, NOT IN and quantified subqueries, correlated or not."""

from __future__ import annotations

import re
from typing import Any

import pytest

from slayer.core.errors import OssieL2RefusalError, PositionTypingError
from slayer.engine.query_engine import SlayerQueryEngine
from tests._slayer_sql_fixtures import (
    CARDINALITY_ERROR, CONFORMANCES, MODULE_LOOP, OSSIE, SLAYER, SUBQUERY_ERROR, assert_rows, error,
    refused, run, scott_fixtures, seal_database,
)

backend, scott = scott_fixtures()

A11 = ("SELECT deptno, AGG(emp_count) AS emp_count FROM scott_model.emp WHERE sal > (SELECT AGG(avg_sal) "
       "FROM scott_model.emp) GROUP BY deptno ORDER BY deptno")
A14 = ("SELECT deptno, AGG(emp_count) AS emp_count FROM scott_model.emp AS e WHERE sal > (SELECT AGG(avg_sal) "
       "FROM scott_model.emp AS x WHERE x.deptno = e.deptno) GROUP BY deptno ORDER BY deptno")
AVG_SAL = "(SELECT AGG(avg_sal) FROM scott_model.emp)"
BAND = f"CASE WHEN sal > {AVG_SAL} THEN 'high' ELSE 'low' END"
TOTAL = "(SELECT SUM(sal) FROM scott_model.emp)"
SHARES = [(10, 0.3015), (20, 0.3747), (30, 0.3239)]


def _rounded(response: Any, places: int = 2) -> list[tuple[Any, ...]]:
    return [tuple(round(float(v), places) if isinstance(v, (int, float)) or hasattr(v, "as_tuple") else v
                  for v in (row[c] for c in response.columns)) for row in response.data]


# --------------------------------------------------------------------------- #
# A subquery is accepted in every expression position
# --------------------------------------------------------------------------- #
#: Name → (statement, rows); each runs under every conformance.
ACCEPTED = {
    "a11 agg in an uncorrelated subquery in where": (A11, [(10, 2), (20, 3), (30, 1)]),
    "the enclosing where does not reach the subquery": (
        "SELECT deptno, AGG(emp_count) AS n FROM scott_model.emp WHERE job <> 'PRESIDENT' AND sal > "
        "(SELECT AGG(avg_sal) FROM scott_model.emp WHERE job = 'CLERK') GROUP BY deptno ORDER BY deptno",
        [(10, 2), (20, 4), (30, 5)]),
    "a subquery in where does not aggregate the statement": (
        f"SELECT ename FROM scott_model.emp WHERE sal > {AVG_SAL} ORDER BY ename",
        [("BLAKE",), ("CLARK",), ("FORD",), ("JONES",), ("KING",), ("SCOTT",)]),
    "group by": (
        f"SELECT {BAND} AS band, AGG(emp_count) AS n FROM scott_model.emp GROUP BY {BAND} ORDER BY band",
        [("high", 6), ("low", 8)]),
    "having": (
        "SELECT deptno, AGG(emp_count) AS n FROM scott_model.emp GROUP BY deptno "
        "HAVING AGG(sum_sal) > (SELECT AGG(sum_sal) FROM scott_model.emp) / 3 ORDER BY deptno", [(20, 5)]),
    "having correlated to a group key": (
        "SELECT deptno, AGG(emp_count) AS n FROM scott_model.emp e WHERE job <> 'CLERK' GROUP BY deptno "
        "HAVING AGG(sum_sal) > (SELECT AGG(sum_sal) FROM scott_model.emp x WHERE x.deptno = e.deptno) * 0.85 "
        "ORDER BY deptno", [(10, 2), (30, 5)]),
    "order by": (
        f"SELECT ename FROM scott_model.emp WHERE deptno = 10 ORDER BY ABS(sal - {AVG_SAL}), ename",
        [("CLARK",), ("MILLER",), ("KING",)]),
    "correlated order by": (
        "SELECT dname FROM scott_model.dept d ORDER BY (SELECT AGG(emp_count) FROM scott_model.emp e "
        "WHERE e.deptno = d.deptno) DESC, dname", [("SALES",), ("RESEARCH",), ("ACCOUNTING",), ("OPERATIONS",)]),
    "nested in a subquery": (
        "SELECT ename FROM scott_model.emp WHERE sal > (SELECT AGG(avg_sal) FROM scott_model.emp "
        f"WHERE sal > {AVG_SAL}) ORDER BY ename", [("KING",)]),
    "correlated inside a correlated subquery": (
        "SELECT dname FROM scott_model.dept d WHERE EXISTS (SELECT 1 FROM scott_model.emp e WHERE e.deptno = d.deptno "
        "AND e.sal > (SELECT AGG(avg_sal) FROM scott_model.emp x WHERE x.job = e.job)) ORDER BY dname",
        [("ACCOUNTING",), ("RESEARCH",), ("SALES",)]),
}


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
@pytest.mark.parametrize("name", sorted(ACCEPTED))
async def test_a_subquery_in_each_position(scott: SlayerQueryEngine, backend: str, name: str,
                                           conformance: str) -> None:
    text, rows = ACCEPTED[name]
    assert_rows(await run(scott, text, conformance=conformance), rows, backend=backend)


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_a_scalar_subquery_in_a_raw_row_select_list(scott: SlayerQueryEngine, conformance: str) -> None:
    response = await run(scott, f"SELECT ename, sal - {AVG_SAL} AS diff FROM scott_model.emp WHERE deptno = 10 "
                                "ORDER BY ename", conformance=conformance)
    assert response.columns == ["ename", "diff"]
    assert _rounded(response) == [("CLARK", 376.79), ("KING", 2926.79), ("MILLER", -773.21)]


# --------------------------------------------------------------------------- #
# An uncorrelated scalar subquery is a constant in an aggregated statement
# --------------------------------------------------------------------------- #
#: Name → (statement, rows to four places); each runs under every conformance.
AGGREGATED = {
    "a share of an uncorrelated total": (
        f"SELECT deptno, SUM(sal) / {TOTAL} AS share FROM scott_model.emp GROUP BY 1 ORDER BY 1", SHARES),
    "the share with agg measures": (
        "SELECT deptno, AGG(sum_sal) / (SELECT AGG(sum_sal) FROM scott_model.emp) AS share FROM scott_model.emp "
        "GROUP BY 1 ORDER BY 1", SHARES),
    "the share of a filtered total": (
        "SELECT deptno, SUM(sal) / (SELECT SUM(sal) FROM scott_model.emp WHERE job <> 'CLERK') AS share "
        "FROM scott_model.emp GROUP BY 1 ORDER BY 1", [(10, 0.3518), (20, 0.4372), (30, 0.3779)]),
    "an unaggregated subquery": (
        "SELECT deptno, SUM(sal) / (SELECT sal FROM scott_model.emp WHERE empno = 7839) AS share "
        "FROM scott_model.emp GROUP BY 1 ORDER BY 1", [(10, 1.75), (20, 2.175), (30, 1.88)]),
    "combined with an aggregate in order by": (
        f"SELECT deptno, SUM(sal) AS x FROM scott_model.emp GROUP BY 1 ORDER BY SUM(sal) / {TOTAL} DESC",
        [(20, 10875), (30, 9400), (10, 8750)]),
    "a share with no group by": (f"SELECT SUM(sal) / {TOTAL} AS share FROM scott_model.emp", [(1,)]),
    "beside an aggregate over no rows": (
        f"SELECT {TOTAL} AS t, COUNT(*) AS n FROM scott_model.emp WHERE deptno = 99", [(29025, 0)]),
    "beside an aggregate over no groups": (
        f"SELECT deptno, {TOTAL} AS t, COUNT(*) AS n FROM scott_model.emp WHERE deptno = 99 GROUP BY deptno", []),
    "a share over a joined relation": (
        f"SELECT d.dname, SUM(e.sal) / {TOTAL} AS share FROM scott_model.emp e JOIN scott_model.dept d "
        "ON e.deptno = d.deptno GROUP BY 1 ORDER BY 1",
        [("ACCOUNTING", 0.3015), ("RESEARCH", 0.3747), ("SALES", 0.3239)]),
    "a window's partition key": (
        f"SELECT deptno, RANK() OVER (PARTITION BY {TOTAL} ORDER BY SUM(sal) DESC) AS r FROM scott_model.emp "
        "GROUP BY deptno ORDER BY deptno", [(10, 3), (20, 1), (30, 2)]),
    "under distinct over a hidden grouping key": (
        f"SELECT DISTINCT job, {TOTAL} AS t FROM scott_model.emp GROUP BY deptno, job ORDER BY job",
        [(j, 29025) for j in ("ANALYST", "CLERK", "MANAGER", "PRESIDENT", "SALESMAN")]),
    "in a grouping-sets statement": (
        f"SELECT deptno, job, {TOTAL} AS t, COUNT(*) AS n FROM scott_model.emp "
        "GROUP BY GROUPING SETS ((deptno), (job)) ORDER BY deptno, job",
        [(10, None, 29025, 3), (20, None, 29025, 5), (30, None, 29025, 6), (None, "ANALYST", 29025, 2),
         (None, "CLERK", 29025, 4), (None, "MANAGER", 29025, 3), (None, "PRESIDENT", 29025, 1),
         (None, "SALESMAN", 29025, 4)]),
}


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
@pytest.mark.parametrize("name", sorted(AGGREGATED))
async def test_an_uncorrelated_subquery_in_an_aggregated_statement(scott: SlayerQueryEngine, name: str,
                                                                   conformance: str) -> None:
    text, rows = AGGREGATED[name]
    assert _rounded(await run(scott, text, conformance=conformance), places=4) == rows


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
@pytest.mark.parametrize("text", [
    "SELECT deptno, SUM(sal) / (SELECT sal FROM scott_model.emp) AS x FROM scott_model.emp GROUP BY deptno",
    "SELECT deptno, SUM(sal) AS x FROM scott_model.emp GROUP BY deptno HAVING SUM(sal) > (SELECT sal FROM scott_model.emp)",
    "SELECT deptno, SUM(sal) AS x FROM scott_model.emp GROUP BY deptno ORDER BY SUM(sal) / (SELECT sal FROM scott_model.emp)",
], ids=["select", "having", "order by"])
async def test_more_than_one_row_fails_in_an_aggregated_statement(scott: SlayerQueryEngine, text: str,
                                                                  conformance: str) -> None:
    with pytest.raises(error(CARDINALITY_ERROR)) as raised:
        await run(scott, text, conformance=conformance)
    assert "sal" in getattr(raised.value, "construct")


# --------------------------------------------------------------------------- #
# A subquery correlated on grouping keys in an aggregated statement
# --------------------------------------------------------------------------- #
DEPT_TOTAL = "(SELECT SUM(sal) FROM scott_model.emp x WHERE x.deptno = e.deptno)"
DEPT_COUNT = "(SELECT COUNT(*) FROM scott_model.emp x WHERE x.deptno = e.deptno)"
JOB_TOTAL = "(SELECT SUM(sal) FROM scott_model.emp x WHERE x.job = e.job)"
_DEPT_SALS = "(SELECT sal FROM scott_model.emp x WHERE x.deptno = e.deptno)"
ONES = [(10, 1.0), (20, 1.0), (30, 1.0)]
#: Name → (statement, rows); each runs under every conformance.
GROUP_CORRELATED = {
    "a share by name": (
        f"SELECT deptno, SUM(sal) / {DEPT_TOTAL} AS share FROM scott_model.emp e GROUP BY deptno ORDER BY deptno",
        ONES),
    "a share by ordinal": (
        f"SELECT deptno, SUM(sal) / {DEPT_TOTAL} AS share FROM scott_model.emp e GROUP BY 1 ORDER BY 1", ONES),
    "a share by qualified name": (
        f"SELECT e.deptno, SUM(sal) / {DEPT_TOTAL} AS share FROM scott_model.emp e GROUP BY e.deptno "
        "ORDER BY e.deptno", ONES),
    "a bare item": (
        f"SELECT deptno, {DEPT_TOTAL} AS t FROM scott_model.emp e GROUP BY deptno ORDER BY deptno",
        [(10, 8750), (20, 10875), (30, 9400)]),
    "an exists item": (
        "SELECT deptno, EXISTS (SELECT 1 FROM scott_model.emp x WHERE x.deptno = e.deptno AND x.job = 'PRESIDENT') "
        "AS p FROM scott_model.emp e GROUP BY deptno ORDER BY deptno", [(10, True), (20, False), (30, False)]),
    "an in item": (
        "SELECT deptno, 'MANAGER' IN (SELECT job FROM scott_model.emp x WHERE x.deptno = e.deptno) AS m "
        "FROM scott_model.emp e GROUP BY deptno ORDER BY deptno", [(10, True), (20, True), (30, True)]),
    "a not in item": (
        "SELECT deptno, 'ANALYST' NOT IN (SELECT job FROM scott_model.emp x WHERE x.deptno = e.deptno) AS a "
        "FROM scott_model.emp e GROUP BY deptno ORDER BY deptno", [(10, True), (20, False), (30, True)]),
    "an all item": (
        f"SELECT deptno, 5000 > ALL {_DEPT_SALS} AS a FROM scott_model.emp e GROUP BY deptno ORDER BY deptno",
        [(10, False), (20, True), (30, True)]),
    "an any item": (
        f"SELECT deptno, 3000 = ANY {_DEPT_SALS} AS a FROM scott_model.emp e GROUP BY deptno ORDER BY deptno",
        [(10, False), (20, True), (30, False)]),
    "no inner row in a group": (
        "SELECT deptno, SUM(sal) / (SELECT SUM(sal) FROM scott_model.emp x WHERE x.deptno = e.deptno "
        "AND x.job = 'PRESIDENT') AS r FROM scott_model.emp e GROUP BY deptno ORDER BY deptno",
        [(10, 1.75), (20, None), (30, None)]),
    "an unaggregated lookup beside an aggregate": (
        "SELECT deptno, LENGTH((SELECT dname FROM scott_model.dept d WHERE d.deptno = e.deptno)) * COUNT(*) AS x "
        "FROM scott_model.emp e GROUP BY deptno ORDER BY deptno", [(10, 30), (20, 40), (30, 30)]),
    "orders the groups": (
        "SELECT deptno, SUM(sal) AS s FROM scott_model.emp e GROUP BY deptno ORDER BY SUM(sal) / "
        "(SELECT COUNT(*) FROM scott_model.emp x WHERE x.deptno = e.deptno)",
        [(30, 9400), (20, 10875), (10, 8750)]),
}


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
@pytest.mark.parametrize("name", sorted(GROUP_CORRELATED))
async def test_a_subquery_correlated_on_a_grouping_key(scott: SlayerQueryEngine, backend: str, name: str,
                                                       conformance: str) -> None:
    text, rows = GROUP_CORRELATED[name]
    assert_rows(await run(scott, text, conformance=conformance), rows, backend=backend)


#: Name → (statement, rows); ``ROLLUP``'s grand total groups no correlation column.
GRAND_TOTALS = {
    "a bare item": (
        f"SELECT deptno, {DEPT_TOTAL} AS t, COUNT(*) AS n FROM scott_model.emp e GROUP BY ROLLUP(deptno) "
        "ORDER BY deptno NULLS LAST", [(10, 8750, 3), (20, 10875, 5), (30, 9400, 6), (None, None, 14)]),
    "a share": (
        f"SELECT deptno, SUM(sal) / {DEPT_TOTAL} AS share FROM scott_model.emp e GROUP BY ROLLUP(deptno) "
        "ORDER BY deptno NULLS LAST", [*ONES, (None, None)]),
    "having": (
        f"SELECT deptno, COUNT(*) AS n FROM scott_model.emp e GROUP BY ROLLUP(deptno) "
        f"HAVING SUM(sal) / {DEPT_TOTAL} = 1 ORDER BY deptno NULLS LAST", [(10, 3), (20, 5), (30, 6)]),
    # ``WHERE`` filters rows before grouping: its subquery reads each row's own key in every branch.
    "where": (
        "SELECT deptno, COUNT(*) AS n FROM scott_model.emp e WHERE EXISTS (SELECT 1 FROM scott_model.emp x "
        "WHERE x.deptno = e.deptno) GROUP BY ROLLUP(deptno) ORDER BY deptno NULLS LAST",
        [(10, 3), (20, 5), (30, 6), (None, 14)]),
    "where and select": (
        f"SELECT deptno, {DEPT_COUNT} AS c, COUNT(*) AS n FROM scott_model.emp e WHERE {DEPT_COUNT} > 3 "
        "GROUP BY ROLLUP(deptno) ORDER BY deptno NULLS LAST", [(20, 5, 5), (30, 6, 6), (None, 0, 11)]),
}


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
@pytest.mark.parametrize("name", sorted(GRAND_TOTALS))
async def test_a_correlated_subquery_in_a_grand_total_reads_no_inner_row(scott: SlayerQueryEngine, backend: str,
                                                                         name: str, conformance: str) -> None:
    text, rows = GRAND_TOTALS[name]
    assert_rows(await run(scott, text, conformance=conformance), rows, backend=backend)


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
@pytest.mark.parametrize("text", [
    f"SELECT deptno, SUM(sal) / {_DEPT_SALS} AS x FROM scott_model.emp e GROUP BY deptno",
    f"SELECT deptno, SUM(sal) AS x FROM scott_model.emp e GROUP BY deptno HAVING SUM(sal) > {_DEPT_SALS}",
    f"SELECT deptno, SUM(sal) AS x FROM scott_model.emp e GROUP BY deptno ORDER BY SUM(sal) / {_DEPT_SALS}",
], ids=["select", "having", "order by"])
async def test_a_correlated_lookup_of_several_rows_per_group_fails(scott: SlayerQueryEngine, text: str,
                                                                    conformance: str) -> None:
    with pytest.raises(error(CARDINALITY_ERROR)) as raised:
        await run(scott, text, conformance=conformance)
    assert "sal" in getattr(raised.value, "construct")


#: A generated relation, stage or column name.
_GENERATED = re.compile(r"sql_rel_|sql_stage_|(?<![A-Za-z0-9])_\d+")


@MODULE_LOOP
@pytest.mark.parametrize(("conformance", "refusal"), [(SLAYER, PositionTypingError), (OSSIE, OssieL2RefusalError)])
@pytest.mark.parametrize("text", [
    f"SELECT deptno, SUM(sal) / {JOB_TOTAL} AS r FROM scott_model.emp e GROUP BY deptno",
    "SELECT deptno, SUM(sal) / (SELECT SUM(sal) FROM scott_model.emp x WHERE x.deptno = e.deptno "
    "AND x.job = e.job) AS r FROM scott_model.emp e GROUP BY deptno",
    f"SELECT deptno, SUM(sal) / {DEPT_TOTAL} AS a, SUM(sal) / {JOB_TOTAL} AS b FROM scott_model.emp e "
    "GROUP BY deptno",
], ids=["off-key", "a key and an off-key", "two subqueries"])
async def test_a_correlation_off_the_grouping_keys_is_refused_by_its_written_name(
        scott: SlayerQueryEngine, text: str, conformance: str, refusal: type[Exception]) -> None:
    with pytest.MonkeyPatch.context() as patch:
        seal_database(patch)
        with pytest.raises(refusal) as raised:
            await run(scott, text, conformance=conformance)
    message = str(raised.value)
    assert "e.job" in message
    assert "e.deptno" not in message
    assert not _GENERATED.search(message), message


# --------------------------------------------------------------------------- #
# A correlated subquery is evaluated per outer row
# --------------------------------------------------------------------------- #
CORRELATED = {
    "a14 agg in a correlated subquery": (A14, [(10, 1), (20, 3), (30, 2)]),
    "a count over no matching rows is zero": (
        "SELECT dname, (SELECT AGG(emp_count) FROM scott_model.emp e WHERE e.deptno = d.deptno) AS n "
        "FROM scott_model.dept d ORDER BY deptno",
        [("ACCOUNTING", 3), ("RESEARCH", 5), ("SALES", 6), ("OPERATIONS", 0)]),
    "a sum over no matching rows is null": (
        "SELECT dname, (SELECT AGG(sum_sal) FROM scott_model.emp e WHERE e.deptno = d.deptno) AS s "
        "FROM scott_model.dept d ORDER BY deptno",
        [("ACCOUNTING", 8750), ("RESEARCH", 10875), ("SALES", 9400), ("OPERATIONS", None)]),
    "a null outer key matches nothing": (
        "SELECT ename, (SELECT AGG(emp_count) FROM scott_model.emp x WHERE x.mgr = e.mgr) AS peers "
        "FROM scott_model.emp e WHERE empno = 7839", [("KING", 0)]),
    "a composite key with a null": (
        "SELECT ename, (SELECT AGG(emp_count) FROM scott_model.emp x WHERE x.deptno = e.deptno AND x.mgr = e.mgr) "
        "AS peers FROM scott_model.emp e WHERE deptno = 10 ORDER BY ename",
        [("CLARK", 1), ("KING", 0), ("MILLER", 1)]),
    "a limit per outer row": (
        "SELECT dname, (SELECT ename FROM scott_model.emp e WHERE e.deptno = d.deptno ORDER BY sal DESC, ename "
        "LIMIT 1) AS top FROM scott_model.dept d ORDER BY deptno",
        [("ACCOUNTING", "KING"), ("RESEARCH", "FORD"), ("SALES", "BLAKE"), ("OPERATIONS", None)]),
}


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
@pytest.mark.parametrize("name", sorted(CORRELATED))
async def test_a_correlated_subquery(scott: SlayerQueryEngine, backend: str, name: str, conformance: str) -> None:
    text, rows = CORRELATED[name]
    assert_rows(await run(scott, text, conformance=conformance), rows, backend=backend)


# --------------------------------------------------------------------------- #
# A scalar subquery returns at most one row
# --------------------------------------------------------------------------- #
AT_MOST_ONE = {
    "a lookup on a primary key": (
        "SELECT ename, (SELECT dname FROM scott_model.dept d WHERE d.deptno = e.deptno) AS dname "
        "FROM scott_model.emp e WHERE empno = 7839", [("KING", "ACCOUNTING")]),
    "unique in the data, not by construction": (
        "SELECT ename, (SELECT x.job FROM scott_model.emp x WHERE x.ename = e.ename) AS job FROM scott_model.emp e "
        "WHERE deptno = 10 ORDER BY ename", [("CLARK", "MANAGER"), ("KING", "PRESIDENT"), ("MILLER", "CLERK")]),
    "no row reads null": (
        "SELECT ename, (SELECT comm FROM scott_model.emp WHERE empno = 9999) AS c FROM scott_model.emp "
        "WHERE empno = 7839", [("KING", None)]),
    "one null row reads null": (
        "SELECT ename, (SELECT comm FROM scott_model.emp WHERE empno = 7369) AS c FROM scott_model.emp "
        "WHERE empno = 7839", [("KING", None)]),
    "several rows only for filtered-out outer rows": (
        "SELECT e.ename, (SELECT x.ename FROM scott_model.emp x WHERE x.mgr = e.empno) AS report "
        "FROM scott_model.emp e WHERE e.ename IN ('CLARK', 'SCOTT', 'SMITH') ORDER BY e.ename",
        [("CLARK", "MILLER"), ("SCOTT", "ADAMS"), ("SMITH", None)]),
    "several rows and no outer row": (
        "SELECT ename, (SELECT comm FROM scott_model.emp WHERE empno IN (7499, 7521)) AS c FROM scott_model.emp "
        "WHERE empno = 1", []),
}


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
@pytest.mark.parametrize("name", sorted(AT_MOST_ONE))
async def test_a_scalar_subquery_of_at_most_one_row(scott: SlayerQueryEngine, backend: str, name: str,
                                                    conformance: str) -> None:
    text, rows = AT_MOST_ONE[name]
    assert_rows(await run(scott, text, conformance=conformance), rows, backend=backend)


#: Statement → text the cardinality error names.
SEVERAL_ROWS = {
    "SELECT ename, (SELECT x.ename FROM scott_model.emp x WHERE x.deptno = e.deptno) AS other FROM scott_model.emp e":
        "x.ename",
    "SELECT e.ename, (SELECT x.ename FROM scott_model.emp x WHERE x.mgr = e.empno) AS report FROM scott_model.emp e":
        "x.ename",
    "SELECT ename, (SELECT comm FROM scott_model.emp WHERE empno IN (7499, 7521)) AS c FROM scott_model.emp "
    "WHERE empno = 7839": "comm",
}


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
@pytest.mark.parametrize("text", sorted(SEVERAL_ROWS))
async def test_more_than_one_row_fails(scott: SlayerQueryEngine, text: str, conformance: str) -> None:
    with pytest.raises(error(CARDINALITY_ERROR)) as raised:
        await run(scott, text, conformance=conformance)
    assert SEVERAL_ROWS[text] in getattr(raised.value, "construct")


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
@pytest.mark.parametrize("text", [
    "SELECT ename FROM scott_model.emp WHERE sal > (SELECT AGG(avg_sal), AGG(sum_sal) FROM scott_model.emp)",
    "SELECT ename, (SELECT deptno, job FROM scott_model.emp WHERE empno = 7839) AS k FROM scott_model.emp",
    "SELECT ename FROM scott_model.emp WHERE deptno IN (SELECT deptno, job FROM scott_model.emp)",
], ids=["two aggregates", "two fields", "in over two columns"])
async def test_a_subquery_of_two_columns_is_refused(scott: SlayerQueryEngine, text: str, conformance: str) -> None:
    refusal = await refused(scott, text, SUBQUERY_ERROR, conformance=conformance)
    assert "SELECT" in refusal.construct.upper()
    assert "," in refusal.construct


# --------------------------------------------------------------------------- #
# EXISTS, IN, NOT IN and quantified comparisons follow SQL's three-valued logic
# --------------------------------------------------------------------------- #
PREDICATES = {
    "not in over a null": (
        "SELECT ename FROM scott_model.emp WHERE empno NOT IN (SELECT mgr FROM scott_model.emp) ORDER BY ename", []),
    "not in without a null": (
        "SELECT ename FROM scott_model.emp WHERE empno NOT IN (SELECT mgr FROM scott_model.emp "
        "WHERE mgr IS NOT NULL) ORDER BY ename",
        [("ADAMS",), ("ALLEN",), ("JAMES",), ("MARTIN",), ("MILLER",), ("SMITH",), ("TURNER",), ("WARD",)]),
    "uncorrelated in": (
        "SELECT dname FROM scott_model.dept WHERE deptno IN (SELECT deptno FROM scott_model.emp WHERE job = 'CLERK') "
        "ORDER BY dname", [("ACCOUNTING",), ("RESEARCH",), ("SALES",)]),
    "uncorrelated exists": (
        "SELECT AGG(dept_count) AS n FROM scott_model.dept WHERE EXISTS (SELECT 1 FROM scott_model.emp "
        "WHERE sal > 4000)", [(4,)]),
    "uncorrelated exists over no row": (
        "SELECT AGG(dept_count) AS n FROM scott_model.dept WHERE EXISTS (SELECT 1 FROM scott_model.emp "
        "WHERE sal > 6000)", [(0,)]),
    "correlated exists": (
        "SELECT dname FROM scott_model.dept d WHERE EXISTS (SELECT 1 FROM scott_model.emp e "
        "WHERE e.deptno = d.deptno AND e.job = 'ANALYST') ORDER BY dname", [("RESEARCH",)]),
    "correlated not exists": (
        "SELECT dname FROM scott_model.dept d WHERE NOT EXISTS (SELECT 1 FROM scott_model.emp e "
        "WHERE e.deptno = d.deptno) ORDER BY dname", [("OPERATIONS",)]),
    "correlated in": (
        "SELECT dname FROM scott_model.dept d WHERE 'ANALYST' IN (SELECT job FROM scott_model.emp e "
        "WHERE e.deptno = d.deptno) ORDER BY dname", [("RESEARCH",)]),
    "correlated not in over no row": (
        "SELECT dname FROM scott_model.dept d WHERE 'CLERK' NOT IN (SELECT job FROM scott_model.emp e "
        "WHERE e.deptno = d.deptno) ORDER BY dname", [("OPERATIONS",)]),
    "greater than all": (
        "SELECT ename FROM scott_model.emp WHERE sal > ALL (SELECT sal FROM scott_model.emp WHERE deptno = 30) "
        "ORDER BY ename", [("FORD",), ("JONES",), ("KING",), ("SCOTT",)]),
    "equal to all over no row": (
        "SELECT dname FROM scott_model.dept d WHERE 'CLERK' = ALL (SELECT job FROM scott_model.emp e "
        "WHERE e.deptno = d.deptno) ORDER BY dname", [("OPERATIONS",)]),
    "not equal to any": (
        "SELECT dname FROM scott_model.dept d WHERE 'CLERK' <> ANY (SELECT job FROM scott_model.emp e "
        "WHERE e.deptno = d.deptno) ORDER BY dname", [("ACCOUNTING",), ("RESEARCH",), ("SALES",)]),
    "some is any": (
        "SELECT ename FROM scott_model.emp WHERE sal > SOME (SELECT sal FROM scott_model.emp WHERE deptno = 10) "
        "AND deptno = 20 ORDER BY ename", [("FORD",), ("JONES",), ("SCOTT",)]),
    "a row-valued in": (
        "SELECT ename FROM scott_model.emp WHERE (deptno, job) IN (SELECT deptno, job FROM scott_model.emp "
        "WHERE ename IN ('SCOTT', 'ALLEN')) ORDER BY ename",
        [("ALLEN",), ("FORD",), ("MARTIN",), ("SCOTT",), ("TURNER",), ("WARD",)]),
    "a row-valued in in having": (
        "SELECT deptno, job, AGG(emp_count) AS n FROM scott_model.emp GROUP BY deptno, job HAVING (deptno, job) IN "
        "(SELECT deptno, job FROM scott_model.emp WHERE ename IN ('SCOTT', 'ALLEN')) ORDER BY deptno",
        [(20, "ANALYST", 2), (30, "SALESMAN", 4)]),
}


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
@pytest.mark.parametrize("name", sorted(PREDICATES))
async def test_a_subquery_predicate(scott: SlayerQueryEngine, backend: str, name: str, conformance: str) -> None:
    text, rows = PREDICATES[name]
    assert_rows(await run(scott, text, conformance=conformance), rows, backend=backend)


OPERATORS = ("=", "<>", "<", "<=", ">", ">=")
#: Set name → (left operand, subquery) read in KING's row.
SETS = {
    "empty": ("500", "SELECT sal FROM scott_model.emp WHERE deptno = 40"),
    "a null decides": ("500", "SELECT comm FROM scott_model.emp WHERE deptno = 30 AND (comm IS NULL OR comm < 400)"),
    "no null": ("5000", "SELECT sal FROM scott_model.emp WHERE deptno = 10"),
    "a null operand": ("comm", "SELECT sal FROM scott_model.emp WHERE deptno = 10"),
    "a null operand over no row": ("comm", "SELECT sal FROM scott_model.emp WHERE deptno = 40"),
}
#: (set, quantifier) → each operator's truth value, T, F or N(ULL), as DuckDB evaluates the same SQL.
TRUTH = {
    ("empty", "ANY"): "FFFFFF", ("empty", "ALL"): "TTTTTT",
    ("a null decides", "ANY"): "NTNNTT", ("a null decides", "ALL"): "FNFFNN",
    ("no null", "ANY"): "TTFTTT", ("no null", "ALL"): "FFFFFT",
    ("a null operand", "ANY"): "NNNNNN", ("a null operand", "ALL"): "NNNNNN",
    ("a null operand over no row", "ANY"): "FFFFFF", ("a null operand over no row", "ALL"): "TTTTTT",
}


def _truth_statement(left: str, quantifier: str, subquery: str) -> str:
    columns = []
    for i, op in enumerate(OPERATORS):
        test = f"{left} {op} {quantifier} ({subquery})"
        columns.append(f"CASE WHEN {test} THEN 'T' WHEN NOT ({test}) THEN 'F' ELSE 'N' END AS c{i}")
    return f"SELECT {', '.join(columns)} FROM scott_model.emp WHERE empno = 7839"


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
@pytest.mark.parametrize(("name", "quantifier"), sorted(TRUTH))
async def test_every_quantified_comparison(scott: SlayerQueryEngine, backend: str, name: str, quantifier: str,
                                           conformance: str) -> None:
    left, subquery = SETS[name]
    response = await run(scott, _truth_statement(left, quantifier, subquery), conformance=conformance)
    assert_rows(response, [tuple(TRUTH[(name, quantifier)])], backend=backend)


# --------------------------------------------------------------------------- #
# A correlation that is not an equality is decorrelated
# --------------------------------------------------------------------------- #
_COUNT = "SELECT ename FROM scott_model.emp e WHERE 2 < (SELECT AGG(emp_count) FROM scott_model.emp x WHERE {})"
_EVERYONE = ["ADAMS", "ALLEN", "BLAKE", "CLARK", "FORD", "JAMES", "JONES", "KING", "MARTIN", "MILLER", "SCOTT", "SMITH",
             "TURNER", "WARD"]
_EMPNOS = [7369, 7499, 7521, 7566, 7654, 7698, 7782, 7788, 7839, 7844, 7876, 7900, 7902, 7934]
_NOT_SCOTTS_PEER = [n for n in _EVERYONE if n not in ("FORD", "SCOTT")]


def _names(names: list[Any]) -> list[tuple[Any, ...]]:
    return [(n,) for n in names]


#: Statement → its rows, in any order.
NOT_EQUALITY: dict[str, list[tuple[Any, ...]]] = {
    _COUNT.format("x.hiredate < e.hiredate"): _names([n for n in _EVERYONE if n not in ("BLAKE", "JONES", "SMITH")]),
    _COUNT.format("x.deptno = e.deptno OR x.mgr = e.empno"): _names(_EVERYONE),
    _COUNT.format("x.deptno = e.deptno AND x.empno <> e.empno"): _names(
        [n for n in _EVERYONE if n not in ("CLARK", "KING", "MILLER")]),
    _COUNT.format("x.deptno = e.deptno + 0"): _names(_EVERYONE),
    _COUNT.format("NOT (x.deptno = e.deptno)"): _names(_EVERYONE),
    "SELECT ename FROM scott_model.emp e WHERE sal > (SELECT e.sal - AGG(avg_sal) FROM scott_model.emp x)":
        _names(_EVERYONE),
    "SELECT ename FROM scott_model.emp e WHERE 1 < (SELECT AGG(emp_count) FROM scott_model.emp x "
    "WHERE x.deptno = e.deptno GROUP BY e.job)": _names(_EVERYONE),
    "SELECT ename FROM scott_model.emp e WHERE 1 < (SELECT AGG(emp_count) FROM scott_model.emp x "
    "WHERE x.deptno = e.deptno HAVING AGG(sum_sal) > e.sal)": _names(_EVERYONE),
    # FORD and SCOTT, MARTIN and WARD earn alike: the name breaks the tie.
    "SELECT ename, (SELECT x.ename FROM scott_model.emp x WHERE x.deptno = e.deptno "
    "ORDER BY ABS(x.sal - e.sal), x.ename LIMIT 1) AS near FROM scott_model.emp e": [
        (n, {"SCOTT": "FORD", "WARD": "MARTIN"}.get(n, n)) for n in _EVERYONE],
    "SELECT dname FROM scott_model.dept d WHERE EXISTS (SELECT 1 FROM scott_model.emp e WHERE e.deptno = d.deptno "
    "AND e.sal > (SELECT AGG(avg_sal) FROM scott_model.emp x WHERE x.deptno = d.deptno))":
        _names(["ACCOUNTING", "RESEARCH", "SALES"]),
    "SELECT ename FROM scott_model.emp e WHERE (e.deptno, e.job) NOT IN (SELECT deptno, job FROM scott_model.emp "
    "WHERE ename = 'SCOTT')": _names(_NOT_SCOTTS_PEER),
    "SELECT ename FROM scott_model.emp WHERE (deptno, job) IN (SELECT deptno, job FROM scott_model.emp "
    "WHERE ename = 'SCOTT') OR sal > 4000": _names(["FORD", "KING", "SCOTT"]),
    "SELECT ename FROM scott_model.emp WHERE NOT ((deptno, job) IN (SELECT deptno, job FROM scott_model.emp "
    "WHERE ename = 'SCOTT'))": _names(_NOT_SCOTTS_PEER),
    "SELECT ename, (deptno, job) IN (SELECT deptno, job FROM scott_model.emp WHERE ename = 'SCOTT') AS f "
    "FROM scott_model.emp": [(n, n in ("FORD", "SCOTT")) for n in _EVERYONE],
    "SELECT empno FROM scott_model.emp WHERE sal + 0 IN (SELECT sal FROM scott_model.emp)": _names(_EMPNOS),
    # A call's parentheses are no row value: the operand is the call.
    "SELECT empno FROM scott_model.emp WHERE COALESCE(deptno, 0) IN (SELECT deptno FROM scott_model.dept)":
        _names(_EMPNOS),
    "SELECT empno FROM scott_model.emp WHERE sal + 0 = ANY (SELECT sal FROM scott_model.emp)": _names(_EMPNOS),
    # Correlated row value NOT IN: equal to no richer peer; KING's NULL mgr is unknown only where a row could equal it.
    "SELECT ename FROM scott_model.emp e WHERE (e.deptno, e.job) NOT IN (SELECT x.deptno, x.job FROM scott_model.emp x "
    "WHERE x.sal > e.sal)": _names([n for n in _EVERYONE if n not in ("MARTIN", "SMITH", "TURNER", "WARD")]),
    "SELECT ename FROM scott_model.emp e WHERE (e.mgr, e.job) NOT IN (SELECT x.empno, x.job FROM scott_model.emp x "
    "WHERE x.deptno = e.deptno)": _names([n for n in _EVERYONE if n != "KING"]),
    # Grouping sets over a range correlation: every department has a group of three.
    "SELECT d.dname FROM scott_model.dept d WHERE 3 IN (SELECT COUNT(*) FROM scott_model.emp x "
    "WHERE x.deptno <= d.deptno GROUP BY GROUPING SETS ((x.job), ()))":
        _names(["ACCOUNTING", "OPERATIONS", "RESEARCH", "SALES"]),
    # A subquery's own CTE, lowered again when the subquery is decorrelated.
    "SELECT d.deptno, (WITH c AS (SELECT deptno FROM scott_model.emp WHERE job = 'CLERK') SELECT COUNT(*) FROM c "
    "WHERE c.deptno <= d.deptno) AS n FROM scott_model.dept d": [(10, 1), (20, 3), (30, 4), (40, 4)],
    # The subquery's own deptno, not the enclosing USING key.
    "SELECT DISTINCT d.deptno, (SELECT COUNT(*) FROM scott_model.emp x WHERE x.sal > d.deptno AND deptno = 20) AS n "
    "FROM scott_model.dept d JOIN scott_model.emp e USING (deptno)": [(10, 5), (20, 5), (30, 5)],
}


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
@pytest.mark.parametrize("text", sorted(NOT_EQUALITY))
async def test_a_correlation_that_is_not_an_equality_runs(scott: SlayerQueryEngine, backend: str, text: str,
                                                         conformance: str) -> None:
    assert_rows(await run(scott, text, conformance=conformance), NOT_EQUALITY[text], backend=backend, ordered=False)


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_an_equality_correlation_beside_an_inner_filter_runs(scott: SlayerQueryEngine, backend: str,
                                                                   conformance: str) -> None:
    """An inner-only conjunct beside the correlation equality is not a correlation."""
    response = await run(scott, "SELECT dname, (SELECT AGG(emp_count) FROM scott_model.emp e WHERE e.deptno = d.deptno "
                                "AND e.job = 'CLERK') AS clerks FROM scott_model.dept d ORDER BY deptno",
                         conformance=conformance)
    assert_rows(response, [("ACCOUNTING", 1), ("RESEARCH", 2), ("SALES", 1), ("OPERATIONS", 0)], backend=backend)


# --------------------------------------------------------------------------- #
# Correlated subqueries: empty input, DISTINCT, limits per key, grouping sets
# --------------------------------------------------------------------------- #
PER_KEY = {
    "exists-aggregate-over-no-rows": (
        "SELECT d.deptno FROM scott_model.dept d WHERE EXISTS (SELECT AGG(emp_count) FROM scott_model.emp e "
        "WHERE e.deptno = d.deptno) ORDER BY d.deptno", [(10,), (20,), (30,), (40,)]),
    "in-aggregate-over-no-rows": (
        "SELECT d.deptno FROM scott_model.dept d WHERE 0 IN (SELECT AGG(emp_count) FROM scott_model.emp e "
        "WHERE e.deptno = d.deptno) ORDER BY d.deptno", [(40,)]),
    "exists-having": (
        "SELECT d.deptno FROM scott_model.dept d WHERE EXISTS (SELECT AGG(emp_count) FROM scott_model.emp e "
        "WHERE e.deptno = d.deptno HAVING AGG(emp_count) < 4) ORDER BY d.deptno", [(10,), (40,)]),
    "scalar-having": (
        "SELECT d.dname, (SELECT AGG(emp_count) FROM scott_model.emp e WHERE e.deptno = d.deptno "
        "HAVING AGG(emp_count) < 4) AS n FROM scott_model.dept d ORDER BY d.deptno",
        [("ACCOUNTING", 3), ("RESEARCH", None), ("SALES", None), ("OPERATIONS", 0)]),
    "scalar-limit": (
        "SELECT d.dname, (SELECT AGG(emp_count) FROM scott_model.emp e WHERE e.deptno = d.deptno LIMIT 1) AS n "
        "FROM scott_model.dept d ORDER BY d.deptno",
        [("ACCOUNTING", 3), ("RESEARCH", 5), ("SALES", 6), ("OPERATIONS", 0)]),
    "distinct-then-offset": (
        "SELECT d.deptno, (SELECT DISTINCT i.job FROM scott_model.emp i WHERE i.deptno = d.deptno ORDER BY i.job "
        "LIMIT 1 OFFSET 1) AS j FROM scott_model.dept d ORDER BY d.deptno",
        [(10, "MANAGER"), (20, "CLERK"), (30, "MANAGER"), (40, None)]),
    "grouped-limit": (
        "SELECT o.deptno FROM scott_model.dept o WHERE EXISTS (SELECT i.job FROM scott_model.emp i "
        "WHERE i.deptno = o.deptno GROUP BY i.job ORDER BY i.job LIMIT 1) ORDER BY o.deptno", [(10,), (20,), (30,)]),
    "grouped-limit-by-aggregate": (
        "SELECT d.deptno, (SELECT i.job FROM scott_model.emp i WHERE i.deptno = d.deptno GROUP BY i.job "
        "ORDER BY COUNT(*) DESC, i.job LIMIT 1) AS j FROM scott_model.dept d ORDER BY d.deptno",
        [(10, "CLERK"), (20, "ANALYST"), (30, "SALESMAN"), (40, None)]),
    "with-a-cte-exists": (
        "SELECT d.deptno FROM scott_model.dept d WHERE EXISTS (WITH c AS (SELECT deptno FROM scott_model.emp "
        "WHERE job = 'CLERK') SELECT 1 FROM c WHERE c.deptno = d.deptno) ORDER BY d.deptno", [(10,), (20,), (30,)]),
    "with-a-cte-count": (
        "SELECT d.dname, (WITH c AS (SELECT deptno FROM scott_model.emp WHERE job = 'CLERK') SELECT COUNT(*) FROM c "
        "WHERE c.deptno = d.deptno) AS n FROM scott_model.dept d ORDER BY d.deptno",
        [("ACCOUNTING", 1), ("RESEARCH", 2), ("SALES", 1), ("OPERATIONS", 0)]),
    "grouping-sets-limit": (
        "SELECT o.deptno FROM scott_model.dept o WHERE EXISTS (SELECT i.job FROM scott_model.emp i "
        "WHERE i.deptno = o.deptno GROUP BY GROUPING SETS ((i.job)) ORDER BY i.job LIMIT 1) ORDER BY o.deptno",
        [(10,), (20,), (30,)]),
    "grouping-sets-scalar-limit": (
        "SELECT d.deptno, (SELECT i.job FROM scott_model.emp i WHERE i.deptno = d.deptno "
        "GROUP BY ROLLUP (i.job) ORDER BY i.job NULLS LAST LIMIT 1 OFFSET 1) AS j FROM scott_model.dept d "
        "ORDER BY d.deptno", [(10, "MANAGER"), (20, "CLERK"), (30, "MANAGER"), (40, None)]),
    "grouping-sets": (
        "SELECT o.deptno FROM scott_model.dept o WHERE EXISTS (SELECT i.job FROM scott_model.emp i "
        "WHERE i.deptno = o.deptno GROUP BY GROUPING SETS ((i.job))) ORDER BY o.deptno", [(10,), (20,), (30,)]),
}


@MODULE_LOOP
@pytest.mark.parametrize("name", sorted(PER_KEY))
async def test_a_correlated_subquery_per_outer_row(scott: SlayerQueryEngine, backend: str, name: str) -> None:
    text, want = PER_KEY[name]
    assert_rows(await run(scott, text), want, backend=backend)


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_a_row_limit_per_outer_row_numbers_the_filtered_rows(scott: SlayerQueryEngine, backend: str,
                                                                   conformance: str) -> None:
    """SMITH and JAMES, each the lowest paid of their department, fail the inner filter."""
    text = ("SELECT d.deptno, (SELECT x.ename FROM scott_model.emp x WHERE x.deptno = d.deptno AND x.sal > 1000 "
            "ORDER BY x.sal, x.ename LIMIT 1) AS lowest FROM scott_model.dept d ORDER BY d.deptno")
    assert_rows(await run(scott, text, conformance=conformance),
                [(10, "MILLER"), (20, "ADAMS"), (30, "MARTIN"), (40, None)], backend=backend)
