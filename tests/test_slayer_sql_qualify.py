"""Spec: lang/extensions › QUALIFY filters after windows."""

from __future__ import annotations

import pytest

from slayer.engine.query_engine import SlayerQueryEngine
from tests._slayer_sql_fixtures import (
    MODULE_LOOP, SYNTAX_ERROR, assert_rows, error, parse_statement, run, scott_fixtures,
)

backend, scott = scott_fixtures()

#: Statement → its rows, in order.
CASES = {
    "over a row-level window": (
        "SELECT ename FROM scott_model.emp WHERE deptno = 10 QUALIFY RANK() OVER (ORDER BY sal DESC) <= 2 "
        "ORDER BY ename", [("CLARK",), ("KING",)]),
    "over a window of aggregates": (
        "SELECT deptno, AGG(sum_sal) AS s FROM scott_model.emp GROUP BY deptno "
        "QUALIFY RANK() OVER (ORDER BY AGG(sum_sal) DESC) = 1", [(20, 10875)]),
    "after having": (
        "SELECT deptno, AGG(sum_sal) AS s FROM scott_model.emp GROUP BY deptno HAVING AGG(sum_sal) < 10000 "
        "QUALIFY RANK() OVER (ORDER BY AGG(sum_sal) DESC) = 1", [(30, 9400)]),
    "a select alias": (
        "SELECT ename, RANK() OVER (ORDER BY sal DESC) AS r FROM scott_model.emp QUALIFY r <= 2 ORDER BY ename",
        [("FORD", 2), ("KING", 1), ("SCOTT", 2)]),
    "before distinct and limit": (
        "SELECT DISTINCT deptno FROM scott_model.emp "
        "QUALIFY ROW_NUMBER() OVER (PARTITION BY deptno ORDER BY sal DESC, ename) = 1 ORDER BY deptno LIMIT 2",
        [(10,), (20,)]),
    "no window is a filter at that point": (
        "SELECT deptno, AGG(sum_sal) AS s FROM scott_model.emp GROUP BY deptno QUALIFY s > 9000 ORDER BY deptno",
        [(20, 10875), (30, 9400)]),
    "a column before a select alias": (
        "SELECT ename, sal AS deptno FROM scott_model.emp QUALIFY deptno = 10 ORDER BY ename",
        [("CLARK", 2450), ("KING", 5000), ("MILLER", 1300)]),
    "a column before a select alias, under distinct": (
        "SELECT DISTINCT job, sal AS deptno FROM scott_model.emp QUALIFY deptno = 10 ORDER BY job",
        [("CLERK", 1300), ("MANAGER", 2450), ("PRESIDENT", 5000)]),
    "a column in qualify, the alias in order by": (
        "SELECT ename, sal AS deptno FROM scott_model.emp QUALIFY deptno = 20 ORDER BY deptno DESC, ename",
        [("FORD", 3000), ("SCOTT", 3000), ("JONES", 2975), ("ADAMS", 1100), ("SMITH", 800)]),
    "a column before an alias, in an aggregated select": (
        "SELECT deptno, AGG(emp_count) AS job FROM scott_model.emp GROUP BY deptno, job "
        "QUALIFY job = 'CLERK' ORDER BY deptno", [(10, 1), (20, 2), (30, 1)]),
    "ordered by a window it filters on": (
        "SELECT ename FROM scott_model.emp WHERE deptno = 20 QUALIFY RANK() OVER (ORDER BY sal DESC) <= 3 "
        "ORDER BY RANK() OVER (ORDER BY sal DESC), ename", [("FORD",), ("SCOTT",), ("JONES",)]),
    "a window over a select alias's window": (
        "SELECT deptno, AGG(emp_count) AS n FROM scott_model.emp GROUP BY deptno "
        "QUALIFY n = MAX(AGG(emp_count)) OVER ()", [(30, 6)]),
}


@MODULE_LOOP
@pytest.mark.parametrize("name", sorted(CASES))
async def test_qualify(scott: SlayerQueryEngine, backend: str, name: str) -> None:
    text, rows = CASES[name]
    assert_rows(await run(scott, text), rows, backend=backend)


def test_qualify_follows_having() -> None:
    body = parse_statement("SELECT deptno FROM scott_model.emp GROUP BY deptno HAVING COUNT(*) > 1 "
                           "QUALIFY RANK() OVER (ORDER BY COUNT(*)) = 1").body
    assert body.having is not None
    assert getattr(body, "qualify") is not None


@pytest.mark.parametrize("text", [
    "SELECT deptno FROM scott_model.emp QUALIFY RANK() OVER (ORDER BY sal) = 1 HAVING COUNT(*) > 1",
    "SELECT deptno FROM scott_model.emp QUALIFY RANK() OVER (ORDER BY sal) = 1 WHERE deptno = 10",
], ids=["having after", "where after"])
def test_qualify_out_of_order_is_a_syntax_error(text: str) -> None:
    with pytest.raises(error(SYNTAX_ERROR)):
        parse_statement(text)
