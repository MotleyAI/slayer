"""Spec: lang/printer › joined populations, unnest operands and window filters print, and convert back to queries
generating the same SQL."""

from __future__ import annotations

import re
from collections.abc import AsyncGenerator
from typing import Any

import pytest
import pytest_asyncio

from slayer.engine.query_engine import SlayerQueryEngine
from tests._dev2501_fixtures import BONUS2, DUP, IDS, extra_datasets, join, joined, self_join
from tests._slayer_sql_fixtures import MODULE_LOOP, Backend, scott_engine, scott_fixtures
from tests._slayer_sql_roundtrip import round_trip_problem, to_slayer_sql
from tests._slayer_sql_unnest_fixtures import lists_only, unnest_engine

backend, scott = scott_fixtures()


def _spacing(text: str) -> str:
    """``text`` up to whitespace: runs collapsed, none beside parentheses, brackets or commas."""
    return re.sub(r"\s*([(),\[\]])\s*", r"\1", " ".join(text.split()))


def assert_prints(query: Any, want: str) -> None:
    assert _spacing(to_slayer_sql(query)) == _spacing(want)

NESTED = joined("emp", "e", {"type": "left", "relation": joined("pet", "p", join("inner", "emp", "o",
                                                                                  on="p.empno = o.empno")),
                             "on": "e.empno = o.empno"})
WINDOW_ROWS = {"population": "emp", "dimensions": ["emp.ename"],
               "filters": ["emp.deptno = 10", "rank() OVER (ORDER BY emp.sal DESC) <= 2"]}
WINDOW_GROUPS = {"population": "emp", "dimensions": ["emp.deptno"], "metrics": ["sum(emp.sal)"],
                 "filters": ["sum(emp.sal) < 10000", "rank() OVER (ORDER BY sum(emp.sal) DESC) = 2"]}


def _count(population: dict[str, Any]) -> dict[str, Any]:
    return {"population": population, "metrics": ["count(*)"]}


#: Name → (query, statement).
GOLDENS: dict[str, tuple[Any, str]] = {
    "a joined population": (
        {"population": {"dataset": "emp", "alias": "e", "joins": [
            {"type": "inner", "dataset": "dept", "alias": "d", "on": "e.deptno = d.deptno"},
            {"type": "cross", "unnest": "e.tags", "alias": "u", "column": "tag"}]},
         "dimensions": ["d.dname"], "metrics": ["e.emp_count"]},
        "SELECT d.dname, AGG(e.emp_count) FROM emp AS e JOIN dept AS d ON e.deptno = d.deptno "
        "CROSS JOIN UNNEST(e.tags) AS u(tag) GROUP BY 1"),
    "using, the alias left out": (_count(joined("emp", None, join("left", "dept", using=["deptno"]))),
                                  "SELECT count(*) FROM emp LEFT JOIN dept USING (deptno)"),
    "natural": (_count(joined("emp", "e", join("inner", "dept", "d", natural=True))),
                "SELECT count(*) FROM emp AS e NATURAL JOIN dept AS d"),
    "right and full": (_count(joined("emp", "e", join("right", "emp", "m", on="e.mgr = m.empno"),
                                     join("full", "dept", "d", on="e.deptno = d.deptno"))),
                       "SELECT count(*) FROM emp AS e RIGHT JOIN emp AS m ON e.mgr = m.empno "
                       "FULL JOIN dept AS d ON e.deptno = d.deptno"),
    "a nested relation": (_count(NESTED), "SELECT count(*) FROM emp AS e LEFT JOIN (pet AS p JOIN emp AS o "
                                          "ON p.empno = o.empno) ON e.empno = o.empno"),
    "an unnest relationship path": (
        _count(joined("customers", "c", {"type": "cross", "unnest": "c.orders", "alias": "o"})),
        "SELECT count(*) FROM customers AS c CROSS JOIN UNNEST(c.orders) AS o"),
    "a left unnest with on": (
        _count(joined("customers", "c", {"type": "left", "unnest": "c.tags", "alias": "u", "column": "tag",
                                         "on": "true"})),
        "SELECT count(*) FROM customers AS c LEFT JOIN UNNEST(c.tags) AS u(tag) ON true"),
    "a filter reading a row-level window": (
        WINDOW_ROWS,
        "SELECT DISTINCT emp.ename FROM emp WHERE emp.deptno = 10 QUALIFY rank() OVER (ORDER BY emp.sal DESC) <= 2"),
    "aggregate filters beside a window over aggregates": (
        WINDOW_GROUPS,
        "SELECT emp.deptno, sum(emp.sal) FROM emp GROUP BY 1 "
        "QUALIFY sum(emp.sal) < 10000 AND rank() OVER (ORDER BY sum(emp.sal) DESC) = 2"),
}


@pytest.mark.parametrize("name", sorted(GOLDENS))
def test_golden(name: str) -> None:
    query, want = GOLDENS[name]
    assert_prints(query, want)


# --------------------------------------------------------------------------- #
# Round trips
# --------------------------------------------------------------------------- #
@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def wide(backend: Backend, tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[SlayerQueryEngine]:
    async with scott_engine(backend, tmp_path_factory.mktemp(f"wide_{backend}"), tables=[BONUS2, DUP, IDS],
                            datasets=extra_datasets()) as engine:
        yield engine


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def shop(backend: Backend, tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[SlayerQueryEngine]:
    async with unnest_engine(backend, tmp_path_factory.mktemp(f"unnest_{backend}")) as engine:
        yield engine


#: The joined-relation scenarios over scott and its extra datasets, and the window-filter queries.
SCOTT_QUERIES = {
    "a self-join": {"population": self_join("inner"), "dimensions": ["e.job"],
                    "metrics": ["e.emp_count", "m.emp_count", "m.sum_sal"],
                    "order": [{"field": "e.job", "direction": "asc"}]},
    "a parenthesised join": {"population": NESTED, "metrics": ["e.emp_count", "p.pet_count"]},
    "a key with a null component": {"population": joined("emp", "e", join("left", "bonus2", "b", on="b.ename = e.ename")),
                                    "dimensions": ["e.ename"], "metrics": ["b.bonus_count"],
                                    "filters": ["e.ename = 'JONES'"]},
    "a keyless self-join": {"population": joined("dup", "a", join("full", "dup", "b", on="a.k = b.k")),
                            "metrics": ["a.n", "b.n"]},
    "a filter reading a row-level window": WINDOW_ROWS,
    "aggregate filters beside a window over aggregates": WINDOW_GROUPS,
}


@MODULE_LOOP
@pytest.mark.parametrize("name", sorted(SCOTT_QUERIES))
async def test_a_joined_or_window_query_round_trips(wide: SlayerQueryEngine, name: str) -> None:
    assert await round_trip_problem(wide, SCOTT_QUERIES[name]) is None


UNNEST_QUERIES = {
    "a relationship path": ({"population": joined("customers", "c", {"type": "cross", "unnest": "c.orders",
                                                                     "alias": "o"}),
                             "dimensions": ["c.region"], "metrics": ["o.revenue", "c.customer_count"]}, False),
    "an inner relationship path": ({"population": joined("customers", "c", {
        "type": "inner", "unnest": "c.orders", "alias": "o", "on": "o.status = 'paid'"}),
        "dimensions": ["c.id"], "metrics": ["count(*)"]}, False),
    "a list under a left join": ({"population": joined("customers", "c", {
        "type": "left", "unnest": "c.tags", "alias": "u", "column": "tag", "on": "true"}),
        "dimensions": ["u.tag"], "metrics": ["count(*)", "c.customer_count"]}, True),
}


@MODULE_LOOP
@pytest.mark.parametrize("name", sorted(UNNEST_QUERIES))
async def test_an_unnest_query_round_trips(shop: SlayerQueryEngine, backend: str, name: str) -> None:
    query, lists = UNNEST_QUERIES[name]
    if lists:
        lists_only(backend)
    assert await round_trip_problem(shop, query) is None
