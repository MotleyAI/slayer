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
JOINED_AGGREGATIONS = {"population": self_join("inner"), "dimensions": ["e.job"],
                       "metrics": ["sum(m.sal)", "m.sum_sal", "sum(m.sal) / count(m.empno)", "count(*)",
                                   "sum(sum(m.sal)) OVER ()"], "filters": ["sum(m.sal) > 1000"]}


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
                                  "SELECT AGG(count(*)) FROM emp LEFT JOIN dept USING (deptno)"),
    "natural": (_count(joined("emp", "e", join("inner", "dept", "d", natural=True))),
                "SELECT AGG(count(*)) FROM emp AS e NATURAL JOIN dept AS d"),
    "right and full": (_count(joined("emp", "e", join("right", "emp", "m", on="e.mgr = m.empno"),
                                     join("full", "dept", "d", on="e.deptno = d.deptno"))),
                       "SELECT AGG(count(*)) FROM emp AS e RIGHT JOIN emp AS m ON e.mgr = m.empno "
                       "FULL JOIN dept AS d ON e.deptno = d.deptno"),
    "a nested relation": (_count(NESTED), "SELECT AGG(count(*)) FROM emp AS e LEFT JOIN (pet AS p JOIN emp AS o "
                                          "ON p.empno = o.empno) ON e.empno = o.empno"),
    "an unnest relationship path": (
        _count(joined("customers", "c", {"type": "cross", "unnest": "c.orders", "alias": "o"})),
        "SELECT AGG(count(*)) FROM customers AS c CROSS JOIN UNNEST(c.orders) AS o"),
    "a left unnest with on": (
        _count(joined("customers", "c", {"type": "left", "unnest": "c.tags", "alias": "u", "column": "tag",
                                         "on": "true"})),
        "SELECT AGG(count(*)) FROM customers AS c LEFT JOIN UNNEST(c.tags) AS u(tag) ON true"),
    "a filter reading a row-level window": (
        WINDOW_ROWS,
        "SELECT DISTINCT emp.ename FROM emp WHERE emp.deptno = 10 QUALIFY rank() OVER (ORDER BY emp.sal DESC) <= 2"),
    "aggregate filters beside a window over aggregates": (
        WINDOW_GROUPS,
        "SELECT emp.deptno, sum(emp.sal) FROM emp GROUP BY 1 "
        "QUALIFY sum(emp.sal) < 10000 AND rank() OVER (ORDER BY sum(emp.sal) DESC) = 2"),
    "an aggregation over a joined population": (
        JOINED_AGGREGATIONS,
        "SELECT e.job, AGG(sum(m.sal)), AGG(m.sum_sal), AGG(sum(m.sal)) / AGG(count(m.empno)), AGG(count(*)), "
        "sum(AGG(sum(m.sal))) OVER () FROM emp AS e JOIN emp AS m ON e.mgr = m.empno GROUP BY 1 "
        "QUALIFY AGG(sum(m.sal)) > 1000"),
}


@pytest.mark.parametrize("name", sorted(GOLDENS))
def test_golden(name: str) -> None:
    query, want = GOLDENS[name]
    assert_prints(query, want)


def test_a_joined_stage_prints_before_the_stage_reading_it() -> None:
    reader = {"name": "s2", "population": "s1", "dimensions": ["s1.deptno"],
              "metrics": [{"metric": "sum(s1.n)", "alias": "t"}]}
    stage = {"name": "s1", "population": joined("emp", "e", join("left", "pet", "p", on="e.empno = p.empno")),
             "dimensions": ["e.deptno"], "metrics": [{"metric": "count(*)", "alias": "n"}]}
    assert_prints([reader, stage, {"population": "s2", "dimensions": ["s2.deptno", "s2.t"]}], (
        "WITH s1 AS (SELECT e.deptno, AGG(count(*)) AS n FROM emp AS e LEFT JOIN pet AS p ON e.empno = p.empno GROUP BY 1 "
        "WITH (native_names = TRUE)), s2 AS (SELECT s1.deptno, sum(s1.n) AS t FROM s1 GROUP BY 1 "
        "WITH (native_names = TRUE)) SELECT DISTINCT s2.deptno, s2.t FROM s2 WITH (native_names = TRUE)"))


def test_a_stage_read_in_a_nested_relation_prints_first() -> None:
    nested = {"type": "left", "relation": joined("pet", "p", join("inner", "s1", "x", on="p.empno = x.empno")),
              "on": "e.empno = x.empno"}
    reader = {"name": "s2", "population": joined("emp", "e", nested), "dimensions": ["e.deptno"],
              "metrics": [{"metric": "count(*)", "alias": "t"}]}
    stage = {"name": "s1", "population": "emp", "dimensions": ["emp.empno"]}
    assert_prints([reader, stage, {"population": "s2", "dimensions": ["s2.deptno", "s2.t"]}], (
        "WITH s1 AS (SELECT DISTINCT emp.empno FROM emp WITH (native_names = TRUE)), s2 AS (SELECT e.deptno, "
        "AGG(count(*)) AS t FROM emp AS e LEFT JOIN (pet AS p JOIN s1 AS x ON p.empno = x.empno) ON e.empno = x.empno "
        "GROUP BY 1 WITH (native_names = TRUE)) SELECT DISTINCT s2.deptno, s2.t FROM s2 WITH (native_names = TRUE)"))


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
    "an aggregation over a joined population": JOINED_AGGREGATIONS,
    "a plain aggregate by another alias": {"population": self_join("left"), "dimensions": ["e.job"],
                                           "metrics": ["sum(m.sal)", "count(m.empno)"],
                                           "order": [{"field": "sum(m.sal)", "direction": "desc"}]},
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


def test_an_aggregation_prints_inside_agg_beside_any_text() -> None:
    """A name or a string of the query's own never stands for an aggregation."""
    query = {"population": self_join("inner"), "metrics": [
        {"metric": "CASE WHEN max(m.job) = 'zzslayeragg0' THEN sum(m.sal) ELSE 0 END", "alias": "x"}]}
    assert "'zzslayeragg0'" in to_slayer_sql(query)
    assert "AGG(sum(m.sal))" in to_slayer_sql(query)
