"""Printing with and without a catalog, the round trip on the catalog a query runs on, and the queries of
``lang/printer``'s scenarios."""

from __future__ import annotations

import inspect
import re
from typing import Any, Optional

import slayer.lang
from slayer.core.query import SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.engine.slayer_sql import StorageCatalog, convert
from tests._dev2501_fixtures import join, joined, self_join
from tests._slayer_sql_roundtrip import converted_back, reloaded, sql_difference

Query = SlayerQuery | dict[str, Any] | list[SlayerQuery | dict[str, Any]]
SETTING = "native_names"


def spacing(text: str) -> str:
    """``text`` up to whitespace: runs collapsed, none beside parentheses, brackets or commas."""
    return re.sub(r"\s*([(),\[\]])\s*", r"\1", " ".join(text.split()))


def holds(text: str, fragment: str) -> bool:
    """Whether ``text`` holds ``fragment``, up to whitespace."""
    return spacing(fragment) in spacing(text)


def printed(query: Any) -> str:
    """``query`` printed with no catalog."""
    return getattr(slayer.lang, "to_slayer_sql")(query)


async def printed_on(engine: SlayerQueryEngine, query: Any) -> str:
    """``query`` printed with the catalog of ``engine``."""
    catalog = StorageCatalog(engine.storage, engine=engine)
    text = getattr(slayer.lang, "to_slayer_sql")(query, catalog=catalog)
    return await text if inspect.isawaitable(text) else text


async def converted(engine: SlayerQueryEngine, text: str) -> list[SlayerQuery | dict[str, Any]]:
    """The native queries statement ``text`` converts to on ``engine``, stages first."""
    return [*(await convert(engine, text, conformance="slayer", data_source=None)).queries]


async def round_trip_problem_on(engine: SlayerQueryEngine, query: Query) -> Optional[str]:
    """Why ``query``, printed with ``engine``'s catalog, does not convert back to its SQL; ``None`` when it does."""
    text = await printed_on(engine, query)
    if SETTING in text:
        return f"the statement holds {SETTING}\n--- statement\n{text}"
    problem = await sql_difference(engine, reloaded(query), await converted_back(engine, text))
    return None if problem is None else f"{problem}\n--- statement\n{text}"


# --------------------------------------------------------------------------- #
# The scenarios that give their text: name → (query, statement)
# --------------------------------------------------------------------------- #
JOINED_AGGREGATIONS = {"population": self_join("inner"), "dimensions": ["e.job"],
                       "metrics": ["sum(m.sal)", "m.sum_sal", "sum(m.sal) / count(m.empno)", "count(*)",
                                   "sum(sum(m.sal)) OVER ()"], "filters": ["sum(m.sal) > 1000"]}
ALIASED_DATASET = {"population": {"dataset": "emp", "alias": "e", "joins": []}, "dimensions": ["e.ename"]}
SPEC_GOLDENS: dict[str, tuple[Any, str]] = {
    "a grouped query": (
        {"population": "emp", "dimensions": ["emp.deptno"],
         "time_dimensions": [{"field": "emp.hiredate", "granularity": "year", "alias": "y", "date_range": ["1981", "1982"]}],
         "metrics": [{"metric": "emp.sum_sal", "alias": "s", "label": "Payroll"}, "count(emp.*)"],
         "filters": ["emp.job <> 'PRESIDENT'", "sum(emp.sal) > 1000"], "order": [{"field": "s", "direction": "desc"}],
         "limit": 5, "time_zone": "UTC"},
        "SELECT emp.deptno, date_trunc('year', emp.hiredate) AS y WITH (date_range = ['1981', '1982']), "
        "emp.sum_sal AS s WITH (label = 'Payroll'), AGG(count(emp.*)) FROM emp WHERE emp.job <> 'PRESIDENT' "
        "GROUP BY 1, 2 HAVING AGG(sum(emp.sal)) > 1000 ORDER BY s DESC NULLS DEFAULT LIMIT 5 "
        "WITH (time_zone = 'UTC')"),
    "stages and extensions": (
        [{"name": "s", "population": "emp",
          "extensions": [{"dataset": "emp", "metrics": [{"name": "top_sal", "expression": "max(sal)"}]}],
          "dimensions": ["emp.deptno"], "metrics": ["emp.top_sal"]},
         {"population": "s", "metrics": [{"metric": "min(s.top_sal)", "alias": "m"}]}],
        "WITH s AS (WITH EXTEND emp (METRIC top_sal AS max(sal)) SELECT emp.deptno, emp.top_sal FROM emp "
        "GROUP BY 1) SELECT AGG(min(s.top_sal)) AS m FROM s"),
    "a root-less query": ({"dimensions": ["emp.deptno"], "metrics": ["count(dept.*)"]},
                          "SELECT emp.deptno, AGG(count(dept.*)) GROUP BY 1"),
    "a joined population": (
        {"population": joined("emp", "e", join("inner", "dept", "d", on="e.deptno = d.deptno"),
                              {"type": "cross", "unnest": "e.tags", "alias": "u", "column": "tag"}),
         "dimensions": ["d.dname"], "metrics": ["e.emp_count"]},
        "SELECT d.dname, e.emp_count FROM emp AS e JOIN dept AS d ON e.deptno = d.deptno "
        "CROSS JOIN UNNEST(e.tags) AS u(tag) GROUP BY 1"),
    "one aliased dataset": (ALIASED_DATASET, "SELECT DISTINCT e.ename FROM emp AS e"),
    "aggregate filters beside a window over aggregates": (
        {"population": "emp", "dimensions": ["emp.deptno"], "metrics": ["sum(emp.sal)"],
         "filters": ["sum(emp.sal) < 10000", "rank() OVER (ORDER BY sum(emp.sal) DESC) = 2"]},
        "SELECT emp.deptno, AGG(sum(emp.sal)) FROM emp GROUP BY 1 "
        "QUALIFY AGG(sum(emp.sal)) < 10000 AND rank() OVER (ORDER BY AGG(sum(emp.sal)) DESC) = 2"),
    "an aggregation over a joined population": (
        JOINED_AGGREGATIONS,
        "SELECT e.job, AGG(sum(m.sal)), m.sum_sal, AGG(sum(m.sal)) / AGG(count(m.empno)), AGG(count(*)), "
        "sum(AGG(sum(m.sal))) OVER () FROM emp AS e JOIN emp AS m ON e.mgr = m.empno GROUP BY 1 "
        "QUALIFY AGG(sum(m.sal)) > 1000"),
}
#: The goldens whose every name the scott model holds.
SCOTT_GOLDENS = sorted(set(SPEC_GOLDENS) - {"a joined population"})

STAGE_READING_A_LATER_STAGE = [{"name": "a", "population": "b", "metrics": ["avg(b.amount_sum)"]},
                               {"name": "b", "population": "orders", "dimensions": ["orders.customer_id"],
                                "metrics": ["sum(orders.amount)"]},
                               {"population": "a", "metrics": ["max(a.amount_sum_avg)"]}]
SHARED_COLUMN_NAME = [{"name": "s", "population": "orders", "dimensions": ["orders.id", "customers.id", "orders.status"]},
                      {"population": "s", "dimensions": ["s.id", "s.customers__id"]}]


# --------------------------------------------------------------------------- #
# Aggregations over one dataset (the shop): name → (query, what its statement holds)
# --------------------------------------------------------------------------- #
def _by_status(metric: str, **extra: Any) -> dict[str, Any]:
    return {"population": "orders", "dimensions": ["orders.status"], "metrics": [metric], **extra}


AGGREGATIONS: dict[str, tuple[dict[str, Any], list[str]]] = {
    "a sum": (_by_status("sum(orders.amount)"), ["orders.status, AGG(sum(orders.amount)) FROM"]),
    "a row count": (_by_status("count(orders.*)"), ["orders.status, AGG(count(orders.*)) FROM"]),
    "a nested aggregate": (_by_status("avg(sum(orders.amount))"), ["orders.status, AGG(avg(sum(orders.amount))) FROM"]),
    "a transform": (_by_status("cumsum(sum(orders.amount))",
                               time_dimensions=[{"field": "orders.created_at", "granularity": "month"}]),
                    ["cumsum(AGG(sum(orders.amount)))"]),
    "a filtered aggregate": (_by_status("sum(orders.amount) FILTER (WHERE orders.discount > 1)"),
                             ["orders.status, AGG(sum(orders.amount) FILTER (WHERE orders.discount > 1)) FROM"]),
    "a window over an aggregate": (_by_status("sum(sum(orders.amount)) OVER ()"),
                                   ["orders.status, sum(AGG(sum(orders.amount))) OVER () FROM"]),
    "first": (_by_status("first(orders.amount)"), ["orders.status, AGG(first(orders.amount)) FROM"]),
    "an aggregate over a path": (_by_status("sum(customers.id * 1)"), ["orders.status, AGG(sum(customers.id * 1)) FROM"]),
    "a filter and an order key": (
        _by_status("sum(orders.amount)", filters=["sum(orders.amount) > 50"], order=[{"field": "count(orders.*)"}]),
        ["HAVING AGG(sum(orders.amount)) > 50", "ORDER BY AGG(count(orders.*))"]),
}


# --------------------------------------------------------------------------- #
# Placeholders in strings (the shop): name → (query, what its statement holds)
# --------------------------------------------------------------------------- #
def _counted(condition: str, **variables: Any) -> dict[str, Any]:
    query: dict[str, Any] = {"population": "orders", "metrics": ["count(orders.*)"], "filters": [condition]}
    return {**query, "variables": variables} if variables else query


PLACEHOLDERS: dict[str, tuple[dict[str, Any], str]] = {
    "a whole string": (_counted("orders.status = '{s}'", s="paid"), "orders.status = {s}"),
    "inside a longer string": (_counted("orders.status like '%{q}%'", q="ai"), "orders.status like '%' || {q} || '%'"),
    "a date unit": (_counted("date_diff('{u}', orders.created_at, orders.created_at) > -1", u="day"),
                    "date_diff({u}, orders.created_at, orders.created_at) > -1"),
    "a doubled brace": (_counted("orders.status = '{{x}}'"), "orders.status = '{x}'"),
    # The entry form: the query refuses this dimension written as a bare string.
    "an interval count": ({"population": "orders", "variables": {"days": 30},
                           "dimensions": [{"field": "orders.created_at + INTERVAL '{days}' DAY"}]},
                          "orders.created_at + {days} * INTERVAL '1 DAY'"),
}

#: ``orders`` and ``customers`` of the shop, joined under aliases; ``amount`` and ``status`` are columns of ``o``.
SHOP_JOIN = joined("orders", "o", join("inner", "customers", "c", on="c.id = o.customer_id"))
