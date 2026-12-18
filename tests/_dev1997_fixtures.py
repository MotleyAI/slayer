"""Filters over attached constituents: shared predicates, oracles and comparison helpers.

Datasets and seed rows are ``tests/_dev1739_fixtures.py`` verbatim (oracle in its docstring):

orders (id, cust, region, city, channel, amount, status, ordered_at):
   1  c1  North  CityA  web   10  ok    2024-01-10
   2  c1  North  CityA  app   20  ok    2024-01-20
   3  c2  North  CityB  web   40  ok    2024-02-10
   4  c2  North  NULL   web   30  ok    2024-02-15
   5  c3  South  CityC  web   25  ok    2024-01-25
   6  c3  South  CityC  app   25  hold  2024-03-05
   7  c1  NULL   CityD  web   60  ok    2024-03-10
customers: c1 gold 100, c2 silver 200, c3 gold 50.

Derived constituents: avg(amount) by region North 25 / South 25 / NULL 60; sum(amount) by
region 100 / 50 / 60; avg(amount) by customer c1 30 / c2 35 / c3 25.

The **row oracle** of a field filter is the aggregate-free filter ``orders.id IN (<kept ids>)``:
every measure under it reads exactly the kept rows, which is what every measure under the
field-over-attached filter must read.
"""

from __future__ import annotations

from typing import Any, Dict, Iterable, List, Sequence

import pytest

from slayer.core.query import QueryMetric, SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine

from tests._dev1739_fixtures import month_key, month_td  # noqa: F401 — re-exported

#: amount above its region's average — keeps rows 3, 4.
ABOVE_REGION_AVG = "orders.amount > avg(orders.amount, partition_by=orders.region)"
#: the ungrained twin (grained by the query's dimensions).
ABOVE_UNGRAINED_AVG = "orders.amount > avg(orders.amount)"
#: twice the amount above the customer's average — keeps rows 2..7 (row 1: 20 < 30).
DOUBLE_ABOVE_CUSTOMER_AVG = "orders.amount * 2 > avg(orders.amount, partition_by=orders.customer_id)"
KEPT_DOUBLE_ABOVE_CUSTOMER_AVG = (2, 3, 4, 5, 6, 7)
#: the customer's spend above the region total — keeps rows 3, 4 (c2 200 > 100) and 7 (c1 100 > 60).
SPEND_ABOVE_REGION_TOTAL = "orders.customers.spend > sum(orders.amount, partition_by=orders.region)"
KEPT_SPEND_ABOVE_REGION_TOTAL = (3, 4, 7)
#: the region ranked first by total (North 100) — keeps rows 1..4.
TOP_REGION = "rank(sum(orders.amount, partition_by=orders.region), direction='desc') = 1"
KEPT_TOP_REGION = (1, 2, 3, 4)
#: the issue's transform shape — every amount exceeds every rank (1..3), so it keeps every row.
ABOVE_REGION_RANK = "orders.amount > rank(sum(orders.amount, partition_by=orders.region), direction='desc')"

N = QueryMetric(metric="count(orders.*)", alias="n")
S = QueryMetric(metric="sum(orders.amount)", alias="s")
GRAND = QueryMetric(metric="sum(orders.amount, partition_by=[])", alias="grand")
CM = QueryMetric(metric="sum(orders.customers.spend)", alias="cm")
WIN = QueryMetric(metric="sum(orders.amount, window='90d', partition_by=orders.region)", alias="w")
SHIFT = QueryMetric(metric="time_shift(sum(orders.amount), -1)", alias="prev")
PART = QueryMetric(metric="sum(orders.amount, partition_by=orders.region)", alias="part")
REAGG = QueryMetric(metric="avg(sum(orders.amount, partition_by=[orders.city, orders.region]))", alias="acr")

_TIME_KEYS = frozenset({"orders.ordered_at", "time_spine.timestamp"})


def q(**kw: Any) -> SlayerQuery:
    kw.setdefault("population", "orders")
    return SlayerQuery(**kw)


def id_in(ids: Sequence[int]) -> str:
    """The aggregate-free row oracle keeping exactly ``ids``."""
    return f"orders.id IN ({', '.join(map(str, ids))})"


def workaround(predicate: str) -> dict:
    """The computed-dimension route of a predicate; filter it with ``WORKAROUND_FILTER``."""
    return {"field": f"CASE WHEN {predicate} THEN 1 ELSE 0 END", "alias": "above"}


WORKAROUND_FILTER = "above = 1"


def _norm(key: str, value: Any) -> Any:
    if value is None:
        return None
    if key in _TIME_KEYS:
        return month_key(value)
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return round(float(value), 6)
    return value


def table(resp: Any, *, drop: Iterable[str] = ()) -> List[Dict[str, Any]]:
    """Result rows, normalized and sorted; ``drop`` removes columns first."""
    dropped = set(drop)
    rows = [{c: _norm(c, v) for c, v in row.items() if c not in dropped} for row in resp.data]
    return sorted(rows, key=lambda r: repr(sorted(r.items(), key=lambda kv: kv[0])))


async def run(engine: SlayerQueryEngine, **kw: Any) -> Any:
    return await engine.execute(q(**kw))


Rows = List[Dict[str, Any]]


async def assert_same_as_oracle(
    engine: SlayerQueryEngine, *, predicate: str, kept: Sequence[int], extra: Sequence[str] = (), **kw: Any,
) -> Rows:
    """``predicate`` as a filter (beside ``extra``) returns exactly what the row oracle for ``kept`` returns."""
    got = table(await run(engine, filters=[*extra, predicate], **kw))
    want = table(await run(engine, filters=[*extra, id_in(kept)], **kw))
    assert got == want
    return got


async def assert_same_as_workaround(engine: SlayerQueryEngine, *, predicate: str, **kw: Any) -> Rows:
    """``predicate`` as a filter equals its computed-dimension route filtered to 1, for every measure."""
    dims = list(kw.pop("dimensions", []))
    got = table(await run(engine, dimensions=dims, filters=[predicate], **kw))
    via = table(
        await run(engine, dimensions=[*dims, workaround(predicate)], filters=[WORKAROUND_FILTER], **kw),
        drop=("above",),
    )
    assert got == via
    return got


def cell(rows: Rows, **dims: Any) -> Dict[str, Any]:
    """The one result row that has these columns with these values (``__`` in a name stands for ``.``)."""
    want = {k.replace("__", "."): v for k, v in dims.items()}
    hits = [r for r in rows if all(k in r and r[k] == v for k, v in want.items())]
    assert len(hits) == 1, f"{len(hits)} rows match {want} in {rows}"
    return hits[0]


def column(rows: Rows, name: str) -> set:
    return {r[name] for r in rows}


approx = pytest.approx
