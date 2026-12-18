"""One producer per aggregate over one set of rows (spec: sql/statement-assembly › A producer is emitted once per
statement)."""

from __future__ import annotations

from collections.abc import AsyncGenerator, Hashable, Iterator
from pathlib import Path
from typing import Any

import pytest
from pydantic import BaseModel
from sqlglot import exp

from slayer.core.keys import AggregateKey, FieldKey
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.ir.planned import PlannedQuery, RegroupAttachPlan, regroup_producer_identity
from tests._dev2212_fixtures import BACKENDS
from tests._dev2541_fixtures import plan_and_render, producer_keys, twins
from tests._slayer_sql_shop import shop_engine
from tests._two_time_fields_seed import orders_engine

PS = "sum(orders.amount, partition_by=orders.status)"
BAND = {"field": f"iif({PS} > 100, 'h', 'l')", "alias": "band"}
DAY = {"field": "orders.created_at", "granularity": "day"}
BUYER = [{"dataset": "orders", "relationships": [{"name": "buyer", "to": "customers", "from_columns": ["customer_id"],
                                                  "to_columns": ["id"], "join_type": "inner"}]}]
LO, HI = "orders.created_at >= '2024-02-01'", "orders.created_at < '2024-03-01'"
ISSUE_ROWS = [("h", "2024-02-14", 120.0), ("l", "2024-02-02", 12.0)]


@pytest.fixture(params=BACKENDS)
async def shop(request: pytest.FixtureRequest, tmp_path: Path) -> AsyncGenerator[SlayerQueryEngine]:
    async with shop_engine(tmp_path, backend=request.param) as engine:
        yield engine


def _query(*, spelling: str | None = "date_range", extended: bool = True, **extra: Any) -> dict[str, Any]:
    query: dict[str, Any] = {"dimensions": [BAND], "time_dimensions": [dict(DAY)],
                             "metrics": [{"metric": "revenue_per_customer", "alias": "r"}]}
    if spelling == "date_range":
        query["time_dimensions"][0]["date_range"] = ["2024-02"]
    elif spelling == "one string":
        query["filters"] = [f"{LO} and {HI}"]
    elif spelling == "separate filters":
        query["filters"] = [LO, HI]
    if extended:
        query["extensions"] = BUYER
    return {**query, **extra}


def _attaches(node: Any) -> Iterator[RegroupAttachPlan]:
    """Every producer attach reachable from ``node``: nested producers and row-supply cells included."""
    if isinstance(node, RegroupAttachPlan):
        yield node
    if isinstance(node, BaseModel):
        for name in type(node).model_fields:
            yield from _attaches(getattr(node, name))
    elif isinstance(node, (list, tuple)):
        for item in node:
            yield from _attaches(item)


def _is_status_sum(key: AggregateKey) -> bool:
    return (key.agg == "sum" and isinstance(key.source, FieldKey) and key.source.leaf == "amount"
            and key.partition_keys is not None
            and any(isinstance(k, FieldKey) and k.leaf == "status" for k in key.partition_keys.keys))


def _status_sum_identities(planned_list: list[PlannedQuery]) -> set[Hashable]:
    return {regroup_producer_identity(a) for a in _attaches(planned_list) if any(map(_is_status_sum, producer_keys(a)))}


def _status_sum_relations(statement: exp.Expr) -> list[str]:
    """The CTEs grouping a ``SUM(amount)`` by ``status`` alone."""
    def computes(select: exp.Select) -> bool:
        group = select.args.get("group")
        return (group is not None and [g.name for g in group.expressions if isinstance(g, exp.Column)] == ["status"]
                and len(group.expressions) == 1
                and any(isinstance(s.this, exp.Column) and s.this.name == "amount" for s in select.find_all(exp.Sum)))
    return [cte.alias for cte in statement.find_all(exp.CTE) if any(map(computes, cte.this.find_all(exp.Select)))]


def _rows(resp: Any) -> list[tuple]:
    return sorted((r["band"], str(r["orders.created_at"])[:10], r["r"]) for r in resp.data)


async def _assert_one_producer(engine: SlayerQueryEngine, query: Any) -> str:
    """The one relation computing the partitioned sum."""
    rendered = await plan_and_render(engine, query)
    assert len(_status_sum_identities(rendered.planned_list)) == 1
    (relation,) = _status_sum_relations(rendered.statement)
    assert twins(rendered.statement) == []
    return relation


class TestAggregateInADimensionBesideACrossDatasetMetric:
    # Fails on main: three CTEs, two of them twins once the hop is projected.
    async def test_the_partitioned_sum_is_emitted_once(self, shop: SlayerQueryEngine) -> None:
        await _assert_one_producer(shop, _query())
        assert _rows(await shop.execute(_query())) == ISSUE_ROWS

    # Fails on main: the host's producer inherits the range whole, the cells' one unfiltered.
    @pytest.mark.parametrize("spelling", ["date_range", "one string", "separate filters"])
    async def test_the_range_written_three_ways(self, shop: SlayerQueryEngine, spelling: str) -> None:
        query = _query(spelling=spelling, extended=False)
        await _assert_one_producer(shop, query)
        assert _rows(await shop.execute(query)) == ISSUE_ROWS


#: A second reader of the partitioned sum; on main each plans it twice (the host's conjunction whole, split elsewhere).
READERS: dict[str, dict[str, Any]] = {
    "order key": {"order": [{"field": f"max({PS})"}]},
    "windowed metric": {"metrics": [{"metric": "revenue_per_customer", "alias": "r"},
                                    {"metric": "sum(orders.amount, window='60d')", "alias": "w"}]},
    "shifted metric": {"metrics": [{"metric": "revenue_per_customer", "alias": "r"},
                                   {"metric": "time_shift(sum(orders.amount), -1)", "alias": "s"}]},
}


@pytest.mark.parametrize("reader", sorted(READERS))
async def test_read_through_another_producer_route(shop: SlayerQueryEngine, reader: str) -> None:
    # A filter on no time field: a shifted frame moves no bound, so one set of rows.
    query = {**_query(spelling=None, extended=False), "filters": ["orders.amount > 10 and orders.status <> 'open'"],
             **READERS[reader]}
    relation = await _assert_one_producer(shop, query)
    statement = (await plan_and_render(shop, query)).statement
    # Read by the dimension and by the second reader.
    assert len([t for t in statement.find_all(exp.Table) if t.name == relation]) >= 2
    assert (await shop.execute(query)).data


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_filter_restriction_equal_to_a_query_filter_stays_its_own(backend: str) -> None:
    # A custom aggregation lowers FILTER as its producer's row restriction; passes on main.
    paid = "orders.status = 'paid'"
    query = {"dimensions": ["orders.status"], "time_dimensions": [{"field": "orders.created_at", "granularity": "month"}],
             "metrics": [{"metric": f"total(orders.amount, partition_by=orders.status) FILTER (WHERE {paid})",
                          "alias": "f"},
                         {"metric": "sum(orders.amount, partition_by=orders.status)", "alias": "p"}],
             "filters": [paid]}
    async with orders_engine(backend) as engine:
        rendered = await plan_and_render(engine, query)
        resp = await engine.execute(query)
    masks = {k.agg: sorted(m.row_restriction for m in a.producer_plan.masks)
             for a in _attaches(rendered.planned_list) for k in producer_keys(a)}
    assert masks == {"total": [False, True], "sum": [False]}
    assert sorted((str(r["orders.created_at"])[:7], r["f"], r["p"]) for r in resp.data) == [
        (month, 276.5, 276.5) for month in ("2024-01", "2024-02", "2024-04", "2024-06")]
    assert {r["orders.status"] for r in resp.data} == {"paid"}
