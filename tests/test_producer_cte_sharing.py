"""A producer read by a plan and by a producer inside it is emitted once.

spec: sql/statement-assembly › A producer is emitted once per statement.
"""

from __future__ import annotations

from typing import Any

import pytest
import sqlglot
from pydantic import ValidationError
from sqlglot import exp

from slayer.core.keys import AggregateKey
from slayer.engine.plan import plan_query
from slayer.ir.planned import PlannedQuery, RegroupAttachPlan, regroup_producer_identity
from slayer.ir.source_bundle import ResolvedSourceBundle

from tests._dev2212_fixtures import BACKENDS, q, rows, run, seed_datasets, seed_engine, table

STATUS_QUERY: dict[str, Any] = dict(
    population="customers", dimensions=["customers.region"],
    metrics=[{"metric": "count(customers.*)", "alias": "n"}],
    filter=["orders.amount > avg(orders.amount, partition_by=CASE WHEN sum(orders.amount, "
            "partition_by=orders.status) > 250 THEN 1 ELSE 0 END)"],
)
BAND = "CASE WHEN sum(orders.amount, partition_by=customers.region) > 250 THEN 1 ELSE 0 END"
ALIAS_QUERY: dict[str, Any] = dict(
    dimensions=["customers.region", {"field": BAND, "alias": "band"}],
    metrics=["orders.total_revenue", "returns.total_returns"],
    filter=["orders.amount > avg(orders.amount, partition_by=band)"],
)


@pytest.fixture(params=BACKENDS)
def backend(request: pytest.FixtureRequest) -> str:
    return request.param


def _is_column(node: exp.Expression, *, table_name: str, column: str) -> bool:
    return isinstance(node, exp.Column) and node.table == table_name and node.name == column


def _sums_amount_by(select: exp.Select, *, table_name: str, column: str) -> bool:
    """Unfiltered ``SUM(orders.amount) FROM orders GROUP BY <table_name>.<column>``."""
    group = select.args.get("group")
    source = select.args.get("from_")
    if group is None or source is None or select.args.get("where") is not None:
        return False
    if len(group.expressions) != 1 or not _is_column(group.expressions[0], table_name=table_name, column=column):
        return False
    if not (isinstance(source.this, exp.Table) and source.this.name == "orders"):
        return False
    return any(_is_column(s.this, table_name="orders", column="amount") for s in select.find_all(exp.Sum))


def _producer_ctes(tree: exp.Expression, *, table_name: str, column: str) -> list[exp.CTE]:
    return [cte for cte in tree.find_all(exp.CTE)
            if any(_sums_amount_by(s, table_name=table_name, column=column) for s in cte.this.find_all(exp.Select))]


def _one_producer(tree: exp.Expression, *, table_name: str, column: str) -> exp.CTE:
    producers = _producer_ctes(tree, table_name=table_name, column=column)
    assert len(producers) == 1, [cte.alias for cte in producers]
    return producers[0]


def _tables_read(node: exp.Expression) -> set[str]:
    return {t.name for t in node.find_all(exp.Table)}


async def test_status_keyed_producer_is_one_cte_read_by_both(backend: str) -> None:
    async with seed_engine(backend) as eng:
        resp = await run(eng, **STATUS_QUERY)
    assert table(resp, "customers.region", "n") == rows(("EAST", 2), ("WEST", 1))
    tree = sqlglot.parse_one(resp.sql or "", read=backend)
    producer = _one_producer(tree, table_name="orders", column="status")
    [avg_producer] = [cte for cte in tree.find_all(exp.CTE) if cte.this.find(exp.Avg) is not None]
    assert producer.alias in _tables_read(avg_producer.this)
    assert producer.alias in _tables_read(tree.args["where"])


async def test_alias_keyed_producer_is_one_cte(backend: str) -> None:
    async with seed_engine(backend) as eng:
        resp = await run(eng, **ALIAS_QUERY)
    assert table(resp, "customers.region", "band", "orders.total_revenue", "returns.total_returns") == rows(
        ("EAST", 1, 200, 25), ("WEST", 1, 300, None),
    )
    tree = sqlglot.parse_one(resp.sql or "", read=backend)
    _one_producer(tree, table_name="customers", column="region")


def _plan(query: dict[str, Any]) -> PlannedQuery:
    datasets = seed_datasets()
    return plan_query(query=q(**query), bundle=ResolvedSourceBundle(
        dialect="duckdb", population=datasets[0], referenced_datasets=datasets[1:]))


def _partitioned(planned: PlannedQuery, agg: str) -> RegroupAttachPlan:
    """The one attach of ``planned`` answering a partitioned ``agg``."""
    matches = [a for a in planned.regroup_attach_plans
               if any(isinstance(s.original_key, AggregateKey) and s.original_key.agg == agg
                      and s.original_key.partition_keys is not None for s in a.substitutions)]
    assert len(matches) == 1, [a.alias_hint for a in matches]
    return matches[0]


@pytest.mark.parametrize("query", [STATUS_QUERY, ALIAS_QUERY], ids=["status", "alias"])
def test_outer_and_nested_attach_share_one_identity(query: dict[str, Any]) -> None:
    planned = _plan(query)
    outer = _partitioned(planned, "sum")
    nested = _partitioned(_partitioned(planned, "avg").producer_plan, "sum")
    assert regroup_producer_identity(outer) == regroup_producer_identity(nested)
    assert (outer.producer_root, nested.producer_root) == ("orders", "orders")


def test_attach_refuses_a_producer_plan_without_its_dataset() -> None:
    attach = _plan(STATUS_QUERY).regroup_attach_plans[0]
    RegroupAttachPlan(producer_plan=attach.producer_plan, alias_hint=attach.alias_hint)
    rootless = attach.producer_plan.model_copy(update={"render_source_dataset": None})
    with pytest.raises(ValidationError):
        RegroupAttachPlan(producer_plan=rootless, alias_hint=attach.alias_hint)
