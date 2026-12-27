"""An inferred query keeps its results when its host stops following its metrics (spec: queries/population › An
inferred query does not depend on which dataset hosts it).

Each case is pinned to what the engine returned when the host still followed the metrics' homes: rows, columns,
warnings (a dimension named as the query writes it), the reported population, ``row_sources`` and every stage's
schema; and, for a stage planned straight from its home, its SQL. Each stage is bound once per planning attempt.
"""

from __future__ import annotations

import contextlib
import json
from collections.abc import AsyncGenerator, Iterator
from pathlib import Path
from typing import Any, Optional

import pytest
from pydantic import BaseModel

from slayer.core.query import SlayerQuery
from slayer.engine import query_engine
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse

from tests._dev2015_fixtures import m, spine_engine, spine_query
from tests._dev2212_fixtures import BACKENDS, seed_engine
from tests._inferred_host_fixtures import Planning, observing, parallel_engine, result_rows, routing_engine
from tests._linkage_seed import OID, OS, SID, linkage_engine

R, SEG, REV, RET = "customers.region", "customers.segment", "orders.total_revenue", "returns.total_returns"
AB = ("coalesce(sum(returns.amount, partition_by=[customers.region]), 0) + "
      "coalesce(count(orders.order_id, partition_by=[customers.segment]), 0)")
MONTH = {"field": "orders.ordered_at", "granularity": "month"}
ISL = {"name": "isl", "population": "tickets", "dimensions": [{"field": "upper(tickets.ticket_id)", "alias": "code"}]}
TOP = {"metric": "max(isl.code)", "alias": "top"}


class Case(BaseModel):
    """A query over ``seed``, run after saving each of ``saved`` (name → query) as a query-backed dataset."""

    model_config = {"arbitrary_types_allowed": True}

    seed: str
    query: Any
    saved: dict[str, Any] = {}


def _q(seed: str = "appendix_b", **query: Any) -> Case:
    return Case(seed=seed, query=query)


def _stages(*stages: dict[str, Any], seed: str = "appendix_b") -> Case:
    return Case(seed=seed, query=list(stages))


CASES: dict[str, Case] = {
    "own_home": _q(dimensions=[R], metrics=["customers.customer_count"]),
    "joined_home": _q(dimensions=[R], metrics=[REV]),
    "own_home_finer_anchor": _q(dimensions=["orders.status"], metrics=[REV]),
    "several_homes": _q(dimensions=[R], metrics=[REV, RET]),
    "product_hop": _q(dimensions=[R, "tickets.priority"], metrics=["tickets.ticket_count"]),
    "extended_operand": _q(dimensions=[R, SEG], metrics=[{"metric": f"sum({AB})", "alias": "v"}]),
    "unit": _q(metrics=["tickets.ticket_count", REV]),
    "unit_one_home": _q(metrics=[REV]),
    "unit_filter_named": _q(metrics=[{"metric": "count(orders.*)", "alias": "n"}], filters=[f"{R} = 'EAST'"]),
    "computed_dimension_alias_filter": _q(dimensions=[R, {"field": f"upper({R})", "alias": "u"}], metrics=[REV],
                                          filters=["u = 'EAST'"]),
    "field_filter": _q(dimensions=[R], metrics=[REV], filters=["orders.amount > 60"]),
    "aggregate_filter_clause": _q(dimensions=[R], metrics=[
        {"metric": "sum(orders.amount) FILTER (WHERE orders.status = 'open')", "alias": "v"}]),
    "measure_filter": _q(dimensions=[R], metrics=[REV], filters=[f"{REV} > 320"]),
    "partition_by": _q(dimensions=[R, SEG], metrics=[{"metric": f"sum(orders.amount, partition_by=[{R}])",
                                                      "alias": "v"}]),
    "ranking_and_order": _q(dimensions=[R], metrics=[REV, {"metric": f"rank({REV}, direction='desc')", "alias": "r"}],
                            order=[{"field": "r", "direction": "asc"}], limit=1),
    "query_window": _q(dimensions=[R], metrics=[REV, {"metric": "RANK() OVER (ORDER BY sum(orders.amount) DESC)",
                                                      "alias": "w"}]),
    "windowed_under_a_zone": _q(time_dimensions=[MONTH], time_zone="Europe/Berlin",
                                metrics=[{"metric": "sum(orders.amount, window='60d')", "alias": "v"}]),
    "transform": _q(time_dimensions=[MONTH], metrics=[REV, {"metric": f"cumsum({REV})", "alias": "c"}]),
    "fill": _q(dimensions=[R], metrics=[{"metric": "avg(coalesce(sum(orders.amount, partition_by=plus("
                                                   "fill(orders.customer_id, customers.customer_id))), 0))",
                                         "alias": "f"}]),
    "re_aggregation": _q(dimensions=[R], metrics=[
        {"metric": "avg(sum(orders.amount, partition_by=[customers.customer_id]))", "alias": "a"}]),
    "extension_and_variables": _q(
        extensions=[{"dataset": "orders", "metrics": [{"name": "big", "expression": "sum(amount) filter (where amount > {floor})"}]}],
        dimensions=[R], metrics=["orders.big"], filters=["orders.amount > {low}"], variables={"floor": 60, "low": 10}),
    "sibling_unit": _stages(ISL, {"metrics": [TOP, REV]}),
    "sibling_beside_a_home": _stages(ISL, {"dimensions": [R], "metrics": [REV, TOP]}),
    "stored_inferred_stage": Case(seed="appendix_b", saved={"by_region": {"dimensions": [R], "metrics": [REV]}},
                                  query={"population": "by_region",
                                         "dimensions": ["by_region.region", "by_region.orders__total_revenue"]}),
    "raw_row_carry": _stages({"name": "s", "dimensions": ["orders.order_id", R], "distinct_dimension_values": False},
                             {"population": "s", "dimensions": ["s.customers.region"], "metrics": ["s.total_revenue"]}),
    "ambiguous_detour": _q(seed="routing", dimensions=["regions.name"], metrics=[REV]),
    "routed_filter": _q(seed="routing", dimensions=["regions.name"], metrics=[REV], filters=["orders.amount > 60"]),
    "parallel_own_home": _q(seed="parallel", dimensions=["orders.order_id"], metrics=[REV]),
    "parallel_two_homes": _q(seed="parallel", dimensions=["orders.order_id"],
                             metrics=[REV, {"metric": "count(orders.customer.*)", "alias": "n"}]),
    "linkage": _q(seed="linkage", dimensions=[OID, SID], metrics=[{"metric": OS, "alias": "v"}]),
    "spine": Case(seed="spine", query=spine_query(metrics=[m("sum(orders.amount)", "o"), m("sum(returns.amount)", "r")],
                                                  dimensions=[R])),
}


@pytest.fixture
def planning(monkeypatch: pytest.MonkeyPatch) -> Iterator[Planning]:
    with observing(monkeypatch) as seen:
        yield seen


@contextlib.asynccontextmanager
async def case_engine(backend: str, case: Case) -> AsyncGenerator[SlayerQueryEngine]:
    engines = {"appendix_b": seed_engine, "routing": routing_engine, "parallel": parallel_engine,
               "linkage": linkage_engine, "spine": spine_engine}
    async with engines[case.seed](backend) as eng:
        for name, query in case.saved.items():
            await eng.create_dataset_from_query(query=query, name=name)
        yield eng


async def execute(eng: SlayerQueryEngine, case: Case) -> SlayerResponse:
    if isinstance(case.query, list):
        return await eng.execute([SlayerQuery.model_validate(s) for s in case.query])
    return await eng.execute(SlayerQuery.model_validate(case.query))


def observed(resp: SlayerResponse, *, planning: Planning) -> dict[str, Any]:
    """What a case pins on every backend: rows, columns, warnings, population, ``row_sources``, stage schemas."""
    return {
        "rows": result_rows(resp),
        "columns": list(resp.columns),
        "warnings": sorted((w.model_dump(mode="json") for w in resp.warnings), key=repr),
        "population": resp.population,
        "population_inferred": resp.population_inferred,
        "row_sources": list(resp.row_sources),
        "schemas": [_schema(p.stage_schema) for p in planning.stages if p.stage_schema is not None],
    }


def straight_sql(resp: SlayerResponse, *, planning: Planning) -> Optional[list[str]]:
    """The SQL's lines when the root stage was planned straight from its home, else ``None``."""
    plan = planning.root.row_plan
    return None if plan is None or plan.supplied or resp.sql is None else resp.sql.split("\n")


def _schema(schema: Any) -> dict[str, Any]:
    return {"fields": [f.model_dump(mode="json", exclude_none=True, exclude_defaults=True) for f in schema.fields],
            "grain": schema.grain, "restricted": schema.restricted}


@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.parametrize("case", list(CASES))
async def test_an_inferred_query_keeps_its_results(planning: Planning, backend: str, case: str) -> None:
    async with case_engine(backend, CASES[case]) as eng:
        planning.reset()
        resp = await execute(eng, CASES[case])
    expected = BASELINE[case]
    assert json.loads(json.dumps(observed(resp, planning=planning))) == {k: v for k, v in expected.items() if k != "sql"}
    sql = expected["sql"][backend]
    if sql is not None:
        assert straight_sql(resp, planning=planning) == sql


@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.parametrize("case", list(CASES))
async def test_each_stage_is_bound_once_per_attempt(planning: Planning, backend: str, case: str) -> None:
    async with case_engine(backend, CASES[case]) as eng:
        planning.reset()
        await execute(eng, CASES[case])
    assert planning.binds == planning.attempts


@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.parametrize("case", list(CASES))
async def test_the_statement_reads_the_fields_it_read_before(
        monkeypatch: pytest.MonkeyPatch, backend: str, case: str) -> None:
    # A statement emitted from its home reads its keys there, not at the host (schema-drift attribution reads these).
    seen: list[set[tuple[str, str]]] = []
    reads = query_engine.statement_reads

    def spy(**kw: Any) -> Any:
        out = reads(**kw)
        seen.append(out.fields)
        return out

    monkeypatch.setattr(query_engine, "statement_reads", spy)
    async with case_engine(backend, CASES[case]) as eng:
        await execute(eng, CASES[case])
    assert seen[-1] == READS[case]


#: Captured on the engine before the host stopped following the metrics; ``sql`` per backend, for a stage planned
#: straight from its home.
BASELINE: dict[str, dict[str, Any]] = json.loads(
    (Path(__file__).parent / "golden" / "inferred_host_parity_baseline.json").read_text())


#: Each case's statement reads, captured on the engine before the host stopped following the metrics.
READS: dict[str, set[tuple[str, str]]] = {
    "aggregate_filter_clause": {("customers", "customer_id"), ("customers", "region"), ("orders", "amount"), ("orders", "customer_id"), ("orders", "status")},
    "ambiguous_detour": {("customers", "customer_id"), ("customers", "region_id"), ("orders", "amount"), ("orders", "customer_id"), ("regions", "name"), ("regions", "region_id")},
    "computed_dimension_alias_filter": {("customers", "customer_id"), ("customers", "region"), ("orders", "amount"), ("orders", "customer_id")},
    "extended_operand": {("customers", "customer_id"), ("customers", "region"), ("customers", "segment"), ("orders", "customer_id"), ("orders", "order_id"), ("returns", "amount"), ("returns", "customer_id")},
    "extension_and_variables": {("customers", "customer_id"), ("customers", "region"), ("orders", "amount"), ("orders", "customer_id")},
    "field_filter": {("customers", "customer_id"), ("customers", "region"), ("orders", "amount"), ("orders", "customer_id")},
    "fill": {("customers", "customer_id"), ("customers", "region"), ("orders", "amount"), ("orders", "customer_id")},
    "joined_home": {("customers", "customer_id"), ("customers", "region"), ("orders", "amount"), ("orders", "customer_id")},
    "linkage": {("items", "order_id"), ("items", "sku"), ("orders", "id"), ("products", "sku"), ("supplies", "cost"), ("supplies", "id"), ("supplies", "sku")},
    "measure_filter": {("customers", "customer_id"), ("customers", "region"), ("orders", "amount"), ("orders", "customer_id")},
    "own_home": {("customers", "region")},
    "own_home_finer_anchor": {("orders", "amount"), ("orders", "status")},
    "parallel_own_home": {("orders", "amount"), ("orders", "order_id")},
    "parallel_two_homes": {("customers", "customer_id"), ("customers", "order_id"), ("orders", "amount"), ("orders", "customer_id"), ("orders", "order_id")},
    "partition_by": {("customers", "customer_id"), ("customers", "region"), ("customers", "segment"), ("orders", "amount"), ("orders", "customer_id")},
    "product_hop": {("customers", "priority"), ("customers", "region"), ("tickets", "priority")},
    "query_window": {("customers", "customer_id"), ("customers", "region"), ("orders", "amount"), ("orders", "customer_id")},
    "ranking_and_order": {("customers", "customer_id"), ("customers", "region"), ("orders", "amount"), ("orders", "customer_id")},
    "raw_row_carry": {("__slayer_stage_s", "amount"), ("__slayer_stage_s", "customer_id"), ("customers", "customer_id"), ("customers", "region"), ("orders", "amount"), ("orders", "customer_id"), ("orders", "order_id"), ("orders", "ordered_at"), ("orders", "status")},
    "re_aggregation": {("customers", "customer_id"), ("customers", "region"), ("orders", "amount"), ("orders", "customer_id")},
    "routed_filter": {("customers", "customer_id"), ("customers", "region_id"), ("orders", "amount"), ("orders", "customer_id"), ("regions", "name"), ("regions", "region_id")},
    "several_homes": {("customers", "customer_id"), ("customers", "region"), ("orders", "amount"), ("orders", "customer_id"), ("returns", "amount"), ("returns", "customer_id")},
    "sibling_beside_a_home": {("__slayer_stage_isl", "code"), ("customers", "customer_id"), ("customers", "region"), ("orders", "amount"), ("orders", "customer_id"), ("tickets", "ticket_id")},
    "sibling_unit": {("__slayer_stage_isl", "code"), ("orders", "amount"), ("tickets", "ticket_id")},
    "spine": {("customers", "id"), ("customers", "order_date"), ("customers", "region"), ("customers", "return_date"), ("orders", "amount"), ("orders", "customer_id"), ("orders", "order_date"), ("returns", "amount"), ("returns", "customer_id"), ("returns", "return_date"), ("time_spine", "timestamp")},
    "stored_inferred_stage": {("by_region", "orders__total_revenue"), ("by_region", "region"), ("customers", "customer_id"), ("customers", "region"), ("orders", "amount"), ("orders", "customer_id")},
    "transform": {("orders", "amount"), ("orders", "ordered_at")},
    "unit": {("orders", "amount")},
    "unit_filter_named": {("customers", "customer_id"), ("customers", "region"), ("orders", "customer_id")},
    "unit_one_home": {("orders", "amount")},
    "windowed_under_a_zone": {("orders", "amount"), ("orders", "ordered_at")},
}
