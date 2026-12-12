"""Law: a stage's static output names equal the field names of its compiled stage schema."""

from __future__ import annotations

from typing import Any

import pytest

from slayer.core.models import SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.engine.extensions import stage_output_names
from slayer.engine.legacy_references import anchor_names
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.engine.slayer_sql import StorageCatalog
from slayer.storage.qualified_references import _population_names

from tests._dev2187_fixtures import BACKENDS, customers_dataset, orders_dataset, orders_engine, qb_dataset
from tests._dev2598_fixtures import datasets_by_name as namer_datasets
from tests._dev2598_fixtures import namer_engine

DATASETS = {d.name: d for d in (orders_dataset(), customers_dataset(), qb_dataset())}


def m(expression: str, alias: str) -> dict[str, str]:
    return {"metric": expression, "alias": alias}


def _orders(**body: Any) -> dict[str, Any]:
    return {"population": "orders", **body}


def _oc(**body: Any) -> dict[str, Any]:
    """A stage over ``orders`` aliased ``o`` inner-joined to ``customers`` aliased ``c``."""
    return {"population": {"dataset": "orders", "alias": "o", "joins": [
        {"type": "inner", "dataset": "customers", "alias": "c", "on": "o.customer_id = c.id"}]}, **body}


_OC_NESTED = {"dataset": "orders", "alias": "o", "joins": [{
    "type": "inner", "on": "o.customer_id = c.id", "relation": {"dataset": "customers", "alias": "c", "joins": [
        {"type": "inner", "dataset": "orders", "alias": "o2", "on": "o2.customer_id = c.id"}]}}]}

S1 = {"name": "s1", "population": "orders", "dimensions": ["orders.status"], "metrics": [m("sum(orders.amount)", "rev")]}

#: case → the stages of a query-backed dataset; the law reads its last stage.
CASES: dict[str, list[dict[str, Any]]] = {
    "relationship-path": [_orders(dimensions=["orders.customers.name"], metrics=["count(orders.*)"])],
    "computed-dimension": [_orders(dimensions=["upper(orders.status)"], metrics=["sum(orders.amount)"])],
    "time-dimension-granularity": [_orders(
        time_dimensions=[{"field": "orders.created_at", "granularity": "month"}], metrics=["orders.revenue"])],
    "time-dimension-two-granularities": [_orders(
        time_dimensions=[{"field": "orders.created_at", "granularity": "month"},
                         {"field": "orders.created_at", "granularity": "year"}], metrics=["count(orders.*)"])],
    "time-dimension-aliased-sibling": [_orders(
        time_dimensions=[{"field": "orders.created_at", "granularity": "month", "alias": "m"},
                         {"field": "orders.created_at", "granularity": "year"}], metrics=["count(orders.*)"])],
    "time-dimension-expression": [_orders(
        time_dimensions=["date_trunc('month', orders.created_at)"], metrics=["count(orders.*)"])],
    "simple-metric": [_orders(dimensions=["orders.status"], metrics=["sum(orders.amount)", "count(orders.*)"])],
    "composite-metric": [_orders(dimensions=["orders.status"], metrics=["sum(orders.amount) / count(orders.*)"])],
    "explicit-aliases": [_orders(dimensions=[{"field": "orders.status", "alias": "st"}],
                                 metrics=[m("sum(orders.amount)", "rev")])],
    "deduplicated": [_orders(dimensions=["orders.status", "orders.status"],
                             metrics=["sum(orders.amount)", "sum(orders.amount)"])],
    "anchorless-injected-alias": [_orders(
        dimensions=["orders.status"], metrics=[m("sum(orders.amount) / count(customers.*)", "amount_sum_customers_count")])],
    "anchorless-unaliased": [_orders(dimensions=["orders.status"], metrics=["sum(orders.amount) / count(customers.*)"])],
    "stage-over-stage": [S1, {"population": "s1", "dimensions": ["s1.status"], "metrics": [m("sum(s1.rev)", "rev")]}],
    "aggregate-over-expression": [_orders(dimensions=["orders.status"], metrics=[
        "sum(orders.amount * 2)", "max(iif(orders.amount > 1, orders.amount, 0))", "sum(abs(orders.amount))",
        "max(-orders.amount)"])],
    "aggregate-over-a-reached-expression": [_orders(dimensions=["orders.status"],
                                                    metrics=["max(customers.score * 2)"])],
    "partitioned-aggregate-over-expression": [_orders(dimensions=["orders.status"],
                                                      metrics=["sum(orders.amount * 2, partition_by=orders.status)"])],
    "filtered-aggregate-over-expression": [_orders(dimensions=["orders.status"], metrics=[
        "sum(orders.amount * 2) FILTER (WHERE orders.status = 'x')"])],
    "joined-references": [_oc(dimensions=["o.status", "c.name"])],
    "joined-computed-dimension": [_oc(dimensions=["upper(c.name)"], metrics=["sum(o.amount)"])],
    "joined-unnamed-metrics": [_oc(dimensions=["o.status"], metrics=["sum(o.amount)", "max(c.score)"])],
    "joined-time-dimension": [_oc(time_dimensions=[{"field": "o.created_at", "granularity": "month"}],
                                  metrics=["sum(o.amount)"])],
    "joined-aliased-entries": [_oc(dimensions=[{"field": "c.name", "alias": "cust"}, "o.status"],
                                   metrics=[m("sum(o.amount)", "rev")])],
    "joined-nested": [{"population": _OC_NESTED, "dimensions": ["o.status", "c.name"], "metrics": ["sum(o2.amount)"]}],
    "joined-case-variant-alias": [_oc(dimensions=["O.status", "C.name"])],
    "joined-quoted-alias": [_oc(dimensions=['"o".status', "c.name"])],
}


@pytest.fixture(params=BACKENDS)
async def engine(request):
    async with orders_engine(request.param) as eng:
        yield eng


@pytest.mark.parametrize("case", sorted(CASES))
async def test_static_output_names_equal_the_compiled_stage_schema(engine: SlayerQueryEngine, case: str) -> None:
    stages = [SlayerQuery.model_validate(s) for s in CASES[case]]
    expanded = await engine.expand_query_backed_dataset(
        SlayerDataset(name=f"law_{case.replace('-', '_')}", data_source="test", source_queries=stages))
    assert set(stage_output_names(stages[-1], datasets=DATASETS)) == {f.name for f in expanded.fields}


_NESTED = "sum(orders.amount, partition_by=sum(orders.amount, partition_by=orders.status))"
_MONTH = [{"field": "orders.created_at", "granularity": "month"}]
_BUCKETED = "coalesce(date_trunc('day', orders.created_at), orders.created_at)"

#: Every name-tree node kind and position, over ``tests/_dev2598_fixtures.py``.
NAMER_CASES: dict[str, list[dict[str, Any]]] = {
    "shapes": [_orders(dimensions=["orders.region"], metrics=[
        "sum(orders.amount - 1)", "sum(orders.amount - 1) * 2",
        "sum(orders.amount - 1) FILTER (WHERE orders.status = 'ok')", "count(iif(orders.amount > 30, 1, 0))",
        "sum(orders.amount - sum(orders.amount, partition_by=orders.region))", "count(orders.*)"])],
    "aggregate-parameters": [_orders(metrics=["weighted_avg(orders.amount, weight=sum(orders.amount * orders.id))",
                                              "weighted_avg(orders.amount, weight=sum(orders.amount * 2))",
                                              "percentile(orders.amount, 0.9)"])],
    "bucketed-partition-keys": [_orders(
        time_dimensions=[*_MONTH, {"field": "orders.created_at", "granularity": "year"}],
        metrics=["sum(orders.amount, partition_by=date_trunc('month', orders.created_at))",
                 "sum(orders.amount, partition_by=date_trunc('year', orders.created_at))"])],
    "bucketed-dimensions": [_orders(
        dimensions=[_BUCKETED], time_dimensions=[{"field": "coalesce(orders.shipped_at, orders.created_at)",
                                                  "granularity": "month"}], metrics=["count(orders.*)"])],
    "saved-metric-direct": [_orders(dimensions=["orders.grp"],
                                    metrics=["orders.rev * 2", "sum(orders.amount, partition_by=orders.grp)"])],
    "saved-metric-joined": [_orders(dimensions=["orders.region"], metrics=["customers.ncust * 2"])],
    "saved-metric-nested": [_orders(time_dimensions=_MONTH, metrics=["cumsum(orders.rev)"])],
    "saved-metric-parameter": [_orders(metrics=["weighted_avg(orders.amount, weight=orders.wt)"])],
    "written-parameters": [_orders(metrics=["wsum(orders.amount)", "wsum(orders.amount, weight=orders.id)"])],
    "routed": [_orders(dimensions=["orders.region"], metrics=["sum(customers.hr.population)"])],
    "alias-hop": [_orders(dimensions=["orders.region"], metrics=["sum(customers.regions.population)",
                                                                 "sum(customers.regions.population) * 2"])],
    "short-form": [_orders(dimensions=["orders.region"], metrics=["sum(regions.population) * 2"])],
    "no-common-anchor": [_orders(metrics=["sum(orders.amount) / count(customers.*)",
                                          "sum(orders.amount - customers.region_id)", "count(customers.*) * 2"])],
    "templates": [_orders(dimensions=["orders.region"], metrics=[
        "sum(orders.amount) * {k} / 100", "sum(orders.amount) FILTER (WHERE orders.amount > {k})"])],
    "folded": [_orders(dimensions=["orders.status"], metrics=[_NESTED, f"{_NESTED} * 2"])],
    "transforms": [_orders(time_dimensions=_MONTH, metrics=[
        "cumsum(sum(orders.amount))", "time_shift(sum(orders.amount), -1, 'year')",
        "rank(sum(orders.amount), direction='desc')", "ntile(sum(orders.amount), n=4)"])],
    "stage-over-stage": [
        {"name": "s1", "population": "orders", "dimensions": ["orders.region"],
         "metrics": ["sum(orders.amount - 1) * 2"]},
        {"population": "s1", "dimensions": ["s1.region"], "metrics": ["max(s1.amount_1_sum_2) * 2"]}],
}


@pytest.fixture(params=BACKENDS)
async def namer(request):
    async with namer_engine(request.param) as eng:
        yield eng


async def _expanded_names(engine: SlayerQueryEngine, case: str) -> tuple[set[str], set[str]]:
    stages = [SlayerQuery.model_validate(s) for s in NAMER_CASES[case]]
    expanded = await engine.expand_query_backed_dataset(SlayerDataset(
        name=f"law_{case.replace('-', '_')}", data_source="test", source_queries=stages, query_variables={"k": 2}))
    return set(stage_output_names(stages[-1], datasets=namer_datasets())), {f.name for f in expanded.fields}


@pytest.mark.parametrize("case", sorted(NAMER_CASES))
async def test_static_names_equal_compiled_names_over_every_node_kind(namer: SlayerQueryEngine, case: str) -> None:
    static, compiled = await _expanded_names(namer, case)
    assert static == compiled


async def test_an_alias_hop_is_spelled_by_its_canonical_route(namer: SlayerQueryEngine) -> None:
    static, compiled = await _expanded_names(namer, "alias-hop")
    assert {"customers__hr__population_sum", "customers__hr__population_sum_2"} <= static == compiled


def test_a_stored_stage_offers_its_columns_read_over_its_datasets() -> None:
    """Qualifying a stored stage reads an earlier stage's columns as compiled: an alias hop by its canonical route."""
    stage = SlayerQuery.model_validate(NAMER_CASES["alias-hop"][0])
    names = _population_names(host=None, stage=stage, datasets=namer_datasets())
    assert names is not None
    assert "customers__hr__population_sum" in names.fields


_HOP = "customers__hr__population_sum"


async def test_the_slayer_sql_catalog_reads_stage_columns_over_its_datasets(namer: SlayerQueryEngine) -> None:
    stage = NAMER_CASES["alias-hop"][0]
    await namer.create_dataset_from_query(stage, name="hop")
    catalog = StorageCatalog(namer.storage)
    model = next(m for m in await catalog.models() if "hop" in m.datasets)
    assert _HOP in (await catalog.dataset(model=model, name="hop")).fields
    assert _HOP in catalog.stage_columns(stage)


async def test_legacy_anchors_read_a_stage_population_over_its_datasets(namer: SlayerQueryEngine) -> None:
    stages = [SlayerQuery.model_validate({**NAMER_CASES["alias-hop"][0], "name": "s1"}),
              SlayerQuery.model_validate({"population": "s1", "metrics": [f"max(s1.{_HOP})"]})]
    anchors = await anchor_names(namer.storage, stages, data_source=None)
    assert _HOP in anchors.fields["s1"]
