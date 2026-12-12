"""A saved-metric reference written in another case keys and names its stage column by the declared spelling
(specs: queries/identifier-case, queries/saved-measures)."""

from __future__ import annotations

from collections.abc import AsyncGenerator, AsyncIterator
from contextlib import asynccontextmanager

import pytest

from slayer.core.models import DatasetMetric, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine

from tests._dev2187_fixtures import BACKENDS, orders_engine
from tests._dev2598_fixtures import _seed, customers_dataset, orders_dataset, regions_dataset
from tests._engine_helpers import seeded_exec_engine


@pytest.fixture(params=BACKENDS)
async def engine(request) -> AsyncIterator[SlayerQueryEngine]:
    async with orders_engine(request.param) as eng:
        yield eng


async def _columns(engine: SlayerQueryEngine, *metrics: str) -> list[str]:
    return (await engine.execute({"population": "orders", "metrics": list(metrics)})).columns


async def _stage_columns(engine: SlayerQueryEngine, *metrics: str) -> list[str]:
    stage = SlayerQuery.model_validate({"population": "orders", "metrics": list(metrics)})
    expanded = await engine.expand_query_backed_dataset(
        SlayerDataset(name="staged", data_source="test", source_queries=[stage]))
    return [f.name for f in expanded.fields]


#: reference → (result key, stage column name).
REFERENCES = {
    "orders.REVENUE": ("orders.revenue", "revenue"),
    "ORDERS.REVENUE": ("orders.revenue", "revenue"),
    "orders.CUSTOMERS.AOV": ("orders.customers.aov", "customers__aov"),
    "CUSTOMERS.AOV": ("customers.aov", "customers__aov"),
    "customers.AOV": ("customers.aov", "customers__aov"),
}


@pytest.mark.parametrize("reference", sorted(REFERENCES))
async def test_a_saved_metric_keys_by_its_declared_spelling(engine: SlayerQueryEngine, reference: str) -> None:
    key, _column = REFERENCES[reference]
    assert await _columns(engine, reference) == [key]


@pytest.mark.parametrize("reference", sorted(REFERENCES))
async def test_a_stage_names_a_saved_metric_column_by_its_declared_spelling(
        engine: SlayerQueryEngine, reference: str) -> None:
    _key, column = REFERENCES[reference]
    assert await _stage_columns(engine, reference) == [column]


@asynccontextmanager
async def _hops_engine(dialect: str) -> AsyncGenerator[SlayerQueryEngine]:
    """``orders → customers -hr→ regions``, ``regions`` saving ``pop``."""
    regions = regions_dataset()
    regions = regions.model_copy(update={"metrics": [*regions.metrics,
                                                     DatasetMetric(name="pop", expression="sum(population)")]})
    async with seeded_exec_engine(dialect=dialect, seed=_seed,
                                  datasets=[orders_dataset(), customers_dataset(), regions]) as (eng, _db):
        yield eng


@pytest.fixture(params=BACKENDS)
async def hops(request) -> AsyncIterator[SlayerQueryEngine]:
    async with _hops_engine(request.param) as eng:
        yield eng


#: a saved metric two hops from ``orders`` → (result key, stage column name).
HOP_REFERENCES = {
    "REGIONS.POP": ("regions.pop", "regions__pop"),
    "CUSTOMERS.HR.POP": ("customers.hr.pop", "customers__hr__pop"),
    "orders.CUSTOMERS.HR.POP": ("orders.customers.hr.pop", "customers__hr__pop"),
    "ORDERS.CUSTOMERS.REGIONS.POP": ("orders.customers.hr.pop", "customers__hr__pop"),
}


@pytest.mark.parametrize("reference", sorted(HOP_REFERENCES))
async def test_a_saved_metric_over_two_hops_takes_its_declared_spelling(hops: SlayerQueryEngine, reference: str) -> None:
    key, column = HOP_REFERENCES[reference]
    assert await _columns(hops, reference) == [key]
    assert await _stage_columns(hops, reference) == [column]


@pytest.mark.parametrize(("variants", "key"), [
    (("orders.REVENUE", "orders.revenue"), "orders.revenue"),
    (("orders.CUSTOMERS.AOV", "orders.customers.aov"), "orders.customers.aov"),
    (("CUSTOMERS.AOV", "customers.aov"), "customers.aov"),
], ids=["direct", "routed", "short-form"])
async def test_case_variant_saved_metric_references_share_one_key(
        engine: SlayerQueryEngine, variants: tuple[str, ...], key: str) -> None:
    resp = await engine.execute({"population": "orders", "metrics": list(variants)})
    assert resp.columns == [key]
    assert len(resp.data) == 1
