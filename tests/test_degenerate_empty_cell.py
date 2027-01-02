"""Spec: queries/time-spine › A spine month beside its axis column at the same grain: a degenerate re-aggregation off
the diagonal reads its aggregation over its one operand cell, each inner aggregate at its empty value."""

from __future__ import annotations

import datetime
from collections.abc import AsyncGenerator
from typing import Any, Optional

import pytest
import pytest_asyncio

from slayer.core.models import Aggregation
from slayer.engine.query_engine import SlayerQueryEngine
from tests._dev2212_fixtures import DS, seed_engine
from tests._ossie_gate import IN_PROCESS
from tests._slayer_sql_fixtures import MODULE_LOOP, Backend, assert_rows


@pytest.fixture(scope="module", params=IN_PROCESS, name="backend")
def backend_fixture(request: pytest.FixtureRequest) -> str:
    return request.param


@pytest_asyncio.fixture(scope="module", loop_scope="module", name="seed")
async def seed_fixture(backend: Backend) -> AsyncGenerator[SlayerQueryEngine]:
    async with seed_engine(backend) as engine:
        yield engine


SPINE = {"field": "time_spine.timestamp", "granularity": "month", "date_range": ["2025-01-01", "2025-02-28"]}
QUERY = {"dimensions": ["customers.region", "tickets.priority"],
         "time_dimensions": [SPINE, {"field": "orders.ordered_at", "granularity": "month"}]}
#: (region, ordered month) → its orders' total.
ORDERED = {("EAST", 1): 150.0, ("EAST", 2): 200.0, ("WEST", 2): 300.0}


def _month(m: int) -> datetime.datetime:
    return datetime.datetime(2025, m, 1)


def _rows(*, on: Any, off: Optional[float]) -> list[tuple[Any, ...]]:
    return [(region, priority, _month(spine), _month(ordered), (on(total) if spine == ordered else off))
            for (region, ordered), total in ORDERED.items() for priority in ("high", "low") for spine in (1, 2)]


CASES = {
    "sum over coalesce": ("sum(coalesce(sum(orders.amount), 0))", lambda t: t, 0.0),
    "min over coalesce to 7": ("min(coalesce(sum(orders.amount), 7))", lambda t: t, 7.0),
    "max with no coalesce": ("max(sum(orders.amount))", lambda t: t, None),
    "count over coalesce": ("count(coalesce(sum(orders.amount), 0))", lambda _t: 1, 1),
    "sum over arithmetic": ("sum(coalesce(sum(orders.amount), 0) * 2 + 1)", lambda t: t * 2 + 1, 1.0),
    "sum over a difference": ("sum(500 - coalesce(sum(orders.amount), 0))", lambda t: 500 - t, 500.0),
    "NULL through arithmetic": ("max(sum(orders.amount) + 1)", lambda t: t + 1, None),
}


@MODULE_LOOP
@pytest.mark.parametrize("name", list(CASES))
async def test_an_off_diagonal_cell_reads_the_operand_at_its_empty_values(
        seed: SlayerQueryEngine, backend: str, name: str) -> None:
    metric, on, off = CASES[name]
    response = await seed.execute({**QUERY, "metrics": [{"metric": metric, "alias": "v"}]})
    assert_rows(response, _rows(on=on, off=off), backend=backend, ordered=False)


@MODULE_LOOP
async def test_a_filtered_outer_aggregation_folds_no_constant(seed: SlayerQueryEngine, backend: str) -> None:
    """Whether an off-diagonal cell passes the outer ``FILTER`` is unknown: it reads the outer aggregation's own empty
    value."""
    response = await seed.execute({**QUERY, "metrics": [
        {"metric": "count(coalesce(sum(orders.amount), 0)) FILTER (WHERE customers.region = 'WEST')", "alias": "v"}]})
    rows = [(region, priority, _month(spine), _month(ordered), int(spine == ordered and region == "WEST"))
            for region, ordered in ORDERED for priority in ("high", "low") for spine in (1, 2)]
    assert_rows(response, rows, backend=backend, ordered=False)


@MODULE_LOOP
async def test_a_declared_inner_aggregation_folds_no_constant(seed: SlayerQueryEngine, backend: str) -> None:
    """A declared aggregation's value over no rows is unknown: the cell reads the outer aggregation's own empty value."""
    orders = await seed.storage.get_dataset("orders", data_source=DS)
    assert orders is not None
    declared = orders.model_copy(update={"aggregations": [
        *orders.aggregations, Aggregation(name="zsum", expression="COALESCE(SUM({value}), 0)")]})
    await seed.save_dataset(declared)
    try:
        response = await seed.execute({**QUERY, "metrics": [
            {"metric": "min(coalesce(zsum(orders.amount), 7))", "alias": "v"}]})
    finally:
        await seed.save_dataset(orders)
    assert_rows(response, _rows(on=lambda t: t, off=None), backend=backend, ordered=False)
