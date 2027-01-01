"""A degenerate re-aggregation in a cell its home producer lacks (a spine month beside its axis column, off the
diagonal) reads its aggregation over its one operand cell, each inner aggregate at its empty value."""

from __future__ import annotations

import datetime
from collections.abc import AsyncGenerator
from typing import Any, Optional

import pytest
import pytest_asyncio

from slayer.engine.query_engine import SlayerQueryEngine
from tests._dev2212_fixtures import seed_engine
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
}


@MODULE_LOOP
@pytest.mark.parametrize("name", list(CASES))
async def test_an_off_diagonal_cell_reads_the_operand_at_its_empty_values(
        seed: SlayerQueryEngine, backend: str, name: str) -> None:
    metric, on, off = CASES[name]
    response = await seed.execute({**QUERY, "metrics": [{"metric": metric, "alias": "v"}]})
    assert_rows(response, _rows(on=on, off=off), backend=backend, ordered=False)
