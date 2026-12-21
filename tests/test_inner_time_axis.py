"""A time-ordered transform over an inner level steps along that level's finer bucket, on SQLite and DuckDB.

Specs: queries/transforms › The time axis of an inner level; queries/type-errors › The time-axis violation is a type
error, not an unimplemented feature.
"""

from __future__ import annotations

from collections.abc import AsyncIterator

import pytest
import pytest_asyncio

from slayer.core.errors import TimeAxisError
from slayer.engine.query_engine import SlayerQueryEngine

from tests._dev1835_fixtures import make_shipped_exec_engine
from tests._dev2015_fixtures import BACKENDS, spine_engine, spine_td
from tests._module_engines import MODULE_LOOP, checked
from tests._relative_grain_fixtures import (
    FILLED_DAY,
    JAN_BOUNDS,
    MONTH,
    OD,
    R,
    by_months,
    by_regions,
    cells,
    query,
    refused,
    seed_datasets,
)


@pytest_asyncio.fixture(scope="module", loop_scope="module", params=BACKENDS)
async def engine(request: pytest.FixtureRequest) -> AsyncIterator[SlayerQueryEngine]:
    """The spine seed: orders (c1, 01-10, 100), (c2, 01-20, 50), (c1, 02-05, 70)."""
    async with checked(spine_engine(request.param, datasets=seed_datasets())) as eng:
        yield eng


@pytest.fixture(params=BACKENDS)
async def shipped(request: pytest.FixtureRequest) -> AsyncIterator[SlayerQueryEngine]:
    """Orders with two time columns, ``ordered_at`` and ``shipped_at``."""
    async for e in make_shipped_exec_engine(request):
        yield e


@MODULE_LOOP
class TestInnerAxis:
    async def test_an_inner_day_level_inside_a_month_query_steps_by_day(self, engine) -> None:
        resp = await engine.execute(query(f"max(change({FILLED_DAY}))", time_dimensions=[
            spine_td(granularity="month", date_range=["2025-01-01", "2025-01-31"])]))
        assert cells(resp, by=["time_spine.timestamp"]) == {"2025-01": 100.0}

    async def test_an_inner_day_level_with_no_time_dimension(self, engine) -> None:
        assert await by_regions(engine, f"max(cumsum({FILLED_DAY}))", filters=JAN_BOUNDS) == {"N": 100.0, "S": 50.0}

    async def test_an_operand_adding_no_bucket_keeps_the_query_bucket(self, engine) -> None:
        rel = await by_months(engine, "max(cumsum(sum(orders.amount, partition_by=plus(orders.customer_id))))")
        absolute = await by_months(engine, f"max(cumsum(sum(orders.amount, partition_by=[{MONTH}, orders.customer_id])))")
        assert rel == absolute == {"2025-01": 100.0, "2025-02": 170.0}

    async def test_a_top_level_transform_keeps_the_query_active_bucket(self, engine) -> None:
        tds = [{"field": OD, "granularity": "month", "alias": "m"}, {"field": OD, "granularity": "day", "alias": "d"}]
        resp = await engine.execute(query("cumsum(sum(orders.amount))", time_dimensions=tds, main_time_dimension="m"))
        assert cells(resp, by=["m", "d"], width=10) == {
            ("2025-01-01", "2025-01-10"): 150.0, ("2025-01-01", "2025-01-20"): 150.0,
            ("2025-02-01", "2025-02-05"): 220.0,
        }

    async def test_an_inner_level_without_a_time_column_names_the_partition_by_remedy(self, engine) -> None:
        err = await refused(engine, query("max(cumsum(sum(orders.amount, partition_by=plus(orders.customer_id))))",
                                          dimensions=[R]), error=TimeAxisError)
        assert "partition_by" in str(err)

    async def test_inner_buckets_without_a_finest_one_are_refused(self, engine) -> None:
        buckets = "plus(date_trunc('week', orders.order_date), date_trunc('month', orders.order_date))"
        err = await refused(engine, query(f"max(cumsum(sum(orders.amount, partition_by={buckets})))",
                                          time_dimensions=[{"field": OD, "granularity": "year"}]), error=TimeAxisError)
        assert "week" in str(err)

    async def test_an_inner_month_bucket_is_the_axis_of_a_query_without_time_dimensions(self, engine) -> None:
        got = await by_regions(engine, f"max(cumsum(sum(orders.amount, partition_by=plus({MONTH}))))")
        assert got == {"N": 170.0, "S": 50.0}


async def test_two_time_columns_and_no_time_dimension(shipped) -> None:
    days = "plus(date_trunc('day', orders.ordered_at), date_trunc('day', orders.shipped_at))"
    err = await refused(shipped, query(f"max(cumsum(sum(orders.amount, partition_by={days})))",
                                       dimensions=["orders.region"]), error=TimeAxisError)
    assert "main_time_dimension" in str(err)
