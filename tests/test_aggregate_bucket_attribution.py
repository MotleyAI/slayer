"""A time bucket of an aggregate is attributed by the aggregate's grain.

Spec: queries/time-dimensions › A time bucket of an aggregate is attributed by the aggregate's grain.
Data: ``tests/_cohort_fixtures.py``.
"""

from __future__ import annotations

from collections.abc import AsyncGenerator
from typing import Any

import pytest
import pytest_asyncio

from slayer.engine.query_engine import SlayerQueryEngine
from tests._cohort_fixtures import (
    BACKENDS, COHORT, POPULATIONS, REVENUE, cells, cohort_engine, cohort_query, run, year,
)
from tests._dev1841_fixtures import associated_warnings
from tests._module_engines import MODULE_LOOP, checked

REVENUE_METRIC = "lineitem.revenue"
ORDER_YEAR = {"field": "orders.order_date", "granularity": "year", "alias": "order_year"}


@pytest_asyncio.fixture(scope="module", loop_scope="module", params=BACKENDS)
async def engine(request: pytest.FixtureRequest) -> AsyncGenerator[SlayerQueryEngine]:
    async with checked(cohort_engine(request.param)) as e:
        yield e


@MODULE_LOOP
@pytest.mark.parametrize("population", POPULATIONS)
async def test_a_cohort_year_is_attributed_from_a_determining_home(engine: SlayerQueryEngine,
                                                                   population: str | None) -> None:
    resp = await run(engine, cohort_query(REVENUE_METRIC, population=population))
    assert associated_warnings(resp) == []
    assert cells(resp, "first_order_year", "order_year") == REVENUE


@MODULE_LOOP
async def test_the_earliest_cohorts_first_year_is_all_revenue_of_that_year(engine: SlayerQueryEngine) -> None:
    cohort = await run(engine, cohort_query(REVENUE_METRIC, population="orders"))
    by_year = await run(engine, {"population": "orders", "time_dimensions": [ORDER_YEAR],
                                 "metrics": [{"metric": REVENUE_METRIC, "alias": "x"}]})
    assert cells(cohort, "first_order_year", "order_year")[("1992", "1992")] == cells(by_year, "order_year")[("1992",)]


@MODULE_LOOP
@pytest.mark.parametrize("population", POPULATIONS)
async def test_the_error_mode_answers(engine: SlayerQueryEngine, population: str | None) -> None:
    resp = await run(engine, cohort_query(REVENUE_METRIC, population=population, to_many_handling="error"))
    assert cells(resp, "first_order_year", "order_year") == REVENUE


@MODULE_LOOP
@pytest.mark.parametrize("spelling", [
    f"date_trunc('year', {COHORT})",
    f"date_trunc('year', coalesce({COHORT}, DATE '1900-01-01'))",
], ids=["date_trunc", "date_trunc_of_a_row_level_expression"])
@pytest.mark.parametrize("population", POPULATIONS)
async def test_every_bucketing_spelling(engine: SlayerQueryEngine, population: str | None, spelling: str) -> None:
    query: dict[str, Any] = {"dimensions": [{"field": spelling, "alias": "first_order_year"}],
                             "time_dimensions": [ORDER_YEAR], "metrics": [{"metric": REVENUE_METRIC, "alias": "x"}]}
    if population is not None:
        query["population"] = population
    resp = await run(engine, query)
    assert associated_warnings(resp) == []
    assert cells(resp, "first_order_year", "order_year") == REVENUE


UNDETERMINED = "min(lineitem.ship_date, partition_by=lineitem.part_key)"


@MODULE_LOOP
@pytest.mark.parametrize("bucketed", [True, False], ids=["bucketed", "unbucketed"])
async def test_an_undetermined_grain_still_associates(engine: SlayerQueryEngine, bucketed: bool) -> None:
    """Part keys span orders: the orders home does not determine the shipped-first date."""
    entry: Any = ({"field": UNDETERMINED, "granularity": "year", "alias": "c"} if bucketed
                  else {"field": UNDETERMINED, "alias": "c"})
    query = {"population": "orders", "metrics": [{"metric": "sum(orders.total_price)", "alias": "x"}],
             **({"time_dimensions": [entry]} if bucketed else {"dimensions": [entry]})}
    resp = await run(engine, query)
    assert len(associated_warnings(resp)) == 1
    assert {year(r["c"]) for r in resp.data} == {"1992"}


@pytest.mark.parametrize("population", POPULATIONS)
async def test_an_attributed_bucket_takes_no_association_step(population: str | None) -> None:
    """With the lineitem → orders hop trusted, the default SQL is the error mode's: nothing is associated."""
    default_query = cohort_query(REVENUE_METRIC, population=population)
    strict_query = cohort_query(REVENUE_METRIC, population=population, to_many_handling="error")
    async with cohort_engine("duckdb", trusted=True) as e:
        default = await run(e, default_query, dry_run=True)
        strict = await run(e, strict_query, dry_run=True)
        answers = [cells(await run(e, q), "first_order_year", "order_year") for q in (default_query, strict_query)]
    assert default.sql == strict.sql
    assert answers == [REVENUE, REVENUE]
