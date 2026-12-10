"""An aggregate read by another aggregate, or as a coordinate aligning its cells, answers from any population.

Spec: queries/semantics › An aggregate read by another aggregate answers from any population.
Data: ``tests/_cohort_fixtures.py``.
"""

from __future__ import annotations

import re
from collections.abc import AsyncGenerator

import pytest
import pytest_asyncio

from slayer.engine.query_engine import SlayerQueryEngine
from tests._cohort_fixtures import BACKENDS, INDEX, POPULATIONS, cells, cohort_engine, cohort_query, run
from tests._module_engines import MODULE_LOOP, checked

COHORT_INDEX = "lineitem.revenue / first(lineitem.revenue)"
RANGED = {k: v for k, v in INDEX.items() if k[0] in ("1992", "1993")}


@pytest_asyncio.fixture(scope="module", loop_scope="module", params=BACKENDS)
async def engine(request: pytest.FixtureRequest) -> AsyncGenerator[SlayerQueryEngine]:
    async with checked(cohort_engine(request.param)) as e:
        yield e


@MODULE_LOOP
@pytest.mark.parametrize("population", POPULATIONS)
async def test_a_cohort_index_rooted_anywhere(engine: SlayerQueryEngine, population: str | None) -> None:
    resp = await run(engine, cohort_query(COHORT_INDEX, population=population, cohort_range=True))
    assert cells(resp, "first_order_year", "order_year") == RANGED


@MODULE_LOOP
@pytest.mark.parametrize("population", POPULATIONS)
async def test_the_cohort_index_without_the_date_range(engine: SlayerQueryEngine, population: str | None) -> None:
    resp = await run(engine, cohort_query(COHORT_INDEX, population=population))
    assert cells(resp, "first_order_year", "order_year") == INDEX


@MODULE_LOOP
@pytest.mark.parametrize("cohort_range", [True, False], ids=["ranged", "unranged"])
async def test_the_cohort_aggregate_has_one_producer(engine: SlayerQueryEngine, cohort_range: bool) -> None:
    resp = await run(engine, cohort_query(COHORT_INDEX, population="orders", cohort_range=cohort_range), dry_run=True)
    assert resp.sql is not None
    assert len(re.findall(r"\bMIN\(", resp.sql, flags=re.IGNORECASE)) == 1, resp.sql
