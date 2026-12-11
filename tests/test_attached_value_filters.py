"""A filter on an attached value the query does not project restricts every measure as the dimension route sliced.

Executed over ``tests/_attached_value_fixtures.py`` on SQLite and DuckDB (spec: queries/time-dimensions).
"""

from __future__ import annotations

from typing import Any, Callable, Optional

import pytest

from slayer.core.keys import FieldKey, walk_value_keys
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from tests._attached_value_fixtures import (
    COHORT,
    COHORT_FILTER,
    COHORT_YEAR,
    COUPON,
    MATRIX_FILTERS,
    ORDER_COUNT,
    RUSH,
    SPEND,
    Capture,
    attached_engine,
    install_capture,
    revenue_query,
    total,
)

DIALECTS = ["sqlite", "duckdb"]
DIMENSION_ROUTE = {"1992": 330.0, "1993": 80.0}


@pytest.fixture
def capture(monkeypatch: pytest.MonkeyPatch) -> Capture:
    return install_capture(monkeypatch)


async def _dimension_route(eng: SlayerQueryEngine, *, population: Optional[str]) -> dict[str, float]:
    resp = await eng.execute(revenue_query(population=population, dimensions=[{"field": COHORT_YEAR, "alias": "c"}]))
    return {str(r["c"])[:4]: float(r["rev"]) for r in resp.data}


@pytest.mark.parametrize("dialect", DIALECTS)
class TestCohortYearFilter:
    @pytest.mark.parametrize("population", ["orders", "lineitem", None])
    async def test_dimension_route(self, dialect: str, population: Optional[str]) -> None:
        async with attached_engine(dialect) as eng:
            assert await _dimension_route(eng, population=population) == DIMENSION_ROUTE

    async def test_filter_measured_on_a_child_dataset(self, dialect: str) -> None:
        async with attached_engine(dialect) as eng:
            resp = await eng.execute(revenue_query(population="orders", filter=[COHORT_FILTER]))
            assert total(resp) == 330.0 == (await _dimension_route(eng, population="orders"))["1992"]

    @pytest.mark.parametrize("population", ["lineitem", None])
    async def test_filter_under_every_population(self, dialect: str, population: Optional[str]) -> None:
        async with attached_engine(dialect) as eng:
            resp = await eng.execute(revenue_query(population=population, filter=[COHORT_FILTER]))
            assert total(resp) == 330.0 == (await _dimension_route(eng, population=population))["1992"]

    async def test_date_function_of_the_cohort(self, dialect: str) -> None:
        async with attached_engine(dialect) as eng:
            resp = await eng.execute(revenue_query(population="orders", filter=[f"year({COHORT}) = 1992"]))
            assert total(resp) == 330.0


FILTERED_COHORT = "min(orders.order_date, partition_by=orders.customer_key) FILTER (WHERE orders.order_key > 1)"
REAGG_FILTERED_COHORT = (f"(max({COHORT}, partition_by=orders.customer_key)) "
                         "FILTER (WHERE orders.order_key > 1)")


@pytest.mark.parametrize("dialect", DIALECTS)
async def test_time_dimension_over_a_reaggregated_cohort(dialect: str) -> None:
    async def by_year(eng: SlayerQueryEngine, field: str) -> dict[str, float]:
        resp = await eng.execute(revenue_query(
            population="orders", time_dimensions=[{"field": field, "granularity": "year", "alias": "f"}]))
        return {str(r["f"])[:4]: float(r["rev"]) for r in resp.data}

    async with attached_engine(dialect) as eng:
        # Cohorts over orders 2..5: customers 1 and 2 → 1993, customer 3 → 1992.
        assert await by_year(eng, REAGG_FILTERED_COHORT) == {"1992": 90.0, "1993": 320.0}
        assert await by_year(eng, REAGG_FILTERED_COHORT) == await by_year(eng, FILTERED_COHORT)
        assert await by_year(eng, f"max({COHORT}, partition_by=orders.customer_key)") == DIMENSION_ROUTE


def _sliced(resp: SlayerResponse, keep: Callable[[Any], bool]) -> float:
    return sum(float(r["rev"]) for r in resp.data if keep(r["c"]))


#: Per ``MATRIX_FILTERS`` case: (the filtered value as a dimension, the orders column it reads, the rows the filter
#: keeps, hand-computed revenue)
MATRIX: dict[str, tuple[str, str, Callable[[Any], bool], float]] = {
    "boolean-as-number": (RUSH, "is_rush", lambda v: v in (1, True), 80.0),
    "date-vs-timestamp": (COHORT, "order_date", lambda v: str(v)[:10] == "1993-02-01", 80.0),
    "integer": (ORDER_COUNT, "order_key", lambda v: int(v) == 2, 330.0),
    "decimal": (SPEND, "total_price", lambda v: float(v) > 100.5, 240.0),
    "null-only": (COUPON, "coupon", lambda v: v is None, 410.0),
}


@pytest.mark.parametrize("dialect", DIALECTS)
@pytest.mark.parametrize("case", list(MATRIX))
async def test_attached_value_of_any_type_read_where_the_filter_is_pushed(
    dialect: str, case: str, capture: Capture,
) -> None:
    dimension, column, keep, expected = MATRIX[case]
    async with attached_engine(dialect) as eng:
        filtered = await eng.execute(revenue_query(population="orders", filter=[MATRIX_FILTERS[case]]))
        pushed = [a for a in capture.typings if capture.read_outside_its_minting_plan(a)]
        assert len(pushed) == 1, "the filter is not pushed past its minting plan"
        original = capture.typings[pushed[0]].original
        assert column in {k.leaf for k in walk_value_keys(original) if isinstance(k, FieldKey)}, original
        sliced = await eng.execute(revenue_query(population="orders", dimensions=[{"field": dimension, "alias": "c"}]))
    assert total(filtered) == expected == _sliced(sliced, keep)
