"""A filter over attached constituents restricts by association across a fanning hop.

spec: queries/positions › A filter over attached constituents equals the computed-dimension route (fanning
row operand, mixed boolean predicates); queries/semantics › Filters restrict every home of an inferred query.
The constituent is computed over every order passing the aggregate-free filters, never per restricted row.
"""

from __future__ import annotations

import pytest

from slayer.core.query import QueryMetric, SlayerQuery

from tests._dev1997_fixtures import ABOVE_REGION_AVG, table
from tests._dev2212_fixtures import BACKENDS, rows, run, seed_engine
from tests._dev2212_fixtures import table as dev2212_table

CUSTOMER_MEASURES = [QueryMetric(metric="count(customers.*)", alias="n"),
                     QueryMetric(metric="sum(customers.spend)", alias="spend")]


def _customers(*filters: str) -> SlayerQuery:
    return SlayerQuery.model_validate(dict(population="customers", dimensions=["customers.tier"],
                                           metrics=CUSTOMER_MEASURES, filter=list(filters)))


class TestFanningRowOperand:
    async def test_each_customer_with_a_qualifying_order_is_kept_once(self, exec_engine) -> None:
        # Only c2's orders (3, 4) exceed their region's average over all orders; c2 counts once, not twice.
        got = table(await exec_engine.execute(_customers(ABOVE_REGION_AVG)))
        assert got == [{"customers.tier": "silver", "n": 1, "spend": 200.0}]

    async def test_equals_the_aggregate_free_restriction(self, exec_engine) -> None:
        got = table(await exec_engine.execute(_customers(ABOVE_REGION_AVG)))
        oracle = table(await exec_engine.execute(_customers("orders.id IN (3, 4)")))
        assert got == oracle

    async def test_negation_stays_one_existential_predicate(self, exec_engine) -> None:
        # Some order of c1 (rows 1, 2, 7) and of c3 (rows 5, 6) is not above its region's average; none of c2's.
        got = table(await exec_engine.execute(_customers(f"NOT ({ABOVE_REGION_AVG})")))
        assert got == [{"customers.tier": "gold", "n": 2, "spend": 150.0}]

    async def test_or_with_nullable_field(self, exec_engine) -> None:
        # c2 qualifies through rows 3/4, c3 through South; c1 has none (row 7 is NULL, rows 1/2 FALSE).
        predicate = f"{ABOVE_REGION_AVG} OR orders.region = 'South'"
        got = table(await exec_engine.execute(_customers(predicate)))
        assert {r["customers.tier"]: (r["n"], r["spend"]) for r in got} == {"gold": (1, 50.0), "silver": (1, 200.0)}


@pytest.fixture(params=BACKENDS)
def backend(request: pytest.FixtureRequest) -> str:
    return request.param


async def test_inferred_query_filter_over_an_attached_value_restricts_every_home(backend: str) -> None:
    # Region averages over all orders: EAST 116.67, WEST 300 — only O2 (C1, 200) passes. Returns are restricted
    # to C1 by association; the averages are not recomputed over the kept orders (EAST would become 200).
    async with seed_engine(backend) as eng:
        resp = await run(
            eng, dimensions=["customers.region"], metrics=["orders.total_revenue", "returns.total_returns"],
            filters=["orders.amount > avg(orders.amount, partition_by=customers.region)"],
        )
    assert dev2212_table(resp, "customers.region", "orders.total_revenue", "returns.total_returns") == rows(
        ("EAST", 200, 25),
    )


_ORDERS_BAND = "CASE WHEN sum(orders.amount, partition_by=customers.region) > 300 THEN 1 ELSE 0 END"
_CUSTOMERS_BAND = "CASE WHEN count(customers.*, partition_by=customers.region) > 1 THEN 1 ELSE 0 END"


@pytest.mark.parametrize("band", [_ORDERS_BAND, _CUSTOMERS_BAND], ids=["orders-band", "customers-band"])
async def test_semi_join_constituent_grained_by_an_attached_dimension(backend: str, band: str) -> None:
    # The constituent's grain member reads another attached value inside the returns home's semi-join; the band
    # groups orders as the region does, so the result equals the region-partitioned one above.
    async with seed_engine(backend) as eng:
        resp = await run(
            eng, dimensions=["customers.region", {"field": band, "alias": "band"}],
            metrics=["orders.total_revenue", "returns.total_returns"],
            filters=["orders.amount > avg(orders.amount, partition_by=band)"],
        )
    assert dev2212_table(resp, "customers.region", "orders.total_revenue", "returns.total_returns") == rows(
        ("EAST", 200, 25),
    )
