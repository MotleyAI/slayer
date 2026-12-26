"""Filters restrict the rows a dimension is read through by association (spec: queries/semantics › Filters restrict
every home of an inferred query)."""

from __future__ import annotations

from collections.abc import AsyncGenerator
from pathlib import Path
from typing import Any, Literal

import pytest

from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from tests._dev2015_fixtures import bucket_key
from tests._dev2212_fixtures import BACKENDS, rows, run, seed_engine, table
from tests._linkage_seed import OID, OS, SID, linkage_engine
from tests._slayer_sql_shop import shop_engine

ST, DAY = "orders.status", "orders.created_at"
BY_DAY = {"field": DAY, "granularity": "day"}
RPC = {"metric": "revenue_per_customer", "alias": "r"}


Backend = Literal["sqlite", "duckdb"]


@pytest.fixture(params=BACKENDS)
def backend(request: pytest.FixtureRequest) -> Backend:
    return request.param


@pytest.fixture
async def shop(backend: Backend, tmp_path: Path) -> AsyncGenerator[SlayerQueryEngine]:
    async with shop_engine(tmp_path, backend=backend) as engine:
        yield engine


def _by_day(resp: SlayerResponse, first: str) -> list[tuple]:
    return sorted((r[first], str(r[DAY])[:10], r["r"]) for r in resp.data)


# --------------------------------------------------------------------------- #
# The spec's scenarios on the shop seed; each fails on main with the extra rows.
# --------------------------------------------------------------------------- #
async def test_a_filter_on_the_dimension_a_second_home_reads_by_association(shop: SlayerQueryEngine) -> None:
    resp = await run(shop, dimensions=[ST], filters=["orders.status = 'paid'"],
                     metrics=["customers.customer_count", "orders.revenue"])
    assert table(resp, ST, "customers.customer_count", "orders.revenue") == rows(("paid", 3, 276.5))


async def test_a_date_range_on_the_dimension_a_second_home_reads_by_association(shop: SlayerQueryEngine) -> None:
    resp = await run(shop, dimensions=[ST], metrics=[RPC],
                     time_dimensions=[{**BY_DAY, "date_range": ["2024-02-10", "2024-03-15"]}])
    assert _by_day(resp, ST) == [("open", "2024-03-09", 60.0), ("paid", "2024-02-14", 120.0)]


async def test_a_filter_on_another_field_of_the_rows_a_dimension_is_read_through(shop: SlayerQueryEngine) -> None:
    resp = await run(shop, dimensions=[ST], time_dimensions=[BY_DAY], metrics=[RPC], filters=["orders.amount > 100"])
    assert _by_day(resp, ST) == [("open", "2024-05-18", 210.0), ("paid", "2024-02-14", 120.0)]


async def test_an_aggregate_inside_a_dimension_read_by_association(shop: SlayerQueryEngine) -> None:
    band = {"field": "iif(sum(orders.amount, partition_by=orders.status) > 150, 'h', 'l')", "alias": "band"}
    resp = await run(shop, dimensions=[band], time_dimensions=[{**BY_DAY, "date_range": ["2024-02"]}], metrics=[RPC])
    assert _by_day(resp, "band") == [("l", "2024-02-02", 12.0), ("l", "2024-02-14", 120.0)]


# --------------------------------------------------------------------------- #
# Edge cases on the Appendix B seed (C4 has no order; visits and returns are further branches of customers)
# --------------------------------------------------------------------------- #
CC, REV = "customers.customer_count", "orders.total_revenue"


def _cells(resp: SlayerResponse, metric: str) -> dict[Any, Any]:
    return {r[ST]: r[metric] for r in resp.data}


async def _assert_union_of_each_metric_alone(engine: SlayerQueryEngine, *, filters: list[str]) -> None:
    both = await run(engine, dimensions=[ST], metrics=[CC, REV], filters=filters)
    alone = {m: _cells(await run(engine, dimensions=[ST], metrics=[m], filters=filters), m) for m in (CC, REV)}
    assert set(_cells(both, CC)) == set(alone[CC]) | set(alone[REV])
    for m, own in alone.items():
        assert {k: _cells(both, m)[k] for k in own} == own


# Fail on main: a `completed` row (0, NULL) neither metric supplies.
@pytest.mark.parametrize("predicate", [
    pytest.param("orders.status is null or orders.status = 'open'", id="keeps-the-unmatched-row"),
    pytest.param("orders.amount > 100 or visits.visit_id is not null", id="dimension-rows-and-a-second-branch"),
])
async def test_rows_are_the_union_of_each_metric_alone(backend: str, predicate: str) -> None:
    async with seed_engine(backend) as eng:
        await _assert_union_of_each_metric_alone(eng, filters=[predicate])


SPINE_JAN_FEB = [{"field": "time_spine.timestamp", "granularity": "month", "date_range": ["2025-01-01", "2025-02-28"]}]
PRIO = "tickets.priority"


# Pass on main: the cells read no key through the filtered dataset, or a branch of _cells_filters this change keeps.
@pytest.mark.parametrize("kw, expected", [
    pytest.param({"filters": ["visits.visit_id is not null"]}, [(None, 1, None), ("open", 1, 300)], id="visits-exists"),
    pytest.param({"filters": ["returns.amount > 20"]}, [("completed", 1, 100), ("open", 1, 200)],
                 id="returns-exists"),
])
async def test_a_filter_on_a_dataset_the_cells_read_no_key_through(backend: str, kw: dict, expected: list) -> None:
    async with seed_engine(backend) as eng:
        resp = await run(eng, dimensions=[ST], metrics=[CC, REV], **kw)
    assert table(resp, ST, CC, REV) == rows(*expected)


@pytest.mark.parametrize("predicate, expected", [
    pytest.param("orders.amount > 100", [("open", "high", 2, 500), ("open", "low", 2, 500)], id="across-the-anchor"),
    pytest.param("tickets.priority = 'low'", [("completed", "low", 2, 150), ("open", "low", 2, 500)],
                 id="on-the-product-group"),
])
async def test_product_anchor_cells(backend: str, predicate: str, expected: list) -> None:
    async with seed_engine(backend) as eng:
        resp = await run(eng, dimensions=[ST, PRIO], metrics=[CC, REV], filters=[predicate])
    assert table(resp, ST, PRIO, CC, REV) == rows(*expected)


async def test_spine_backed_cells(backend: str) -> None:
    async with seed_engine(backend) as eng:
        resp = await run(eng, dimensions=[ST], time_dimensions=SPINE_JAN_FEB, metrics=[CC, REV],
                         filters=["orders.amount > 60"])
    got = sorted((r[ST], bucket_key(r["time_spine.timestamp"]), r[CC], r[REV]) for r in resp.data)
    assert got == [("completed", "2025-01", 1, 100.0), ("completed", "2025-02", 0, None),
                   ("open", "2025-01", 0, None), ("open", "2025-02", 2, 500.0)]


@pytest.mark.parametrize("predicate, expected", [
    ("supplies.cost > 2", [("O1", "S2", 6.0), ("O1", "S3", 10.0), ("O2", "S3", 5.0)]),
    ("orders.ordered_at >= '2025-02-01'", [("O2", "S3", 5.0)]),
    ("items.sku = 'B'", [("O1", "S3", 5.0), ("O2", "S3", 5.0)]),
], ids=["supplies", "orders", "items"])
async def test_linkage_cells(backend: str, predicate: str, expected: list) -> None:
    async with linkage_engine(backend) as eng:
        resp = await run(eng, dimensions=[OID, SID], metrics=[{"metric": OS, "alias": "v"}], filters=[predicate])
    assert table(resp, OID, SID, "v") == rows(*expected)
