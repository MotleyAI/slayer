"""Spec: queries/references › an alias may equal another entry's field name."""

from __future__ import annotations

import copy
from collections.abc import AsyncGenerator
from typing import Any

import pytest
import pytest_asyncio

from slayer.core.errors import NameCollisionError
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from slayer.engine.slayer_sql import convert
from tests._ossie_gate import IN_PROCESS
from tests._slayer_sql_fixtures import MODULE_LOOP, Backend, run
from tests._slayer_sql_roundtrip import round_trip_problem, sql_difference
from tests._slayer_sql_shop import shop_engine


@pytest.fixture(scope="module", params=IN_PROCESS, name="backend")
def backend_fixture(request: pytest.FixtureRequest) -> str:
    return request.param


@pytest_asyncio.fixture(scope="module", loop_scope="module", name="shop")
async def shop_fixture(backend: Backend, tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[SlayerQueryEngine]:
    async with shop_engine(tmp_path_factory.mktemp(f"shop_{backend}"), backend=backend) as engine:
        yield engine


STATUS = "orders.status"
REGION_AS_STATUS = {"field": "customers.region", "alias": "status"}
TIER = "customers.tier"
TIER_BY_PATH = "orders.orders_to_customers.tier"
DAY = [{"field": "orders.created_at", "granularity": "day"}]
MONTH = [{"field": "orders.created_at", "granularity": "month"}]
SPINE = [{"field": "time_spine.timestamp", "granularity": "month", "date_range": ["2024-01-01", "2024-06-30"]}]
CUMSUM = "cumsum(sum(orders.amount))"
SHIFT = "time_shift(sum(orders.amount), -1)"
REAGG = "avg(sum(orders.amount, partition_by=orders.customer_id))"
BY_TIER = [{"field": TIER}]
BY_REGION = [{"field": "customers.region"}]

FIRST = {"dimensions": [STATUS, REGION_AS_STATUS], "time_dimensions": DAY, "metrics": [CUMSUM, "max(customers.tier)"]}
FIRST_SQL = ("SELECT orders.status, customers.region AS status, date_trunc('day', orders.created_at), "
             "cumsum(sum(orders.amount)), max(customers.tier) GROUP BY 1, 2, 3")

#: A query and the alias that equals another entry's field name.
ALIASED: dict[str, tuple[dict[str, Any], str]] = {
    "cumsum and a second dataset's aggregate": (FIRST, "status"),
    "a shifted metric": ({"dimensions": [STATUS, REGION_AS_STATUS], "time_dimensions": MONTH, "metrics": [SHIFT]},
                         "status"),
    "a time dimension aliased as a field": (
        {"dimensions": [STATUS], "time_dimensions": [{**MONTH[0], "alias": "status"}], "metrics": [SHIFT]}, "status"),
    "a dimension aliased as the time field": (
        {"dimensions": [{"field": "customers.region", "alias": "created_at"}], "time_dimensions": MONTH,
         "metrics": [SHIFT]}, "created_at"),
    "an order key the query does not return": (
        {"dimensions": [STATUS, REGION_AS_STATUS], "metrics": ["orders.revenue"], "order": BY_TIER}, "status"),
    "cumsum and a model-scoped metric": (
        {"dimensions": [STATUS, REGION_AS_STATUS], "time_dimensions": DAY,
         "metrics": [CUMSUM, "revenue_per_customer"]}, "status"),
    "a shifted model-scoped metric": (
        {"dimensions": [STATUS, REGION_AS_STATUS], "time_dimensions": MONTH,
         "metrics": ["time_shift(revenue_per_customer, -1)"]}, "status"),
    "a shifted metric over the spine": (
        {"population": "orders", "dimensions": [STATUS, REGION_AS_STATUS], "time_dimensions": SPINE,
         "metrics": [SHIFT]}, "status"),
    "a change": ({"dimensions": [STATUS, REGION_AS_STATUS], "time_dimensions": MONTH,
                  "metrics": ["change(sum(orders.amount))"]}, "status"),
    "first": ({"dimensions": [STATUS, REGION_AS_STATUS], "time_dimensions": MONTH,
               "metrics": ["first(orders.amount)"]}, "status"),
    "filters on rows and on an aggregate": (
        {**FIRST, "filters": ["orders.amount > 10", "sum(orders.amount) > 20"]}, "status"),
    # Regression guards: these ran before the builder owned its names.
    "operand cells [guard]": ({"dimensions": [STATUS, REGION_AS_STATUS],
                               "metrics": ["sum(orders.amount)", "max(customers.tier)"]}, "status"),
    "an outer re-aggregation [guard]": ({"dimensions": [STATUS, REGION_AS_STATUS], "metrics": [REAGG]}, "status"),
    "an outer re-aggregation by month [guard]": (
        {"dimensions": [STATUS, REGION_AS_STATUS], "time_dimensions": MONTH, "metrics": [REAGG]}, "status"),
    "a re-aggregated shift [guard]": (
        {"dimensions": [STATUS, REGION_AS_STATUS], "time_dimensions": MONTH,
         "metrics": ["avg(time_shift(sum(orders.amount), -1))"]}, "status"),
    "a second dataset's aggregate over the spine [guard]": (
        {"population": "orders", "dimensions": [STATUS, REGION_AS_STATUS], "time_dimensions": SPINE,
         "metrics": ["sum(orders.amount)", "max(customers.tier)"]}, "status"),
}
#: Queries projecting ``customers.tier`` under both spellings; the rest of each query.
TWICE: dict[str, dict[str, Any]] = {
    "a shifted metric": {"time_dimensions": MONTH, "metrics": [SHIFT]},
    "cumsum and a second dataset's aggregate": {"time_dimensions": DAY, "metrics": [CUMSUM, "max(customers.tier)"]},
    "an order key the query does not return": {"metrics": ["orders.revenue"], "order": BY_REGION},
    "a shifted model-scoped metric": {"time_dimensions": MONTH, "metrics": ["time_shift(revenue_per_customer, -1)"]},
    "filters on two datasets": {"time_dimensions": MONTH, "metrics": [SHIFT],
                                "filters": ["orders.amount > 10", "customers.region <> 'US'"]},
    "a model-scoped metric [guard]": {"metrics": ["revenue_per_customer"]},
    "an outer re-aggregation [guard]": {
        "metrics": ["avg(sum(orders.amount, partition_by=[customers.tier, orders.customer_id]))"]},
}
# The spine-rows producer is reached by none of these shapes on the shop catalog.


def _twin(query: dict[str, Any], alias: str) -> dict[str, Any]:
    """``query`` with ``alias`` replaced by ``r``."""
    twin = copy.deepcopy(query)
    for entry in (*twin.get("dimensions", []), *twin.get("time_dimensions", [])):
        if isinstance(entry, dict) and entry.get("alias") == alias:
            entry["alias"] = "r"
    return twin


def _rows(response: SlayerResponse, *, rename: dict[str, str] | None = None,
          drop: str | None = None) -> list[list[tuple[str, Any]]]:
    """The rows as a multiset of ``(key, value)`` lists, keys renamed and one dropped."""
    rename = rename or {}
    rows = [[(rename.get(k, k), row[k]) for k in response.columns if k != drop] for row in response.data]
    return sorted(rows, key=repr)


def _grain_size(query: dict[str, Any]) -> int:
    return len(query.get("dimensions", [])) + len(query.get("time_dimensions", []))


async def _plain_keys(engine: SlayerQueryEngine, query: dict[str, Any]) -> list[str]:
    """The grain's result keys in ``query`` without transforms."""
    plain = {k: v for k, v in query.items() if k != "order"} | {"metrics": ["count(orders.*)"]}
    return (await engine.execute(plain)).columns[:_grain_size(query)]


@MODULE_LOOP
@pytest.mark.parametrize("name", list(ALIASED))
async def test_an_aliased_query_returns_its_twins_rows(shop: SlayerQueryEngine, name: str) -> None:
    query, alias = ALIASED[name]
    twin = await shop.execute(_twin(query, alias))
    assert twin.data
    response = await shop.execute(query)
    assert response.columns == [alias if c == "r" else c for c in twin.columns]
    assert response.columns[:_grain_size(query)] == await _plain_keys(shop, query)
    assert _rows(response) == _rows(twin, rename={"r": alias})


@MODULE_LOOP
async def test_each_entry_keeps_its_own_column(shop: SlayerQueryEngine) -> None:
    response = await shop.execute(FIRST)
    assert response.columns[:2] == ["orders.status", "status"]
    assert {row["orders.status"] for row in response.data} == {"paid", "void", "open"}
    assert {row["status"] for row in response.data} == {"EU", "US", "APAC", None}


@MODULE_LOOP
@pytest.mark.parametrize("name", list(TWICE))
async def test_one_value_spelled_twice(shop: SlayerQueryEngine, name: str) -> None:
    rest = TWICE[name]
    query = {"dimensions": [TIER, TIER_BY_PATH], **rest}
    solo = await shop.execute({"dimensions": [TIER], **rest})
    assert solo.data
    response = await shop.execute(query)
    assert response.columns == [TIER, TIER_BY_PATH, *solo.columns[1:]]
    assert all(row[TIER] == row[TIER_BY_PATH] for row in response.data)
    assert _rows(response, drop=TIER_BY_PATH) == _rows(solo)


@MODULE_LOOP
@pytest.mark.parametrize("name", list(ALIASED))
async def test_an_aliased_query_round_trips(shop: SlayerQueryEngine, name: str) -> None:
    assert await round_trip_problem(shop, ALIASED[name][0]) is None


@MODULE_LOOP
@pytest.mark.parametrize("name", list(TWICE))
async def test_a_twice_spelled_query_round_trips(shop: SlayerQueryEngine, name: str) -> None:
    assert await round_trip_problem(shop, {"dimensions": [TIER, TIER_BY_PATH], **TWICE[name]}) is None


@MODULE_LOOP
async def test_the_statement_names_its_columns_apart(shop: SlayerQueryEngine) -> None:
    response = await run(shop, FIRST_SQL)
    assert response.columns[:2] == ["status", "status_1"]
    native = await shop.execute(FIRST)
    assert _rows(response) == _rows(native, rename=dict(zip(native.columns, response.columns)))


@MODULE_LOOP
async def test_the_statement_generates_the_querys_sql(shop: SlayerQueryEngine) -> None:
    conversion = await convert(shop, FIRST_SQL, conformance="slayer", data_source=None)
    assert await sql_difference(shop, FIRST, [*conversion.queries]) is None


@MODULE_LOOP
async def test_a_named_stage_with_the_two_entries_stays_refused(shop: SlayerQueryEngine) -> None:
    stages = [{**FIRST, "name": "s"}, {"population": "s", "metrics": ["count(s.*)"]}]
    with pytest.raises(NameCollisionError) as raised:
        await shop.execute(stages)
    message = str(raised.value)
    assert "'orders.status'" in message and "'status'" in message and "alias" in message


@MODULE_LOOP
async def test_a_stage_keeps_its_column_names(shop: SlayerQueryEngine) -> None:
    stage = {"dimensions": [TIER, TIER_BY_PATH], "time_dimensions": MONTH, "metrics": [{"metric": SHIFT, "alias": "m"}]}
    final = {"population": "s", "metrics": ["max(s.m)"],
             "dimensions": ["s.customers__tier", "s.orders_to_customers__tier", "s.created_at"]}
    response = await shop.execute([{**stage, "name": "s"}, final])
    direct = await shop.execute(stage)
    assert sorted((list(row.values()) for row in response.data), key=repr) == sorted(
        (list(row.values()) for row in direct.data), key=repr)


@MODULE_LOOP
async def test_two_equal_aliases_stay_refused_guard(shop: SlayerQueryEngine) -> None:
    query = {"dimensions": [{"field": STATUS, "alias": "a"}, {"field": "customers.region", "alias": "a"}],
             "time_dimensions": MONTH, "metrics": [SHIFT]}
    with pytest.raises(NameCollisionError):
        await shop.execute(query)
