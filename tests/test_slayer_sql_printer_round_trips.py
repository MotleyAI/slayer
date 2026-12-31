"""Spec: lang/printer › a query printed with the catalog it runs on converts back to a query generating the same
SQL, and no statement holds the deprecated setting."""

from __future__ import annotations

from collections.abc import AsyncGenerator
from typing import Any

import pytest
import pytest_asyncio

from slayer.core.query import SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine
from tests import _composite_shop
from tests._slayer_sql_fixtures import MODULE_LOOP, scott_engine
from tests._slayer_sql_printing import (
    AGGREGATIONS, ALIASED_DATASET, JOINED_AGGREGATIONS, PLACEHOLDERS, SHARED_COLUMN_NAME, SHOP_JOIN,
    STAGE_READING_A_LATER_STAGE, converted, printed_on, round_trip_problem_on,
)
from tests._slayer_sql_roundtrip import round_trip_problem
from tests._slayer_sql_shop import shop_engine

HOW = pytest.mark.parametrize("catalog", [True, False], ids=["with a catalog", "with no catalog"])


@pytest_asyncio.fixture(scope="module", loop_scope="module", name="scott")
async def _scott(tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[SlayerQueryEngine]:
    async with scott_engine("duckdb", tmp_path_factory.mktemp("scott")) as engine:
        yield engine


@pytest_asyncio.fixture(scope="module", loop_scope="module", name="shop")
async def _shop(tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[SlayerQueryEngine]:
    async with shop_engine(tmp_path_factory.mktemp("shop")) as engine:
        yield engine


@pytest_asyncio.fixture(scope="module", loop_scope="module", name="desk")
async def _desk(tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[SlayerQueryEngine]:
    """The composite shop, ``order_desk`` holding its own metric ``total``."""
    definition = _composite_shop.edited(_composite_shop.order_desk_def(),
                                        metrics=[{"name": "total", "expression": "sum(orders.amount)"}])
    async with _composite_shop.shop_engine("duckdb", tmp_path_factory.mktemp("desk"),
                                           composites=[definition]) as engine:
        yield engine


async def _problem(engine: SlayerQueryEngine, query: Any, *, catalog: bool) -> str | None:
    """Why ``query`` does not round-trip, printed with ``engine``'s catalog or with none."""
    if catalog:
        return await round_trip_problem_on(engine, query)
    return await round_trip_problem(engine, query)


# --------------------------------------------------------------------------- #
# Each aggregate shape and each clause, on one dataset and on a join
# --------------------------------------------------------------------------- #
def _clauses(population: Any, *, d: str, f: str) -> dict[str, Any]:
    """One query per aggregate shape and clause over ``population``, grouped by ``d``, aggregating ``f``'s fields."""
    base = {"population": population, "dimensions": [d]}
    return {
        "sum of a field": {**base, "metrics": [f"sum({f}.amount)"]},
        "count star": {**base, "metrics": ["count(*)"]},
        "a nested aggregate": {**base, "metrics": [f"avg(sum({f}.amount))"]},
        "filter": {**base, "metrics": [f"sum({f}.amount) FILTER (WHERE {f}.discount > 1)"]},
        "a window over an aggregate": {**base, "metrics": [f"sum(sum({f}.amount)) OVER ()"]},
        "where, having, order, limit and offset": {
            **base, "metrics": [f"sum({f}.amount)"], "filters": [f"{f}.status <> 'void'", f"sum({f}.amount) > 10"],
            "order": [{"field": f"sum({f}.amount)", "direction": "desc"}], "limit": 2, "offset": 1},
        "qualify": {**base, "metrics": [f"sum({f}.amount)"],
                    "filters": [f"rank() OVER (ORDER BY sum({f}.amount) DESC) <= 2"]},
        "an order key the query does not return": {**base, "metrics": [f"sum({f}.amount)"],
                                                   "order": [{"field": "count(*)", "direction": "desc"}]},
    }


SHAPES: dict[str, Any] = {
    **{f"one dataset: {k}": v for k, v in _clauses("orders", d="orders.status", f="orders").items()},
    **{f"a join: {k}": v for k, v in _clauses(SHOP_JOIN, d="c.region", f="o").items()},
    **{f"aggregation: {k}": q for k, (q, _) in AGGREGATIONS.items()},
    "a stage reading a later stage": STAGE_READING_A_LATER_STAGE,
    "stage items sharing a column name": SHARED_COLUMN_NAME,
}


@MODULE_LOOP
@HOW
@pytest.mark.parametrize("name", sorted(SHAPES))
async def test_a_shape_round_trips(shop: SlayerQueryEngine, name: str, catalog: bool) -> None:
    assert await _problem(shop, SHAPES[name], catalog=catalog) is None


SCOTT_SHAPES: dict[str, Any] = {
    "an aggregation over a joined population": JOINED_AGGREGATIONS,
    "one aliased dataset": ALIASED_DATASET,
    "an aliased dataset with a metric": {"population": {"dataset": "emp", "alias": "e", "joins": []},
                                         "dimensions": ["e.deptno"], "metrics": ["sum(e.sal)", "e.emp_count"]},
}


@MODULE_LOOP
@HOW
@pytest.mark.parametrize("name", sorted(SCOTT_SHAPES))
async def test_a_scott_shape_round_trips(scott: SlayerQueryEngine, name: str, catalog: bool) -> None:
    assert await _problem(scott, SCOTT_SHAPES[name], catalog=catalog) is None


@MODULE_LOOP
async def test_one_aliased_dataset_converts_back_to_its_aliased_population(scott: SlayerQueryEngine) -> None:
    [back] = await converted(scott, await printed_on(scott, ALIASED_DATASET))
    population = SlayerQuery.model_validate(back).model_dump(mode="json")["population"]
    assert population == SlayerQuery.model_validate(ALIASED_DATASET).model_dump(mode="json")["population"]


# --------------------------------------------------------------------------- #
# A metric that is one reference
# --------------------------------------------------------------------------- #
SINGLETON = {"name": "s", "population": "emp", "metrics": [{"metric": "emp.avg_sal", "alias": "v"}]}
GROUPED_STAGE = {"name": "s", "population": "orders", "dimensions": ["orders.status"],
                 "metrics": [{"metric": "sum(orders.amount)", "alias": "total"}]}
RAW_STAGE = {"name": "s", "population": "orders", "dimensions": ["orders.id", "orders.status"],
             "distinct_dimension_values": False}
#: Name → (the engine fixture, the query).
ONE_REFERENCE: dict[str, tuple[str, Any]] = {
    "a dataset metric": ("shop", {"population": "orders", "metrics": ["orders.revenue"]}),
    "a dataset metric by a dimension": ("shop", {"population": "orders", "dimensions": ["orders.status"],
                                                 "metrics": ["orders.revenue"]}),
    "a dataset metric over a join": ("shop", {"population": SHOP_JOIN, "metrics": ["o.revenue"]}),
    "a dataset metric over a join by a dimension": ("shop", {"population": SHOP_JOIN, "dimensions": ["c.region"],
                                                             "metrics": ["o.revenue"]}),
    # A grouped stage's column is a metric only beside itself as a dimension.
    "a stage column": ("shop", [GROUPED_STAGE, {"population": "s", "metrics": ["s.total"],
                                                "dimensions": ["s.status", {"field": "s.total", "alias": "t"}]}]),
    "a metric a raw-row stage carries": ("shop", [RAW_STAGE, {"population": "s", "metrics": ["s.revenue"]}]),
    "a metric a raw-row stage carries by a dimension": (
        "shop", [RAW_STAGE, {"population": "s", "dimensions": ["s.status"], "metrics": ["s.revenue"]}]),
    "a singleton's field": ("scott", [SINGLETON, {"population": "emp", "metrics": ["s.v"]}]),
    "a singleton's field by a dimension": ("scott", [SINGLETON, {"population": "emp", "dimensions": ["emp.deptno"],
                                                                 "metrics": ["s.v"]}]),
    "a composite's metric": ("desk", {"population": "order_desk", "metrics": ["order_desk.total"]}),
    "a composite's metric by a dimension": ("desk", {"population": "order_desk", "metrics": ["order_desk.total"],
                                                     "dimensions": ["order_desk.customers.tier"]}),
    "a model-scoped metric": ("shop", {"population": "orders", "metrics": ["revenue_per_customer"]}),
    "a model-scoped metric by a dimension": ("shop", {"population": "orders", "dimensions": ["orders.status"],
                                                      "metrics": ["revenue_per_customer"]}),
}


@MODULE_LOOP
@HOW
@pytest.mark.parametrize("name", sorted(ONE_REFERENCE))
async def test_a_one_reference_metric_round_trips(shop: SlayerQueryEngine, scott: SlayerQueryEngine,
                                                  desk: SlayerQueryEngine, name: str, catalog: bool) -> None:
    fixture, query = ONE_REFERENCE[name]
    engine = {"shop": shop, "scott": scott, "desk": desk}[fixture]
    assert await _problem(engine, query, catalog=catalog) is None


# --------------------------------------------------------------------------- #
# Placeholders in strings
# --------------------------------------------------------------------------- #
@MODULE_LOOP
@HOW
@pytest.mark.parametrize("name", sorted(PLACEHOLDERS))
async def test_a_placeholder_in_a_string_round_trips(shop: SlayerQueryEngine, name: str, catalog: bool) -> None:
    query, _ = PLACEHOLDERS[name]
    assert await _problem(shop, query, catalog=catalog) is None


@MODULE_LOOP
@pytest.mark.parametrize("name", sorted(PLACEHOLDERS))
async def test_a_placeholder_in_a_string_keeps_its_variables(shop: SlayerQueryEngine, name: str) -> None:
    query, _ = PLACEHOLDERS[name]
    [back] = await converted(shop, await printed_on(shop, query))
    assert SlayerQuery.model_validate(back).variables == SlayerQuery.model_validate(query).variables
