"""``E FILTER (WHERE c)`` conditions every aggregation inside ``E`` that reads rows, at any depth.

Spec: aggregations/functional-form › FILTER applies to every aggregate-valued term. ``orders`` data:
``tests/_dev2420_fixtures.py``; city totals A 45, B 60, C 50, D 60, of ok orders A 45, B 40, C 25, D 60.
"""

from __future__ import annotations

from collections.abc import AsyncGenerator
from typing import Any

import pytest
import pytest_asyncio

from slayer.core.errors import AggregationFilterError
from slayer.core.models import DatasetMetric
from slayer.core.query import SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine
from tests._dev2420_fixtures import (
    BACKENDS, ORDERS_METRICS, assert_same_outcome, by_key, cross_engine, orders_engine, outcome,
)
from tests._module_engines import MODULE_LOOP, checked

OK = "orders.status = 'ok'"
F = f" FILTER (WHERE {OK})"
BY_CITY = "sum(orders.amount, partition_by=orders.city)"
COUNT_BY_CITY = "count(orders.*, partition_by=orders.city)"

SHARED = pytest_asyncio.fixture(scope="module", loop_scope="module", params=BACKENDS)


@SHARED
async def local(request: pytest.FixtureRequest) -> AsyncGenerator[SlayerQueryEngine]:
    metrics = [*ORDERS_METRICS, DatasetMetric(name="tot", expression="SUM(SUM(amount)) OVER ()")]
    async with checked(orders_engine(request.param, metrics=metrics)) as engine:
        yield engine


@SHARED
async def cross(request: pytest.FixtureRequest) -> AsyncGenerator[SlayerQueryEngine]:
    async with checked(cross_engine(request.param)) as engine:
        yield engine


def _q(dimension: str, term: str, *, population: str = "orders") -> dict[str, Any]:
    return {"population": population, "dimensions": [dimension], "metrics": [{"metric": term, "alias": "x"}]}


#: Shape → (dimension, the term with FILTER, its formula with the condition on every aggregation that reads rows).
SHAPES: dict[str, tuple[str, str, str]] = {
    "weight_of_cells": ("orders.region", f"(weighted_avg({BY_CITY}, weight={COUNT_BY_CITY})){F}",
                        f"weighted_avg({BY_CITY}{F}, weight=({COUNT_BY_CITY}){F})"),
    "other_of_cells": ("orders.region", f"(corr({BY_CITY}, other={BY_CITY})){F}",
                       f"corr({BY_CITY}{F}, other=({BY_CITY}){F})"),
    "measure_window_metric": ("orders.region", f"orders.tot{F}", f"SUM(SUM(orders.amount){F}) OVER ()"),
    "measure_window": ("orders.region", f"(SUM(SUM(orders.amount)) OVER ()){F}",
                       f"SUM(SUM(orders.amount){F}) OVER ()"),
    "aggregate_partition_key": ("orders.city", f"(sum(orders.amount, partition_by={BY_CITY})){F}",
                                f"sum(orders.amount, partition_by={BY_CITY}{F}){F}"),
    "window_partition_key": ("orders.city", f"(SUM(SUM(orders.amount)) OVER (PARTITION BY SUM(orders.amount))){F}",
                             f"SUM(SUM(orders.amount){F}) OVER (PARTITION BY SUM(orders.amount){F})"),
    "window_order_key": ("orders.city", f"(SUM(SUM(orders.amount)) OVER (ORDER BY SUM(orders.amount))){F}",
                         f"SUM(SUM(orders.amount){F}) OVER (ORDER BY SUM(orders.amount){F})"),
    "transform_partition_key": (
        "orders.city", f"(rank(sum(orders.amount), partition_by=sum(orders.amount), direction='desc')){F}",
        f"rank(sum(orders.amount){F}, partition_by=sum(orders.amount){F}, direction='desc')"),
    "nested_filter_over_cells": (
        "orders.region", f"((weighted_avg({BY_CITY}, weight={COUNT_BY_CITY})) FILTER (WHERE orders.amount > 20)){F}",
        f"(weighted_avg({BY_CITY}, weight={COUNT_BY_CITY})) FILTER (WHERE orders.amount > 20 AND {OK})"),
    "conjoined_over_cells": (
        "orders.region", f"(weighted_avg({BY_CITY}, weight={COUNT_BY_CITY})) FILTER (WHERE orders.amount > 20 AND {OK})",
        f"weighted_avg({BY_CITY} FILTER (WHERE orders.amount > 20 AND {OK}), "
        f"weight=({COUNT_BY_CITY}) FILTER (WHERE orders.amount > 20 AND {OK}))"),
}

#: Shape → the written-out value per dimension member.
VALUES: dict[str, dict[tuple[Any, ...], tuple[Any, ...]]] = {
    "weight_of_cells": {("North",): (round(125 / 3, 6),), ("South",): (42.5,)},
    "other_of_cells": {("North",): (1.0,), ("South",): (1.0,)},
    "measure_window_metric": {("North",): (170.0,), ("South",): (170.0,)},
    "measure_window": {("North",): (170.0,), ("South",): (170.0,)},
    "aggregate_partition_key": {("A",): (45.0,), ("B",): (40.0,), ("C",): (25.0,), ("D",): (60.0,)},
    "window_partition_key": {("A",): (45.0,), ("B",): (40.0,), ("C",): (25.0,), ("D",): (60.0,)},
    "window_order_key": {("A",): (110.0,), ("B",): (65.0,), ("C",): (25.0,), ("D",): (170.0,)},
    "transform_partition_key": {("A",): (1,), ("B",): (1,), ("C",): (1,), ("D",): (1,)},
    "nested_filter_over_cells": {("North",): (45.0,), ("South",): (42.5,)},
    "conjoined_over_cells": {("North",): (45.0,), ("South",): (42.5,)},
}


@MODULE_LOOP
@pytest.mark.parametrize("shape", list(SHAPES))
async def test_a_filtered_term_equals_its_formula_filtered_at_every_depth(local: SlayerQueryEngine, shape: str) -> None:
    dimension, term, longhand = SHAPES[shape]
    hand = await outcome(local, _q(dimension, longhand))
    assert hand.error is None, hand
    if shape != "nested_filter_over_cells":
        assert by_key(hand, dimension) == VALUES[shape]
    name = await outcome(local, _q(dimension, term))
    assert_same_outcome(name, hand, same_sql=False)
    assert by_key(name, dimension) == VALUES[shape]


@MODULE_LOOP
@pytest.mark.parametrize("term", [
    f"(SUM(orders.amount) OVER ()){F}",
    f"(ROW_NUMBER() OVER (ORDER BY orders.amount)){F}",
], ids=["row_level_aggregate_window", "row_level_ranking"])
async def test_a_row_level_window_is_refused(local: SlayerQueryEngine, term: str) -> None:
    query = SlayerQuery.model_validate(_q("orders.region", term))
    with pytest.raises(AggregationFilterError, match="holds none"):
        await local.execute(query, dry_run=True)


@MODULE_LOOP
@pytest.mark.parametrize(("population", "dimension", "condition"), [
    ("orders", "customers.tier", "customers.tier = 'gold'"),
    ("customers", "customers.tier", "orders.status = 'ok'"),
], ids=["joined_to_one", "fanning"])
async def test_a_condition_on_another_dataset_is_judged_as_for_the_written_out_form(
        cross: SlayerQueryEngine, population: str, dimension: str, condition: str) -> None:
    by_tier = "sum({m}, partition_by=customers.tier)"
    source = "orders.amount" if population == "orders" else "customers.spend"
    cells = by_tier.format(m=source)
    count = f"count({population}.*, partition_by=customers.tier)"
    term = f"(weighted_avg({cells}, weight={count})) FILTER (WHERE {condition})"
    hand = f"weighted_avg({cells} FILTER (WHERE {condition}), weight=({count}) FILTER (WHERE {condition}))"
    name = await outcome(cross, _q(dimension, term, population=population))
    assert_same_outcome(name, await outcome(cross, _q(dimension, hand, population=population)), same_sql=False)
    if population == "orders":
        assert name.error is None, name
