"""Spec: queries/joined-relations › References into a joined relation — the routes a path beyond an alias has under
either declaration: a self-join, a target that is also an alias, parallel relationships, the time axis, a stage
operand, an extension's relationship, a condition and ``as_of()``."""

from __future__ import annotations

from collections.abc import AsyncGenerator, Sequence
from typing import Any

import pytest
import pytest_asyncio

from slayer.core.enums import RelationshipCardinality
from slayer.core.errors import SlayerError
from slayer.core.models import DatasetRelationship, SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from tests import _conditioned_fixtures as cf
from tests._dev2501_fixtures import join, joined
from tests._list_fix_fixtures import DECLARED_ON, either_end_datasets, either_end_engine, either_end_fixture
from tests._slayer_sql_fixtures import MODULE_LOOP, assert_rows

shop = either_end_fixture()
conditioned = either_end_fixture("conditioned", condition="orders.amount > 6")

TAGGED = joined("customers", "c", {"type": "cross", "unnest": "c.tags", "alias": "e"})
ORDERS = joined("orders", "o", join("inner", "products", "p", on="p.id = 1"))
BY_TAG = {"population": TAGGED, "dimensions": ["e.e"], "order": [{"field": "e.e", "direction": "asc"}]}
BY_TIER = {"dimensions": ["c.tier"], "order": [{"field": "c.tier", "direction": "asc"}]}


def _asc(field: str, **extra: Any) -> list[dict[str, Any]]:
    return [{"field": field, "direction": "asc", **extra}]


async def _rows(engine: SlayerQueryEngine, query: Any, want: Sequence[Sequence[Any]]) -> SlayerResponse:
    response = await engine.execute(query)
    assert_rows(response, want, backend="duckdb")
    return response


@MODULE_LOOP
async def test_a_path_beyond_one_alias_of_a_self_join(shop: SlayerQueryEngine) -> None:
    population = joined("customers", "c", join("inner", "customers", "d", on="c.id = d.id"))
    await _rows(shop, {**BY_TIER, "population": population, "metrics": ["sum(d.orders.amount)"]},
                [("gold", 15.0), ("silver", 20.0)])


@MODULE_LOOP
async def test_a_path_beyond_an_alias_reads_that_aliass_rows(shop: SlayerQueryEngine) -> None:
    population = joined("customers", "c", join("inner", "customers", "d", on="c.id < d.id"))
    await _rows(shop, {**BY_TIER, "population": population, "metrics": ["sum(d.orders.amount)"]},
                [("gold", 20.0), ("silver", None)])


@MODULE_LOOP
async def test_a_path_whose_target_is_also_an_alias(shop: SlayerQueryEngine) -> None:
    population = joined("customers", "c", join("inner", "orders", "o", on="o.customer_id = c.id"))
    await _rows(shop, {**BY_TIER, "population": population, "metrics": ["sum(o.amount)", "sum(c.orders.amount)"]},
                [("gold", 15.0, 15.0), ("silver", 20.0, 20.0)])


# --------------------------------------------------------------------------- #
# Parallel relationships
# --------------------------------------------------------------------------- #
def _twice(declared_on: str) -> list[SlayerDataset]:
    """The either-end datasets, their relationship declared twice: ``placed`` and ``paid``."""
    out = []
    for dataset in either_end_datasets(declared_on):
        edges = [edge.model_copy(update={"name": name}) for edge in dataset.relationships for name in ("placed", "paid")]
        out.append(dataset.model_copy(update={"relationships": edges}))
    return out


@pytest_asyncio.fixture(scope="module", loop_scope="module", name="twice", params=DECLARED_ON)
async def twice_fixture(request: pytest.FixtureRequest,
                        tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[SlayerQueryEngine]:
    async with either_end_engine(tmp_path_factory.mktemp(f"twice_{request.param}"), request.param,
                                 datasets=_twice(request.param)) as engine:
        yield engine


async def _refusal(engine: SlayerQueryEngine, query: Any) -> SlayerError:
    with pytest.raises(SlayerError) as raised:
        await engine.execute(query)
    return raised.value


@MODULE_LOOP
@pytest.mark.parametrize(("plain", "aliased"), [
    ({"population": "customers", "dimensions": ["customers.tier"], "metrics": ["sum(customers.orders.amount)"]},
     {**BY_TAG, "metrics": ["sum(c.orders.amount)"]}),
    ({"population": "orders", "dimensions": ["orders.customers.name"], "metrics": ["count(*)"]},
     {"population": ORDERS, "dimensions": ["o.customers.name"], "metrics": ["count(*)"]}),
], ids=["to-many", "to-one"])
async def test_parallel_relationships_are_an_ambiguous_hop_as_on_a_plain_population(
        twice: SlayerQueryEngine, plain: dict[str, Any], aliased: dict[str, Any]) -> None:
    want, got = await _refusal(twice, plain), await _refusal(twice, aliased)
    assert type(got) is type(want), got
    for name in ("placed", "paid"):
        assert f"name='{name}'" in str(got), got


# --------------------------------------------------------------------------- #
# The time axis, a stage operand, an extension
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_a_joined_population_over_a_time_axis_is_unchanged(shop: SlayerQueryEngine) -> None:
    query = {"population": ORDERS, "time_dimensions": [{"field": "o.order_date", "granularity": "month"}],
             "metrics": ["sum(o.amount)", "count(*)"], "order": _asc("o.order_date")}
    response = await shop.execute(query)
    assert [(str(row["o.order_date"])[:7], row["o.amount_sum"], row["_count"]) for row in response.data] == [
        ("2024-01", 10.0, 1), ("2024-02", 20.0, 1), ("2024-03", 5.0, 1)]
    assert response.warnings == []


@MODULE_LOOP
async def test_an_alias_gains_no_path_through_the_time_spine(shop: SlayerQueryEngine) -> None:
    refused = await _refusal(shop, {"population": ORDERS, "dimensions": ["o.time_spine.timestamp"],
                                    "metrics": ["count(*)"]})
    assert type(refused).__name__ == "UnresolvableDimensionRelationshipError", refused
    assert "time_spine" in str(refused), refused


@MODULE_LOOP
async def test_a_path_past_a_stage_operands_alias(shop: SlayerQueryEngine) -> None:
    stage = {"name": "w", "population": "orders", "dimensions": ["orders.customer_id"],
             "metrics": [{"metric": "sum(orders.amount)", "alias": "tot"}]}
    reader = {"population": joined("w", "w", join("inner", "products", "p", on="p.id = 1")),
              "dimensions": ["w.customers.name"], "metrics": ["sum(w.tot)"], "order": _asc("w.customers.name")}
    await _rows(shop, [stage, reader], [("Ann", 15.0), ("Bob", 20.0)])


@MODULE_LOOP
async def test_an_extensions_relationship_past_an_alias(shop: SlayerQueryEngine) -> None:
    extension = {"dataset": "customers", "relationships": [{"to": "products", "from_columns": ["id"],
                                                            "to_columns": ["id"], "cardinality": "many_to_one"}]}
    await _rows(shop, {"population": TAGGED, "extensions": [extension], "dimensions": ["c.products.category"],
                       "metrics": ["count(*)"]}, [("a", 3)])


@pytest_asyncio.fixture(scope="module", loop_scope="module", name="referred", params=DECLARED_ON)
async def referred_fixture(request: pytest.FixtureRequest,
                           tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[SlayerQueryEngine]:
    """``customers`` also declares ``referrer``, a relationship to itself on ``id``."""
    referrer = DatasetRelationship(name="referrer", to="customers", from_columns=["id"], to_columns=["id"],
                                   cardinality=RelationshipCardinality.MANY_TO_ONE)
    datasets = [d.model_copy(update={"relationships": [*d.relationships, referrer]}) if d.name == "customers" else d
                for d in either_end_datasets(request.param)]
    async with either_end_engine(tmp_path_factory.mktemp(f"referred_{request.param}"), request.param,
                                 datasets=datasets) as engine:
        yield engine


@MODULE_LOOP
async def test_an_alias_keeps_its_datasets_relationship_to_itself(referred: SlayerQueryEngine) -> None:
    await _rows(referred, {"population": TAGGED, "dimensions": ["c.referrer.name"], "metrics": ["count(*)"],
                           "order": _asc("c.referrer.name")}, [("Ann", 2), ("Bob", 1)])


# --------------------------------------------------------------------------- #
# Conditions
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_a_to_many_relationship_keeps_its_condition(conditioned: SlayerQueryEngine) -> None:
    await _rows(conditioned, {**BY_TAG, "metrics": ["sum(c.orders.amount)", "count(*)"]},
                [("a", 10.0, 1), ("b", 30.0, 2)])


@MODULE_LOOP
async def test_a_to_one_relationship_keeps_its_condition(conditioned: SlayerQueryEngine) -> None:
    await _rows(conditioned, {"population": ORDERS, "dimensions": ["o.customers.name"],
                              "metrics": ["count(*)", "sum(o.amount)"],
                              "order": _asc("o.customers.name", nulls="last")},
                [("Ann", 1, 10.0), ("Bob", 1, 20.0), (None, 1, 5.0)])


async def test_a_relationship_reading_as_of_past_an_alias() -> None:
    population = joined("orders", "o", join("inner", "salgrade", "g", on="g.grade = 1"))
    dimension = "o.plan_at_sale.plan.name"
    async with cf.engine("duckdb") as engine:
        response = await engine.execute({"population": population, "dimensions": [dimension],
                                         "metrics": [{"metric": "sum(o.amount)", "alias": "revenue"}]})
    assert cf.by(response, dimension) == cf.PLAN_NAME_REVENUE
