"""Among the edges a stage inherits, a name names at most one.

Spec: queries/multi-stage › Stages inherit edges on pass-through keys; queries/extensions › Extensions are scoped to
their query object. The oracle for a named relationship is the same stages over the unnamed one.
"""

from __future__ import annotations

from typing import Any, Optional

import pytest

from slayer.core.errors import AmbiguousRelationshipPathError
from slayer.core.models import DatasetRelationship, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.core.scope import StageSchema
from slayer.engine.plan import plan_query
from slayer.engine.query_engine import SlayerResponse
from slayer.engine.stage_ordering import USER_STAGE_PREFIX
from slayer.ir.source_bundle import ResolvedSourceBundle

from tests import _conditioned_fixtures as cf
from tests._dev2219_fixtures import (
    DIALECTS,
    REVENUE_BY_ORDER_REGION,
    REVENUE_BY_REGION,
    by,
    column,
    customers,
    ext,
    m,
    orders,
    over,
    q,
    regions,
    rel,
    relationship_to,
    shop,
    with_datasets,
)

pytestmark = pytest.mark.parametrize("dialect", DIALECTS)

#: sum(s1.spend) by the status of each customer's orders (a customer counts once per status).
SPEND_BY_ORDER_STATUS = {"ok": 80.0, "new": 70.0, None: 7.0}
#: count(orders.*) by the spend of the order's customer.
ORDERS_BY_CUSTOMER_SPEND = {30.0: 3.0, 5.0: 1.0, 40.0: 1.0, 15.0: 1.0, None: 1.0}
#: Per order region id, the region whose id is that region's order count.
REGION_BY_ORDER_COUNT = {1: "East", 2: "South", 3: "North", None: "North"}

Stages = list[SlayerQuery | dict]


def _edge(name: Optional[str]) -> str:
    """The hop token of ``orders → customers`` named ``name``."""
    return name or "customers"


def _s1(name: Optional[str], *, alias: Optional[str] = None, metric: dict | None = None, **kw: Any) -> SlayerQuery:
    """``s1``: ``orders`` grouped by its customer's id, read through the relationship; ``spend = sum(amount)``."""
    key = f"orders.{_edge(name)}.id"
    kw.setdefault("dimensions", [{"field": key, "alias": alias} if alias else key])
    return q(name="s1", population="orders", metrics=[metric or m("sum(orders.amount)", "spend")], **kw)


def _spend(population: str, dimension: str, **kw: Any) -> SlayerQuery:
    return over(population, dimensions=[dimension], metric=f"sum({population}.spend)", **kw)


async def _run(dialect: str, stages: Stages, *, name: Optional[str], datasets: Optional[list] = None) -> SlayerResponse:
    async with shop(dialect, datasets or with_datasets(orders(customer_edge_name=name))) as engine:
        return await engine.execute(stages)


async def _totals(dialect: str, stages: Stages, *, name: Optional[str], key: str, value: str = "total",
                  datasets: Optional[list] = None) -> dict:
    return by(await _run(dialect, stages, name=name, datasets=datasets), key=key, value=value)


# --------------------------------------------------------------------------- #
# Out of the stage.
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("dimension", ["customers.region", "s1.customers.region"])
async def test_a_stage_keyed_through_a_named_relationship_reaches_its_target(dialect: str, dimension: str) -> None:
    named = await _totals(dialect, [_s1("customers"), _spend("s1", dimension)], name="customers", key="region")
    unnamed = await _totals(dialect, [_s1(None), _spend("s1", dimension)], name=None, key="region")
    assert named == unnamed == REVENUE_BY_REGION


@pytest.mark.parametrize(("dimension", "unnamed_dimension", "key", "expected"), [
    ("s1.buyer.region", "s1.customers.region", "region", REVENUE_BY_REGION),
    ("s1.customers.region", "s1.customers.region", "region", REVENUE_BY_REGION),
    ("s1.orders.status", "s1.orders.status", "status", SPEND_BY_ORDER_STATUS),
])
async def test_the_name_spells_the_declared_direction_the_dataset_the_other(
        dialect: str, dimension: str, unnamed_dimension: str, key: str, expected: dict) -> None:
    named = await _totals(dialect, [_s1("buyer"), _spend("s1", dimension)], name="buyer", key=key)
    unnamed = await _totals(dialect, [_s1(None), _spend("s1", unnamed_dimension)], name=None, key=key)
    assert named == unnamed == expected


async def test_names_survive_a_chain_of_stages(dialect: str) -> None:
    def stages(name: Optional[str], dimension: str) -> Stages:
        s2 = q(name="s2", population="s1", dimensions=["s1.cid"], metrics=[m("sum(s1.spend)", "spend")])
        return [_s1(name, alias="cid"), s2, _spend("s2", dimension)]

    for dimension, unnamed_dimension, key, expected in [
            ("s2.buyer.region", "s2.customers.region", "region", REVENUE_BY_REGION),
            ("s2.orders.status", "s2.orders.status", "status", SPEND_BY_ORDER_STATUS)]:
        named = await _totals(dialect, stages("buyer", dimension), name="buyer", key=key)
        unnamed = await _totals(dialect, stages(None, unnamed_dimension), name=None, key=key)
        assert named == unnamed == expected, dimension


# --------------------------------------------------------------------------- #
# Into the stage, and the reverse copy alone.
# --------------------------------------------------------------------------- #
async def test_a_hop_from_the_population_into_a_stage_keyed_through_a_named_relationship(dialect: str) -> None:
    def stages(name: Optional[str]) -> Stages:
        return [_s1(name), q(population="orders", dimensions=["s1.spend"], metrics=[m("count(orders.*)", "n")])]

    named = await _totals(dialect, stages("buyer"), name="buyer", key="spend", value="n")
    unnamed = await _totals(dialect, stages(None), name=None, key="spend", value="n")
    assert named == unnamed == ORDERS_BY_CUSTOMER_SPEND


@pytest.mark.parametrize("metric", ["sum(orders.amount)", "sum(c.buyer.amount)"])
async def test_a_reverse_inherited_named_edge_keeps_its_name_when_alone(dialect: str, metric: str) -> None:
    c = q(name="c", population="customers", dimensions=["customers.id", "customers.region"])
    named = await _totals(dialect, [c, over("c", dimensions=["c.region"], metric=metric)], name="buyer", key="region")
    assert named == REVENUE_BY_REGION


# --------------------------------------------------------------------------- #
# A name no edge kept.
# --------------------------------------------------------------------------- #
def _owner_stages(dimension: str) -> Stages:
    s = q(name="s", population="orders", dimensions=["orders.customer_id", "orders.ship_region.id"])
    return [s, q(population="s", dimensions=[dimension], metrics=[m("count(s.*)", "n")])]


async def _saved_owners(engine: Any) -> None:
    owned = regions()
    owned = owned.model_copy(update={"relationships": [rel("calendar", [("id", "day")], name="owner")]})
    for dataset in (orders(customer_edge_name="owner", ship_region=True), customers(to_regions=False), owned):
        await engine.save_dataset(dataset)


async def test_two_relationships_sharing_a_name_are_each_reached_by_their_dataset(dialect: str) -> None:
    async with shop(dialect) as engine:
        await _saved_owners(engine)
        to_customers = await engine.execute(_owner_stages("s.customers.name"))
        # Planned only: DuckDB cannot compare the seed's integer ``regions.id`` to ``calendar.day``.
        to_calendar = await engine.execute(_owner_stages("s.calendar.is_holiday"), dry_run=True)
    assert by(to_customers, key="name", value="n") == {"Ann": 2.0, "Bob": 1.0, "Cid": 1.0, "Dee": 1.0, "Eve": 1.0,
                                                       None: 1.0}
    assert to_calendar.sql is not None
    assert "calendar" in to_calendar.sql
    assert "customers" not in to_calendar.sql


async def test_a_name_two_relationships_share_is_refused_as_ambiguous(dialect: str) -> None:
    async with shop(dialect) as engine:
        await _saved_owners(engine)
        stages = _owner_stages("s.owner.name")
        with pytest.raises(AmbiguousRelationshipPathError) as refused:
            await engine.execute(stages, dry_run=True)
    error, message = refused.value, str(refused.value)
    assert {c.to for c in error.candidates} == {"customers", "calendar"}
    assert "'customers'" in message
    assert "'calendar'" in message
    assert "'owner'" in message
    assert "'s'" in message
    assert "__slayer_stage" not in message
    assert error.source_dataset == f"{USER_STAGE_PREFIX}s"


async def test_parallel_edges_out_of_a_stage_are_refused_by_the_stages_name(dialect: str) -> None:
    active, closed = (cf.rel("accounts", pairs=[("account_id", "id")], condition=f"accounts.is_active = {v}")
                      for v in ("true", "false"))
    stages: Stages = [
        q(name="s", population="orders", dimensions=["orders.id", "orders.account_id"]),
        q(population="s", dimensions=["s.accounts.name"], metrics=[m("count(s.*)", "n")])]
    async with cf.engine(dialect, cf.all_datasets(orders=cf.orders_dataset(relationships=[active, closed]))) as engine:
        with pytest.raises(AmbiguousRelationshipPathError) as refused:
            await engine.execute(stages)
    message = str(refused.value)
    assert "'s'" in message
    assert "__slayer_stage" not in message


# --------------------------------------------------------------------------- #
# Declared and conditioned edges.
# --------------------------------------------------------------------------- #
async def test_a_declared_edge_taking_the_name_leaves_the_unnamed_copy_reachable(dialect: str) -> None:
    declared = [ext("s", relationship_to("regions", [("n", "id")], name="zone"))]

    def stages(name: Optional[str], *dimensions: str) -> Stages:
        to_regions = relationship_to("regions", [("region_id", "id")], **({"name": name} if name else {}))
        s = q(name="s", population="orders", extensions=[ext("orders", to_regions)],
              dimensions=[{"field": f"orders.{name or 'regions'}.id", "alias": "rid"}],
              metrics=[m("count(orders.*)", "n")])
        return [s, over("s", dimensions=list(dimensions), metric="sum(s.n)", extensions=declared)]

    response = await _run(dialect, stages("zone", "s.rid", "s.zone.name"), name=None)
    key, value = column(response, "rid"), column(response, "name")
    assert {row[key]: row[value] for row in response.data} == REGION_BY_ORDER_COUNT

    named = await _totals(dialect, stages("zone", "s.orders.status"), name=None, key="status")
    unnamed = await _totals(dialect, stages(None, "s.orders.status"), name=None, key="status")
    assert named == unnamed == {"ok": 5.0, "new": 3.0, None: 1.0}


def _conditioned(name: Optional[str]) -> list[SlayerDataset]:
    """The shop with ``orders → customers`` holding only for an ``ok`` order."""
    base = orders()
    to_customers = DatasetRelationship.model_validate({
        "to": "customers", "from_columns": ["customer_id"], "to_columns": ["id"], "name": name, "join_type": "left",
        "cardinality": "many_to_one", "condition": "status = 'ok'"})
    return with_datasets(base.model_copy(update={"relationships": [to_customers, *base.relationships[1:]]}))


@pytest.mark.parametrize(("dimension", "unnamed_dimension", "key"), [
    ("s1.buyer.region", "s1.customers.region", "region"), ("s1.orders.amount", "s1.orders.amount", "amount")])
async def test_a_named_conditioned_relationship_is_inherited_in_both_directions(
        dialect: str, dimension: str, unnamed_dimension: str, key: str) -> None:
    def stages(name: Optional[str], dim: str) -> Stages:
        return [_s1(name, dimensions=[f"orders.{_edge(name)}.id", "orders.status"]), _spend("s1", dim)]

    named = await _totals(dialect, stages("buyer", dimension), name="buyer", key=key, datasets=_conditioned("buyer"))
    unnamed = await _totals(dialect, stages(None, unnamed_dimension), name=None, key=key, datasets=_conditioned(None))
    assert named == unnamed
    assert named


# --------------------------------------------------------------------------- #
# Extension relationships (spec: queries/extensions).
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(("dimension", "unnamed_dimension", "key", "expected"), [
    ("s.zone.name", "s.regions.name", "name", REVENUE_BY_ORDER_REGION),
    ("s.orders.status", "s.orders.status", "status", {"ok": 72.0, "new": 90.0, None: 15.0}),
])
async def test_a_named_extension_relationship_inherited_in_both_directions(
        dialect: str, dimension: str, unnamed_dimension: str, key: str, expected: dict) -> None:
    def stages(name: Optional[str], dim: str) -> Stages:
        to_regions = relationship_to("regions", [("region_id", "id")], **({"name": name} if name else {}))
        s = q(name="s", population="orders", extensions=[ext("orders", to_regions)],
              dimensions=[f"orders.{name or 'regions'}.id"], metrics=[m("sum(orders.amount)", "spend")])
        return [s, _spend("s", dim)]

    named = await _totals(dialect, stages("zone", dimension), name=None, key=key)
    unnamed = await _totals(dialect, stages(None, unnamed_dimension), name=None, key=key)
    assert named == unnamed == expected


# --------------------------------------------------------------------------- #
# The stage's schema.
# --------------------------------------------------------------------------- #
def _schema(dialect: str) -> StageSchema:
    datasets = with_datasets(orders(customer_edge_name="buyer"))
    population = next(d for d in datasets if d.name == "orders")
    bundle = ResolvedSourceBundle(population=population, referenced_datasets=datasets, dialect=dialect)
    schema = plan_query(query=_s1("buyer"), bundle=bundle).stage_schema
    assert schema is not None
    return schema


def test_one_inherited_edge_keeps_a_shared_name(dialect: str) -> None:
    edges = _schema(dialect).inherited_edges
    (forward,) = [e for e in edges if e.name == "buyer"]
    (reverse,) = [e for e in edges if e.to == "orders"]
    assert (forward.to, forward.origin.forward, forward.lost_name) == ("customers", True, None)
    assert (reverse.name, reverse.origin.forward, reverse.lost_name) == (None, False, "buyer")


def test_the_lost_name_reaches_the_stages_relationship_unserialized(dialect: str) -> None:
    (reverse,) = [e for e in _schema(dialect).inherited_edges if e.to == "orders"]
    relationship = reverse.as_relationship()
    assert relationship.lost_name == "buyer"
    assert "lost_name" not in relationship.model_dump()
