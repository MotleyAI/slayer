"""An extension relationship takes part in population inference (queries/extensions)."""

from __future__ import annotations

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

import pytest

from slayer.core.enums import DataType, RelationshipCardinality
from slayer.core.errors import PopulationErrorReason, PopulationInferenceError
from slayer.core.models import DatasetField, DatasetRelationship, SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from tests._dev2102_fixtures import ext, q, relationship_to, rows
from tests._engine_helpers import seed_tables, seeded_exec_engine

DS = "test"
DIALECTS = ["sqlite", "duckdb"]

_TABLES: dict[str, tuple[str, list[tuple]]] = {
    "customers": ("id INTEGER, name TEXT", [(1, "Ann"), (2, "Bob"), (3, "Cid"), (4, "Dee")]),
    "stores": ("id INTEGER, name TEXT", [(1, "Phl"), (2, "Chi")]),
    "orders": ("id INTEGER, customer_id INTEGER, store_id INTEGER", [(1, 1, 1), (2, 1, 2), (3, 2, 1), (4, 3, 2)]),
    "accounts": ("customer_id INTEGER, tier TEXT, referrer_id INTEGER, home_store_id INTEGER", [
        (1, "gold", 2, 2), (2, "silver", None, 1),
    ]),
}

ALL_CUSTOMERS = {"Ann", "Bob", "Cid", "Dee"}
ACCOUNT_HOLDERS = {"Ann", "Bob"}
#: (tier, home store) per account.
ACCOUNT_TIER_STORES = {("gold", "Chi"), ("silver", "Phl")}
#: (customer's tier, order's store) per order, distinct.
ORDER_TIER_STORES = {("gold", "Phl"), ("gold", "Chi"), ("silver", "Phl"), (None, "Chi")}

HOME_STORE = ext("accounts", relationships=[relationship_to(
    "stores", [["home_store_id", "id"]], name="home_store", cardinality="many_to_one")])


def _field(name: str, datatype: DataType) -> DatasetField:
    return DatasetField(name=name, datatype=datatype)


def _edge(to: str, src: str, tgt: str, cardinality: RelationshipCardinality, name: str | None = None) -> DatasetRelationship:
    return DatasetRelationship(to=to, name=name, from_columns=[src], to_columns=[tgt], cardinality=cardinality)


def _datasets(*, account_holder: RelationshipCardinality = RelationshipCardinality.ONE_TO_ONE) -> list[SlayerDataset]:
    i, s = DataType.INTEGER, DataType.STRING
    m2o = RelationshipCardinality.MANY_TO_ONE
    return [
        SlayerDataset(name="customers", data_source=DS, source="customers",
                      primary_key=["id"], fields=[_field("id", i), _field("name", s)]),
        SlayerDataset(name="stores", data_source=DS, source="stores",
                      primary_key=["id"], fields=[_field("id", i), _field("name", s)]),
        SlayerDataset(name="orders", data_source=DS, source="orders",
                      primary_key=["id"], fields=[_field("id", i), _field("customer_id", i), _field("store_id", i)],
                      relationships=[_edge("customers", "customer_id", "id", m2o), _edge("stores", "store_id", "id", m2o)]),
        SlayerDataset(name="accounts", data_source=DS, source="accounts",
                      primary_key=["customer_id"], fields=[_field("customer_id", i), _field("tier", s), _field("referrer_id", i),
                              _field("home_store_id", i)],
                      relationships=[_edge("customers", "customer_id", "id", account_holder, name="customer"),
                                     _edge("customers", "referrer_id", "id", m2o, name="referrer")]),
    ]


@pytest.fixture(params=DIALECTS)
def dialect(request) -> str:
    return request.param


@asynccontextmanager
async def _shop(dialect: str, *, datasets: list[SlayerDataset] | None = None) -> AsyncGenerator[SlayerQueryEngine]:
    async with seeded_exec_engine(dialect=dialect, seed=lambda path: seed_tables(path, _TABLES),
                                  datasets=datasets or _datasets()) as (engine, _db):
        yield engine


def _pairs(resp: SlayerResponse) -> set[tuple]:
    return set(rows(resp, *resp.columns))


#: ``accounts.customer`` many-to-one onto ``accounts``' key: ``customers`` reads ``accounts`` to-one, by no Ossie step,
#: so ``orders``' own edge to ``stores`` stays its one Ossie path.
_KEYED_HOLDER = _datasets(account_holder=RelationshipCardinality.MANY_TO_ONE)


class TestExtensionCandidates:
    @pytest.mark.parametrize("population", ["customers", "orders"])
    async def test_naming_either_candidate_runs(self, dialect, population: str) -> None:
        async with _shop(dialect, datasets=_KEYED_HOLDER) as engine:
            resp = await engine.execute(q(population=population, extensions=[HOME_STORE],
                                          dimensions=["customers.name", "stores.name"]))
        assert resp.data

    async def test_without_the_extension_orders_is_the_sole_candidate(self, dialect) -> None:
        async with _shop(dialect) as engine:
            resp = await engine.execute(q(dimensions=["customers.name", "stores.name"]))
        assert resp.population == "orders"


class TestExtensionMakesTheAnchor:
    async def test_extension_edge_makes_a_candidate_the_dimension_anchor(self, dialect) -> None:
        dims = ["accounts.tier", "stores.name"]
        async with _shop(dialect) as engine:
            inferred = await engine.execute(q(extensions=[HOME_STORE], dimensions=dims))
            named = await engine.execute(q(population="accounts", extensions=[HOME_STORE], dimensions=dims))
        assert inferred.population == "accounts"
        assert _pairs(inferred) == _pairs(named) == ACCOUNT_TIER_STORES

    async def test_a_candidate_reading_around_the_closest_is_refused(self, dialect) -> None:
        """``orders`` determines ``customers`` but reads the stores by its own relationship, not through it."""
        query = q(extensions=[HOME_STORE], dimensions=["customers.name", "stores.name"])
        async with _shop(dialect, datasets=_KEYED_HOLDER) as engine:
            with pytest.raises(PopulationInferenceError) as ei:
                await engine.execute(query)
        assert ei.value.reason is PopulationErrorReason.TIE
        assert set(ei.value.candidates) == {"customers", "orders"}

    async def test_without_the_extension_orders_anchors(self, dialect) -> None:
        async with _shop(dialect) as engine:
            resp = await engine.execute(q(dimensions=["accounts.tier", "stores.name"]))
        assert resp.population == "orders"
        assert _pairs(resp) == ORDER_TIER_STORES


class TestOtherStages:
    async def test_another_stages_extension_does_not_change_inference(self, dialect) -> None:
        stage = q(name="homes", population="accounts", extensions=[HOME_STORE],
                  dimensions=["accounts.customer_id", "stores.name"])
        root = q(dimensions=["customers.name", "stores.name"])
        async with _shop(dialect) as engine:
            resp = await engine.execute([stage, root])
        assert resp.population == "orders"

    async def test_extension_to_a_sibling_stage(self, dialect) -> None:
        stage = q(name="spend", population="orders", dimensions=["orders.customer_id"],
                  metrics=[{"metric": "count(orders.*)", "alias": "n"}])
        root = q(extensions=[ext("customers", relationships=[
            relationship_to("spend", [["id", "customer_id"]], name="spend", cardinality="one_to_one")])],
            dimensions=["customers.name"])
        rooted = root.model_copy(update={"population": "customers"})
        async with _shop(dialect) as engine:
            inferred = await engine.execute([stage, root])
            named = await engine.execute([stage, rooted])
        assert inferred.population == "customers"
        assert _pairs(inferred) == _pairs(named) == {(n,) for n in ALL_CUSTOMERS}


    async def test_an_extension_through_a_sibling_stage_makes_the_anchor(self, dialect) -> None:
        stage = q(name="home", population="accounts", dimensions=["accounts.customer_id", "accounts.home_store_id"])
        root = q(extensions=[
            ext("accounts", relationships=[relationship_to(
                "home", [["customer_id", "customer_id"]], name="home", cardinality="one_to_one")]),
            ext("home", relationships=[relationship_to(
                "stores", [["home_store_id", "id"]], name="home_store", cardinality="many_to_one")]),
        ], dimensions=["accounts.tier", "stores.name"])
        async with _shop(dialect) as engine:
            resp = await engine.execute([stage, root])
        assert resp.population == "accounts"
        assert _pairs(resp) == ACCOUNT_TIER_STORES

    async def test_a_spine_stage_sees_an_extension_through_a_sibling_stage(self, dialect) -> None:
        stage = q(name="home", population="accounts", dimensions=["accounts.customer_id", "accounts.home_store_id"])
        root = q(extensions=[
            ext("accounts", relationships=[relationship_to(
                "home", [["customer_id", "customer_id"]], name="home", cardinality="one_to_one")]),
            ext("home", relationships=[relationship_to(
                "stores", [["home_store_id", "id"]], name="home_store", cardinality="many_to_one")]),
        ], dimensions=["accounts.tier", "stores.name"], time_dimensions=[
            {"field": "time_spine.timestamp", "granularity": "year", "date_range": ["2025-01-01", "2025-12-31"]}])
        async with _shop(dialect) as engine:
            resp = await engine.execute([stage, root])
        assert resp.population == "time_spine × accounts"
        assert {(r[0], r[1]) for r in rows(resp, "accounts.tier", "stores.name")} == ACCOUNT_TIER_STORES

    async def test_a_sibling_stage_is_never_a_candidate(self, dialect) -> None:
        # The stage determines customers and stores in one hop each, as close as orders.
        stage = q(name="visits", population="orders", dimensions=["orders.customer_id", "orders.store_id"])
        root = q(extensions=[ext("visits", relationships=[
            relationship_to("customers", [["customer_id", "id"]], name="visitor", cardinality="many_to_one"),
            relationship_to("stores", [["store_id", "id"]], name="visited", cardinality="many_to_one"),
        ])], dimensions=["customers.name", "stores.name"])
        async with _shop(dialect) as engine:
            resp = await engine.execute([stage, root])
        assert resp.population == "orders"


class TestInnerExtension:
    _INNER = ext("customers", relationships=[relationship_to(
        "accounts", [["id", "customer_id"]], name="account", join_type="inner", cardinality="one_to_one")])

    async def test_inner_extension_restricts_the_inferred_population(self, dialect) -> None:
        async with _shop(dialect) as engine:
            resp = await engine.execute(q(extensions=[self._INNER], dimensions=["customers.name"]))
        assert resp.population == "customers"
        assert _pairs(resp) == {(n,) for n in ACCOUNT_HOLDERS}

    async def test_inner_extension_leaves_a_sibling_unaffected(self, dialect) -> None:
        stage = q(name="members", population="customers", extensions=[self._INNER], dimensions=["customers.id"])
        root = q(dimensions=["customers.name"])
        async with _shop(dialect) as engine:
            resp = await engine.execute([stage, root])
        assert resp.population == "customers"
        assert _pairs(resp) == {(n,) for n in ALL_CUSTOMERS}
