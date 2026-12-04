"""A saved query's inferred populations are pinned at save (spec: queries/population)."""

from __future__ import annotations

from collections.abc import AsyncIterator
from typing import Any, Dict, List

import pytest

from slayer.core.enums import DataType
from slayer.core.models import DatasetField, DatasetRelationship, SlayerDataset
from slayer.core.query import SlayerQuery, query_stages
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from slayer.mcp.server import create_mcp_server
from slayer.storage.sqlite_conn import transaction
from tests._dev1994_fixtures import dev1994_engine
from tests._engine_helpers import seeded_exec_engine
from tests._saved_query_refinement_fixtures import call_tool_json

REVENUE = {"metric": "sum(orders.amount)", "alias": "revenue"}
# Rootless: infers the anchor ``customers``; a filter never moves it.
BY_CUSTOMER: Dict[str, Any] = {"dimensions": ["customers.name"], "metrics": [REVENUE]}
OK_FILTER = {"filter": ["orders.status = 'ok'"]}
N = {"metric": "count(orders.*)", "alias": "n"}
# The final stage infers dataset ``orders``, which a sibling stage is named.
COLLIDING: List[Any] = [
    {"name": "orders", "population": "customers", "dimensions": ["customers.name"],
     "metrics": [{"metric": "count(customers.*)", "alias": "n"}]},
    {"dimensions": ["customers.name", "products.title"], "metrics": [{"metric": "count(products.*)", "alias": "n"}]},
]


@pytest.fixture(params=["sqlite", "duckdb"])
async def engine(request) -> AsyncIterator[SlayerQueryEngine]:
    async with dev1994_engine(request.param) as eng:
        yield eng


@pytest.fixture
async def sqlite_engine() -> AsyncIterator[SlayerQueryEngine]:
    async with dev1994_engine("sqlite") as eng:
        yield eng


def _seed_products(db_path: str) -> None:
    with transaction(db_path) as con:
        con.execute("CREATE TABLE customers (id INTEGER PRIMARY KEY, name TEXT)")
        con.executemany("INSERT INTO customers VALUES (?,?)", [(1, "Ann"), (2, "Ben")])
        con.execute("CREATE TABLE products (id INTEGER PRIMARY KEY, title TEXT)")
        con.executemany("INSERT INTO products VALUES (?,?)", [(1, "pen"), (2, "cup")])
        con.execute(
            "CREATE TABLE orders (id INTEGER PRIMARY KEY, customer_id INTEGER, product_id INTEGER, amount REAL)")
        con.executemany("INSERT INTO orders VALUES (?,?,?,?)", [(1, 1, 1, 5.0), (2, 1, 2, 7.0), (3, 2, 1, 3.0)])


def _products_datasets() -> List[SlayerDataset]:
    return [
        SlayerDataset(name="customers", data_source="test", sql_table="customers", fields=[
            DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True), DatasetField(name="name", datatype=DataType.STRING)]),
        SlayerDataset(name="products", data_source="test", sql_table="products", fields=[
            DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True), DatasetField(name="title", datatype=DataType.STRING)]),
        SlayerDataset(name="orders", data_source="test", sql_table="orders", fields=[
            DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
            DatasetField(name="customer_id", datatype=DataType.INTEGER),
            DatasetField(name="product_id", datatype=DataType.INTEGER),
            DatasetField(name="amount", datatype=DataType.FLOAT),
        ], relationships=[
            DatasetRelationship(to="customers", from_columns=["customer_id"], to_columns=["id"]),
            DatasetRelationship(to="products", from_columns=["product_id"], to_columns=["id"]),
        ]),
    ]


@pytest.fixture
async def products_engine() -> AsyncIterator[SlayerQueryEngine]:
    async with seeded_exec_engine(dialect="sqlite", seed=_seed_products, datasets=_products_datasets()) as (eng, _):
        yield eng


def rows(resp: SlayerResponse) -> List[tuple]:
    return sorted(tuple(str(r[c]) for c in resp.columns) for r in resp.data)


async def stored_stages(engine: SlayerQueryEngine, name: str) -> List[SlayerQuery]:
    model = await engine.storage.get_dataset(name)
    assert model is not None
    return list(query_stages(model.source_queries or []))


class TestPinnedOnSave:
    async def test_create_model_from_query(self, engine: SlayerQueryEngine) -> None:
        before = await engine.execute(BY_CUSTOMER)
        await engine.create_dataset_from_query(query=BY_CUSTOMER, name="by_customer")
        (stage,) = await stored_stages(engine, "by_customer")
        assert (stage.population, stage.population_inferred) == ("customers", True)
        after = await engine.execute("by_customer")
        assert after.columns == before.columns
        assert rows(after) == rows(before)
        assert (after.population, after.population_inferred) == ("customers", True)

    async def test_save_model(self, engine: SlayerQueryEngine) -> None:
        await engine.save_dataset(SlayerDataset(
            name="by_customer", data_source="test", source_queries=[SlayerQuery.model_validate(BY_CUSTOMER)],
        ))
        (stage,) = await stored_stages(engine, "by_customer")
        assert (stage.population, stage.population_inferred) == ("customers", True)

    async def test_edit_model_source_queries(self, engine: SlayerQueryEngine) -> None:
        await engine.create_dataset_from_query(
            query={"population": "orders", "metrics": [N]}, name="edited",
        )
        server = create_mcp_server(storage=engine.storage)
        payload = await call_tool_json(
            server, name="edit_dataset", arguments={"dataset_name": "edited", "source_queries": [BY_CUSTOMER]},
        )
        assert payload["success"] is True
        (stage,) = await stored_stages(engine, "edited")
        assert (stage.population, stage.population_inferred) == ("customers", True)

    async def test_every_rootless_stage_pinned_and_rooted_stages_verbatim(
        self, sqlite_engine: SlayerQueryEngine,
    ) -> None:
        extension = {"dataset": "orders", "metrics": [{"expression": "sum(amount * 2)", "name": "double_amount"}]}
        await sqlite_engine.create_dataset_from_query(query=[
            {"name": "per_customer", **BY_CUSTOMER},
            {"name": "ext", "population": "orders", "extensions": [extension],
             "metrics": [{"metric": "orders.double_amount", "alias": "d"}]},
            {"population": "per_customer", "metrics": [{"metric": "sum(per_customer.revenue)", "alias": "total"}]},
        ], name="staged")
        stages = {s.name: s for s in await stored_stages(sqlite_engine, "staged")}
        assert (stages["per_customer"].population, stages["per_customer"].population_inferred) == ("customers", True)
        assert stages["ext"].population == "orders"
        assert stages["ext"].extensions == SlayerQuery.model_validate(
            {"population": "orders", "extensions": [extension]}).extensions
        assert stages[None].population == "per_customer"


class TestRefinementKeepsPopulation:
    async def test_refined_run_keeps_pinned_population(self, engine: SlayerQueryEngine) -> None:
        await engine.create_dataset_from_query(query=BY_CUSTOMER, name="by_customer")
        refined = await engine.execute("by_customer", refine=OK_FILTER)
        hand_written = await engine.execute({"population": "customers", "population_inferred": True, **BY_CUSTOMER,
                                             **OK_FILTER})
        assert refined.population == "customers"
        assert refined.columns == hand_written.columns == ["customers.name", "revenue"]
        assert rows(refined) == rows(hand_written)


class TestNameCollision:
    async def test_create_model_from_query_refused(self, products_engine: SlayerQueryEngine) -> None:
        with pytest.raises(ValueError, match=r"(?i)rename") as info:
            await products_engine.create_dataset_from_query(query=COLLIDING, name="colliding")
        assert "orders" in str(info.value)
        assert await products_engine.storage.get_dataset("colliding") is None

    async def test_save_model_refused(self, products_engine: SlayerQueryEngine) -> None:
        model = SlayerDataset(
            name="colliding", data_source="test",
            source_queries=[SlayerQuery.model_validate(q) for q in COLLIDING],
        )
        with pytest.raises(ValueError, match=r"(?i)rename"):
            await products_engine.save_dataset(model)
        assert await products_engine.storage.get_dataset("colliding") is None


class TestLegacyUnpinnedModel:
    async def _store_legacy(self, engine: SlayerQueryEngine, name: str, stages: List[Dict[str, Any]]) -> None:
        await engine.storage.save_dataset(SlayerDataset(
            name=name, data_source="test", source_queries=[SlayerQuery.model_validate(q) for q in stages],
        ))

    async def test_refined_run_pins_from_unrefined_stage(self, engine: SlayerQueryEngine) -> None:
        await self._store_legacy(engine, "legacy", [BY_CUSTOMER])
        refined = await engine.execute("legacy", refine=OK_FILTER)
        hand_written = await engine.execute({"population": "customers", "population_inferred": True, **BY_CUSTOMER,
                                             **OK_FILTER})
        assert refined.population == "customers"
        assert refined.columns == hand_written.columns
        assert rows(refined) == rows(hand_written)
        (stage,) = await stored_stages(engine, "legacy")
        assert stage.population is None

    async def test_unrefined_run_unchanged(self, engine: SlayerQueryEngine) -> None:
        await self._store_legacy(engine, "legacy", [BY_CUSTOMER])
        by_name = await engine.execute("legacy")
        direct = await engine.execute(BY_CUSTOMER)
        assert (by_name.population, by_name.population_inferred) == ("customers", True)
        assert by_name.columns == direct.columns
        assert rows(by_name) == rows(direct)

    async def test_refined_collision_refused(self, products_engine: SlayerQueryEngine) -> None:
        await self._store_legacy(products_engine, "colliding", COLLIDING)
        with pytest.raises(ValueError, match=r"(?i)rename"):
            await products_engine.execute("colliding", refine={"filter": ["n > 0"]})

    async def test_unrefined_collision_runs_as_before(self, products_engine: SlayerQueryEngine) -> None:
        await self._store_legacy(products_engine, "colliding", COLLIDING)
        by_name = await products_engine.execute("colliding")
        assert by_name.population == "orders"
        assert rows(by_name) == rows(await products_engine.execute(COLLIDING))
