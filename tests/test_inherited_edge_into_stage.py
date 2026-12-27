"""Spec: queries/multi-stage › Stages inherit edges on pass-through keys: a hop into a stage over an edge it inherits
is spelled by the stage, the edge's name matched last."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from slayer.core.models import SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine
from tests._composite_shop import SHOP_DS, Backend, plain_definitions, shop_engine, shop_fixtures
from tests._slayer_sql_fixtures import assert_rows

backend, shop = shop_fixtures()


def _orders_by_buyer() -> dict[str, Any]:
    """``orders`` relating to ``customers`` by the relationship named ``buyer``."""
    return {**plain_definitions()["orders"], "relationships": [
        {"to": "customers", "name": "buyer", "from_columns": ["customer_id"], "to_columns": ["id"],
         "cardinality": "many_to_one"}]}


def _gold(name: str) -> dict[str, Any]:
    """A view of the gold customers with orders, keyed by ``orders.buyer.id``."""
    return {"name": name, "data_source": SHOP_DS, "source_queries": [
        {"population": "orders", "dimensions": [{"field": "orders.buyer.id", "alias": "id"},
                                                {"field": "orders.buyer.tier", "alias": "tier"}],
         "filters": ["orders.buyer.tier = 'gold'"]}]}


async def _saved(engine: SlayerQueryEngine, *definitions: dict[str, Any]) -> None:
    for definition in definitions:
        await engine.save_dataset(SlayerDataset.model_validate(definition))


async def test_a_hop_into_a_stage_over_an_inherited_named_edge(backend: Backend, tmp_path: Path) -> None:
    async with shop_engine(backend, tmp_path, composites=[]) as engine:
        await _saved(engine, _orders_by_buyer(), _gold("v1"))
        response = await engine.execute({"population": "orders", "dimensions": ["v1.tier", "orders.buyer.tier"],
                                         "metrics": ["count(orders.*)"]})
    assert_rows(response, [("gold", "gold", 2), (None, "silver", 1), (None, None, 1)], backend=backend,
                ordered=False)


def _returns_to(**targets: tuple[str, str]) -> dict[str, Any]:
    """``returns`` as ``w``, relating by each name to a view on ``customer_id`` = its key."""
    return {**plain_definitions()["returns"], "name": "w", "relationships": [
        {"to": view, "name": name, "from_columns": ["customer_id"], "to_columns": [key], "cardinality": "many_to_one"}
        for name, (view, key) in targets.items()]}


async def test_two_views_inheriting_one_named_edge(backend: Backend, tmp_path: Path) -> None:
    async with shop_engine(backend, tmp_path, composites=[]) as engine:
        await _saved(engine, _orders_by_buyer(), _gold("v1"), _gold("v2"),
                     _returns_to(g0=("v1", "id"), g1=("v2", "id")))
        response = await engine.execute({"population": "w", "dimensions": ["w.g0.tier", "w.g1.tier"],
                                         "metrics": ["count(w.*)"]})
    assert_rows(response, [("gold", "gold", 1), (None, None, 1)], backend=backend, ordered=False)


async def test_a_view_walking_back_over_an_edge_another_view_inherits(backend: Backend, tmp_path: Path) -> None:
    v1 = {"name": "v1", "data_source": SHOP_DS, "source_queries": [
        {"population": "orders", "dimensions": [{"field": "orders.customer_id", "alias": "customer_id"}]}]}
    v2 = {"name": "v2", "data_source": SHOP_DS, "source_queries": [
        {"population": "customers", "dimensions": [{"field": "customers.id", "alias": "id"}],
         "metrics": [{"metric": "sum(customers.buyer.amount)", "alias": "spend"}]}]}
    async with shop_engine(backend, tmp_path, composites=[]) as engine:
        await _saved(engine, _orders_by_buyer(), v1, v2, _returns_to(g0=("v1", "customer_id"), g1=("v2", "id")))
        response = await engine.execute({"population": "w", "dimensions": ["w.g0.customer_id", "w.g1.spend"],
                                         "metrics": ["count(w.*)"]})
    assert_rows(response, [(1, 150, 1), (None, None, 1)], backend=backend, ordered=False)
