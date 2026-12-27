"""A query-backed dataset named like a table the same statement reads still reads that table: its stage relation never
shadows it."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from slayer.core.models import SlayerDataset
from tests._composite_shop import SHOP_DS, Backend, plain_datasets, plain_definitions, shop_engine, shop_fixtures
from tests._slayer_sql_fixtures import assert_rows

backend, _shop = shop_fixtures()


def _buyers() -> dict[str, Any]:
    """``customers`` read under another name, so its table name is free for a query-backed dataset."""
    return {**plain_definitions()["customers"], "name": "buyers", "source": "customers"}


async def test_a_query_backed_dataset_named_like_the_table_it_reads(backend: Backend, tmp_path: Path) -> None:
    datasets = [d for d in plain_datasets() if d.name not in ("customers", "orders", "returns")]
    datasets.append(SlayerDataset.model_validate(_buyers()))
    named_like = SlayerDataset.model_validate({"name": "customers", "data_source": SHOP_DS, "source_queries": [
        {"population": "buyers", "dimensions": ["buyers.id", "buyers.tier"]}]})
    async with shop_engine(backend, tmp_path, composites=[], datasets=datasets) as engine:
        await engine.save_dataset(named_like)
        response = await engine.execute({"population": "customers", "dimensions": ["customers.tier"],
                                         "metrics": ["count(customers.*)"]})
    assert_rows(response, [("gold", 2), ("silver", 1)], backend=backend, ordered=False)


async def test_a_composite_named_like_its_base_table(backend: Backend, tmp_path: Path) -> None:
    orders_view = {**plain_definitions()["orders"], "name": "orders_view", "source": "orders", "relationships": []}
    datasets = [d for d in plain_datasets() if d.name != "orders"] + [SlayerDataset.model_validate(orders_view)]
    definition = {"name": "orders", "data_source": SHOP_DS,
                  "composite": {"base": {"dataset": "orders_view", "alias": "orders"}, "members": [
                      {"dataset": "customers", "on": {"customer_id": "id"}, "type": "inner"}]}}
    async with shop_engine(backend, tmp_path, composites=[definition], datasets=datasets) as engine:
        response = await engine.execute({"population": "orders", "dimensions": ["orders.customers.tier"],
                                         "metrics": ["sum(orders.orders.amount)", "count(orders.*)"]})
    assert_rows(response, [("gold", 150, 2), ("silver", 70, 1)], backend=backend, ordered=False)
