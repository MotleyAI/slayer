"""A 1.x integrator's stored queries upgrade through ``upgrade_queries`` on the stores it reads them through.

Spec: models/stored-upgrade › Queries SLayer does not store upgrade through a public entry point.
"""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

import pytest

from slayer.storage.access_filtered import AccessFilteredStorage
from slayer.storage.base import StorageBackend
from slayer.storage.migrations import CURRENT_VERSIONS
from slayer.storage.upgrade import UpgradedQueries, upgrade_queries
from tests import _upgrade_queries_fixtures as uq
from tests._integrator_1x import ReadOnlyStorage, quiet, v15_models
from tests._storage_upgrade_cli import raw, warehouse_store

#: Stored by the integrator at ``SlayerQuery`` v6, over the fixture's v15 models.
QUERIES: dict[str, Any] = {
    "by_status": {"version": 6, "source_model": "orders", "measures": ["revenue", "order_count"],
                  "dimensions": ["status"]},
    "colon": {"version": 6, "source_model": "orders", "measures": ["amount:sum"], "dimensions": ["customers.country"]},
    "date_only": {"version": 6, "source_model": "orders", "measures": ["order_count"],
                  "filters": ["created_at <= '2024-02-11'"]},
    "extension": {"version": 6, "source_model": {"source_name": "orders", "columns": [
        {"name": "amount_cents", "sql": "amount * 100", "type": "DOUBLE"}]}, "measures": ["amount_cents:sum"]},
    "two_stage": [
        {"version": 6, "name": "by_customer", "source_model": "orders", "dimensions": ["customer_id"],
         "measures": [{"formula": "sum(amount)", "name": "spent"}]},
        {"version": 6, "source_model": "by_customer", "measures": ["spent:avg"]},
    ],
}
KEYS = ("name", "population", "metrics", "dimensions", "filters")
EXPECTED: dict[str, Any] = {
    "by_status": {"population": "orders", "metrics": ["orders.revenue", "orders.order_count"],
                  "dimensions": ["orders.status"]},
    "colon": {"population": "orders", "metrics": ["sum(orders.amount)"], "dimensions": ["customers.country"]},
    "date_only": {"population": "orders", "metrics": ["orders.order_count"],
                  "filters": ["orders.created_at < '2024-02-12'"]},
    "extension": {"population": "orders",
                  "metrics": [{"metric": "sum(CAST(orders.amount * 100 AS DOUBLE))", "alias": "amount_cents_sum"}]},
    "two_stage": [
        {"name": "by_customer", "population": "orders", "metrics": [{"metric": "sum(orders.amount)", "alias": "spent"}],
         "dimensions": ["orders.customer_id"]},
        {"population": "by_customer", "metrics": ["avg(by_customer.spent)"]},
    ],
}
STORES = ("read-only", "access-filtered", "snapshot")


def _shown(value: dict[str, Any] | list[dict[str, Any]]) -> Any:
    if isinstance(value, list):
        return [_shown(stage) for stage in value]
    return {k: value[k] for k in KEYS if k in value}


def _stages(value: dict[str, Any] | list[dict[str, Any]]) -> list[dict[str, Any]]:
    return value if isinstance(value, list) else [value]


def _upgraded_through(kind: str, base: Path) -> UpgradedQueries:
    async def go() -> UpgradedQueries:
        if kind == "snapshot":
            snapshot = await uq.snapshot_of(yaml_store)
            result = await upgrade_queries(queries=QUERIES, storage=snapshot)
            assert snapshot.writes == []
            return result
        storage: StorageBackend
        if kind == "read-only":
            with quiet():
                storage = ReadOnlyStorage(v15_models(), ds_type="duckdb")  # pyright: ignore[reportAbstractUsage]
        else:
            storage = AccessFilteredStorage(yaml_store, tags=(), bypass=False)
        return await upgrade_queries(queries=QUERIES, storage=storage)

    yaml_store = warehouse_store(backend="yaml", base=str(base))
    before = raw(backend="yaml", base=str(base))
    result = asyncio.run(go())
    assert raw(backend="yaml", base=str(base)) == before
    return result


@pytest.mark.parametrize("kind", STORES)
def test_every_stored_query_upgrades(tmp_path: Path, kind: str) -> None:
    result = _upgraded_through(kind, tmp_path)
    assert result.refused == []
    assert {name: _shown(value) for name, value in result.queries.items()} == EXPECTED
    assert not any("columns" in e for e in _stages(result.queries["extension"])[0].get("extensions") or [])
    versions = [s["version"] for value in result.queries.values() for s in _stages(value)]
    assert versions == [CURRENT_VERSIONS["SlayerQuery"]] * len(versions)


def test_every_store_gives_the_same_result(tmp_path: Path) -> None:
    results = [_upgraded_through(kind, tmp_path / kind).queries for kind in STORES]
    assert results[1] == results[0]
    assert results[2] == results[0]
