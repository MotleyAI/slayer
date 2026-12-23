"""A store without raw stored documents upgrades stored queries from its loaded datasets and datasource configs.

Spec: models/stored-upgrade › A store without raw stored documents upgrades from its loaded ones.
"""

from __future__ import annotations

import copy
from pathlib import Path
from typing import Any

from slayer.core.models import DatasourceConfig, SlayerDataset
from slayer.storage import upgrade as stored_upgrade
from tests import _upgrade_queries_fixtures as uq

LATE = {"name": "late", "formula": "sum(iif(created_at <= '2024-12-31', 1, 0))"}
LATE_UPGRADED = {"expression": "sum(iif(created_at < '2025-01-01', 1, 0))", "name": "late"}
EXTENDED = {"version": 6, "source_model": {"source_name": "orders", "measures": [LATE]}, "measures": ["late"]}
BUCKETED = {"version": 6, "source_model": "orders", "measures": ["amount:sum"],
            "time_dimensions": [{"dimension": "created_at", "granularity": "left"}]}
LEFT_RENAMED = [{"field": "orders.created_at", "granularity": "left_granularity"}]


async def _upgraded(storage: Any, queries: dict[str, Any]) -> Any:
    return await stored_upgrade.upgrade_queries(queries=queries, storage=storage)


async def test_a_snapshot_store_keeps_the_whole_day_reading_in_an_extension(tmp_path: Path) -> None:
    raw = await uq.shop_store(str(tmp_path))
    snapshot = await uq.snapshot_of(raw)
    result = await _upgraded(snapshot, {"ext": EXTENDED})
    assert result.refused == []
    [extension] = result.queries["ext"]["extensions"]
    assert extension["metrics"] == [LATE_UPGRADED]
    assert result.queries == (await _upgraded(raw, {"ext": EXTENDED})).queries


async def test_a_snapshot_store_applies_its_granularity_renames(tmp_path: Path) -> None:
    snapshot = await uq.snapshot_of(await uq.shop_store(str(tmp_path)))
    datasource = await snapshot.get_datasource(uq.DS)
    assert datasource is not None
    assert {g.name: g.renamed_from for g in datasource.granularities}["left_granularity"] == "left"
    result = await _upgraded(snapshot, {"bucketed": BUCKETED})
    assert result.queries["bucketed"]["time_dimensions"] == LEFT_RENAMED


async def test_a_memory_through_a_snapshot_store(tmp_path: Path) -> None:
    query = {**EXTENDED, "version": 10, "time_dimensions": BUCKETED["time_dimensions"]}
    snapshot = await uq.snapshot_of(await uq.shop_store(str(tmp_path)),
                                    memories={"m": uq.memory_doc(memory_id="m", query=query, version=10)})
    with uq.quiet():
        memory = await snapshot.get_memory("m")
    assert memory.query is not None
    loaded = memory.query.model_dump(mode="json", exclude_none=True)
    assert loaded["extensions"][0]["metrics"] == [LATE_UPGRADED]
    assert loaded["time_dimensions"] == LEFT_RENAMED


class _UpgradingOnLoad(uq.SnapshotStorage):
    """No raw stored dicts, but ``get_dataset`` upgrades a stored dict through the base load pipeline."""

    def __init__(self, *, raws: dict[tuple[str, str], dict[str, Any]], datasources: list[DatasourceConfig]) -> None:
        super().__init__(datasets=[], datasources=datasources)
        self._raws = raws

    async def get_dataset(self, name: str, data_source: str | None = None) -> SlayerDataset | None:
        target = await self._resolve_target_or_none(name, data_source=data_source)
        raw = self._raws.get(target) if target is not None else None
        if raw is None or target is None:
            return None
        return await self._migrate_and_refine_on_load(name=name, data=copy.deepcopy(raw), data_source=target[0])

    async def _list_all_dataset_identities(self) -> list[tuple[str, str]]:
        return sorted(self._raws)


async def test_an_upgrading_store_without_raw_dicts_never_reenters_a_load(tmp_path: Path) -> None:
    snapshot = await uq.snapshot_of(await uq.shop_store(str(tmp_path)))
    orders = {**uq.orders_doc(), "measures": [LATE]}
    storage = _UpgradingOnLoad(raws={(uq.DS, "orders"): orders, (uq.DS, "customers"): uq.customers_doc()},
                               datasources=[d for n in await snapshot.list_datasources()
                                            if (d := await snapshot.get_datasource(n))])
    with uq.quiet():
        loaded = await storage.get_dataset("orders", data_source=uq.DS)
    assert loaded is not None
    assert "late" in {m.name for m in loaded.metrics}


async def test_a_query_backed_dataset_in_a_snapshot_store(tmp_path: Path) -> None:
    rev = {"version": 6, "name": "rev", "source_model": "orders", "dimensions": ["status"],
           "measures": [{"formula": "sum(amount)", "name": "rev"}]}
    raw = await uq.shop_store(str(tmp_path), datasets=[uq.orders_doc(), uq.customers_doc(),
                                                       uq.query_backed_doc(name="by_status", stages=[rev])])
    snapshot = await uq.snapshot_of(raw)
    reading = {"version": 6, "source_model": "by_status", "measures": ["rev:sum"]}
    result = await _upgraded(snapshot, {"ext": EXTENDED, "reading": reading})
    assert result.refused == []
    assert result.queries["reading"]["metrics"] == ["sum(by_status.rev)"]
    assert result.queries["ext"]["extensions"][0]["metrics"] == [LATE_UPGRADED]
