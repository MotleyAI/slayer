"""One process holds a search graph for each of many stores."""

from __future__ import annotations

from pathlib import Path

import pytest

from slayer.core.enums import DataType
from slayer.core.models import DatasetField, DatasourceConfig, SlayerDataset
from slayer.search.graph import clear_cache, get_filtered_ids, is_available
from slayer.storage.yaml_storage import YAMLStorage

pytestmark = pytest.mark.skipif(not is_available(), reason="ladybug not installed")

# An uncapped in-memory graph reserves 8 TB of address space: about 15 fit in one process.
STORES = 20


async def _store(path: Path) -> YAMLStorage:
    storage = YAMLStorage(base_dir=str(path))
    await storage.save_datasource(DatasourceConfig(name="shop", type="sqlite", database=":memory:"))
    await storage.save_dataset(SlayerDataset(
        name="orders", source="orders", data_source="shop",
        fields=[DatasetField(name="id", datatype=DataType.INTEGER)], primary_key=["id"]), _validate=False)
    return storage


async def test_a_process_holds_a_graph_per_store(tmp_path: Path) -> None:
    clear_cache()
    try:
        found = [await get_filtered_ids("MATCH (m:Dataset) RETURN m.id AS id", await _store(tmp_path / str(i)))
                 for i in range(STORES)]
    finally:
        clear_cache()
    assert found == [frozenset({"shop.orders"})] * STORES
