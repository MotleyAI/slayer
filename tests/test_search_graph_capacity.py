"""One process holds many live search graphs at once."""

from __future__ import annotations

from pathlib import Path

import pytest

from slayer.core.enums import DataType
from slayer.core.models import DatasetField, DatasourceConfig, SlayerDataset
from slayer.search.graph import build_graph, is_available
from slayer.storage.yaml_storage import YAMLStorage

pytestmark = pytest.mark.skipif(not is_available(), reason="ladybug not installed")

# An uncapped in-memory graph reserves 8 TB of address space: about 15 fit in one process.
GRAPHS = 20


async def _store(path: Path) -> YAMLStorage:
    storage = YAMLStorage(base_dir=str(path))
    await storage.save_datasource(DatasourceConfig(name="shop", type="sqlite", database=":memory:"))
    await storage.save_dataset(SlayerDataset(
        name="orders", source="orders", data_source="shop",
        fields=[DatasetField(name="id", datatype=DataType.INTEGER)], primary_key=["id"]), _validate=False)
    return storage


async def test_a_process_holds_many_live_graphs(tmp_path: Path) -> None:
    graphs = []
    try:
        for i in range(GRAPHS):
            graphs.append(await build_graph(await _store(tmp_path / str(i))))
        found = [{row[0] for row in conn.execute("MATCH (m:Dataset) RETURN m.id").get_all()} for _, conn in graphs]
    finally:
        for db, conn in graphs:
            conn.close()
            db.close()
    assert found == [{"shop.orders"}] * GRAPHS
