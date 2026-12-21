"""Ingest-and-read helpers over a YAML store for the ``shop`` data source (underscored so pytest skips the module)."""

from __future__ import annotations

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from pathlib import Path

from slayer.core.models import DatasourceConfig, SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.storage.yaml_storage import YAMLStorage
from tests._engine_helpers import owned_query_engine

SHOP = "shop"


@asynccontextmanager
async def shop_engine(tmp_path: Path, ds: DatasourceConfig) -> AsyncGenerator[SlayerQueryEngine]:
    async with owned_query_engine(storage=YAMLStorage(base_dir=str(tmp_path / "store")), datasources=[ds]) as eng:
        yield eng


async def ingest(eng: SlayerQueryEngine, ds: DatasourceConfig) -> None:
    result = await eng.ingest_idempotent(ds)
    assert not result.errors, result.errors


async def stored(eng: SlayerQueryEngine, name: str) -> SlayerDataset:
    dataset = await eng.storage.get_dataset(name, data_source=SHOP)
    assert dataset is not None
    return dataset
