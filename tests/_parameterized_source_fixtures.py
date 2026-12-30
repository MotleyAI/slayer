"""A DuckDB ``fx`` table and ``sql``-mode datasets over it whose sources hold Mode-A placeholders.

Live table::

    fx (currency VARCHAR, valid_from DATE, recorded_at TIMESTAMP, rate DECIMAL(10, 4))
"""

from __future__ import annotations

import contextlib
import os
from collections.abc import AsyncGenerator, Sequence
from pathlib import Path
from typing import Any

import pytest

from slayer.core.enums import DataType
from slayer.core.models import DatasetField, DatasourceConfig, SlayerDataset
from slayer.database import engine_factory
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.storage.yaml_storage import YAMLStorage

DS = "ds"
FX = "fx"
BLOCK = "SELECT * FROM fx WHERE {? (recorded_at IS NULL OR recorded_at <= '{as_of}') ?}"

FX_TABLE = "CREATE TABLE fx (currency VARCHAR, valid_from DATE, recorded_at TIMESTAMP, rate DECIMAL(10, 4))"
FX_ROWS = ("INSERT INTO fx VALUES ('EUR', '2024-01-01', '2024-01-02 00:00:00', 1.1000), "
           "('USD', '2024-01-01', '2024-03-01 00:00:00', 0.9000), ('GBP', '2024-01-01', NULL, 0.8000)")
FX_WITHOUT_RATE = "CREATE TABLE fx (currency VARCHAR, valid_from DATE, recorded_at TIMESTAMP)"


def fx_fields(*, rate: DataType | None = DataType.FLOAT) -> list[DatasetField]:
    return [DatasetField(name="currency", datatype=DataType.STRING),
            DatasetField(name="valid_from", datatype=DataType.DATE),
            DatasetField(name="recorded_at", datatype=DataType.DATETIME),
            DatasetField(name="rate", datatype=rate)]


def fx_dataset(source: str, *, name: str = FX, query_variables: dict[str, Any] | None = None,
               fields: list[DatasetField] | None = None) -> SlayerDataset:
    return SlayerDataset(name=name, source=source, data_source=DS, query_variables=query_variables or {},
                         fields=fx_fields() if fields is None else fields)


@contextlib.asynccontextmanager
async def fx_engine(
    tmp_path: Path, *datasets: SlayerDataset, live: Sequence[str] = (FX_TABLE, FX_ROWS),
) -> AsyncGenerator[tuple[SlayerQueryEngine, DatasourceConfig]]:
    """An engine over YAML storage at ``tmp_path / "store"`` holding ``datasets``, stored as given."""
    duckdb = pytest.importorskip("duckdb")
    tmp_path.mkdir(parents=True, exist_ok=True)
    db_path = os.path.join(tmp_path, "live.duckdb")
    with contextlib.closing(duckdb.connect(db_path)) as con:
        for stmt in live:
            con.execute(stmt)
    ds = DatasourceConfig(name=DS, type="duckdb", database=db_path)
    storage = YAMLStorage(base_dir=str(tmp_path / "store"))
    await storage.save_datasource(ds)
    for dataset in datasets:
        await storage.save_dataset(dataset)
    engine = SlayerQueryEngine(storage=storage)
    try:
        yield engine, ds
    finally:
        await engine.aclose()
        engine.close()
        engine_factory.invalidate_engine(ds)


async def report(engine: SlayerQueryEngine) -> list[dict[str, Any]]:
    return [e.model_dump(mode="json") for e in await engine.validate_datasets(data_source=DS)]


def entries_for(entries: list[dict[str, Any]], name: str = FX) -> list[dict[str, Any]]:
    return [e for e in entries if e.get("dataset_name") == name]


def deletes(entries: list[dict[str, Any]], name: str = FX) -> list[dict[str, Any]]:
    return [e for e in entries_for(entries, name) if "tool" in e]


def not_checked(entries: list[dict[str, Any]], name: str = FX) -> list[dict[str, Any]]:
    return [e for e in entries_for(entries, name) if e.get("finding") == "source_not_checked"]
