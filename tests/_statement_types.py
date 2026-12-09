"""SLayer SQL over datasets stored with no database behind them: conversion and described column types."""

from __future__ import annotations

import contextlib
import tempfile
from collections.abc import AsyncGenerator, Sequence
from pathlib import Path
from typing import Any

from slayer.core.enums import DataType
from slayer.core.models import DatasourceConfig, SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.storage.yaml_storage import YAMLStorage
from tests._engine_helpers import owned_query_engine


@contextlib.asynccontextmanager
async def stored_engine(datasets: Sequence[SlayerDataset]) -> AsyncGenerator[SlayerQueryEngine]:
    """An engine whose store holds ``datasets`` (saved unvalidated) over DuckDB files never opened."""
    with tempfile.TemporaryDirectory() as tmp:
        storage = YAMLStorage(base_dir=str(Path(tmp) / "store"))
        sources = [DatasourceConfig(name=name, type="duckdb", database=str(Path(tmp) / f"{name}.duckdb"))
                   for name in sorted({d.data_source for d in datasets if d.data_source})]
        async with owned_query_engine(storage=storage, datasources=sources) as engine:
            for dataset in datasets:
                await storage.save_dataset(dataset, _validate=False)
            yield engine


async def described_types(datasets: Sequence[SlayerDataset], statements: Sequence[str]) -> dict[str, DataType | None]:
    """Each statement → the described type of its first column (``describe_slayer_sql``)."""
    async with stored_engine(datasets) as engine:
        describe: Any = getattr(engine, "describe_slayer_sql")
        out: dict[str, DataType | None] = {}
        for text in statements:
            datatype = (await describe(text))[0].datatype
            out[text] = None if datatype is None else DataType(datatype)
        return out
