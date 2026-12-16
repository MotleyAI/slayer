"""Datasets stored without a database, served over both wires; catalog answers read back as rows."""

from __future__ import annotations

import asyncio
import contextlib
from collections.abc import Generator, Mapping, Sequence
from pathlib import Path
from typing import Any

from pydantic import BaseModel

from slayer.core.models import DatasourceConfig, SlayerDataset
from slayer.storage.yaml_storage import YAMLStorage
from tests._dev2172_fixtures import FacadeStore, serve
from tests._wire_fixtures import flight_run, flight_schemas, flight_tables, pg_run


async def add_datasets(storage: Any, base: Path, datasets: Mapping[str, Sequence[SlayerDataset]],
                       *, fields: Mapping[str, Mapping[str, Any]] | None = None) -> list[DatasourceConfig]:
    """Save each datasource (a DuckDB file never opened) and its datasets, unvalidated."""
    saved = []
    for name, held in datasets.items():
        config = DatasourceConfig.model_validate(
            {"name": name, "type": "duckdb", "database": str(base / f"{name}.duckdb"), **(fields or {}).get(name, {})})
        await storage.save_datasource(config)
        saved.append(config)
        for dataset in held:
            await storage.save_dataset(dataset, _validate=False)
    return saved


class ServedCatalog(BaseModel):
    """Both doors of one served store; ``dbname`` is the datasource a Postgres client connects to."""

    pg_port: int
    flight_port: int
    dbname: str

    def pg(self, sql: str) -> list[dict[str, Any]]:
        """A catalog query over the Postgres wire, one dict per row."""
        result = pg_run(self.pg_port, sql, dbname=self.dbname)
        return [dict(zip(result.columns, row)) for row in result.rows]

    def pg_columns(self, sql: str) -> list[str]:
        return pg_run(self.pg_port, sql, dbname=self.dbname).columns

    def flight(self, sql: str) -> list[dict[str, Any]]:
        return flight_run(self.flight_port, sql).to_pylist()

    def flight_schemas(self) -> list[str]:
        return flight_schemas(self.flight_port)

    def flight_tables(self) -> dict[tuple[str, str], Any]:
        return flight_tables(self.flight_port)


@contextlib.contextmanager
def served(base: Path, datasets: Mapping[str, Sequence[SlayerDataset]],
           *, fields: Mapping[str, Mapping[str, Any]] | None = None) -> Generator[ServedCatalog]:
    """``datasets`` (datasource → its datasets) behind both wire servers."""
    storage = YAMLStorage(base_dir=str(base / "store"))
    configs = asyncio.run(add_datasets(storage, base, datasets, fields=fields))
    with serve(FacadeStore(storage=storage, datasource=configs[0])) as running:
        yield ServedCatalog(pg_port=running.pg_port, flight_port=running.flight_port, dbname=configs[0].name)
