"""Tier-2 smoke-test steps: ingest one schema of a live datasource and run one aggregate (spec: database/execution)."""

from __future__ import annotations

import tempfile
from collections.abc import Sequence
from typing import Any

import pytest
from sqlalchemy.pool import QueuePool

from slayer.core.models import DatasetField, DatasourceConfig, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.database import engine_factory
from slayer.database.client import SlayerSQLClient
from slayer.database.errors import SqlClientError
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.live_schema.ingestion import ingest_datasource_idempotent
from slayer.storage.yaml_storage import YAMLStorage


class SmokeResult:
    """What one smoke run saw: the ingested datasets by lower-cased name, and the aggregate's rows."""

    def __init__(self, datasets: dict[str, SlayerDataset], rows: list[dict[str, Any]]) -> None:
        self.datasets = datasets
        self.rows = rows

    def field(self, dataset: str, name: str) -> DatasetField:
        (found,) = [f for f in self.datasets[dataset].fields if f.name.lower() == name]
        return found

    def value(self) -> Any:
        (row,) = self.rows
        (value,) = row.values()
        return value


async def ingest_and_aggregate(
    ds: DatasourceConfig, *, table: str, metric: str, schema: str | None = None, more_tables: Sequence[str] = (),
) -> SmokeResult:
    """Save ``ds``, ingest ``table`` and ``more_tables`` (of ``schema``), then run ``metric`` over ``table``, as an
    agent would."""
    with tempfile.TemporaryDirectory() as tmp:
        storage = YAMLStorage(base_dir=tmp)
        await storage.save_datasource(ds)
        engine = SlayerQueryEngine(storage=storage)
        try:
            await ingest_datasource_idempotent(
                datasource=ds, storage=storage, client=engine.client_for(ds), schema=schema,
                include_tables=[table, *more_tables],
            )
            names = await storage.list_datasets(data_source=ds.name)
            datasets = {n.lower(): d for n in names if (d := await storage.get_dataset(n, data_source=ds.name))}
            population = next(n for n in names if n.lower() == table.lower())
            result = await engine.execute(query=SlayerQuery.model_validate({
                "population": population, "metrics": [{"metric": metric.format(t=population)}],
            }))
        finally:
            await engine.aclose()
            engine.close()
    return SmokeResult(datasets=datasets, rows=list(result.data))


def assert_fails_cleanly(ds: DatasourceConfig, *, probe: str) -> SqlClientError:
    """``ds`` fails ``probe`` with a typed client error naming it, and leaves no connection checked out."""
    engine_factory.reset_cache()
    client = SlayerSQLClient(ds)
    try:
        with pytest.raises(SqlClientError) as raised:
            client.execute_sync(probe)
    finally:
        client.close()
    assert ds.name in str(raised.value)
    pool = engine_factory.get_engine(ds).pool
    assert isinstance(pool, QueuePool)
    assert pool.checkedout() == 0
    engine_factory.reset_cache()
    return raised.value
