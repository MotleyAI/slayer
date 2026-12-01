"""Tier-2 smoke-test steps: ingest one schema of a live datasource and run one aggregate (spec: sql/execution)."""

from __future__ import annotations

import tempfile
from typing import Any

import pytest
from sqlalchemy.pool import QueuePool

from slayer.core.models import Column, DatasourceConfig, SlayerModel
from slayer.core.query import SlayerQuery
from slayer.engine.ingestion import ingest_datasource_idempotent
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.sql import engine_factory
from slayer.sql.client import SlayerSQLClient
from slayer.sql.errors import SqlClientError
from slayer.storage.yaml_storage import YAMLStorage


class SmokeResult:
    """What one smoke run saw: the ingested models by lower-cased name, and the aggregate's rows."""

    def __init__(self, models: dict[str, SlayerModel], rows: list[dict[str, Any]]) -> None:
        self.models = models
        self.rows = rows

    def column(self, model: str, name: str) -> Column:
        (found,) = [c for c in self.models[model].columns if c.name.lower() == name]
        return found

    def value(self) -> Any:
        (row,) = self.rows
        (value,) = row.values()
        return value


async def ingest_and_aggregate(
    ds: DatasourceConfig, *, table: str, measure: str, schema: str | None = None,
) -> SmokeResult:
    """Save ``ds``, ingest ``table`` (of ``schema``), then run ``measure`` over it, as an agent would."""
    with tempfile.TemporaryDirectory() as tmp:
        storage = YAMLStorage(base_dir=tmp)
        await storage.save_datasource(ds)
        engine = SlayerQueryEngine(storage=storage)
        try:
            await ingest_datasource_idempotent(
                datasource=ds, storage=storage, client=engine.client_for(ds), schema=schema, include_tables=[table],
            )
            names = await storage.list_models(data_source=ds.name)
            models = {n.lower(): m for n in names if (m := await storage.get_model(n, data_source=ds.name))}
            source = next(n for n in names if n.lower() == table.lower())
            result = await engine.execute(query=SlayerQuery.model_validate({"source_model": source, "measures": [measure]}))
        finally:
            await engine.aclose()
            engine.close()
    return SmokeResult(models=models, rows=list(result.data))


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
