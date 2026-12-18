"""A schema whose name holds a dot on Postgres (spec: database/client-contract, models/table-names,
models/schema-drift, compatibility/legacy-call-forms), on a throwaway ``pytest-postgresql`` server."""

from __future__ import annotations

import warnings
from collections.abc import AsyncGenerator, Generator, Sequence
from contextlib import asynccontextmanager, contextmanager
from pathlib import Path
from typing import Any

import pytest

from slayer.core.enums import DataType
from slayer.core.models import DatasetField, DatasourceConfig, SlayerDataset
from slayer.database.client import SlayerSQLClient
from slayer.live_schema import ingestion
from slayer.live_schema.ingestion import IngestionScanReport, ingest_datasource_idempotent
from slayer.live_schema.schema_drift import WholeDatasetDelete, validate_datasource
from slayer.storage.yaml_storage import YAMLStorage
from tests._dotted_schema import (
    DOTTED,
    QUOTED,
    Seed,
    check_every_surface,
    check_objects,
    check_reflected,
    schema_location,
    seed_statements,
)
from tests._pg_helpers import pg_database

pytest.importorskip("pytest_postgresql")

from pytest_postgresql import factories  # ALLOW(import-not-top): optional DB driver, gated by pytest.importorskip above

pg_proc = factories.postgresql_proc(port=None, postgres_options="-c unix_socket_directories=")

_PUBLIC = ["CREATE TABLE public.items (id INTEGER PRIMARY KEY, label VARCHAR(20))", "INSERT INTO public.items VALUES (1, 'a')"]
_ANALYTICS = ["CREATE SCHEMA analytics", "CREATE TABLE analytics.orders (id INTEGER, amount INTEGER)"]
_TEMP_X = ['CREATE SCHEMA "temp.x"', 'CREATE TABLE "temp.x".t_temp (v INTEGER)',
           'CREATE SCHEMA "information_schema.x"', 'CREATE TABLE "information_schema.x".t_info (v INTEGER)']
_PG = Seed()


@contextmanager
def _pg(proc: Any, *, statements: Sequence[str] = (), seed: bool = True) -> Generator[DatasourceConfig]:
    with pg_database(proc, statements=[*_PUBLIC, *(seed_statements() if seed else []), *statements], name="ds") as ds:
        yield ds


@asynccontextmanager
async def _client(ds: DatasourceConfig) -> AsyncGenerator[SlayerSQLClient]:
    client = SlayerSQLClient(datasource=ds)
    try:
        yield client
    finally:
        await client.aclose()
        client.close()


async def _report(ds: DatasourceConfig, **scope: Any) -> IngestionScanReport:
    async with _client(ds) as client:
        return await ingestion.ingest_datasource_report_async(ds, client=client, **scope)


def _tables(report: IngestionScanReport) -> dict[str, str | None]:
    return {d.name: d.source_table() for d in report.datasets}


async def _validate(ds: DatasourceConfig, datasets: list[SlayerDataset]) -> list:
    async with _client(ds) as client:
        return await validate_datasource(datasource=ds, datasets=datasets, client=client)


def _future_warnings(caught: list[warnings.WarningMessage]) -> list[str]:
    return [str(w.message) for w in caught if issubclass(w.category, FutureWarning)]


def _orders(sql_table: str, *, name: str = "orders") -> SlayerDataset:
    return SlayerDataset(name=name, source=sql_table, data_source="ds", fields=[
        DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
        DatasetField(name="amount", expression="amount", datatype=DataType.INTEGER),
    ])


class TestClientContract:
    async def test_a_dotted_schemas_objects_are_listed(self, pg_proc: Any) -> None:
        """Spec: database/client-contract › A dotted schema's objects are listed (Postgres)."""
        with _pg(pg_proc) as ds:
            async with _client(ds) as client:
                assert schema_location(name=DOTTED) in await client.list_schema_locations()
                await check_objects(client, schema_location(name=DOTTED), seed=_PG)

    async def test_a_dotted_schemas_table_is_reflected(self, pg_proc: Any) -> None:
        """Spec: database/client-contract › A dotted schema's table is reflected (Postgres)."""
        with _pg(pg_proc) as ds:
            async with _client(ds) as client:
                await check_reflected(client, seed=_PG)


class TestTableNames:
    async def test_every_surface(self, pg_proc: Any, tmp_path: Path) -> None:
        """Spec: models/table-names › A quoted dotted schema is one schema on every database; Every Tier-1
        database that allows a dotted schema (Postgres)."""
        with _pg(pg_proc) as ds:
            async with _client(ds) as client:
                await check_every_surface(ds, client=client, storage_root=str(tmp_path), seed=_PG)

    async def test_a_catalog_qualified_spelling(self, pg_proc: Any) -> None:
        """Spec: models/table-names › A catalog-qualified spelling on Postgres."""
        with _pg(pg_proc) as ds:
            with warnings.catch_warnings(record=True) as caught:
                warnings.simplefilter("always")
                report = await _report(ds, schemas=[f"{ds.database}.{QUOTED}"])
        assert "orders" in _tables(report)
        assert _future_warnings(caught) == []

    async def test_dotted_schemas_named_like_system_ones_are_ingested(self, pg_proc: Any) -> None:
        """Spec: models/table-names › A dotted schema named like a system schema is ingested."""
        with _pg(pg_proc, statements=_TEMP_X, seed=False) as ds:
            tables = _tables(await _report(ds, all_schemas=True))
        assert tables["t_temp"] == '"temp.x".t_temp'
        assert tables["t_info"] == '"information_schema.x".t_info'

    async def test_a_stored_spelling_of_the_same_table_is_kept(self, pg_proc: Any, tmp_path: Path) -> None:
        """Spec: models/table-names › A stored spelling of the same table is kept (``"public".items`` against
        ``public.items``)."""
        stored = '"public".items'
        with _pg(pg_proc, seed=False) as ds:
            storage = YAMLStorage(base_dir=str(tmp_path / "store"))
            await storage.save_datasource(ds)
            await storage.save_dataset(SlayerDataset(name="items", source=stored, data_source="ds", fields=[
                DatasetField(name="id", expression="id", datatype=DataType.INTEGER)]))
            async with _client(ds) as client:
                result = await ingest_datasource_idempotent(datasource=ds, storage=storage, client=client,
                                                            schemas=["public"])
            kept = await storage.get_dataset("items", data_source="ds")
            assert kept is not None
            assert await _validate(ds, [kept]) == []
        assert [a.created for a in result.additions if a.dataset_name == "items"] == [False], result
        assert result.skipped == []
        assert kept.source_table() == stored
        assert "label" in {f.name for f in kept.fields}


class TestSchemaDrift:
    async def test_quoted_and_unquoted_spellings_of_one_schema(self, pg_proc: Any) -> None:
        """Spec: models/schema-drift › Quoted and unquoted spellings of one schema."""
        with _pg(pg_proc, statements=_ANALYTICS, seed=False) as ds:
            entries = await _validate(ds, [_orders('"analytics".orders', name="quoted"),
                                           _orders("analytics.orders", name="unquoted")])
        assert entries == []

    async def test_a_hand_written_dotted_sql_table_is_not_dropped(self, pg_proc: Any) -> None:
        with _pg(pg_proc) as ds:
            assert await _validate(ds, [_orders('"sales.v1".orders')]) == []

    async def test_the_current_database_spelled_out_is_the_same_table(self, pg_proc: Any) -> None:
        with _pg(pg_proc) as ds:
            assert await _validate(ds, [_orders(f'{ds.database}."sales.v1".orders')]) == []

    async def test_an_unreachable_catalog_gives_no_verdict(self, pg_proc: Any) -> None:
        """Spec: models/schema-drift › An unreachable catalog gives no verdict."""
        with _pg(pg_proc) as ds:
            entries = await _validate(ds, [_orders('other_db."sales.v1".orders')])
        assert not [e for e in entries if isinstance(e, WholeDatasetDelete)], entries


class TestLegacySpellings:
    async def test_a_raw_dotted_schema_still_ingests(self, pg_proc: Any) -> None:
        """Spec: compatibility/legacy-call-forms › A raw dotted schema on Postgres still ingests."""
        with _pg(pg_proc) as ds:
            with pytest.warns(FutureWarning, match="quote"):
                report = await _report(ds, schemas=[DOTTED])
        assert _tables(report)["orders"] == '"sales.v1".orders'

    async def test_a_persisted_raw_dotted_default_schema_still_works(self, pg_proc: Any) -> None:
        """Spec: compatibility/legacy-call-forms › A persisted raw dotted default schema still works."""
        with _pg(pg_proc) as ds:
            persisted = DatasourceConfig.model_validate({**ds.model_dump(), "schema_name": DOTTED})
            with pytest.warns(FutureWarning, match="quote"):
                report = await _report(persisted)
        assert "orders" in _tables(report)

    async def test_a_quoted_spelling_does_not_warn(self, pg_proc: Any) -> None:
        """Spec: compatibility/legacy-call-forms › A quoted spelling does not warn."""
        with _pg(pg_proc) as ds:
            with warnings.catch_warnings(record=True) as caught:
                warnings.simplefilter("always")
                report = await _report(ds, schemas=[QUOTED])
        assert _tables(report)["orders"] == '"sales.v1".orders'
        assert _future_warnings(caught) == []

    async def test_a_quoted_persisted_dotted_default_schema_does_not_warn(self, pg_proc: Any) -> None:
        with _pg(pg_proc) as ds:
            persisted = DatasourceConfig.model_validate({**ds.model_dump(), "schema_name": QUOTED})
            with warnings.catch_warnings(record=True) as caught:
                warnings.simplefilter("always")
                report = await _report(persisted)
        assert "orders" in _tables(report)
        assert _future_warnings(caught) == []
