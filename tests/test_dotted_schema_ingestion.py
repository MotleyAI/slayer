"""Schema spellings read by SLayer's identifier rule; dotted schemas ingested, listed and qualified (spec:
models/table-names), on the in-process databases. Postgres is in ``test_dotted_schema_postgres.py``."""

from __future__ import annotations

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

from httpx import ASGITransport, AsyncClient

from sqlalchemy import event

from slayer.api.server import create_app
from slayer.core.enums import DataType
from slayer.core.models import DatasetField, DatasourceConfig, SlayerDataset
from slayer.database import engine_factory
from slayer.database.client import SlayerSQLClient
from slayer.live_schema import ingestion
from slayer.live_schema.ingestion import IngestionScanReport, ingest_datasource_idempotent
from slayer.live_schema.schema_drift import IdempotentIngestResult
from slayer.live_schema.schema_scope import resolve_ingest_scope
from slayer.mcp.server import create_mcp_server
from slayer.storage.yaml_storage import YAMLStorage
from tests._dotted_schema import (
    DOTTED,
    QUOTED,
    check_answers_without_drift,
    check_every_surface,
    check_ingests_and_answers,
    cli_ingest,
    dotted_orders,
    Seed,
    stored_datasets,
)
from tests._dotted_schema_local import (
    DUCK_CATALOG,
    attaching,
    client_for,
    duck_datasource,
    run_duck,
    sqlite_attached,
)

#: Schemas whose names hold a comma, a doubled quote, or a decoy part of either.
_COMMA_DDL = [
    'CREATE SCHEMA "q1,q2"', 'CREATE TABLE "q1,q2".t_comma (x INTEGER)',
    "CREATE SCHEMA q1", "CREATE TABLE q1.t_q1 (x INTEGER)",
    "CREATE SCHEMA q2", "CREATE TABLE q2.t_q2 (x INTEGER)",
    "CREATE SCHEMA analytics", "CREATE TABLE analytics.t_analytics (x INTEGER)",
    'CREATE SCHEMA "a""b"', 'CREATE TABLE "a""b".t_quote (x INTEGER)',
]


async def _report(ds: DatasourceConfig, **scope: Any) -> IngestionScanReport:
    async with client_for(ds) as client:
        return await ingestion.ingest_datasource_report_async(ds, client=client, **scope)


async def _idempotent(ds: DatasourceConfig, storage: YAMLStorage, **scope: Any) -> IdempotentIngestResult:
    async with client_for(ds) as client:
        return await ingest_datasource_idempotent(datasource=ds, storage=storage, client=client, **scope)


def _sql_tables(report: IngestionScanReport) -> dict[str, str | None]:
    return {d.name: d.source_table() for d in report.datasets}


async def _stored_tables(storage: YAMLStorage, ds: DatasourceConfig) -> set[str]:
    return {d.name for d in await stored_datasets(storage, ds=ds)}


@asynccontextmanager
async def _attached_catalog(ds: DatasourceConfig, *, other: str) -> AsyncGenerator[SlayerSQLClient]:
    """A client whose every connection also attaches the DuckDB file ``other`` as catalog ``aaa``."""
    engine_factory.invalidate_engine(ds)
    engine = engine_factory.get_engine(ds)

    @event.listens_for(engine, "connect")
    def _attach(dbapi_conn: Any, _rec: Any) -> None:
        dbapi_conn.execute(f"ATTACH IF NOT EXISTS '{other}' AS aaa")

    async with client_for(ds) as client:
        yield client


class TestQuotedDottedSchemaIsOneSchema:
    async def test_duckdb_cli(self, tmp_path: Path) -> None:
        """Spec: models/table-names › A quoted dotted schema is one schema on every database."""
        ds = duck_datasource(tmp_path / "db")
        dataset = await check_ingests_and_answers(ds, storage_dir=str(tmp_path / "store"), scope=["--schema", QUOTED])
        assert dataset.source_table() == '"sales.v1".orders'

    async def test_sqlite_cli(self, tmp_path: Path) -> None:
        db = sqlite_attached(tmp_path / "db")
        with attaching(db):
            await check_ingests_and_answers(db.datasource, storage_dir=str(tmp_path / "store"),
                                            scope=["--schema", QUOTED])

    async def test_sqlite_every_surface(self, tmp_path: Path) -> None:
        """Spec: models/table-names › Every Tier-1 database that allows a dotted schema (SQLite: attached)."""
        db = sqlite_attached(tmp_path / "db")
        with attaching(db):
            async with client_for(db.datasource) as client:
                await check_every_surface(db.datasource, client=client, storage_root=str(tmp_path / "store"),
                                          seed=Seed(table_comment=False))


class TestCatalogQualifiedSpelling:
    async def test_duckdb_names_the_catalog(self, tmp_path: Path) -> None:
        """Spec: models/table-names › A catalog-qualified spelling on DuckDB."""
        report = await _report(duck_datasource(tmp_path), schemas=[f'{DUCK_CATALOG}.{QUOTED}'])
        assert _sql_tables(report)["orders"] == 'memory."sales.v1".orders'


class TestQuotedNameHoldingAComma:
    async def test_cli(self, tmp_path: Path) -> None:
        """Spec: models/table-names › A quoted name holding a comma."""
        ds = duck_datasource(tmp_path / "db", extra=_COMMA_DDL, seed=False)
        storage = YAMLStorage(base_dir=str(tmp_path / "store"))
        await storage.save_datasource(ds)
        cli_ingest(ds, storage_dir=str(tmp_path / "store"), scope=["--schema", '"q1,q2",analytics'])
        assert await _stored_tables(storage, ds) == {"t_comma", "t_analytics"}

    async def test_mcp(self, tmp_path: Path) -> None:
        ds = duck_datasource(tmp_path / "db", extra=_COMMA_DDL, seed=False)
        storage = YAMLStorage(base_dir=str(tmp_path / "store"))
        await storage.save_datasource(ds)
        server = create_mcp_server(storage=storage)
        await server.call_tool(name="ingest_datasource",
                               arguments={"datasource_name": "ds", "schemas": '"q1,q2",analytics'})
        assert await _stored_tables(storage, ds) == {"t_comma", "t_analytics"}

    async def test_rest_list_entries_are_spellings(self, tmp_path: Path) -> None:
        ds = duck_datasource(tmp_path / "db", extra=_COMMA_DDL, seed=False)
        storage = YAMLStorage(base_dir=str(tmp_path / "store"))
        await storage.save_datasource(ds)
        async with AsyncClient(transport=ASGITransport(app=create_app(storage=storage)), base_url="http://t") as http:
            ok = await http.post("/ingest", json={"datasource": "ds", "schemas": ['"q1,q2"', "analytics"]})
        assert ok.status_code == 200, ok.text
        assert await _stored_tables(storage, ds) == {"t_comma", "t_analytics"}

    async def test_a_doubled_quote_is_one_quote(self, tmp_path: Path) -> None:
        ds = duck_datasource(tmp_path / "db", extra=_COMMA_DDL, seed=False)
        storage = YAMLStorage(base_dir=str(tmp_path / "store"))
        await storage.save_datasource(ds)
        cli_ingest(ds, storage_dir=str(tmp_path / "store"), scope=["--schema", '"a""b",q1'])
        assert await _stored_tables(storage, ds) == {"t_quote", "t_q1"}

    async def test_empty_entries_are_ignored(self, tmp_path: Path) -> None:
        ds = duck_datasource(tmp_path / "db", extra=_COMMA_DDL, seed=False)
        storage = YAMLStorage(base_dir=str(tmp_path / "store"))
        await storage.save_datasource(ds)
        server = create_mcp_server(storage=storage)
        await server.call_tool(name="ingest_datasource",
                               arguments={"datasource_name": "ds", "schemas": ',"q1,q2",,analytics,'})
        assert await _stored_tables(storage, ds) == {"t_comma", "t_analytics"}


class TestPrintedSpellingsReadBack:
    async def test_the_hint_pastes_back(self, tmp_path: Path) -> None:
        """Spec: models/table-names › A printed hint pastes back."""
        ds = duck_datasource(tmp_path / "db")
        report = await _report(ds)
        offered = [s for s in report.other_schemas if DOTTED in s]
        assert offered == [QUOTED], report.other_schemas
        storage = YAMLStorage(base_dir=str(tmp_path / "store"))
        await storage.save_datasource(ds)
        result = await _idempotent(ds, storage)
        assert result.schema_hint is not None
        assert QUOTED in result.schema_hint
        cli_ingest(ds, storage_dir=str(tmp_path / "store"), scope=["--schema", offered[0]])
        await dotted_orders(storage, ds=ds)

    async def test_a_skipped_schema_entry_reads_back(self, tmp_path: Path) -> None:
        other = str(tmp_path / "aaa.duckdb")
        run_duck(other, ['CREATE SCHEMA "x.y"', 'CREATE TABLE "x.y".t (v INTEGER)'])
        ds = duck_datasource(tmp_path / "db")
        async with _attached_catalog(ds, other=other) as client:
            scope = await resolve_ingest_scope(client=client, requested=None, all_schemas=True,
                                               datasource_schema=None)
        assert 'aaa."x.y"' in [s.token for s in scope.skipped], scope.skipped

    async def test_an_empty_ingest_lists_spellings_that_read_back(self, tmp_path: Path) -> None:
        ds = duck_datasource(tmp_path / "db")
        async with client_for(ds) as client:
            message = await ingestion._empty_ingest_message(schema_name="nope", client=client)
        assert QUOTED in message, message


class TestPersistedDefaultSchema:
    async def test_a_quoted_persisted_schema_is_qualified_as_a_plain_one_is(self, tmp_path: Path) -> None:
        """Spec: models/table-names › A quoted persisted default schema."""
        plain = duck_datasource(tmp_path / "plain", seed=False, schema_name="analytics",
                                extra=["CREATE SCHEMA analytics", "CREATE TABLE analytics.orders (id INTEGER)"])
        dotted = duck_datasource(tmp_path / "dotted", schema_name=QUOTED)
        assert _sql_tables(await _report(plain))["orders"] == "analytics.orders"
        assert _sql_tables(await _report(dotted))["orders"] == '"sales.v1".orders'


class TestDottedSchemaIngested:
    async def test_all_schemas_includes_it(self, tmp_path: Path) -> None:
        """Spec: models/table-names › All schemas includes a dotted schema."""
        report = await _report(duck_datasource(tmp_path), all_schemas=True)
        tables = _sql_tables(report)
        assert tables["orders"] == '"sales.v1".orders'
        assert tables["in_main"] == "in_main"

    async def test_a_quoted_request_ingests_it(self, tmp_path: Path) -> None:
        """Spec: models/table-names › A quoted request ingests a dotted schema."""
        report = await _report(duck_datasource(tmp_path), schemas=[QUOTED])
        assert _sql_tables(report) == {"customers": '"sales.v1".customers', "orders": '"sales.v1".orders',
                                       "orders_v": '"sales.v1".orders_v'}

    async def test_several_requested_schemas_include_it(self, tmp_path: Path) -> None:
        """Spec: models/table-names › Several requested schemas include a dotted one."""
        tables = _sql_tables(await _report(duck_datasource(tmp_path), schemas=["main", QUOTED]))
        assert tables["in_main"] == "in_main"
        assert tables["orders"] == '"sales.v1".orders'

    async def test_relationships_follow_the_foreign_key(self, tmp_path: Path) -> None:
        report = await _report(duck_datasource(tmp_path), schemas=[QUOTED])
        orders = {d.name: d for d in report.datasets}["orders"]
        assert [r.to for r in orders.relationships] == ["customers"]

    async def test_reingesting_changes_nothing(self, tmp_path: Path) -> None:
        """Spec: models/table-names › Re-ingesting a dotted schema changes nothing."""
        ds = duck_datasource(tmp_path / "db")
        storage = YAMLStorage(base_dir=str(tmp_path / "store"))
        await storage.save_datasource(ds)
        first = await _idempotent(ds, storage, schemas=[QUOTED])
        assert {a.dataset_name for a in first.additions if a.created} == {"customers", "orders", "orders_v"}
        again = await _idempotent(ds, storage, schemas=[QUOTED])
        assert [a for a in again.additions if a.created or a.has_changes] == []
        assert again.skipped == []
        assert again.to_delete == []

    async def test_a_stored_spelling_of_the_same_table_is_kept(self, tmp_path: Path) -> None:
        """Spec: models/table-names › A stored spelling of the same table is kept."""
        ds = duck_datasource(tmp_path / "db")
        storage = YAMLStorage(base_dir=str(tmp_path / "store"))
        await storage.save_datasource(ds)
        stored = 'memory."sales.v1".orders'
        await storage.save_dataset(SlayerDataset(
            name="orders", source=stored, data_source="ds",
            fields=[DatasetField(name="id", expression="id", datatype=DataType.INTEGER)],
        ))
        result = await _idempotent(ds, storage, schemas=[QUOTED])
        orders = [a for a in result.additions if a.dataset_name == "orders"]
        assert len(orders) == 1, result.additions
        assert not orders[0].created, result.additions
        assert result.skipped == []
        kept = await storage.get_dataset("orders", data_source="ds")
        assert kept is not None
        assert kept.source_table() == stored
        assert {"customer_id", "code", "amount"} <= {f.name for f in kept.fields}
        assert [d.name for d in await stored_datasets(storage, ds=ds) if "orders" in d.name and d.name != "orders_v"] \
            == ["orders"]
        await check_answers_without_drift(storage, ds=ds, dataset=kept)


class TestSystemSchemas:
    async def test_dotted_user_schemas_named_like_system_ones_are_ingested(self, tmp_path: Path) -> None:
        """Spec: models/table-names › A dotted schema named like a system schema is ingested (DuckDB)."""
        ds = duck_datasource(tmp_path, seed=False, extra=[
            'CREATE SCHEMA "temp.x"', 'CREATE TABLE "temp.x".t_temp (v INTEGER)',
            'CREATE SCHEMA "information_schema.x"', 'CREATE TABLE "information_schema.x".t_info (v INTEGER)',
        ])
        tables = _sql_tables(await _report(ds, all_schemas=True))
        assert tables["t_temp"] == '"temp.x".t_temp'
        assert tables["t_info"] == '"information_schema.x".t_info'

    async def test_duckdb_system_and_temp_catalogs_are_never_in_scope(self, tmp_path: Path) -> None:
        async with client_for(duck_datasource(tmp_path)) as client:
            scope = await resolve_ingest_scope(client=client, requested=None, all_schemas=True,
                                               datasource_schema=None)
        in_scope = {(ref.location.catalog, ref.location.name) if ref.location else None for ref in scope.schemas}
        assert in_scope == {(DUCK_CATALOG, "main"), (DUCK_CATALOG, DOTTED)}
