"""Live names compare by the database's own name equality on the in-process databases (spec: models/table-names,
models/schema-drift, models/ingest-scope): DuckDB and SQLite compare names ignoring the case of ASCII letters."""

from __future__ import annotations

from collections.abc import Generator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import event
from sqlalchemy.exc import SQLAlchemyError

from slayer.core.enums import DataType
from slayer.core.errors import SchemaDriftError
from slayer.core.field_expression import DialectEntry, ExpressionObject
from slayer.core.models import DatasetField, DatasourceConfig, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.core.source_names import ossie_spelling
from slayer.database import engine_factory
from slayer.database.client import DelegatingSqlClient, SlayerSQLClient, SqlClient
from slayer.live_schema import ingestion
from slayer.live_schema.schema_drift import EditDatasetDelete, WholeDatasetDelete, validate_datasource
from slayer.live_schema.schema_scope import resolve_ingest_scope
from slayer.sql.dialects.reflection import NameEquality, ReflectedColumn, TableLocation
from slayer.sql.session_policy import ScopedTable
from slayer.storage.sqlite_conn import transaction
from slayer.storage.yaml_storage import YAMLStorage
from tests._cli_inprocess import run_cli_in_process
from tests._dotted_schema_local import client_for, run_duck
from tests._engine_helpers import owned_query_engine


def _duck(directory: Path, statements: list[str], *, catalog: str = "memory") -> DatasourceConfig:
    directory.mkdir(parents=True, exist_ok=True)
    path = str(directory / f"{catalog}.duckdb")
    run_duck(path, ["CREATE TABLE in_main (x INTEGER)", *statements])
    return DatasourceConfig(name="ds", type="duckdb", database=path)


def _shop(directory: Path) -> DatasourceConfig:
    """DuckDB schema ``Shop`` holding ``Orders``."""
    return _duck(directory, ['CREATE SCHEMA "Shop"', 'CREATE TABLE "Shop"."Orders" (id INTEGER, amount INTEGER)'])


def _orders(sql_table: str, *, name: str = "orders", extra: list[DatasetField] | None = None) -> SlayerDataset:
    return SlayerDataset(name=name, source=ossie_spelling(sql_table, read=None), data_source="ds", fields=[
        DatasetField(name="id", expression="id", datatype=DataType.INTEGER),
        DatasetField(name="amount", expression="amount", datatype=DataType.INTEGER),
        *(extra or []),
    ])


async def _validate(ds: DatasourceConfig, datasets: list[SlayerDataset], *, client: SqlClient | None = None) -> list:
    if client is not None:
        return await validate_datasource(datasource=ds, datasets=datasets, client=client)
    async with client_for(ds) as own:
        return await validate_datasource(datasource=ds, datasets=datasets, client=own)


def _deletes(entries: list) -> list[str]:
    return [e.dataset_name for e in entries if isinstance(e, WholeDatasetDelete)]


async def _stored(tmp_path: Path, ds: DatasourceConfig, *datasets: SlayerDataset) -> tuple[YAMLStorage, str]:
    store = str(tmp_path / "store")
    storage = YAMLStorage(base_dir=store)
    await storage.save_datasource(ds)
    for dataset in datasets:
        await storage.save_dataset(dataset)
    return storage, store


def _force_clean(store: str) -> None:
    result = run_cli_in_process(["validate-datasets", "--datasource", "ds", "--force-clean", "--yes",
                                 "--storage", store])
    assert result.returncode == 0, result.stdout + result.stderr


async def _report(ds: DatasourceConfig, *, client: SqlClient | None = None, **scope: Any) -> ingestion.IngestionScanReport:
    if client is not None:
        return await ingestion.ingest_datasource_report_async(ds, client=client, **scope)
    async with client_for(ds) as own:
        return await ingestion.ingest_datasource_report_async(ds, client=own, **scope)


@contextmanager
def _attaching(ds: DatasourceConfig, *, path: str, alias: str) -> Generator[None]:
    """Every connection of ``ds``'s factory engine attaches the DuckDB file ``path`` as catalog ``alias``."""
    engine_factory.invalidate_engine(ds)
    engine = engine_factory.get_engine(ds)

    @event.listens_for(engine, "connect")
    def _attach(dbapi_conn: Any, _rec: Any) -> None:
        dbapi_conn.execute(f'ATTACH \'{path}\' AS "{alias}" (READ_ONLY)')

    try:
        yield
    finally:
        engine_factory.invalidate_engine(ds)


class _UnreadableEquality(DelegatingSqlClient):
    async def name_equality(self) -> Any:
        raise RuntimeError("metadata permission revoked")


class _ExactEquality(DelegatingSqlClient):
    async def name_equality(self) -> NameEquality:
        return NameEquality()


# ---------------------------------------------------------------------------
# Ingest scope
# ---------------------------------------------------------------------------


class TestDuckdbScope:
    async def test_one_schema_requested_in_two_spellings(self, tmp_path: Path) -> None:
        """Spec: models/table-names › One schema requested in two spellings."""
        ds = _shop(tmp_path)
        async with client_for(ds) as client:
            scope = await resolve_ingest_scope(client=client, requested=["Shop", "shop"], all_schemas=False,
                                               datasource_schema=None)
            report = await _report(ds, client=client, schemas=["Shop", "shop"])
        assert [str(r.location.name) for r in scope.schemas if r.location is not None] == ["Shop"]
        assert [d.source_table() for d in report.datasets] == ["Shop.Orders"]

    async def test_a_request_in_another_case_names_the_listed_spelling(self, tmp_path: Path) -> None:
        report = await _report(_shop(tmp_path), schemas=["shop"])
        assert [d.source_table() for d in report.datasets] == ["Shop.Orders"]
        assert "Shop" not in report.other_schemas

    async def test_only_ascii_letters_ignore_case(self, tmp_path: Path) -> None:
        """Spec: models/table-names › Only ASCII letters ignore case on DuckDB."""
        ds = _duck(tmp_path, ['CREATE SCHEMA "Äpfel"', 'CREATE TABLE "Äpfel".t (id INTEGER)'])
        report = await _report(ds, schemas=["äpfel"])
        assert [d.source_table() for d in report.datasets] == []

    async def test_an_unreadable_equality_compares_exactly(self, tmp_path: Path) -> None:
        """Spec: models/table-names › An unreadable equality compares exactly."""
        ds = _shop(tmp_path)
        async with client_for(ds) as inner:
            client = _UnreadableEquality(inner)
            scope = await resolve_ingest_scope(client=client, requested=["Shop", "shop"], all_schemas=False,
                                               datasource_schema=None)
            await _report(ds, client=client, schemas=["Shop", "shop"])
        assert len(scope.schemas) == 2

    async def test_a_system_schema_name_in_a_user_catalog_is_a_user_schema(self, tmp_path: Path) -> None:
        """Spec: models/ingest-scope › A system schema name in an attached user catalog on DuckDB."""
        ds = _duck(tmp_path, ["CREATE SCHEMA sys", "CREATE TABLE sys.t (id INTEGER)"], catalog="Other")
        report = await _report(ds, all_schemas=True)
        assert sorted(str(d.source_table()) for d in report.datasets) == ["in_main", "sys.t"]


# ---------------------------------------------------------------------------
# Schema drift
# ---------------------------------------------------------------------------


class TestDuckdbDrift:
    @pytest.mark.parametrize("sql_table", ["shop.orders", "SHOP.ORDERS", '"Shop".orders', "memory.shop.orders"])
    async def test_a_case_differing_spelling_is_the_same_table(self, tmp_path: Path, sql_table: str) -> None:
        """Spec: models/schema-drift › A case-differing spelling on DuckDB is the same table."""
        assert await _validate(_shop(tmp_path), [_orders(sql_table)]) == []

    async def test_force_clean_deletes_nothing(self, tmp_path: Path) -> None:
        ds = _shop(tmp_path / "db")
        storage, store = await _stored(tmp_path, ds, _orders("shop.orders"))
        _force_clean(store)
        assert await storage.get_dataset("orders", data_source="ds") is not None

    async def test_a_case_differing_attached_catalog(self, tmp_path: Path) -> None:
        """Spec: models/table-names › A case-differing attached catalog on DuckDB."""
        ds = _duck(tmp_path / "db", [])
        other = _duck(tmp_path / "other", ["CREATE TABLE t (id INTEGER)"])
        with _attaching(ds, path=str(other.database), alias="Other"):
            entries = await _validate(ds, [_orders("OTHER.main.t", name="t")])
        # Judged, not left without a verdict: the dropped column is drift, the table is not.
        assert [(e.dataset_name, e.remove.fields) for e in entries if isinstance(e, EditDatasetDelete)] == [
            ("t", ["amount"])]
        assert _deletes(entries) == []

    async def test_another_name_is_still_drift(self, tmp_path: Path) -> None:
        assert _deletes(await _validate(_shop(tmp_path), [_orders("shop.invoices")])) == ["orders"]

    async def test_an_unreadable_equality_compares_exactly(self, tmp_path: Path) -> None:
        ds = _shop(tmp_path)
        async with client_for(ds) as inner:
            entries = await _validate(ds, [_orders("shop.orders")], client=_UnreadableEquality(inner))
        assert _deletes(entries) == ["orders"]

    async def test_query_time_attribution_reads_a_case_differing_spelling(self, tmp_path: Path) -> None:
        ds = _shop(tmp_path / "db")
        bad = DatasetField(name="bad", datatype=DataType.FLOAT, expression=ExpressionObject(
            nonportable_dialects=[DialectEntry(dialect="DUCKDB", expression="no_such_fn(id)")]))
        storage = YAMLStorage(base_dir=str(tmp_path / "store"))
        async with owned_query_engine(storage=storage, datasources=[ds]) as engine:
            await storage.save_dataset(_orders("shop.orders", extra=[bad]))
            query = SlayerQuery.model_validate({"population": "orders", "metrics": [{"metric": "sum(orders.bad)"}]})
            with pytest.raises(SQLAlchemyError) as err:
                await engine.execute(query)
        assert not isinstance(err.value, SchemaDriftError)
        assert "no_such_fn" in str(err.value).lower()


class TestSqliteDrift:
    async def test_a_case_differing_table_name_is_the_same_table(self, tmp_path: Path) -> None:
        """Spec: models/schema-drift › A case-differing table name on SQLite is the same table."""
        path = str(tmp_path / "shop.db")
        with transaction(path) as conn:
            conn.execute("CREATE TABLE Orders (id INTEGER, amount INTEGER)")
        ds = DatasourceConfig(name="ds", type="sqlite", database=path)
        try:
            assert await _validate(ds, [_orders("orders")]) == []
        finally:
            engine_factory.invalidate_engine(ds)


# ---------------------------------------------------------------------------
# Re-ingest
# ---------------------------------------------------------------------------


class TestReingest:
    async def test_a_stored_spelling_of_the_same_table_is_kept(self, tmp_path: Path) -> None:
        """Spec: models/table-names › Re-ingest keeps a stored spelling of the same table (on DuckDB)."""
        ds = _duck(tmp_path / "db", ['CREATE SCHEMA "Shop"', 'CREATE TABLE "Shop".orders (id INTEGER, amount INTEGER)'])
        storage, _ = await _stored(tmp_path, ds, _orders("shop.orders"))
        async with client_for(ds) as client:
            result = await ingestion.ingest_datasource_idempotent(datasource=ds, storage=storage, client=client,
                                                                  schemas=["Shop"])
        assert await storage.list_datasets(data_source="ds") == ["orders"]
        stored = await storage.get_dataset("orders", data_source="ds")
        assert stored is not None
        assert stored.source_table() == "shop.orders"
        assert result.skipped == []
        assert result.errors == []


# ---------------------------------------------------------------------------
# Query-time column presence
# ---------------------------------------------------------------------------


class TestColumnPresence:
    """A ``sql_table``'s catalog is the connection's own by the database's name equality."""

    @pytest.mark.parametrize(("exact", "present"), [(False, True), (True, None)])
    async def test_a_case_differing_catalog(self, tmp_path: Path, exact: bool, present: bool | None) -> None:
        ds = _duck(tmp_path, ["CREATE TABLE orders (id INTEGER, org INTEGER)"], catalog="Other")
        factory = (lambda d: _ExactEquality(SlayerSQLClient(datasource=d))) if exact else None
        storage = YAMLStorage(base_dir=str(tmp_path / "store"))
        async with owned_query_engine(storage=storage, datasources=[ds], client_factory=factory) as engine:
            found = await engine._column_present(
                datasource=ds, scoped_table=ScopedTable(name="orders", schema_name="main", catalog="OTHER"),
                column="org")
        assert found is present

    async def test_a_configured_catalog_stands_in_where_none_is_read(self, tmp_path: Path) -> None:
        """BigQuery reads no current catalog: the configured project is the connection's own."""
        ds = DatasourceConfig(name="ds", type="bigquery", database="my-project")
        located: list[TableLocation] = []

        class _Project(DelegatingSqlClient):
            async def current_catalog(self) -> str | None:
                return None

            async def default_schema(self) -> str | None:
                return "analytics"

            async def name_equality(self) -> NameEquality:
                return NameEquality()

            async def reflect_columns(self, location: TableLocation) -> list[ReflectedColumn]:
                located.append(location)
                return [ReflectedColumn(name="org", type=DataType.INTEGER)]

        storage = YAMLStorage(base_dir=str(tmp_path / "store"))
        async with owned_query_engine(storage=storage, datasources=[ds],
                                      client_factory=lambda d: _Project(SlayerSQLClient(datasource=d))) as engine:
            found = await engine._column_present(
                datasource=ds, scoped_table=ScopedTable(name="orders", schema_name="analytics", catalog="my-project"),
                column="org")
            other = await engine._column_present(
                datasource=ds, scoped_table=ScopedTable(name="orders", schema_name="analytics", catalog="elsewhere"),
                column="org")
        assert (found, other) == (True, None)
        assert [(t.catalog, t.schema_name, t.name) for t in located] == [(None, "analytics", "orders")]
