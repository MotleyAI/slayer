"""Ingest cases a newcomer run hit on Postgres: FKs across ingested schemas, self FKs and partitioned tables
(spec: models/ingestion), on a throwaway ``pytest-postgresql`` server."""

from __future__ import annotations

import io
from collections.abc import AsyncGenerator, Generator, Sequence
from contextlib import asynccontextmanager, contextmanager
from typing import Any

import pytest

from slayer.core.models import DatasourceConfig
from slayer.database.client import SlayerSQLClient
from slayer.live_schema import ingestion
from slayer.live_schema.ingestion import IngestionScanReport, _print_ingest_drift_and_errors, ingest_datasource_idempotent
from slayer.storage.yaml_storage import YAMLStorage
from tests._cli_inprocess import run_cli_in_process
from tests._pg_helpers import pg_database

pytest.importorskip("pytest_postgresql")

from pytest_postgresql import factories  # ALLOW(import-not-top): optional DB driver, gated by pytest.importorskip above

pg_proc = factories.postgresql_proc(port=None, postgres_options="-c unix_socket_directories=")

_TWO_SCHEMAS = [
    "CREATE SCHEMA sales", "CREATE SCHEMA crm",
    "CREATE TABLE crm.customers (id INTEGER PRIMARY KEY, country TEXT)",
    "CREATE TABLE sales.orders (id INTEGER PRIMARY KEY, customer_id INTEGER REFERENCES crm.customers(id), amount INT)",
    "CREATE TABLE sales.employees (id INTEGER PRIMARY KEY, manager_id INTEGER REFERENCES sales.employees(id))",
]


@contextmanager
def _pg(proc: Any, *, statements: Sequence[str]) -> Generator[DatasourceConfig]:
    with pg_database(proc, statements=statements, name="ds") as ds:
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


def _relationships(report: IngestionScanReport, name: str) -> list[tuple[str, list[str], list[str]]]:
    dataset = next(d for d in report.datasets if d.name == name)
    return [(r.to, r.from_columns, r.to_columns) for r in dataset.relationships]


class TestCrossSchemaForeignKeys:
    async def test_an_fk_between_two_ingested_schemas_is_kept(self, pg_proc) -> None:
        with _pg(pg_proc, statements=_TWO_SCHEMAS) as ds:
            report = await _report(ds, schemas=["sales", "crm"])
        assert _relationships(report, "orders") == [("customers", ["customer_id"], ["id"])]
        assert not [s for s in report.skipped_foreign_keys if s.referred == "crm.customers"]

    async def test_an_fk_to_a_schema_left_out_is_reported(self, pg_proc) -> None:
        with _pg(pg_proc, statements=_TWO_SCHEMAS) as ds:
            report = await _report(ds, schemas=["sales"])
        assert _relationships(report, "orders") == []
        skipped = {(s.table, s.referred): s.reason for s in report.skipped_foreign_keys}
        assert "--schema" in skipped[("sales.orders", "crm.customers")]
        out = io.StringIO()
        _print_ingest_drift_and_errors(report, file=out)
        assert "Foreign keys not modelled" in out.getvalue()
        assert "sales.orders(customer_id) → crm.customers" in out.getvalue()

    async def test_an_fk_to_a_filtered_table_does_not_suggest_a_listed_schema(self, pg_proc) -> None:
        statements = [*_TWO_SCHEMAS, "CREATE TABLE crm.regions (id INTEGER PRIMARY KEY)"]
        with _pg(pg_proc, statements=statements) as ds:
            report = await _report(ds, schemas=["sales", "crm"], exclude_tables=["customers"])
        reason = next(s.reason for s in report.skipped_foreign_keys if s.referred == "crm.customers")
        assert "--schema" not in reason and "table filter" in reason

    async def test_an_fk_into_a_listed_schema_with_no_tables_left_does_not_suggest_it(self, pg_proc) -> None:
        with _pg(pg_proc, statements=_TWO_SCHEMAS) as ds:
            report = await _report(ds, schemas=["sales", "crm"], exclude_tables=["customers"])
        reason = next(s.reason for s in report.skipped_foreign_keys if s.referred == "crm.customers")
        assert "--schema" not in reason and "table filter" in reason

    async def test_a_self_fk_is_reported(self, pg_proc) -> None:
        with _pg(pg_proc, statements=_TWO_SCHEMAS) as ds:
            report = await _report(ds, schemas=["sales", "crm"])
        assert _relationships(report, "employees") == []
        reasons = [s.reason for s in report.skipped_foreign_keys if s.table == "sales.employees"]
        assert len(reasons) == 1 and "self-referential" in reasons[0]


_PARTITIONS = [
    "CREATE TABLE customers (id INTEGER PRIMARY KEY, country TEXT)",
    "CREATE TABLE visits (id INTEGER, customer_id INTEGER, y INTEGER NOT NULL) PARTITION BY RANGE (y)",
    "CREATE TABLE visits_2024 PARTITION OF visits FOR VALUES FROM (2024) TO (2025)",
    "CREATE TABLE visits_2025 PARTITION OF visits FOR VALUES FROM (2025) TO (2026) PARTITION BY RANGE (y)",
    "CREATE TABLE visits_2025_a PARTITION OF visits_2025 FOR VALUES FROM (2025) TO (2026)",
    "ALTER TABLE visits_2024 ADD FOREIGN KEY (customer_id) REFERENCES customers(id)",
    "CREATE TABLE animals (id INTEGER PRIMARY KEY)",
    "CREATE TABLE dogs (bark TEXT) INHERITS (animals)",
]


class TestPartitions:
    async def test_partitions_are_hidden_and_the_parent_gets_their_fks(self, pg_proc) -> None:
        with _pg(pg_proc, statements=_PARTITIONS) as ds:
            report = await _report(ds)
        hidden = {d.name for d in report.datasets if d.hidden}
        assert hidden == {"visits_2024", "visits_2025", "visits_2025_a"}
        assert {t.table_name: t.tool for t in report.internal_tables} == {
            "visits_2024": "partition of visits", "visits_2025": "partition of visits",
            "visits_2025_a": "partition of visits",
        }
        assert _relationships(report, "visits") == [("customers", ["customer_id"], ["id"])]
        assert not next(d for d in report.datasets if d.name == "visits").hidden

    async def test_a_partition_unique_key_does_not_make_the_parent_fk_one_to_one(self, pg_proc) -> None:
        statements = [*_PARTITIONS, "ALTER TABLE visits_2024 ADD UNIQUE (customer_id)"]
        with _pg(pg_proc, statements=statements) as ds:
            report = await _report(ds)
        cardinality = {d.name: [r.cardinality for r in d.relationships] for d in report.datasets}
        assert cardinality["visits_2024"] == ["one_to_one"]
        assert cardinality["visits"] == ["many_to_one"]

    async def test_a_partition_fk_to_its_parent_is_not_lifted(self, pg_proc) -> None:
        statements = [
            "CREATE TABLE events (id INTEGER, y INTEGER NOT NULL, parent_id INTEGER, parent_y INTEGER, "
            "PRIMARY KEY (id, y)) PARTITION BY RANGE (y)",
            "CREATE TABLE events_2024 PARTITION OF events FOR VALUES FROM (2024) TO (2025)",
            "ALTER TABLE events_2024 ADD FOREIGN KEY (parent_id, parent_y) REFERENCES events (id, y)",
        ]
        with _pg(pg_proc, statements=statements) as ds:
            report = await _report(ds)
        assert _relationships(report, "events") == []
        assert _relationships(report, "events_2024") == [("events", ["parent_id", "parent_y"], ["id", "y"])]
        reasons = [s.reason for s in report.skipped_foreign_keys if s.table == "public.events"]
        assert len(reasons) == 1 and "self-referential" in reasons[0]

    async def test_inheritance_children_stay_visible(self, pg_proc) -> None:
        with _pg(pg_proc, statements=_PARTITIONS) as ds:
            report = await _report(ds)
        assert not next(d for d in report.datasets if d.name == "dogs").hidden

    async def test_an_ingest_stores_the_parent_with_the_lifted_fk(self, pg_proc, tmp_path) -> None:
        storage = YAMLStorage(base_dir=str(tmp_path))
        with _pg(pg_proc, statements=_PARTITIONS) as ds:
            await storage.save_datasource(ds)
            async with _client(ds) as client:
                await ingest_datasource_idempotent(datasource=ds, storage=storage, client=client)
            visits = await storage.get_dataset("visits", data_source="ds")
            partition = await storage.get_dataset("visits_2024", data_source="ds")
        assert visits is not None and [r.to for r in visits.relationships] == ["customers"]
        assert partition is not None and partition.hidden


class TestEmptyDefaultSchema:
    def test_the_hint_names_the_comma_list_and_all_schemas(self, pg_proc, tmp_path) -> None:
        statements = ["CREATE SCHEMA hr", "CREATE TABLE hr.staff (id INTEGER PRIMARY KEY)"]
        with _pg(pg_proc, statements=statements) as ds:
            url = f"postgresql://{ds.username}@{ds.host}:{ds.port}/{ds.database}"
            result = run_cli_in_process(
                ["datasources", "create", url, "--name", "aw", "--ingest"], env={"SLAYER_STORAGE": str(tmp_path / "s")},
            )
        assert "No tables or views found." in result.stdout, result.stdout + result.stderr
        assert "--all-schemas" in result.stdout
        assert "a comma list such as --schema " in result.stdout
