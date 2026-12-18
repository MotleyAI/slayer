"""User schemas named like another database's system schemas are ingested on Postgres (spec: models/ingest-scope),
on a throwaway ``pytest-postgresql`` server."""

from __future__ import annotations

from typing import Any

import pytest

from slayer.database.client import SlayerSQLClient
from slayer.live_schema import ingestion
from slayer.live_schema.schema_scope import sql_table_location
from slayer.sql.dialects import get_dialect
from tests._pg_helpers import pg_database

pytest.importorskip("pytest_postgresql")

from pytest_postgresql import factories  # ALLOW(import-not-top): optional DB driver, gated by pytest.importorskip above

pg_proc = factories.postgresql_proc(port=None, postgres_options="-c unix_socket_directories=")

_NAMED_LIKE_SYSTEM = ["system", "mysql", "sys"]


async def test_other_databases_system_names_are_user_schemas(pg_proc: Any) -> None:
    """Spec: models/ingest-scope › Another database's system names are user schemas on Postgres."""
    statements = [s for name in _NAMED_LIKE_SYSTEM
                  for s in (f'CREATE SCHEMA "{name}"', f'CREATE TABLE "{name}".t_{name} (v INTEGER)')]
    with pg_database(pg_proc, statements=statements, name="ds") as ds:
        client = SlayerSQLClient(datasource=ds)
        try:
            report = await ingestion.ingest_datasource_report_async(ds, client=client, all_schemas=True)
        finally:
            await client.aclose()
            client.close()
    ingested = set()
    for dataset in report.datasets:
        table = dataset.source_table()
        assert table is not None
        location = sql_table_location(table, dialect=get_dialect("postgres"))
        ingested.add((location.schema_name, location.name))
    assert ingested == {(name, f"t_{name}") for name in _NAMED_LIKE_SYSTEM}
