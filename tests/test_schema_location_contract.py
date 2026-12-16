"""Schemas cross the client contract as locations (spec: database/client-contract), on the in-process databases.
Postgres is in ``test_dotted_schema_postgres.py``; the other Tier-1 databases in their integration suites."""

from __future__ import annotations

from pathlib import Path

from slayer.core.models import DatasourceConfig
from slayer.database.client import DelegatingSqlClient, SlayerSQLClient
from slayer.database.conformance import capabilities_for, fixture_statements, run_conformance
from tests._dotted_schema import (
    DOTTED,
    Seed,
    check_objects,
    check_reflected,
    listed_dotted_location,
    schema_location,
)
from tests._dotted_schema_local import DUCK_CATALOG, attaching, client_for, duck_datasource, run_duck, sqlite_attached

DUCK = Seed()
SQLITE = Seed(table_comment=False)


class _Passthrough(DelegatingSqlClient):
    """Overrides neither location method."""


class TestDottedSchemaListed:
    async def test_duckdb_lists_it_as_one_location(self, tmp_path: Path) -> None:
        """Spec: database/client-contract › A dotted schema is listed as one location."""
        async with client_for(duck_datasource(tmp_path)) as client:
            location = await listed_dotted_location(client, catalog=DUCK_CATALOG)
        assert (location.name, location.catalog) == (DOTTED, DUCK_CATALOG)

    async def test_duckdb_lists_every_schema_as_a_location(self, tmp_path: Path) -> None:
        async with client_for(duck_datasource(tmp_path)) as client:
            locations = await client.list_schema_locations()
        assert schema_location(name="main", catalog=DUCK_CATALOG) in locations
        assert schema_location(name=DOTTED, catalog=DUCK_CATALOG) in locations

    async def test_sqlite_lists_an_attached_dotted_database(self, tmp_path: Path) -> None:
        db = sqlite_attached(tmp_path)
        with attaching(db):
            async with client_for(db.datasource) as client:
                location = await listed_dotted_location(client, catalog=None)
        assert location.name == DOTTED


class TestDottedSchemaObjects:
    async def test_duckdb(self, tmp_path: Path) -> None:
        """Spec: database/client-contract › A dotted schema's objects are listed."""
        async with client_for(duck_datasource(tmp_path)) as client:
            await check_objects(client, schema_location(name=DOTTED, catalog=DUCK_CATALOG), seed=DUCK)

    async def test_duckdb_without_a_catalog_reads_the_current_one(self, tmp_path: Path) -> None:
        async with client_for(duck_datasource(tmp_path)) as client:
            await check_objects(client, schema_location(name=DOTTED), seed=DUCK)

    async def test_sqlite(self, tmp_path: Path) -> None:
        db = sqlite_attached(tmp_path)
        with attaching(db):
            async with client_for(db.datasource) as client:
                await check_objects(client, schema_location(name=DOTTED), seed=SQLITE)

    async def test_none_is_the_connection_default(self, tmp_path: Path) -> None:
        async with client_for(duck_datasource(tmp_path)) as client:
            objects = await client.list_schema_objects(None)
        assert objects.tables == ["in_main"]


class TestDottedSchemaReflected:
    async def test_duckdb(self, tmp_path: Path) -> None:
        """Spec: database/client-contract › A dotted schema's table is reflected."""
        async with client_for(duck_datasource(tmp_path)) as client:
            await check_reflected(client, seed=DUCK)
            await check_reflected(client, catalog=DUCK_CATALOG, seed=DUCK)

    async def test_sqlite(self, tmp_path: Path) -> None:
        db = sqlite_attached(tmp_path)
        with attaching(db):
            async with client_for(db.datasource) as client:
                await check_reflected(client, seed=SQLITE)


class TestDelegatingClient:
    async def test_forwards_both_location_methods(self, tmp_path: Path) -> None:
        """Spec: database/client-contract › A delegating client forwards the location methods."""
        async with client_for(duck_datasource(tmp_path)) as inner:
            gateway = _Passthrough(inner)
            location = schema_location(name=DOTTED, catalog=DUCK_CATALOG)
            assert await gateway.list_schema_locations() == await inner.list_schema_locations()
            assert await gateway.list_schema_objects(location) == await inner.list_schema_objects(location)


class TestConformance:
    async def test_exercises_the_location_methods(self, tmp_path: Path) -> None:
        """Spec: database/client-contract › Conformance exercises the location methods."""
        path = str(tmp_path / "conformance.duckdb")
        run_duck(path, fixture_statements(dialect="duckdb"))
        ds = DatasourceConfig(name="conf_duckdb", type="duckdb", database=path)
        client = SlayerSQLClient(datasource=ds)
        try:
            report = await run_conformance(client, capabilities=capabilities_for(dialect="duckdb"))
        finally:
            await client.aclose()
            client.close()
        assert {"list_schema_locations", "list_schema_objects"} <= set(report.passed), report
