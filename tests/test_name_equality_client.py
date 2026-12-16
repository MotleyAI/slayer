"""The client reports the database's name equality (spec: database/client-contract)."""

from __future__ import annotations

from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import pytest
from pytest_postgresql import factories
from sqlalchemy.exc import OperationalError

from slayer.core.models import DatasourceConfig
from slayer.database import engine_factory
from slayer.database.client import (
    AuthenticationRefused,
    DatabaseUnavailable,
    DelegatingSqlClient,
    SlayerSQLClient,
    SqlClient,
    name_equality_of,
)
from slayer.database.conformance import capabilities_for, fixture_statements, run_conformance
from slayer.live_schema import ingestion
from slayer.live_schema.schema_scope import SchemaContext, resolve_ingest_scope
from slayer.sql.dialects.postgres import PostgresDialect
from slayer.sql.dialects.reflection import LevelEquality, NameEquality, SchemaLocation
from tests._dotted_schema_local import run_duck
from tests._gateway_harness import PredatingClient
from tests._pg_helpers import pg_database

name_equality_pg = factories.postgresql_proc(port=None, postgres_options="-c unix_socket_directories=")

EXACT = NameEquality()
LOWER = NameEquality(schemas=LevelEquality(rule="lower"), tables=LevelEquality(rule="lower"))


@pytest.fixture
def shop_duck(tmp_path: Path) -> DatasourceConfig:
    """A DuckDB file holding schema ``Shop`` with table ``orders``."""
    path = str(tmp_path / "memory.duckdb")
    run_duck(path, ['CREATE SCHEMA "Shop"', 'CREATE TABLE "Shop".orders (id INTEGER)'])
    return DatasourceConfig(name="ds", type="duckdb", database=path)


@pytest.fixture
def postgres_ds(name_equality_pg: Any) -> Any:
    with pg_database(name_equality_pg, statements=["CREATE TABLE t (x INTEGER)"], name="ne") as ds:
        yield ds


async def _closed(client: Any) -> None:
    await client.aclose()
    client.close()


def test_the_protocol_declares_it() -> None:
    assert hasattr(SqlClient, "name_equality")


class TestFailures:
    async def test_a_failed_read_compares_exactly(
        self, postgres_ds: DatasourceConfig, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Spec: database/client-contract › A failed read compares exactly."""

        def rejected(self: Any, *, connection: Any, inspector: Any) -> NameEquality:
            connection.exec_driver_sql("SELECT nothing FROM no_such_relation")
            raise AssertionError("unreachable")

        monkeypatch.setattr(PostgresDialect, "reflect_name_equality", rejected)
        client = SlayerSQLClient(datasource=postgres_ds)
        try:
            assert await client.name_equality() == EXACT
            assert await client.list_schema_locations()
        finally:
            await _closed(client)

    async def test_an_unreachable_database_raises(self) -> None:
        client = SlayerSQLClient(datasource=DatasourceConfig(
            name="down", type="mysql", host="127.0.0.1", port=1, database="x", username="u", password="p"))
        try:
            with pytest.raises(DatabaseUnavailable):
                await client.name_equality()
        finally:
            client.close()

    async def test_refused_credentials_raise(self, postgres_ds: DatasourceConfig, monkeypatch: pytest.MonkeyPatch) -> None:
        def refused(self: Any, *, connection: Any, inspector: Any) -> NameEquality:
            raise OperationalError("SELECT 1", {}, Exception('password authentication failed for user "u"'))

        monkeypatch.setattr(PostgresDialect, "reflect_name_equality", refused)
        client = SlayerSQLClient(datasource=postgres_ds)
        try:
            with pytest.raises(AuthenticationRefused):
                await client.name_equality()
        finally:
            await _closed(client)

    async def test_refused_credentials_fail_a_schema_listing(
        self, postgres_ds: DatasourceConfig, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        def refused(self: Any, *, connection: Any, inspector: Any) -> NameEquality:
            raise OperationalError("SELECT 1", {}, Exception('password authentication failed for user "u"'))

        monkeypatch.setattr(PostgresDialect, "reflect_name_equality", refused)
        client = SlayerSQLClient(datasource=postgres_ds)
        public = SchemaLocation(name="public")
        try:
            with pytest.raises(AuthenticationRefused):
                await client.list_schema_objects(public)
        finally:
            await _closed(client)

    @pytest.mark.parametrize(("error", "raised"), [
        (DatabaseUnavailable("down"), DatabaseUnavailable), (AuthenticationRefused("no"), AuthenticationRefused),
    ])
    async def test_the_context_raises_when_unreachable(
        self, shop_duck: DatasourceConfig, error: Exception, raised: type[Exception],
    ) -> None:
        class _Down(DelegatingSqlClient):
            async def name_equality(self) -> NameEquality:
                raise error

        client = _Down(SlayerSQLClient(datasource=shop_duck))
        try:
            with pytest.raises(raised):
                await SchemaContext.read(client)
        finally:
            await _closed(client)
            engine_factory.invalidate_engine(shop_duck)


class TestPredatingClient:
    @pytest.fixture
    async def recording(self, shop_duck: DatasourceConfig) -> AsyncIterator[PredatingClient]:
        inner = SlayerSQLClient(datasource=shop_duck)
        yield PredatingClient(inner=inner, datasource=shop_duck)
        await _closed(inner)
        engine_factory.invalidate_engine(shop_duck)

    async def test_it_compares_exactly(self, recording: PredatingClient) -> None:
        assert await name_equality_of(recording) == EXACT
        assert (await SchemaContext.read(
            recording)).name_equality == EXACT  # pyright: ignore[reportArgumentType]  # predates name_equality()

    async def test_its_datasource_ingests(self, recording: PredatingClient) -> None:
        """Spec: database/client-contract › A client predating the method."""
        scope = await resolve_ingest_scope(
            client=recording,  # pyright: ignore[reportArgumentType]  # predates name_equality()
            requested=["Shop", "shop"], all_schemas=False, datasource_schema=None)
        assert len(scope.schemas) == 2
        report = await ingestion.ingest_datasource_report_async(
            recording.datasource,
            client=recording,  # pyright: ignore[reportArgumentType]  # predates name_equality()
            schemas=["Shop"])
        assert [d.source_table() for d in report.datasets] == ["Shop.orders"]


async def test_a_case_differing_schema_lists_its_objects(shop_duck: DatasourceConfig) -> None:
    """DuckDB ignores ASCII case: ``SHOP`` lists the objects of schema ``Shop``."""
    client = SlayerSQLClient(datasource=shop_duck)
    try:
        assert (await client.list_schema_objects(SchemaLocation(name="SHOP"))).tables == ["orders"]
    finally:
        await _closed(client)
        engine_factory.invalidate_engine(shop_duck)


class TestDelegation:
    async def test_a_delegating_client_forwards_it(self, shop_duck: DatasourceConfig) -> None:
        """Spec: database/client-contract › A delegating client forwards the name equality."""

        class _Lowering(DelegatingSqlClient):
            async def name_equality(self) -> NameEquality:
                return LOWER

        class _Gateway(DelegatingSqlClient):
            pass

        client = _Gateway(_Lowering(SlayerSQLClient(datasource=shop_duck)))
        try:
            assert await client.name_equality() == LOWER
        finally:
            await _closed(client)
            engine_factory.invalidate_engine(shop_duck)

    async def test_the_default_client_reports_its_dialects_equality(self, shop_duck: DatasourceConfig) -> None:
        client = SlayerSQLClient(datasource=shop_duck)
        try:
            assert await client.name_equality() == NameEquality(
                catalogs=LevelEquality(rule="ascii"), schemas=LevelEquality(rule="ascii"),
                tables=LevelEquality(rule="ascii"))
            assert (await SchemaContext.read(client)).name_equality == await client.name_equality()
        finally:
            await _closed(client)
            engine_factory.invalidate_engine(shop_duck)


def _conformance_duck(tmp_path: Path) -> DatasourceConfig:
    path = str(tmp_path / "conformance.duckdb")
    run_duck(path, fixture_statements(dialect="duckdb"))
    return DatasourceConfig(name="conf", type="duckdb", database=path)


class TestConformance:
    async def test_conformance_exercises_it(self, tmp_path: Path) -> None:
        """Spec: database/client-contract › Conformance exercises the name equality."""
        ds = _conformance_duck(tmp_path)
        client = SlayerSQLClient(datasource=ds)
        try:
            report = await run_conformance(client, capabilities=capabilities_for(dialect="duckdb"))
        finally:
            await _closed(client)
            engine_factory.invalidate_engine(ds)
        assert "name_equality" in report.passed

    async def test_a_wrong_answer_fails_it(self, tmp_path: Path) -> None:
        class _Broken(DelegatingSqlClient):
            async def name_equality(self) -> Any:
                return "case-insensitive"

        ds = _conformance_duck(tmp_path)
        client = _Broken(SlayerSQLClient(datasource=ds))
        try:
            report = await run_conformance(client, capabilities=capabilities_for(dialect="duckdb"))
        finally:
            await _closed(client)
            engine_factory.invalidate_engine(ds)
        assert "name_equality" in report.failed
