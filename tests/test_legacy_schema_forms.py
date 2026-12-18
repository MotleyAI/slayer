"""String-only schema methods and unquoted dotted schema spellings keep working, deprecated (spec:
compatibility/legacy-call-forms), on DuckDB. The Postgres spellings are in ``test_dotted_schema_postgres.py``."""

from __future__ import annotations

import warnings
from collections.abc import Generator
from contextlib import contextmanager
from pathlib import Path
from typing import Any, cast

import pytest
import sqlalchemy as sa

from slayer.core.models import DatasourceConfig
from slayer.database.client import DelegatingSqlClient, ObjectListing, SlayerSQLClient, SqlClient
from slayer.live_schema import ingestion
from slayer.live_schema.ingestion import IngestionScanReport
from tests._dotted_schema import DOTTED
from tests._dotted_schema_local import DUCK_CATALOG, client_for, duck_datasource
from tests._engine_helpers import disposable_engine

_PLAIN = ["CREATE SCHEMA analytics", "CREATE TABLE analytics.orders (id INTEGER PRIMARY KEY, amount INTEGER)",
          "CREATE VIEW analytics.orders_v AS SELECT * FROM analytics.orders"]
_LOCATION_METHODS = ("list_schema_locations", "list_schema_objects")


class _StringOnly:
    """A third-party client with the string schema methods only: ``catalog.schema`` tokens, read off DuckDB's
    catalog; every other read forwards to ``inner``."""

    def __init__(self, inner: SlayerSQLClient) -> None:
        self.inner = inner

    def __getattr__(self, name: str) -> Any:
        if name in _LOCATION_METHODS:
            raise AttributeError(name)
        return getattr(self.inner, name)

    async def _column(self, sql: str) -> list[str]:
        return [next(iter(row.values())) for row in (await self.inner.execute(sql)).rows]

    async def list_schemas(self) -> list[str]:
        return await self._column("SELECT database_name || '.' || schema_name FROM duckdb_schemas() ORDER BY 1")

    async def list_objects(self, schema: str | None) -> ObjectListing:
        catalog, _, name = (schema or f"{DUCK_CATALOG}.main").partition(".")
        where = f"database_name = '{catalog}' AND schema_name = '{name}' AND NOT internal"
        return ObjectListing(
            tables=await self._column(f"SELECT table_name FROM duckdb_tables() WHERE {where} ORDER BY 1"),
            views=await self._column(f"SELECT view_name FROM duckdb_views() WHERE {where} ORDER BY 1"),
        )


class _HalfMigrated(_StringOnly):
    """Lists schema locations, but objects only by string."""

    async def list_schema_locations(self) -> Any:
        return await self.inner.list_schema_locations()  # type: ignore[attr-defined]


class _SubclassesTheProtocol(_StringOnly):
    """A string-only client subclassing ``SqlClient`` explicitly: its location methods are the Protocol's stubs."""

    list_schema_locations = SqlClient.list_schema_locations
    list_schema_objects = SqlClient.list_schema_objects


class _Gateway(DelegatingSqlClient):
    """Overrides nothing."""


class _HidesAnalytics(DelegatingSqlClient):
    """A gateway serving its own listing through the string methods only: ``analytics`` hidden."""

    async def list_schemas(self) -> list[str]:
        return [s for s in await _StringOnly(cast(SlayerSQLClient, self.inner)).list_schemas()
                if not s.endswith(".analytics")]


@contextmanager
def _future_warnings() -> Generator[list[str]]:
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        messages: list[str] = []
        yield messages
    messages.extend(str(w.message) for w in caught if issubclass(w.category, FutureWarning))


def _tables(report: IngestionScanReport) -> dict[str, str | None]:
    return {d.name: d.source_table() for d in report.datasets}


async def _report(ds: DatasourceConfig, client: SqlClient | _StringOnly, **scope: Any) -> IngestionScanReport:
    return await ingestion.ingest_datasource_report_async(ds, client=cast(SqlClient, client), **scope)


@pytest.fixture
def plain_ds(tmp_path: Path) -> DatasourceConfig:
    return duck_datasource(tmp_path, seed=False, extra=_PLAIN)


_SCOPES = [{"all_schemas": True}, {"schemas": ["analytics"]}, {}]


class TestStringOnlyClients:
    @pytest.mark.parametrize("scope", _SCOPES)
    async def test_a_string_only_client_still_ingests(self, plain_ds: DatasourceConfig, scope: dict) -> None:
        """Spec: compatibility/legacy-call-forms › A string-only client still ingests."""
        async with client_for(plain_ds) as client:
            expected = _tables(await _report(plain_ds, client, **scope))
            with _future_warnings() as messages:
                got = _tables(await _report(plain_ds, _StringOnly(client), **scope))
        assert got == expected
        assert any(all(m in message for m in _LOCATION_METHODS) for message in messages), messages

    @pytest.mark.parametrize("scope", _SCOPES)
    async def test_a_string_only_protocol_subclass_still_ingests(self, plain_ds: DatasourceConfig, scope: dict) -> None:
        """Spec: compatibility/legacy-call-forms › A string-only client still ingests."""
        async with client_for(plain_ds) as client:
            expected = _tables(await _report(plain_ds, client, **scope))
            with _future_warnings():
                got = _tables(await _report(plain_ds, _SubclassesTheProtocol(client), **scope))
        assert got == expected

    @pytest.mark.parametrize("scope", _SCOPES)
    async def test_a_delegating_client_over_a_string_only_client_still_ingests(
        self, plain_ds: DatasourceConfig, scope: dict,
    ) -> None:
        """Spec: compatibility/legacy-call-forms › A delegating client over a string-only client still ingests."""
        async with client_for(plain_ds) as client:
            expected = _tables(await _report(plain_ds, client, **scope))
            with _future_warnings() as messages:
                got = _tables(await _report(plain_ds, _Gateway(cast(SqlClient, _StringOnly(client))), **scope))
        assert got == expected
        assert messages

    @pytest.mark.parametrize("scope", _SCOPES)
    async def test_a_client_with_one_location_method_still_ingests(
        self, plain_ds: DatasourceConfig, scope: dict,
    ) -> None:
        async with client_for(plain_ds) as client:
            expected = _tables(await _report(plain_ds, client, **scope))
            with _future_warnings() as messages:
                got = _tables(await _report(plain_ds, _HalfMigrated(client), **scope))
        assert got == expected
        assert any("list_schema_objects" in message for message in messages), messages

    async def test_a_delegating_client_overriding_only_the_string_methods_keeps_its_listing(
        self, plain_ds: DatasourceConfig,
    ) -> None:
        """Spec: compatibility/legacy-call-forms › A delegating client overriding only the string methods keeps
        its listing."""
        async with client_for(plain_ds) as client:
            with _future_warnings() as messages:
                got = _tables(await _report(plain_ds, _HidesAnalytics(client), all_schemas=True))
        assert got == {"in_main": "in_main"}
        assert messages

    async def test_the_default_client_does_not_warn(self, plain_ds: DatasourceConfig) -> None:
        async with client_for(plain_ds) as client:
            with _future_warnings() as messages:
                await _report(plain_ds, client, all_schemas=True)
        assert messages == []


class TestDefaultClientStringMethods:
    async def test_list_schemas_returns_the_old_tokens_and_warns(self, plain_ds: DatasourceConfig) -> None:
        """Spec: compatibility/legacy-call-forms › The default client's string methods warn."""
        with disposable_engine(f"duckdb:///{plain_ds.database}") as engine, engine.connect() as conn:
            before = list(sa.inspect(conn).get_schema_names())
        async with client_for(plain_ds) as client:
            with pytest.warns(FutureWarning, match="list_schema_locations"):
                assert await client.list_schemas() == before

    @pytest.mark.parametrize(("schema", "expected"), [
        ("analytics", ObjectListing(tables=["orders"], views=["orders_v"])),
        (f"{DUCK_CATALOG}.analytics", ObjectListing(tables=["orders"], views=["orders_v"])),
        (None, ObjectListing(tables=["in_main"])),
    ])
    async def test_list_objects_returns_the_old_listing_and_warns(
        self, plain_ds: DatasourceConfig, schema: str | None, expected: ObjectListing,
    ) -> None:
        async with client_for(plain_ds) as client:
            with pytest.warns(FutureWarning, match="list_schema_objects"):
                assert await client.list_objects(schema) == expected


class TestUnquotedDottedSpelling:
    async def test_more_than_two_unquoted_parts_keep_the_first_dot_reading_on_duckdb(self, tmp_path: Path) -> None:
        ds = duck_datasource(tmp_path)
        async with client_for(ds) as client:
            with pytest.warns(FutureWarning, match="quote"):
                report = await _report(ds, client, schemas=[f"{DUCK_CATALOG}.{DOTTED}"])
        assert _tables(report)["orders"] == 'memory."sales.v1".orders'

    async def test_a_quoted_spelling_does_not_warn(self, tmp_path: Path) -> None:
        ds = duck_datasource(tmp_path)
        async with client_for(ds) as client:
            with _future_warnings() as messages:
                report = await _report(ds, client, schemas=[f'{DUCK_CATALOG}."{DOTTED}"'])
        assert messages == []
        assert "orders" in _tables(report)
