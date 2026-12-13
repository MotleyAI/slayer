"""Each database's own system schemas are never ingested or drift-read (spec: models/ingest-scope), on fake clients."""

from __future__ import annotations

from typing import Any

import duckdb
import pytest
import sqlglot
from sqlalchemy.dialects.oracle.base import OracleDialect as SaOracleDialect
from sqlalchemy.engine.interfaces import Dialect as SaDialect
from sqlalchemy.sql.elements import quoted_name

import slayer.database.client as client_module
import slayer.live_schema.schema_drift as schema_drift
from slayer.core.models import DatasourceConfig
from slayer.database.client import DelegatingSqlClient, SlayerSQLClient
from slayer.live_schema.schema_scope import IngestScope, live_key, resolve_ingest_scope, sql_table_location
from slayer.sql.dialects import SQLGLOT_NAMES, SqlDialect, dialect_for_ds_type, get_dialect
from slayer.sql.dialects.reflection import NameEquality, ObjectListing, SchemaLocation

_NEVER = "never ingested"


class _Listing(DelegatingSqlClient):
    """Serves ``listed`` as the visible schemas and ``default`` as the connection default."""

    def __init__(self, *, ds_type: str, listed: list[str], default: str | None = None,
                 schema_name: str | None = None) -> None:
        super().__init__(inner=SlayerSQLClient(datasource=DatasourceConfig(
            name="ds", type=ds_type, schema_name=schema_name)))
        self._listed = listed
        self._default = default

    async def list_schema_locations(self) -> list[SchemaLocation]:
        return [SchemaLocation(name=name) for name in self._listed]

    async def default_schema(self) -> str | None:
        return self._default

    async def current_catalog(self) -> str | None:
        return None

    async def name_equality(self) -> NameEquality:
        return dialect_for_ds_type(self.datasource.type).name_equality


async def _scope(client: _Listing, *, requested: list[str] | None = None, all_schemas: bool = False,
                 datasource_schema: str | None = None) -> IngestScope:
    return await resolve_ingest_scope(client=client, requested=requested, all_schemas=all_schemas,
                                      datasource_schema=datasource_schema)


def _in_scope(scope: IngestScope) -> set[str]:
    return {str(ref.location.name) for ref in scope.schemas if ref.location is not None}


def _skipped(scope: IngestScope) -> dict[str, str]:
    return {s.token: s.reason for s in scope.skipped}


# ---------------------------------------------------------------------------
# The per-dialect fact
# ---------------------------------------------------------------------------

_INFO_ANY_CASE: tuple[set[str], set[str], set[str]] = (set(), {"information_schema"}, set())
_PG_FACTS: tuple[set[str], set[str], set[str]] = (
    {"information_schema", "pg_catalog", "pg_toast"}, set(), {"pg_temp_", "pg_toast_temp_"})
_MYSQL_FACTS: tuple[set[str], set[str], set[str]] = (
    {"mysql", "sys"}, {"information_schema", "performance_schema"}, set())

# dialect → (system_schemas, system_schemas_any_case, system_schema_prefixes)
_FACTS: dict[str, tuple[set[str], set[str], set[str]]] = {
    "PostgresDialect": _PG_FACTS,
    "RedshiftDialect": _PG_FACTS,
    "MysqlDialect": _MYSQL_FACTS,
    "MariadbDialect": _MYSQL_FACTS,
    "TsqlDialect": (set(), {"information_schema", "sys"}, set()),
    "ClickhouseDialect": ({"system", "information_schema", "INFORMATION_SCHEMA"}, set(), set()),
    "SnowflakeDialect": ({"INFORMATION_SCHEMA"}, set(), set()),
    "OracleDialect": ({"SYS", "SYSTEM"}, set(), set()),
    "DuckdbDialect": (set(), {"information_schema", "pg_catalog"}, set()),
    "TrinoDialect": _INFO_ANY_CASE,
    "PrestoDialect": _INFO_ANY_CASE,
    "AthenaDialect": _INFO_ANY_CASE,
    "DatabricksDialect": _INFO_ANY_CASE,
    "SparkDialect": (set(), set(), set()),
    "BigqueryDialect": _INFO_ANY_CASE,
    "SqliteDialect": (set(), set(), set()),
}

_DIALECTS = {type(d).__name__: d for d in (
    *(get_dialect(name) for name in SQLGLOT_NAMES), dialect_for_ds_type("mariadb"), dialect_for_ds_type("athena"),
)}


class TestSystemSchemaFacts:
    def test_every_registered_dialect_declares_its_own(self) -> None:
        assert set(_FACTS) == set(_DIALECTS)

    @pytest.mark.parametrize("dialect_name", sorted(_FACTS))
    def test_declared_facts(self, dialect_name: str) -> None:
        dialect = _DIALECTS[dialect_name]
        declared = (set(dialect.system_schemas), set(dialect.system_schemas_any_case),
                    set(dialect.system_schema_prefixes))
        assert declared == _FACTS[dialect_name]

    def test_the_base_declares_none(self) -> None:
        base = SqlDialect()
        assert (set(base.system_schemas), set(base.system_schemas_any_case), set(base.system_schema_prefixes)) == (
            set(), set(), set())

    @pytest.mark.parametrize("dialect_name", sorted(_FACTS))
    def test_system_catalogs_are_unchanged(self, dialect_name: str) -> None:
        expected = {"system", "temp"} if dialect_name == "DuckdbDialect" else set()
        assert set(_DIALECTS[dialect_name].system_catalogs) == expected


# ---------------------------------------------------------------------------
# Ingest scope: listed, requested and persisted schemas
# ---------------------------------------------------------------------------

_CLICKHOUSE_LISTED = ["INFORMATION_SCHEMA", "information_schema", "system", "default", "System", "system.x"]


class TestClickhouseScope:
    async def test_all_schemas_leaves_out_the_servers_own_databases(self) -> None:
        """Spec: models/ingest-scope › All schemas on ClickHouse leaves out the server's own databases."""
        scope = await _scope(_Listing(ds_type="clickhouse", listed=_CLICKHOUSE_LISTED, default="default"),
                             all_schemas=True)
        assert _in_scope(scope) == {"default", "System", "system.x"}
        assert scope.skipped == []

    @pytest.mark.parametrize("requested", ["system", "information_schema", "INFORMATION_SCHEMA"])
    async def test_a_requested_system_database_is_skipped(self, requested: str) -> None:
        """Spec: models/ingest-scope › A requested ClickHouse system database is skipped."""
        scope = await _scope(_Listing(ds_type="clickhouse", listed=_CLICKHOUSE_LISTED, default="default"),
                             requested=[requested])
        assert _in_scope(scope) == set()
        assert list(_skipped(scope)) == [requested]
        assert _NEVER in _skipped(scope)[requested]

    @pytest.mark.parametrize(("requested", "kept"), [
        ('"System"', "System"), ("System", "System"), ('"system.x"', "system.x"),
    ])
    async def test_a_user_database_named_like_a_system_one_is_kept(self, requested: str, kept: str) -> None:
        """Spec: models/ingest-scope › A quoted request keeps its case on ClickHouse."""
        scope = await _scope(_Listing(ds_type="clickhouse", listed=_CLICKHOUSE_LISTED, default="default"),
                             requested=[requested])
        assert _in_scope(scope) == {kept}
        assert scope.skipped == []

    async def test_a_quoted_system_database_is_still_skipped(self) -> None:
        scope = await _scope(_Listing(ds_type="clickhouse", listed=_CLICKHOUSE_LISTED, default="default"),
                             requested=['"system"'])
        assert _in_scope(scope) == set()
        assert list(_skipped(scope)) == ["system"]

    async def test_a_persisted_system_schema_name_is_skipped(self) -> None:
        scope = await _scope(_Listing(ds_type="clickhouse", listed=_CLICKHOUSE_LISTED, default="system"),
                             datasource_schema="system")
        assert _in_scope(scope) == set()
        assert list(_skipped(scope)) == ["system"]
        assert _NEVER in _skipped(scope)["system"]


class TestOtherDatabasesScope:
    async def test_postgres_keeps_other_databases_system_names(self) -> None:
        """Spec: models/ingest-scope › Another database's system names are user schemas on Postgres."""
        listed = ["public", "system", "mysql", "sys", "information_schema", "pg_catalog", "pg_toast", "pg_temp_3",
                  "pg_toast_temp_3"]
        scope = await _scope(_Listing(ds_type="postgres", listed=listed, default="public"), all_schemas=True)
        assert _in_scope(scope) == {"public", "system", "mysql", "sys"}

    @pytest.mark.parametrize("requested", ["INFORMATION_SCHEMA", "PERFORMANCE_SCHEMA", "information_schema", "mysql"])
    async def test_mysql_skips_its_system_schemas(self, requested: str) -> None:
        """Spec: models/ingest-scope › A MySQL system schema is skipped in any case."""
        scope = await _scope(_Listing(ds_type="mysql", listed=["shop"], default="shop"), requested=[requested])
        assert _in_scope(scope) == set()
        assert list(_skipped(scope)) == [requested]

    async def test_mysql_keeps_a_user_database_differing_in_case(self) -> None:
        """Spec: models/ingest-scope › A MySQL user database differing in case from a system one is ingested."""
        listed = ["mysql", "sys", "information_schema", "performance_schema", "SYS", "shop"]
        listing = _Listing(ds_type="mysql", listed=listed, default="shop")
        assert _in_scope(await _scope(listing, all_schemas=True)) == {"SYS", "shop"}
        assert _in_scope(await _scope(listing, requested=["SYS"])) == {"SYS"}

    @pytest.mark.parametrize("requested", ["Sys", "SYS", '"Sys"', "Information_Schema"])
    async def test_sql_server_skips_its_system_schemas_in_any_case(self, requested: str) -> None:
        """Spec: models/ingest-scope › A SQL Server system schema is skipped in any case."""
        scope = await _scope(_Listing(ds_type="sqlserver", listed=["dbo"], default="dbo"), requested=[requested])
        assert _in_scope(scope) == set()
        assert len(scope.skipped) == 1

    async def test_sql_server_keeps_role_schemas(self) -> None:
        listed = ["dbo", "guest", "db_owner", "sys", "INFORMATION_SCHEMA"]
        scope = await _scope(_Listing(ds_type="sqlserver", listed=listed, default="dbo"), all_schemas=True)
        assert _in_scope(scope) == {"dbo", "guest", "db_owner"}

    @pytest.mark.parametrize("requested", ["SYSTEM", "SYS", "system"])
    async def test_oracle_skips_sys_and_system_by_name(self, requested: str) -> None:
        """Spec: models/ingest-scope › A requested SYSTEM schema is skipped on Oracle."""
        scope = await _scope(_Listing(ds_type="oracle", listed=["slayer"], default="slayer"), requested=[requested])
        assert _in_scope(scope) == set()
        assert len(scope.skipped) == 1

    @pytest.mark.parametrize("requested", ["XDB", '"system"'])
    async def test_oracle_ingests_another_requested_user(self, requested: str) -> None:
        scope = await _scope(_Listing(ds_type="oracle", listed=["slayer"], default="slayer"), requested=[requested])
        assert len(scope.schemas) == 1
        assert scope.skipped == []

    async def test_snowflake_leaves_out_its_information_schema(self) -> None:
        listed = ["information_schema", "public"]  # SQLAlchemy's spelling of INFORMATION_SCHEMA and PUBLIC
        scope = await _scope(_Listing(ds_type="snowflake", listed=listed, default="public"), all_schemas=True)
        assert _in_scope(scope) == {"public"}


_SPARK_LISTED = ["default", "information_schema", "slayer"]


class TestSparkScope:
    """Spec: models/ingest-scope › A Spark user database named information_schema is ingested."""

    async def test_all_schemas_keeps_information_schema(self) -> None:
        scope = await _scope(_Listing(ds_type="spark", listed=_SPARK_LISTED, default="default"), all_schemas=True)
        assert _in_scope(scope) == set(_SPARK_LISTED)
        assert scope.skipped == []

    @pytest.mark.parametrize("requested", ["information_schema", "INFORMATION_SCHEMA"])
    async def test_a_requested_information_schema_is_the_listed_database(self, requested: str) -> None:
        scope = await _scope(_Listing(ds_type="spark", listed=_SPARK_LISTED, default="default"),
                             requested=[requested])
        assert _in_scope(scope) == {"information_schema"}
        assert scope.skipped == []

    async def test_a_persisted_information_schema_is_ingested(self) -> None:
        scope = await _scope(_Listing(ds_type="spark", listed=_SPARK_LISTED, default="information_schema",
                                      schema_name="information_schema"), datasource_schema="information_schema")
        assert _in_scope(scope) == {"information_schema"}
        assert scope.skipped == []


# ---------------------------------------------------------------------------
# Drift scope
# ---------------------------------------------------------------------------


def _clickhouse_location(sql_table: str) -> SchemaLocation:
    location = sql_table_location(sql_table, dialect=get_dialect("clickhouse")).schema_location
    assert location is not None
    return location


class TestDriftScope:
    @pytest.mark.parametrize("system", ["system", "information_schema", "INFORMATION_SCHEMA"])
    async def test_a_system_default_is_never_read(self, system: str) -> None:
        """Spec: models/ingest-scope › The drift check never reads a system default schema."""
        client = _Listing(ds_type="clickhouse", listed=_CLICKHOUSE_LISTED, default=system, schema_name=system)
        named = [_clickhouse_location(t) for t in ('"system.x".t', '"System".t', "system.t", "information_schema.t",
                                                    "INFORMATION_SCHEMA.t")]
        scope = await schema_drift._live_schema_refs(client=client, datasource=client.datasource, locations=named)
        assert {str(ref.location.name) for ref in scope.refs if ref.location is not None} == {"system.x", "System"}

    async def test_a_user_default_is_still_read(self) -> None:
        client = _Listing(ds_type="clickhouse", listed=_CLICKHOUSE_LISTED, default="default")
        scope = await schema_drift._live_schema_refs(client=client, datasource=client.datasource,
                                                     locations=[_clickhouse_location("system.t")])
        assert {str(ref.location.name) for ref in scope.refs if ref.location is not None} == {"default"}

    async def test_a_spark_default_named_information_schema_is_read(self) -> None:
        """Spec: models/ingest-scope › The drift check reads a Spark default database named information_schema."""
        client = _Listing(ds_type="spark", listed=_SPARK_LISTED, default="information_schema",
                          schema_name="information_schema")
        named = sql_table_location("slayer.orders", dialect=get_dialect("spark")).schema_location
        assert named is not None
        scope = await schema_drift._live_schema_refs(client=client, datasource=client.datasource, locations=[named])
        assert {str(ref.location.name) for ref in scope.refs if ref.location is not None} == {
            "information_schema", "slayer"}

    async def test_duckdb_system_catalogs_are_never_read(self) -> None:
        client = _DuckdbListing()
        named = [SchemaLocation(name="main", catalog=c) for c in ("system", "temp", "SYSTEM", "other")]
        scope = await schema_drift._live_schema_refs(client=client, datasource=client.datasource, locations=named)
        assert {(ref.location.catalog, ref.location.name) for ref in scope.refs if ref.location is not None} == {
            ("memory", "main"), ("other", "main")}


class _DuckdbListing(_Listing):
    """A DuckDB connection on catalog ``memory``, with catalog ``other`` attached beside ``system`` and ``temp``."""

    def __init__(self) -> None:
        super().__init__(ds_type="duckdb", listed=[], default="main")

    async def list_schema_locations(self) -> list[SchemaLocation]:
        return [SchemaLocation(name="main", catalog=c) for c in ("memory", "other", "system", "temp")]

    async def current_catalog(self) -> str | None:
        return "memory"


# ---------------------------------------------------------------------------
# Oracle's schema listing
# ---------------------------------------------------------------------------

# (USERNAME, ORACLE_MAINTAINED) as ALL_USERS stores them
_ALL_USERS: list[tuple[str, str | None]] = [("SLAYER", "N"), ("SYSTEM", "Y"), ("SYS", "Y"), ("XDB", "Y"), ("OUTLN", "Y"), ("Sales Data", "N"),
              ("lower", "N")]


class _Result:
    def __init__(self, rows: list[tuple[Any, ...]]) -> None:
        self._rows = rows

    def fetchall(self) -> list[tuple[Any, ...]]:
        return self._rows


class _AllUsersConnection:
    """Runs each Oracle catalog query, transpiled, against an in-memory ``ALL_USERS``."""

    def __init__(self, rows: list[tuple[str, str | None]] = _ALL_USERS) -> None:
        self.dialect: SaDialect = SaOracleDialect()
        self._db = duckdb.connect()
        self._db.execute("CREATE SCHEMA sys")
        self._db.execute("CREATE TABLE sys.all_users (username VARCHAR, oracle_maintained VARCHAR)")
        self._db.executemany("INSERT INTO sys.all_users VALUES (?, ?)", rows)
        self._db.execute("CREATE VIEW main.all_users AS SELECT * FROM sys.all_users")

    def exec_driver_sql(self, sql: str) -> _Result:
        return _Result(self._db.execute(sqlglot.transpile(sql, read="oracle", write="duckdb")[0]).fetchall())

    def rollback(self) -> None:
        return None


class _EveryUserInspector:
    """SQLAlchemy's Inspector: every user, maintained ones included."""

    def __init__(self, dialect: SaDialect) -> None:
        self.dialect = dialect

    def get_schema_names(self) -> list[str]:
        return [self.dialect.normalize_name(name) for name, _ in _ALL_USERS]


class TestOracleListing:
    def test_maintained_users_are_left_out_in_sqlalchemys_spelling(self) -> None:
        """Spec: models/ingest-scope › All schemas on Oracle lists no maintained user."""
        connection = _AllUsersConnection()
        listed = get_dialect("oracle").reflect_schema_locations(
            connection=connection,  # pyright: ignore[reportArgumentType]  # a fake catalog connection
            inspector=_EveryUserInspector(connection.dialect))
        assert {live_key(location.name) for location in listed} == {
            ("slayer", False), ("Sales Data", False), ("lower", True)}
        assert all(location.catalog is None for location in listed)

    def test_a_user_with_no_maintained_flag_is_listed(self) -> None:
        connection = _AllUsersConnection(rows=[("SLAYER", None), ("XDB", "Y")])
        listed = get_dialect("oracle").reflect_schema_locations(
            connection=connection,  # pyright: ignore[reportArgumentType]  # a fake catalog connection
            inspector=_EveryUserInspector(connection.dialect))
        assert [str(location.name) for location in listed] == ["slayer"]


def _oracle_client() -> SlayerSQLClient:
    return SlayerSQLClient(datasource=DatasourceConfig(name="ds", type="oracle"))


class TestOracleExistence:
    """A maintained user left out of the listing still exists: explicit requests and drift reach it."""

    @pytest.fixture(autouse=True)
    def _fake_inspector(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(client_module, "_LazyInspector", lambda conn: _EveryUserInspector(conn.dialect))

    @pytest.mark.parametrize(("name", "exists"), [
        ("xdb", True), ("system", True), ("slayer", True), ("Sales Data", True), (quoted_name("lower", True), True),
        ("nobody", False), (quoted_name("xdb", True), False),
    ])
    def test_existence_reads_every_user(self, name: str, exists: bool) -> None:
        connection = _AllUsersConnection()
        assert (_oracle_client()._listed_location(
            connection,  # pyright: ignore[reportArgumentType]  # a fake catalog connection
            SchemaLocation(name=name)) is not None) is exists

    def test_a_maintained_users_objects_are_listed(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(type(get_dialect("oracle")), "reflect_schema_objects",
                            lambda *_, **__: ObjectListing(tables=["xdb_config"]))
        listing = _oracle_client()._list_schema_objects_sync(
            _AllUsersConnection(),  # pyright: ignore[reportArgumentType]  # a fake catalog connection
            location=SchemaLocation(name="xdb"))
        assert listing.tables == ["xdb_config"]
