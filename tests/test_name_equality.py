"""Live names compare by the database's own name equality (spec: models/table-names, models/ingest-scope,
models/schema-drift), on fakes and in-process DuckDB."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
import sqlglot
from sqlalchemy.sql.elements import quoted_name

from slayer.core.models import DatasourceConfig
from slayer.database import engine_factory
from slayer.database.client import DelegatingSqlClient, SlayerSQLClient, classify_dataset_sql
from slayer.live_schema import ingestion
from slayer.live_schema.ingestion import _qualifier_repair_allowed, sql_table_location
from slayer.live_schema.schema_scope import IngestScope, SchemaContext, resolve_ingest_scope
from slayer.sql.dialects import SQLGLOT_NAMES, dialect_for_ds_type, get_dialect
from slayer.sql.dialects.reflection import (
    LevelEquality,
    NameEquality,
    ObjectListing,
    ReflectedForeignKey,
    SchemaLocation,
    TableKeys,
    TableLocation,
)
from tests._dotted_schema_local import run_duck

EXACT = NameEquality()
ASCII = LevelEquality(rule="ascii")
LOWER = LevelEquality(rule="lower")
FOLD = LevelEquality(rule="fold")
FOLD_AI = LevelEquality(rule="fold", ignore_accents=True)
ALL_ASCII = NameEquality(catalogs=ASCII, schemas=ASCII, tables=ASCII)
ALL_LOWER = NameEquality(catalogs=LOWER, schemas=LOWER, tables=LOWER)
ALL_FOLD = NameEquality(catalogs=FOLD, schemas=FOLD, tables=FOLD)
MYSQL_CI = NameEquality(schemas=LOWER, tables=LOWER)
SPARK = NameEquality(schemas=LOWER, tables=LOWER)
_NEVER = "never ingested"


# ---------------------------------------------------------------------------
# Comparison keys
# ---------------------------------------------------------------------------


class TestKeys:
    @pytest.mark.parametrize(("level", "a", "b", "same"), [
        (LevelEquality(), "Shop", "shop", False),
        (ASCII, "Shop", "shop", True),
        (ASCII, "Äpfel", "äpfel", False),
        (LOWER, "Äpfel", "äpfel", True),
        (LOWER, "straße", "STRASSE", False),
        (FOLD, "straße", "STRASSE", True),
        (FOLD, "Apfel", "Äpfel", False),
        (FOLD_AI, "Apfel", "Äpfel", True),
        (FOLD_AI, "apfel", "ÄPFEL", True),
        (FOLD, "ｓｈｏｐ", "shop", False),  # width compares exactly
    ])
    def test_a_level_keys_names(self, level: LevelEquality, a: str, b: str, same: bool) -> None:
        assert (level.key(a) == level.key(b)) is same

    def test_levels_key_independently(self) -> None:
        equality = NameEquality(catalogs=FOLD, schemas=LevelEquality(), tables=ASCII)
        assert equality.catalog_key("CI_DB") == equality.catalog_key("ci_db")
        assert equality.schema_key("Shop") != equality.schema_key("shop")
        assert equality.table_key("Orders", schema="Shop") == equality.table_key("orders", schema="Shop")

    def test_the_default_is_exact(self) -> None:
        assert EXACT.catalog_key("A") != EXACT.catalog_key("a")
        assert EXACT.schema_key("A") != EXACT.schema_key("a")
        assert EXACT.table_key("A", schema=None) != EXACT.table_key("a", schema=None)


class TestBigQueryDatasets:
    """Spec: models/table-names › BigQuery: a dataset created ``is_case_insensitive=TRUE`` folds its names."""

    equality = NameEquality(case_insensitive_schemas=frozenset({"Probe_CI"}))

    def test_a_flagged_datasets_name_folds(self) -> None:
        assert self.equality.schema_key("probe_ci") == self.equality.schema_key("Probe_CI")

    def test_a_flagged_datasets_tables_fold(self) -> None:
        assert self.equality.table_key("orders", schema="probe_ci") == self.equality.table_key("Orders",
                                                                                               schema="Probe_CI")

    def test_an_ordinary_dataset_compares_exactly(self) -> None:
        assert self.equality.schema_key("probe_cs") != self.equality.schema_key("Probe_CS")
        assert self.equality.table_key("orders", schema="Probe_CS") != self.equality.table_key("Orders",
                                                                                               schema="Probe_CS")


# ---------------------------------------------------------------------------
# Per-dialect static values
# ---------------------------------------------------------------------------

_DIALECTS = {type(d).__name__: d for d in (
    *(get_dialect(name) for name in SQLGLOT_NAMES), dialect_for_ds_type("mariadb"), dialect_for_ds_type("athena"),
)}
_STATIC = {"SqliteDialect": ALL_ASCII, "DuckdbDialect": ALL_ASCII, "TrinoDialect": ALL_LOWER, "PrestoDialect": ALL_LOWER, "SparkDialect": SPARK}


@pytest.mark.parametrize("dialect_name", sorted(_DIALECTS))
def test_static_name_equality(dialect_name: str) -> None:
    assert _DIALECTS[dialect_name].name_equality == _STATIC.get(dialect_name, EXACT)


@pytest.mark.parametrize("dialect_name", sorted(set(_DIALECTS) - {"MysqlDialect", "MariadbDialect", "TsqlDialect",
                                                                  "SnowflakeDialect", "BigqueryDialect",
                                                                  "RedshiftDialect"}))
def test_a_static_dialect_reads_nothing(dialect_name: str) -> None:
    connection = _Connection([])
    dialect = _DIALECTS[dialect_name]
    assert dialect.reflect_name_equality(
        connection=connection,  # pyright: ignore[reportArgumentType]  # a fake catalog connection
        inspector=None) == dialect.name_equality
    assert connection.statements == []


# ---------------------------------------------------------------------------
# Live readings, from faked rows
# ---------------------------------------------------------------------------


class _Result:
    def __init__(self, rows: list[tuple[Any, ...]]) -> None:
        self._rows = rows

    def fetchall(self) -> list[tuple[Any, ...]]:
        return list(self._rows)

    def fetchone(self) -> tuple[Any, ...] | None:
        return self._rows[0] if self._rows else None

    def first(self) -> tuple[Any, ...] | None:
        return self.fetchone()

    def scalar(self) -> Any:
        row = self.fetchone()
        return None if row is None else row[0]


class _Connection:
    """Answers every statement with ``rows``, recording what it ran."""

    def __init__(self, rows: list[tuple[Any, ...]]) -> None:
        self.rows = rows
        self.statements: list[str] = []

    def exec_driver_sql(self, statement: str, *_args: Any, **_kwargs: Any) -> _Result:
        self.statements.append(statement)
        return _Result(self.rows)

    def rollback(self) -> None:
        return None


def _read(ds_type: str, rows: list[tuple[Any, ...]]) -> tuple[NameEquality, list[str]]:
    connection = _Connection(rows)
    equality = dialect_for_ds_type(ds_type).reflect_name_equality(
        connection=connection,  # pyright: ignore[reportArgumentType]  # a fake catalog connection
        inspector=None)
    return equality, connection.statements


class TestMysqlReading:
    @pytest.mark.parametrize(("setting", "expected"), [(0, EXACT), (1, MYSQL_CI), (2, MYSQL_CI)])
    def test_lower_case_table_names(self, setting: int, expected: NameEquality) -> None:
        """Spec: database/client-contract › A case-insensitive MySQL server is reported."""
        assert _read("mysql", [(setting,)])[0] == expected

    @pytest.mark.parametrize("rows", [[], [(None,)]])
    def test_no_reading_is_exact(self, rows: list[tuple[Any, ...]]) -> None:
        assert _read("mysql", rows)[0] == EXACT


# COLLATIONPROPERTY(…, 'ComparisonStyle'): 1 ignore case, 2 ignore accents, 65536 kana, 131072 width.
_CS_AS, _CI_AS, _CI_AI, _KANA_WIDTH_ONLY = 0, 196609, 196611, 196608


class TestRedshiftReading:
    @pytest.mark.parametrize(("setting", "expected"), [("off", ALL_ASCII), ("on", EXACT)])
    def test_enable_case_sensitive_identifier(self, setting: str, expected: NameEquality) -> None:
        """Spec: models/table-names › A quoted request in another case on Redshift."""
        equality, statements = _read("redshift", [(setting,)])
        assert equality == expected
        assert any("enable_case_sensitive_identifier" in s.lower() for s in statements), statements

    @pytest.mark.parametrize("rows", [[], [(None,)]])
    def test_no_reading_is_exact(self, rows: list[tuple[Any, ...]]) -> None:
        assert _read("redshift", rows)[0] == EXACT


class TestSqlServerReading:
    """One read: (server collation's ComparisonStyle, current database collation's ComparisonStyle)."""

    def test_a_case_sensitive_database_on_a_case_insensitive_server(self) -> None:
        """Spec: database/client-contract › A SQL Server collation is reported per level."""
        assert _read("sqlserver", [(_CI_AS, _CS_AS)])[0] == NameEquality(catalogs=FOLD)

    def test_a_case_insensitive_database(self) -> None:
        assert _read("sqlserver", [(_CI_AS, _CI_AS)])[0] == ALL_FOLD

    def test_an_accent_insensitive_database(self) -> None:
        equality = _read("sqlserver", [(_CI_AS, _CI_AI)])[0]
        assert equality == NameEquality(catalogs=FOLD, schemas=FOLD_AI, tables=FOLD_AI)
        assert equality.schema_key("Apfel") == equality.schema_key("Äpfel")

    def test_kana_and_width_compare_exactly(self) -> None:
        assert _read("sqlserver", [(_KANA_WIDTH_ONLY, _KANA_WIDTH_ONLY)])[0] == EXACT

    def test_no_reading_is_exact(self) -> None:
        assert _read("sqlserver", [])[0] == EXACT


@pytest.mark.parametrize(("ds_type", "rows"), [
    ("mysql", [(1,)]), ("sqlserver", [(_CI_AS, _CI_AS)]), ("snowflake", []), ("bigquery", []),
])
def test_every_probe_is_a_read_built_as_ast(ds_type: str, rows: list[tuple[Any, ...]]) -> None:
    name = dialect_for_ds_type(ds_type).sqlglot_name
    _, statements = _read(ds_type, rows)
    assert statements
    for sql in statements:
        assert classify_dataset_sql(sql, dialect=name) == "read_only", sql
        assert sqlglot.parse_one(sql, read=name).sql(dialect=name, normalize_functions=False) == sql


# ---------------------------------------------------------------------------
# Keys apply to denoted names
# ---------------------------------------------------------------------------


class TestDenotedKeys:
    def test_snowflakes_default_keeps_quoted_and_unquoted_apart(self) -> None:
        ctx = SchemaContext(ds_type="snowflake", name_equality=EXACT)
        assert ctx.table_identity('"foo".t') != ctx.table_identity("foo.t")

    def test_snowflakes_quoted_identifiers_ignoring_case_make_them_one(self) -> None:
        ctx = SchemaContext(ds_type="snowflake", name_equality=ALL_FOLD)
        assert ctx.table_identity('"foo".t') == ctx.table_identity("foo.t")
        assert ctx.table_identity('"Mixed".orders') == ctx.table_identity("MIXED.ORDERS")

    def test_duckdb_ignores_the_case_of_ascii_letters(self) -> None:
        ctx = SchemaContext(ds_type="duckdb", name_equality=ALL_ASCII)
        assert ctx.table_identity("shop.orders") == ctx.table_identity('"Shop"."Orders"')
        assert ctx.table_identity('"äpfel".t') != ctx.table_identity('"Äpfel".t')

    def test_an_exact_database_keeps_case_apart(self) -> None:
        ctx = SchemaContext(ds_type="mysql", name_equality=EXACT)
        assert ctx.table_identity("Shop.orders") != ctx.table_identity("shop.orders")

    def test_a_case_insensitive_mysql_server(self) -> None:
        ctx = SchemaContext(ds_type="mysql", name_equality=MYSQL_CI)
        assert len({ctx.table_identity(t) for t in ("shop.orders", "Shop.orders", "Shop.Orders", "SHOP.ORDERS")}) == 1

    def test_a_case_differing_current_catalog(self) -> None:
        ctx = SchemaContext(ds_type="duckdb", current_catalog="Other", name_equality=ALL_ASCII)
        assert ctx.catalog_key("OTHER") is None
        assert SchemaContext(ds_type="duckdb", current_catalog="Other", name_equality=EXACT).catalog_key(
            "OTHER") is not None

    def test_spark_lower_cases_database_and_table_names(self) -> None:
        """Spec: models/table-names › A case-differing stored table name on Spark."""
        ctx = SchemaContext(ds_type="spark", name_equality=get_dialect("spark").name_equality)
        assert ctx.table_identity("SLAYER.ORDERS") == ctx.table_identity("slayer.orders")

    def test_a_bigquery_dataset_flagged_case_insensitive(self) -> None:
        ctx = SchemaContext(ds_type="bigquery",
                            name_equality=NameEquality(case_insensitive_schemas=frozenset({"Probe_CI"})))
        assert ctx.table_identity("probe_ci.orders") == ctx.table_identity("Probe_CI.Orders")
        assert ctx.table_identity("probe_cs.orders") != ctx.table_identity("Probe_CS.Orders")


# ---------------------------------------------------------------------------
# Ingest scope on a faked server
# ---------------------------------------------------------------------------


class _Server(DelegatingSqlClient):
    """Serves ``listed`` schemas, the ``default`` one and the server's ``equality``."""

    def __init__(self, *, ds_type: str, listed: list[str], default: str | None, equality: NameEquality,
                 current_catalog: str | None = None) -> None:
        super().__init__(inner=SlayerSQLClient(datasource=DatasourceConfig(name="ds", type=ds_type)))
        self._listed, self._default, self._equality, self._catalog = listed, default, equality, current_catalog

    async def list_schema_locations(self) -> list[SchemaLocation]:
        return [SchemaLocation(name=name) for name in self._listed]

    async def default_schema(self) -> str | None:
        return self._default

    async def current_catalog(self) -> str | None:
        return self._catalog

    async def name_equality(self) -> NameEquality:
        return self._equality


async def _scope(client: _Server, *, requested: list[str] | None = None, all_schemas: bool = False) -> IngestScope:
    return await resolve_ingest_scope(client=client, requested=requested, all_schemas=all_schemas,
                                      datasource_schema=None)


def _in_scope(scope: IngestScope) -> list[str]:
    return [str(ref.location.name) for ref in scope.schemas if ref.location is not None]


_MYSQL_LISTED = ["mysql", "sys", "information_schema", "performance_schema", "shop", "app"]


class TestMysqlScope:
    @pytest.mark.parametrize("requested", ["SYS", "MYSQL", "Sys"])
    async def test_a_system_schema_in_another_case_on_a_case_insensitive_server_is_skipped(
        self, requested: str,
    ) -> None:
        """Spec: models/ingest-scope › A MySQL system schema in another case on a case-insensitive server is
        skipped."""
        scope = await _scope(_Server(ds_type="mysql", listed=_MYSQL_LISTED, default="app", equality=MYSQL_CI),
                             requested=[requested])
        assert _in_scope(scope) == []
        assert [(s.token, _NEVER in s.reason) for s in scope.skipped] == [(requested, True)]

    async def test_a_case_sensitive_server_keeps_a_user_sys(self) -> None:
        listed = [*_MYSQL_LISTED, "SYS"]
        scope = await _scope(_Server(ds_type="mysql", listed=listed, default="app", equality=EXACT),
                             requested=["SYS"])
        assert _in_scope(scope) == ["SYS"]

    async def test_a_request_in_another_case_is_the_listed_schema(self) -> None:
        """Spec: models/table-names › A request in another case on a case-insensitive MySQL server."""
        scope = await _scope(_Server(ds_type="mysql", listed=_MYSQL_LISTED, default="app", equality=MYSQL_CI),
                             requested=["Shop"])
        (ref,) = scope.schemas
        assert ref.qualify("orders", dialect=get_dialect("mysql")) == "shop.orders"
        assert "shop" not in scope.other_schemas
        assert "app" in scope.other_schemas


class TestSqlServerScope:
    async def test_a_case_differing_current_catalog(self) -> None:
        """Spec: models/table-names › A case-differing current catalog on SQL Server."""
        server = _Server(ds_type="sqlserver", listed=["dbo", "sales"], default="dbo", current_catalog="ci_db",
                         equality=NameEquality(catalogs=FOLD))
        scope = await _scope(server, requested=["CI_DB.dbo"])
        assert _in_scope(scope) == ["dbo"]
        assert scope.skipped == []


class TestClickhouseScope:
    async def test_a_database_comparing_names_exactly_keeps_case_differing_schemas_apart(self) -> None:
        """Spec: models/table-names › A database comparing names exactly keeps case-differing schemas apart."""
        scope = await _scope(_Server(ds_type="clickhouse", listed=["Shop", "shop", "default"], default="default",
                                     equality=EXACT), all_schemas=True)
        assert sorted(_in_scope(scope)) == ["Shop", "default", "shop"]


class TestSparkScope:
    async def test_a_request_in_another_case_is_the_listed_database(self) -> None:
        """Spec: models/table-names › A request in another case on Spark."""
        server = _Server(ds_type="spark", listed=["default", "slayer"], default="default",
                         equality=get_dialect("spark").name_equality)
        scope = await _scope(server, requested=["SLAYER"])
        (ref,) = scope.schemas
        assert ref.qualify("orders", dialect=get_dialect("spark")) == "slayer.orders"
        assert scope.skipped == []


class _SparkInspector:
    """impyla's Inspector: Spark resolves the database in any case; ``has_table`` compares the table exactly."""

    def get_table_names(self, schema: str | None = None) -> list[str]:
        return ["orders"] if (schema or "").lower() == "slayer" else []

    def has_table(self, table_name: str, schema: str | None = None) -> bool:
        return table_name in self.get_table_names(schema=schema)


class TestSparkTableExistence:
    """Spec: models/table-names › A case-differing stored table name on Spark (its existence check)."""

    @pytest.mark.parametrize(("location", "exists"), [
        (TableLocation(name="ORDERS", schema_name="SLAYER"), True),
        (TableLocation(name="orders", schema_name="slayer"), True),
        (TableLocation(name="nope", schema_name="slayer"), False),
    ])
    def test_existence_compares_by_sparks_equality(self, location: TableLocation, exists: bool) -> None:
        assert get_dialect("spark").reflect_table_exists(
            connection=None, inspector=_SparkInspector(), location=location) is exists


# ---------------------------------------------------------------------------
# Re-ingest qualifier repair
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(("equality", "allowed"), [(ALL_ASCII, True), (EXACT, False)])
def test_qualifier_repair_matches_a_case_differing_default_schema(equality: NameEquality, allowed: bool) -> None:
    assert _qualifier_repair_allowed(
        bare_name="orders", fresh_schema="MAIN", default_schema_name="main", default_objects=None,
        schema_ctx=SchemaContext(ds_type="duckdb", default_schema="main", name_equality=equality),
    ) is allowed


class _QuotedDefaultTable(_Server):
    """Snowflake whose default schema ``PUBLIC`` holds only quoted ``"orders"``."""

    def __init__(self) -> None:
        super().__init__(ds_type="snowflake", listed=["PUBLIC", "OTHER"], default="PUBLIC", equality=EXACT)

    async def list_schema_objects(self, location: SchemaLocation | None) -> ObjectListing:
        return ObjectListing(tables=[quoted_name("orders", True)])


async def test_qualifier_repair_keeps_a_quoted_default_table() -> None:
    """A bare ``"orders"`` names the default schema's quoted table: no repair to another schema's."""
    ctx = SchemaContext(ds_type="snowflake", default_schema="PUBLIC")
    default_name, default_objects = await ingestion._default_schema_membership(_QuotedDefaultTable(), ctx=ctx)
    assert not _qualifier_repair_allowed(
        bare_name=sql_table_location('"orders"', dialect=get_dialect("snowflake")).name, fresh_schema="OTHER",
        default_schema_name=default_name, default_objects=default_objects, schema_ctx=ctx,
    )


# ---------------------------------------------------------------------------
# Foreign-key binding across a case-differing reflected name
# ---------------------------------------------------------------------------

_FK_DDL = [
    "CREATE TABLE customers (id INTEGER PRIMARY KEY, name VARCHAR)",
    "CREATE TABLE orders (id INTEGER PRIMARY KEY, customer_id INTEGER REFERENCES customers(id), "
    "parent_id INTEGER REFERENCES orders(id))",
]


class _UpperReferredKeys(DelegatingSqlClient):
    """Reports every foreign key's referred schema and table upper-cased, as a server might."""

    referred_schema = "MAIN"

    async def reflect_table_keys(self, location: TableLocation) -> TableKeys:
        keys = await self.inner.reflect_table_keys(location)
        upper = [ReflectedForeignKey.model_validate({
            **fk.model_dump(), "referred_schema": self.referred_schema, "referred_table": fk.referred_table.upper(),
        }) for fk in keys.foreign_keys]
        return keys.model_copy(update={"foreign_keys": upper})


class _OtherSchemaKeys(_UpperReferredKeys):
    referred_schema = "ARCHIVE"


class _UpperReferredKeysExact(_UpperReferredKeys):
    async def name_equality(self) -> NameEquality:
        return EXACT


async def _fk_targets(tmp_path: Path, client_cls: type[_UpperReferredKeys]) -> dict[str, list[str]]:
    path = str(tmp_path / "memory.duckdb")
    run_duck(path, _FK_DDL)
    ds = DatasourceConfig(name="ds", type="duckdb", database=path)
    client = client_cls(SlayerSQLClient(datasource=ds))
    try:
        report = await ingestion.ingest_datasource_report_async(ds, client=client)
    finally:
        await client.aclose()
        client.close()
        engine_factory.invalidate_engine(ds)
    return {d.name: [r.to for r in d.relationships] for d in report.datasets}


class TestForeignKeyBinding:
    async def test_a_case_differing_referred_name_binds(self, tmp_path: Path) -> None:
        """Spec: models/table-names › Foreign keys bind across a case-differing reflected name."""
        targets = await _fk_targets(tmp_path, _UpperReferredKeys)
        assert targets["orders"] == ["customers"]

    async def test_a_case_differing_self_reference_is_still_skipped(self, tmp_path: Path) -> None:
        assert "orders" not in (await _fk_targets(tmp_path, _UpperReferredKeys))["orders"]

    async def test_an_exact_database_leaves_it_unbound(self, tmp_path: Path) -> None:
        targets = await _fk_targets(tmp_path, _UpperReferredKeysExact)
        assert targets["orders"] == []

    async def test_another_schema_stays_unbound(self, tmp_path: Path) -> None:
        assert (await _fk_targets(tmp_path, _OtherSchemaKeys))["orders"] == []
