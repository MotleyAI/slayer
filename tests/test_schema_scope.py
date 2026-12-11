"""Pure-unit tests for the schema-identity value objects.

No database: exercises ``SchemaRef`` (the one owner of schema identity), the
single ``sql_table_location`` reader, the
system-schema filter, and the shared scope-conflict validator. Resolution
precedence / dedup / current-catalog preference is inherently dialect- and
catalog-semantic and lives in ``test_ingestion_schema_qualification.py`` instead.
"""
from __future__ import annotations

import importlib
from typing import Any

import pytest
from pydantic import ValidationError
from sqlalchemy.sql.elements import quoted_name

from slayer.live_schema.schema_scope import (
    IngestScope,
    SchemaContext,
    SchemaRef,
    SkippedSchema,
    is_system_schema,
    sql_table_location,
    validate_scope_args,
)
from slayer.sql.dialects import SQLGLOT_NAMES, SqlDialect, dialect_for_ds_type, get_dialect
from slayer.sql.dialects.reflection import TableLocation
from slayer.sql.dialects.schema_names import same_live_name

DUCKDB = get_dialect("duckdb")


def _location(name: str, *, catalog: str | None = None) -> Any:
    """``SchemaLocation(name, catalog)``, resolved lazily so the module collects until it exists."""
    return importlib.import_module("slayer.sql.dialects.reflection").SchemaLocation(name=name, catalog=catalog)


# ---------------------------------------------------------------------------
# SchemaRef.qualify — the emission contract (D-5 / D-9)
# ---------------------------------------------------------------------------


class TestSchemaRefQualify:
    def test_explicit_single_schema_is_verbatim(self) -> None:
        """A user-named single schema is emitted exactly as typed (D-5)."""
        ref = SchemaRef(location=_location("openfda_rest", catalog="fda"), explicit=True, is_default=False)
        assert ref.qualify("reports", dialect=DUCKDB) == "openfda_rest.reports"

    def test_explicit_schema_is_verbatim_even_when_default(self) -> None:
        """``--schema public`` keeps producing ``public.orders`` — the explicit
        request wins over the default-stays-bare rule."""
        ref = SchemaRef(location=_location("main", catalog="fda"), explicit=True, is_default=True)
        assert ref.qualify("t", dialect=DUCKDB) == "main.t"

    def test_explicit_three_part_schema_is_verbatim(self) -> None:
        """An explicit catalog-qualified schema emits a 3-part name (D-5)."""
        ref = SchemaRef(location=_location("ofr", catalog="att_main"), explicit=True, typed_catalog="att_main",
                        is_default=False)
        assert ref.qualify("reports", dialect=DUCKDB) == "att_main.ofr.reports"

    def test_auto_default_schema_is_bare(self) -> None:
        """Bare ingest of the default schema qualifies nothing (D-9)."""
        ref = SchemaRef(location=_location("main", catalog="fda"), is_default=True)
        assert ref.qualify("orders", dialect=DUCKDB) == "orders"

    def test_auto_non_default_schema_drops_the_catalog(self) -> None:
        """An auto-resolved non-default schema emits the bare last segment."""
        ref = SchemaRef(location=_location("openfda_rest", catalog="fda"), is_default=False)
        assert ref.qualify("reports", dialect=DUCKDB) == "openfda_rest.reports"

    def test_none_schema_is_bare(self) -> None:
        """A dialect with no schema concept qualifies nothing."""
        ref = SchemaRef(location=None, is_default=True)
        assert ref.qualify("orders", dialect=DUCKDB) == "orders"

    def test_multi_schema_default_entry_stays_bare(self) -> None:
        """Under ``schemas=[main, ofr]`` the default is NOT verbatim: its ref
        carries ``requested=None`` so it qualifies to the bare name, and only
        the non-default sibling is prefixed (the D-9 multi-schema amendment)."""
        main = SchemaRef(location=_location("main", catalog="fda"), is_default=True)
        ofr = SchemaRef(location=_location("openfda_rest", catalog="fda"), is_default=False)
        assert main.qualify("t", dialect=DUCKDB) == "t"
        assert ofr.qualify("t", dialect=DUCKDB) == "openfda_rest.t"

    def test_persisted_schema_name_is_verbatim(self) -> None:
        """A persisted ``datasource.schema_name='main'`` is explicit → verbatim,
        so it emits ``main.t`` (contrast the multi-schema case above)."""
        ref = SchemaRef(location=_location("main", catalog="fda"), explicit=True, is_default=True)
        assert ref.qualify("t", dialect=DUCKDB) == "main.t"


class TestSchemaRefDerived:
    def test_explicit_flag_tracks_requested(self) -> None:
        assert SchemaRef(location=_location("s"), explicit=True).explicit is True
        assert SchemaRef(location=_location("s")).explicit is False

    def test_is_frozen(self) -> None:
        ref = SchemaRef(location=_location("s"))
        with pytest.raises(ValidationError):
            ref.location = _location("other")  # type: ignore[misc]


# ---------------------------------------------------------------------------
# sql_table_location — the one persisted-string reader
# ---------------------------------------------------------------------------


class TestSqlTableLocation:
    @pytest.mark.parametrize(
        ("sql_table", "expected"),
        [
            ("t", (None, None, "t")),
            ("s.t", (None, "s", "t")),
            ("c.s.t", ("c", "s", "t")),          # catalog preserved, NOT dropped
            ("proj.dataset.tbl", ("proj", "dataset", "tbl")),
        ],
    )
    def test_reads_catalog_schema_and_object(self, sql_table, expected) -> None:
        catalog, schema, name = expected
        assert sql_table_location(sql_table, dialect=DUCKDB) == TableLocation(
            name=name, schema_name=schema, catalog=catalog)

    def test_reads_quoted_identifiers(self) -> None:
        """A quoted part reads as the live name it denotes."""
        assert sql_table_location('prod."Company"', dialect=DUCKDB) == TableLocation(name="Company", schema_name="prod")


# ---------------------------------------------------------------------------
# system-schema filter (§3.2)
# ---------------------------------------------------------------------------


_ALL_DIALECTS = {type(d).__name__: d for d in (
    *(get_dialect(name) for name in SQLGLOT_NAMES), dialect_for_ds_type("mariadb"), dialect_for_ds_type("athena"),
)}

# Every candidate is a live name in SQLAlchemy's spelling; a dot is part of the name.
_CANDIDATES = [
    "mysql", "sys", "SYS", "Sys", "system", "SYSTEM", "System", "pg_catalog", "PG_CATALOG", "pg_toast", "pg_temp_1",
    "pg_toast_temp_7", "PG_TEMP_1", "performance_schema", "PERFORMANCE_SCHEMA", "information_schema",
    "INFORMATION_SCHEMA", "Information_Schema", "sys_temp", "main", "public", "default", "temp", "systems", "my_sys",
    "system.x", "information_schema.x", "sys.x",
]
_ANY_CASE_INFO = {"information_schema", "INFORMATION_SCHEMA", "Information_Schema"}
_PG = {"pg_catalog", "pg_toast", "pg_temp_1", "pg_toast_temp_7", "information_schema"}
_MYSQL = {"mysql", "sys", "performance_schema", "PERFORMANCE_SCHEMA", *_ANY_CASE_INFO}

# dialect → (candidates matched as plain names, candidates matched as ``quoted_name``s)
_SYSTEM_CANDIDATES: dict[str, tuple[set[str], set[str]]] = {
    "PostgresDialect": (_PG, _PG),
    "RedshiftDialect": (_PG, _PG),
    "MysqlDialect": (_MYSQL, _MYSQL),
    "MariadbDialect": (_MYSQL, _MYSQL),
    "TsqlDialect": ({"sys", "SYS", "Sys", *_ANY_CASE_INFO}, {"sys", "SYS", "Sys", *_ANY_CASE_INFO}),
    "ClickhouseDialect": ({"system", "information_schema", "INFORMATION_SCHEMA"},
                          {"system", "information_schema", "INFORMATION_SCHEMA"}),
    "SnowflakeDialect": ({"information_schema", "INFORMATION_SCHEMA"}, {"INFORMATION_SCHEMA"}),
    "OracleDialect": ({"sys", "SYS", "system", "SYSTEM"}, {"SYS", "SYSTEM"}),
    "DuckdbDialect": ({"pg_catalog", "PG_CATALOG", *_ANY_CASE_INFO}, {"pg_catalog", "PG_CATALOG", *_ANY_CASE_INFO}),
    "TrinoDialect": (_ANY_CASE_INFO, _ANY_CASE_INFO),
    "PrestoDialect": (_ANY_CASE_INFO, _ANY_CASE_INFO),
    "AthenaDialect": (_ANY_CASE_INFO, _ANY_CASE_INFO),
    "DatabricksDialect": (_ANY_CASE_INFO, _ANY_CASE_INFO),
    "SparkDialect": (_ANY_CASE_INFO, _ANY_CASE_INFO),
    "BigqueryDialect": (_ANY_CASE_INFO, _ANY_CASE_INFO),
    "SqliteDialect": (set(), set()),
}


class TestSystemSchemaFilter:
    """Spec: models/ingest-scope › each database's own system schemas, matched as that database resolves names."""

    def test_every_registered_dialect_is_covered(self) -> None:
        assert set(_SYSTEM_CANDIDATES) == set(_ALL_DIALECTS)

    @pytest.mark.parametrize("dialect_name", sorted(_SYSTEM_CANDIDATES))
    def test_plain_names(self, dialect_name: str) -> None:
        dialect = _ALL_DIALECTS[dialect_name]
        matched = {name for name in _CANDIDATES if is_system_schema(name, dialect=dialect)}
        assert matched == _SYSTEM_CANDIDATES[dialect_name][0]

    @pytest.mark.parametrize("dialect_name", sorted(_SYSTEM_CANDIDATES))
    def test_quoted_names(self, dialect_name: str) -> None:
        dialect = _ALL_DIALECTS[dialect_name]
        matched = {name for name in _CANDIDATES if is_system_schema(quoted_name(name, True), dialect=dialect)}
        assert matched == _SYSTEM_CANDIDATES[dialect_name][1]

    def test_the_base_dialect_declares_none(self) -> None:
        assert not any(is_system_schema(name, dialect=SqlDialect()) for name in _CANDIDATES)


# ---------------------------------------------------------------------------
# shared scope-conflict validator (§3.1 / §3.9)
# ---------------------------------------------------------------------------


class TestScopeConflictValidator:
    @pytest.mark.parametrize(
        "kwargs",
        [
            {"schema": "a", "schemas": ["b"], "all_schemas": False},
            {"schema": "a", "schemas": None, "all_schemas": True},
            {"schema": None, "schemas": ["b"], "all_schemas": True},
            {"schema": "a", "schemas": ["b"], "all_schemas": True},
        ],
    )
    def test_conflicting_combinations_raise(self, kwargs) -> None:
        with pytest.raises(ValueError):
            validate_scope_args(**kwargs)

    @pytest.mark.parametrize(
        "kwargs",
        [
            {"schema": None, "schemas": None, "all_schemas": False},
            {"schema": "a", "schemas": None, "all_schemas": False},
            {"schema": None, "schemas": ["a", "b"], "all_schemas": False},
            {"schema": None, "schemas": None, "all_schemas": True},
        ],
    )
    def test_valid_combinations_pass(self, kwargs) -> None:
        validate_scope_args(**kwargs)  # must not raise


# ---------------------------------------------------------------------------
# payload types
# ---------------------------------------------------------------------------


class TestPayloadTypes:
    def test_ingest_scope_defaults(self) -> None:
        scope = IngestScope(schemas=[SchemaRef(location=_location("main"), is_default=True)])
        assert scope.other_schemas == []
        assert scope.skipped == []

    def test_skipped_schema_carries_token_and_reason(self) -> None:
        s = SkippedSchema(token="aaa.main", reason="belongs to attached catalog")
        assert s.token == "aaa.main"
        assert "attached" in s.reason


class TestQuotedSchemaName:
    """SQLAlchemy's ``quoted_name`` (a lower-case Snowflake / Oracle schema) keeps its exact case."""

    @pytest.mark.parametrize("requested", [True, False])
    def test_quoted_lowercase_schema_qualifies_quoted(self, requested: bool) -> None:
        ref = SchemaRef(location=_location(quoted_name("lower_schema", True)), explicit=requested)
        assert ref.qualify(quoted_name("lower_table", True), dialect=get_dialect("snowflake")) == (
            '"lower_schema"."lower_table"')

    def test_quoted_schema_location_keeps_its_quoting(self) -> None:
        ref = SchemaRef(location=_location(quoted_name("lower_schema", True)))
        assert ref.location is not None
        assert getattr(ref.location.name, "quote", None) is True
        assert ref != SchemaRef(location=_location("lower_schema"))

    def test_stored_quoted_parts_read_back_flagged_quoted(self) -> None:
        at = sql_table_location('db."lower_schema"."lower_table"', dialect=get_dialect("snowflake"))
        flags = [(p, getattr(p, "quote", None)) for p in (at.catalog, at.schema_name, at.name)]
        assert flags == [("db", None), ("lower_schema", True), ("lower_table", True)]
        unquoted = sql_table_location("lower_schema.lower_table", dialect=get_dialect("snowflake")).schema_name
        assert getattr(unquoted, "quote", None) is not True

    def test_a_quoted_typed_catalog_stays_quoted(self) -> None:
        ctx = SchemaContext(ds_type="snowflake", current_catalog="lowerdb")
        ref = ctx.spelled_ref('"lowerdb".s', explicit=True)
        assert ref.qualify("t", dialect=get_dialect("snowflake")) == '"lowerdb".s.t'

    def test_an_unquoted_typed_catalog_stays_unquoted(self) -> None:
        ctx = SchemaContext(ds_type="snowflake", current_catalog="SHOP")
        ref = ctx.spelled_ref("shop.s", explicit=True)
        assert ref.qualify("t", dialect=get_dialect("snowflake")) == "shop.s.t"

    @pytest.mark.parametrize(("found", "wanted", "same"), [
        ("foo", quoted_name("foo", True), False),  # Snowflake's FOO is not "foo"
        (quoted_name("foo", True), quoted_name("foo", True), True),
        ("foo", "FOO", True),
        ("Sales", "sales", True),  # never flagged: compared without case
    ])
    def test_live_names_compare_by_their_quote_flags(self, found: str, wanted: str, same: bool) -> None:
        assert same_live_name(found, wanted, dialect=get_dialect("snowflake")) is same

    def test_a_quoted_default_schema_keeps_its_identity(self) -> None:
        ctx = SchemaContext(ds_type="snowflake", default_schema=quoted_name("lower_schema", True))
        assert ctx.identity(None) == (None, "lower_schema")
        location = ctx.default_location()
        assert location is not None
        assert getattr(location.name, "quote", None) is True


class TestSqlServerInspectorSchema:
    """SQLAlchemy splits a ``schema=`` text at its dots and never decodes ``]]``."""

    @pytest.mark.parametrize("name", ["sales.v1", "sales].v1", "dbo"])
    def test_a_schema_is_one_quoted_name(self, name: str) -> None:
        schema = get_dialect("tsql").inspector_schema(_location(name))
        assert schema == name
        assert getattr(schema, "quote", None) is True

    def test_a_catalog_qualified_schema_brackets_both_parts(self) -> None:
        schema = get_dialect("tsql").inspector_schema(_location("sales.v1", catalog="shop]db"))
        assert schema == "[shop]]db].[sales.v1]"
