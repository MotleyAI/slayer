"""``json_value``, its spellings, the path subset, RETURNING and JSON inputs (spec: queries/json)."""

from __future__ import annotations

import contextlib
import os
import tempfile
from typing import Any, Optional
from unittest.mock import MagicMock, patch

import pytest
import sqlalchemy as sa
from sqlalchemy.dialects import mysql, postgresql

from slayer.core.enums import DataType
from slayer.core.errors import SlayerError
from slayer.core.json_path import JsonPathError, parse_json_path
from slayer.core.keys import CastKey
from slayer.core.models import DatasetField, DatasourceConfig, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.core.scope import DatasetScope
from slayer.core.syntax import parse_expr
from slayer.engine.binding import bind_expr
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.ir.source_bundle import ResolvedSourceBundle
from slayer.database import engine_factory
from slayer.sql.dialects import base as dialects_base
from slayer.sql.dialects import get_dialect
from slayer.sql.dialects.reflection import TableLocation, column_from_sa_type
from slayer.storage.yaml_storage import YAMLStorage
from tests._dev2120_fixtures import (
    DOCS_ROWS,
    EXEC_BACKENDS,
    TIER1_DIALECTS,
    check_native_json,
    emit_lib,
    lib_engine,
    lib_dataset,
    lib_query,
    lib_values,
    patch_profile,
)
from tests._engine_helpers import build_exec_engine


def same(a: str, b: str) -> None:
    assert parse_expr(a) == parse_expr(b), (a, b)


@pytest.fixture(params=EXEC_BACKENDS)
async def engine(request):
    async with lib_engine(request.param) as e:
        yield e


async def _rejected(engine: SlayerQueryEngine, expr: str, *, any_of: tuple[str, ...] = (), **kw: Any) -> str:
    query = lib_query(expr, **kw)
    with pytest.raises(SlayerError) as info:
        await engine.execute(query)
    msg = str(info.value)
    if any_of:
        assert any(n.lower() in msg.lower() for n in any_of), msg
    return msg


class TestSpellings:
    @pytest.mark.parametrize(("spelling", "canonical"), [
        ("lib.payload ->> 'a'", "json_value(lib.payload, '$.a')"),
        ("lib.payload -> 'a' -> 0 ->> 'b'", "json_value(lib.payload, '$.a[0].b')"),
        ("lib.payload ->> '$.a.b'", "json_value(lib.payload, '$.a.b')"),
        ("lib.payload ->> 'unit price'", "json_value(lib.payload, '$.\"unit price\"')"),
        ("json_extract(lib.payload, '$.a.b')", "json_value(lib.payload, '$.a.b')"),
        ("json_extract_scalar(lib.payload, '$.a.b')", "json_value(lib.payload, '$.a.b')"),
        ("json_extract_path_text(lib.payload, 'a', 'b')", "json_value(lib.payload, '$.a.b')"),
        ("jsonb_extract_path_text(lib.payload, 'a', 'b')", "json_value(lib.payload, '$.a.b')"),
        ("JSON_VALUE(lib.payload, '$.a')", "json_value(lib.payload, '$.a')"),
        ("json_value(lib.payload, '$.a' RETURNING INT)", "TRY_CAST(json_value(lib.payload, '$.a') AS INT)"),
        ("json_value(lib.payload, '$.a' returning double)", "TRY_CAST(json_value(lib.payload, '$.a') AS DOUBLE)"),
    ])
    def test_collapses_to_json_value(self, spelling: str, canonical: str) -> None:
        same(spelling, canonical)

    @pytest.mark.parametrize(("text", "explicit"), [
        ("lib.payload ->> 'n' || 'x'", "(lib.payload ->> 'n') || 'x'"),
        ("lib.payload ->> 'a' = 'x'", "(lib.payload ->> 'a') = 'x'"),
        ("lib.payload ->> 'a' LIKE 'x%'", "(lib.payload ->> 'a') LIKE 'x%'"),
        ("'x' || lib.payload ->> 'a'", "('x' || lib.payload) ->> 'a'"),
    ])
    def test_arrows_bind_at_the_concat_level(self, text: str, explicit: str) -> None:
        same(text, explicit)

    @pytest.mark.parametrize("text", ["payload -> 'a'", "payload -> 'a' -> 0", "payload ->> 'a' -> 'b'"])
    def test_bare_arrow_hints_double_arrow(self, text: str) -> None:
        with pytest.raises(ValueError, match="->>"):
            parse_expr(text)

    @pytest.mark.parametrize("text", ["payload ->> word", "payload ->> ('a' || 'b')", "payload -> word ->> 'a'"])
    def test_non_literal_arrow_operand_rejected(self, text: str) -> None:
        with pytest.raises(ValueError):
            parse_expr(text)

    @pytest.mark.parametrize("text", [
        "json_extract(payload, '$.a' RETURNING INT)", "json_extract(lib.payload, '$.a', '$.b')",
        "json_extract_scalar(lib.payload)", "json_value(lib.payload)", "json_value(payload, '$.a' RETURNING JSON)",
    ])
    async def test_malformed_call_rejected(self, engine: SlayerQueryEngine, text: str) -> None:
        query = lib_query(text)
        with pytest.raises(ValueError):
            await engine.execute(query)


class TestReturningIsTryCast:
    def test_returning_binds_to_a_try_cast_key(self) -> None:
        model = lib_dataset()
        bundle = ResolvedSourceBundle(dialect="postgres", population=model, referenced_datasets=[])
        key = bind_expr(parse_expr("json_value(lib.payload, '$.qty' RETURNING INT)"), scope=DatasetScope(population=model),
                        bundle=bundle).value_key
        assert isinstance(key, CastKey), key
        assert key.try_ is True
        assert key.data_type is DataType.INTEGER


class TestPathSubset:
    @pytest.mark.parametrize(("path", "names"), [
        ("$.items[*].sku", ("wildcard", "*")),
        ("$.*", ("wildcard", "*")),
        ("$..a", ("recursive", "..")),
        ("$.a[-1]", ("negative", "-1")),
        ("$.a[?(@.b)]", ("filter", "?")),
        ("a.b", ("$",)),
        ("$['a']", ("[",)),
        ("$.a[1.5]", ("index", "1.5")),
        ("$.a[²]", ("index", "²")),
        ("$.a[last]", ("last", "index")),
        ("lax $.a", ("lax",)),
        ("$.\"a", ("quote", '"')),
    ])
    async def test_unsupported_path_named(self, engine: SlayerQueryEngine, path: str, names: tuple[str, ...]) -> None:
        quoted = path.replace("'", "''")
        await _rejected(engine, f"json_value(lib.payload, '{quoted}')", any_of=names)

    @pytest.mark.parametrize("key", ["a\nb", "a\tb", "a\x00b", "a\x7fb"])
    def test_control_character_key_rejected(self, key: str) -> None:
        with pytest.raises(JsonPathError, match="control character"):
            parse_json_path(f'$."{key}"')

    def test_control_character_arrow_key_rejected(self) -> None:
        with pytest.raises(ValueError, match="control character"):
            parse_expr("payload ->> 'a\tb'")

    async def test_non_literal_path_rejected(self, engine: SlayerQueryEngine) -> None:
        await _rejected(engine, "json_value(lib.payload, lib.prefix)", any_of=("path",))

    async def test_variable_path(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(lib_query("json_value(lib.payload, {p})", filters=["lib.id = 1"], variables={"p": "$.a.b"}))
        assert lib_values(resp) == {1: "x"}

    async def test_bad_variable_path_rejected(self, engine: SlayerQueryEngine) -> None:
        await _rejected(engine, "json_value(lib.payload, {p})", any_of=("wildcard", "*"), variables={"p": "$.a[*]"})


def _metric_query(expression: str, **kw: Any) -> SlayerQuery:
    return SlayerQuery.model_validate({"population": "lib", "metrics": [{"metric": expression, "alias": "v"}], **kw})


class TestTyping:
    async def test_typed_sum(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(_metric_query("sum(json_value(lib.payload, '$.qty' RETURNING INT))",
                                                   filters=["lib.id IN (1, 2, 3, 8)"]))
        assert float(resp.data[0]["v"]) == 5

    async def test_text_result_keeps_the_numeric_aggregation_error(self, engine: SlayerQueryEngine) -> None:
        query = _metric_query("sum(json_value(lib.payload, '$.qty'))")
        with pytest.raises(SlayerError, match="TRY_CAST"):
            await engine.execute(query)

    @pytest.mark.parametrize("expr", ["json_value(lib.qty, '$.a')", "json_value(lib.ts, '$.a')", "lib.qty ->> 'a'"])
    async def test_non_text_input_rejected(self, engine: SlayerQueryEngine, expr: str) -> None:
        await _rejected(engine, expr, any_of=("json",))


def _json_dataset(*, db_type: Optional[str], type_: DataType = DataType.STRING) -> SlayerDataset:
    base = lib_dataset()
    columns = [c for c in base.fields if c.name != "payload"]
    columns.append(DatasetField(name="payload", datatype=type_, db_type=db_type))
    return base.model_copy(update={"fields": columns})


JSON_VALUE_Q = lib_query("json_value(lib.payload, '$.a')")


class TestInputForms:
    async def test_postgres_reads_every_input_as_jsonb(self) -> None:
        for db_type in ("jsonb", "json", None):
            sql = await emit_lib(JSON_VALUE_Q, dialect="postgres", datasets=[_json_dataset(db_type=db_type)])
            assert "JSONB" in sql.upper(), (db_type, sql)

    async def test_snowflake_variant_read_directly(self) -> None:
        native = await emit_lib(JSON_VALUE_Q, dialect="snowflake", datasets=[_json_dataset(db_type="VARIANT")])
        text = await emit_lib(JSON_VALUE_Q, dialect="snowflake", datasets=[_json_dataset(db_type=None)])
        assert "TRY_PARSE_JSON" not in native.upper(), native
        assert "TRY_PARSE_JSON" in text.upper(), text

    async def test_clickhouse_json_column_differs_from_string(self) -> None:
        native = await emit_lib(JSON_VALUE_Q, dialect="clickhouse", datasets=[_json_dataset(db_type="JSON")])
        text = await emit_lib(JSON_VALUE_Q, dialect="clickhouse", datasets=[_json_dataset(db_type=None)])
        assert native != text

    async def test_clickhouse_json_column_read_without_a_json_cast(self) -> None:
        # CAST(… AS JSON) needs an experimental setting before ClickHouse 25.3.
        sql = await emit_lib(JSON_VALUE_Q, dialect="clickhouse", datasets=[_json_dataset(db_type="JSON")])
        assert "toString(lib.payload)" in sql, sql
        assert "AS JSON" not in sql.upper(), sql

    async def test_bigquery_json_column_number_read_as_json(self) -> None:
        # A JSON column's JSON_QUERY is JSON, which SAFE_CAST cannot read as FLOAT64.
        query = lib_query("json_value(lib.payload, '$.a' RETURNING INT)")
        native = await emit_lib(query, dialect="bigquery", datasets=[_json_dataset(db_type="JSON")])
        text = await emit_lib(query, dialect="bigquery", datasets=[_json_dataset(db_type=None)])
        assert "TO_JSON_STRING(JSON_QUERY(lib.payload, " in native, native
        assert "AS JSON" not in native.upper(), native
        assert "TO_JSON_STRING" not in text, text

    @pytest.mark.parametrize(("dialect", "db_type"), [
        ("postgres", "jsonb"), ("postgres", "json"), ("mysql", "JSON"), ("duckdb", "JSON"), ("bigquery", "JSON"),
        ("snowflake", "VARIANT"), ("snowflake", "OBJECT"), ("snowflake", "ARRAY"), ("clickhouse", "JSON"),
    ])
    async def test_native_json_column_emits(self, dialect: str, db_type: str) -> None:
        for type_ in (DataType.STRING, DataType.OPAQUE):
            await emit_lib(lib_query("json_value(lib.payload, '$.a' RETURNING INT)"), dialect=dialect,
                           datasets=[_json_dataset(db_type=db_type, type_=type_)])

    async def test_opaque_non_json_column_rejected(self) -> None:
        models = [_json_dataset(db_type="bytea", type_=DataType.OPAQUE)]
        with pytest.raises(SlayerError):
            await emit_lib(JSON_VALUE_Q, dialect="postgres", datasets=models)

    @pytest.mark.parametrize("dialect", [d for d in TIER1_DIALECTS if d != "redshift"])  # JSON text refused there
    async def test_returning_types_emit(self, dialect: str) -> None:
        for target in ("INT", "DOUBLE", "BOOLEAN", "DATE", "TIMESTAMP", "TEXT"):
            await emit_lib(lib_query(f"json_value(lib.payload, '$.a' RETURNING {target})"), dialect=dialect)


class TestSnowflakeTemporalTryCast:
    @pytest.mark.parametrize("expr", ["json_value(lib.payload, '$.t' RETURNING DATE)",
                                      "json_value(lib.payload, '$.t' RETURNING TIMESTAMP)", "TRY_CAST(lib.code AS DATE)"])
    async def test_digits_are_no_time_point(self, expr: str) -> None:
        # Snowflake reads a digits-only string as epoch seconds.
        sql = "".join((await emit_lib(lib_query(expr), dialect="snowflake")).split())
        assert "'[+-]?[0-9]+')THENNULL" in sql, sql

    async def test_numeric_target_is_untouched(self) -> None:
        sql = await emit_lib(lib_query("TRY_CAST(lib.code AS INT)"), dialect="snowflake")
        assert "REGEXP_LIKE" not in sql.upper(), sql


class TestPostgresVersion:
    async def test_postgres_16_guards_malformed_text(self, monkeypatch: pytest.MonkeyPatch) -> None:
        patch_profile(monkeypatch, version=(16, 2))
        sql = await emit_lib(JSON_VALUE_Q, dialect="postgres")
        assert "PG_INPUT_IS_VALID(" in sql.upper(), sql

    async def test_validity_check_reads_text(self, monkeypatch: pytest.MonkeyPatch) -> None:
        # A jsonb column declared TEXT has no implicit cast to pg_input_is_valid's text argument.
        patch_profile(monkeypatch, version=(16, 2))
        sql = await emit_lib(JSON_VALUE_Q, dialect="postgres")
        assert "PG_INPUT_IS_VALID(CAST(" in sql.upper(), sql

    @pytest.mark.parametrize("version", [(15, 4), None])
    async def test_older_or_unknown_server_follows_the_cast_contract(self, monkeypatch: pytest.MonkeyPatch, version) -> None:
        patch_profile(monkeypatch, version=version)
        sql = await emit_lib(JSON_VALUE_Q, dialect="postgres")
        assert "PG_INPUT_IS_VALID(" not in sql.upper(), sql

    async def test_profile_probed_for_json_value(self, monkeypatch: pytest.MonkeyPatch) -> None:
        calls = patch_profile(monkeypatch, version=(16, 2))
        await emit_lib(lib_query("lower(lib.word)"), dialect="postgres")
        assert calls == []
        await emit_lib(JSON_VALUE_Q, dialect="postgres")
        assert calls == [1]


def _db_type(sa_type: sa.types.TypeEngine, *, dialect: str) -> Optional[str]:
    return column_from_sa_type(name="payload", sa_type=sa_type, json_types=get_dialect(dialect).json_db_types).db_type


class TestIngestionKeepsJsonDbType:
    @pytest.mark.parametrize(("sa_type", "dialect", "expected"), [
        (postgresql.JSONB(), "postgres", "JSONB"), (postgresql.JSON(), "postgres", "JSON"),
        (mysql.JSON(), "mysql", "JSON"), (sa.JSON(), "duckdb", "JSON"),
    ])
    def test_sqlalchemy_json_types(self, sa_type: sa.types.TypeEngine, dialect: str, expected: str) -> None:
        assert (_db_type(sa_type, dialect=dialect) or "").upper() == expected

    @pytest.mark.parametrize("name", ["VARIANT", "OBJECT", "ARRAY"])
    def test_snowflake_semi_structured_types(self, name: str) -> None:
        sf = pytest.importorskip("snowflake.sqlalchemy")
        assert (_db_type(getattr(sf, name)(), dialect="snowflake") or "").upper().startswith(name)

    def test_postgres_array_is_not_json(self) -> None:
        assert _db_type(postgresql.ARRAY(sa.Integer()), dialect="postgres") == "INTEGER[]"

    @pytest.mark.parametrize(("dialect", "catalog"), [("clickhouse", "Int32"), ("bigquery", "INT64")])
    def test_column_the_driver_cannot_type_reads_its_catalog_type(self, dialect: str, catalog: str) -> None:
        inspector = MagicMock()
        inspector.get_columns.return_value = [{"name": "id", "type": sa.Integer()},
                                              {"name": "payload", "type": sa.types.NullType()}]
        with patch.object(dialects_base, "fetch", return_value=[("id", catalog), ("payload", "JSON")]):
            cols = get_dialect(dialect).reflect_columns(
                connection=None, inspector=inspector, table="docs", schema="db", catalog=None)
        assert [(c.name, c.db_type) for c in cols] == [("id", None), ("payload", "JSON")]

    def test_bigquery_catalog_types_read_in_the_tables_project(self) -> None:
        query = get_dialect("bigquery").catalog_types_query(TableLocation(name="docs", schema_name="ds", catalog="proj"))
        assert query is not None
        assert "FROM `proj.ds`.INFORMATION_SCHEMA.COLUMNS" in query.sql(dialect="bigquery")

    def test_a_dialect_without_a_catalog_reader_keeps_the_drivers_type(self) -> None:
        # Postgres ``xml`` reflects as NullType and stays as the driver read it.
        inspector = MagicMock()
        inspector.get_columns.return_value = [{"name": "doc", "type": sa.types.NullType()}]
        with patch.object(dialects_base, "fetch") as fetch:
            cols = get_dialect("postgres").reflect_columns(
                connection=None, inspector=inspector, table="t", schema="public", catalog=None)
        fetch.assert_not_called()
        assert [c.db_type for c in cols] == [column_from_sa_type(name="doc", sa_type=sa.types.NullType()).db_type]

    async def test_duckdb_json_column_ingested_and_read(self) -> None:
        duckdb = pytest.importorskip("duckdb")
        with tempfile.TemporaryDirectory() as tmp:
            db_path = os.path.join(tmp, "docs.duckdb")
            with contextlib.closing(duckdb.connect(db_path)) as con:
                con.execute("CREATE TABLE docs (id INTEGER PRIMARY KEY, payload JSON)")
                con.executemany("INSERT INTO docs VALUES (?, ?)", DOCS_ROWS)
            ds = DatasourceConfig(name="test", type="duckdb", database=db_path)
            try:
                ingester = SlayerQueryEngine(storage=YAMLStorage(base_dir=os.path.join(tmp, "ingest")))
                try:
                    models = await ingester.ingest(ds, include_tables=["docs"])
                finally:
                    await ingester.aclose()
                    ingester.close()
                payload = next(c for c in models[0].fields if c.name == "payload")
                assert (payload.db_type or "").upper() == "JSON"
                engine = await build_exec_engine(db_path, dialect="duckdb", datasets=models)
                try:
                    await check_native_json(engine)
                finally:
                    engine.close()
            finally:
                engine_factory.invalidate_engine(ds)


class TestMySQLJsonValueScalarsOnly:
    async def test_object_array_and_null_read_null(self) -> None:
        sql = " ".join((await emit_lib(lib_query("json_value(lib.payload, '$.a.b')"), dialect="mysql")).split())
        assert "JSON_TYPE(JSON_EXTRACT(lib.payload, '$.a.b')) IN ('OBJECT', 'ARRAY', 'NULL')" in sql, sql

    async def test_index_needs_an_array_parent(self) -> None:
        sql = " ".join((await emit_lib(lib_query("lib.payload -> 'a' -> 0 ->> 'b'"), dialect="mysql")).split())
        assert "JSON_TYPE(JSON_EXTRACT(lib.payload, '$.a')) = 'ARRAY'" in sql, sql
