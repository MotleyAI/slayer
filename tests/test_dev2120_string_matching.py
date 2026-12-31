"""Collation, the one LIKE pattern language, SQLite LIKE case (spec: queries/string-matching)."""

from __future__ import annotations

import pytest

from slayer.core.enums import DataType
from slayer.core.field_expression import DialectEntry, ExpressionObject
from slayer.core.models import DatasetField, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.storage.sqlite_conn import transaction
from tests._dev2120_fixtures import (
    EXEC_BACKENDS,
    TIER1_DIALECTS,
    emit_lib,
    lib_engine,
    lib_ids,
    lib_dataset,
    lib_query,
    lib_values,
)
from tests._engine_helpers import seeded_exec_engine


@pytest.fixture(params=EXEC_BACKENDS)
async def engine(request):
    async with lib_engine(request.param) as e:
        yield e


@pytest.fixture
async def sqlite_engine():
    async with lib_engine("sqlite") as e:
        yield e


def _mode_a_dataset() -> SlayerDataset:
    base = lib_dataset()
    return base.model_copy(update={"fields": [
        *base.fields, DatasetField(name="is_ada", expression=ExpressionObject(nonportable_dialects=[DialectEntry(dialect="SQLITE", expression="word LIKE 'ada%'")]), datatype=DataType.BOOLEAN),
    ]})


def _nocase_seed(db_path: str) -> None:
    with transaction(db_path) as con:
        con.execute("CREATE TABLE people (id INTEGER PRIMARY KEY, name TEXT COLLATE NOCASE)")
        con.executemany("INSERT INTO people VALUES (?, ?)", [(1, "ada"), (2, "Ada"), (3, "bob")])


def _people_dataset() -> SlayerDataset:
    return SlayerDataset(name="people", source="people", data_source="test", fields=[
        DatasetField(name="id", datatype=DataType.INTEGER), DatasetField(name="name", datatype=DataType.STRING),
    ], primary_key=['id'])


class TestCaseSensitivity:
    async def test_sqlite_like_is_case_sensitive(self, sqlite_engine: SlayerQueryEngine) -> None:
        assert lib_ids(await sqlite_engine.execute(lib_query(filters=["lib.word LIKE 'ada%'"]))) == {3}

    async def test_sqlite_like_ignores_a_nocase_column(self) -> None:
        async with seeded_exec_engine(dialect="sqlite", seed=_nocase_seed, datasets=[_people_dataset()]) as (engine, _):
            resp = await engine.execute(SlayerQuery.model_validate({
                "population": "people", "dimensions": ["people.id"], "filters": ["people.name LIKE 'ada%'"]}))
            assert {int(r["people.id"]) for r in resp.data} == {1}

    async def test_ilike_is_case_insensitive(self, engine: SlayerQueryEngine) -> None:
        assert lib_ids(await engine.execute(lib_query(filters=["lib.word ILIKE 'ADA%'"]))) == {3, 4}

    async def test_mode_a_like_on_sqlite_unchanged(self) -> None:
        async with lib_engine("sqlite", datasets=[_mode_a_dataset()]) as engine:
            values = lib_values(await engine.execute(lib_query({"field": "lib.is_ada", "alias": "v"},
                                                               filters=["lib.id IN (3, 4)"])))
            assert {k: bool(v) for k, v in values.items()} == {3: True, 4: True}


class TestPatternLanguage:
    @pytest.mark.parametrize(("filt", "expected"), [
        ("lib.code LIKE 'a\\_%'", {3}),
        ("lib.code LIKE '[ab]%'", {6}),
        ("lib.word LIKE 'c:\\x%'", {10}),
        ("lib.code LIKE lib.prefix || '%'", {1, 3, 4, 6, 7, 8, 10}),
        ("lib.code LIKE 'a*?%'", {8}),
        ("lib.notes LIKE 'paid%late'", {1, 4}),
    ])
    async def test_spec_patterns(self, engine: SlayerQueryEngine, filt: str, expected: set[int]) -> None:
        assert lib_ids(await engine.execute(lib_query(filters=[filt]))) == expected

    async def test_variable_pattern(self, engine: SlayerQueryEngine) -> None:
        resp = await engine.execute(lib_query(filters=["lib.code LIKE '{p}'"], variables={"p": "a\\_%"}))
        assert lib_ids(resp) == {3}


class TestEmission:
    @pytest.mark.parametrize("dialect", [d for d in TIER1_DIALECTS
                                         if d not in ("sqlite", "clickhouse", "bigquery", "redshift")])
    async def test_escape_clause(self, dialect: str) -> None:
        sql = await emit_lib(lib_query(filters=["lib.code LIKE 'a%'"]), dialect=dialect)
        assert "ESCAPE" in sql.upper(), sql

    @pytest.mark.parametrize("dialect", ["clickhouse", "bigquery", "redshift"])
    async def test_native_backslash_escaping(self, dialect: str) -> None:
        sql = await emit_lib(lib_query(filters=["lib.code LIKE 'a%'"]), dialect=dialect)
        assert "ESCAPE" not in sql.upper(), sql

    async def test_sqlite_like_is_glob(self) -> None:
        sql = await emit_lib(lib_query(filters=["lib.code LIKE 'a%'"]), dialect="sqlite")
        assert "GLOB" in sql.upper(), sql
        assert "SLAYER_LIKE_GLOB(" in sql.upper(), sql

    async def test_sqlite_ilike_is_native_like(self) -> None:
        sql = await emit_lib(lib_query(filters=["lib.code ILIKE 'a%'"]), dialect="sqlite")
        assert " LIKE " in sql.upper(), sql
        assert "GLOB" not in sql.upper(), sql

    async def test_sqlite_mode_a_like_not_rewritten(self) -> None:
        sql = await emit_lib(lib_query({"field": "lib.is_ada", "alias": "v"}), dialect="sqlite",
                             datasets=[_mode_a_dataset()])
        assert "GLOB" not in sql.upper(), sql

    async def test_sql_server_brackets_a_literal_bracket(self) -> None:
        sql = await emit_lib(lib_query(filters=["lib.code LIKE '[ab]%'"]), dialect="tsql")
        assert "[[]" in sql, sql

    async def test_sql_server_brackets_a_column_pattern(self) -> None:
        sql = await emit_lib(lib_query(filters=["lib.code LIKE lib.prefix || '%'"]), dialect="tsql")
        assert "REPLACE(" in sql.upper(), sql
        assert "[[]" in sql, sql

    # A column pattern's escapes held aside as bytes 1-3: escaped where the literal decodes an escape, else raw.
    @pytest.mark.parametrize(("dialect", "marks"), [
        ("bigquery", ("'\\x01'", "'\\x02'", "'\\x03'")), ("clickhouse", ("'\\x01'", "'\\x02'", "'\\x03'")),
        ("snowflake", ("'\\x01'", "'\\x02'", "'\\x03'")), ("redshift", ("'\\001'", "'\\002'", "'\\003'")),
        ("spark", ("'\\001'", "'\\002'", "'\\003'")), ("mysql", ("'\x01'", "'\x02'", "'\x03'")),
    ])
    async def test_a_column_pattern_spells_its_placeholder_bytes(self, dialect: str, marks: tuple[str, ...]) -> None:
        """Spec: compatibility/sqlglot-releases › The unit suite renders the same statements."""
        sql = await emit_lib(lib_query(filters=["lib.code LIKE lib.prefix || '%'"]), dialect=dialect)
        assert all(mark in sql for mark in marks), sql
        assert ("\x01" in sql) is (dialect == "mysql"), sql

    @pytest.mark.parametrize("dialect", TIER1_DIALECTS)
    async def test_every_pattern_form_emits(self, dialect: str) -> None:
        await emit_lib(lib_query(filters=["lib.code LIKE 'a\\_%'", "lib.code NOT LIKE '[ab]%'", "lib.word ILIKE 'c:\\x%'",
                                          "lib.code LIKE lib.prefix || '%'"]), dialect=dialect)
