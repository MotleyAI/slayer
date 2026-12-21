"""Every dialect translates a portable-library function or refuses it (spec: queries/scalar-functions › Every dialect
translates a library function or refuses it; models/list-columns; aggregations/collect)."""

from __future__ import annotations

import functools
import re
import tempfile
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any

import pytest
import sqlglot
from pydantic import BaseModel, ConfigDict
from sqlglot import exp
from sqlglot.expressions.core import Expression

from slayer.core.enums import DataType, DatePart, TimeGranularity
from slayer.core.errors import ListTypeError, UnsupportedServerFunctionError
from slayer.core.keys import SCALAR_SPECS, CastKey, LiteralKey
from slayer.core.models import DatasourceConfig, DatasetMetric, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.sql.dialects import (
    _ALL_DIALECTS,
    _DS_TYPE_ONLY_DIALECTS,
    OracleDialect,
    PostgresDialect,
    SqlDialect,
    dialect_for_ds_type,
    dialect_for_sa_backend,
)
from slayer.sql.dialects.base import is_list_fn
from slayer.sql.render.library import LIBRARY_FUNCTIONS
from slayer.sql.render.row_expr import DATE_FUNCTIONS, render_cast, render_scalar_call
from slayer.storage.yaml_storage import YAMLStorage
from tests._dev2101_fixtures import emit
from tests._dev2120_fixtures import TIER1_DIALECTS, emit_lib, lib_dataset, lib_query, patch_profile
from tests._dev2137_fixtures import all_datasets
from tests._failure_accumulator import FailureAccumulator
from tests._tier2_connect import minimal_fields

LIBRARY = LIBRARY_FUNCTIONS | {"try_cast"}
REGEX = frozenset({"regexp_like", "regexp_extract", "regexp_replace"})
TIER2_SET = frozenset({"like", "ilike", "trim", "ltrim", "rtrim", "replace", "instr", "strpos", "greatest", "least"})
TIER2 = ("oracle",)
#: One grammar: Spark translates the whole library, Databricks all of it but the clock.
SPARK_FAMILY = ("spark", "databricks")
PRESTO = ("presto", "athena")
#: The golden support sets; Presto's is checked structurally (``TestDeclaredSets``).
EXPECTED: dict[str, frozenset[str]] = {
    **{d: LIBRARY for d in TIER1_DIALECTS},
    "mysql": LIBRARY - {"regexp_count"},
    "mariadb": LIBRARY - {"regexp_count"},
    **{d: TIER2_SET for d in TIER2},
    "spark": LIBRARY,
    "databricks": LIBRARY - {"current_time"},
}
#: Types that generate another type's SQL: they stay only in the coverage checks.
SHARED_SQL = ("athena", "motherduck")
DS_TYPES = (*TIER1_DIALECTS, *TIER2, *SPARK_FAMILY, *(t for t in PRESTO if t not in TIER1_DIALECTS), "motherduck")
NO_LIST = ("sqlite", "mysql", "mariadb", "tsql", *TIER2)
NATIVE_LIST = ("postgres", "duckdb", "clickhouse", "trino", "snowflake", "bigquery", "redshift", *PRESTO, *SPARK_FAMILY)
ENGINE_TYPES = tuple(t for t in DS_TYPES if t not in SHARED_SQL)
#: Every coercion position runs here; the other Tier-2 dialects run one.
ALL_POSITIONS = (*TIER1_DIALECTS, "spark")
#: Every list refusal runs here; the Tier-2 dialects run one construct.
ALL_LIST_REFUSALS = TIER1_DIALECTS

#: Postgres-only spellings no other dialect's SQL may carry; per dialect, the ones that are its own SQL.
FORBIDDEN = {
    "JSONB_": r"\bJSONB_",
    "PG_INPUT_IS_VALID": r"\bPG_INPUT_IS_VALID\b",
    "REGEXP_MATCH": r"\bREGEXP_MATCH\s*\(",
    "REGEXP_I_LIKE": r"\bREGEXP_I_LIKE\b",
    "~ operator": r"\s!?~\*?\s",
    "'g' flag": r",\s*'gi?'\s*\)",
}
OWN_SPELLINGS: dict[str, frozenset[str]] = {
    "postgres": frozenset(FORBIDDEN), "duckdb": frozenset({"'g' flag"}),
}


def declared(ds_type: str) -> frozenset[str]:
    return dialect_for_ds_type(ds_type).library_functions


#: Library functions a database translates, but not over ``lib``'s text columns: Redshift reads only ``SUPER`` JSON.
_NOT_OVER_TEXT = {("redshift", "json_value")}


def supported(ds_type: str, name: str) -> bool:
    if (ds_type, name) in _NOT_OVER_TEXT:
        return False
    return name in (EXPECTED[ds_type] if ds_type in EXPECTED else declared(ds_type))


def database(ds_type: str) -> str:
    return dialect_for_ds_type(ds_type).database_name


def assert_own_sql(sql: str, *, ds_type: str) -> None:
    allowed = OWN_SPELLINGS.get(ds_type, frozenset())
    found = [name for name, pattern in FORBIDDEN.items() if name not in allowed and re.search(pattern, sql, re.I)]
    assert not found, f"{ds_type} SQL carries Postgres-only {found}:\n{sql}"


@pytest.fixture(autouse=True)
def _unknown_server_version(monkeypatch: pytest.MonkeyPatch) -> None:
    patch_profile(monkeypatch, version=None)


class TestDeclaredSets:
    def test_every_registered_dialect_is_covered(self) -> None:
        registered = {type(d) for d in (*_ALL_DIALECTS, *_DS_TYPE_ONLY_DIALECTS)}
        assert {type(dialect_for_ds_type(t)) for t in DS_TYPES} == registered

    @pytest.mark.parametrize("ds_type", sorted(EXPECTED))
    def test_golden_set(self, ds_type: str) -> None:
        assert declared(ds_type) == EXPECTED[ds_type]

    @pytest.mark.parametrize("ds_type", PRESTO)
    def test_presto_translates_a_subset_of_trino(self, ds_type: str) -> None:
        got = declared(ds_type)
        assert got <= declared("trino")
        assert TIER2_SET | REGEX | {"json_value", "try_cast"} <= got

    def test_base_declares_nothing(self) -> None:
        assert SqlDialect().library_functions == frozenset()

    def test_undeclared_backend_declares_nothing(self) -> None:
        assert dialect_for_sa_backend("no_such_backend").library_functions == frozenset()

    def test_database_names_are_unique(self) -> None:
        names = [database(t) for t in ENGINE_TYPES]
        assert len(set(names)) == len(names)

    def test_motherduck_declares_duckdbs_library(self) -> None:
        assert declared("motherduck") == declared("duckdb")


# --------------------------------------------------------------------------- #
# Every dialect × every library function and spelling
# --------------------------------------------------------------------------- #
class LibCase(BaseModel):
    """One library construct: ``name`` is the canonical function its gate decides on; ``mentions`` what a refusal
    names."""

    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)
    case_id: str
    name: str
    build: Callable[[], Any]
    mentions: str
    #: The ClickHouse server version the case needs known (a time of day is refused on an unknown one).
    clickhouse_version: tuple[int, ...] | None = None
    datasets: Callable[[], list[SlayerDataset]] = lambda: [lib_dataset()]


def _dim(case_id: str, name: str, expr: str, *, mentions: str | None = None) -> LibCase:
    return LibCase(case_id=case_id, name=name, build=lambda: lib_query(expr), mentions=mentions or name)


def _flt(case_id: str, name: str, expr: str, *, mentions: str | None = None) -> LibCase:
    return LibCase(case_id=case_id, name=name, build=lambda: lib_query(filters=[expr]), mentions=mentions or name)


def _lib(**body: Any) -> SlayerQuery:
    return SlayerQuery.model_validate({"population": "lib", **body})


def _with_saved_metric() -> list[SlayerDataset]:
    base = lib_dataset()
    return [base.model_copy(update={"metrics": [DatasetMetric(name="txt_total", expression="sum(num_txt * 2)")]})]


def _stages() -> list[SlayerQuery]:
    return [SlayerQuery.model_validate({"name": "s1", "population": "lib", "dimensions": ["lib.id", "lib.num_txt"]}),
            SlayerQuery.model_validate({"population": "s1", "dimensions": ["s1.id"], "filters": ["s1.num_txt > 100"]})]


FUNCTION_CASES = [
    _dim("left", "left", "left(lib.s, 2)"),
    _dim("right", "right", "right(lib.s, 2)"),
    _dim("starts_with", "starts_with", "starts_with(lib.s, 'a')"),
    _dim("ends_with", "ends_with", "ends_with(lib.s, 'a')"),
    _dim("contains", "contains", "contains(lib.s, 'a')"),
    _dim("lpad", "lpad", "lpad(lib.s, 4, '*')"),
    _dim("rpad", "rpad", "rpad(lib.s, 4, '*')"),
    _dim("reverse", "reverse", "reverse(lib.s)"),
    _dim("repeat", "repeat", "repeat(lib.s, 2)"),
    _dim("concat_ws", "concat_ws", "concat_ws('-', lib.s, lib.p)"),
    _dim("chr", "chr", "chr(lib.cp)"),
    _dim("ascii", "ascii", "ascii(lib.s)"),
    _dim("trim", "trim", "trim(lib.code)"),
    _dim("ltrim", "ltrim", "ltrim(lib.code)"),
    _dim("rtrim", "rtrim", "rtrim(lib.code)"),
    _dim("strpos", "strpos", "strpos(lib.s, lib.p)"),
    _dim("instr", "instr", "instr(lib.s, lib.p)"),
    _dim("replace", "replace", "replace(lib.code, '_', '-')"),
    _dim("div", "div", "div(lib.i, lib.m)"),
    _dim("pi", "pi", "pi()"),
    *(_dim(fn, fn, f"{fn}(lib.x)") for fn in ("sin", "cos", "tan", "asin", "acos", "atan", "cbrt", "radians",
                                               "degrees")),
    _dim("atan2", "atan2", "atan2(lib.y, lib.x)"),
    _dim("greatest", "greatest", "greatest(lib.a, lib.b)"),
    _dim("least", "least", "least(lib.a, lib.b)"),
    _dim("split_part", "split_part", "split_part(lib.s, '/', 2)"),
    _flt("like", "like", "lib.code LIKE 'a\\_%'"),
    _flt("ilike", "ilike", "lib.word ILIKE 'ad%'"),
    _dim("json_value", "json_value", "json_value(lib.payload, '$.a.b')"),
    _flt("regexp_like", "regexp_like", "regexp_like(lib.code, '^a')"),
    _dim("regexp_extract", "regexp_extract", "regexp_extract(lib.tag, '@(.+)$', 1)"),
    _dim("regexp_replace", "regexp_replace", "regexp_replace(lib.tag, '[^0-9]', '')"),
    _dim("regexp_count", "regexp_count", "regexp_count(lib.tag, '[0-9]')"),
    _dim("try_cast", "try_cast", "TRY_CAST(lib.num_txt AS DOUBLE)", mentions="TRY_CAST"),
    _dim("current_time", "current_time", "current_time()").model_copy(update={"clickhouse_version": (25, 12, 0)}),
]
SPELLING_CASES = [
    _flt("spelling|tilde", "regexp_like", "lib.word ~ '^ad'"),
    _flt("spelling|tilde-star", "regexp_like", "lib.word ~* '^ad'"),
    _flt("spelling|not-tilde", "regexp_like", "lib.word !~ '^ad'"),
    _dim("spelling|arrow-text", "json_value", "lib.payload ->> 'ok'"),
    _dim("spelling|arrow-chain", "json_value", "lib.payload -> 'a' ->> 'b'"),
    _dim("spelling|json_extract", "json_value", "json_extract(lib.payload, '$.ok')"),
    _dim("spelling|json_extract_scalar", "json_value", "json_extract_scalar(lib.payload, '$.a.b')"),
    _dim("spelling|json_extract_path_text", "json_value", "json_extract_path_text(lib.payload, 'a', 'b')"),
    _dim("spelling|jsonb_extract_path_text", "json_value", "jsonb_extract_path_text(lib.payload, 'a', 'b')"),
    _dim("spelling|position", "strpos", "POSITION(lib.p IN lib.s)"),
    _dim("spelling|returning", "json_value", "json_value(lib.payload, '$.qty' RETURNING INT)"),
    _dim("spelling|current_time", "current_time", "CURRENT_TIME").model_copy(update={"clickhouse_version": (25, 12, 0)}),
]
COERCION_CASES = [
    _flt("coerce|comparison", "try_cast", "lib.num_txt > 100", mentions="number"),
    _flt("coerce|in-list", "try_cast", "lib.num_txt IN (1, 2)", mentions="number"),
    _dim("coerce|arithmetic", "try_cast", "lib.num_txt * 2", mentions="number"),
    _flt("coerce|column-comparison", "try_cast", "lib.num_txt = lib.qty", mentions="number"),
    _flt("coerce|literal-first", "try_cast", "100 < lib.num_txt", mentions="number"),
    _flt("coerce|between", "try_cast", "lib.num_txt BETWEEN 1 AND 10", mentions="number"),
    _flt("coerce|is-distinct-from", "try_cast", "lib.num_txt IS DISTINCT FROM 99", mentions="number"),
    _dim("coerce|greatest", "try_cast", "greatest(lib.num_txt, 5)", mentions="number"),
    _dim("coerce|least", "try_cast", "least(5, lib.num_txt)", mentions="number"),
    LibCase(case_id="coerce|measure", name="try_cast", mentions="number",
            build=lambda: _lib(metrics=[{"metric": "sum(lib.num_txt * 2)", "alias": "t"}])),
    LibCase(case_id="coerce|saved-measure", name="try_cast", mentions="number",
            build=lambda: _lib(metrics=["lib.txt_total"]), datasets=_with_saved_metric),
    LibCase(case_id="coerce|order-by", name="try_cast", mentions="number",
            build=lambda: _lib(dimensions=["lib.id"], order=[{"field": "lib.num_txt * 2"}])),
    LibCase(case_id="coerce|stage", name="try_cast", mentions="number", build=_stages),
]
CASES = [*FUNCTION_CASES, *SPELLING_CASES, *COERCION_CASES]


def test_every_library_function_has_a_case() -> None:
    assert sorted(LIBRARY - {c.name for c in FUNCTION_CASES}) == []


def cases_on(ds_type: str) -> list[LibCase]:
    return [*FUNCTION_CASES, *SPELLING_CASES, *(COERCION_CASES if ds_type in ALL_POSITIONS else COERCION_CASES[:1])]


TRANSLATED = {t: [c for c in cases_on(t) if supported(t, c.name)] for t in ENGINE_TYPES}
REFUSED = [(c, t) for t in ENGINE_TYPES for c in cases_on(t) if not supported(t, c.name)]


def test_the_engine_matrix_runs_every_approved_pair() -> None:
    assert set(ALL_POSITIONS) | {"databricks", "oracle", "presto", *SHARED_SQL} == set(DS_TYPES)
    pairs = [(c.case_id, t) for t, cases in TRANSLATED.items() for c in cases] + [(c.case_id, t) for c, t in REFUSED]
    assert sorted(pairs) == sorted((c.case_id, t) for t in ENGINE_TYPES for c in cases_on(t))
    assert len(COERCION_CASES) == 13


async def _emit(case: LibCase, ds_type: str) -> str:
    return await emit(case.build(), dialect=ds_type, datasets=case.datasets())


async def _translated(case: LibCase, *, ds_type: str) -> None:
    with pytest.MonkeyPatch.context() as mp:
        if ds_type == "clickhouse" and case.clickhouse_version is not None:
            patch_profile(mp, version=case.clickhouse_version)
        assert_own_sql(await _emit(case, ds_type), ds_type=ds_type)


async def _each(cases: list[Any], *, ds_type: str, check: Callable[..., Awaitable[None]]) -> None:
    """``check(case, ds_type=…)`` for every case; every failing case is reported."""
    acc = FailureAccumulator()
    for case in cases:
        await acc.run(case_id=f"{case.case_id}::{ds_type}", check=functools.partial(check, case, ds_type=ds_type))
    acc.assert_none()


@pytest.mark.parametrize("ds_type", ENGINE_TYPES)
async def test_translated(ds_type: str) -> None:
    await _each(TRANSLATED[ds_type], ds_type=ds_type, check=_translated)


@pytest.mark.parametrize(("case", "ds_type"), REFUSED, ids=lambda v: v if isinstance(v, str) else v.case_id)
async def test_refused(case: LibCase, ds_type: str, monkeypatch: pytest.MonkeyPatch) -> None:
    if ds_type == "clickhouse" and case.clickhouse_version is not None:
        patch_profile(monkeypatch, version=case.clickhouse_version)
    with pytest.raises(UnsupportedServerFunctionError) as info:
        await _emit(case, ds_type)
    msg = str(info.value)
    assert database(ds_type) in msg, msg
    assert case.mentions.lower() in msg.lower(), msg


@pytest.mark.parametrize("ds_type", TIER2)
async def test_refused_on_execution_too(ds_type: str) -> None:
    with tempfile.TemporaryDirectory() as d:
        storage = YAMLStorage(base_dir=d)
        fields = minimal_fields(ds_type) or {"host": "localhost", "database": "db"}
        await storage.save_datasource(DatasourceConfig(name="test", type=ds_type, **fields))
        await storage.save_dataset(lib_dataset())
        engine, query, name = SlayerQueryEngine(storage=storage), lib_query("json_value(lib.payload, '$.a')"), database(ds_type)
        with pytest.raises(UnsupportedServerFunctionError, match=name):
            await engine.execute(query)


@pytest.mark.parametrize("ds_type", TIER2)
@pytest.mark.parametrize(("expr", "name"), [
    ("asin(2)", "asin"), ("regexp_like(lib.code, '[')", "regexp_like"),
    ("json_value(lib.payload, 'a.b')", "json_value"), ("split_part(lib.tag, '-', 0)", "split_part"),
])
async def test_refusal_outranks_an_invalid_argument(ds_type: str, expr: str, name: str) -> None:
    query = lib_query(expr)
    with pytest.raises(UnsupportedServerFunctionError) as info:
        await emit_lib(query, dialect=ds_type)
    msg = str(info.value)
    assert f"`{name}()`" in msg, msg
    assert database(ds_type) in msg, msg


class TestTier2Like:
    async def test_databricks_like_keeps_the_escape(self) -> None:
        sql = await emit_lib(lib_query(filters=["lib.code LIKE 'a\\_%'"]), dialect="databricks")
        escape = next(sqlglot.parse_one(sql, read="databricks").find_all(exp.Escape))
        assert isinstance(escape.this, exp.Like), sql
        assert (escape.this.expression.name, escape.expression.name) == ("a\\_%", "\\"), sql


# --------------------------------------------------------------------------- #
# Presto spells the portable library its own way (spec: queries/regex › Presto spells the same pattern)
# --------------------------------------------------------------------------- #
def _strings(sql: str, *, read: str) -> set[str]:
    return {lit.name for lit in sqlglot.parse_one(sql, read=read).find_all(exp.Literal) if lit.is_string}


class TestPresto:
    @pytest.mark.parametrize("expr", ["regexp_like(lib.notes, 'paid.*late')", "regexp_like(lib.code, '^ab$')",
                                      "regexp_like(lib.word, '^paid$', 'i')"])
    async def test_patterns_match_trino(self, expr: str) -> None:
        presto = await emit_lib(lib_query(filters=[expr]), dialect="presto")
        trino = await emit_lib(lib_query(filters=[expr]), dialect="trino")
        assert _strings(presto, read="presto") == _strings(trino, read="trino"), presto

    async def test_dot_matches_newline(self) -> None:
        sql = await emit_lib(lib_query(filters=["regexp_like(lib.notes, 'paid.*late')"]), dialect="presto")
        assert any("(?s)" in s for s in _strings(sql, read="presto")), sql

    @pytest.mark.parametrize("expr", ["regexp_like(lib.notes, 'paid.*late')", "regexp_extract(lib.notes, 'paid(.*)late', 1)"])
    async def test_dot_matches_newline_in_every_regex_function(self, expr: str) -> None:
        sql = await emit_lib(lib_query(expr), dialect="presto")
        assert any(s.startswith("(?s)") for s in _strings(sql, read="presto")), sql

    async def test_end_anchor_is_absolute(self) -> None:
        sql = await emit_lib(lib_query(filters=["regexp_like(lib.code, '^ab$')"]), dialect="presto")
        assert "(?s)^ab\\z" in _strings(sql, read="presto"), sql

    @pytest.mark.parametrize(("expr", "function"), [
        ("regexp_extract(lib.notes, 'a(b)', 1)", "REGEXP_EXTRACT"),
        ("json_value(lib.payload, '$.a.b')", "JSON_EXTRACT_SCALAR"),
        ("regexp_replace(lib.tag, '[^0-9]', '')", "REGEXP_REPLACE"),
        ("split_part(lib.tag, '-', 2)", "ELEMENT_AT(SPLIT"),
        ("repeat(lib.tag, 3)", "ARRAY_JOIN(REPEAT"),
    ])
    @pytest.mark.parametrize("ds_type", PRESTO)
    async def test_own_functions(self, ds_type: str, expr: str, function: str) -> None:
        sql = await emit_lib(lib_query(expr), dialect=ds_type)
        assert f"{function}(" in sql.upper(), sql
        assert_own_sql(sql, ds_type=ds_type)


# --------------------------------------------------------------------------- #
# The render doors and the base class
# --------------------------------------------------------------------------- #
_COL = exp.column("s", table="t")


def _args(name: str) -> list[Expression]:
    special: dict[str, list[Expression]] = {
        "split_part": [_COL, exp.Literal.string("/"), exp.Literal.number(2)],
        "regexp_like": [_COL, exp.Literal.string("a")],
        "regexp_extract": [_COL, exp.Literal.string("a(b)"), exp.Literal.number(1)],
        "regexp_replace": [_COL, exp.Literal.string("a"), exp.Literal.string("b")],
        "regexp_count": [_COL, exp.Literal.string("a")],
        "json_value": [_COL, exp.Literal.string("$.a")],
        "like": [_COL, exp.Literal.string("a%")],
        "ilike": [_COL, exp.Literal.string("a%")],
        "strpos": [_COL, exp.Literal.string("a")],
    }
    if name in special:
        return special[name]
    return [_COL, exp.Literal.number(2), exp.Literal.number(3)][:SCALAR_SPECS[name].min_args]


_UNSUPPORTED = [SqlDialect(), OracleDialect()]


@pytest.mark.parametrize("dialect", _UNSUPPORTED, ids=lambda d: type(d).__name__)
@pytest.mark.parametrize("name", sorted(LIBRARY_FUNCTIONS))
def test_render_scalar_call_refuses(name: str, dialect: SqlDialect) -> None:
    if name in dialect.library_functions:
        pytest.skip(f"{type(dialect).__name__} translates {name}")
    args = _args(name)
    with pytest.raises(UnsupportedServerFunctionError, match=dialect.database_name):
        render_scalar_call(name=name, args=args, dialect=dialect)


@pytest.mark.parametrize("name", sorted(LIBRARY_FUNCTIONS))
def test_render_scalar_call_translates_on_postgres(name: str) -> None:
    render_scalar_call(name=name, args=_args(name), dialect=PostgresDialect())


def _col_part(_key: object) -> Expression:
    return _COL.copy()


def _cast(*, try_: bool) -> CastKey:
    return CastKey(source=LiteralKey(value="1"), type_text="DOUBLE", data_type=DataType.FLOAT, try_=try_)


@pytest.mark.parametrize("dialect", _UNSUPPORTED, ids=lambda d: type(d).__name__)
def test_render_try_cast_refuses(dialect: SqlDialect) -> None:
    key = _cast(try_=True)
    with pytest.raises(UnsupportedServerFunctionError):
        render_cast(key=key, part=_col_part, dialect=dialect)


@pytest.mark.parametrize("dialect", _UNSUPPORTED, ids=lambda d: type(d).__name__)
def test_render_plain_cast_renders(dialect: SqlDialect) -> None:
    assert isinstance(render_cast(key=_cast(try_=False), part=_col_part, dialect=dialect), exp.Cast)


_X, _Y = exp.column("x"), exp.column("y")
_LIST_HOOKS: dict[str, Callable[[SqlDialect], Any]] = {
    "length": lambda d: d.build_list_call("length", (_X,)),
    "contains": lambda d: d.build_list_call("contains", (_X, exp.Literal.string("a"))),
    "contains_any": lambda d: d.build_list_call("contains_any", (_X, _Y)),
    "contains_all": lambda d: d.build_list_call("contains_all", (_X, _Y)),
    "collect": lambda d: d.build_collect(_X, DataType.STRING),
    "list_set": lambda d: d.build_list_set(_X, DataType.STRING),
    "list_key": lambda d: d.build_list_key(_X),
}


@pytest.mark.parametrize("hook", sorted(_LIST_HOOKS))
def test_base_list_hooks_refuse(hook: str) -> None:
    build, dialect = _LIST_HOOKS[hook], SqlDialect()
    with pytest.raises((UnsupportedServerFunctionError, ListTypeError)):
        build(dialect)


def _passthrough_names() -> list[str]:
    return sorted(n for n in SCALAR_SPECS
                  if n not in LIBRARY_FUNCTIONS and n not in DATE_FUNCTIONS and not is_list_fn(n) and n != "interval")


def _neutral_defaults() -> dict[str, Expression]:
    d = SqlDialect()
    out: dict[str, Expression] = {}
    for g in TimeGranularity:
        out[f"date_trunc:{g.value}"] = d.build_date_trunc(col_expr=_X, granularity=g, operand=DataType.DATETIME)
        out[f"date_diff:{g.value}"] = d.build_date_diff(unit=g, start=_X, end=_Y, operand=DataType.DATETIME)
        out[f"date_add:{g.value}"] = d.build_date_add(expr=_X, count=exp.Literal.number(2), unit=g,
                                                       operand=DataType.DATE)
    for p in DatePart:
        out[f"date_part:{p.value}"] = d.build_date_part(part=p, expr=_X, operand=DataType.DATE)
    out |= {"current_date": d.build_current_date(), "current_timestamp": d.build_current_timestamp(),
            "median": d.build_median(_X), "percentile": d.build_percentile(exp.Literal.number("0.9"), _X),
            "count_distinct_approx": d.build_approx_count_distinct(_X), "modulo": d.build_modulo(_X, _Y, False)}
    for agg in ("stddev_samp", "stddev_pop", "var_samp", "var_pop"):
        out[agg] = d.build_stat_agg_1arg(agg, _X)
    for agg in ("corr", "covar_samp", "covar_pop"):
        out[agg] = d.build_covar_2arg(agg, _X, _Y)
    for name in _passthrough_names():
        out[f"scalar:{name}"] = render_scalar_call(name=name, args=_args(name), dialect=d)
    return out


@pytest.mark.parametrize(("hook", "tree"), sorted(_neutral_defaults().items()), ids=lambda v: v if isinstance(v, str) else "")
def test_base_defaults_outside_the_library_are_neutral(hook: str, tree: Expression) -> None:
    vendor = sorted({a.name for a in tree.find_all(exp.Anonymous)})
    assert not vendor, f"{hook}: base default spells {vendor}: {tree.sql()}"


# --------------------------------------------------------------------------- #
# List constructs (spec: models/list-columns › Backends without native lists reject list constructs)
# --------------------------------------------------------------------------- #
def _contractors(**body: Any) -> SlayerQuery:
    return SlayerQuery.model_validate({"population": "contractors", **body})


def _count(name: str = "n") -> dict[str, str]:
    return {"metric": "count(contractors.*)", "alias": name}


class ListCase(BaseModel):
    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)
    case_id: str
    build: Callable[[], Any]
    mentions: str


LIST_CASES = [
    ListCase(case_id="contains", mentions="contains",
             build=lambda: _contractors(dimensions=["contractors.id"], filters=["contains(contractors.skills, 'go')"])),
    ListCase(case_id="contains_any-literal", mentions="contains_any",
             build=lambda: _contractors(dimensions=["contractors.id"], filters=["contains_any(contractors.skills, ['go', 'sql'])"])),
    ListCase(case_id="contains_all-list-column", mentions="contains_all",
             build=lambda: _contractors(dimensions=["contractors.id"], filters=["contains_all(contractors.skills, contractors.required)"])),
    ListCase(case_id="length", mentions="length",
             build=lambda: _contractors(dimensions=["contractors.id", {"field": "length(contractors.skills)", "alias": "v"}])),
    ListCase(case_id="array-literal", mentions="length",
             build=lambda: _contractors(dimensions=["contractors.id", {"field": "length(['go', 'sql'])", "alias": "v"}])),
    ListCase(case_id="element-access", mentions="skills", build=lambda: _contractors(dimensions=["contractors.skills.value"])),
    ListCase(case_id="list-child", mentions="skills",
             build=lambda: _contractors(metrics=[{"metric": "count(contractors.skills.*)", "alias": "n"}])),
    ListCase(case_id="child-filter", mentions="skills",
             build=lambda: _contractors(metrics=[_count()], filters=["contractors.skills.value = 'go'"])),
    ListCase(case_id="nested-hop", mentions="skills",
             build=lambda: SlayerQuery.model_validate({"population": "assignments", "dimensions": ["assignments.id"],
                                                       "filters": ["contractors.skills.value = 'sql'"]})),
    ListCase(case_id="stage", mentions="contains",
             build=lambda: [
                 SlayerQuery.model_validate({"name": "s1", "population": "contractors", "dimensions": ["contractors.id"],
                                             "filters": ["contains(contractors.skills, 'go')"]}),
                 SlayerQuery.model_validate({"population": "s1", "metrics": [{"metric": "count(s1.*)", "alias": "n"}]}),
             ]),
    ListCase(case_id="collect", mentions="collect",
             build=lambda: _contractors(dimensions=["contractors.team"], metrics=[{"metric": "collect(contractors.city)", "alias": "c"}])),
    ListCase(case_id="collect-elements", mentions="collect",
             build=lambda: _contractors(dimensions=["contractors.team"],
                                        metrics=[{"metric": "collect(contractors.skills.value)", "alias": "c"}])),
]


def _list_refusals() -> list[tuple[ListCase, str]]:
    return [(c, t) for t in NO_LIST for c in (LIST_CASES if t in ALL_LIST_REFUSALS else LIST_CASES[:1])]


@pytest.mark.parametrize(("case", "ds_type"), _list_refusals(), ids=lambda v: v if isinstance(v, str) else v.case_id)
async def test_list_construct_refused(case: ListCase, ds_type: str) -> None:
    query, models = case.build(), all_datasets()
    with pytest.raises(ListTypeError) as info:
        await emit(query, dialect=ds_type, datasets=models)
    msg = str(info.value)
    assert database(ds_type) in msg, msg
    assert case.mentions in msg, msg


#: A correlated EXISTS on ClickHouse needs the live server's settings (covered by its live list suite).
_NEEDS_SERVER = {("nested-hop", "clickhouse")}


async def _list_emits(case: ListCase, *, ds_type: str) -> None:
    sql = await emit(case.build(), dialect=ds_type, datasets=all_datasets())
    if ds_type != "postgres":
        assert_own_sql(sql, ds_type=ds_type)


@pytest.mark.parametrize("ds_type", [t for t in NATIVE_LIST if t != "athena"])
async def test_list_construct_emits(ds_type: str) -> None:
    await _each([c for c in LIST_CASES if (c.case_id, ds_type) not in _NEEDS_SERVER], ds_type=ds_type,
                check=_list_emits)


def test_list_refusals_cover_the_approved_pairs() -> None:
    assert len(LIST_CASES) == 12
    assert {t for t in NO_LIST if t in ALL_LIST_REFUSALS} == {"sqlite", "mysql", "mariadb", "tsql"}


@pytest.mark.parametrize("ds_type", TIER2)
@pytest.mark.parametrize("named", ["Presto", "Spark"])
async def test_list_refusal_suggests_the_native_list_databases(ds_type: str, named: str) -> None:
    query, models = LIST_CASES[0].build(), all_datasets()
    with pytest.raises(ListTypeError) as info:
        await emit(query, dialect=ds_type, datasets=models)
    assert named in (info.value.suggestion or ""), str(info.value)


# --------------------------------------------------------------------------- #
# docs/database-support.md lists, per dialect, what it translates
# --------------------------------------------------------------------------- #
DOCS = Path(__file__).resolve().parent.parent / "docs" / "database-support.md"
SUPPORT_HEADING = "## Portable library support"


def _support_table() -> tuple[list[str], dict[str, list[str]]]:
    """``(databases, {function: cells})`` of the first table under ``SUPPORT_HEADING``."""
    lines = DOCS.read_text(encoding="utf-8").splitlines()
    assert SUPPORT_HEADING in lines, f"{DOCS} has no {SUPPORT_HEADING!r} section"
    rows = []
    for line in lines[lines.index(SUPPORT_HEADING) + 1:]:
        if line.startswith("|"):
            rows.append([cell.strip() for cell in line.strip().strip("|").split("|")])
        elif rows:
            break
    header, _rule, *body = rows
    return header[1:], {row[0].strip("`"): row[1:] for row in body}


class TestDocsSupportTable:
    def test_one_column_per_database(self) -> None:
        databases, _ = _support_table()
        assert sorted(databases) == sorted({database(t) for t in DS_TYPES})

    def test_one_row_per_function(self) -> None:
        _, rows = _support_table()
        assert sorted(rows) == sorted(LIBRARY)

    @pytest.mark.parametrize("ds_type", ENGINE_TYPES)
    def test_agrees_with_the_code(self, ds_type: str) -> None:
        databases, rows = _support_table()
        column = databases.index(database(ds_type))
        documented = {fn for fn, cells in rows.items() if cells[column] == "✓"}
        assert documented == declared(ds_type)
