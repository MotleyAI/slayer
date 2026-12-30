"""Shared fixtures for the cast type grammar, array casts, cast values and the TRY_CAST integer rule (spec: queries/casts).

Underscore-prefixed so pytest skips collection.

tags (id, codes): 1 [1, 3] | 2 [2] | 3 NULL — ``codes`` is TEXT in each database's own array-text form.
"""

from __future__ import annotations

import math
import re
from collections.abc import AsyncIterator
from decimal import Decimal
from typing import Any

import pytest
from pydantic import BaseModel, ConfigDict

from slayer.core.enums import DataType
from slayer.core.models import DatasetField, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.storage.sqlite_conn import transaction

from tests._engine_helpers import seeded_exec_engine

#: Each database's text spelling of an INT array.
ARRAY_TEXT = {"postgres": ("{1,3}", "{2}"), "duckdb": ("[1, 3]", "[2]")}
CONTAINS_3 = frozenset({1})
LENGTHS = {1: 2, 2: 1, 3: None}


def tags_dataset(*, data_source: str = "test") -> SlayerDataset:
    return SlayerDataset(
        name="tags", source="tags", data_source=data_source,
        fields=[DatasetField(name="id", datatype=DataType.INTEGER), DatasetField(name="codes", datatype=DataType.STRING)], primary_key=['id'],
    )


def tags_statements(dialect: str) -> list[str]:
    first, second = ARRAY_TEXT[dialect]
    return [
        "CREATE TABLE tags (id INTEGER PRIMARY KEY, codes TEXT)",
        f"INSERT INTO tags VALUES (1, '{first}'), (2, '{second}'), (3, NULL)",
    ]


def _seed_duckdb_tags(db_path: str) -> None:
    duckdb = pytest.importorskip("duckdb")
    con = duckdb.connect(db_path)
    try:
        for stmt in tags_statements("duckdb"):
            con.execute(stmt)
    finally:
        con.close()


async def duckdb_tags_engine() -> AsyncIterator[SlayerQueryEngine]:
    pytest.importorskip("duckdb")
    async with seeded_exec_engine(dialect="duckdb", seed=_seed_duckdb_tags, datasets=[tags_dataset()]) as (engine, _):
        yield engine


def tags_query(**kw: Any) -> SlayerQuery:
    return SlayerQuery.model_validate({"population": "tags", **kw})


async def check_array_cast(engine: SlayerQueryEngine) -> None:
    """``contains`` / ``length`` over ``CAST(codes AS INT[])`` read it as a list of INT."""
    resp = await engine.execute(tags_query(dimensions=["tags.id"], filters=["contains(CAST(tags.codes AS INT[]), 3)"]))
    assert {int(r["tags.id"]) for r in resp.data} == CONTAINS_3, resp.sql
    resp = await engine.execute(tags_query(dimensions=["tags.id", {"field": "length(tags.codes::INT[])", "alias": "n"}]))
    got = {int(r["tags.id"]): (None if r["n"] is None else int(r["n"])) for r in resp.data}
    assert got == LENGTHS, resp.sql


# --------------------------------------------------------------------------- #
# TRY_CAST to an integer type: integer text or a number rounded half away from zero, else NULL
# --------------------------------------------------------------------------- #
_HUGE = "1" + "0" * 40
#: (input expression, target type, expected value).
TRY_CAST_TARGET_CASES: list[tuple[str, str, Any]] = [
    ("'12'", "INT", 12),
    ("'-12'", "INT", -12),
    ("' 7 '", "INT", 7),
    ("'+3'", "INT", 3),
    ("'1.5'", "INT", None),
    ("'1e3'", "INT", None),
    ("'2.0'", "INT", None),
    ("'12abc'", "INT", None),
    ("'abc'", "INT", None),
    ("''", "INT", None),
    ("'1 2'", "INT", None),
    ("CAST(1.5 AS DOUBLE)", "INT", 2),
    ("CAST(2 AS DOUBLE)", "INT", 2),
    ("CAST(-3 AS DOUBLE)", "INT", -3),
    ("1.5", "INT", 2),
    ("'99999'", "SMALLINT", None),
    ("'32767'", "SMALLINT", 32767),
    ("'-32768'", "SMALLINT", -32768),
    ("'32768'", "SMALLINT", None),
    ("CAST(32767 AS DOUBLE)", "SMALLINT", 32767),
    ("CAST(32768 AS DOUBLE)", "SMALLINT", None),
    ("CAST(-32769 AS DOUBLE)", "SMALLINT", None),
    (f"'{_HUGE}'", "BIGINT", None),
    ("'9223372036854775807'", "BIGINT", 9223372036854775807),
    ("CAST(1e19 AS DOUBLE)", "BIGINT", None),
    ("CAST('9223372036854775807' AS BIGINT)", "BIGINT", 9223372036854775807),
    ("CAST('-9223372036854775808' AS BIGINT)", "BIGINT", -9223372036854775808),
    ("1 > 0", "INT", 1),
    ("1e3", "INT", 1000),
    ("1 > 2", "DOUBLE", 0.0),
    ("'1.5'", "DOUBLE", 1.5),
    ("'1e3'", "DOUBLE", 1000.0),
    # A JSON number is a number, a JSON string text.
    ("json_value('{{\"v\": 1.5}}', '$.v')", "INT", 2),
    ("json_value('{{\"v\": -2.5}}', '$.v')", "SMALLINT", -3),
    ("json_value('{{\"v\": \"1.5\"}}', '$.v')", "INT", None),
    ("json_value('{{\"v\": 7}}', '$.v')", "INT", 7),
    ("json_value('{{\"v\": 2.50}}', '$.v')", "INT", 3),
    ("json_value('{{\"v\": 1.5E0}}', '$.v')", "INT", 2),
    ("json_value('{{\"v\": \"\\u0031.5\"}}', '$.v')", "INT", None),
    ("json_value('{{\"v\": -9223372036854775809}}', '$.v')", "BIGINT", None),
]
TRY_CAST_CASE_IDS = [f"{src}->{to}" for src, to, _ in TRY_CAST_TARGET_CASES]


def _try_cast_cases(*, json_text: bool) -> list[tuple[int, tuple[str, str, Any]]]:
    """The indexed cases; ``json_text=False`` leaves out ``json_value`` over JSON text."""
    return [(i, c) for i, c in enumerate(TRY_CAST_TARGET_CASES) if json_text or not c[0].startswith("json_value(")]


def try_cast_metrics(*, json_text: bool = True) -> list[dict[str, str]]:
    return [{"metric": f"max(TRY_CAST({src} AS {to}))", "alias": f"c{i}"}
            for i, (src, to, _) in _try_cast_cases(json_text=json_text)]


def _normalised(value: Any, *, target: str) -> Any:
    if value is None:
        return None
    return float(value) if target == "DOUBLE" else int(value)


async def check_try_cast_targets(engine: SlayerQueryEngine, *, dataset: str, json_text: bool = True) -> None:
    """Every ``TRY_CAST_TARGET_CASES`` row in one query over any non-empty ``dataset``; ``json_text=False`` where
    ``json_value`` over JSON text is refused."""
    metrics = try_cast_metrics(json_text=json_text)
    resp = await engine.execute(SlayerQuery.model_validate({"population": dataset, "metrics": metrics}))
    assert len(resp.data) == 1, resp.data
    row = resp.data[0]
    cases = _try_cast_cases(json_text=json_text)
    got = {TRY_CAST_CASE_IDS[i]: _normalised(row[f"c{i}"], target=to) for i, (_, to, _) in cases}
    want = {TRY_CAST_CASE_IDS[i]: expected for i, (_, _, expected) in cases}
    assert got == want, resp.sql


# --------------------------------------------------------------------------- #
# CAST / TRY_CAST have one meaning on every dialect (constant inputs)
# --------------------------------------------------------------------------- #
def as_bool(cast: str) -> str:
    """``cast`` read through ``= TRUE`` / ``= FALSE``: 1, 0 or NULL."""
    return f"CASE WHEN {cast} = TRUE THEN 1 WHEN {cast} = FALSE THEN 0 END"


class CastCase(BaseModel):
    """A constant Mode-B expression and its value on every Tier-1 dialect."""

    model_config = ConfigDict(frozen=True)
    expr: str
    expected: Any
    #: Needs exact DECIMAL arithmetic beyond a double (not SQLite).
    exact: bool = False
    #: The planned type of ``max(expr)``, when pinned.
    datatype: DataType | None = None


def _c(expr: str, expected: Any, *, exact: bool = False, datatype: DataType | None = None) -> CastCase:
    return CastCase(expr=expr, expected=expected, exact=exact, datatype=datatype)


def _dec(expr: str, expected: str | None) -> CastCase:
    """A bare decimal cast: its value, typed ``Decimal``."""
    return _c(expr, None if expected is None else Decimal(expected), datatype=DataType.DECIMAL)


AUTHOR_CAST_CASES: list[CastCase] = [
    _c(as_bool("CAST(5 AS BOOLEAN)"), 1),
    _c(as_bool("CAST(-1 AS BOOLEAN)"), 1),
    _c(as_bool("CAST(0 AS BOOLEAN)"), 0),
    _c(as_bool("CAST(0.5 AS BOOLEAN)"), 1),
    _c(as_bool("CAST(0.0 AS BOOLEAN)"), 0),
    _c(as_bool("CAST(CAST(NULL AS INT) AS BOOLEAN)"), None),
    _c(as_bool("CAST(1 > 0 AS BOOLEAN)"), 1),
    _c("CAST(2.5 AS INT)", 3),
    _c("CAST(-2.5 AS INT)", -3),
    _c("CAST(2.4 AS INT)", 2),
    _c("CAST(2.675 AS INT)", 3),
    _c("CAST(CAST(2.6 AS DOUBLE) AS INT)", 3),
    _c("CAST(CAST(-2.6 AS DOUBLE) AS INTEGER)", -3),
    _c("CAST(7.5 AS SMALLINT)", 8),
    _c("CAST(-7.5 AS BIGINT)", -8),
    _c("CAST(12.345 AS DECIMAL(10,2))", 12.35),
    _c("CAST('12.345' AS DECIMAL(10,2))", 12.35),
    _c("CAST(-12.345 AS NUMERIC(10,2))", -12.35),
    _c("CAST(' 1.2345e1 ' AS DECIMAL(10,2))", 12.35),
    _dec("CAST(12.5 AS DECIMAL)", "12.5"),
    _dec("CAST(12.4 AS NUMERIC)", "12.4"),
    _dec("CAST(-12.5 AS DECIMAL)", "-12.5"),
    _dec("CAST('0.125' AS NUMERIC)", "0.125"),
    _dec("CAST(CAST(2.55 AS DOUBLE) AS NUMERIC)", "2.55"),
    _dec("CAST('0.1234567891234' AS NUMERIC)", "0.123456789"),
    _dec("CAST(12 AS DECIMAL)", "12"),
    _dec("12.5::numeric", "12.5"),
    _c("CAST(CAST(2.5 AS DOUBLE) AS NUMERIC)::INT", 3),
    _c("CAST(CAST(2.4999999999 AS DOUBLE) AS NUMERIC)::INT", 3),
    _c("CAST(12.5 AS DECIMAL(5))", 13),
    _c("CAST(12.4 AS NUMERIC(5))", 12),
    _c(f"CAST('{10 ** 37}' AS DECIMAL(38,0))", 10 ** 37, exact=True),
    _c("CAST('0.5' AS DECIMAL(38,30))", 0.5, exact=True),
    _c("CAST('abcdef' AS VARCHAR(3))", "abc"),
    _c("CAST('ñandú' AS VARCHAR(2))", "ña"),
    _c("CAST('ab' AS VARCHAR(3))", "ab"),
    _c("CAST('ab   ' AS VARCHAR(3))", "ab "),
    _c("CAST(12345 AS VARCHAR(3))", "123"),
    _c("CAST(CAST(NULL AS TEXT) AS VARCHAR(3))", None),
    _c("CAST('abcdef' AS STRING(3))", "abc"),
]

TRY_CAST_ROUNDING_CASES: list[CastCase] = [
    _c("TRY_CAST(2.5 AS INT)", 3),
    _c("TRY_CAST(-2.5 AS INT)", -3),
    _c("TRY_CAST(CAST(2.6 AS DOUBLE) AS INT)", 3),
    _c("TRY_CAST(CAST(32766.5 AS DECIMAL(7,1)) AS SMALLINT)", 32767),
    _c("TRY_CAST(CAST(32767.5 AS DECIMAL(7,1)) AS SMALLINT)", None),
    _c("TRY_CAST(CAST(-32767.5 AS DECIMAL(7,1)) AS SMALLINT)", -32768),
    _c("TRY_CAST(CAST(-32768.5 AS DECIMAL(7,1)) AS SMALLINT)", None),
    _c("TRY_CAST(CAST(2147483646.5 AS DECIMAL(12,1)) AS INT)", 2147483647),
    _c("TRY_CAST(CAST(2147483647.5 AS DECIMAL(12,1)) AS INT)", None),
    _c("TRY_CAST(CAST(-2147483647.5 AS DECIMAL(12,1)) AS INT)", -2147483648),
    _c("TRY_CAST(CAST(-2147483648.5 AS DECIMAL(12,1)) AS INT)", None),
    _c("TRY_CAST(CAST(9223372036854775806.5 AS DECIMAL(20,1)) AS BIGINT)", 9223372036854775807, exact=True),
    _c("TRY_CAST(CAST(9223372036854775807.5 AS DECIMAL(20,1)) AS BIGINT)", None, exact=True),
    _c("TRY_CAST(CAST(-9223372036854775807.5 AS DECIMAL(20,1)) AS BIGINT)", -9223372036854775808, exact=True),
    _c("TRY_CAST(CAST(-9223372036854775808.5 AS DECIMAL(20,1)) AS BIGINT)", None, exact=True),
    _c("TRY_CAST(CAST(9223372036854775807 AS DOUBLE) AS BIGINT)", None),
    _c("TRY_CAST(CAST(-9223372036854775808 AS DOUBLE) AS BIGINT)", -9223372036854775808),
    _c(as_bool("TRY_CAST(5 AS BOOLEAN)"), 1),
    _c(as_bool("TRY_CAST(0 AS BOOLEAN)"), 0),
    _c(as_bool("TRY_CAST(CAST(NULL AS INT) AS BOOLEAN)"), None),
    _c("TRY_CAST(12.345 AS DECIMAL(10,2))", 12.35),
    _c("TRY_CAST('12.345' AS DECIMAL(10,2))", 12.35),
    _c("TRY_CAST(12345.6 AS DECIMAL(3,1))", None),
    _c("TRY_CAST(1e40 AS DECIMAL(38,0))", None),
    _dec("TRY_CAST('12.5' AS DECIMAL)", "12.5"),
    _dec("TRY_CAST('abc' AS NUMERIC)", None),
    _dec("TRY_CAST('1e30' AS NUMERIC)", None),
]
CAST_MATRIX = [*AUTHOR_CAST_CASES, *TRY_CAST_ROUNDING_CASES]
CAST_MATRIX_IDS = [c.expr for c in CAST_MATRIX]


def assert_cast_value(actual: Any, expected: Any, *, where: str) -> None:
    if expected is None:
        assert actual is None, f"{where}: expected NULL, got {actual!r}"
        return
    assert actual is not None, f"{where}: expected {expected!r}, got NULL"
    if isinstance(expected, str):
        assert actual == expected, f"{where}: expected {expected!r}, got {actual!r}"
    elif isinstance(expected, (int, Decimal)):
        assert not isinstance(actual, str), f"{where}: expected a number, got {actual!r}"
        assert Decimal(str(actual)) == Decimal(expected), f"{where}: expected {expected}, got {actual!r}"
    else:
        assert not isinstance(actual, str), f"{where}: expected a number, got {actual!r}"
        assert math.isclose(float(actual), expected, abs_tol=1e-9), f"{where}: expected {expected}, got {actual!r}"


def assert_cast_type(actual: DataType | None, case: CastCase) -> None:
    if case.datatype is not None:
        assert actual is case.datatype, f"{case.expr}: expected type {case.datatype}, got {actual}"


#: Rows per query: a text-to-DECIMAL cast is ~90 KB of SQL on Trino, whose limit is 1 MB (DEV-2929 shrinks it).
_CAST_BATCH = 8


async def check_author_casts(engine: SlayerQueryEngine, *, dataset: str, exact_decimals: bool = True) -> None:
    """Every ``CAST_MATRIX`` row as ``max(expr)``, ``_CAST_BATCH`` per query, over any non-empty ``dataset``."""
    cases = [c for c in CAST_MATRIX if exact_decimals or not c.exact]
    problems = []
    for start in range(0, len(cases), _CAST_BATCH):
        batch = cases[start:start + _CAST_BATCH]
        metrics = [{"metric": f"max({c.expr})", "alias": f"c{i}"} for i, c in enumerate(batch)]
        resp = await engine.execute(SlayerQuery.model_validate({"population": dataset, "metrics": metrics}))
        assert len(resp.data) == 1, resp.data
        failed = []
        for i, case in enumerate(batch):
            try:
                assert_cast_value(resp.data[0][f"c{i}"], case.expected, where=case.expr)
                assert_cast_type(resp.column_types.get(f"c{i}"), case)
            except AssertionError as exc:
                failed.append(str(exc))
        if failed:
            problems.append("\n".join(failed) + f"\nSQL:\n{resp.sql}")
    assert not problems, "\n\n".join(problems)


#: Where the database reads no exponent in a cast to DECIMAL: an exponent outside INT, and CHAR input.
SHIFTED_TEXT_CASES: list[CastCase] = [
    _c("CAST('1e-2147483649' AS DECIMAL(10,2))", 0.0),
    _c("TRY_CAST('1e-2147483649' AS DECIMAL(10,2))", 0.0),
    _c("TRY_CAST('1e2147483648' AS DECIMAL(10,2))", None),
    _c("CAST(CAST('12.5' AS CHAR(10)) AS DECIMAL(10,2))", 12.5),
    _c("CAST(CAST('1.5e1' AS CHAR(10)) AS DECIMAL(10,2))", 15.0),
    _c("CAST(CAST(NULL AS VARCHAR) AS DECIMAL(10,2))", None),
    _c("TRY_CAST(CAST(NULL AS VARCHAR) AS DECIMAL(10,2))", None),
]


def _failure_kind(message: str) -> str:
    return re.sub(r"\d+", "0", re.sub(r"'[^']*'|\"[^\"]*\"", "''", message.splitlines()[0]))


async def _cast_failure(engine: SlayerQueryEngine, *, dataset: str, expr: str) -> str:
    query = SlayerQuery.model_validate({"population": dataset, "metrics": [{"metric": f"max({expr})", "alias": "v"}]})
    with pytest.raises(Exception) as failed:  # noqa: PT011 — the database's own error
        await engine.execute(query)
    return _failure_kind(str(failed.value))


async def check_shifted_text_casts(engine: SlayerQueryEngine, *, dataset: str) -> None:
    """``SHIFTED_TEXT_CASES`` in one query; a huge positive exponent fails as any value past the precision does."""
    metrics = [{"metric": f"max({c.expr})", "alias": f"c{i}"} for i, c in enumerate(SHIFTED_TEXT_CASES)]
    resp = await engine.execute(SlayerQuery.model_validate({"population": dataset, "metrics": metrics}))
    for i, case in enumerate(SHIFTED_TEXT_CASES):
        assert_cast_value(resp.data[0][f"c{i}"], case.expected, where=f"{case.expr}\n{resp.sql}")
    huge = await _cast_failure(engine, dataset=dataset, expr="CAST('1e2147483648' AS DECIMAL(10,2))")
    assert huge == await _cast_failure(engine, dataset=dataset, expr="CAST('1e20' AS DECIMAL(10,2))")


_MANY_CASTS = 60


def many_decimal_cast_metrics(*, dataset: str) -> list[dict[str, str]]:
    """``_MANY_CASTS`` distinct text-to-DECIMAL casts over a column, through the exponent branch."""
    return [{"metric": f"max(CAST(concat(CAST({dataset}.id AS VARCHAR), '.{i}e1') AS DECIMAL(20,2)))", "alias": f"c{i}"}
            for i in range(_MANY_CASTS)]


async def check_many_decimal_casts(engine: SlayerQueryEngine, *, dataset: str) -> None:
    """``many_decimal_cast_metrics`` run in one query: cast ``i`` of the largest ``id`` is ``<id>.<i>`` × 10."""
    ids = await engine.execute(SlayerQuery.model_validate({"population": dataset, "dimensions": [f"{dataset}.id"]}))
    top = max(int(r[f"{dataset}.id"]) for r in ids.data)
    resp = await engine.execute(SlayerQuery.model_validate({
        "population": dataset, "metrics": many_decimal_cast_metrics(dataset=dataset),
    }))
    got = [Decimal(str(resp.data[0][f"c{i}"])) for i in range(_MANY_CASTS)]
    assert got == [Decimal(f"{top}.{i}") * 10 for i in range(_MANY_CASTS)]


#: A text-to-DECIMAL cast over a column, through the exponent branch: ``id`` × 10.
_ID_TIMES_TEN = "CAST(concat(CAST({dataset}.id AS VARCHAR), 'e1') AS DECIMAL(10,2))"


async def check_decimal_cast_dimension_and_filter(engine: SlayerQueryEngine, *, dataset: str) -> None:
    """A text-to-DECIMAL cast over a column as a grouped dimension and in a filter."""
    cast = _ID_TIMES_TEN.format(dataset=dataset)
    ids = await engine.execute(SlayerQuery.model_validate({"population": dataset, "dimensions": [f"{dataset}.id"]}))
    want = sorted(int(r[f"{dataset}.id"]) * 10 for r in ids.data)
    grouped = await engine.execute(SlayerQuery.model_validate({
        "population": dataset, "dimensions": [{"field": cast, "alias": "v"}],
        "metrics": [{"metric": f"count({dataset}.*)", "alias": "n"}],
    }))
    assert sorted(Decimal(str(r["v"])) for r in grouped.data) == [Decimal(w) for w in want], grouped.sql
    assert {int(r["n"]) for r in grouped.data} == {1}, grouped.sql
    filtered = await engine.execute(SlayerQuery.model_validate({
        "population": dataset, "dimensions": [f"{dataset}.id"], "filters": [f"{cast} = {want[0]}"],
    }))
    assert [int(r[f"{dataset}.id"]) for r in filtered.data] == [want[0] // 10], filtered.sql


# --------------------------------------------------------------------------- #
# casts (id, qty, d, s, r): 1 0 2.5 'abcdef' 1.5 | 2 5 -2.5 'ñandú' 2.0 | 3 -1 2.4 'ab' -2.6 | 4 NULL 2.675 NULL NULL
# --------------------------------------------------------------------------- #
CASTS_ROWS: list[tuple[Any, ...]] = [
    (1, 0, 2.5, "abcdef", 1.5), (2, 5, -2.5, "ñandú", 2.0), (3, -1, 2.4, "ab", -2.6), (4, None, 2.675, None, None),
]
#: Per-dialect (decimal, double, text) column types.
_CASTS_TYPES = {
    "sqlite": ("DECIMAL(10,3)", "REAL", "TEXT"),
    "duckdb": ("DECIMAL(10,3)", "DOUBLE", "VARCHAR"),
    "postgres": ("NUMERIC(10,3)", "DOUBLE PRECISION", "TEXT"),
}
#: (expression over ``casts``, value per id); BOOLEAN values as 1 / 0.
CASTS_COLUMN_CASES: list[tuple[str, dict[int, Any]]] = [
    ("CAST(casts.qty AS BOOLEAN)", {1: 0, 2: 1, 3: 1, 4: None}),
    ("TRY_CAST(casts.qty AS BOOLEAN)", {1: 0, 2: 1, 3: 1, 4: None}),
    ("CAST(casts.d AS INT)", {1: 3, 2: -3, 3: 2, 4: 3}),
    ("CAST(casts.s AS VARCHAR(2))", {1: "ab", 2: "ña", 3: "ab", 4: None}),
    ("TRY_CAST(casts.r AS INT)", {1: 2, 2: 2, 3: -3, 4: None}),
    ("CAST(casts.r AS NUMERIC)", {1: 1.5, 2: 2.0, 3: -2.6, 4: None}),
    ("casts.r::numeric::int", {1: 2, 2: 2, 3: -3, 4: None}),
]


def casts_dataset(*, data_source: str = "test") -> SlayerDataset:
    return SlayerDataset(
        name="casts", source="casts", data_source=data_source,
        fields=[
            DatasetField(name="id", datatype=DataType.INTEGER),
            DatasetField(name="qty", datatype=DataType.INTEGER),
            DatasetField(name="d", datatype=DataType.FLOAT, db_type="DECIMAL(10,3)"),
            DatasetField(name="s", datatype=DataType.STRING),
            DatasetField(name="r", datatype=DataType.FLOAT),
        ], primary_key=['id'],
    )


def casts_statements(dialect: str) -> list[str]:
    decimal, double, text = _CASTS_TYPES[dialect]

    def lit(v: Any) -> str:
        return "NULL" if v is None else f"'{v}'" if isinstance(v, str) else str(v)

    values = ", ".join("(" + ", ".join(lit(v) for v in row) + ")" for row in CASTS_ROWS)
    return [f"CREATE TABLE casts (id INTEGER PRIMARY KEY, qty INTEGER, d {decimal}, s {text}, r {double})",
            f"INSERT INTO casts VALUES {values}"]


def _seed_casts(dialect: str, db_path: str) -> None:
    if dialect == "sqlite":
        with transaction(db_path) as con:
            for stmt in casts_statements("sqlite"):
                con.execute(stmt)
        return
    duckdb = pytest.importorskip("duckdb")
    con = duckdb.connect(db_path)
    try:
        for stmt in casts_statements("duckdb"):
            con.execute(stmt)
    finally:
        con.close()


async def casts_engine(dialect: str) -> AsyncIterator[SlayerQueryEngine]:
    """An executing engine over ``casts`` on ``sqlite`` or ``duckdb`` (fixture body)."""
    async with seeded_exec_engine(dialect=dialect, seed=lambda p: _seed_casts(dialect, p),
                                  datasets=[casts_dataset()]) as (engine, _):
        yield engine


async def check_casts_columns(engine: SlayerQueryEngine) -> None:
    """Every ``CASTS_COLUMN_CASES`` row, and ``CAST(qty AS BOOLEAN) = TRUE`` as a filter."""
    for expr, expected in CASTS_COLUMN_CASES:
        resp = await engine.execute(SlayerQuery.model_validate({
            "population": "casts", "dimensions": ["casts.id", {"field": expr, "alias": "v"}],
        }))
        got = {int(r["casts.id"]): r["v"] for r in resp.data}
        assert set(got) == set(expected), (expr, resp.sql)
        for rid, want in expected.items():
            cell = boolean_cell(got[rid]) if "BOOLEAN" in expr else got[rid]
            assert_cast_value(cell, want, where=f"{expr} id={rid}\n{resp.sql}")
    resp = await engine.execute(SlayerQuery.model_validate({
        "population": "casts", "dimensions": ["casts.id"], "filters": ["CAST(casts.qty AS BOOLEAN) = TRUE"],
    }))
    assert {int(r["casts.id"]) for r in resp.data} == {2, 3}, resp.sql


# --------------------------------------------------------------------------- #
# A number cast to BOOLEAN over a column: ``id - 3`` is true exactly when ``id <> 3``
# --------------------------------------------------------------------------- #
def boolean_cell(value: Any) -> int | None:
    """A boolean cell as 1 / 0 / None; any other value fails."""
    if value is None:
        return None
    assert not isinstance(value, str), f"not a boolean: {value!r}"
    assert value in (True, False, 0, 1), f"not a boolean: {value!r}"
    return int(value)


async def check_boolean_casts(engine: SlayerQueryEngine, *, dataset: str) -> None:
    """``CAST`` / ``TRY_CAST(<id - 3> AS BOOLEAN)`` as a dimension, a filter and an aggregate input."""
    id_ref = f"{dataset}.id"
    for spelling in (f"CAST({id_ref} - 3 AS BOOLEAN)", f"TRY_CAST({id_ref} - 3 AS BOOLEAN)",
                     f"CAST(({id_ref} - 3) / 4.0 AS BOOLEAN)", f"({id_ref} - 3)::BOOLEAN"):
        resp = await engine.execute(SlayerQuery.model_validate({
            "population": dataset, "dimensions": [id_ref, {"field": spelling, "alias": "b"}],
        }))
        got = {int(r[id_ref]): boolean_cell(r["b"]) for r in resp.data}
        assert got == {k: int(k != 3) for k in got}, (spelling, resp.sql)
    resp = await engine.execute(SlayerQuery.model_validate({
        "population": dataset, "dimensions": [id_ref], "filters": [f"CAST({id_ref} - 3 AS BOOLEAN) = TRUE"],
    }))
    kept = {int(r[id_ref]) for r in resp.data}
    assert 3 not in kept, resp.sql
    assert len(kept) > 1, resp.sql
    resp = await engine.execute(SlayerQuery.model_validate({
        "population": dataset, "dimensions": [id_ref], "filters": [f"NOT CAST({id_ref} - 3 AS BOOLEAN)"],
    }))
    assert {int(r[id_ref]) for r in resp.data} == {3}, resp.sql
    resp = await engine.execute(SlayerQuery.model_validate({"population": dataset, "metrics": [
        {"metric": f"sum(CAST(CAST({id_ref} - 3 AS BOOLEAN) AS INT))", "alias": "s"},
        {"metric": f"count({dataset}.*) FILTER (WHERE CAST({id_ref} - 3 AS BOOLEAN))", "alias": "n"},
        {"metric": f"count({dataset}.*)", "alias": "all"},
    ]}))
    row = resp.data[0]
    assert int(row["s"]) == int(row["n"]) == int(row["all"]) - 1, resp.sql
