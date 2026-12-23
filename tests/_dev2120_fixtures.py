"""Shared fixtures for the portable Mode-B library: the ``lib`` table, the case table every dialect runs, seeding.

Expected values are the Postgres meaning (spec: queries/scalar-functions and siblings).
"""

from __future__ import annotations

import contextlib
import json
import math
from collections.abc import AsyncGenerator, Callable, Iterable, Mapping
from datetime import date, datetime, timedelta
from decimal import Decimal, InvalidOperation
from typing import Any, Optional

import pytest
from pydantic import BaseModel, ConfigDict

from slayer.core.enums import DataType
from slayer.core.errors import SlayerError
from slayer.core.keys import SCALAR_SPECS
from slayer.core.models import DatasetField, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.core.scope import DatasetScope
from slayer.core.syntax import parse_expr
from slayer.engine.binding import bind_expr
from slayer.engine.key_metadata import SlotTyping
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from slayer.database.client import SlayerSQLClient
from slayer.ir.source_bundle import ResolvedSourceBundle
from slayer.sql.dialects import dialect_for_ds_type
from slayer.sql.dialects.base import ServerProfile
from slayer.storage.sqlite_conn import transaction
from tests._dev1737_fixtures import SERVER_TYPES, SPARK_TABLE, TableSpec, as_temporal, seed_backend
from tests._dev2101_fixtures import emit
from tests._engine_helpers import seeded_exec_engine
from tests._multi_row_insert import insert_rows
from tests._ossie_gate import TIER1_DIALECTS as TIER1_DIALECTS  # re-exported: the one Tier-1 dialect list
from tests._slayer_sql_harvest import harvesting_now

EXEC_BACKENDS = ("sqlite", "duckdb")
IDS = tuple(range(1, 11))

#: Functions this change adds to ``SCALAR_SPECS``.
NEW_FUNCTIONS = frozenset({
    "left", "right", "starts_with", "ends_with", "contains", "lpad", "rpad", "reverse", "repeat",
    "split_part", "concat_ws", "chr", "ascii",
    "div", "pi", "sin", "cos", "tan", "asin", "acos", "atan", "atan2", "cbrt",
    "regexp_like", "regexp_extract", "regexp_replace", "json_value",
})
#: Spellings the parser collapses into a library function or the granularity call.
SPELLINGS = frozenset({
    "strpos", "POSITION", "date_trunc", "json_extract", "json_extract_scalar",
    "json_extract_path_text", "jsonb_extract_path_text",
})
#: Ossie Layer 1 functions added to ``SCALAR_SPECS`` after the first library.
OSSIE_FUNCTIONS = frozenset({"zeroifnull", "nullifzero", "radians", "degrees", "regexp_count"})
#: Ossie spellings of library nodes, part words and literal keywords.
OSSIE_SPELLINGS = frozenset({
    "if", "nvl", "nvl2", "startswith", "endswith", "charindex", "truncate", "to_date", "to_timestamp",
    "TIMESTAMP_NTZ", "dayofweek", "millisecond",
})
#: Library functions a Tier-1 dialect refuses for want of a translation.
REFUSED_FUNCTIONS = {"mysql": frozenset({"regexp_count"}), "mariadb": frozenset({"regexp_count"}),
                     "redshift": frozenset({"json_value"})}  # JSON text: decision 39
#: Mode-B operators whose meaning the library fixes.
OPERATORS = frozenset({
    "=", "<>", "<", "<=", ">", ">=", "IN", "BETWEEN", "IS DISTINCT FROM",
    "+", "-", "*", "/", "%", "||", "LIKE", "ILIKE", "~", "~*", "!~", "!~*", "->", "->>", "RETURNING",
})

# --------------------------------------------------------------------------- #
# The ``lib`` table
# --------------------------------------------------------------------------- #
P1 = '{"a": {"b": "x"}, "qty": 2, "n": 0, "f": false, "ok": true}'
P7 = '{"items": [{}, {"unit price": "9.5"}], "a": [{"b": "x"}]}'
P9 = '{"a": {"b": 1}, "n": 12, "f": true, "ok": false}'
P10 = '{"a": {"b": 2.5}, "d": "2024-02-29", "t": "2024-02-29 10:00:00", "n": "7"}'

LIB = TableSpec(
    name="lib",
    columns=[
        ("id", "INT"), ("s", "TEXT"), ("p", "TEXT"), ("n", "INT"), ("i", "INT"), ("m", "INT"),
        ("x", "DOUBLE"), ("y", "DOUBLE"), ("a", "INT"), ("b", "INT"), ("c", "INT"), ("cp", "INT"),
        ("code", "TEXT"), ("word", "TEXT"), ("tag", "TEXT"), ("notes", "TEXT"), ("prefix", "TEXT"),
        ("payload", "TEXT"), ("num_txt", "TEXT"), ("qty", "INT"), ("ts", "TIMESTAMP"), ("doc", "TEXT"),
        ("big", "TEXT"), ("k", "INT"), ("d", "DECIMAL"), ("e", "DECIMAL"), ("h", "INT"), ("g", "DECIMAL"),
        ("fh", "DOUBLE"), ("fe", "DOUBLE"),
    ],
    rows=[
        (1, "ABCDE", "CD", 2, 7, 2, 0.5, 1.0, None, 2, 1, 65, "ab123", "paid", "+1 (555) 01",
         "paid\nlate", "ab1", P1, "120.5", 3, "2025-03-05 10:00:00", '{"v": null}', "12345678901234567", 5, 2.5, 0.125, 1250, 1234.567, 2.5, 0.125),
        (2, "€é", "é", -2, -7, -2, 2.0, -1.0, 3, None, 1, 8364, "ab12", "PAID", "5 USD",
         "line1\nline2", "zz", '{"a": {}, "qty": "3"}', "99", 0, "2025-03-31 23:59:59", '{}', None, -5, -2.5, -0.125, -1250, None, -2.5, -0.125),
        (3, "a/b/c", "/", 0, 7, 0, -1.0, 0.5, 1, 2, None, 128512, "a_1", "ada", "a@x.org",
         "nothing", "a_", '{"a": {"b": null}, "qty": "x"}', "abc", 1, "2025-04-01 00:00:00", '{"v": {"k": 1}}', None, 4, None, None, 1249, None, 0.49999999999999994, None),
        (4, "", "x", 9, -7, 3, 1.0, 1.0, None, None, None, 55296, "abc1", "Ada", "nobody",
         "paid late", "a_", '{"a": {"b": [1]}}', None, 2, "2024-12-31 12:00:00", '{"v": [1]}', None, None, None, None, None, None, 2.4999999999999996, None),
        (5, None, "a", None, 7, None, None, 1.0, 5, 5, 5, None, None, None, None,
         None, None, "not json", "3.0", 3, None, '{"v": "x"}', None, None, None, None, None, None, None, None),
        (6, "Ada Lovelace", "Love", 3, 7, -3, -8.0, None, -1, 0, 1, 1114112, "[ab]1", "123", "15%",
         "Paid Later", "[a", None, "10", 1, "2025-02-10 08:00:00", '{"v": 0}', None, None, None, None, None, None, None, None),
        (7, "x\U0001F600y", "\U0001F600", -9, -7, 7, -1.5, 2.0, 2, None, None, 57343, "a1", "١٢٣", "150",
         "x", "%", P7, "1.5", 2, "2025-03-15 00:00:00", '{"v": false}', None, None, None, None, None, None, None, None),
        (8, "ab", "", 1, 0, 1, 0.0, 1.0, None, None, 4, 1114111, "a*?1", "admin", "x",
         "late paid", "a*", "{}", "1", 1, "2025-01-01 00:00:00", '{"v": "2024-02-29"}', None, None, None, None, None, None, None, None),
        (9, "abc", "z", -1, None, -1, 27.0, -3.0, 0, -3, None, 233, "ab\n", "Adele", "USD USD",
         "a\nb", None, P9, "02", 2, "2025-06-30 18:30:00", '{"v": "2024-02-29 10:00:00"}', None, None, None, None, None, None, None, None),
        (10, "Ünïcode", None, 5, 8, 4, 0.25, 0.5, 7, 1, 3, 97, "1_2", "c:\\x1", "",
         "", "1\\_", P10, "x", None, "2025-03-01 00:00:00", '{"v": 12}', None, None, None, None, None, None, None, None),
    ],
)
LIB_DECIMAL = "DECIMAL(10,3)"
_NAMES = [c for c, _ in LIB.columns]
ROWS: dict[int, dict[str, Any]] = {r[0]: dict(zip(_NAMES, r)) for r in LIB.rows}


def lib_dataset(*, data_source: str = "test") -> SlayerDataset:
    types = {"INT": DataType.INTEGER, "DOUBLE": DataType.FLOAT, "TEXT": DataType.STRING, "TIMESTAMP": DataType.DATETIME,
             "DECIMAL": DataType.FLOAT}
    return SlayerDataset(
        name="lib", source="lib", data_source=data_source, default_time_dimension="ts",
        fields=[DatasetField(name=c, datatype=types[k], db_type=LIB_DECIMAL if k == "DECIMAL" else None)
                 for c, k in LIB.columns],
        primary_key=["id"],
    )


def derived_type(expr: str, *, dialect: str, decimal: Iterable[str] = ()) -> Optional[DataType]:
    """The logical type ``expr`` derives over ``lib`` on ``dialect`` (``decimal``: columns typed DECIMAL)."""
    dataset = lib_dataset()
    dataset.fields = [f.model_copy(update={"datatype": DataType.DECIMAL}) if f.name in decimal else f
                      for f in dataset.fields]
    scope = DatasetScope(population=dataset)
    bundle = ResolvedSourceBundle(dialect=dialect_for_ds_type(dialect).sqlglot_name, datasource_type=dialect,
                                  population=dataset)
    return SlotTyping(scope=scope, bundle=bundle).value_type(bind_expr(parse_expr(expr), scope=scope, bundle=bundle).value_key)


# --------------------------------------------------------------------------- #
# Postgres-meaning oracle
# --------------------------------------------------------------------------- #
def _nulls(fn: Callable[..., Any]) -> Callable[..., Any]:
    def wrapped(*args: Any) -> Any:
        return None if any(a is None for a in args) else fn(*args)
    return wrapped


@_nulls
def pg_left(s: str, n: int) -> str:
    return s[:n]


@_nulls
def pg_right(s: str, n: int) -> str:
    return s[max(len(s) - n, 0):] if n >= 0 else s[-n:]


@_nulls
def pg_lpad(s: str, n: int, fill: str = " ") -> str:
    if n <= 0:
        return ""
    return s[:n] if len(s) >= n else (fill * n)[:n - len(s)] + s


@_nulls
def pg_rpad(s: str, n: int, fill: str = " ") -> str:
    if n <= 0:
        return ""
    return s[:n] if len(s) >= n else s + (fill * n)[:n - len(s)]


@_nulls
def pg_split_part(s: str, delimiter: str, k: int) -> str:
    parts = s.split(delimiter)
    if k > 0:
        return parts[k - 1] if k <= len(parts) else ""
    return parts[k] if -k <= len(parts) else ""


@_nulls
def pg_strpos(s: str, p: str) -> int:
    return s.find(p) + 1


@_nulls
def pg_div(a: float, b: float) -> Optional[float]:
    return None if b == 0 else math.trunc(a / b)


@_nulls
def greatest_of(*args: Any) -> Any:
    return max(args)


@_nulls
def least_of(*args: Any) -> Any:
    return min(args)


@_nulls
def pg_chr(cp: int) -> Optional[str]:
    return None if 0xD800 <= cp <= 0xDFFF or cp > 0x10FFFF else chr(cp)


@_nulls
def pg_ascii(s: str) -> int:
    return ord(s[0]) if s else 0


@_nulls
def in_unit(fn: Callable[[float], float], x: float) -> Optional[float]:
    return fn(x) if -1 <= x <= 1 else None


@_nulls
def cbrt(x: float) -> float:
    return math.copysign(abs(x) ** (1 / 3), x)


@_nulls
def positive(fn: Callable[[float], float], x: float) -> Optional[float]:
    return fn(x) if x > 0 else None


@_nulls
def pg_log(b: float, x: float) -> Optional[float]:
    return math.log(x, b) if x > 0 and b > 0 and b != 1 else None


@_nulls
def pg_sqrt(x: float) -> Optional[float]:
    return math.sqrt(x) if x >= 0 else None


@_nulls
def pg_pow(b: float, e: float) -> Optional[float]:
    if (b < 0 and e != int(e)) or (b == 0 and e < 0):
        return None
    return b ** e


def num_text(value: Any) -> Optional[float]:
    """``TRY_CAST(text AS DOUBLE)``."""
    if value is None:
        return None
    try:
        return float(value)
    except ValueError:
        return None


# --------------------------------------------------------------------------- #
# The case table
# --------------------------------------------------------------------------- #
class NumText(BaseModel):
    """A JSON number read as TEXT: the database's own rendering of ``value``."""

    model_config = ConfigDict(frozen=True)
    value: float


class Unspecified(BaseModel):
    """A cell the plan leaves to the database (e.g. a JSON number read as BOOLEAN)."""

    model_config = ConfigDict(frozen=True)


ANY = Unspecified()


class Case(BaseModel):
    """One executed case: a row value per id, or the ids a filter keeps."""

    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)
    case_id: str
    covers: tuple[str, ...]
    expr: str
    values: Optional[dict[int, Any]] = None
    keeps: Optional[frozenset[int]] = None
    variables: Optional[dict[str, Any]] = None
    dataset: str = "lib"

    def query(self) -> SlayerQuery:
        body: dict[str, Any] = {"population": self.dataset, "distinct_dimension_values": False}
        if self.keeps is not None:
            body |= {"dimensions": [f"{self.dataset}.id"], "filter": [self.expr]}
        else:
            body |= {"dimensions": [f"{self.dataset}.id", {"field": self.expr, "alias": "v"}]}
        if self.variables:
            body["variables"] = self.variables
        return SlayerQuery.model_validate(body)


def every(fn: Callable[[dict[str, Any]], Any]) -> dict[int, Any]:
    return {rid: fn(row) for rid, row in ROWS.items()}


def only(mapping: Mapping[int, Any], *, default: Any = None) -> dict[int, Any]:
    return {rid: mapping.get(rid, default) for rid in IDS}


def keeps(pred: Callable[[dict[str, Any]], Optional[bool]]) -> frozenset[int]:
    return frozenset(rid for rid, row in ROWS.items() if pred(row))


def _v(case_id: str, covers: Iterable[str], expr: str, values: dict[int, Any], **kw: Any) -> Case:
    return Case(case_id=case_id, covers=tuple(covers), expr=expr, values=values, **kw)


def _f(case_id: str, covers: Iterable[str], expr: str, kept: Iterable[int], **kw: Any) -> Case:
    return Case(case_id=case_id, covers=tuple(covers), expr=expr, keeps=frozenset(kept), **kw)


def _ts(row: dict[str, Any]) -> Optional[datetime]:
    return None if row["ts"] is None else datetime.fromisoformat(row["ts"])


def _day(row: dict[str, Any]) -> Optional[date]:
    t = _ts(row)
    return None if t is None else t.date()


def _month(row: dict[str, Any]) -> Optional[date]:
    t = _ts(row)
    return None if t is None else date(t.year, t.month, 1)


def _string_cases() -> list[Case]:
    s = lambda r: r["s"]  # noqa: E731
    return [
        _v("left|column-count", ["left"], "left(lib.s, lib.n)", every(lambda r: pg_left(r["s"], r["n"]))),
        _v("left|negative-literal", ["left"], "left(lib.s, -2)", every(lambda r: pg_left(r["s"], -2))),
        _v("right|column-count", ["right"], "right(lib.s, lib.n)", every(lambda r: pg_right(r["s"], r["n"]))),
        _v("right|negative-literal", ["right"], "right(lib.s, -1)", every(lambda r: pg_right(r["s"], -1))),
        _v("starts_with", ["starts_with"], "starts_with(lib.s, 'a/')",
           every(lambda r: None if r["s"] is None else r["s"].startswith("a/"))),
        _v("ends_with", ["ends_with"], "ends_with(lib.s, 'c')",
           every(lambda r: None if r["s"] is None else r["s"].endswith("c"))),
        _f("contains|plain-text", ["contains"], "contains(lib.tag, '5%')", [6]),
        # Case and accent near-misses: a case- or accent-insensitive collation would match these.
        _v("starts_with|case", ["starts_with"], "starts_with(lib.s, 'abc')",
           every(lambda r: None if r["s"] is None else r["s"].startswith("abc"))),
        _v("ends_with|case", ["ends_with"], "ends_with(lib.word, 'A')",
           every(lambda r: None if r["word"] is None else r["word"].endswith("A"))),
        _v("contains|case-and-accent", ["contains"], "contains(lib.s, 'e')",
           every(lambda r: None if r["s"] is None else "e" in r["s"])),
        _v("strpos|case", ["strpos"], "strpos(lib.s, 'cd')", every(lambda r: pg_strpos(r["s"], "cd"))),
        _v("strpos", ["strpos"], "strpos(lib.s, lib.p)", every(lambda r: pg_strpos(r["s"], r["p"]))),
        _v("instr", ["instr"], "instr(lib.s, lib.p)", every(lambda r: pg_strpos(r["s"], r["p"]))),
        _v("position", ["POSITION"], "POSITION(lib.p IN lib.s)", every(lambda r: pg_strpos(r["s"], r["p"]))),
        _v("lpad|fill", ["lpad"], "lpad(lib.s, 4, '*')", every(lambda r: pg_lpad(r["s"], 4, "*"))),
        _v("lpad|default-fill", ["lpad"], "lpad(lib.s, 6)", every(lambda r: pg_lpad(r["s"], 6))),
        _v("lpad|multi-char-fill", ["lpad"], "lpad(lib.s, 7, 'xy')", every(lambda r: pg_lpad(r["s"], 7, "xy"))),
        _v("lpad|column-count", ["lpad"], "lpad(lib.s, lib.n, '0')", every(lambda r: pg_lpad(r["s"], r["n"], "0"))),
        _v("rpad|fill", ["rpad"], "rpad(lib.s, 4, '*')", every(lambda r: pg_rpad(r["s"], 4, "*"))),
        _v("rpad|column-count", ["rpad"], "rpad(lib.s, lib.n, '-')", every(lambda r: pg_rpad(r["s"], r["n"], "-"))),
        _v("reverse", ["reverse"], "reverse(lib.s)", every(lambda r: None if r["s"] is None else r["s"][::-1])),
        _v("repeat", ["repeat"], "repeat(lib.s, lib.n)",
           every(lambda r: None if r["s"] is None or r["n"] is None else r["s"] * max(r["n"], 0))),
        _v("split_part|second", ["split_part"], "split_part(lib.s, '/', 2)",
           every(lambda r: pg_split_part(r["s"], "/", 2))),
        _v("split_part|last", ["split_part"], "split_part(lib.s, '/', -1)",
           every(lambda r: pg_split_part(r["s"], "/", -1))),
        _v("split_part|beyond", ["split_part"], "split_part(lib.s, '/', 9)",
           every(lambda r: pg_split_part(r["s"], "/", 9))),
        _v("split_part|beyond-negative", ["split_part"], "split_part(lib.s, '/', -4)",
           every(lambda r: pg_split_part(r["s"], "/", -4))),
        _v("split_part|case", ["split_part"], "split_part(lib.word, 'D', 2)",
           every(lambda r: pg_split_part(r["word"], "D", 2))),
        _v("split_part|case-negative", ["split_part"], "split_part(lib.word, 'D', -1)",
           every(lambda r: pg_split_part(r["word"], "D", -1))),
        _v("concat_ws|skips-nulls", ["concat_ws"], "concat_ws('-', lib.word, lib.p, lib.code)",
           every(lambda r: "-".join(v for v in (r["word"], r["p"], r["code"]) if v is not None))),
        _v("chr", ["chr"], "chr(lib.cp)", every(lambda r: pg_chr(r["cp"]))),
        _v("ascii", ["ascii"], "ascii(lib.s)", every(lambda r: pg_ascii(r["s"]))),
        _v("length|characters", ["length"], "length(lib.s)", every(lambda r: None if s(r) is None else len(s(r)))),
        _v("substr", ["substr"], "substr(lib.s, 2, 2)", every(lambda r: None if s(r) is None else s(r)[1:3])),
        _v("substring", ["substring"], "substring(lib.s, 2)", every(lambda r: None if s(r) is None else s(r)[1:])),
        _v("replace", ["replace"], "replace(lib.code, '_', '-')",
           every(lambda r: None if r["code"] is None else r["code"].replace("_", "-"))),
        _v("replace|case", ["replace"], "replace(lib.word, 'A', '_')",
           every(lambda r: None if r["word"] is None else r["word"].replace("A", "_"))),
        _v("lower", ["lower"], "lower(lib.word)", every(lambda r: None if r["word"] is None else r["word"].lower())),
        _v("upper", ["upper"], "upper(lib.word)", every(lambda r: None if r["word"] is None else r["word"].upper())),
        _v("trim", ["trim", "||"], "trim(' ' || lib.code || ' ')",
           every(lambda r: None if r["code"] is None else r["code"].strip(" "))),
        _v("ltrim", ["ltrim"], "ltrim(' ' || lib.code)", every(lambda r: r["code"])),
        _v("rtrim", ["rtrim"], "rtrim(lib.code || ' ')", every(lambda r: r["code"])),
        _v("concat", ["concat"], "concat(coalesce(lib.word, '?'), '|')", every(lambda r: f"{r['word'] or '?'}|")),
        _v("concat|number-to-text", ["||"], "lib.qty || '#'", every(lambda r: None if r["qty"] is None else f"{r['qty']}#")),
    ]


def _math_cases() -> list[Case]:
    x = lambda r: r["x"]  # noqa: E731

    def on_x(fn: Callable[[float], float]) -> dict[int, Any]:
        return every(lambda r: None if x(r) is None else fn(x(r)))

    return [
        _v("div|int", ["div"], "div(lib.i, lib.m)", every(lambda r: pg_div(r["i"], r["m"]))),
        _v("div|double", ["div"], "div(lib.i + 0.5, lib.m)",
           every(lambda r: None if r["i"] is None else pg_div(r["i"] + 0.5, r["m"]))),
        _v("pi", ["pi"], "pi() + 0 * lib.id", every(lambda r: math.pi)),
        _v("sin", ["sin"], "sin(lib.x)", on_x(math.sin)),
        _v("cos", ["cos"], "cos(lib.x)", on_x(math.cos)),
        _v("tan", ["tan"], "tan(lib.x)", on_x(math.tan)),
        _v("asin|domain", ["asin"], "asin(lib.x)", every(lambda r: in_unit(math.asin, r["x"]))),
        _v("acos|domain", ["acos"], "acos(lib.x)", every(lambda r: in_unit(math.acos, r["x"]))),
        _v("atan", ["atan"], "atan(lib.x)", on_x(math.atan)),
        _v("atan2", ["atan2"], "atan2(lib.y, lib.x)",
           every(lambda r: None if r["x"] is None or r["y"] is None else math.atan2(r["y"], r["x"]))),
        _v("cbrt", ["cbrt"], "cbrt(lib.x)", every(lambda r: cbrt(r["x"]))),
        _v("greatest|nulls", ["greatest"], "greatest(lib.a, lib.b, lib.c)", every(lambda r: greatest_of(r["a"], r["b"], r["c"]))),
        _v("least|nulls", ["least"], "least(lib.a, lib.b, lib.c)", every(lambda r: least_of(r["a"], r["b"], r["c"]))),
        _v("greatest|two", ["greatest"], "greatest(lib.a, lib.b)", every(lambda r: greatest_of(r["a"], r["b"]))),
        _v("least|two-last-null", ["least"], "least(lib.c, lib.b)", every(lambda r: least_of(r["c"], r["b"]))),
        _v("greatest|decimal", ["greatest"], "greatest(lib.d, lib.g)", only({1: 1234.567})),
        _v("least|double", ["least"], "least(lib.x, lib.y)", every(lambda r: least_of(r["x"], r["y"]))),
        _v("greatest|date", ["greatest"], "greatest(CAST(lib.ts AS DATE), DATE '2025-03-10')",
           every(lambda r: greatest_of(_day(r), date(2025, 3, 10)))),
        _v("greatest|date-timestamp", ["greatest"], "greatest(CAST(lib.ts AS DATE), lib.ts)", every(_ts)),
        _v("least|date-timestamp", ["least"], "least(CAST(lib.ts AS DATE), lib.ts)",
           every(lambda r: None if (day := _day(r)) is None else datetime.combine(day, datetime.min.time()))),
        _v("nullif", ["nullif"], "nullif(lib.qty, 0)", every(lambda r: None if r["qty"] == 0 else r["qty"])),
        _v("coalesce", ["coalesce"], "coalesce(lib.p, 'zz')", every(lambda r: "zz" if r["p"] is None else r["p"])),
        _v("ifnull", ["ifnull"], "ifnull(lib.a, -100)", every(lambda r: -100 if r["a"] is None else r["a"])),
        _v("ln", ["ln", "abs", "+"], "ln(abs(lib.x) + 1)", on_x(lambda v: math.log(abs(v) + 1))),
        _v("log10", ["log10"], "log10(abs(lib.x) + 1)", on_x(lambda v: math.log10(abs(v) + 1))),
        _v("log2", ["log2"], "log2(abs(lib.x) + 1)", on_x(lambda v: math.log2(abs(v) + 1))),
        _v("log|one-arg", ["log"], "log(abs(lib.x) + 1)", on_x(lambda v: math.log10(abs(v) + 1))),
        _v("log|base", ["log"], "log(2, abs(lib.x) + 1)", on_x(lambda v: math.log2(abs(v) + 1))),
        _v("exp", ["exp"], "exp(lib.x)", on_x(math.exp)),
        _v("sqrt", ["sqrt"], "sqrt(abs(lib.x))", on_x(lambda v: math.sqrt(abs(v)))),
        _v("pow", ["pow"], "pow(lib.x, 2)", on_x(lambda v: v ** 2)),
        _v("power", ["power"], "power(2, lib.a)", every(lambda r: None if r["a"] is None else 2.0 ** r["a"])),
        _v("floor", ["floor"], "floor(lib.x)", on_x(math.floor)),
        _v("ceil", ["ceil"], "ceil(lib.x)", on_x(math.ceil)),
        _v("ceiling", ["ceiling"], "ceiling(lib.x)", on_x(math.ceil)),
        _v("round", ["round"], "round(lib.x + 0.1)", on_x(lambda v: float(round(Decimal(str(v + 0.1)))))),
        _v("round|digits", ["round", "/"], "round(lib.x / 3, 2)",
           on_x(lambda v: float(Decimal(str(v / 3)).quantize(Decimal("0.01"))))),
        _v("sign", ["sign"], "sign(lib.x)", on_x(lambda v: (v > 0) - (v < 0))),
        _v("trunc", ["trunc"], "trunc(lib.x)", on_x(lambda v: float(math.trunc(v)))),
        _v("mod|int", ["mod"], "mod(lib.i, 3)", every(lambda r: None if r["i"] is None else int(math.fmod(r["i"], 3)))),
        _v("mod|double", ["mod"], "mod(lib.x, 0.75)", on_x(lambda v: math.fmod(v, 0.75))),
        _v("percent|int", ["%"], "lib.i % 3", every(lambda r: None if r["i"] is None else int(math.fmod(r["i"], 3)))),
        _v("percent|double", ["%"], "lib.x % 2", on_x(lambda v: math.fmod(v, 2))),
        _v("arith|minus-times", ["-", "*"], "lib.qty * 2 - 1", every(lambda r: None if r["qty"] is None else r["qty"] * 2 - 1)),
        # Out of domain: NULL, never an error (``x`` holds 1, 0, -1 and other signs).
        _v("ln|domain", ["ln"], "ln(lib.x)", every(lambda r: positive(math.log, r["x"]))),
        _v("log10|domain", ["log10"], "log10(lib.x)", every(lambda r: positive(math.log10, r["x"]))),
        _v("log2|domain", ["log2"], "log2(lib.x)", every(lambda r: positive(math.log2, r["x"]))),
        _v("log|one-arg-domain", ["log"], "log(lib.x)", every(lambda r: positive(math.log10, r["x"]))),
        _v("log|base-literal-domain", ["log"], "log(2, lib.x)", every(lambda r: pg_log(2, r["x"]))),
        _v("log|base-column-domain", ["log"], "log(lib.x, 8)", every(lambda r: pg_log(r["x"], 8))),
        _v("sqrt|domain", ["sqrt"], "sqrt(lib.x)", every(lambda r: pg_sqrt(r["x"]))),
        _v("pow|domain-fraction", ["pow"], "pow(lib.x, 0.5)", every(lambda r: pg_pow(r["x"], 0.5))),
        _v("pow|domain-integer", ["pow"], "pow(lib.x, 3)", every(lambda r: pg_pow(r["x"], 3))),
        _v("pow|domain-zero-negative", ["pow"], "pow(lib.x, -1)", every(lambda r: pg_pow(r["x"], -1))),
        _v("pow|domain-scaled", ["pow"], "pow(lib.x * 16, 0.5)",  # 0.25 * 16 = 4 → 2; -8 * 16 → NULL
           every(lambda r: None if r["x"] is None else pg_pow(r["x"] * 16, 0.5))),
        _v("power|domain", ["power"], "power(lib.x, lib.y)", every(lambda r: pg_pow(r["x"], r["y"]))),
    ]


def _on_ts(fn: Callable[[datetime], Any]) -> dict[int, Any]:
    def at(row: dict[str, Any]) -> Any:
        t = _ts(row)
        return None if t is None else fn(t)
    return every(at)


def _date_cases() -> list[Case]:
    return [
        _v("date_trunc|month", ["date_trunc"], "date_trunc('month', lib.ts)", every(_month)),
        _v("date_part", ["date_part"], "date_part('month', lib.ts)", _on_ts(lambda t: t.month)),
        _v("date_diff", ["date_diff"], "date_diff('day', TIMESTAMP '2025-01-01 00:00:00', lib.ts)",
           _on_ts(lambda t: (t.date() - date(2025, 1, 1)).days)),
        _v("date_add", ["date_add"], "date_add(lib.ts, 2, 'day')", _on_ts(lambda t: t + timedelta(days=2))),
        _v("interval", ["interval"], "lib.ts + interval(1, 'hour')", _on_ts(lambda t: t + timedelta(hours=1))),
        _f("current_date", ["current_date"], "date_diff('day', lib.ts, current_date()) > 0",
           [rid for rid, r in ROWS.items() if r["ts"] is not None]),
        _f("now", ["now"], "lib.ts < now()", [rid for rid, r in ROWS.items() if r["ts"] is not None]),
        _f("current_time", ["current_time"],
           "CAST(lib.ts AS TIME) <= current_time() OR CAST(lib.ts AS TIME) > current_time()",
           [rid for rid, r in ROWS.items() if r["ts"] is not None]),
        _v("iif", ["iif"], "iif(lib.qty > 1, 'many', 'few')",
           every(lambda r: "many" if r["qty"] is not None and r["qty"] > 1 else "few")),
    ]


def _like_cases() -> list[Case]:
    return [
        _f("like|escaped-underscore", ["LIKE", "like"], "lib.code LIKE 'a\\_%'", [3]),
        _f("like|underscore-wildcard", ["LIKE"], "lib.code LIKE 'a__1'", [4, 8]),
        _f("like|bracket-literal", ["LIKE"], "lib.code LIKE '[ab]%'", [6]),
        _f("like|lone-backslash", ["LIKE"], "lib.word LIKE 'c:\\x%'", [10]),
        _f("like|escaped-percent", ["LIKE"], "lib.tag LIKE '%5\\%'", [6]),
        _f("like|escaped-backslash", ["LIKE"], "lib.word LIKE 'c:\\\\x%'", [10]),
        _f("like|column-pattern", ["LIKE", "||"], "lib.code LIKE lib.prefix || '%'", [1, 3, 4, 6, 7, 8, 10]),
        _f("like|glob-metacharacters", ["LIKE"], "lib.code LIKE 'a*?%'", [8]),
        _f("like|percent-spans-newline", ["LIKE"], "lib.notes LIKE 'paid%late'", [1, 4]),
        _f("not-like", ["LIKE"], "lib.code NOT LIKE 'a%'", [6, 10]),
        _f("ilike|case-insensitive", ["ILIKE", "ilike"], "lib.word ILIKE 'ADA%'", [3, 4]),
        _f("ilike|escaped-underscore", ["ILIKE"], "lib.code ILIKE 'A\\_%'", [3]),
    ]


def _regex_cases() -> list[Case]:
    return [
        _f("regexp_like|partial", ["regexp_like"], "regexp_like(lib.code, '[0-9]{3}')", [1]),
        _f("regexp_like|case-sensitive", ["regexp_like"], "regexp_like(lib.word, '^paid$')", [1]),
        _f("regexp_like|flag-i", ["regexp_like"], "regexp_like(lib.word, '^paid$', 'i')", [1, 2]),
        _f("op|tilde", ["~"], "lib.word ~ '^ad'", [3, 8]),
        _f("op|tilde-star", ["~*"], "lib.word ~* '^ad'", [3, 4, 8, 9]),
        _f("op|not-tilde", ["!~"], "lib.word !~ '^ad'", [1, 2, 4, 6, 7, 9, 10]),
        _f("op|not-tilde-star", ["!~*"], "lib.word !~* '^ad'", [1, 2, 6, 7, 10]),
        _f("regex|dot-newline", ["regexp_like"], "regexp_like(lib.notes, 'paid.*late')", [1, 4]),
        _f("regex|dollar-true-end", ["regexp_like"], "regexp_like(lib.code, '^ab$|^a1$')", [7]),
        _f("regex|dollar-isolated", ["regexp_like"], "regexp_like(lib.code, '^ab$')", []),
        _f("regex|dollar-before-newline-escape", ["regexp_like"], "regexp_like(lib.code, '^ab\\n?$')", [9]),
        _f("regex|caret-string-start", ["regexp_like"], "regexp_like(lib.notes, '^late|^line')", [2, 8]),
        _f("regex|flag-i-trailing-newline", ["regexp_like"], "regexp_like(lib.code, '^AB$|^A1$', 'i')", [7]),
        _f("regex|newline-escape", ["regexp_like"], "regexp_like(lib.code, '^ab\\n$')", [9]),
        _f("regex|ascii-digit", ["regexp_like"], "regexp_like(lib.word, '^\\d+$')", [6]),
        _f("regex|digit-in-brackets", ["regexp_like"], "regexp_like(lib.code, '^[\\d_]+$')", [10]),
        _f("regex|ascii-word", ["regexp_like"], "regexp_like(lib.s, '^\\w+$')", [1, 8, 9]),
        _f("regex|space-class", ["regexp_like"], "regexp_like(lib.notes, 'paid\\slate')", [1, 4]),
        _f("regex|escaped-metachar", ["regexp_like"], "regexp_like(lib.tag, '\\(555\\)')", [1]),
        _f("regex|escaped-star", ["regexp_like"], "regexp_like(lib.code, 'a\\*\\?')", [8]),
        _f("regex|escaped-bracket", ["regexp_like"], "regexp_like(lib.code, '\\[ab\\]')", [6]),
        _f("regex|bounded-repeat", ["regexp_like"], "regexp_like(lib.code, '^[a-z]{1,2}[0-9]{2,}$')", [1, 2]),
        _f("regex|variable-pattern", ["regexp_like"], "regexp_like(lib.s, {p})", [9], variables={"p": "^a.c$"}),
        _v("regexp_extract|group", ["regexp_extract"], "regexp_extract(lib.tag, '@(.+)$', 1)", only({3: "x.org"})),
        _v("regexp_extract|second-group", ["regexp_extract"], "regexp_extract(lib.code, '([a-z])([a-z]+)', 2)",
           only({1: "b", 2: "b", 4: "bc", 6: "b", 9: "b"})),
        _v("regexp_extract|whole", ["regexp_extract"], "regexp_extract(lib.code, '[a-z]+')",
           only({1: "ab", 2: "ab", 3: "a", 4: "abc", 6: "ab", 7: "a", 8: "a", 9: "ab"})),
        _v("regexp_extract|non-participating-group", ["regexp_extract"], "regexp_extract(lib.code, '(x)?b', 1)",
           only({1: "", 2: "", 4: "", 6: "", 9: ""})),
        _v("regexp_extract|negated-digit", ["regexp_extract"], "regexp_extract(lib.word, '\\D+')",
           only({1: "paid", 2: "PAID", 3: "ada", 4: "Ada", 7: "١٢٣", 8: "admin", 9: "Adele", 10: "c:\\x"})),
        _v("regexp_extract|first-line", ["regexp_extract"], "regexp_extract(lib.notes, '^[^\\n]*')",
           only({1: "paid", 2: "line1", 3: "nothing", 4: "paid late", 6: "Paid Later", 7: "x", 8: "late paid",
                 9: "a", 10: ""})),
        _v("regexp_replace|every-match", ["regexp_replace"], "regexp_replace(lib.tag, '[^0-9]', '')",
           every(lambda r: None if r["tag"] is None else "".join(ch for ch in r["tag"] if ch in "0123456789"))),
        _v("regexp_replace|groups", ["regexp_replace"], "regexp_replace(lib.s, '(\\w+) (\\w+)', '\\2, \\1')",
           every(lambda r: "Lovelace, Ada" if r["s"] == "Ada Lovelace" else r["s"])),
        _v("regexp_replace|literal-dollar-amp", ["regexp_replace"], "regexp_replace(lib.tag, 'USD', '$ & co')",
           every(lambda r: None if r["tag"] is None else r["tag"].replace("USD", "$ & co"))),
        _v("regexp_replace|flag-i", ["regexp_replace"], "regexp_replace(lib.word, 'a', 'X', 'i')",
           every(lambda r: None if r["word"] is None else r["word"].replace("a", "X").replace("A", "X"))),
        _v("regexp_replace|backslash", ["regexp_replace"], "regexp_replace(lib.word, ':', '\\\\')",
           every(lambda r: None if r["word"] is None else r["word"].replace(":", "\\"))),
        _v("regexp_replace|nine-groups", ["regexp_replace"],
           "regexp_replace(lib.s, '^(A)(B)(C)(D)(E)(x)?(x)?(x)?(x)?$', '\\9\\8\\7\\6\\5\\4\\3\\2\\1')",
           every(lambda r: "EDCBA" if r["s"] == "ABCDE" else r["s"])),
        _v("regexp_replace|empty-group", ["regexp_replace"], "regexp_replace(lib.code, '(x)?b', '[\\1]')",
           every(lambda r: None if r["code"] is None else r["code"].replace("b", "[]"))),
    ]


def _json_cases() -> list[Case]:
    ab = {1: "x", 9: NumText(value=1), 10: NumText(value=2.5)}
    flags = {1: "true", 9: "false"}
    return [
        _v("json_value|scalars-missing-nonscalars", ["json_value"], "json_value(lib.payload, '$.a.b')", only(ab)),
        _v("json_value|boolean-text", ["json_value"], "json_value(lib.payload, '$.ok')", only(flags)),
        _v("json_value|index-and-quoted-key", ["json_value"], "json_value(lib.payload, '$.items[1].\"unit price\"')",
           only({7: "9.5"})),
        _v("json_value|returning-int", ["json_value", "RETURNING"], "json_value(lib.payload, '$.qty' RETURNING INT)",
           only({1: 2, 2: 3})),
        _v("json_value|returning-int-zero", ["RETURNING"], "json_value(lib.payload, '$.n' RETURNING INT)",
           only({1: 0, 9: 12, 10: 7})),
        _v("json_value|returning-boolean", ["RETURNING"], "json_value(lib.payload, '$.f' RETURNING BOOLEAN)",
           only({1: False, 9: True})),
        _v("json_value|returning-double", ["RETURNING"], "json_value(lib.payload, '$.a.b' RETURNING DOUBLE)",
           only({9: 1.0, 10: 2.5})),
        _v("json_value|returning-date", ["RETURNING"], "json_value(lib.payload, '$.d' RETURNING DATE)",
           only({10: date(2024, 2, 29)})),
        _v("json_value|returning-timestamp", ["RETURNING"], "json_value(lib.payload, '$.t' RETURNING TIMESTAMP)",
           only({10: datetime(2024, 2, 29, 10, 0)})),
        _v("json_value|returning-text", ["RETURNING"], "json_value(lib.payload, '$.ok' RETURNING TEXT)", only(flags)),
        _v("json_value|boolean-to-int-is-null", ["RETURNING"], "json_value(lib.payload, '$.ok' RETURNING INT)", only({})),
        _v("json_value|object-to-int-is-null", ["RETURNING"], "json_value(lib.payload, '$.a' RETURNING INT)", only({})),
        _v("arrow|postgres-chain", ["->", "->>"], "lib.payload -> 'a' -> 0 ->> 'b'", only({7: "x"})),
        _v("arrow|mysql-path", ["->>"], "lib.payload ->> '$.a.b'", only(ab)),
        _v("arrow|key", ["->>"], "lib.payload ->> 'ok'", only(flags)),
        _v("arrow|precedence", ["->>", "||"], "lib.payload ->> 'ok' || '!'", only({1: "true!", 9: "false!"})),
        _v("json_extract|object-is-null", ["json_extract"], "json_extract(lib.payload, '$.a')", only({})),
        _v("json_extract|scalar", ["json_extract"], "json_extract(lib.payload, '$.ok')", only(flags)),
        _v("json_extract_scalar", ["json_extract_scalar"], "json_extract_scalar(lib.payload, '$.a.b')", only(ab)),
        _v("json_extract_path_text", ["json_extract_path_text"], "json_extract_path_text(lib.payload, 'a', 'b')", only(ab)),
        _v("jsonb_extract_path_text", ["jsonb_extract_path_text"], "jsonb_extract_path_text(lib.payload, 'a', 'b')",
           only(ab)),
    ]


def _txt_keeps(pred: Callable[[float, dict[str, Any]], bool]) -> frozenset[int]:
    """Ids whose ``num_txt`` reads as a number satisfying ``pred``."""
    def at(row: dict[str, Any]) -> bool:
        v = num_text(row["num_txt"])
        return v is not None and pred(v, row)
    return keeps(at)


def _on_txt(fn: Callable[[float, dict[str, Any]], Any]) -> dict[int, Any]:
    def at(row: dict[str, Any]) -> Any:
        v = num_text(row["num_txt"])
        return None if v is None else fn(v, row)
    return every(at)


#: ``json_value(doc, '$.v' RETURNING <type>)`` per row: null, missing, object, array, "x", 0, false,
#: a date string, a timestamp string, 12.
RETURNING_GRID: dict[str, dict[int, Any]] = {
    "INT": {6: 0, 10: 12},
    "DOUBLE": {6: 0.0, 10: 12.0},
    "BOOLEAN": {6: ANY, 7: False, 10: ANY},
    "TEXT": {5: "x", 6: NumText(value=0), 7: "false", 8: "2024-02-29", 9: "2024-02-29 10:00:00",
             10: NumText(value=12)},
    "DATE": {8: date(2024, 2, 29), 9: ANY},
    "TIMESTAMP": {8: ANY, 9: datetime(2024, 2, 29, 10, 0)},
}


def _returning_cases() -> list[Case]:
    return [_v(f"json_value|returning-grid-{target.lower()}", ["RETURNING"],
               f"json_value(lib.doc, '$.v' RETURNING {target})", only(expected))
            for target, expected in RETURNING_GRID.items()]


def _coercion_cases() -> list[Case]:
    return [
        _f("coerce|gt-literal", [">"], "lib.num_txt > 100", _txt_keeps(lambda v, r: v > 100)),
        _f("coerce|eq-column", ["="], "lib.num_txt = lib.qty", _txt_keeps(lambda v, r: r["qty"] is not None and v == r["qty"])),
        _f("coerce|lt-numeric-not-lexicographic", ["<"], "lib.num_txt < 9", _txt_keeps(lambda v, r: v < 9)),
        _f("coerce|le", ["<="], "lib.num_txt <= 10", _txt_keeps(lambda v, r: v <= 10)),
        _f("coerce|ge", [">="], "lib.num_txt >= 99", _txt_keeps(lambda v, r: v >= 99)),
        _f("coerce|ne", ["<>"], "lib.num_txt <> 1", _txt_keeps(lambda v, r: v != 1)),
        _f("coerce|in", ["IN"], "lib.num_txt IN (1, 2)", _txt_keeps(lambda v, r: v in (1.0, 2.0))),
        _f("coerce|between", ["BETWEEN"], "lib.num_txt BETWEEN 1 AND 10", _txt_keeps(lambda v, r: 1 <= v <= 10)),
        _f("coerce|is-distinct-from", ["IS DISTINCT FROM"], "lib.num_txt IS DISTINCT FROM 99",
           keeps(lambda r: num_text(r["num_txt"]) != 99)),
        _f("coerce|literal-text", [">"], "lib.qty > '1'", keeps(lambda r: r["qty"] is not None and r["qty"] > 1)),
        _v("coerce|times", ["*"], "lib.num_txt * 2", _on_txt(lambda v, r: v * 2)),
        _v("coerce|plus-column", ["+"], "lib.num_txt + lib.qty", _on_txt(lambda v, r: None if r["qty"] is None else v + r["qty"])),
        _v("coerce|minus", ["-"], "lib.num_txt - 1", _on_txt(lambda v, r: v - 1)),
        _v("coerce|divide", ["/"], "lib.num_txt / 2", _on_txt(lambda v, r: v / 2)),
        _v("coerce|modulo", ["%"], "lib.num_txt % 7", _on_txt(lambda v, r: math.fmod(v, 7))),
        _f("coerce|exact-bigint", ["="], "TRY_CAST(lib.big AS BIGINT) = 12345678901234567", [1]),
        _f("coerce|exact-bigint-off-by-one", ["="], "TRY_CAST(lib.big AS BIGINT) = 12345678901234568", []),
        _v("coerce|boolean-stays-numeric", ["*"], "(lib.qty > 1) * 2",
           every(lambda r: None if r["qty"] is None else 2 * int(r["qty"] > 1))),
        _v("coerce|greatest", ["greatest"], "greatest(lib.num_txt, 5)",
           every(lambda r: greatest_of(num_text(r["num_txt"]), 5))),
        _v("coerce|least", ["least"], "least(lib.num_txt, 5)", every(lambda r: least_of(num_text(r["num_txt"]), 5))),
    ]


def _numeric_semantics_cases() -> list[Case]:
    """True division of INT operands; ``round`` ties away from zero on DECIMAL and DOUBLE, one argument and negative digits included."""
    return [
        _v("divide|int-operands", ["/"], "lib.k / 2", only({1: 2.5, 2: -2.5, 3: 2.0})),
        _v("round|decimal-tie-scale-0", ["round"], "round(lib.d, 0)", only({1: 3, 2: -3})),
        _v("round|decimal-tie-scale-2", ["round"], "round(lib.e, 2)", only({1: 0.13, 2: -0.13})),
        _v("round|int-negative-digits", ["round"], "round(lib.h, -2)", only({1: 1300, 2: -1300, 3: 1200})),
        _v("round|decimal-negative-digits", ["round"], "round(lib.g, -1)", only({1: 1230})),
        _v("round|double-ties-scale-0", ["round"], "round(lib.fh, 0)", only({1: 3, 2: -3, 3: 0, 4: 2})),
        _v("round|double-ties-scale-2", ["round"], "round(lib.fe, 2)", only({1: 0.13, 2: -0.13})),
        _v("round|int-quotient-tie", ["round", "/"], "round(lib.h / 100, 0)", only({1: 13, 2: -13, 3: 12})),
        _v("round|decimal-quotient-tie", ["round", "/"], "round(lib.d * 500 / 100, 0)", only({1: 13, 2: -13})),
        _v("round|one-argument-double", ["round"], "round(lib.fh)", only({1: 3, 2: -3, 3: 0, 4: 2})),
        _v("round|one-argument-int", ["round"], "round(lib.i)", every(lambda r: r["i"])),
        _v("round|double-near-max", ["round"], "round(lib.fh * 1E307, 2)",
           every(lambda r: None if r["fh"] is None else r["fh"] * 1e307)),
        _v("round|double-past-every-digit", ["round"], "round(lib.fh, 400)", every(lambda r: r["fh"])),
        _v("round|double-left-of-every-digit", ["round"], "round(lib.fh, -400)",
           every(lambda r: None if r["fh"] is None else 0)),
        _v("round|double-column-digits-left-of-every-digit", ["round"], "round(lib.fh, lib.k - 400)",
           every(lambda r: None if r["fh"] is None or r["k"] is None else 0)),
        _v("round|double-column-digits-far-left", ["round"], "round(lib.fh, lib.k - 300)", only({1: 0, 2: 0, 3: 0})),
        _v("round|double-column-negative-digits-tie", ["round"], "round(lib.fh * 10, lib.k - 6)",
           only({1: 30, 2: 0, 3: 0})),
    ]


@_nulls
def trunc_to(x: float, d: int) -> float:
    """``x`` truncated toward zero to ``d`` fractional digits."""
    scale = Decimal(10) ** -d
    return float((Decimal(str(x)) / scale).to_integral_value(rounding="ROUND_DOWN") * scale)


def _ossie_cases() -> list[Case]:
    x = lambda r: r["x"]  # noqa: E731
    word = lambda r: r["word"]  # noqa: E731
    return [
        _v("zeroifnull|int", ["zeroifnull"], "zeroifnull(lib.a)", every(lambda r: 0 if r["a"] is None else r["a"])),
        _v("zeroifnull|double", ["zeroifnull"], "ZEROIFNULL(lib.x)", every(lambda r: 0.0 if x(r) is None else x(r))),
        _v("nullifzero", ["nullifzero"], "nullifzero(lib.b)", every(lambda r: None if r["b"] in (0, None) else r["b"])),
        _v("radians", ["radians"], "radians(lib.x)", every(lambda r: None if x(r) is None else math.radians(x(r)))),
        _v("degrees", ["degrees"], "degrees(lib.x)", every(lambda r: None if x(r) is None else math.degrees(x(r)))),
        _v("trunc|digits", ["trunc", "/"], "trunc(lib.x / 3, 2)",
           every(lambda r: None if x(r) is None else trunc_to(x(r) / 3, 2))),
        _v("trunc|column-digits", ["trunc"], "trunc(lib.x, lib.n)", every(lambda r: trunc_to(x(r), r["n"]))),
        _v("trunc|decimal-negative-digits", ["trunc"], "trunc(lib.g, -1)", only({1: 1230})),
        _v("trunc|decimal-digits", ["trunc"], "trunc(lib.g, 2)", only({1: 1234.56})),
        _v("trunc|decimal-zero-digits", ["trunc"], "trunc(lib.d, 0)", only({1: 2, 2: -2})),
        _v("truncate", ["truncate"], "TRUNCATE(lib.x, 1)", every(lambda r: trunc_to(x(r), 1))),
        _v("regexp_count|plain", ["regexp_count"], "regexp_count(lib.word, 'a')",
           every(lambda r: None if word(r) is None else word(r).count("a"))),
        _v("regexp_count|flag-i", ["regexp_count"], "REGEXP_COUNT(lib.word, 'a', 'i')",
           every(lambda r: None if word(r) is None else word(r).lower().count("a"))),
        _v("regexp_count|class", ["regexp_count"], "regexp_count(lib.code, '[0-9]')",
           every(lambda r: None if r["code"] is None else sum(ch in "0123456789" for ch in r["code"]))),
        _v("regexp_count|alternation", ["regexp_count"], "regexp_count(lib.word, 'aa|ad')",
           every(lambda r: None if word(r) is None else word(r).count("ad"))),
        _v("if", ["if"], "IF(lib.qty > 1, 'many', 'few')",
           every(lambda r: "many" if r["qty"] is not None and r["qty"] > 1 else "few")),
        _v("nvl", ["nvl"], "NVL(lib.a, -100)", every(lambda r: -100 if r["a"] is None else r["a"])),
        _v("nvl2", ["nvl2"], "NVL2(lib.a, 'y', 'n')", every(lambda r: "n" if r["a"] is None else "y")),
        _v("startswith", ["startswith"], "STARTSWITH(lib.s, 'a/')",
           every(lambda r: None if r["s"] is None else r["s"].startswith("a/"))),
        _v("endswith", ["endswith"], "ENDSWITH(lib.s, 'c')",
           every(lambda r: None if r["s"] is None else r["s"].endswith("c"))),
        _v("charindex", ["charindex"], "CHARINDEX(lib.p, lib.s)", every(lambda r: pg_strpos(r["s"], r["p"]))),
        _v("to_date", ["to_date"], "TO_DATE(json_value(lib.payload, '$.d'))", only({10: date(2024, 2, 29)})),
        _v("to_timestamp", ["to_timestamp"], "TO_TIMESTAMP(json_value(lib.payload, '$.t'))",
           only({10: datetime(2024, 2, 29, 10, 0)})),
        _f("timestamp_ntz", ["TIMESTAMP_NTZ"], "lib.ts >= TIMESTAMP_NTZ '2025-03-01 00:00:00'", [1, 2, 3, 7, 9, 10]),
        _v("dayofweek", ["dayofweek"], "EXTRACT(DAYOFWEEK FROM lib.ts)", _on_ts(lambda t: t.isoweekday())),
        _v("millisecond", ["millisecond"], "date_part('millisecond', lib.ts)", _on_ts(lambda t: t.microsecond // 1000)),
    ]


def library_cases() -> list[Case]:
    return [*_string_cases(), *_math_cases(), *_date_cases(), *_like_cases(), *_regex_cases(),
            *_json_cases(), *_returning_cases(), *_coercion_cases(), *_numeric_semantics_cases(), *_ossie_cases()]


def library_cases_without_empty_text() -> list[Case]:
    """``library_cases()`` with each ``''`` input of ``lib`` read as NULL (Oracle's rows)."""
    stored = {rid: dict(row) for rid, row in ROWS.items()}
    for row in ROWS.values():
        row.update({k: None for k, v in row.items() if v == ""})
    try:
        return library_cases()
    finally:
        for rid, row in stored.items():
            ROWS[rid].update(row)


def required_names() -> frozenset[str]:
    return frozenset(SCALAR_SPECS) | NEW_FUNCTIONS | SPELLINGS | OPERATORS | OSSIE_FUNCTIONS | OSSIE_SPELLINGS


# --------------------------------------------------------------------------- #
# Assertions
# --------------------------------------------------------------------------- #
def assert_cell(actual: Any, expected: Any, *, where: str, empty_is_null: bool = False) -> None:
    """``empty_is_null``: an expected ``''`` is NULL (Oracle has no empty string)."""
    if isinstance(expected, Unspecified):
        return
    if empty_is_null and expected == "":
        expected = None
    if expected is None:
        assert actual is None, f"{where}: expected NULL, got {actual!r}"
        return
    assert actual is not None, f"{where}: expected {expected!r}, got NULL"
    if isinstance(expected, NumText):
        assert isinstance(actual, str), f"{where}: expected TEXT, got {actual!r}"
        assert float(actual) == expected.value, f"{where}: expected {expected.value}, got {actual!r}"
    elif isinstance(expected, bool):
        assert actual in (True, False, 0, 1), f"{where}: expected a boolean, got {actual!r}"
        assert bool(actual) is expected, f"{where}: expected {expected}, got {actual!r}"
    elif isinstance(expected, (date, datetime)):
        got = as_temporal(actual)
        got_day = got.date() if isinstance(got, datetime) and not isinstance(expected, datetime) else got
        assert got_day == expected, f"{where}: expected {expected}, got {actual!r}"
    elif isinstance(expected, str):
        assert actual == expected, f"{where}: expected {expected!r}, got {actual!r}"
    elif isinstance(expected, int):
        assert not isinstance(actual, (str, bool)), f"{where}: expected a number, got {actual!r}"
        assert Decimal(str(actual)) == Decimal(expected), f"{where}: expected {expected}, got {actual!r}"
    else:
        assert not isinstance(actual, (str, bool)), f"{where}: expected a number, got {actual!r}"
        assert math.isclose(float(actual), float(expected), rel_tol=1e-9, abs_tol=1e-12), (
            f"{where}: expected {expected}, got {actual!r}")


def assert_case(data: list[dict[str, Any]], case: Case, *, empty_is_null: bool = False) -> None:
    if case.keeps is not None:
        got = {int(r[f"{case.dataset}.id"]) for r in data}
        assert got == set(case.keeps), f"{case.case_id}: kept {sorted(got)}, expected {sorted(case.keeps)}"
        return
    assert case.values is not None
    got = {int(r[f"{case.dataset}.id"]): r["v"] for r in data}
    assert set(got) == set(case.values), f"{case.case_id}: row ids {sorted(got)}"
    for rid, expected in case.values.items():
        assert_cell(got[rid], expected, where=f"{case.case_id} id={rid}", empty_is_null=empty_is_null)


def lib_query(*dims: Any, **kw: Any) -> SlayerQuery:
    """A row-level ``lib`` query: ``id`` plus ``dims`` (an expression string becomes the ``v`` dimension)."""
    dimensions: list[Any] = ["lib.id"] + [{"field": d, "alias": "v"} if isinstance(d, str) else d for d in dims]
    return SlayerQuery.model_validate({"population": "lib", "distinct_dimension_values": False,
                                       "dimensions": dimensions, **kw})


async def emit_lib(query: SlayerQuery, *, dialect: str, datasets: Optional[list[SlayerDataset]] = None) -> str:
    """Dry-run SQL for a ``lib`` query on ``dialect`` (asserts it parses there)."""
    return await emit(query, dialect=dialect, datasets=datasets or [lib_dataset()])


def lib_values(resp: SlayerResponse, name: str = "v") -> dict[int, Any]:
    return {int(r["lib.id"]): r[name] for r in resp.data}


def lib_ids(resp: SlayerResponse) -> set[int]:
    return {int(r["lib.id"]) for r in resp.data}


def patch_profile(monkeypatch: Any, *, version: Optional[tuple[int, ...]] = None, fail: bool = False) -> list[int]:
    """Stub the server-profile probe; the returned list records each probe."""
    calls: list[int] = []

    async def fake(_self: Any) -> ServerProfile:
        if not harvesting_now():
            calls.append(1)
        if fail:
            raise ConnectionError("probe failed")
        return ServerProfile(version=version)

    monkeypatch.setattr(SlayerSQLClient, "server_profile", fake)
    return calls


async def run_case(engine: SlayerQueryEngine, case: Case, *, empty_is_null: bool = False) -> None:
    resp = await engine.execute(case.query())
    try:
        assert_case(resp.data, case, empty_is_null=empty_is_null)
    except AssertionError as exc:
        raise AssertionError(f"{exc}\nSQL:\n{resp.sql}") from None


# --------------------------------------------------------------------------- #
# Seeding
# --------------------------------------------------------------------------- #
@contextlib.asynccontextmanager
async def lib_engine(backend: str, *, datasets: Optional[list[SlayerDataset]] = None) -> AsyncGenerator[SlayerQueryEngine]:
    async with seeded_exec_engine(
        dialect=backend, seed=lambda p: seed_backend(backend, p, [LIB]), datasets=datasets or [lib_dataset()],
    ) as (engine, _db):
        yield engine


_SERVER_DECIMAL = {
    "postgres": "NUMERIC(10,3)", "mysql": "DECIMAL(10,3)", "clickhouse": "Nullable(Decimal(10,3))",
    "tsql": "DECIMAL(10,3)", "trino": "DECIMAL(10,3)", "presto": "DECIMAL(10,3)", "snowflake": "NUMBER(10,3)",
    "bigquery": "NUMERIC", "duckdb": "DECIMAL(10,3)",
    "spark": "DECIMAL(10,3)", "redshift": "NUMERIC(10,3)", "oracle": "NUMBER(10,3)",
}
SERVER_LIB_TYPES: dict[str, dict[str, str]] = {
    dialect: {**types, "DECIMAL": _SERVER_DECIMAL[dialect]}
    for dialect, types in {
        **SERVER_TYPES,
        "postgres": {**SERVER_TYPES["postgres"], "TIMESTAMP": "TIMESTAMP"},
        "mysql": {**SERVER_TYPES["mysql"], "TIMESTAMP": "DATETIME"},
        "snowflake": {"INT": "NUMBER(38,0)", "DOUBLE": "FLOAT", "TEXT": "TEXT", "TIMESTAMP": "TIMESTAMP_NTZ"},
        "bigquery": {"INT": "INT64", "DOUBLE": "FLOAT64", "TEXT": "STRING", "TIMESTAMP": "DATETIME"},
    }.items()
}
_TEMPORAL_PREFIX = {"trino": "TIMESTAMP", "presto": "TIMESTAMP", "bigquery": "DATETIME", "spark": "TIMESTAMP_NTZ",
                    "oracle": "TIMESTAMP"}
_SUFFIX = {"clickhouse": " ENGINE = MergeTree ORDER BY tuple()", "spark": SPARK_TABLE}


def server_literal(value: Any, *, kind: str, dialect: str) -> str:
    """``value`` as a SQL literal on ``dialect`` (backslash-escaping engines and N'' strings handled)."""
    if value is None:
        return "NULL"
    if isinstance(value, (int, float)):
        return repr(value)
    text = str(value)
    if dialect in ("mysql", "clickhouse", "snowflake", "bigquery", "spark", "redshift"):
        text = text.replace("\\", "\\\\")
    if dialect in ("bigquery", "spark"):
        text = text.replace("'", "\\'").replace("\n", "\\n")
    else:
        text = text.replace("'", "''")
    if kind == "TIMESTAMP" and dialect in _TEMPORAL_PREFIX:
        return f"{_TEMPORAL_PREFIX[dialect]} '{text}'"
    return f"N'{text}'" if dialect == "tsql" else f"'{text}'"


def server_table_statements(table: TableSpec, *, dialect: str, prefix: str = "") -> list[str]:
    """CREATE + one multi-row INSERT for ``table`` on a server ``dialect`` (``prefix`` qualifies the name)."""
    types = SERVER_LIB_TYPES[dialect]
    # Redshift reserves ``tag``: quoted, a lower-case name is the same column.
    quote = '"' if dialect == "redshift" else ""
    cols = ", ".join(f"{quote}{c}{quote} {types[k]}" for c, k in table.columns)
    kinds = [k for _, k in table.columns]
    rows = [
        "(" + ", ".join(server_literal(v, kind=k, dialect=dialect) for v, k in zip(row, kinds)) + ")"
        for row in table.rows
    ]
    name = f"{prefix}{table.name}"
    return [f"CREATE TABLE {name} ({cols}){_SUFFIX.get(dialect, '')}", insert_rows(name, rows, dialect=dialect)]


# --------------------------------------------------------------------------- #
# Native JSON columns (ingested, then read with json_value)
# --------------------------------------------------------------------------- #
DOCS_ROWS: list[tuple[int, Optional[str]]] = [
    (1, '{"a": 1, "s": "x"}'), (2, '{"a": "2", "s": null}'), (3, '{"a": "x", "s": {"t": 1}}'),
    (4, "{}"), (5, None),
]
DOCS_S = {1: "x", 2: None, 3: None, 4: None, 5: None}
DOCS_A_INT = {1: 1, 2: 2, 3: None, 4: None, 5: None}


async def check_native_json(engine: SlayerQueryEngine, *, dataset: str = "docs", field: str = "payload") -> None:
    """``json_value`` over an ingested native-JSON column: TEXT and ``RETURNING INT`` reads."""
    for expr, expected in (
        (f"json_value({dataset}.{field}, '$.s')", DOCS_S),
        (f"json_value({dataset}.{field}, '$.a' RETURNING INT)", DOCS_A_INT),
        (f"{dataset}.{field} ->> 's'", DOCS_S),
    ):
        resp = await engine.execute(SlayerQuery.model_validate({
            "population": dataset, "distinct_dimension_values": False,
            "dimensions": [f"{dataset}.id", {"field": expr, "alias": "v"}],
        }))
        got = {int(r[f"{dataset}.id"]): r["v"] for r in resp.data}
        assert set(got) == set(expected), (expr, resp.sql)
        for rid, value in expected.items():
            assert_cell(got[rid], value, where=f"{expr} id={rid}")


REGEX_NAMES = frozenset({"regexp_like", "regexp_extract", "regexp_replace", "regexp_count", "~", "~*", "!~", "!~*"})


async def check_library(engine: SlayerQueryEngine, *, gated: frozenset[str] = frozenset(),
                        refusal: str = "", cases: Optional[list[Case]] = None, empty_is_null: bool = False) -> None:
    """Every case (default: ``library_cases()``) on a live engine; a case covering a ``gated`` name must be
    refused naming ``refusal``. ``empty_is_null`` (Oracle): ``''`` inputs read as NULL, an expected ``''`` is NULL.

    Failures are collected so one run reports them all.
    """
    failures: list[str] = []
    if cases is None:
        cases = library_cases_without_empty_text() if empty_is_null else library_cases()
    for case in cases:
        try:
            if gated & set(case.covers):
                problem = await _refusal_problem(engine, case, refusal=refusal)
            else:
                await run_case(engine, case, empty_is_null=empty_is_null)
                problem = None
        except Exception as exc:  # noqa: BLE001 — report every failing case, not the first
            problem = f"{type(exc).__name__}: {exc}"
        if problem:
            failures.append(f"{case.case_id}: {problem}")
    assert not failures, "\n\n".join(failures)


async def _refusal_problem(engine: SlayerQueryEngine, case: Case, *, refusal: str) -> str | None:
    try:
        await engine.execute(case.query())
    except SlayerError as exc:
        return None if refusal in str(exc) else f"refusal without {refusal!r}: {exc}"
    return f"expected a plan-time refusal naming {refusal}"


# --------------------------------------------------------------------------- #
# List columns: the ``contractors`` table and its list-function cases
# --------------------------------------------------------------------------- #
LIST_FUNCTIONS = frozenset({"contains", "contains_any", "contains_all", "length"})
NATIVE_LIST_DIALECTS = ("postgres", "duckdb", "clickhouse", "trino", "presto", "snowflake", "bigquery", "redshift",
                        "spark")
#: Dialects without native lists → the database name their refusal carries.
NO_LIST_DATABASES = {"sqlite": "SQLite", "mysql": "MySQL", "mariadb": "MariaDB", "tsql": "SQL Server",
                     "oracle": "Oracle"}

#: ``(name, kind)``; ``T[]`` is a list of ``T``.
CONTRACTOR_COLUMNS: tuple[tuple[str, str], ...] = (
    ("id", "INT"), ("name", "TEXT"), ("team", "TEXT"), ("rate", "INT"), ("city", "TEXT"), ("pick", "TEXT"),
    ("skills", "TEXT[]"), ("required", "TEXT[]"), ("scores", "INT[]"), ("codes", "TEXT[]"),
)
CONTRACTORS: tuple[dict[str, Any], ...] = (
    {"id": 1, "name": "Ann", "team": "A", "rate": 10, "city": "Oslo", "pick": "sql",
     "skills": ["go", "sql", "go"], "required": ["rust", "sql"], "scores": [3, 9], "codes": ["3", "x"]},
    {"id": 2, "name": "Bob", "team": "A", "rate": 20, "city": None, "pick": None,
     "skills": ["sql", None], "required": ["go"], "scores": [1], "codes": ["1", "4"]},
    {"id": 3, "name": "Cid", "team": "B", "rate": 30, "city": "Rome", "pick": "go",
     "skills": [], "required": [], "scores": [], "codes": []},
    {"id": 4, "name": "Dee", "team": "B", "rate": 40, "city": "Oslo", "pick": "go",
     "skills": None, "required": ["go"], "scores": None, "codes": ["2"]},
    {"id": 5, "name": "Eve", "team": "B", "rate": 50, "city": "Oslo", "pick": "rust",
     "skills": ["go"], "required": None, "scores": [5, None], "codes": ["6", None]},
)
LIST_COLUMNS = tuple(c for c, k in CONTRACTOR_COLUMNS if k.endswith("[]"))


def is_list_construct(case: Case) -> bool:
    """A list function applied to a list (``IS NULL`` and the TEXT meanings are not list constructs)."""
    return bool(LIST_FUNCTIONS & set(case.covers)) and any(c in case.expr for c in LIST_COLUMNS)


class ListStorage(BaseModel):
    """What a backend can store: some keep a NULL list as ``[]``, some keep no NULL element."""

    model_config = ConfigDict(frozen=True)
    null_list_is_empty: bool = False
    drops_null_elements: bool = False


LIST_STORAGE: dict[str, ListStorage] = {
    "bigquery": ListStorage(null_list_is_empty=True, drops_null_elements=True),
    "clickhouse": ListStorage(null_list_is_empty=True),
    "snowflake": ListStorage(drops_null_elements=True),
}


def stored_contractors(storage: ListStorage = ListStorage()) -> list[dict[str, Any]]:
    """``CONTRACTORS`` as ``storage`` holds them."""
    def store(value: Optional[list[Any]]) -> Optional[list[Any]]:
        if value is None:
            return [] if storage.null_list_is_empty else None
        return [e for e in value if e is not None] if storage.drops_null_elements else list(value)
    return [{k: store(v) if k in LIST_COLUMNS else v for k, v in row.items()} for row in CONTRACTORS]


def contractors_dataset(*, data_source: str = "test", sql_table: str = "contractors", keyed: bool = True) -> SlayerDataset:
    scalars = {"INT": DataType.INTEGER, "TEXT": DataType.STRING}
    columns = [
        DatasetField(name=c, datatype=DataType.ARRAY, element_type=scalars[k[:-2]]) if k.endswith("[]")
        else DatasetField(name=c, datatype=scalars[k])
        for c, k in CONTRACTOR_COLUMNS
    ]
    return SlayerDataset(name="contractors", source=sql_table, data_source=data_source, fields=columns,
                         primary_key=["id"] if keyed else [])


# The list functions' meaning: a list's elements are its non-NULL elements.
def elements(value: list[Any]) -> list[Any]:
    return [e for e in value if e is not None]


def list_contains(value: Optional[list[Any]], x: Any) -> Optional[bool]:
    return None if value is None or x is None else x in elements(value)


def list_contains_any(value: Optional[list[Any]], other: Optional[list[Any]]) -> Optional[bool]:
    if value is None or other is None:
        return None
    return bool(set(elements(value)) & set(elements(other)))


def list_contains_all(value: Optional[list[Any]], other: Optional[list[Any]]) -> Optional[bool]:
    if value is None or other is None:
        return None
    return set(elements(other)) <= set(elements(value))


def list_length(value: Optional[list[Any]]) -> Optional[int]:
    return None if value is None else len(set(elements(value)))


def as_numbers(value: Optional[list[Any]]) -> Optional[list[Any]]:
    """A TEXT list read as numbers: an element that is not a number is not an element."""
    def number(text: str) -> Optional[Decimal]:
        with contextlib.suppress(InvalidOperation):
            return Decimal(text)
        return None
    return None if value is None else [n for e in elements(value) if (n := number(e)) is not None]


def list_cases(storage: ListStorage = ListStorage()) -> list[Case]:
    """The list-function cases over ``contractors`` as ``storage`` holds it."""
    rows = {r["id"]: r for r in stored_contractors(storage)}

    def v(case_id: str, covers: Iterable[str], expr: str, fn: Callable[[dict[str, Any]], Any], **kw: Any) -> Case:
        return Case(dataset="contractors", case_id=f"list|{case_id}", covers=tuple(covers), expr=expr,
                    values={rid: fn(r) for rid, r in rows.items()}, **kw)

    def f(case_id: str, covers: Iterable[str], expr: str, fn: Callable[[dict[str, Any]], Any], **kw: Any) -> Case:
        return Case(dataset="contractors", case_id=f"list|{case_id}", covers=tuple(covers), expr=expr,
                    keeps=frozenset(rid for rid, r in rows.items() if fn(r) is True), **kw)

    def length_plus_one(r: dict[str, Any]) -> Optional[int]:
        n = list_length(r["skills"])
        return None if n is None else n + 1

    return [
        v("contains", ["contains"], "contains(contractors.skills, 'go')", lambda r: list_contains(r["skills"], "go")),
        v("contains-column-value", ["contains"], "contains(contractors.skills, contractors.pick)",
          lambda r: list_contains(r["skills"], r["pick"])),
        v("contains-numbers", ["contains"], "contains(contractors.scores, 9)", lambda r: list_contains(r["scores"], 9)),
        v("contains-text-literal-on-numbers", ["contains"], "contains(contractors.scores, '5')",
          lambda r: list_contains(r["scores"], 5)),
        f("contains-filter", ["contains"], "contains(contractors.skills, 'go')", lambda r: list_contains(r["skills"], "go")),
        f("not-contains", ["contains"], "NOT contains(contractors.skills, 'go')",
          lambda r: list_contains(r["skills"], "go") is False),
        f("contains-text-unchanged", ["contains"], "contains(contractors.team, 'A')", lambda r: "A" in r["team"]),
        v("contains_any", ["contains_any"], "contains_any(contractors.skills, ['go', 'sql'])",
          lambda r: list_contains_any(r["skills"], ["go", "sql"])),
        v("contains_any-numbers", ["contains_any"], "contains_any(contractors.scores, [1, 9])",
          lambda r: list_contains_any(r["scores"], [1, 9])),
        v("contains_any-list-column", ["contains_any"], "contains_any(contractors.skills, contractors.required)",
          lambda r: list_contains_any(r["skills"], r["required"])),
        v("contains_any-mixed-numbers", ["contains_any"], "contains_any(contractors.scores, [2.5, 9])",
          lambda r: list_contains_any(r["scores"], [Decimal("2.5"), 9])),
        v("contains_any-text-list-on-numbers", ["contains_any"], "contains_any(contractors.scores, contractors.codes)",
          lambda r: list_contains_any(r["scores"], as_numbers(r["codes"]))),
        v("contains_any-empty", ["contains_any"], "contains_any(contractors.skills, [])",
          lambda r: list_contains_any(r["skills"], [])),
        f("contains_any-variable", ["contains_any"], "contains_any(contractors.skills, {wanted})",
          lambda r: list_contains_any(r["skills"], ["rust", "go"]), variables={"wanted": ["rust", "go"]}),
        f("contains_any-empty-variable", ["contains_any"], "contains_any(contractors.skills, {wanted})",
          lambda r: list_contains_any(r["skills"], []), variables={"wanted": []}),
        v("contains_all", ["contains_all"], "contains_all(contractors.skills, ['go', 'sql'])",
          lambda r: list_contains_all(r["skills"], ["go", "sql"])),
        v("contains_all-null-element", ["contains_all"], "contains_all(contractors.skills, ['sql'])",
          lambda r: list_contains_all(r["skills"], ["sql"])),
        v("contains_all-list-column", ["contains_all"], "contains_all(contractors.skills, contractors.required)",
          lambda r: list_contains_all(r["skills"], r["required"])),
        v("contains_all-mixed-numbers", ["contains_all"], "contains_all(contractors.scores, [3, 2.5])",
          lambda r: list_contains_all(r["scores"], [3, Decimal("2.5")])),
        v("contains_all-text-list-on-numbers", ["contains_all"], "contains_all(contractors.scores, contractors.codes)",
          lambda r: list_contains_all(r["scores"], as_numbers(r["codes"]))),
        v("contains_all-empty", ["contains_all"], "contains_all(contractors.skills, [])",
          lambda r: list_contains_all(r["skills"], [])),
        f("contains_all-variable", ["contains_all"], "contains_all(contractors.skills, {wanted})",
          lambda r: list_contains_all(r["skills"], ["go", "sql"]), variables={"wanted": ["go", "sql"]}),
        f("contains_all-empty-variable", ["contains_all"], "contains_all(contractors.skills, {wanted})",
          lambda r: list_contains_all(r["skills"], []), variables={"wanted": []}),
        v("length", ["length"], "length(contractors.skills)", lambda r: list_length(r["skills"])),
        v("length-null-elements", ["length"], "length(contractors.scores)", lambda r: list_length(r["scores"])),
        v("length-arithmetic", ["length", "+"], "length(contractors.skills) + 1", length_plus_one),
        v("length-text-unchanged", ["length"], "length(contractors.name)", lambda r: len(r["name"])),
        f("is-null", ["IS NULL"], "contractors.skills IS NULL", lambda r: r["skills"] is None),
        f("is-not-null", ["IS NULL"], "contractors.skills IS NOT NULL", lambda r: r["skills"] is not None),
    ]


def seed_contractors(backend: str, db_path: str, *, extra: Iterable[str] = ()) -> None:
    """``contractors`` on an in-process backend (SQLite holds lists as JSON text), then the ``extra`` statements."""
    names = ", ".join(c for c, _ in CONTRACTOR_COLUMNS)
    marks = ", ".join("?" for _ in CONTRACTOR_COLUMNS)
    if backend == "sqlite":
        cols = ", ".join(f"{c} {'INTEGER' if k == 'INT' else 'TEXT'}" for c, k in CONTRACTOR_COLUMNS)
        rows = [tuple(json.dumps(r[c]) if c in LIST_COLUMNS and r[c] is not None else r[c] for c, _ in
                      CONTRACTOR_COLUMNS) for r in CONTRACTORS]
        with transaction(db_path) as con:
            con.execute(f"CREATE TABLE contractors ({cols})")
            con.executemany(f"INSERT INTO contractors ({names}) VALUES ({marks})", rows)
            for stmt in extra:
                con.execute(stmt)
        return
    duckdb = pytest.importorskip("duckdb")
    types = {"INT": "INTEGER", "TEXT": "VARCHAR", "TEXT[]": "VARCHAR[]", "INT[]": "INTEGER[]"}
    cols = ", ".join(f"{c} {types[k]}" for c, k in CONTRACTOR_COLUMNS)
    with contextlib.closing(duckdb.connect(db_path)) as con:
        con.execute(f"CREATE TABLE contractors ({cols})")
        con.executemany(f"INSERT INTO contractors ({names}) VALUES ({marks})",
                        [tuple(r[c] for c, _ in CONTRACTOR_COLUMNS) for r in CONTRACTORS])
        for stmt in extra:
            con.execute(stmt)


@contextlib.asynccontextmanager
async def contractors_engine(backend: str = "duckdb", *, datasets: Optional[list[SlayerDataset]] = None,
                             extra: Iterable[str] = ()) -> AsyncGenerator[SlayerQueryEngine]:
    async with seeded_exec_engine(
        dialect=backend, seed=lambda p: seed_contractors(backend, p, extra=extra),
        datasets=datasets or [contractors_dataset()],
    ) as (engine, _db):
        yield engine


async def emit_contractors(query: SlayerQuery, *, dialect: str, datasets: Optional[list[SlayerDataset]] = None) -> str:
    """Dry-run SQL for a ``contractors`` query on ``dialect`` (asserts it parses there)."""
    return await emit(query, dialect=dialect, datasets=datasets or [contractors_dataset()])


_SERVER_LIST_TYPES: dict[str, dict[str, str]] = {
    "postgres": {"INT": "INTEGER", "TEXT": "TEXT", "TEXT[]": "TEXT[]", "INT[]": "INTEGER[]"},
    "trino": {"INT": "INTEGER", "TEXT": "VARCHAR", "TEXT[]": "ARRAY(VARCHAR)", "INT[]": "ARRAY(INTEGER)"},
    "presto": {"INT": "INTEGER", "TEXT": "VARCHAR", "TEXT[]": "ARRAY(VARCHAR)", "INT[]": "ARRAY(INTEGER)"},
    "clickhouse": {"INT": "Int32", "TEXT": "Nullable(String)", "TEXT[]": "Array(Nullable(String))",
                   "INT[]": "Array(Nullable(Int32))"},
    "bigquery": {"INT": "INT64", "TEXT": "STRING", "TEXT[]": "ARRAY<STRING>", "INT[]": "ARRAY<INT64>"},
    "spark": {"INT": "INT", "TEXT": "STRING", "TEXT[]": "ARRAY<STRING>", "INT[]": "ARRAY<INT>"},
    # Untyped ARRAY: the element type is inferred at ingest.
    "snowflake": {"INT": "NUMBER(38,0)", "TEXT": "TEXT", "TEXT[]": "ARRAY", "INT[]": "ARRAY"},
    "duckdb": {"INT": "INTEGER", "TEXT": "VARCHAR", "TEXT[]": "VARCHAR[]", "INT[]": "INTEGER[]"},
    # SUPER: the element type is inferred at ingest.
    "redshift": {"INT": "INTEGER", "TEXT": "VARCHAR(65535)", "TEXT[]": "SUPER", "INT[]": "SUPER"},
    # No list type: lists as JSON text, as on SQLite.
    "oracle": {"INT": "NUMBER(10)", "TEXT": "VARCHAR2(64)", "TEXT[]": "VARCHAR2(200)", "INT[]": "VARCHAR2(200)"},
}


def _server_list_literal(value: Optional[list[Any]], *, kind: str, dialect: str) -> str:
    if value is None:
        return "NULL"
    element = kind[:-2]
    items = ", ".join(server_literal(e, kind=element, dialect=dialect) for e in value)
    if dialect == "postgres":
        return f"ARRAY[{items}]::{_SERVER_LIST_TYPES['postgres'][kind]}"
    if dialect in ("trino", "presto"):
        return f"CAST(ARRAY[{items}] AS {_SERVER_LIST_TYPES[dialect][kind]})"
    if dialect == "bigquery":
        return f"{_SERVER_LIST_TYPES['bigquery'][kind]}[{items}]"
    if dialect == "spark":
        return f"CAST(ARRAY({items}) AS {_SERVER_LIST_TYPES['spark'][kind]})"
    if dialect == "snowflake":
        return f"ARRAY_CONSTRUCT({items})"
    if dialect == "redshift":
        return server_literal(json.dumps(value), kind="TEXT", dialect=dialect).join(("JSON_PARSE(", ")"))
    if dialect == "oracle":
        return server_literal(json.dumps(value), kind="TEXT", dialect=dialect)
    return f"[{items}]"


def contractors_statements(*, dialect: str, prefix: str = "") -> list[str]:
    """CREATE + INSERT of ``contractors`` (as ``dialect`` stores it) on a server backend."""
    types = _SERVER_LIST_TYPES[dialect]
    cols = ", ".join(f"{c} {types[k]}" for c, k in CONTRACTOR_COLUMNS)

    def lit(value: Any, kind: str) -> str:
        if kind.endswith("[]"):
            return _server_list_literal(value, kind=kind, dialect=dialect)
        return server_literal(value, kind=kind, dialect=dialect)

    rows = [[lit(r[c], k) for c, k in CONTRACTOR_COLUMNS] for r in stored_contractors(LIST_STORAGE.get(dialect, ListStorage()))]
    name = f"{prefix}contractors"
    if dialect == "snowflake":  # ARRAY_CONSTRUCT is not allowed in VALUES
        body = " UNION ALL ".join("SELECT " + ", ".join(row) for row in rows)
        insert = f"INSERT INTO {name} {body}"
    else:
        insert = insert_rows(name, ["(" + ", ".join(row) + ")" for row in rows], dialect=dialect)
    return [f"CREATE TABLE {name} ({cols}){_SUFFIX.get(dialect, '')}", insert]
