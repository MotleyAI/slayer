"""A parser pin makes every sqlglot release read its dialect's text as one tree, on that dialect only (spec:
compatibility/sqlglot-releases › Parsed text reads the same on every sqlglot release)."""

from __future__ import annotations

import subprocess
import sys
from typing import Any

import pytest
import sqlglot
from sqlglot import exp
from sqlglot.dialects.dialect import Dialect

import slayer.sql.dialects as dialects
from slayer.sql.dialects import SQLGLOT_NAMES, get_dialect


def _builder_pins() -> list[tuple[str, str, Any]]:
    return [(name, fn, pin) for name in SQLGLOT_NAMES for fn, pin in get_dialect(name).builder_pins.items()]


def _pins_in(wrapped: Any) -> list[Any]:
    found = []
    while wrapped is not None:
        if getattr(wrapped, "_slayer_pin", None) is not None:
            found.append(wrapped._slayer_pin)
        wrapped = getattr(wrapped, "__wrapped__", None)
    return found


@pytest.mark.parametrize("pinned", _builder_pins(), ids=lambda p: f"{p[0]}-{p[1]}")
def test_a_builder_pin_is_installed_on_its_own_dialect_only(pinned: tuple[str, str, Any]) -> None:
    owner, fn, pin = pinned
    assert _pins_in(Dialect.get_or_raise(owner).parser_class.FUNCTIONS[fn]) == [pin]
    for name in SQLGLOT_NAMES:
        if name != owner:
            builders = Dialect.get_or_raise(name).parser_class.FUNCTIONS.values()
            assert all(pin not in _pins_in(b) for b in builders), name


def test_installing_the_parser_pins_twice_wraps_once() -> None:
    before = {n: (dict(Dialect.get_or_raise(n).parser_class.FUNCTIONS), type(Dialect.get_or_raise(n)).parse)
              for n in SQLGLOT_NAMES}
    dialects.install_parser_pins([get_dialect(n) for n in SQLGLOT_NAMES])
    for name, (functions, parse) in before.items():
        assert Dialect.get_or_raise(name).parser_class.FUNCTIONS == functions, name
        assert type(Dialect.get_or_raise(name)).parse is parse, name


@pytest.mark.parametrize("sql", ["DATE_TRUNC('MONTH', d)", "TRUNC(d, 'MONTH')", "DATE_TRUNC('HOUR', t)"])
def test_a_snowflake_truncation_keeps_its_input_type(sql: str) -> None:
    trunc = sqlglot.parse_one(sql, read="snowflake").find(exp.DateTrunc, exp.TimestampTrunc)
    assert trunc is not None
    assert trunc.args.get("input_type_preserved") is True


@pytest.mark.parametrize("read", ["presto", "trino"])
def test_a_presto_family_truncation_keeps_its_input_type(read: str) -> None:
    trunc = sqlglot.parse_one("DATE_TRUNC('month', d)", read=read).find(exp.DateTrunc, exp.TimestampTrunc)
    assert trunc is not None
    assert trunc.args.get("input_type_preserved") is True


def test_a_postgres_truncation_is_not_marked() -> None:
    trunc = sqlglot.parse_one("DATE_TRUNC('month', d)", read="postgres").find(exp.DateTrunc, exp.TimestampTrunc)
    assert trunc is not None
    assert not trunc.args.get("input_type_preserved")


def test_a_bigquery_timestamp_diff_counts_boundaries() -> None:
    diff = sqlglot.parse_one("TIMESTAMP_DIFF(a, b, DAY)", read="bigquery")
    assert isinstance(diff, exp.TimestampDiff)
    assert (diff.args.get("boundary_for_date") or diff.meta.get("boundary_for_date")) is True


@pytest.mark.parametrize(("sql", "keyword"), [
    ("LIST_FILTER(xs, LAMBDA e : e > 1)", True), ("LIST_FILTER(xs, lambda e: e > 1)", True),
    ("LIST_TRANSFORM(xs, LAMBDA a, b : a + b)", True), ("LIST_FILTER(xs, e -> e > 1)", False),
    ("LIST_TRANSFORM(xs, (a, b) -> a + b)", False), ("LIST_FILTER(lambda_list, e -> e > 1)", False),
    ("LIST_FILTER(xs, e -> e = 'lambda ')", False), ("CONCAT('lambda ', LIST_FILTER(xs, e -> e > 1))", False),
    ("LIST_FILTER(xs, LAMBDA /* keep */ e : e > 1)", True), ("LIST_FILTER(xs, LAMBDA -- keep\n e : e > 1)", True),
    ('LIST_FILTER("lambda", e -> e > 1)', False),
])
def test_a_duckdb_lambda_records_its_spelling(sql: str, keyword: bool) -> None:
    tree = sqlglot.parse_one(sql, read="duckdb")
    lam = tree.find(exp.Lambda)
    assert lam is not None
    assert bool(lam.args.get("colon")) is keyword
    assert ("LAMBDA" in tree.sql("duckdb")) is keyword


@pytest.mark.parametrize(("sql", "read_as"), [
    ("@x", "ABS(x)"), ("@ x.y", "ABS(x.y)"), ("a + @x * 2 - @ z", "a + ABS(x * 2 - ABS(z))"),
    ("@ (a - b) / 2 = c", "ABS((a - b) / 2) = c"), ("f(@ x, 2)", "F(ABS(x), 2)"), ("@ x::int - 1", "ABS(CAST(x AS INT) - 1)"),
    ("$1", "$1"), ("'a@b'", "'a@b'"),
])
def test_a_postgres_at_sign_is_the_absolute_value(sql: str, read_as: str) -> None:
    """Spec: compatibility/sqlglot-releases › Parsed text reads the same on every sqlglot release."""
    assert sqlglot.parse_one(sql, read="postgres").sql("postgres") == read_as


def test_an_at_sign_elsewhere_is_not_rewritten() -> None:
    assert isinstance(sqlglot.parse_one("@x", read="sqlite"), exp.Parameter)


def test_the_dialects_refuse_to_import_without_a_pinned_builder() -> None:
    script = ("from sqlglot.dialects.dialect import Dialect; p = Dialect.get_or_raise('bigquery').parser_class; "
              "p.FUNCTIONS = {k: v for k, v in p.FUNCTIONS.items() if k != 'TIMESTAMP_DIFF'}; import slayer.sql.dialects")
    done = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, timeout=60)
    assert done.returncode != 0
    assert "TIMESTAMP_DIFF" in done.stderr


def test_a_bigquery_name_holding_an_escaped_backtick_is_one_identifier() -> None:
    """Spec: compatibility/sqlglot-releases › Parsed text reads the same on every sqlglot release."""
    table = sqlglot.parse_one("SELECT a FROM `ev\\`il`", read="bigquery").find(exp.Table)
    assert table is not None
    assert table.name == "ev`il"


def test_each_declared_identifier_escape_is_installed() -> None:
    for name in SQLGLOT_NAMES:
        escapes = Dialect.get_or_raise(name).tokenizer_class.IDENTIFIER_ESCAPES
        pinned = set(get_dialect(name).identifier_escapes)
        assert pinned <= set(escapes), name


def test_installing_the_tokenizer_pins_twice_adds_nothing() -> None:
    before = {n: list(Dialect.get_or_raise(n).tokenizer_class.IDENTIFIER_ESCAPES) for n in SQLGLOT_NAMES}
    dialects.install_tokenizer_pins([get_dialect(n) for n in SQLGLOT_NAMES])
    assert {n: list(Dialect.get_or_raise(n).tokenizer_class.IDENTIFIER_ESCAPES) for n in SQLGLOT_NAMES} == before


def test_a_keyword_lambda_marks_only_itself() -> None:
    sql = "SELECT LIST_FILTER(a, lambda x: x > 1), LIST_FILTER(b, e -> e > 1)"
    assert sqlglot.parse_one(sql, read="duckdb").sql("duckdb") == (
        "SELECT LIST_FILTER(a, LAMBDA x : x > 1), LIST_FILTER(b, e -> e > 1)")
