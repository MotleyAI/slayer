"""The portable-SQL writer respells what the Mode B parse tree reads as interval arithmetic or a ``::`` cast.

Spec: models/semantic-model-documents › Portable SQL SLayer writes is valid OSSIE_SQL_2026;
queries/expression-grammar › Ossie's grammar refusals hold under the strict conformances.
"""

from __future__ import annotations

import ast
from pathlib import Path

import pytest

from slayer.core.portable_sql import portable_sql
from slayer.core.syntax import parse_template

PORTABLE_SQL = Path(__file__).resolve().parents[1] / "slayer" / "core" / "portable_sql.py"


def _respelled(written: str, stored: str) -> None:
    assert portable_sql(written) == stored
    assert parse_template(stored) == parse_template(written)


# --------------------------------------------------------------------------- #
# Interval arithmetic
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(("written", "stored"), [
    ("x + INTERVAL '1 day'", "DATEADD(day, 1, x)"),
    ("x + INTERVAL '1 DAY'", "DATEADD(day, 1, x)"),
    ("x + INTERVAL 7 DAY", "DATEADD(day, 7, x)"),
    ("INTERVAL '2 hours' + x", "DATEADD(hour, 2, x)"),
    ("x + INTERVAL '-3 days'", "DATEADD(day, -3, x)"),
    ("x - INTERVAL '3 days'", "DATEADD(day, -3, x)"),
    ("x - INTERVAL '-3 days'", "DATEADD(day, 3, x)"),
    ("x + INTERVAL '1 day' + INTERVAL '2 hours'", "DATEADD(hour, 2, DATEADD(day, 1, x))"),
    ("x - INTERVAL '1 day' + INTERVAL '2 hours'", "DATEADD(hour, 2, DATEADD(day, -1, x))"),
], ids=["string", "upper-unit", "number-unit", "interval-first", "signed", "subtracted", "subtracted-negative",
        "chain", "mixed-chain"])
def test_literal_interval_arithmetic_is_respelled(written: str, stored: str) -> None:
    _respelled(written, stored)


@pytest.mark.parametrize(("written", "stored"), [
    ("x + INTERVAL '1 day' * 2", "DATEADD(day, 2, x)"),
    ("x + 2 * INTERVAL '1 day'", "DATEADD(day, 2, x)"),
    ("INTERVAL '1 day' * 2 + x", "DATEADD(day, 2, x)"),
    ("x + INTERVAL '2 days' * 3", "DATEADD(day, 6, x)"),
    ("x + INTERVAL '1 DAY' * 2", "DATEADD(day, 2, x)"),
    ("x - 2 * INTERVAL '1 day'", "DATEADD(day, -2, x)"),
    ("x + INTERVAL '2 days' * k", "DATEADD(day, k * 2, x)"),
    ("x + k * INTERVAL '2 days'", "DATEADD(day, k * 2, x)"),
    ("x + k * INTERVAL '1 day'", "DATEADD(day, k, x)"),
    ("x - INTERVAL '1 day' * k", "DATEADD(day, -(k), x)"),
    ("x - k * INTERVAL '2 days'", "DATEADD(day, -(k * 2), x)"),
    ("x + INTERVAL '1 day' * 2 + INTERVAL '3 hours'", "DATEADD(hour, 3, DATEADD(day, 2, x))"),
], ids=["literal-factor-right", "literal-factor-left", "interval-first", "folded-product", "upper-unit",
        "subtracted", "column-factor-right", "column-factor-left", "column-factor-unit-count",
        "subtracted-column-factor", "subtracted-column-product", "chain"])
def test_scaled_interval_arithmetic_is_respelled(written: str, stored: str) -> None:
    _respelled(written, stored)


@pytest.mark.parametrize(("written", "stored"), [
    ("x + (INTERVAL '1 day')", "DATEADD(day, 1, x)"),
    ("x - (INTERVAL '3 days')", "DATEADD(day, -3, x)"),
    ("x + (2 * INTERVAL '1 day')", "DATEADD(day, 2, x)"),
])
def test_parenthesised_interval_arithmetic_is_respelled(written: str, stored: str) -> None:
    _respelled(written, stored)


# --------------------------------------------------------------------------- #
# :: casts
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(("written", "stored"), [
    ("x::int", "CAST(x AS int)"),
    ("t.x::int", "CAST(t.x AS int)"),
    ("f(x)::int", "CAST(f(x) AS int)"),
    ("x::DECIMAL(10,2)", "CAST(x AS DECIMAL(10,2))"),
    ("x::TIMESTAMP WITH TIME ZONE", "CAST(x AS TIMESTAMP WITH TIME ZONE)"),
    ("x::timestamp  with  time zone", "CAST(x AS timestamp  with  time zone)"),
    ("x::INT[]", "CAST(x AS INT[])"),
    ("x::date::text", "CAST(CAST(x AS date) AS text)"),
    ("x::INT[]::TEXT", "CAST(CAST(x AS INT[]) AS TEXT)"),
    ("-amount::int", "-CAST(amount AS int)"),
    ("amount::int + 1", "CAST(amount AS int) + 1"),
    ("(a + b)::date", "CAST((a + b) AS date)"),
], ids=["one-word", "dotted", "call", "parameterised", "multi-word", "multi-word-spacing", "array", "chain",
        "array-chain", "under-minus", "in-arithmetic", "parenthesised-operand"])
def test_double_colon_casts_are_respelled(written: str, stored: str) -> None:
    _respelled(written, stored)


# --------------------------------------------------------------------------- #
# Nesting
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(("written", "stored"), [
    ("(a + b)::date + INTERVAL '1 day'", "DATEADD(day, 1, CAST((a + b) AS date))"),
    ("x::date::text + INTERVAL '1 day' + INTERVAL '2 hours'",
     "DATEADD(hour, 2, DATEADD(day, 1, CAST(CAST(x AS date) AS text)))"),
    ("x::TIMESTAMP WITH TIME ZONE + INTERVAL '1 day'", "DATEADD(day, 1, CAST(x AS TIMESTAMP WITH TIME ZONE))"),
    ("x + INTERVAL '1 day' * k::int", "DATEADD(day, CAST(k AS int), x)"),
    ("x + INTERVAL '2 days' * k::int", "DATEADD(day, CAST(k AS int) * 2, x)"),
    ("(x + INTERVAL '1 day')::date", "CAST((DATEADD(day, 1, x)) AS date)"),
    ("(x + 2 * INTERVAL '1 day')::date", "CAST((DATEADD(day, 2, x)) AS date)"),
    ("CAST(x + INTERVAL '1 day' AS date)", "CAST(DATEADD(day, 1, x) AS date)"),
    ("SUM(a) FILTER (WHERE d > CURRENT_DATE - INTERVAL '30 days')",
     "SUM(a) FILTER (WHERE d > DATEADD(day, -30, CURRENT_DATE))"),
    ("SUM(a) FILTER (WHERE d > CURRENT_DATE - 30 * INTERVAL '1 day')",
     "SUM(a) FILTER (WHERE d > DATEADD(day, -30, CURRENT_DATE))"),
    ("SUM(a::int) FILTER (WHERE d::date > x)", "SUM(CAST(a AS int)) FILTER (WHERE CAST(d AS date) > x)"),
    ("CASE WHEN x::int > 0 THEN d + INTERVAL '1 day' ELSE d END",
     "CASE WHEN CAST(x AS int) > 0 THEN DATEADD(day, 1, d) ELSE d END"),
    ("CASE WHEN x > 0 THEN d + (INTERVAL '1 day') END", "CASE WHEN x > 0 THEN DATEADD(day, 1, d) END"),
    ("COALESCE(x + INTERVAL '1 hour', y)", "COALESCE(DATEADD(hour, 1, x), y)"),
    ("COALESCE(x::INT[], y)", "COALESCE(CAST(x AS INT[]), y)"),
    ("COALESCE(x + INTERVAL '1 day' * 2, y::date)", "COALESCE(DATEADD(day, 2, x), CAST(y AS date))"),
], ids=["cast-base", "cast-chain-base-interval-chain", "multi-word-cast-base", "cast-factor",
        "cast-factor-product", "interval-in-cast-operand", "scaled-interval-in-cast-operand",
        "interval-in-cast-call", "filter-where", "scaled-filter-where", "casts-in-agg-and-filter", "case",
        "parenthesised-in-case", "call-argument", "array-cast-argument", "both-in-call"])
def test_nested_constructs_are_respelled_outermost_first(written: str, stored: str) -> None:
    _respelled(written, stored)


# --------------------------------------------------------------------------- #
# Bytes around a respelled construct
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(("written", "stored"), [
    ("/* a */ x + INTERVAL '1 day' /* b */", "/* a */ DATEADD(day, 1, x) /* b */"),
    ("/* a */ x + INTERVAL '1 day' * 2 /* b */", "/* a */ DATEADD(day, 2, x) /* b */"),
    ("  x + (INTERVAL '1 day')  ", "  DATEADD(day, 1, x)  "),
    ("x + INTERVAL '1 day' -- note", "DATEADD(day, 1, x) -- note"),
    ("/* a */ x::INT[] -- b", "/* a */ CAST(x AS INT[]) -- b"),
    ("/* a */ x::int /* b */", "/* a */ CAST(x AS int) /* b */"),
    ("json_value(p, '$.a' RETURNING INT) + x::int", "json_value(p, '$.a' RETURNING INT) + CAST(x AS int)"),
    ("CAST(y AS date) > x::date", "CAST(y AS date) > CAST(x AS date)"),
    ("y  >  x::TIMESTAMP WITH TIME ZONE  AND  z", "y  >  CAST(x AS TIMESTAMP WITH TIME ZONE)  AND  z"),
    ("x + INTERVAL '1 day' * (k /* f */ + 1)", "DATEADD(day, (k /* f */ + 1), x)"),
    ("(a /* in */ + b)::date", "CAST((a /* in */ + b) AS date)"),
], ids=["comments-outside", "comments-outside-scaled", "whitespace-outside", "line-comment-after",
        "array-cast-comments-outside", "cast-comments-outside", "returning-cast-beside", "cast-call-beside",
        "whitespace-beside-cast",
        "comment-in-factor-source", "comment-in-operand-source"])
def test_bytes_outside_a_respelled_construct_are_kept(written: str, stored: str) -> None:
    _respelled(written, stored)


@pytest.mark.parametrize(("written", "stored"), [
    ("x /* a */ + /* b */ INTERVAL '1 day'", "DATEADD(day, 1, x)"),
    ("x + INTERVAL '1 day' * /* f */ k", "DATEADD(day, k, x)"),
    ("x + INTERVAL '1 day' /* f */ * 2", "DATEADD(day, 2, x)"),
    ("x + ( /* p */ INTERVAL '1 day')", "DATEADD(day, 1, x)"),
    ("x /* a */ :: int", "CAST(x AS int)"),
    ("x :: /* b */ int", "CAST(x AS int)"),
    ("x :: int", "CAST(x AS int)"),
], ids=["around-operator", "before-factor", "before-star", "inside-parens", "before-double-colon",
        "after-double-colon", "spaced-double-colon"])
def test_comments_inside_a_respelled_construct_are_dropped(written: str, stored: str) -> None:
    _respelled(written, stored)


@pytest.mark.parametrize(("written", "stored"), [
    ('"a::b" + INTERVAL \'1 day\'', 'DATEADD(day, 1, "a::b")'),
    ('"interval" + (INTERVAL \'1 day\')', 'DATEADD(day, 1, "interval")'),
    ("'a::b' || x::INT[]", "'a::b' || CAST(x AS INT[])"),
    ("x::int || 'INTERVAL ''1 day'' ::text'", "CAST(x AS int) || 'INTERVAL ''1 day'' ::text'"),
    ("concat('x::int', y + INTERVAL '1 day' * 2)", "concat('x::int', DATEADD(day, 2, y))"),
    ("concat(\"x + INTERVAL '1 day'\", y::TIMESTAMP WITH TIME ZONE)",
     "concat(\"x + INTERVAL '1 day'\", CAST(y AS TIMESTAMP WITH TIME ZONE))"),
], ids=["quoted-identifier-base", "quoted-interval-identifier", "string-beside-cast", "string-after-cast",
        "string-beside-interval", "quoted-identifier-beside-cast"])
def test_quoted_text_beside_a_respelled_construct_is_kept(written: str, stored: str) -> None:
    _respelled(written, stored)


@pytest.mark.parametrize(("written", "stored"), [
    ("{start} + INTERVAL '1 day'", "DATEADD(day, 1, {start})"),
    ("x + INTERVAL '1 day' * {n}", "DATEADD(day, {n}, x)"),
    ("{v}::int", "CAST({v} AS int)"),
    ("{v}::INT[]", "CAST({v} AS INT[])"),
])
def test_placeholders_in_a_respelled_construct_are_kept(written: str, stored: str) -> None:
    _respelled(written, stored)


@pytest.mark.parametrize("text", [
    "x + INTERVAL '{n} day'",
    "x + INTERVAL '{n}' DAY",
    "x + INTERVAL '{n} days' * 2",
    "x - INTERVAL '{n} days'",
    "x + INTERVAL '{n} day' + {n}",
], ids=["string-count", "string-count-unit-word", "scaled-string-count", "subtracted-string-count",
        "string-count-beside-code-lookup"])
def test_an_interval_whose_count_is_a_string_variable_is_kept(text: str) -> None:
    assert portable_sql(text) == text


@pytest.mark.parametrize(("written", "stored"), [
    ("x + INTERVAL '1 day' * 1e40", "DATEADD(day, 1E+40, x)"),
    ("x + INTERVAL '2 days' * 1e40", "DATEADD(day, 2E+40, x)"),
    ("x + INTERVAL '1 day' * 2.0", "DATEADD(day, 2, x)"),
], ids=["exponent-factor", "exponent-product", "decimal-point-factor"])
def test_an_exponent_form_count_is_not_expanded(written: str, stored: str) -> None:
    _respelled(written, stored)


# --------------------------------------------------------------------------- #
# Text kept as written
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("text", [
    "amount + 1",
    "CAST(x AS int)",
    "DATE '2026-01-01' > x",
    "json_value(p, '$.a' RETURNING INT)",
    "DATEADD(day, 1, x)",
    "INTERVAL '1 day' - x",
    "x + INTERVAL '1 fortnight'",
    "x +",
    "x::",
    "(x + INTERVAL '1 day'",
    "x + INTERVAL '1 day' +",
    "x::INT[",
], ids=["no-construct", "cast-call", "typed-literal", "returning-cast", "dateadd", "interval-minus-base", "unknown-unit",
        "dangling-plus", "dangling-cast", "unbalanced-parens", "trailing-plus", "unbalanced-array-type"])
def test_text_without_a_provable_respelling_is_kept(text: str) -> None:
    assert portable_sql(text) == text


def test_the_writer_reads_no_tokens() -> None:
    tree = ast.parse(PORTABLE_SQL.read_text(encoding="utf-8"))
    roots = {a.name.split(".")[0] for n in ast.walk(tree) if isinstance(n, ast.Import) for a in n.names}
    roots |= {(n.module or "").split(".")[0] for n in ast.walk(tree) if isinstance(n, ast.ImportFrom)}
    assert "sqlglot" not in roots
