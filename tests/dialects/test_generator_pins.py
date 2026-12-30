"""A construct pinned as a sqlglot generator transform renders the pinned form on its own dialect only (spec:
compatibility/sqlglot-releases › Emitted SQL does not depend on the sqlglot release)."""

from __future__ import annotations

import subprocess
import sys
from collections.abc import Callable, Iterator
from typing import Any, ClassVar

import duckdb
import pytest
import sqlglot
from sqlglot import exp
from sqlglot.dialects.dialect import Dialect
from sqlglot.generator import _DISPATCH_CACHE, Generator

import slayer.sql.dialects as dialects
from slayer.sql.dialects import SQLGLOT_NAMES, PostgresDialect, SqlDialect, get_dialect
from slayer.sql.dialects.sqlite import register_sqlite_udfs
from slayer.storage.sqlite_conn import open_connection

#: Pinned node → a statement holding it, rendered on every other dialect. Every pin needs one.
SAMPLES: dict[type[exp.Expr], str] = {
    exp.Literal: "SELECT 'a\x00\x01\x07\x08\t\n\x0b\x0c\r\x1a\x1b\x7f\\b''c' AS s",
    exp.Cast: "SELECT CAST(a AS TIMESTAMP), CAST(b AS DATE), CAST(c AS TIME), CAST(d AS JSON), CAST(e AS INT) FROM t",
    exp.DateAdd: "SELECT DATE_ADD(a, INTERVAL 1 HOUR), DATE_ADD(b, INTERVAL 2 WEEK), DATE_ADD(c, INTERVAL n MONTH) FROM t",
    exp.TimestampAdd: "SELECT TIMESTAMP_ADD(a, INTERVAL 1 HOUR) < b FROM t",
    exp.DatetimeAdd: "SELECT DATETIME_ADD(a, INTERVAL 2 DAY) < b FROM t",
    exp.Filter: "SELECT SUM(x) FILTER (WHERE p), COUNT(*) FILTER (WHERE p) FROM t",
    exp.TimestampTrunc: "SELECT TIMESTAMP_TRUNC(CAST(a AS TIMESTAMP), HOUR) FROM t",
    exp.DateTrunc: "SELECT DATE_TRUNC('MONTH', CAST(a AS DATE)) FROM t",
    exp.TimestampDiff: "SELECT TIMESTAMP_DIFF(a, b, DAY), TIMESTAMP_DIFF(a, b, HOUR) FROM t",
    exp.Lambda: "SELECT LIST_FILTER(xs, e -> e > 1) FROM t",
    exp.ArraySize: "SELECT ARRAY_LENGTH(a) FROM t",
    exp.Struct: "SELECT STRUCT(1, 2) FROM t",
    exp.IntDiv: "SELECT (a - b) DIV 60 + 1, -(x DIV 2), c * (d DIV e) FROM t",
    exp.Variance: "SELECT VARIANCE(x), VAR_SAMP(y) FROM t",
    exp.VariancePop: "SELECT VAR_POP(x) FROM t",
    exp.Stddev: "SELECT STDDEV(x) FROM t",
    exp.ApproxDistinct: "SELECT APPROX_DISTINCT(x) FROM t",
    exp.Identifier: 'SELECT "a`b", "c\\d", "e\x01f", select_, "1x" FROM "T"',
}
PROBE_SQL = "SELECT POWER(a, 2) AS p FROM t"


def _pins() -> list[tuple[SqlDialect, type[exp.Expr], Any]]:
    return [(d, node, pin) for d in map(get_dialect, SQLGLOT_NAMES) for node, pin in d.generator_pins.items()]


def _generator(name: str) -> type[Generator]:
    return Dialect.get_or_raise(name).generator_class


def _pins_in(transform: Any) -> Iterator[Any]:
    while transform is not None:
        pin = getattr(transform, "_slayer_pin", None)
        if pin is not None:
            yield pin
        transform = getattr(transform, "__wrapped__", None)


def _unpinned(name: str, pin: Any) -> dict[type[exp.Expr], Any]:
    """``name``'s generator transforms with ``pin`` taken out wherever it wraps one."""
    out: dict[type[exp.Expr], Any] = {}
    for node, transform in _generator(name).TRANSFORMS.items():
        if pin in _pins_in(transform):
            while getattr(transform, "_slayer_pin", None) is not pin:
                transform = getattr(transform, "__wrapped__", None)
            transform = getattr(transform, "__wrapped__", None)
        if transform is not None:
            out[node] = transform
    return out


def test_every_pin_has_a_sample() -> None:
    missing = sorted(f"{d.sqlglot_name}:{node.__name__}" for d, node, _ in _pins() if node not in SAMPLES)
    assert not missing, f"add a statement holding each pinned node to SAMPLES: {missing}"


@pytest.mark.parametrize("pinned", _pins(), ids=lambda p: f"{p[0].sqlglot_name}-{p[1].__name__}")
def test_a_pin_is_installed_on_its_own_dialect_only(pinned: tuple[SqlDialect, type[exp.Expr], Any]) -> None:
    owner, node, pin = pinned
    assert pin in _pins_in(_generator(owner.sqlglot_name).TRANSFORMS.get(node))
    for name in SQLGLOT_NAMES:
        if name != owner.sqlglot_name:
            assert all(pin not in _pins_in(t) for t in _generator(name).TRANSFORMS.values()), name


@pytest.mark.parametrize("pinned", _pins(), ids=lambda p: f"{p[0].sqlglot_name}-{p[1].__name__}")
def test_a_pinned_construct_renders_unchanged_on_every_other_dialect(
    pinned: tuple[SqlDialect, type[exp.Expr], Any], monkeypatch: pytest.MonkeyPatch,
) -> None:
    owner, node, pin = pinned
    tree = sqlglot.parse_one(SAMPLES[node])
    others = [n for n in SQLGLOT_NAMES if n != owner.sqlglot_name]
    emitted = {n: tree.sql(dialect=n) for n in others}
    for name in others:
        monkeypatch.setattr(_generator(name), "TRANSFORMS", _unpinned(name, pin))
        _DISPATCH_CACHE.pop(_generator(name), None)
    try:
        assert {n: tree.sql(dialect=n) for n in others} == emitted
    finally:
        monkeypatch.undo()
        for name in others:
            _DISPATCH_CACHE.pop(_generator(name), None)


# ── the installer, through a probe pin on Postgres ─────────────────────────


def _probe_pin(_gen: Generator, _expression: exp.Expr, _original: Callable[..., str]) -> str:
    return "PINNED"


class _ProbeDialect(PostgresDialect):
    generator_pins: ClassVar[dict[type[exp.Expr], Any]] = {exp.Pow: _probe_pin}


@pytest.fixture
def probe_installed() -> Iterator[type[Generator]]:
    gen = _generator("postgres")
    before = gen.TRANSFORMS
    tree = sqlglot.parse_one(PROBE_SQL)
    assert tree.sql(dialect="postgres") == "SELECT POWER(a, 2) AS p FROM t"
    try:
        dialects.install_generator_pins([_ProbeDialect()])
        yield gen
    finally:
        gen.TRANSFORMS = before
        _DISPATCH_CACHE.pop(gen, None)


def test_an_installed_pin_applies_after_an_earlier_render(probe_installed: type[Generator]) -> None:
    assert sqlglot.parse_one(PROBE_SQL).sql(dialect="postgres") == "SELECT PINNED AS p FROM t"


def test_an_installed_pin_leaves_other_dialects_unchanged(probe_installed: type[Generator]) -> None:
    for name in SQLGLOT_NAMES:
        if name != "postgres":
            assert "PINNED" not in sqlglot.parse_one(PROBE_SQL).sql(dialect=name), name


def test_installing_twice_wraps_once(probe_installed: type[Generator]) -> None:
    installed = probe_installed.TRANSFORMS[exp.Pow]
    dialects.install_generator_pins([_ProbeDialect()])
    assert probe_installed.TRANSFORMS[exp.Pow] is installed
    assert list(_pins_in(installed)) == [_probe_pin]


def test_a_pin_receives_sqlglots_own_rendering() -> None:
    gen = _generator("postgres")
    before = gen.TRANSFORMS
    seen: list[str] = []

    def wrapping(g: Generator, expression: exp.Expr, original: Callable[..., str]) -> str:
        seen.append(original(g, expression))
        return seen[-1]

    class _Wrapping(PostgresDialect):
        generator_pins: ClassVar[dict[type[exp.Expr], Any]] = {exp.Pow: wrapping}

    try:
        dialects.install_generator_pins([_Wrapping()])
        assert sqlglot.parse_one(PROBE_SQL).sql(dialect="postgres") == "SELECT POWER(a, 2) AS p FROM t"
    finally:
        gen.TRANSFORMS = before
        _DISPATCH_CACHE.pop(gen, None)
    assert seen == ["POWER(a, 2)"]


def test_the_dialects_refuse_to_import_without_sqlglots_dispatch_cache() -> None:
    script = "import sqlglot.generator as g; del g._DISPATCH_CACHE; import slayer.sql.dialects"
    done = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, timeout=60)
    assert done.returncode != 0
    assert "_DISPATCH_CACHE" in done.stderr



@pytest.mark.parametrize("helper", ["_replace_line_breaks", "_escaped_quote_end"])
def test_the_dialects_refuse_to_import_without_a_string_pins_sqlglot_helper(helper: str) -> None:
    script = f"import sqlglot.generator as g; del g.Generator.{helper}; import slayer.sql.dialects"
    done = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, timeout=60)
    assert done.returncode != 0
    assert "relies on a missing sqlglot internal" in done.stderr

@pytest.mark.parametrize(("amount", "sql"), [
    (exp.Literal.number(1), "ts + INTERVAL '1 DAY'"),
    (exp.Neg(this=exp.Literal.number(2)), "ts + INTERVAL '-2 DAY'"),
    (exp.Paren(this=exp.Add(this=exp.Literal.number(1), expression=exp.Literal.number(0))),
     "ts + (INTERVAL '1 DAY' * (1 + 0))"),
    (exp.column("n"), "ts + (INTERVAL '1 DAY' * n)"),
], ids=["literal", "negative", "foldable", "column"])
def test_a_postgres_date_addition_keeps_its_amount_as_written(amount: exp.Expr, sql: str) -> None:
    """Spec: compatibility/sqlglot-releases › Emitted SQL does not depend on the sqlglot release."""
    assert exp.DateAdd(this=exp.column("ts"), expression=amount, unit=exp.var("DAY")).sql("postgres") == sql


@pytest.mark.parametrize(("start", "amount", "unit", "moved"), [
    ("2024-01-31", exp.Literal.number(1), "MONTH", "2024-02-29"),
    ("2024-01-15", exp.Literal.number(1), "MONTH", "2024-02-15"),
    ("2024-03-31", exp.Neg(this=exp.Literal.number(1)), "MONTH", "2024-02-29"),
    ("2024-05-31", exp.Interval(this=exp.Literal.string("1"), unit=exp.var("QUARTER")), None, "2024-08-31"),
    ("2023-11-30", exp.Literal.number(1), "QUARTER", "2024-02-29"),
    ("2024-02-29", exp.Literal.number(1), "YEAR", "2025-02-28"),
    ("2024-01-31", exp.Literal.number(1), "DAY", "2024-02-01"),
], ids=["month-end", "mid-month", "back", "string-interval", "quarter", "year", "day"])
def test_a_sqlite_date_addition_clamps_at_month_end_on_every_build(
        start: str, amount: exp.Expr, unit: str | None, moved: str) -> None:
    """Spec: compatibility/sqlglot-releases › Emitted SQL does not depend on the sqlglot release."""
    added = exp.DateAdd(this=exp.column("d"), expression=amount, unit=exp.var(unit) if unit else None)
    row = exp.select(exp.Literal.string(start).as_("d")).subquery("t")
    with open_connection(":memory:") as connection:
        register_sqlite_udfs(connection)
        assert connection.execute(exp.select(added).from_(row).sql("sqlite")).fetchone() == (moved,)


@pytest.mark.parametrize(("sql", "value"), [
    ("TIMESTAMP_DIFF(a, b, DAY)", 1), ("2 * TIMESTAMP_DIFF(a, b, DAY)", 2), ("-TIMESTAMP_DIFF(a, b, DAY)", -1),
    ("TIMESTAMP_DIFF(a, b, DAY) + 1", 2),
], ids=["alone", "multiplied", "negated", "added"])
def test_a_duckdb_day_difference_is_a_whole_quotient_as_an_operand(sql: str, value: int) -> None:
    """Spec: compatibility/sqlglot-releases › Emitted SQL does not depend on the sqlglot release."""
    stamps = "SELECT TIMESTAMP '2024-01-02 16:00:00' AS a, TIMESTAMP '2024-01-01 00:00:00' AS b"
    [rendered] = sqlglot.transpile(f"SELECT {sql} FROM ({stamps}) AS t", read="bigquery", write="duckdb")
    assert duckdb.sql(rendered).fetchall() == [(value,)], rendered
