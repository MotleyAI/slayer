"""Division and rounding follow Ossie's numeric semantics (spec: queries/scalar-functions); the executed cases live
in the library matrix (``tests/_dev2120_fixtures.py`` › ``_numeric_semantics_cases``)."""

from __future__ import annotations

import math
from decimal import Decimal

import duckdb
import pytest
import sqlglot
from sqlglot import exp
from sqlglot.expressions.core import Expression

from slayer.core.enums import DataType
from slayer.sql.dialects.mysql import MysqlDialect
from tests._dev2120_fixtures import (
    EXEC_BACKENDS, TIER1_DIALECTS, derived_type, emit_lib, lib_dataset, lib_engine, lib_query, lib_values,
)
from tests._ossie_gate import sqlglot_name

_FLOATING = (exp.DataType.Type.DOUBLE, exp.DataType.Type.FLOAT)


@pytest.mark.parametrize("dialect", TIER1_DIALECTS)
@pytest.mark.parametrize("expr", ["round(lib.d, 0)", "round(lib.e, 2)"])
async def test_decimal_round_keeps_its_exact_operand(dialect: str, expr: str) -> None:
    sql = await emit_lib(lib_query(expr), dialect=dialect)
    tree = sqlglot.parse_one(sql, dialect=sqlglot_name(dialect))
    floated = [c for c in tree.find_all(exp.Cast) if c.to.this in _FLOATING and isinstance(c.this, exp.Column)]
    assert floated == [], sql


@pytest.mark.parametrize("dialect", TIER1_DIALECTS)
async def test_a_decimal_argument_keeps_the_native_round(dialect: str) -> None:
    dataset = lib_dataset()
    dataset.fields = [f.model_copy(update={"datatype": DataType.DECIMAL}) if f.name == "e" else f for f in dataset.fields]
    sql = await emit_lib(lib_query("round(lib.e, 2)"), dialect=dialect, datasets=[dataset])
    tree = sqlglot.parse_one(sql, dialect=sqlglot_name(dialect))
    if dialect == "sqlite":  # a Decimal rounds through the registered decimal function
        assert [f for f in tree.find_all(exp.Anonymous) if f.name.lower() == "slayer_dec_round"], sql
        return
    assert tree.find(exp.Round) is not None, sql


@pytest.mark.parametrize("expr", ["round(lib.fh, 2)", "round(lib.fh * 1E307, 2)", "round(lib.fh, lib.k - 400)"])
async def test_snowflake_float_round_takes_the_exact_tie_form(expr: str) -> None:
    """Snowflake's ``ROUND`` of a FLOAT overflows near the maximum and is NaN past ±308 digits."""
    sql = await emit_lib(lib_query(expr), dialect="snowflake")
    assert sqlglot.parse_one(sql, dialect="snowflake").find(exp.Round) is None, sql


@pytest.mark.parametrize("expr", ["round(lib.fh * 1E308 * 10)", "round(lib.fh * 1E308 * 10, 2)"])
async def test_sqlite_round_keeps_an_infinity(expr: str) -> None:
    async with lib_engine("sqlite") as engine:
        got = lib_values(await engine.execute(lib_query(expr, filters=["lib.id in (1, 2)"])))
    assert got == {1: math.inf, 2: -math.inf}


@pytest.mark.parametrize("expr", ["round(lib.d, 0)", "round(lib.e, 2)"])
async def test_decimal_round_returns_an_exact_value(expr: str) -> None:
    async with lib_engine("duckdb") as engine:
        got = lib_values(await engine.execute(lib_query(expr, filters=["lib.id in (1, 2)"])))
    assert all(isinstance(v, Decimal) for v in got.values()), got


@pytest.mark.parametrize("backend", EXEC_BACKENDS)
@pytest.mark.parametrize("expr", ["round(lib.x, 0)", "round(lib.x)"])
async def test_float_ties_round_away_from_zero(backend: str, expr: str) -> None:
    async with lib_engine(backend) as engine:
        got = lib_values(await engine.execute(lib_query(expr, filters=["lib.id in (1, 7)"])))
    assert {k: float(v) for k, v in got.items()} == {1: 1.0, 7: -2.0}


@pytest.mark.parametrize("dialect", TIER1_DIALECTS)
@pytest.mark.parametrize(("expr", "expected"), [
    ("round(lib.fh)", DataType.FLOAT), ("round(lib.i)", DataType.INTEGER), ("round(lib.d)", DataType.DECIMAL),
    ("round(lib.fh, 0)", DataType.FLOAT), ("round(lib.i, 0)", DataType.FLOAT),
])
def test_round_keeps_its_result_type(dialect: str, expr: str, expected: DataType) -> None:
    assert derived_type(expr, dialect=dialect, decimal=("d",)) == expected


@pytest.mark.parametrize("dialect", TIER1_DIALECTS)
async def test_one_argument_round_is_zero_digits(dialect: str) -> None:
    one = await emit_lib(lib_query("round(lib.fh)"), dialect=dialect)
    assert one == await emit_lib(lib_query("round(lib.fh, 0)"), dialect=dialect)


@pytest.mark.parametrize(("value", "digits", "expected"), [
    ("CAST('inf' AS DOUBLE)", "-400", math.inf), ("CAST('-inf' AS DOUBLE)", "-400", -math.inf),
    ("CAST('inf' AS DOUBLE)", "2", math.inf), ("2.5e0", "d", 0.0), ("2.5e0", "-d", 2.5),
])
def test_exact_tie_round_past_every_digit(value: str, digits: str, expected: float) -> None:
    """The exact-tie form keeps an infinity, and a column's digits past ±308 never divide by an underflowed power."""
    node = MysqlDialect().exact_tie_round(_parsed(value), _parsed(digits))
    (got,) = duckdb.sql(f"SELECT {node.sql(dialect='duckdb')} FROM (SELECT -400 AS d)").fetchall()
    assert got[0] == expected


def _parsed(sql: str) -> Expression:
    tree = sqlglot.parse_one(sql)
    assert isinstance(tree, Expression)
    return tree
