"""Division and rounding follow Ossie's numeric semantics (spec: queries/scalar-functions); the executed cases live
in the library matrix (``tests/_dev2120_fixtures.py`` › ``_numeric_semantics_cases``)."""

from __future__ import annotations

from decimal import Decimal

import pytest
import sqlglot
from sqlglot import exp
from sqlglot.expressions.core import Expression

from slayer.core.enums import DataType
from tests._dev2120_fixtures import EXEC_BACKENDS, TIER1, derived_type, emit_lib, lib_engine, lib_query, lib_values

_FLOATING = (exp.DataType.Type.DOUBLE, exp.DataType.Type.FLOAT)


def _round_operands(sql: str, *, dialect: str) -> list[Expression]:
    return [node.this for node in sqlglot.parse_one(sql, dialect=dialect).find_all(exp.Round)]


@pytest.mark.parametrize("dialect", TIER1)
@pytest.mark.parametrize("expr", ["round(lib.d, 0)", "round(lib.e, 2)"])
async def test_decimal_round_keeps_its_exact_operand(dialect: str, expr: str) -> None:
    sql = await emit_lib(lib_query(expr), dialect=dialect)
    operands = _round_operands(sql, dialect=dialect)
    assert operands, sql
    floated = [o for o in operands if isinstance(o, exp.Cast) and o.to.this in _FLOATING]
    assert floated == [], sql


@pytest.mark.parametrize("expr", ["round(lib.d, 0)", "round(lib.e, 2)"])
async def test_decimal_round_returns_an_exact_value(expr: str) -> None:
    async with lib_engine("duckdb") as engine:
        got = lib_values(await engine.execute(lib_query(expr, filter=["lib.id in (1, 2)"])))
    assert all(isinstance(v, Decimal) for v in got.values()), got


@pytest.mark.parametrize("backend", EXEC_BACKENDS)
@pytest.mark.parametrize("expr", ["round(lib.x, 0)", "round(lib.x)"])
async def test_float_ties_round_away_from_zero(backend: str, expr: str) -> None:
    async with lib_engine(backend) as engine:
        got = lib_values(await engine.execute(lib_query(expr, filter=["lib.id in (1, 7)"])))
    assert {k: float(v) for k, v in got.items()} == {1: 1.0, 7: -2.0}


@pytest.mark.parametrize("dialect", TIER1)
@pytest.mark.parametrize(("expr", "expected"), [
    ("round(lib.fh)", DataType.FLOAT), ("round(lib.i)", DataType.INTEGER), ("round(lib.d)", DataType.DECIMAL),
    ("round(lib.fh, 0)", DataType.FLOAT), ("round(lib.i, 0)", DataType.FLOAT),
])
def test_round_keeps_its_result_type(dialect: str, expr: str, expected: DataType) -> None:
    assert derived_type(expr, dialect=dialect, decimal=("d",)) == expected


@pytest.mark.parametrize("dialect", TIER1)
async def test_one_argument_round_is_zero_digits(dialect: str) -> None:
    one = await emit_lib(lib_query("round(lib.fh)"), dialect=dialect)
    assert one == await emit_lib(lib_query("round(lib.fh, 0)"), dialect=dialect)
