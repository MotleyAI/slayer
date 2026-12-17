"""How each Tier-1 dialect renders ``Decimal`` sums, the fixed-decimal cast, fractional literals and the rounded
quotient (spec: queries/exact-decimals)."""

from __future__ import annotations

from typing import Any

import pytest
import sqlglot
from sqlglot import exp
from sqlglot.expressions.core import Expression

from tests._exact_decimal_fixtures import TIER1, d, emit, m, q

_T = exp.DataType.Type
_FLOATING = (_T.DOUBLE, _T.FLOAT)
_DECIMAL = (_T.DECIMAL, _T.BIGDECIMAL)


def tree(sql: str, *, dialect: str) -> Expression:
    parsed = sqlglot.parse_one(sql, dialect=dialect)
    assert isinstance(parsed, Expression)
    return parsed


def float_casts(node: Expression) -> list[exp.Cast]:
    return [c for c in node.find_all(exp.Cast) if c.to.this in _FLOATING]


def params(data_type: exp.DataType) -> list[int]:
    return [int(p.this.name) if isinstance(p, exp.DataTypeParam) else int(p.name) for p in data_type.expressions]


def literal_args(call: Expression) -> list[Any]:
    return [a.name for a in call.iter_expressions() if isinstance(a, exp.Literal)]


@pytest.mark.parametrize("dialect", TIER1)
async def test_a_decimal_sum_has_no_float_cast(dialect: str) -> None:
    sql = await emit(q(metrics=[m("sum(big.amount)")]), dialect=dialect)
    assert float_casts(tree(sql, dialect=dialect)) == [], sql


@pytest.mark.parametrize("dialect", TIER1)
async def test_a_declared_decimal_casts_to_precision_38_scale_9(dialect: str) -> None:
    sql = await emit(q(metrics=[m("avg(big.small)", "a", datatype="Decimal")]), dialect=dialect)
    parsed = tree(sql, dialect=dialect)
    if dialect == "sqlite":
        calls = [f for f in parsed.find_all(exp.Anonymous) if literal_args(f)[-2:] == ["38", "9"]]
        assert calls, sql
        return
    casts = [c for c in parsed.find_all(exp.Cast) if c.to.this is _T.DECIMAL]
    if dialect == "bigquery":
        assert [params(c.to) for c in casts] == [[]], sql
        return
    fixed = [c for c in casts if params(c.to) == [38, 9]]
    assert len(fixed) == 1, sql
    if dialect == "clickhouse":
        rounds = [r for r in fixed[0].this.find_all(exp.Round) if r.args.get("decimals") is not None
                  and r.args["decimals"].name == "9"]
        assert rounds, sql


@pytest.mark.parametrize("dialect", TIER1)
async def test_a_fractional_literal_takes_part_exactly(dialect: str) -> None:
    sql = await emit(q(dimensions=[d("big.small * 1.5")]), dialect=dialect)
    parsed = tree(sql, dialect=dialect)
    assert float_casts(parsed) == [], sql
    bare = [lit for lit in parsed.find_all(exp.Literal) if not lit.is_string and lit.name == "1.5"]
    if dialect in ("clickhouse", "bigquery"):
        assert bare == [], sql
        assert [lit for lit in parsed.find_all(exp.Literal) if lit.is_string and lit.name == "1.5"], sql


@pytest.mark.parametrize("dialect", TIER1)
@pytest.mark.parametrize("function", ["round", "trunc"])
async def test_the_rounded_quotient_divides_in_decimal(dialect: str, function: str) -> None:
    sql = await emit(q(metrics=[m(f"{function}(sum(big.small) / sum(big.qty), 2)")]), dialect=dialect)
    parsed = tree(sql, dialect=dialect)
    assert float_casts(parsed) == [], sql
    divisions = list(parsed.find_all(exp.Div))
    if dialect == "sqlite":
        assert divisions == [], sql
        return
    if dialect == "duckdb":
        assert list(parsed.find_all(exp.IntDiv)), sql
        assert [c for c in parsed.find_all(exp.Cast) if c.to.this is _T.INT128], sql
        return
    dividends = [div.this for div in divisions if isinstance(div.this, exp.Cast) and div.this.to.this in _DECIMAL]
    assert dividends, sql
    for dividend in dividends:
        scale = params(dividend.to)
        assert dividend.to.this is _T.BIGDECIMAL if dialect == "bigquery" else scale[1] >= 12, sql


async def test_a_clickhouse_product_is_widened_to_decimal256() -> None:
    sql = await emit(q(dimensions=[d("big.amount * big.amount")]), dialect="clickhouse")
    widths = [params(c.to)[0] for c in tree(sql, dialect="clickhouse").find_all(exp.Cast) if c.to.this is _T.DECIMAL]
    assert 76 in widths, sql


async def test_a_clickhouse_remainder_takes_operands_of_one_scale() -> None:
    sql = await emit(q(dimensions=[d("big.small % 3")]), dialect="clickhouse")
    select = tree(sql, dialect="clickhouse")
    assert isinstance(select, exp.Select)
    mod = select.selects[0].find(exp.Mod)
    assert mod is not None, sql
    assert mod.this.find(exp.Column) is not None, sql
    assert mod.expression.find(exp.Column) is not None, sql
