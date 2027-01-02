"""Spec: queries/casts › a text-to-DECIMAL cast's SQL grows linearly with its input."""

from __future__ import annotations

import pytest
import sqlglot
from sqlglot import exp
from sqlglot.expressions.core import Expression

from slayer.sql.dialects import dialect_for_ds_type
from slayer.sql.dialects.base import SqlDialect
from tests._cast_fixtures import CAST_MATRIX, many_decimal_cast_metrics
from tests._dev2101_fixtures import emit, q

_SENTINEL = "sentinel_col"
_TO = exp.DataType.build("DECIMAL(10, 2)")
_LAMBDA_FAMILY = ("trino", "presto", "athena")
#: (datasource type, TRY_CAST) whose cast holds its input a fixed number of times.
_INLINE_CASTS = [("tsql", False), ("tsql", True), ("redshift", True)]
_MAX_INLINE_COPIES = 300
_LAMBDA_CAST_BUDGET = 8_000
_INLINE_CAST_BUDGET = 20_000
_MATRIX_BUDGET = 250_000
_TRINO_QUERY_LIMIT = 1_000_000


def _cast(dialect: SqlDialect, value: Expression, *, try_: bool) -> Expression:
    return dialect.build_decimal_cast(value, _TO.copy(), precision=10, scale=2, source=None, try_=try_)


def _cast_sql(dialect: SqlDialect, value: Expression, *, try_: bool) -> str:
    return _cast(dialect, value, try_=try_).sql(dialect=dialect.sqlglot_name)


@pytest.mark.parametrize("ds_type", _LAMBDA_FAMILY)
@pytest.mark.parametrize("try_", [False, True], ids=["cast", "try_cast"])
def test_presto_family_cast_holds_its_input_once(ds_type: str, try_: bool) -> None:
    dialect = dialect_for_ds_type(ds_type)
    cast = _cast(dialect, exp.column(_SENTINEL), try_=try_)
    sql = cast.sql(dialect=dialect.sqlglot_name)
    assert sql.count(_SENTINEL) == 1, sql
    assert len(sql) <= _LAMBDA_CAST_BUDGET, len(sql)
    assert any(lit.this == "%e%" for lit in cast.find_all(exp.Literal)), sql
    to_decimal = [c for c in cast.find_all(exp.Cast, exp.TryCast) if c.to == _TO]
    assert len(to_decimal) >= 2, sql
    sqlglot.parse_one(sql, read=dialect.sqlglot_name)


def _copies(dialect: SqlDialect, base: Expression, *, try_: bool) -> int:
    """How many characters the cast's SQL grows by per character the input grows by."""
    def sized(n: int) -> int:
        grown = base.copy()
        for column in grown.find_all(exp.Column):
            if column.name == _SENTINEL:
                column.set("this", exp.to_identifier(_SENTINEL + "x" * n))
        return len(_cast_sql(dialect, grown, try_=try_))

    growth = sized(100) - sized(0)
    assert growth % 100 == 0, growth
    return growth // 100


@pytest.mark.parametrize(("ds_type", "try_"), _INLINE_CASTS, ids=[f"{d}-{'try' if t else 'cast'}" for d, t in _INLINE_CASTS])
def test_inline_cast_grows_linearly_with_its_input(ds_type: str, try_: bool) -> None:
    dialect = dialect_for_ds_type(ds_type)
    column = exp.column(_SENTINEL)
    wrapped = exp.Concat(expressions=[exp.Upper(this=exp.column(_SENTINEL)), exp.Literal.string("y")])
    by_column, by_call = _copies(dialect, column, try_=try_), _copies(dialect, wrapped, try_=try_)
    assert by_column == by_call
    assert by_column <= _MAX_INLINE_COPIES, by_column


@pytest.mark.parametrize(("ds_type", "try_"), _INLINE_CASTS, ids=[f"{d}-{'try' if t else 'cast'}" for d, t in _INLINE_CASTS])
def test_inline_cast_fits_its_size_budget(ds_type: str, try_: bool) -> None:
    sql = _cast_sql(dialect_for_ds_type(ds_type), exp.column(_SENTINEL), try_=try_)
    assert len(sql) <= _INLINE_CAST_BUDGET, len(sql)


def _projection(sql: str, *, alias: str, dialect: str) -> Expression:
    select = sqlglot.parse_one(sql, read=dialect).find(exp.Select)
    assert select is not None, sql
    return next(p for p in select.expressions if p.alias_or_name == alias)


@pytest.mark.parametrize("ds_type", _LAMBDA_FAMILY)
async def test_a_dimension_cast_reads_its_column_once(ds_type: str) -> None:
    sql = await emit(q(dimensions=[{"field": "CAST(orders.status AS DECIMAL(10,2))", "alias": "v"}]), dialect=ds_type)
    projection = _projection(sql, alias="v", dialect=dialect_for_ds_type(ds_type).sqlglot_name)
    assert [c.name for c in projection.find_all(exp.Column)].count("status") == 1, sql


async def test_the_cast_matrix_fits_one_trino_query() -> None:
    metrics = [{"metric": f"max({c.expr})", "alias": f"c{i}"} for i, c in enumerate(CAST_MATRIX)]
    sql = await emit(q(metrics=metrics), dialect="trino")
    assert len(sql) < _MATRIX_BUDGET, len(sql)


async def test_sixty_text_to_decimal_casts_fit_one_trino_query() -> None:
    sql = await emit(q(metrics=many_decimal_cast_metrics(dataset="orders")), dialect="trino")
    assert len(sql) < _TRINO_QUERY_LIMIT, len(sql)
