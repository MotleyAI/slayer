"""Spec: queries/casts › exponent-form numeric text casts to a DECIMAL exactly where the database cannot read it."""

from __future__ import annotations

import re
from decimal import Decimal
from typing import ClassVar

import duckdb
import pytest
from sqlglot import exp
from sqlglot.expressions.core import Expression

from slayer.sql.dialects.duckdb import DuckdbDialect
from slayer.sql.dialects.trino import TrinoDialect
from slayer.sql.dialects.tsql import TsqlDialect


class _NoTextExponent(DuckdbDialect):
    """DuckDB, read as Trino and SQL Server read text: no exponent in a cast to DECIMAL."""

    decimal_text_exponent: ClassVar[bool] = False

    def text_repeat(self, value: Expression, count: Expression) -> Expression:
        return exp.Anonymous(this="REPEAT", expressions=[value.copy(), count.copy()])


class _LambdaBound(_NoTextExponent):
    """Binds a value once, through a one-element ``list_transform``, as the Presto family does."""

    def bind(self, value: Expression, body: Expression, *, name: exp.Column) -> Expression:
        mapped = exp.Anonymous(this="list_transform", expressions=[
            exp.Array(expressions=[value.copy()]), exp.Lambda(this=body.copy(), expressions=[exp.to_identifier(name.name)]),
        ])
        return exp.Anonymous(this="list_extract", expressions=[mapped, exp.Literal.number(1)])


class _EmptyIntIsZero(_NoTextExponent):
    """Reads ``''``, ``'+'`` and ``'-'`` as INT 0, as SQL Server does."""

    def build_try_cast(self, value: Expression, to: exp.DataType) -> Expression:
        if to.this != exp.DataType.Type.INT:
            return super().build_try_cast(value, to)
        empty = exp.In(this=exp.Trim(this=value.copy()), expressions=[exp.Literal.string(s) for s in ("", "+", "-")])
        return exp.Case(ifs=[exp.If(this=empty, true=exp.Literal.number(0))], default=super().build_try_cast(value, to))


class _LambdaEmptyIntIsZero(_EmptyIntIsZero, _LambdaBound):
    """``_EmptyIntIsZero`` through the lambda bind."""


_BINDS = [_NoTextExponent, _LambdaBound]
_BIND_IDS = ["inline", "lambda"]


@pytest.fixture(params=_BINDS, ids=_BIND_IDS)
def dialect(request: pytest.FixtureRequest) -> _NoTextExponent:
    return request.param()


def _cast(dialect: _NoTextExponent, text: str, precision: int, scale: int, *, try_: bool = False) -> Expression:
    return dialect.build_decimal_cast(exp.Literal.string(text), exp.DataType.build(f"DECIMAL({precision}, {scale})"),
                                      precision=precision, scale=scale, source=None, try_=try_)


def _value(dialect: _NoTextExponent, text: str, precision: int, scale: int, *, try_: bool = False) -> object:
    row = duckdb.execute(f"SELECT {_cast(dialect, text, precision, scale, try_=try_).sql(dialect='duckdb')}").fetchone()
    assert row is not None
    return row[0]


def _failure(dialect: _NoTextExponent, text: str, precision: int, scale: int) -> str:
    statement = f"SELECT {_cast(dialect, text, precision, scale).sql(dialect='duckdb')}"
    with pytest.raises(duckdb.Error) as failed:
        duckdb.execute(statement)
    # DuckDB names the column a cast reads: here a lambda's parameter.
    first = re.sub(r" when casting from source column \S+$", "", str(failed.value).splitlines()[0])
    return re.sub(r"\d+", "0", re.sub(r"'[^']*'|\"[^\"]*\"", "''", first))


_PAD = "0" * 40
_EXACT = [
    ("9007199254740993e0", 20, 0, "9007199254740993"),
    ("12345e-2", 10, 2, "123.45"),
    ("1.2345e1", 10, 3, "12.345"),
    ("1.25e0", 5, 1, "1.3"),
    ("-1.5E3", 10, 0, "-1500"),
    ("+2.5e-3", 10, 4, "0.0025"),
    (" .5e1 ", 5, 0, "5"),
    ("5.e2", 5, 0, "500"),
    ("1e-45", 10, 2, "0.00"),
    ("-0.00012e2", 10, 3, "-0.012"),
    ("12.3456e+1", 10, 2, "123.46"),
    ("12.5", 5, 0, "13"),
    # The pad's edges.
    ("1e-80", 10, 2, "0.00"),
    ("1" + "0" * 44 + "e-44", 10, 2, "1.00"),
    (f"0.{_PAD}1e45", 10, 2, "10000.00"),
    ("0e80", 10, 2, "0.00"),
    ("-0e-80", 10, 2, "0.00"),
    ("9e0", 1, 0, "9"),
    ("9.4e0", 1, 0, "9"),
    ("1e-40", 1, 0, "0"),
    ("1e-41", 1, 0, "0"),
    ("1e37", 38, 0, "1" + "0" * 37),
    ("1e-40", 38, 38, "0"),
    ("5e-39", 38, 38, "0." + "0" * 37 + "1"),
    ("4e-39", 38, 38, "0"),
    ("5e-41", 38, 38, "0"),
    # An exponent outside INT.
    ("1e-2147483649", 10, 2, "0.00"),
    ("1e-99999999999999999999", 10, 2, "0.00"),
    ("1e-000000000000000000001", 10, 2, "0.10"),
    ("1e+000000000000000000001", 10, 2, "10.00"),
]
_OVERFLOWS = [
    ("1e80", 10, 2), ("1e40", 1, 0), ("1e40", 38, 0), ("1e41", 38, 0), ("1e38", 38, 0), ("1e1", 1, 0), ("9.5e0", 1, 0),
    ("1e2147483648", 10, 2), ("1e99999999999999999999", 10, 2),
]


@pytest.mark.parametrize(("text", "precision", "scale", "value"), _EXACT)
def test_exponent_text_keeps_every_digit(dialect: _NoTextExponent, text: str, precision: int, scale: int,
                                         value: str) -> None:
    assert _value(dialect, text, precision, scale) == Decimal(value)
    assert _value(dialect, text, precision, scale, try_=True) == Decimal(value)


@pytest.mark.parametrize(("text", "precision", "scale"), _OVERFLOWS)
def test_try_cast_of_a_value_past_the_precision_is_null(dialect: _NoTextExponent, text: str, precision: int,
                                                         scale: int) -> None:
    assert _value(dialect, text, precision, scale, try_=True) is None


@pytest.mark.parametrize(("text", "precision", "scale"), _OVERFLOWS)
def test_cast_of_a_value_past_the_precision_fails_as_an_overflow_does(dialect: _NoTextExponent, text: str,
                                                                      precision: int, scale: int) -> None:
    assert _failure(dialect, text, precision, scale) == _failure(dialect, "1" + "0" * 40, precision, scale)


@pytest.mark.parametrize("text", ["abc", "1e", "1ex", "e1", ".e1", "+e1", "1.2.3e1", "+-1e1", "--1e1", "1-2e1"])
def test_try_cast_of_text_that_is_no_number_is_null(dialect: _NoTextExponent, text: str) -> None:
    assert _value(dialect, text, 10, 2, try_=True) is None


@pytest.mark.parametrize("cls", [_EmptyIntIsZero, _LambdaEmptyIntIsZero], ids=_BIND_IDS)
@pytest.mark.parametrize("text", ["1e", "1e-", "1e+", "1e 1"])
def test_an_exponent_without_digits_is_null_where_empty_text_reads_as_zero(cls: type[_NoTextExponent],
                                                                            text: str) -> None:
    assert _value(cls(), text, 10, 2, try_=True) is None


@pytest.mark.parametrize("cls", [_EmptyIntIsZero, _LambdaEmptyIntIsZero], ids=_BIND_IDS)
@pytest.mark.parametrize("text", ["1e", "1e-", "1e+", "1e 1"])
def test_cast_of_an_exponent_without_digits_refuses_the_text_as_written(cls: type[_NoTextExponent],
                                                                        text: str) -> None:
    statement = f"SELECT {_cast(cls(), text, 10, 2).sql(dialect='duckdb')}"
    with pytest.raises(duckdb.ConversionException, match=re.escape(f'"{text.upper()}"')):
        duckdb.execute(statement)


@pytest.mark.parametrize("try_", [False, True], ids=["cast", "try_cast"])
def test_null_text_casts_to_null(dialect: _NoTextExponent, try_: bool) -> None:
    null = exp.Cast(this=exp.Null(), to=exp.DataType.build("VARCHAR"))
    cast = dialect.build_decimal_cast(null, exp.DataType.build("DECIMAL(10, 2)"), precision=10, scale=2, source=None,
                                      try_=try_)
    assert duckdb.execute(f"SELECT {cast.sql(dialect='duckdb')}").fetchall() == [(None,)]


class _ConjoinedIntegerText(_NoTextExponent):
    """Integer text as a conjunction, as SQL Server's ``LIKE`` form is."""

    def integer_text(self, text: Expression) -> Expression:
        return exp.And(this=exp.NEQ(this=exp.Trim(this=text.copy()), expression=exp.Literal.string("")),
                       expression=super().integer_text(text))


@pytest.mark.parametrize("text", ["1ex", "1e1x", "1e-x"])
def test_cast_of_an_exponent_that_is_no_integer_fails_where_integer_text_is_a_conjunction(text: str) -> None:
    """The cast refuses the text as written, never a shifted reading of it."""
    statement = f"SELECT {_cast(_ConjoinedIntegerText(), text, 10, 2).sql(dialect='duckdb')}"
    with pytest.raises(duckdb.ConversionException, match=re.escape(f'"{text.upper()}"')):
        duckdb.execute(statement)
    assert _value(_ConjoinedIntegerText(), text, 10, 2, try_=True) is None


@pytest.mark.parametrize("text", ["e1", "1.2.3e1", "+-1e1"])
def test_cast_of_an_exponent_without_a_number_fails(dialect: _NoTextExponent, text: str) -> None:
    statement = f"SELECT {_cast(dialect, text, 10, 2).sql(dialect='duckdb')}"
    with pytest.raises(duckdb.ConversionException):
        duckdb.execute(statement)


@pytest.mark.parametrize("dialect", [TrinoDialect(), TsqlDialect()], ids=["trino", "tsql"])
def test_exponent_text_never_reads_through_a_float(dialect: TrinoDialect | TsqlDialect) -> None:
    to = exp.DataType.build("DECIMAL(20, 0)")
    cast = dialect.build_decimal_cast(exp.Literal.string("9007199254740993e0"), to, precision=20, scale=0,
                                      source=None, try_=False)
    assert not any(isinstance(n, exp.DataType) and n.this in exp.DataType.FLOAT_TYPES for n in cast.walk())


@pytest.mark.parametrize("try_", [False, True], ids=["cast", "try_cast"])
def test_sql_server_cast_needs_no_2022_function(try_: bool) -> None:
    """SQL Server 2019 has no ``GREATEST`` / ``LEAST``."""
    to = exp.DataType.build("DECIMAL(10, 2)")
    cast = TsqlDialect().build_decimal_cast(exp.column("t"), to, precision=10, scale=2, source=None, try_=try_)
    names = {n.name.upper() for n in cast.find_all(exp.Anonymous)}
    names |= {type(n).__name__.upper() for n in cast.find_all(exp.Greatest, exp.Least)}
    assert not names & {"GREATEST", "LEAST"}, cast.sql(dialect="tsql")
