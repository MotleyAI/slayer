"""``SqlDialect.bind``: a value computed once where the dialect can name it, else copied into each read."""

from __future__ import annotations

import duckdb
import pytest
import sqlglot
from sqlglot import exp
from sqlglot.expressions.core import Expression

from slayer.core.minting import may_be_minted
from slayer.sql.dialects.athena import AthenaDialect
from slayer.sql.dialects.base import SqlDialect, bind_name
from slayer.sql.dialects.postgres import PostgresDialect
from slayer.sql.dialects.presto import PrestoDialect
from slayer.sql.dialects.redshift import RedshiftDialect
from slayer.sql.dialects.trino import TrinoDialect
from slayer.sql.dialects.tsql import TsqlDialect

_INLINE = [PostgresDialect(), TsqlDialect(), RedshiftDialect()]
_LAMBDA = [TrinoDialect(), PrestoDialect(), AthenaDialect()]


def _names(tree: Expression) -> set[str]:
    return {c.name for c in tree.find_all(exp.Column)}


def _sum(*terms: Expression) -> Expression:
    out = terms[0]
    for t in terms[1:]:
        out = exp.Add(this=out, expression=t)
    return out


def test_bind_name_is_minted() -> None:
    assert may_be_minted(bind_name().name)


def test_bind_name_avoids_every_name_it_is_minted_within() -> None:
    first = bind_name()
    real = exp.column(first.name)
    assert bind_name(real).name.casefold() != first.name.casefold()


def test_nested_binds_get_distinct_names() -> None:
    outer = bind_name(exp.column("a"))
    inner = bind_name(exp.Length(this=outer.copy()), outer)
    assert inner.name != outer.name


@pytest.mark.parametrize("dialect", _INLINE, ids=lambda d: type(d).__name__)
def test_default_bind_copies_the_value_into_each_read(dialect: SqlDialect) -> None:
    value = exp.Add(this=exp.column("a"), expression=exp.Literal.number(1))
    name = bind_name(value)
    out = dialect.bind(value, _sum(name.copy(), name.copy(), name.copy()), name=name)
    sql = out.sql(dialect=dialect.sqlglot_name)
    assert [c.name for c in out.find_all(exp.Column)] == ["a"] * 3, sql


@pytest.mark.parametrize("dialect", _INLINE, ids=lambda d: type(d).__name__)
def test_default_bind_keeps_the_value_s_precedence(dialect: SqlDialect) -> None:
    value = exp.Add(this=exp.Literal.number(2), expression=exp.Literal.number(1))
    name = bind_name(value)
    out = dialect.bind(value, exp.Mul(this=name.copy(), expression=name.copy()), name=name)
    assert duckdb.execute(f"SELECT {out.sql(dialect='duckdb')}").fetchall() == [(9,)]


@pytest.mark.parametrize("dialect", [*_INLINE, *_LAMBDA], ids=lambda d: type(d).__name__)
def test_bind_replaces_only_its_name(dialect: SqlDialect) -> None:
    value = exp.column("a")
    name = bind_name(value, exp.column("b"))
    out = dialect.bind(value, exp.Add(this=name.copy(), expression=exp.column("b")), name=name)
    assert "b" in _names(out)
    if dialect in _INLINE:
        assert _names(out) == {"a", "b"}
        return
    reads = [c for c in out.find_all(exp.Column) if c.name == name.name]
    assert reads
    for read in reads:
        lam = read.find_ancestor(exp.Lambda)
        assert lam is not None and name.name in {p.name for p in lam.expressions}


@pytest.mark.parametrize("dialect", [*_INLINE, *_LAMBDA], ids=lambda d: type(d).__name__)
def test_bind_never_mutates_its_inputs(dialect: SqlDialect) -> None:
    value = exp.Upper(this=exp.column("a"))
    name = bind_name(value)
    body = exp.Concat(expressions=[name.copy(), exp.Literal.string("x"), name.copy()])
    before = (value.sql(), body.sql())
    out = dialect.bind(value, body, name=name)
    assert (value.sql(), body.sql()) == before
    for column in list(out.find_all(exp.Column)):
        column.set("this", exp.to_identifier("changed"))
    assert (value.sql(), body.sql()) == before


@pytest.mark.parametrize("dialect", [*_INLINE, *_LAMBDA], ids=lambda d: type(d).__name__)
def test_a_real_column_spelled_like_a_bind_name_is_left_alone(dialect: SqlDialect) -> None:
    real = exp.column(bind_name().name)
    name = bind_name(real)
    out = dialect.bind(real, exp.Add(this=name.copy(), expression=exp.Literal.number(1)), name=name)
    assert real.name in _names(out)


@pytest.mark.parametrize("dialect", _LAMBDA, ids=lambda d: type(d).__name__)
def test_presto_family_bind_holds_the_value_once_outside_its_lambda(dialect: SqlDialect) -> None:
    value = exp.Upper(this=exp.column("sentinel_col"))
    name = bind_name(value)
    out = dialect.bind(value, _sum(name.copy(), name.copy(), name.copy()), name=name)
    sql = out.sql(dialect=dialect.sqlglot_name)
    assert sql.count("sentinel_col") == 1, sql
    lambdas = list(out.find_all(exp.Lambda))
    assert lambdas, sql
    assert all("sentinel_col" not in _names(lam) for lam in lambdas), sql
    sqlglot.parse_one(sql, read=dialect.sqlglot_name)


@pytest.mark.parametrize("dialect", _LAMBDA, ids=lambda d: type(d).__name__)
def test_presto_family_nested_binds_read_their_own_names(dialect: SqlDialect) -> None:
    outer_value = exp.column("sentinel_col")
    outer = bind_name(outer_value)
    inner_value = exp.Length(this=outer.copy())
    inner = bind_name(inner_value, outer)
    inner_body = exp.Add(this=inner.copy(), expression=exp.Length(this=outer.copy()))
    out = dialect.bind(outer_value, dialect.bind(inner_value, inner_body, name=inner), name=outer)
    sql = out.sql(dialect=dialect.sqlglot_name)
    assert sql.count("sentinel_col") == 1, sql
    params = [p.name for lam in out.find_all(exp.Lambda) for p in lam.expressions]
    assert sorted(params) == sorted({outer.name, inner.name}), sql
    sqlglot.parse_one(sql, read=dialect.sqlglot_name)
