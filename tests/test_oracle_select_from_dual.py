"""A SELECT without a FROM reads Oracle's ``dual`` (spec: sql/statement-assembly › A SELECT without a FROM reads the
database's one-row table)."""

from __future__ import annotations

import pytest
import sqlglot
from sqlglot import exp
from sqlglot.dialects.dialect import Dialect
from sqlglot.generator import _DISPATCH_CACHE

import slayer.sql.dialects as dialects
from slayer.core.query import SlayerQuery
from slayer.sql.dialects import SQLGLOT_NAMES, OracleDialect, PostgresDialect
from tests._dev2101_fixtures import emit

#: Statement → its Oracle rendering.
_ONE_ROW = '(SELECT 1 AS "__slayer_one" FROM SYS.DUAL)'
_FROMLESS = {
    "SELECT 1 AS x": f"SELECT 1 AS x FROM {_ONE_ROW}",
    "WITH a AS (SELECT 1 AS p) SELECT a.p FROM a": f"WITH a AS (SELECT 1 AS p FROM {_ONE_ROW}) SELECT a.p FROM a",
    "SELECT 1 AS x UNION ALL SELECT 2 AS x": f"SELECT 1 AS x FROM {_ONE_ROW} UNION ALL SELECT 2 AS x FROM {_ONE_ROW}",
    "SELECT (SELECT 1) AS x FROM t": f"SELECT (SELECT 1 FROM {_ONE_ROW}) AS x FROM t",
}


def _select_transform(dialect: str) -> object:
    return Dialect.get_or_raise(dialect).generator_class.TRANSFORMS.get(exp.Select)


@pytest.mark.parametrize("statement", sorted(_FROMLESS))
def test_every_select_without_a_from_reads_dual_on_oracle(statement: str) -> None:
    assert sqlglot.parse_one(statement).sql(dialect="oracle") == _FROMLESS[statement]


def test_a_select_with_a_from_is_unchanged() -> None:
    assert sqlglot.parse_one("SELECT a FROM t").sql(dialect="oracle") == "SELECT a FROM t"


@pytest.mark.parametrize("statement", sorted(_FROMLESS))
@pytest.mark.parametrize("dialect", [d for d in SQLGLOT_NAMES if d != "oracle"])
def test_other_dialects_keep_a_select_without_a_from(
    dialect: str, statement: str, monkeypatch: pytest.MonkeyPatch,
) -> None:
    tree = sqlglot.parse_one(statement)
    emitted = tree.sql(dialect=dialect)
    gen = Dialect.get_or_raise(dialect).generator_class
    transform = gen.TRANSFORMS.get(exp.Select)
    if transform is not None:
        monkeypatch.setattr(gen, "TRANSFORMS", {**gen.TRANSFORMS,
                                                exp.Select: getattr(transform, "__wrapped__", transform)})
    assert emitted == tree.sql(dialect=dialect)


def test_an_oracle_render_leaves_the_tree_unchanged() -> None:
    tree = sqlglot.parse_one("SELECT 1 AS x")
    assert tree.sql(dialect="oracle") == _FROMLESS["SELECT 1 AS x"]
    assert tree.args.get("from_") is None
    assert tree.sql(dialect="postgres") == "SELECT 1 AS x"


def test_oracle_declares_a_select_needs_a_from() -> None:
    assert OracleDialect.select_needs_from is True
    assert PostgresDialect.select_needs_from is False


def test_installing_twice_wraps_once() -> None:
    before = _select_transform("oracle")
    assert hasattr(before, "__wrapped__")
    dialects.install_select_needs_from([OracleDialect()])
    assert _select_transform("oracle") is before
    assert sqlglot.parse_one("SELECT 1").sql(dialect="oracle") == f"SELECT 1 FROM {_ONE_ROW}"


@pytest.mark.parametrize("outer", ["dummy", '"1"'])
def test_an_outer_column_stays_unbound_inside_the_subquery(outer: str) -> None:
    sql = sqlglot.parse_one(f"SELECT (SELECT {outer}) AS r FROM t", dialect="oracle").sql(dialect="oracle")
    assert sql == f"SELECT (SELECT {outer} FROM {_ONE_ROW}) AS r FROM t"
    name = exp.to_identifier(outer.strip('"')).name
    (inner,) = [s for s in sqlglot.parse_one(sql, dialect="oracle").find_all(exp.Select) if name in s.named_selects]
    source = inner.args["from_"].this
    assert isinstance(source, exp.Subquery), sql
    assert name.casefold() not in {n.casefold() for n in source.this.named_selects}, sql


def test_the_one_row_column_avoids_the_statements_names() -> None:
    sql = sqlglot.parse_one('SELECT 1 AS "__slayer_one"', dialect="oracle").sql(dialect="oracle")
    assert sql == 'SELECT 1 AS "__slayer_one" FROM (SELECT 1 AS "__slayer_one_1" FROM SYS.DUAL)'


def test_a_cte_named_dual_does_not_capture_the_one_row_source() -> None:
    sql = sqlglot.parse_one("WITH dual AS (SELECT a FROM t) SELECT (SELECT 1) AS r FROM dual").sql(dialect="oracle")
    assert sql == f"WITH dual AS (SELECT a FROM t) SELECT (SELECT 1 FROM {_ONE_ROW}) AS r FROM dual"


def test_installing_after_an_oracle_render_still_reads_dual() -> None:
    gen = Dialect.get_or_raise("oracle").generator_class
    installed = gen.TRANSFORMS
    gen.TRANSFORMS = {**installed, exp.Select: installed[exp.Select].__wrapped__}
    _DISPATCH_CACHE.pop(gen, None)
    try:
        assert sqlglot.parse_one("SELECT 1").sql(dialect="oracle") == "SELECT 1"
        dialects.install_select_needs_from([OracleDialect()])
        assert sqlglot.parse_one("SELECT 1").sql(dialect="oracle") == f"SELECT 1 FROM {_ONE_ROW}"
    finally:
        gen.TRANSFORMS = installed
        _DISPATCH_CACHE.pop(gen, None)


async def test_a_semi_join_querys_placeholder_reads_dual() -> None:
    sql = await emit(SlayerQuery.model_validate({
        "population": "orders", "metrics": [{"metric": "count(customers.id)", "alias": "m"}],
        "filters": ["orders.status = 'paid'", "customers.tier = 'gold'"],
    }), dialect="oracle")
    placeholders = [s for s in sqlglot.parse_one(sql, dialect="oracle").find_all(exp.Select)
                    if "_placeholder" in s.named_selects]
    assert placeholders, sql
    for select in placeholders:
        source = select.args.get("from_")
        assert source is not None, sql
        assert source.this.sql(dialect="oracle") == _ONE_ROW, sql
