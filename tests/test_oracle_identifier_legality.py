"""Every identifier SLayer emits for Oracle is one Oracle reads (spec: sql/statement-assembly › An emitted identifier
is one the database reads)."""

from __future__ import annotations

import re
from collections.abc import Callable
from typing import ClassVar

import pytest
import sqlglot
from sqlglot import exp
from sqlglot.dialects.dialect import Dialect

import slayer.sql.dialects as dialects
from slayer.core.query import SlayerQuery
from slayer.database.client import render_type_probe, sql_dataset_trial_query
from slayer.sql.dialects import SQLGLOT_NAMES, OracleDialect, PostgresDialect, get_dialect
from tests._dev2101_fixtures import emit

#: A name Oracle reads unquoted: a letter of any script, then letters, digits, ``_``, ``$``, ``#``.
_ORACLE_PLAIN = re.compile(r"[^\W\d_][\w$#]*")
_UNREADABLE = ["_x", "__X", "$x", "#x", "1x"]
_READABLE = ["a", "Ab", "x$y", "x#y", "ünï"]


def unreadable_unquoted(sql: str) -> list[str]:
    """Every unquoted identifier in ``sql`` (parsed as Oracle) that Oracle cannot read unquoted."""
    return [i.name for i in sqlglot.parse_one(sql, dialect="oracle").find_all(exp.Identifier)
            if not i.quoted and not _ORACLE_PLAIN.fullmatch(i.name)]


def _ident(name: str, *, quoted: bool = False) -> exp.Identifier:
    return exp.Identifier(this=name, quoted=quoted)


def _column(name: str) -> exp.Select:
    return exp.select(exp.Column(this=_ident(name))).from_("t")


def _qualifier(name: str) -> exp.Select:
    return exp.select(exp.Column(this=_ident("c"), table=_ident(name))).from_("t")


def _table_alias(name: str) -> exp.Select:
    table = exp.Table(this=_ident("t"), alias=exp.TableAlias(this=_ident(name)))
    return exp.select(exp.Column(this=_ident("c"), table=_ident(name))).from_(table)


def _derived_alias(name: str) -> exp.Select:
    derived = exp.Subquery(this=exp.select("c").from_("t"), alias=exp.TableAlias(this=_ident(name)))
    return exp.select(exp.Column(this=_ident("c"), table=_ident(name))).from_(derived)


def _cte_name(name: str) -> exp.Select:
    outer = exp.select(exp.Column(this=_ident("c"), table=_ident(name))).from_(exp.Table(this=_ident(name)))
    return outer.with_(exp.TableAlias(this=_ident(name)), as_=exp.select("c").from_("t"))


#: Position → (statement builder, occurrences of the name it holds).
_POSITIONS: dict[str, tuple[Callable[[str], exp.Select], int]] = {
    "column": (_column, 1),
    "qualifier": (_qualifier, 1),
    "table_alias": (_table_alias, 2),
    "derived_alias": (_derived_alias, 2),
    "cte_name": (_cte_name, 3),
}


def _oracle_class() -> type[Dialect]:
    return type(Dialect.get_or_raise("oracle"))


# --------------------------------------------------------------------------- #
# The checker itself
# --------------------------------------------------------------------------- #
def test_checker_finds_unquoted_unreadable_names() -> None:
    assert sorted(unreadable_unquoted("SELECT _x FROM t _outer")) == ["_outer", "_x"]


def test_checker_passes_quoted_and_plain_names() -> None:
    assert unreadable_unquoted('SELECT "_x", a FROM t o') == []


# --------------------------------------------------------------------------- #
# Render level: every direct ``tree.sql(dialect="oracle")``
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("position", sorted(_POSITIONS))
@pytest.mark.parametrize("name", _UNREADABLE)
def test_every_name_oracle_cannot_read_unquoted_is_quoted_as_written(name: str, position: str) -> None:
    build, occurrences = _POSITIONS[position]
    sql = build(name).sql(dialect="oracle")
    assert sql.count(f'"{name}"') == occurrences, sql
    assert unreadable_unquoted(sql) == []


@pytest.mark.parametrize("position", sorted(_POSITIONS))
@pytest.mark.parametrize("name", _READABLE)
def test_a_name_oracle_reads_unquoted_is_emitted_as_today(name: str, position: str) -> None:
    build, occurrences = _POSITIONS[position]
    sql = build(name).sql(dialect="oracle")
    assert f'"{name}"' not in sql
    assert len(re.findall(rf"(?<![\w$#]){re.escape(name)}(?![\w$#])", sql)) == occurrences, sql


def test_an_already_quoted_name_stays_quoted() -> None:
    sql = exp.select(exp.Column(this=_ident("_x", quoted=True))).from_("t").sql(dialect="oracle")
    assert sql == 'SELECT "_x" FROM t'


def test_function_names_are_not_quoted() -> None:
    sql = sqlglot.parse_one("SELECT COUNT(a), NVL(a, 0) FROM t", dialect="oracle").sql(dialect="oracle")
    assert sql == "SELECT COUNT(a), NVL(a, 0) FROM t"


@pytest.mark.parametrize("position", sorted(_POSITIONS))
@pytest.mark.parametrize("name", ["_x", "__X", "_outer"])
@pytest.mark.parametrize("dialect", [d for d in SQLGLOT_NAMES if d != "oracle"])
def test_other_dialects_are_unchanged(dialect: str, name: str, position: str, monkeypatch: pytest.MonkeyPatch) -> None:
    tree = _POSITIONS[position][0](name)
    emitted = tree.sql(dialect=dialect)
    cls = type(Dialect.get_or_raise(dialect))
    monkeypatch.setattr(cls, "can_quote", getattr(cls.can_quote, "__wrapped__", cls.can_quote))
    assert emitted == tree.sql(dialect=dialect)


# --------------------------------------------------------------------------- #
# The installer
# --------------------------------------------------------------------------- #
def test_oracle_declares_its_unquoted_name_rule() -> None:
    rule = OracleDialect.unquoted_name
    assert rule is not None
    assert all(rule.fullmatch(n) for n in _READABLE)
    assert not any(rule.fullmatch(n) for n in _UNREADABLE)
    assert PostgresDialect.unquoted_name is None


def test_installing_twice_wraps_once() -> None:
    cls = _oracle_class()
    before = cls.can_quote
    assert hasattr(before, "__wrapped__")
    dialects.install_unquoted_name_rules([OracleDialect()])
    assert cls.can_quote is before
    assert _column("_x").sql(dialect="oracle") == 'SELECT "_x" FROM t'


class _RuledPostgres(PostgresDialect):
    unquoted_name: ClassVar[re.Pattern[str] | None] = re.compile(r"[a-z]+")


def test_a_dialect_without_the_quoting_hook_fails_installation(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delattr(Dialect, "can_quote")
    ruled = [_RuledPostgres()]
    with pytest.raises(Exception, match="can_quote"):
        dialects.install_unquoted_name_rules(ruled)


# --------------------------------------------------------------------------- #
# Query shapes
# --------------------------------------------------------------------------- #
def _has(sql: str, name: str) -> bool:
    return re.search(rf'(?<![\w$#]){re.escape(name)}', sql) is not None


async def test_a_grouped_query_ordered_by_a_window() -> None:
    sql = await emit(SlayerQuery.model_validate({
        "population": "orders", "dimensions": ["orders.status"],
        "metrics": [{"metric": "sum(orders.amount)", "alias": "m"}],
        "order": [{"field": "max(ROW_NUMBER() OVER (ORDER BY orders.amount))", "direction": "desc"}],
    }), dialect="oracle")
    for name in ('"_cm_orders_windows"', '"_stage_inner"', '"_outer"', '"__slayer_id_', '"__slayer_w_'):
        assert _has(sql, name), (name, sql)
    assert unreadable_unquoted(sql) == []


async def test_a_semi_join_under_a_filter() -> None:
    sql = await emit(SlayerQuery.model_validate({
        "population": "orders", "metrics": [{"metric": "count(customers.id)", "alias": "m"}],
        "filters": ["orders.status = 'paid'", "customers.tier = 'gold'"],
    }), dialect="oracle")
    assert "EXISTS" in sql
    assert _has(sql, '"_cm_orders__customers__id_count"'), sql
    assert unreadable_unquoted(sql) == []


async def test_a_multi_stage_query() -> None:
    sql = await emit([
        SlayerQuery.model_validate({"name": "s1", "population": "orders", "dimensions": ["orders.status"],
                                    "metrics": [{"metric": "sum(orders.amount)", "alias": "total"}]}),
        SlayerQuery.model_validate({"population": "s1", "metrics": [{"metric": "max(s1.total)", "alias": "m"}]}),
    ], dialect="oracle")
    for name in ('"__slayer_stage_s1', '"_stage_inner"'):
        assert _has(sql, name), (name, sql)
    assert unreadable_unquoted(sql) == []


async def test_a_first_ranked_pick() -> None:
    sql = await emit(SlayerQuery.model_validate({
        "population": "orders", "dimensions": ["orders.region"],
        "metrics": [{"metric": "first(orders.amount)", "alias": "m"}],
    }), dialect="oracle")
    for name in ('"_ranked_src"', '"_ranked_rn"', '"_ranked_key"', '"_base"'):
        assert _has(sql, name), (name, sql)
    assert unreadable_unquoted(sql) == []


# --------------------------------------------------------------------------- #
# Statements run besides the query
# --------------------------------------------------------------------------- #
def test_a_type_probe_quotes_its_minted_alias() -> None:
    probe = render_type_probe(sqlglot.parse_one("SELECT a FROM t", dialect="oracle"), dialect=get_dialect("oracle"))
    assert '"_types"' in probe.sql
    assert unreadable_unquoted(probe.sql) == []


@pytest.mark.parametrize("columns", [True, False], ids=["columns", "measures"])
def test_a_validation_wrap_quotes_its_minted_names(columns: bool) -> None:
    sql = sql_dataset_trial_query("SELECT a FROM t", dialect=get_dialect("oracle"), columns=columns).sql(
        dialect="oracle")
    assert '"_sd_validate"' in sql
    assert unreadable_unquoted(sql) == []
