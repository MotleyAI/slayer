"""Tests for the SqlDialect base class default impls."""

from __future__ import annotations

import sqlglot
from sqlglot import exp
from sqlglot.expressions.core import Expression
from sqlglot.dialects.dialect import Dialect

import pytest

from slayer.core.enums import DataType, TimeGranularity
from slayer.core.errors import ExplainUnsupportedError
from slayer.sql.dialects import (
    _ALL_DIALECTS,
    ClickhouseDialect,
    DuckdbDialect,
    MysqlDialect,
    PostgresDialect,
    SnowflakeDialect,
    SqliteDialect,
    TsqlDialect,
)
from slayer.sql.dialects import base as base_mod
from slayer.sql.dialects.databricks import DatabricksDialect
from slayer.sql.dialects.oracle import OracleDialect
from slayer.sql.dialects.presto import PrestoDialect
from slayer.sql.dialects.redshift import RedshiftDialect
from slayer.sql.dialects.spark import SparkDialect
from slayer.sql.dialects.base import SqlDialect
from slayer.sql.dialects.bigquery import BigqueryDialect
from slayer.sql.dialects.trino import TrinoDialect
from tests._dev1965_fixtures import (
    assert_single_top_level_with,
    cumsum_chain,
    gen,
    outer_derived,
    outer_order,
    parse,
)


# build_date_trunc — default impl


def test_default_build_date_trunc_month() -> None:
    d = SqlDialect()
    col = exp.column("created_at", table="orders")
    out = d.build_date_trunc(col_expr=col, granularity=TimeGranularity.MONTH, operand=DataType.DATETIME)
    sql = out.sql(dialect=d.sqlglot_name)
    assert "DATE_TRUNC" in sql.upper()
    assert "MONTH" in sql.upper()


def test_default_build_date_trunc_casts_non_column_to_timestamp() -> None:
    """Non-column operands get an explicit timestamp CAST."""
    d = SqlDialect()
    literal_expr = exp.Literal.string("2025-01-01")
    out = d.build_date_trunc(col_expr=literal_expr, granularity=TimeGranularity.MONTH, operand=DataType.DATETIME)
    assert "CAST" in out.sql(dialect=d.sqlglot_name).upper()


def test_default_build_date_trunc_idempotent_on_already_cast() -> None:
    """Already-cast expressions don't get double-wrapped."""
    d = SqlDialect()
    cast_expr = exp.Cast(
        this=sqlglot.parse_one("'2025-01-01'", dialect="postgres"),
        to=exp.DataType.build("TIMESTAMP"),
    )
    out = d.build_date_trunc(col_expr=cast_expr, granularity=TimeGranularity.MONTH, operand=DataType.DATETIME)
    sql = out.sql(dialect=d.sqlglot_name)
    # one CAST inside the DATE_TRUNC, not two nested
    assert sql.upper().count("CAST") == 1


# build_date_add — default impl uses INTERVAL


def _date_add(count: int, unit: TimeGranularity) -> Expression:
    col = exp.column("orders.created_at")
    return SqlDialect().build_date_add(
        expr=col, count=exp.Literal.number(count), unit=unit, operand=DataType.DATETIME,
    )


def test_default_build_date_add_uses_interval_add() -> None:
    out = _date_add(3, TimeGranularity.DAY)
    assert isinstance(out, exp.Add)
    sql = out.sql(dialect="postgres").upper()
    assert "INTERVAL" in sql
    assert "DAY" in sql


def test_default_build_date_add_negative_uses_subtract() -> None:
    out = _date_add(-2, TimeGranularity.MONTH)
    assert isinstance(out, exp.Sub)
    # the magnitude is positive, sign is in the operator
    assert "INTERVAL '2 MONTH'" in out.sql(dialect="postgres").upper()


def test_default_build_date_add_quarter_normalizes_to_3_month() -> None:
    """Quarter→3*month normalization is preserved across every dialect."""
    sql = _date_add(1, TimeGranularity.QUARTER).sql(dialect="postgres").upper()
    assert "INTERVAL '3 MONTH'" in sql


# build_median / build_percentile — default impl is PERCENTILE_CONT WITHIN GROUP


def test_default_build_median_uses_percentile_cont() -> None:
    d = SqlDialect()
    inner = sqlglot.parse_one("amount", dialect="postgres")
    out = d.build_median(inner)
    sql = out.sql(dialect=d.sqlglot_name).upper()
    assert "PERCENTILE_CONT" in sql
    assert "WITHIN GROUP" in sql
    assert "0.5" in sql


def test_default_build_percentile_uses_percentile_cont() -> None:
    d = SqlDialect()
    out = d.build_percentile(p=exp.Literal.number("0.9"), col_expr=exp.column("amount"))
    sql = out.sql(dialect=d.sqlglot_name).upper()
    assert "PERCENTILE_CONT" in sql
    assert "WITHIN GROUP" in sql
    assert "0.9" in sql


def test_default_build_percentile_preserves_literal_string() -> None:
    """The p_str spelling is preserved verbatim (``0.50`` stays ``0.50``)."""
    d = SqlDialect()
    out = d.build_percentile(p=exp.Literal.number("0.50"), col_expr=exp.column("amount"))
    sql = out.sql(dialect=d.sqlglot_name)
    assert "0.50" in sql


def test_default_build_percentile_preserves_integer_p() -> None:
    """``p=1`` stays ``1``, not ``1.0``."""
    d = SqlDialect()
    out = d.build_percentile(p=exp.Literal.number("1"), col_expr=exp.column("amount"))
    sql = out.sql(dialect=d.sqlglot_name)
    # Either "1" alone (parenthesised by sqlglot) or "1)" — but never "1.0"
    assert "1.0" not in sql


def test_default_build_percentile_preserves_scientific_notation() -> None:
    """``5e-2`` must remain ``5e-2`` end-to-end."""
    d = SqlDialect()
    out = d.build_percentile(p=exp.Literal.number("5e-2"), col_expr=exp.column("amount"))
    assert "5e-2" in out.sql(dialect=d.sqlglot_name)


# build_stat_agg_1arg / build_covar_2arg — default impl is native


def test_default_build_stat_agg_1arg_emits_canonical_name() -> None:
    d = SqlDialect()
    out = d.build_stat_agg_1arg(agg_name="stddev_samp", col_expr=exp.column("amount"))
    sql = out.sql(dialect=d.sqlglot_name).upper()
    assert "STDDEV_SAMP" in sql or "STDDEV(" in sql  # Postgres native form


def test_default_build_covar_2arg_emits_native_corr() -> None:
    d = SqlDialect()
    out = d.build_covar_2arg(agg_name="corr", col_expr=exp.column("amount"), other_expr=exp.column("quantity"))
    sql = out.sql(dialect=d.sqlglot_name).upper()
    assert "CORR" in sql


def test_default_build_covar_2arg_emits_native_covar_samp() -> None:
    d = SqlDialect()
    out = d.build_covar_2arg(agg_name="covar_samp", col_expr=exp.column("amount"), other_expr=exp.column("quantity"))
    sql = out.sql(dialect=d.sqlglot_name).upper()
    assert "COVAR_SAMP" in sql


# should_use_native_log — default impl


def test_default_should_use_native_log_10_is_false() -> None:
    """The neutral ``LOG(10, x)``: a single-argument alias is a dialect's own spelling."""
    assert SqlDialect().should_use_native_log(10) is False


def test_default_should_use_native_log_2_is_false() -> None:
    assert SqlDialect().should_use_native_log(2) is False


def test_default_should_use_native_log_other_bases_false() -> None:
    """Only 10 and 2 are special-cased; other bases fall through to the canonical 2-arg ``LOG(base, x)`` form."""
    assert SqlDialect().should_use_native_log(3) is False


# rewrite_parsed_ast — default impl is identity


def test_default_rewrite_parsed_ast_is_identity() -> None:
    d = SqlDialect()
    tree = sqlglot.parse_one("SELECT json_extract(j, '$.k') FROM t", dialect="postgres")
    out = d.rewrite_parsed_ast(tree)
    # Same string in, same string out — base class does nothing
    assert out.sql(dialect="postgres") == tree.sql(dialect="postgres")


# register_udfs — default impl is no-op


def test_default_register_udfs_is_noop_via_spy_connection() -> None:
    """Default ``register_udfs`` is a no-op."""

    class _SpyConn:
        def __init__(self) -> None:
            self.calls: list[tuple[str, tuple, dict]] = []

        def __getattr__(self, name: str):
            def _record(*args, **kwargs):
                self.calls.append((name, args, kwargs))
                return None
            return _record

    spy = _SpyConn()
    SqlDialect().register_udfs(spy)
    assert spy.calls == [], (
        f"Default register_udfs must be a no-op; got calls: {spy.calls!r}"
    )


# explain_statements — default impl from the prefix field


def test_default_explain_statements_use_prefix() -> None:
    """Base class defaults to ``"EXPLAIN"`` prefix."""
    assert SqlDialect().explain_statements("SELECT 1").statement == "EXPLAIN SELECT 1"


def test_bigquery_explain_statements_raise() -> None:
    """BigQuery has no EXPLAIN, so ``explain_statements`` raises."""
    d = BigqueryDialect()
    with pytest.raises(ExplainUnsupportedError):
        d.explain_statements("SELECT 1")


# Pydantic v2 frozen instance — defensive


def test_dialect_instances_are_frozen() -> None:
    """Dialect instances are frozen so cached singletons can't drift."""
    d = SqlDialect()
    with pytest.raises((TypeError, ValueError)):
        d.sqlglot_name = "mutated"  # type: ignore[misc]


# Oracle log-native flags (sanity check the base-class field overrides)


def test_oracle_overrides_log10_and_log2_to_false() -> None:
    d = OracleDialect()
    assert d.should_use_native_log(10) is False
    assert d.should_use_native_log(2) is False


# Outer wrap over a transform chain (postgres): the chain's WITH sits on the
# statement; the public projection reads the ``_outer`` derived table.

_DESC_CREATED = [{"field": "orders.created_at", "direction": "desc"}]


async def test_chain_outer_wrap_basic_shape() -> None:
    """``SELECT <quoted public> FROM (<chain final select>) AS _outer``."""
    top = parse(await gen(cumsum_chain(), dialect="postgres"), "postgres")
    assert [e.sql(dialect="postgres") for e in top.expressions] == [
        '"orders.created_at"', '"running"',
    ]
    assert "orders.amount_sum" in outer_derived(top).named_selects


async def test_chain_outer_wrap_hoists_the_chain_with() -> None:
    """The chain's CTEs sit on the statement, never inside the derived table."""
    assert_single_top_level_with(await gen(cumsum_chain(), dialect="postgres"), "postgres")


async def test_chain_outer_wrap_with_order() -> None:
    """ORDER BY rides on the outer statement."""
    top = parse(await gen(cumsum_chain(order=_DESC_CREATED), dialect="postgres"), "postgres")
    assert top.args.get("order") is not None
    assert outer_derived(top).args.get("order") is None


async def test_chain_outer_wrap_hidden_order_by_names_the_carried_alias() -> None:
    """A non-projected sort key resolves to the alias the chain carries."""
    sql = await gen(cumsum_chain(order=[{"field": "max(orders.amount)", "direction": "desc"}]),
                    dialect="postgres")
    assert outer_order(sql, "postgres") == [("orders.amount_max", "", True)], sql


# rewrite_target_ast default is identity (only Postgres overrides).


def test_base_rewrite_target_ast_is_identity_for_round() -> None:
    d = SqlDialect()
    tree = sqlglot.parse_one("ROUND(x, 2)", dialect="postgres")
    before = tree.sql(dialect="postgres")
    after = d.rewrite_target_ast(tree).sql(dialect="postgres")
    assert before == after


def test_duckdb_and_sqlite_rewrite_target_ast_leave_round_uncast() -> None:
    for d in (DuckdbDialect(), SqliteDialect()):
        tree = sqlglot.parse_one("ROUND(x, 2)", dialect="postgres")
        out = d.rewrite_target_ast(tree).sql(dialect=d.sqlglot_name).upper()
        assert "CAST(" not in out


# backslash_escapes_strings — dialect-aware Mode-A {var} escaping

# Pin the expected backslash-escaping regime for every dialect class. This is
# the single source of truth the {var} escaping keys off, DERIVED from
# sqlglot's tokenizer (SqlDialect.backslash_escapes_strings). Freezing the
# expected value here means a sqlglot upgrade that shifts a dialect's string
# escaping fails THIS test loudly for review rather than silently changing how
# {var} values are escaped in generated SQL.
#
# Standard (backslash is an ordinary literal char → only '' doubling):
#   sqlite, postgres, duckdb, tsql, trino, presto, oracle
# Backslash-escaping (a backslash escapes the next char in a string literal):
#   mysql, clickhouse, snowflake, redshift, bigquery, databricks, spark
_BACKSLASH_ESCAPES_PINS = [
    (SqliteDialect(), False),
    (PostgresDialect(), False),
    (DuckdbDialect(), False),
    (TsqlDialect(), False),
    (TrinoDialect(), False),
    (PrestoDialect(), False),
    (OracleDialect(), False),
    (MysqlDialect(), True),
    (ClickhouseDialect(), True),
    (SnowflakeDialect(), True),
    (RedshiftDialect(), True),
    (BigqueryDialect(), True),
    (DatabricksDialect(), True),
    (SparkDialect(), True),
]


@pytest.mark.parametrize(
    "dialect,expected",
    _BACKSLASH_ESCAPES_PINS,
    ids=[d.sqlglot_name for d, _ in _BACKSLASH_ESCAPES_PINS],
)
def test_backslash_escapes_strings_pin(dialect: SqlDialect, expected: bool) -> None:
    assert dialect.backslash_escapes_strings is expected


def test_backslash_escapes_strings_matches_sqlglot_for_all_dialects() -> None:
    """The property agrees with sqlglot's tokenizer table for every dialect."""
    for d in _ALL_DIALECTS:
        expected = "\\" in Dialect.get_or_raise(d.sqlglot_name).tokenizer_class.STRING_ESCAPES
        assert d.backslash_escapes_strings is expected, d.sqlglot_name


def test_backslash_escapes_strings_is_bool() -> None:
    # Contract: a plain bool (not a truthy set/other), so callers can pass it
    # straight into a dialect check.
    assert isinstance(MysqlDialect().backslash_escapes_strings, bool)
    assert isinstance(SqliteDialect().backslash_escapes_strings, bool)


def test_backslash_escapes_derivation_guards_missing_string_escapes(monkeypatch: pytest.MonkeyPatch) -> None:
    """A reshaped tokenizer STRING_ESCAPES raises a clear RuntimeError."""
    base_mod._sqlglot_backslash_escapes.cache_clear()
    tokenizer_cls = Dialect.get_or_raise("postgres").tokenizer_class
    # Simulate the attribute changing shape (a str is not a collection).
    monkeypatch.setattr(tokenizer_cls, "STRING_ESCAPES", "not-a-collection", raising=False)
    try:
        with pytest.raises(RuntimeError, match="STRING_ESCAPES"):
            base_mod._sqlglot_backslash_escapes("postgres")
    finally:
        base_mod._sqlglot_backslash_escapes.cache_clear()
