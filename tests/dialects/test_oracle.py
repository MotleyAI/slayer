"""Oracle dialect scalar config: EXPLAIN form and log functions."""

from __future__ import annotations

from slayer.sql.dialects.oracle import OracleDialect


def test_explain_prefix() -> None:
    assert OracleDialect().explain_prefix == "EXPLAIN PLAN FOR"


def test_explain_statement() -> None:
    assert OracleDialect().explain_statements("SELECT 1").statement == "EXPLAIN PLAN FOR SELECT 1"


def test_no_native_log10_or_log2() -> None:
    d = OracleDialect()
    assert d.should_use_native_log(10) is False
    assert d.should_use_native_log(2) is False
