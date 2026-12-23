"""Exact per-dialect SQL for ceiling, sign, ltrim, rtrim and substring on every Tier-1 dialect."""

from __future__ import annotations

import pytest
import sqlglot
from sqlglot import exp
from sqlglot.expressions.core import Expression

from slayer.sql.dialects import dialect_for_ds_type
from slayer.sql.render.value_expr import render_scalar_call
from tests._ossie_gate import TIER1_DIALECTS


def _same(sql: str) -> dict[str, str]:
    return dict.fromkeys(TIER1_DIALECTS, sql)


EXPECTED: dict[tuple[str, int], dict[str, str]] = {
    ("ceiling", 1): {**_same("CEIL(a)"), "tsql": "CEILING(a)"},
    # Oracle 18c miscomputes SIGN of a BINARY_DOUBLE beside JSON_VALUE.
    ("sign", 1): {**_same("SIGN(a)"), "oracle": "CASE WHEN a > 0 THEN 1 WHEN a < 0 THEN -1 WHEN a = 0 THEN 0 END"},
    ("ltrim", 1): {**_same("LTRIM(a)"), "bigquery": "LTRIM(a, ' ')", "trino": "LTRIM(a, ' ')", "presto": "LTRIM(a, ' ')",
                   "redshift": "LTRIM(a, ' ')"},
    ("rtrim", 1): {**_same("RTRIM(a)"), "bigquery": "RTRIM(a, ' ')", "trino": "RTRIM(a, ' ')", "presto": "RTRIM(a, ' ')",
                   "redshift": "RTRIM(a, ' ')"},
    # T-SQL SUBSTRING requires a length; DATALENGTH(a) reaches the end, trailing spaces included.
    ("substring", 2): {**_same("SUBSTRING(a, b)"), "postgres": "SUBSTRING(a FROM b)",
                       "redshift": "SUBSTRING(a FROM b)",
                       "tsql": "SUBSTRING(a COLLATE Latin1_General_100_CS_AS_SC, b, DATALENGTH(a))",
                       "clickhouse": "substringUTF8(a, b)", "trino": "SUBSTR(a, b)", "presto": "SUBSTR(a, b)",
                       "oracle": "SUBSTR(a, b)"},
    ("substring", 3): {**_same("SUBSTRING(a, b, c)"), "postgres": "SUBSTRING(a FROM b FOR c)",
                       "redshift": "SUBSTRING(a FROM b FOR c)",
                       "tsql": "SUBSTRING(a COLLATE Latin1_General_100_CS_AS_SC, b, c)",
                       "clickhouse": "substringUTF8(a, b, c)", "trino": "SUBSTR(a, b, c)", "presto": "SUBSTR(a, b, c)",
                       "oracle": "SUBSTR(a, b, c)"},
}

CASES = [(name, argc, d) for (name, argc) in EXPECTED for d in TIER1_DIALECTS]


def _emit(name: str, argc: int, dialect: str) -> str:
    d = dialect_for_ds_type(dialect)
    args: list[Expression] = [exp.column(c) for c in "abc"[:argc]]
    return render_scalar_call(name=name, args=args, dialect=d).sql(dialect=d.sqlglot_name)


@pytest.mark.parametrize("name,argc,dialect", CASES)
def test_exact_emission(name: str, argc: int, dialect: str) -> None:
    assert _emit(name, argc, dialect) == EXPECTED[(name, argc)][dialect]


@pytest.mark.parametrize("name,argc,dialect", CASES)
def test_emission_reparses_in_its_dialect(name: str, argc: int, dialect: str) -> None:
    sqlglot.parse_one(_emit(name, argc, dialect), read=dialect_for_ds_type(dialect).sqlglot_name)


def test_tsql_two_arg_substr_gets_a_length() -> None:
    assert _emit("substr", 2, "tsql") == "SUBSTRING(a COLLATE Latin1_General_100_CS_AS_SC, b, DATALENGTH(a))"


def test_tsql_length_counts_trailing_spaces() -> None:
    # LEN drops trailing spaces; a sentinel character keeps them.
    assert _emit("length", 1, "tsql") == "(LEN((CAST(a AS NVARCHAR(MAX)) + 'x') COLLATE Latin1_General_100_CS_AS_SC) - 1)"
