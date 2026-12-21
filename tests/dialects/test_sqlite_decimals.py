"""The decimal functions, aggregates and collation SLayer registers on SQLite (spec: queries/exact-decimals › SQLite
computes decimals in decimal arithmetic)."""

from __future__ import annotations

import sqlite3
from collections.abc import Iterator
from decimal import Decimal
from typing import Any

import pytest

from slayer.sql.dialects.sqlite_decimals import DECIMAL_COLLATION, register_decimal_functions
from slayer.storage.sqlite_conn import open_connection

BIG = "12345678901234567.0000000001"


@pytest.fixture
def conn() -> Iterator[sqlite3.Connection]:
    with open_connection(":memory:") as connection:
        register_decimal_functions(connection)
        yield connection


def scalar(conn: sqlite3.Connection, sql: str, *params: Any) -> Any:
    return conn.execute(f"SELECT {sql}", params).fetchone()[0]


@pytest.mark.parametrize(("sql", "params", "expected"), [
    ("slayer_dec(?)", (" 10.00 ",), "10.00"), ("slayer_dec(?)", (3,), "3"), ("slayer_dec(?)", (0.5,), "0.5"),
    ("slayer_dec(?)", ("1e3",), "1000"), ("slayer_dec(?)", ("abc",), None), ("slayer_dec(?)", ("",), None),
    ("slayer_dec_add(?, ?)", (BIG, "0.3000000005"), "12345678901234567.3000000006"),
    ("slayer_dec_sub(?, ?)", ("1.01", 2), "-0.99"),
    ("slayer_dec_mul(?, ?)", (BIG, BIG), "152415787532388345526596758146624.78024691340000000001"),
    ("slayer_dec_mod(?, ?)", ("-14.34", 3), "-2.34"), ("slayer_dec_mod(?, ?)", ("1", 0), None),
    ("slayer_dec_neg(?)", ("3.33",), "-3.33"), ("slayer_dec_abs(?)", ("-3.33",), "3.33"),
    ("slayer_dec_ceil(?)", ("3.33",), "4"), ("slayer_dec_floor(?)", ("-3.33",), "-4"),
    ("slayer_dec_round(?, ?)", ("1.125", 2), "1.13"), ("slayer_dec_round(?, ?)", ("-1.125", 2), "-1.13"),
    ("slayer_dec_round(?, ?)", ("15", -1), "20"), ("slayer_dec_trunc(?, ?)", ("-1.129", 2), "-1.12"),
    ("slayer_dec_cmp(?, ?)", ("10.00", 10), 0), ("slayer_dec_cmp(?, ?)", ("3.33", "10"), -1),
    ("slayer_dec_distinct(?, ?)", (None, None), 0), ("slayer_dec_distinct(?, ?)", ("1.0", None), 1),
    ("slayer_dec_distinct(?, ?)", ("1.0", "1.00"), 0),
    ("slayer_dec_quotient(?, ?, ?, ?)", (1, 8, 2, 0), "0.13"), ("slayer_dec_quotient(?, ?, ?, ?)", (-1, 8, 2, 0), "-0.13"),
    ("slayer_dec_quotient(?, ?, ?, ?)", (124999999, 1000000000, 2, 0), "0.12"),
    ("slayer_dec_quotient(?, ?, ?, ?)", (-1, 8, 2, 1), "-0.12"), ("slayer_dec_quotient(?, ?, ?, ?)", (1, 0, 2, 0), None),
    ("slayer_dec_quotient(?, ?, ?, ?)", ("12345678901234567.3000000006", 3, -1, 0), "4115226300411520"),
    ("slayer_dec_quotient(?, ?, ?, ?)", ("100000000000000000000", 3, 9, 0), "33333333333333333333.333333333"),
])
def test_scalar_functions(conn: sqlite3.Connection, sql: str, params: tuple, expected: Any) -> None:
    assert scalar(conn, sql, *params) == expected


@pytest.mark.parametrize("name", ["slayer_dec_add", "slayer_dec_mul", "slayer_dec_cmp"])
def test_null_and_text_that_is_no_number_are_null(conn: sqlite3.Connection, name: str) -> None:
    assert scalar(conn, f"{name}(?, ?)", None, "1") is None
    assert scalar(conn, f"{name}(?, ?)", "abc", "1") is None


def _table(conn: sqlite3.Connection, *values: Any) -> None:
    conn.execute("CREATE TABLE t (k INTEGER, v TEXT)")
    conn.executemany("INSERT INTO t VALUES (?, ?)", list(enumerate(values)))


def test_aggregates(conn: sqlite3.Connection) -> None:
    _table(conn, BIG, "0.1000000002", "0.2000000003", None, "abc")
    row = conn.execute("SELECT slayer_dec_sum(v), slayer_dec_min(v), slayer_dec_max(v) FROM t").fetchone()
    assert row == ("12345678901234567.3000000006", "0.1000000002", BIG)


def test_aggregates_over_no_value_are_null(conn: sqlite3.Connection) -> None:
    _table(conn, None)
    assert conn.execute("SELECT slayer_dec_sum(v), slayer_dec_max(v) FROM t").fetchone() == (None, None)


def test_window_frames_remove_a_leaving_row_exactly(conn: sqlite3.Connection) -> None:
    _table(conn, "10.00", "3.33", "1.01")
    rows = conn.execute("SELECT slayer_dec_sum(v) OVER w, slayer_dec_max(v) OVER w FROM t "
                        "WINDOW w AS (ORDER BY k ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) ORDER BY k").fetchall()
    assert rows == [("10.00", "10.00"), ("13.33", "10.00"), ("4.34", "3.33")]


def test_percentile_disc_orders_by_value(conn: sqlite3.Connection) -> None:
    _table(conn, "10.00", "3.33", "1.01")
    assert scalar(conn, "slayer_dec_percentile_disc(v, '0.5') FROM t") == "3.33"


def test_the_collation_compares_by_value(conn: sqlite3.Connection) -> None:
    _table(conn, "10.00", "1.0", "1.00", "2", "abc")
    order = [r[0] for r in conn.execute(f"SELECT v FROM t ORDER BY v COLLATE {DECIMAL_COLLATION}, k")]
    assert order == ["1.0", "1.00", "2", "10.00", "abc"]
    groups = conn.execute(f"SELECT count(DISTINCT v COLLATE {DECIMAL_COLLATION}) FROM t").fetchone()[0]
    assert groups == 4


def test_a_decimal_result_reads_as_its_value(conn: sqlite3.Connection) -> None:
    assert Decimal(scalar(conn, "slayer_dec_add(?, ?)", "0.1", "0.2")) == Decimal("0.3")
