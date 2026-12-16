"""The BI corpus oracles: a cut result, the ORDER BY keys it is checked by, and ties in a pin."""

from __future__ import annotations

import contextlib
from pathlib import Path

import duckdb
import pytest

from tests.facade._bi_corpus import Entry, differential_holds, rows_hold, same_pinned, sort_columns

#: (k, v): v descending ties at 9 and 5.
ROWS = [(1, 10), (2, 9), (3, 9), (4, 7), (5, 5), (6, 5), (7, 3), (8, 1)]


@pytest.fixture
def database(tmp_path: Path) -> str:
    path = tmp_path / "oracle.duckdb"
    with contextlib.closing(duckdb.connect(str(path))) as connection:
        connection.execute("CREATE TABLE t (k INTEGER, v INTEGER)")
        connection.executemany("INSERT INTO t VALUES (?, ?)", ROWS)
    return str(path)


# --------------------------------------------------------------------------- #
# The differential oracle on a LIMIT that cuts rows
# --------------------------------------------------------------------------- #
def test_a_cut_ordered_result_holds_the_top_rows_not_the_bottom(database: str) -> None:
    sql = "SELECT k, v FROM t ORDER BY 2 DESC, 1 ASC LIMIT 5"
    assert differential_holds(database, sql, [(1, 10), (2, 9), (3, 9), (4, 7), (5, 5)])[0]
    assert not differential_holds(database, sql, [(4, 7), (5, 5), (6, 5), (7, 3), (8, 1)])[0]


def test_a_cut_result_repeats_no_row_more_often_than_the_uncut_one(database: str) -> None:
    sql = "SELECT k FROM t GROUP BY 1 LIMIT 5"
    assert differential_holds(database, sql, [(8,), (6,), (4,), (2,), (1,)])[0]
    assert not differential_holds(database, sql, [(3,)] * 5)[0]


def test_a_cut_on_tied_keys_may_keep_either_tied_row(database: str) -> None:
    sql = "SELECT k, v FROM t ORDER BY v DESC LIMIT 5"
    assert differential_holds(database, sql, [(1, 10), (3, 9), (2, 9), (4, 7), (6, 5)])[0]
    assert not differential_holds(database, sql, [(1, 10), (4, 7), (3, 9), (2, 9), (6, 5)])[0]


def test_a_cut_ordered_by_an_unresolved_key_is_the_exact_result(database: str) -> None:
    sql = "SELECT k, v FROM t ORDER BY v + 0 DESC, k ASC LIMIT 2"
    assert differential_holds(database, sql, [(1, 10), (2, 9)])[0]
    assert not differential_holds(database, sql, [(1, 10), (3, 9)])[0]


# --------------------------------------------------------------------------- #
# The ORDER BY keys as output columns
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(("sql", "columns"), [
    ("SELECT a, b FROM t ORDER BY 2 DESC NULLS LAST, 1 ASC NULLS FIRST", [1, 0]),
    ("SELECT id AS id, status AS status, order_total AS order_total FROM o ORDER BY order_total DESC", [2]),
    ('SELECT d AS ordered_at, SUM(s) AS "SUM(subtotal)" FROM o GROUP BY 1 ORDER BY "SUM(subtotal)" DESC', [1]),
    ("SELECT o.status, o.total FROM o ORDER BY total, STATUS", [1, 0]),
    ('SELECT x AS "Total" FROM o ORDER BY "Total"', [0]),
    ("SELECT a, b FROM t", []),
])
def test_an_order_by_key_resolves_to_its_output_column(sql: str, columns: list[int]) -> None:
    assert sort_columns(sql) == columns


@pytest.mark.parametrize("sql", [
    "SELECT status, COUNT(*) AS count FROM o GROUP BY status ORDER BY SUM(subtotal) ASC",
    "SELECT a FROM t ORDER BY 2",
    "SELECT * FROM t ORDER BY 1",
    "SELECT a AS x, b AS x FROM t ORDER BY x",
    "SELECT t.a FROM t ORDER BY t.a",
    'SELECT x AS "Total" FROM o ORDER BY total',
])
def test_an_order_by_key_of_no_single_output_column_is_unresolved(sql: str) -> None:
    assert sort_columns(sql) is None


# --------------------------------------------------------------------------- #
# Same rows up to the order the statement leaves free
# --------------------------------------------------------------------------- #
def test_an_ordered_pin_keeps_its_key_order_and_frees_the_order_of_ties() -> None:
    entry = Entry.model_validate({
        "id": "t", "sql": 'SELECT d AS day, SUM(s) AS "SUM(s)" FROM o GROUP BY 1 ORDER BY "SUM(s)" DESC',
        "protocol": "simple", "class": "data", "oracle": "pinned",
        "rows": [["2026-01-01", "9"], ["2026-01-02", "5"], ["2026-01-03", "5"], ["2026-01-04", "1"]]})
    assert same_pinned(entry, [["2026-01-01", "9"], ["2026-01-03", "5"], ["2026-01-02", "5"], ["2026-01-04", "1"]])
    assert not same_pinned(entry, [["2026-01-01", "9"], ["2026-01-02", "5"], ["2026-01-04", "1"],
                                   ["2026-01-03", "5"]])
    assert not same_pinned(entry, [["2026-01-01", "9"], ["2026-01-02", "5"], ["2026-01-02", "5"],
                                   ["2026-01-04", "1"]])


def test_an_ordered_pin_by_an_unresolved_key_is_in_its_exact_order() -> None:
    entry = Entry.model_validate({
        "id": "t", "sql": "SELECT a, b FROM t ORDER BY a + b", "protocol": "simple", "class": "data",
        "oracle": "pinned", "rows": [["1", "1"], ["2", "0"]]})
    assert same_pinned(entry, [["1", "1"], ["2", "0"]])
    assert not same_pinned(entry, [["2", "0"], ["1", "1"]])


def test_rows_hold_an_ordered_cut_by_its_key_sequence() -> None:
    sql = "SELECT id AS id, order_total AS order_total FROM o ORDER BY order_total DESC LIMIT 2"
    uncut = [(1, 9.0), (2, 8.0), (3, 8.0), (4, 1.0)]
    want = [(1, 9.0), (2, 8.0)]
    assert rows_hold(sql, got=[(1, 9.0), (3, 8.0)], want=want, uncut=uncut)
    assert not rows_hold(sql, got=[(3, 8.0), (4, 1.0)], want=want, uncut=uncut)
    assert not rows_hold(sql, got=[(1, 9.0), (1, 9.0)], want=want, uncut=uncut)


def test_rows_hold_an_uncut_result_in_the_order_it_is_asked_for() -> None:
    ordered = "SELECT a, b FROM t ORDER BY b"
    assert rows_hold(ordered, got=[(2, 1), (1, 2)], want=[(2, 1), (1, 2)], uncut=None)
    assert not rows_hold(ordered, got=[(1, 2), (2, 1)], want=[(2, 1), (1, 2)], uncut=None)
    assert rows_hold("SELECT a, b FROM t", got=[(1, 2), (2, 1)], want=[(2, 1), (1, 2)], uncut=None)
