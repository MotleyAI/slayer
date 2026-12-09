"""An empty string bound in text format to a parameter whose type is not text is read as NULL
(spec: facade/parameters); one bound to a text parameter stays the empty string."""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from typing import LiteralString, cast

import psycopg
import pytest

from tests._dev2172_fixtures import Servers, serve
from tests._wire_fixtures import pg_connect, pg_run
from tests.pg_facade._stores import JAFFLE, build_store


@pytest.fixture(scope="module")
def servers(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Servers]:
    with serve(build_store(Path(tmp_path_factory.mktemp("empty_string")))) as running:
        yield running


def _rows(servers: Servers, sql: str, *values: str) -> list[tuple[object, ...]]:
    return pg_run(servers.pg_port, sql, list(values), dbname=JAFFLE).rows


# --------------------------------------------------------------------------- #
# Catalog queries: a non-text column
# --------------------------------------------------------------------------- #
_DESCRIPTION = "SELECT objoid FROM pg_catalog.pg_description WHERE "
#: Each compares its parameters with a non-text catalog column; with NULL bound none selects a row.
CATALOG_NULL_CASES: dict[str, tuple[str, int]] = {
    "int eq": (_DESCRIPTION + "objsubid = $1", 1),
    "int eq, aliased table": ("SELECT d.objoid FROM pg_catalog.pg_description AS d WHERE d.objsubid = $1", 1),
    "boolean": ("SELECT relname FROM pg_catalog.pg_class WHERE relhasindex = $1", 1),
    "double": ("SELECT relname FROM pg_catalog.pg_class WHERE reltuples = $1", 1),
    "<>": (_DESCRIPTION + "objsubid <> $1", 1),
    "!=": (_DESCRIPTION + "objsubid != $1", 1),
    "<": (_DESCRIPTION + "objsubid < $1", 1),
    "<=": (_DESCRIPTION + "objsubid <= $1", 1),
    ">": (_DESCRIPTION + "objsubid > $1", 1),
    ">=": (_DESCRIPTION + "objsubid >= $1", 1),
    "reversed operands": (_DESCRIPTION + "$1 = objsubid", 1),
    "between": (_DESCRIPTION + "objsubid BETWEEN $1 AND $2", 2),
    "in list": (_DESCRIPTION + "objsubid IN ($1, $2, $3)", 3),
    "join on": ("SELECT c.relname FROM pg_catalog.pg_class AS c INNER JOIN pg_catalog.pg_description AS d "
                "ON c.oid = d.objoid AND d.objsubid = $1", 1),
    "information_schema": ("SELECT column_name FROM information_schema.columns WHERE ordinal_position = $1", 1),
    "subquery": ("SELECT relname FROM pg_catalog.pg_class WHERE oid IN ("
                 "SELECT objoid FROM pg_catalog.pg_description WHERE objsubid = $1)", 1),
    "having": ("SELECT relhasindex, COUNT(*) FROM pg_catalog.pg_class GROUP BY relhasindex "
               "HAVING relhasindex = $1", 1),
    "parenthesised": (_DESCRIPTION + "objsubid = ($1)", 1),
    "doubly parenthesised": (_DESCRIPTION + "objsubid = (($1))", 1),
    "parenthesised in": (_DESCRIPTION + "objsubid IN (($1))", 1),
    "parenthesised between": (_DESCRIPTION + "objsubid BETWEEN ($1) AND ($2)", 2),
    "pg cast": (_DESCRIPTION + "objsubid = $1::int", 1),
    "cast call": (_DESCRIPTION + "objsubid = CAST($1 AS INT)", 1),
    "between casts": (_DESCRIPTION + "objsubid BETWEEN $1::int AND $2::int", 2),
    "parenthesised cast": (_DESCRIPTION + "objsubid = ($1::int)", 1),
    "in list, no space": (_DESCRIPTION + "objsubid IN ($1,$2)", 2),
    "one parameter on a non-text and a text column": (
        "SELECT d.objoid FROM pg_catalog.pg_description AS d INNER JOIN pg_catalog.pg_class AS c "
        "ON c.oid = d.objoid WHERE d.objsubid = $1 OR c.relname = $1", 1),
}


@pytest.mark.parametrize(("sql", "count"), list(CATALOG_NULL_CASES.values()), ids=list(CATALOG_NULL_CASES))
def test_a_catalog_comparison_with_an_empty_string_compares_with_null(servers: Servers, sql: str,
                                                                     count: int) -> None:
    assert _rows(servers, sql, *[""] * count) == []


def test_is_not_distinct_from_an_empty_string_runs(servers: Servers) -> None:
    _rows(servers, _DESCRIPTION + "objsubid IS NOT DISTINCT FROM $1", "")
    _rows(servers, _DESCRIPTION + "objsubid IS DISTINCT FROM $1", "")


def test_a_comparison_in_the_select_list_runs(servers: Servers) -> None:
    _rows(servers, "SELECT objsubid = $1 FROM pg_catalog.pg_description", "")
    _rows(servers, "SELECT CASE WHEN objsubid = $1 THEN 1 ELSE 0 END FROM pg_catalog.pg_description", "")


def test_only_the_empty_value_is_null(servers: Servers) -> None:
    sql = "SELECT COUNT(*) FROM information_schema.columns WHERE ordinal_position >= $1 AND ordinal_position = $2"
    assert _rows(servers, sql, "1", "") == [(0,)]
    assert _rows(servers, sql, "1", "1") != [(0,)]


@pytest.mark.parametrize("sql", [
    "SELECT relname FROM pg_catalog.pg_class WHERE relname = $1",
    "SELECT relname FROM pg_catalog.pg_class WHERE relname IN ($1, $2)",
    "SELECT relname FROM pg_catalog.pg_class WHERE relname LIKE $1",
    "SELECT relname FROM pg_catalog.pg_class WHERE relname ILIKE $1",
    "SELECT column_name FROM information_schema.columns WHERE column_name = $1",
], ids=["eq", "in list", "like", "ilike", "information_schema"])
def test_a_catalog_text_column_takes_the_empty_string(servers: Servers, sql: str) -> None:
    assert _rows(servers, sql, *[""] * sql.count("$")) == []


# --------------------------------------------------------------------------- #
# Data statements: the parameter's type comes from the statement
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("sql", [
    "SELECT id FROM public.orders WHERE id = $1",
    "SELECT id FROM orders WHERE id = $1",
    "SELECT id FROM orders WHERE order_date = $1",
    "SELECT id FROM orders WHERE ordered_at = $1",
    "SELECT id FROM orders WHERE is_paid = $1",
    "SELECT id FROM orders WHERE revenue = $1",
    "SELECT id FROM orders WHERE order_date BETWEEN $1 AND $2",
], ids=["int, public", "int", "date", "timestamp", "boolean", "double", "between"])
def test_an_empty_string_for_a_non_text_parameter_is_null(servers: Servers, sql: str) -> None:
    assert _rows(servers, sql, *[""] * sql.count("$")) == []


def test_an_empty_string_for_a_text_parameter_is_the_empty_string(servers: Servers) -> None:
    assert _rows(servers, "SELECT id FROM orders WHERE status = $1", "") == [(2,)]
    assert sorted(_rows(servers, "SELECT id FROM customers WHERE name IN ($1, $2)", "", "Ann")) == [(1,), (2,)]
    assert _rows(servers, "SELECT id FROM customers WHERE name LIKE $1", "") == [(2,)]


@pytest.mark.parametrize("sql", [
    "SELECT id FROM orders WHERE CAST(ordered_at AS DATE) = $1",
    "WITH o AS (SELECT id, order_date AS d FROM orders) SELECT id FROM o WHERE d = $1",
    "SELECT id FROM (SELECT id, order_date AS d FROM orders) AS o WHERE d = $1",
    "SELECT id FROM orders WHERE id + 1 = $1",
], ids=["cast", "cte alias", "derived alias", "arithmetic"])
def test_an_empty_string_for_a_wrapped_non_text_operand_is_null(servers: Servers, sql: str) -> None:
    assert _rows(servers, sql, "") == []


@pytest.mark.parametrize("sql", [
    "SELECT id FROM orders WHERE upper(status) = $1",
    "WITH o AS (SELECT id, status AS s FROM orders) SELECT id FROM o WHERE s = $1",
], ids=["function", "cte alias"])
def test_an_empty_string_for_a_wrapped_text_operand_is_the_empty_string(servers: Servers, sql: str) -> None:
    assert _rows(servers, sql, "") == [(2,)]


def test_a_filled_value_beside_an_empty_one_keeps_its_value(servers: Servers) -> None:
    sql = "SELECT id FROM orders WHERE id = $1 AND status <> $2"
    assert _rows(servers, sql, "1", "") == [(1,)]
    assert _rows(servers, sql, "", "x") == []


# --------------------------------------------------------------------------- #
# A statement that fails is reported, never a crash
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("sql", [
    "SELECT this is not valid sql !!!! $1",
    "SELECT * FROM does_not_exist WHERE x = $1",
    "SELECT * FROM pg_catalog.pg_description WHERE no_such_col = $1",
], ids=["unparseable", "unknown table", "unknown column"])
def test_a_failing_statement_with_an_empty_string_is_an_error_response(servers: Servers, sql: str) -> None:
    statement = cast(LiteralString, sql)
    with pg_connect(servers.pg_port, dbname=JAFFLE) as connection, psycopg.RawCursor(connection) as cursor:
        with pytest.raises(psycopg.Error) as raised:
            cursor.execute(statement, [""], prepare=True)
        assert raised.value.sqlstate is not None
        assert connection.execute("SELECT 1").fetchall() == [(1,)]  # the same session goes on
