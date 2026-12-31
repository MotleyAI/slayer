"""An aggregate over a related dataset's column, inside ``AGG`` in the select list or ``HAVING``, runs over the wire; a
quoted dotted name is no column."""

from __future__ import annotations

import datetime as dt
from typing import Any

import pytest

from tests._dev2172_fixtures import Servers
from tests.facade._wire import jaffle_fixture, pg_columns, pg_rows, pg_sqlstate

servers = jaffle_fixture()

#: statement, rows
CASES = [
    pytest.param('SELECT AGG(MAX("customers"."name")) AS "name_max" FROM "public"."orders"', [("Cy",)],
                 id="aggregate over a related column"),
    pytest.param('SELECT AGG(COUNT(DISTINCT "customers"."email")) AS n FROM "public"."orders"', [(3,)],
                 id="distinct count over a related column"),
    pytest.param('SELECT COUNT(*) AS "n" FROM "public"."orders" HAVING AGG(MAX("customers"."name")) > \'B\'', [(5,)],
                 id="having keeps the row"),
    pytest.param('SELECT COUNT(*) AS "n" FROM "public"."orders" HAVING AGG(MAX("customers"."name")) > \'X\'', [],
                 id="having drops the row"),
    pytest.param('SELECT COUNT(*) AS "n" FROM "public"."orders"', [(5,)], id="count of the relation itself"),
    pytest.param('SELECT MAX("revenue") AS "max_revenue" FROM "public"."orders"', [(50.0,)],
                 id="aggregate over its own column"),
    pytest.param('SELECT "customers"."name" FROM "public"."orders" ORDER BY 1 LIMIT 10',
                 [("Ann",), ("Ann",), ("Bob",), ("Bob",), ("Cy",)], id="a related column, one row per order"),
    pytest.param('SELECT DATE_TRUNC(\'day\', "stores"."opened_at") AS "d" FROM "public"."orders" '
                 "WHERE store_id IS NOT NULL ORDER BY 1",
                 [(dt.datetime(2020, 1, 1),)] * 2 + [(dt.datetime(2021, 6, 1),)] * 2, id="a related time bucket"),
]


@pytest.mark.parametrize(("sql", "rows"), CASES)
def test_a_statement_reaching_a_related_dataset(servers: Servers, sql: str, rows: list[tuple[Any, ...]]) -> None:
    assert pg_rows(servers, sql) == rows


def test_an_unaliased_aggregate_is_named_by_its_text(servers: Servers) -> None:
    sql = 'SELECT AGG(MAX("customers"."name")) FROM "public"."orders"'
    assert pg_columns(servers, sql) == ['AGG(MAX("customers"."name"))']


#: statement → SQLSTATE
REFUSALS = [
    pytest.param('SELECT "customers.row_count" FROM "public"."orders"', "42703", id="generated cross-dataset metric"),
    pytest.param('SELECT "customers.name" FROM "public"."orders"', "42703", id="quoted dotted path"),
]


@pytest.mark.parametrize(("sql", "sqlstate"), REFUSALS)
def test_a_quoted_dotted_name_is_no_column(servers: Servers, sql: str, sqlstate: str) -> None:
    assert pg_sqlstate(servers, sql) == sqlstate
