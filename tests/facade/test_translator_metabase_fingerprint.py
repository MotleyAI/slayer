"""Metabase's field-value scan and GUI-question statements, run over the Postgres wire as SLayer SQL.

The scan sends three-part quoted columns under the earlier schema name ``public``, some wrapped in a text function;
each is computed as written.
"""

from __future__ import annotations

import datetime as dt
from collections.abc import Iterator
from typing import Any

import pytest

from slayer.core.enums import DataType
from slayer.core.models import DatasetField, SlayerDataset
from tests._dev2172_fixtures import Servers, serve
from tests.facade._wire import (
    CUSTOMERS,
    ORDERS,
    add_datasource,
    build_store,
    jaffle_datasets,
    jaffle_statements,
    pg_columns,
    pg_rows,
    pg_sqlstate,
)

NAME = '"public"."customers"."name"'
SCAN_ORDERS = ('-- Metabase\nSELECT "public"."orders"."customer_id" AS "customer_id", '
               '"public"."orders"."revenue" AS "revenue", "public"."orders"."ordered_at" AS "ordered_at" '
               'FROM "public"."orders" LIMIT 10000')
SCAN_CUSTOMERS = (f'-- Metabase\nSELECT SUBSTRING({NAME}, 1, 1234) AS "substring4476", '
                  'SUBSTRING("public"."customers"."email", 1, 1234) AS "substring4477" '
                  'FROM "public"."customers" LIMIT 10000')


@pytest.fixture(scope="module")
def servers(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Servers]:
    with serve(build_store(tmp_path_factory.mktemp("fingerprint"), statements=jaffle_statements(),
                           datasets=jaffle_datasets())) as running:
        yield running


def test_the_orders_scan(servers: Servers) -> None:
    assert pg_columns(servers, SCAN_ORDERS) == ["customer_id", "revenue", "ordered_at"]
    want = [(o[1], o[3], dt.datetime.fromisoformat(o[5])) for o in ORDERS]
    assert sorted(pg_rows(servers, SCAN_ORDERS)) == sorted(want)


def test_the_customers_scan(servers: Servers) -> None:
    assert pg_columns(servers, SCAN_CUSTOMERS) == ["substring4476", "substring4477"]
    assert sorted(pg_rows(servers, SCAN_CUSTOMERS)) == sorted((c[2], c[3]) for c in CUSTOMERS)


#: statement, rows
SHAPES = [
    pytest.param('SELECT jaffle.orders.customer_id AS "customer_id" FROM jaffle.orders ORDER BY 1 LIMIT 2',
                 [(1,), (1,)], id="three-part column under the model's schema"),
    pytest.param("SELECT orders.customer_id FROM orders ORDER BY 1 LIMIT 1", [(1,)], id="two-part column"),
    pytest.param('SELECT SUM("public"."orders"."revenue") AS "total_sum" FROM "public"."orders"', [(150.0,)],
                 id="aggregate over a three-part column"),
    pytest.param('SELECT "public"."orders"."customer_id" AS "customer_id" FROM "public"."orders" '
                 'ORDER BY "public"."orders"."customer_id" DESC LIMIT 1', [(3,)], id="ordered by a three-part column"),
    pytest.param('SELECT "public"."orders"."customer_id" AS "customer_id" FROM "public"."orders" '
                 'WHERE "public"."orders"."revenue" > 35 ORDER BY 1', [(2,), (3,)],
                 id="filtered on a three-part column"),
    pytest.param('-- Metabase:: userID: 1 queryType: MBQL queryHash: a54de39466cbf3e8\n'
                 'SELECT COUNT(*) AS "count" FROM "public"."orders"', [(5,)], id="GUI question count"),
    pytest.param(f"SELECT SUBSTR({NAME}, 1, 2) AS s, LEFT({NAME}, 1) AS l, RIGHT({NAME}, 1) AS r, UPPER({NAME}) AS u, "
                 f'LOWER({NAME}) AS w, TRIM({NAME}) AS t, LENGTH({NAME}) AS n FROM "public"."customers" '
                 "ORDER BY 1 LIMIT 1", [("An", "A", "n", "ANN", "ann", "Ann", 3)], id="each text function is computed"),
    pytest.param('SELECT LENGTH("name") AS n FROM "public"."customers" ORDER BY 1', [(2,), (3,), (3,)],
                 id="a function over a bare column"),
    pytest.param("SELECT UPPER(customers.name) AS u FROM customers ORDER BY 1", [("ANN",), ("BOB",), ("CY",)],
                 id="a function over a two-part column"),
]


@pytest.mark.parametrize(("sql", "rows"), SHAPES)
def test_a_scan_shape_returns_its_rows(servers: Servers, sql: str, rows: list[tuple[Any, ...]]) -> None:
    assert pg_rows(servers, sql) == rows


#: statement → SQLSTATE
REFUSALS = [
    pytest.param('SELECT "wrong"."orders"."customer_id" FROM "public"."orders"', "42703", id="another schema"),
    pytest.param('SELECT "public"."customers"."name" FROM "public"."orders"', "42703", id="another table"),
    pytest.param("SELECT other_catalog.jaffle.orders.customer_id FROM jaffle.orders", "42703", id="another catalog"),
    pytest.param('SELECT SUBSTRING("public"."customers"."nope", 1, 100) FROM "public"."customers"', "42703",
                 id="a function over an unknown column"),
    pytest.param(f'SELECT MD5({NAME}) FROM "public"."customers"', "42000", id="an unknown function"),
]


@pytest.mark.parametrize(("sql", "sqlstate"), REFUSALS)
def test_a_scan_shape_is_refused(servers: Servers, sql: str, sqlstate: str) -> None:
    assert pg_sqlstate(servers, sql) == sqlstate


def test_a_datasource_named_public_is_read_before_the_earlier_schema_name(
        tmp_path_factory: pytest.TempPathFactory) -> None:
    base = tmp_path_factory.mktemp("public_model")
    store = build_store(base, statements=jaffle_statements(), datasets=jaffle_datasets())
    add_datasource(
        store, base, data_source="public",
        statements=["CREATE TABLE orders (id INTEGER PRIMARY KEY, public_only VARCHAR)",
                    "INSERT INTO orders VALUES (1, 'here')"],
        datasets=[SlayerDataset(name="orders", data_source="public", sql_table="orders", fields=[
            DatasetField(name="id", datatype=DataType.INTEGER, primary_key=True),
            DatasetField(name="public_only", datatype=DataType.STRING)])])
    with serve(store) as running:
        assert pg_rows(running, 'SELECT "public"."orders"."public_only" FROM "public"."orders"') == [("here",)]
        assert pg_rows(running, "SELECT COUNT(*) AS n FROM jaffle.orders") == [(5,)]
        assert pg_sqlstate(running, "SELECT COUNT(*) AS n FROM orders") == "42P09"  # in both datasources
