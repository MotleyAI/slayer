"""Presto's catalog reads through PyHive: views, comments, existence (specs: database/client-contract,
database/execution, models/table-names)."""

from __future__ import annotations

from types import SimpleNamespace
from typing import Any

import pytest
import sqlalchemy as sa
from sqlalchemy.engine.url import make_url
from sqlalchemy.exc import DatabaseError

from slayer.sql.dialects.athena import AthenaDialect
from slayer.sql.dialects.base import SqlDialect
from slayer.sql.dialects.presto import PrestoDialect
from slayer.sql.dialects.reflection import SchemaLocation, TableLocation
from slayer.sql.dialects.trino import TrinoDialect

_ORDERS = TableLocation(name="orders", schema_name="shop", catalog="hive")


class _Rows:
    def __init__(self, rows: list[tuple[Any, ...]]) -> None:
        self._rows = rows

    def fetchall(self) -> list[tuple[Any, ...]]:
        return self._rows


class _Connection:
    """Answers every statement with ``rows``, or raises ``error``; records what it was sent."""

    def __init__(self, rows: list[tuple[Any, ...]] = [], error: Exception | None = None, *,  # noqa: B006
                 url: str = "presto://u@h:8080/memory/sales") -> None:
        self.rows, self.error, self.sent = rows, error, []
        self.engine = SimpleNamespace(url=make_url(url))

    def exec_driver_sql(self, statement: str) -> _Rows:
        self.sent.append(statement)
        if self.error is not None:
            raise self.error
        return _Rows(self.rows)

    def rollback(self) -> None:
        pass


class _Listing:
    """Lists schema ``shop`` holding ``names`` and ``views``; any other spelling of the schema lists nothing, as
    Trino's does."""

    def __init__(self, names: list[str], views: list[str] = []) -> None:  # noqa: B006
        self.names, self.views = names, views

    def get_schema_names(self) -> list[str]:
        return ["shop"]

    def get_table_names(self, schema: str | None = None) -> list[str]:
        return self.names if schema == "shop" else []

    def get_view_names(self, schema: str | None = None) -> list[str]:
        return self.views if schema == "shop" else []


@pytest.mark.parametrize("dialect", [PrestoDialect(), TrinoDialect()], ids=["presto", "trino"])
@pytest.mark.parametrize(("schema", "spelled", "found"), [
    ("Shop", "Orders", True), ("SHOP", "ORDERS", True), ("shop", "orders", True), ("Shop", "other", False),
    ("other", "orders", False),
])
def test_existence_compares_lower_cased(dialect: SqlDialect, schema: str, spelled: str, found: bool) -> None:
    location = TableLocation(name=spelled, schema_name=schema)
    connection = _Connection([("orders", "BASE TABLE")])
    assert dialect.reflect_table_exists(connection=connection, inspector=_Listing(["orders"]),
                                        location=location) is found


@pytest.mark.parametrize("dialect", [TrinoDialect(), AthenaDialect()], ids=["trino", "athena"])
def test_a_view_exists_where_the_table_listing_leaves_views_out(dialect: SqlDialect) -> None:
    location = TableLocation(name="orders_v", schema_name="shop")
    assert dialect.reflect_table_exists(connection=None, inspector=_Listing([], views=["orders_v"]), location=location)


def test_a_presto_view_exists() -> None:
    connection = _Connection([("orders_v", "VIEW")])
    location = TableLocation(name="orders_v", schema_name="shop")
    assert PrestoDialect().reflect_table_exists(connection=connection, inspector=_Listing([]), location=location)


class TestTableComment:
    def test_read_from_the_properties_table(self) -> None:
        connection = _Connection([("All orders",)])
        assert PrestoDialect().reflect_table_comment(connection=connection, inspector=None, location=_ORDERS) == \
            "All orders"
        (sent,) = connection.sent
        assert '"hive"."shop"."orders$properties"' in sent

    @pytest.mark.parametrize("message", [
        "Table memory.default.orders$properties does not exist", "Table 'shop.orders$properties' not found",
    ], ids=["connector-without-properties", "missing-table"])
    def test_absent_properties_table_is_no_comment(self, message: str) -> None:
        connection = _Connection(error=DatabaseError("SELECT", {}, Exception(message)))
        assert PrestoDialect().reflect_table_comment(connection=connection, inspector=None, location=_ORDERS) is None

    def test_any_other_failure_raises(self) -> None:
        connection = _Connection(error=DatabaseError("SELECT", {}, Exception("Access Denied")))
        dialect = PrestoDialect()
        with pytest.raises(DatabaseError):
            dialect.reflect_table_comment(connection=connection, inspector=None, location=_ORDERS)


def test_views_are_listed_as_views() -> None:
    connection = _Connection([("orders", "BASE TABLE"), ("orders_v", "VIEW")])
    listing = PrestoDialect().reflect_schema_objects(
        connection=connection, inspector=None, location=SchemaLocation(name="sales.v1", catalog="memory"))
    assert (listing.tables, listing.views) == (["orders"], ["orders_v"])
    (sent,) = connection.sent
    assert '"memory".information_schema.tables' in sent
    assert "'sales.v1'" in sent


def test_the_default_schemas_views_are_listed_as_views() -> None:
    connection = _Connection([("orders", "BASE TABLE"), ("orders_v", "VIEW")])
    listing = PrestoDialect().reflect_schema_objects(connection=connection, inspector=None, location=None)
    assert (listing.tables, listing.views) == (["orders"], ["orders_v"])
    (sent,) = connection.sent
    assert "'sales'" in sent


@pytest.mark.parametrize(("url", "schema"), [
    ("presto://u@h:8080/memory/sales", "sales"), ("presto://u@h:8080/memory", "default"),
    ("presto://u@h:8080", "default"),
], ids=["named", "catalog-only", "bare"])
def test_the_default_schema_is_the_urls(url: str, schema: str) -> None:
    assert PrestoDialect().url_default_schema(url=make_url(url)) == schema


class _CommentlessInspector:
    dialect = None

    def get_columns(self, table: str, schema: str | None = None) -> list[dict[str, Any]]:
        return [{"name": n, "type": sa.types.BIGINT(), "nullable": True} for n in ("id", "amount")]


def test_column_comments_come_from_the_catalog() -> None:
    connection = _Connection([("amount", "Order amount"), ("id", None)])
    columns = {c.name: c for c in PrestoDialect().reflect_columns(
        connection=connection, inspector=_CommentlessInspector(), table="orders", schema="shop", catalog="hive")}
    assert (columns["amount"].comment, columns["id"].comment) == ("Order amount", None)
    (sent,) = connection.sent
    assert "comment" in sent.lower()
    assert "hive.information_schema.columns" in sent.replace('"', "").lower()


def test_column_comments_of_a_bare_table_read_the_default_schema_only() -> None:
    connection = _Connection([("amount", "Order amount")])
    PrestoDialect().reflect_columns(
        connection=connection, inspector=_CommentlessInspector(), table="orders", schema=None, catalog=None)
    (sent,) = connection.sent
    assert "table_schema = 'sales'" in sent.replace('"', "").lower()


@pytest.mark.parametrize("hook", [
    "result_readers", "set_connection_timeout", "restore_connection_timeout", "url_current_catalog",
    "url_default_schema", "reflect_default_schema", "columns_from_inspector", "column_comments_query",
    "reflect_table_comment", "reflect_schema_objects",
])
def test_athena_keeps_none_of_prestos_pyhive_pieces(hook: str) -> None:
    assert getattr(AthenaDialect, hook) is getattr(SqlDialect, hook)
