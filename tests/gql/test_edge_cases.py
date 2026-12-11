"""GraphQL edge cases: exact operands, paging bounds, empty nested objects, odd member names and hidden error text."""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

from fastapi.testclient import TestClient
from graphql import GraphQLInputObjectType, GraphQLObjectType

from slayer.api.server import create_app
from slayer.core.enums import DataType
from slayer.core.models import DatasetField
from slayer.graphql.scalars import SCALARS
from slayer.core.graphql_names import graphql_names
from slayer.graphql.types import build_schema
from slayer.storage.sqlite_conn import transaction
from slayer.storage.yaml_storage import YAMLStorage
from tests._graphql_fixtures import build_shop, build_shop_duckdb, customers_dataset, gql, orders_dataset, serving


def _data(response: Any) -> Any:
    assert response.status_code == 200, response.text
    return response.json()["data"]


def _with_orders_fields(storage: YAMLStorage, *fields: DatasetField) -> YAMLStorage:
    dataset = orders_dataset()
    asyncio.run(storage.save_dataset(dataset.model_copy(update={"fields": [*dataset.fields, *fields]})))
    return storage


def test_decimal_list_keeps_its_digits(tmp_path: Path) -> None:
    client = serving(create_app(storage=build_shop_duckdb(tmp_path)))
    exact = "12345678901234567.89"
    by_eq = _data(gql(client, '{ shop { orders(where: {amount: {eq: "%s"}}) { id } } }' % exact))
    by_in = _data(gql(client, '{ shop { orders(where: {amount: {in: ["%s"]}}) { id } } }' % exact))
    assert by_eq["shop"]["orders"] == [{"id": 5}]
    assert by_in["shop"]["orders"] == [{"id": 5}]


def test_decimal_keeps_its_digits_end_to_end(tmp_path: Path) -> None:
    client = serving(create_app(storage=build_shop_duckdb(tmp_path)))
    found = _data(gql(client, "{ shop { orders(where: {id: {eq: 5}}) { amount } } }"))
    assert found["shop"]["orders"] == [{"amount": "12345678901234567.89"}]


def test_limit_zero_is_empty(client: TestClient) -> None:
    assert _data(gql(client, "{ shop { orders(limit: 0) { id } } }"))["shop"]["orders"] == []


def test_nested_selection_with_no_member_is_an_empty_object(client: TestClient) -> None:
    rows = _data(gql(client, "{ shop { orders(orderBy: [{id: ASC}], limit: 2) "
                             "{ id customers { __typename } aggregate { __typename } } } }"))["shop"]["orders"]
    assert rows == [
        {"id": n, "customers": {"__typename": "shop_customers"},
         "aggregate": {"__typename": "shop_orders_AggregateFunctions"}}
        for n in (1, 2)
    ]


def test_order_by_a_granularity_that_is_not_selected_is_refused(client: TestClient) -> None:
    rest = client.post("/query", json={"population": "orders", "dimensions": ["orders.status"],
                                       "order": [{"field": "date_trunc('month', orders.ordered_at)",
                                                  "direction": "desc"}]})
    assert rest.status_code == 400, rest.text
    response = gql(client, "{ shop { orders(orderBy: [{ordered_at: {month: DESC}}]) { status } } }")
    assert response.status_code == 200
    body = response.json()
    assert body["data"] == {"shop": {"orders": None}}
    [error] = body["errors"]
    assert (error["extensions"]["code"], error["path"]) == ("BAD_QUERY", ["shop", "orders"])
    assert "ordered_at { month }" in error["message"]
    assert "date_trunc" not in error["message"]


def test_a_field_with_no_data_type_is_a_value() -> None:
    dataset = orders_dataset()
    dataset = dataset.model_copy(update={"fields": [*dataset.fields, DatasetField(name="note", expression="status", datatype=None)]})

    async def unused(*_args: Any, **_kwargs: Any) -> Any:
        raise AssertionError

    datasets = {"shop": [dataset, customers_dataset()]}
    built = build_schema(datasets_by_datasource=datasets, names=graphql_names(datasets), returned={}, granularities={},
                         failed=[], resolve=unused)
    orders = built.graphql_schema.get_type("shop_orders")
    where = built.graphql_schema.get_type("shop_orders_Where")
    assert isinstance(orders, GraphQLObjectType)
    assert isinstance(where, GraphQLInputObjectType)
    assert orders.fields["note"].type is SCALARS["Value"]
    assert where.fields["note"].type.name == "ValueFilter"


def test_a_member_named_like_a_query_keyword(tmp_path: Path) -> None:
    storage = _with_orders_fields(build_shop(tmp_path),
                                  DatasetField(name="in", datatype=DataType.STRING, expression="status"))
    client = serving(create_app(storage=storage))
    rows = _data(gql(client, '{ shop { orders(where: {in: {eq: "open"}}) { in } } }'))["shop"]["orders"]
    assert rows == [{"in": "open"}]


def test_a_hostile_string_matches_only_itself(client: TestClient) -> None:
    rows = _data(gql(client, '{ shop { orders(where: {status: {in: ["paid", "x\' or 1=1 --"]}}) '
                             '{ aggregate { count } } } }'))["shop"]["orders"]
    assert rows == [{"aggregate": {"count": 3}}]


def test_like_escapes_a_wildcard_with_a_backslash(tmp_path: Path) -> None:
    storage = build_shop(tmp_path)
    with transaction(str(tmp_path / "shop.db")) as con:
        con.execute("UPDATE orders SET status = '50%' WHERE id = 1")
        con.execute("UPDATE orders SET status = '500' WHERE id = 2")
    client = serving(create_app(storage=storage))
    escaped = _data(gql(client, '{ shop { orders(where: {status: {like: "50\\\\%"}}) { id } } }'))["shop"]["orders"]
    wildcard = _data(gql(client, '{ shop { orders(where: {status: {like: "50%"}}, orderBy: [{id: ASC}]) { id } } }'))
    assert escaped == [{"id": 1}]
    assert wildcard["shop"]["orders"] == [{"id": 1}, {"id": 2}]
