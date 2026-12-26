"""The one name rule: adjusted and skipped datasource, dataset and member names, and type names that never depend on
order."""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

import slayer.graphql.catalog as catalog
from slayer.api.server import create_app
from slayer.core.enums import DataType
from slayer.graphql.names import graphql_names
from slayer.core.models import Aggregation, DatasetField, DatasetRelationship, DatasourceConfig, SlayerDataset
from slayer.storage.yaml_storage import YAMLStorage
from tests._graphql_fixtures import build_shop, customers_dataset, gql, orders_dataset, rebuilt, serving


def _meta(client: TestClient) -> list[dict[str, Any]]:
    response = gql(client, "{ _meta { skipped { datasource dataset member reason } } }")
    return response.json()["data"]["_meta"]["skipped"]


def _with_datasource(storage: YAMLStorage, *, base: Path, name: str, datasets: list[SlayerDataset]) -> None:
    async def save() -> None:
        await storage.save_datasource(DatasourceConfig(name=name, type="sqlite", database=str(base / "shop.db")))
        for dataset in datasets:
            await storage.save_dataset(dataset.model_copy(update={"data_source": name}))

    asyncio.run(save())


def test_a_type_name_that_would_start_with_a_double_underscore(tmp_path: Path) -> None:
    storage = build_shop(tmp_path)
    _with_datasource(storage, base=tmp_path, name="_", datasets=[customers_dataset()])
    client = serving(create_app(storage=storage))
    assert gql(client, "{ __typename }").json()["data"] == {"__typename": "Query"}
    body = gql(client, "{ shop { customers { region } } }").json()
    assert "errors" not in body
    assert body["data"]["shop"]["customers"]
    assert {"datasource": "_", "dataset": "customers", "member": None, "reason": "invalid name"} in _meta(client)
    assert not [s for s in _meta(client) if s["datasource"] == "_" and s["dataset"] is None]


def test_a_datasource_with_nothing_to_show(tmp_path: Path) -> None:
    storage = build_shop(tmp_path)
    secret = customers_dataset().model_copy(update={"name": "secret", "hidden": True})
    _with_datasource(storage, base=tmp_path, name="a_b", datasets=[secret])
    _with_datasource(storage, base=tmp_path, name="a-b", datasets=[orders_dataset().model_copy(
        update={"relationships": []})])
    client = serving(create_app(storage=storage))
    body = gql(client, "{ a_b { orders { aggregate { count } } } _meta { adjusted { original name } } }").json()
    assert "errors" not in body, body
    assert {"original": "a-b", "name": "a_b"} in body["data"]["_meta"]["adjusted"]
    assert not [s for s in _meta(client) if "secret" in (s["dataset"], s["member"]) or s["datasource"] == "a_b"]


def _pair(*, x_to_y: str, y_to_x: str) -> dict[str, list[SlayerDataset]]:
    def dataset(name: str, *, key: str, to: str) -> SlayerDataset:
        return SlayerDataset(name=name, source=name, data_source="d", fields=[
            DatasetField(name="id", datatype=DataType.INTEGER),
            DatasetField(name=key, datatype=DataType.INTEGER)], primary_key=['id'],
            relationships=[DatasetRelationship(to=to, from_columns=[key], to_columns=["id"])])

    return {"d": [dataset("x", key=x_to_y, to="y"), dataset("y", key=y_to_x, to="x")]}


def test_relationships_that_cannot_be_addressed() -> None:
    names = graphql_names(_pair(x_to_y="y_id", y_to_x="x_id"))
    entries = [s for s in names.skipped if s.reason == "unaddressable relationship"]
    assert {(s.dataset, s.member, s.kind) for s in entries} == {("x", "y", "relationship"), ("y", "x", "relationship")}
    assert all("name the relationships" in (s.detail or "") for s in entries)


def test_a_dataset_aggregation_named_count(tmp_path: Path) -> None:
    storage = build_shop(tmp_path)
    asyncio.run(storage.save_dataset(orders_dataset().model_copy(update={
        "aggregations": [Aggregation(name="Count", expression="SUM({value}) * 2")]})))
    client = serving(create_app(storage=storage))
    container = gql(client, '{ __type(name: "shop_orders_AggregateFunctions") { fields { name type { name } } } }')
    fields = {f["name"]: f["type"]["name"] for f in container.json()["data"]["__type"]["fields"]}
    assert fields["count"] == "Long"
    assert "Count" not in fields
    assert {"datasource": "shop", "dataset": "orders", "member": "Count", "reason": "reserved name"} in _meta(client)
    body = gql(client, "{ shop { orders { aggregate { count } } } }").json()
    assert body["data"]["shop"]["orders"] == [{"aggregate": {"count": 5}}]


def test_names_that_differ_only_by_underscores_or_case(tmp_path: Path) -> None:
    storage = build_shop(tmp_path)
    asyncio.run(storage.save_dataset(orders_dataset().model_copy(update={
        "fields": [*orders_dataset().fields, DatasetField(name="orderedAt", datatype=DataType.DATETIME,
                                                          expression="ordered_at")],
        "aggregations": [Aggregation(name="foo_bar", expression="MAX({value})"),
                         Aggregation(name="fooBar", expression="MIN({value})")]})))
    client = serving(create_app(storage=storage))
    types = {t["name"] for t in gql(client, "{ __schema { types { name } } }").json()["data"]["__schema"]["types"]}
    assert {"shop_orders_Aggregate_foo_bar", "shop_orders_Aggregate_fooBar", "shop_orders_Time_ordered_at",
            "shop_orders_Time_orderedAt"} <= types
    assert not [n for n in types if n.startswith("shop") and n[-1].isdigit()]


def test_datasets_in_two_datasources_whose_type_names_coincide(tmp_path: Path) -> None:
    storage = build_shop(tmp_path)
    plain = orders_dataset().model_copy(update={"relationships": []})
    _with_datasource(storage, base=tmp_path, name="sales",
                     datasets=[plain.model_copy(update={"name": "eu_orders"}), customers_dataset()])
    _with_datasource(storage, base=tmp_path, name="sales_eu",
                     datasets=[plain, plain.model_copy(update={"name": "returns"})])
    client = serving(create_app(storage=storage))
    coinciding = {(s["datasource"], s["dataset"]) for s in _meta(client) if s["reason"] == "coinciding type names"}
    assert coinciding == {("sales", "eu_orders"), ("sales_eu", "orders")}
    body = gql(client, "{ sales { customers { aggregate { count } } } sales_eu { returns { aggregate { count } } } }")
    assert "errors" not in body.json(), body.text
    for document in ("{ sales { eu_orders { id } } }", "{ sales_eu { orders { id } } }"):
        assert gql(client, document).status_code == 400


def test_a_coincidence_names_its_rival() -> None:
    names = graphql_names({"shop": [orders_dataset(), orders_dataset().model_copy(
        update={"name": "orders_Aggregate", "relationships": []})]})
    details = {s.dataset: s.detail for s in names.skipped if s.reason == "coinciding type names"}
    assert "'shop.orders_Aggregate'" in (details["orders"] or "")
    assert "'shop.orders'" in (details["orders_Aggregate"] or "")


@pytest.mark.parametrize("order", [1, -1])
def test_the_result_does_not_depend_on_storage_order(order: int) -> None:
    datasources = {name: [customers_dataset(data_source=name)] for name in ("sales-eu", "sales_eu", "eu-west", "eu west")}
    names = graphql_names(dict(list(datasources.items())[::order]))
    assert names.namespaces == {"sales_eu": "sales_eu"}
    assert {s.datasource for s in names.skipped if s.kind == "datasource"} == {"sales-eu", "eu-west", "eu west"}
    assert {s.reason for s in names.skipped} == {"collision"}


def test_a_dataset_name_holding_a_newline_is_adjusted_and_logged_on_one_line(tmp_path: Path, caplog: Any) -> None:
    names = graphql_names({"shop": [customers_dataset().model_copy(update={"name": "a\nb"})]})
    assert names.datasets == {"shop": {"a\nb": "a_b"}}
    storage = build_shop(tmp_path)
    clash = customers_dataset().model_copy(update={"name": "a\nb"})
    asyncio.run(storage.save_dataset(clash))
    asyncio.run(storage.save_dataset(clash.model_copy(update={"name": "a b"})))
    with caplog.at_level("WARNING", logger="slayer.graphql.schema"):
        assert gql(serving(create_app(storage=storage)), "{ __typename }").status_code == 200
    lines = [r.getMessage() for r in caplog.records if "a\\nb" in r.getMessage()]
    assert lines
    assert all("\n" not in line for line in lines)



def _order_items(*, relationship: DatasetRelationship) -> SlayerDataset:
    """``order-items``, one per order over the orders table, related to ``orders`` by ``relationship``."""
    return SlayerDataset(name="order-items", source="orders", data_source="shop", fields=[
        DatasetField(name="id", datatype=DataType.INTEGER),
        DatasetField(name="order_id", datatype=DataType.INTEGER, expression="id")], primary_key=['id'], relationships=[relationship])


_TO_ORDERS = DatasetRelationship(to="orders", from_columns=["order_id"], to_columns=["id"])


def _type_fields(client: TestClient, name: str) -> set[str]:
    response = gql(client, "query($n: String!) { __type(name: $n) { fields { name } } }", {"n": name})
    return {f["name"] for f in response.json()["data"]["__type"]["fields"]}


def test_a_relationship_to_a_dataset_with_an_adjusted_name(tmp_path: Path) -> None:
    storage = build_shop(tmp_path)
    items = _order_items(relationship=_TO_ORDERS)
    skewed = DatasetField(name="order_id", datatype=DataType.INTEGER,
                          expression="CASE id WHEN 1 THEN 5 WHEN 2 THEN 5 ELSE id END")  # orders 5, 3, 4 have 3, 1, 1
    asyncio.run(storage.save_dataset(items.model_copy(update={"fields": [items.fields[0], skewed]})))
    client = serving(create_app(storage=storage))
    assert "orders" in _type_fields(client, "shop_order_items")
    assert "order_items" in _type_fields(client, "shop_orders")
    body = gql(client, "{ shop { orders(orderBy: [{id: ASC}]) { id order_items { aggregate { count } } } } }").json()
    assert "errors" not in body, body
    rest = client.post("/query", json={"population": "orders", "dimensions": ["orders.id"],
                                       "metrics": ['count(orders."order-items".*)'],
                                       "order": [{"field": "orders.id", "direction": "asc"}]})
    assert rest.status_code == 200, rest.text
    got = [(o["id"], o["order_items"]["aggregate"]["count"]) for o in body["data"]["shop"]["orders"]]
    assert got == [(r["orders.id"], next(v for k, v in r.items() if k != "orders.id")) for r in rest.json()["data"]]
    through = gql(client, "{ shop { orders(where: {order_items: {aggregate: {count: {gte: 1}}}}, "
                          "orderBy: [{order_items: {aggregate: {count: DESC}}}, {id: ASC}]) "
                          "{ id order_items { aggregate { count } } } } }").json()
    assert "errors" not in through, through
    assert [(o["id"], o["order_items"]["aggregate"]["count"]) for o in through["data"]["shop"]["orders"]] == [
        (5, 3), (3, 1), (4, 1)]
    assert not [s for s in _meta(client) if s["member"] in ("order-items", "order_items", "orders")]


def test_a_hidden_dataset_edge_that_takes_a_relationship_token(tmp_path: Path) -> None:
    storage = build_shop(tmp_path)
    asyncio.run(storage.save_dataset(SlayerDataset(
        name="legacy_customers", source="customers", data_source="shop", hidden=True,
        fields=[DatasetField(name="id", datatype=DataType.INTEGER)], primary_key=['id'],
        relationships=[DatasetRelationship(name="customers", to="orders", from_columns=["id"],
                                           to_columns=["customer_id"])])))
    client = serving(create_app(storage=storage))
    assert "customers" not in _type_fields(client, "shop_orders")
    skipped = _meta(client)
    assert {"datasource": "shop", "dataset": "orders", "member": "customers",
            "reason": "unaddressable relationship"} in skipped
    assert not [s for s in skipped if "legacy_customers" in (s["dataset"], s["member"])]


def test_a_named_relationship_with_an_invalid_name(tmp_path: Path) -> None:
    storage = build_shop(tmp_path)
    asyncio.run(storage.save_dataset(_order_items(relationship=_TO_ORDERS)))
    asyncio.run(storage.save_dataset(orders_dataset().model_copy(update={"relationships": [
        *orders_dataset().relationships,
        DatasetRelationship(name="line-items", to="order-items", from_columns=["id"], to_columns=["order_id"])]})))
    client = serving(create_app(storage=storage))
    assert "line-items" not in _type_fields(client, "shop_orders")
    assert {"datasource": "shop", "dataset": "orders", "member": "line-items", "reason": "invalid name"} in _meta(client)


@pytest.mark.parametrize("default", [True, False], ids=["with-default", "without-default"])
def test_a_stored_dataset_with_a_reserved_variable(tmp_path: Path, default: bool) -> None:
    """Spec scenario (title kept): a ``__slayer_`` variable is read as any other variable starting with ``__``."""
    storage = build_shop(tmp_path)
    client = serving(create_app(storage=storage))
    rebuilt(client)  # the startup build ends before the save, so the next build reads the saved dataset
    saved = client.put("/datasets/recent", json=SlayerDataset(
        name="recent", data_source="shop", fields=orders_dataset().fields,
        source="SELECT * FROM orders WHERE status <> '{__slayer_w0}'",
        query_variables={"__slayer_w0": "open"} if default else {}).model_dump(mode="json", exclude_none=True))
    assert saved.status_code == 200, saved.text
    rebuilt(client)
    recent = [s["reason"] for s in _meta(client) if s["dataset"] == "recent"]
    if default:
        assert "recent" in _type_fields(client, "Namespace_shop")
        assert recent == []
    else:
        assert "recent" not in _type_fields(client, "Namespace_shop")
        assert recent == ["needs a variable"]
    body: dict[str, Any] = {"population": "recent", "dimensions": ["recent.id"]}
    rest = client.post("/query", json=body if default else {**body, "variables": {"__slayer_w0": "open"}})
    assert rest.status_code == 200, rest.text
    assert len(rest.json()["data"]) == 4


def test_a_dataset_that_failed_to_build_has_no_adjusted_entry(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    storage = build_shop(tmp_path)
    asyncio.run(storage.save_dataset(_order_items(relationship=_TO_ORDERS)))
    spec = catalog._spec

    def failing(dataset: SlayerDataset, **kwargs: Any) -> Any:
        if dataset.name == "order-items":
            raise RuntimeError("cannot build the types of order-items")
        return spec(dataset, **kwargs)

    monkeypatch.setattr(catalog, "_spec", failing)
    client = serving(create_app(storage=storage))
    body = gql(client, "{ _meta { adjusted { dataset original name } } }").json()
    assert not [a for a in body["data"]["_meta"]["adjusted"] if a["dataset"] == "order-items"]
    assert {"datasource": "shop", "dataset": "order-items", "member": None, "reason": "failed to build"} in _meta(client)
