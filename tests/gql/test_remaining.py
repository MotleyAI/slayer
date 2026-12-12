"""Requests GraphQL hands to POST /query unread, null tests, paging and document limits, and the names the schema
leaves out: a relationship to its own dataset, a datasource named _meta, a type name that meets a namespace type."""

from __future__ import annotations

import asyncio
import logging
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from slayer.api.server import create_app
from slayer.core.enums import DataType
from slayer.core.models import DatasetField, DatasetRelationship, DatasourceConfig
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.storage.sqlite_conn import transaction
from slayer.storage.yaml_storage import YAMLStorage
from tests._graphql_fixtures import build_shop, customers_dataset, gql, orders_dataset, rebuilt, serving


def _ids(response: Any) -> list[int]:
    assert response.status_code == 200, response.text
    body = response.json()
    assert "errors" not in body, body
    return sorted(r["id"] for r in body["data"]["shop"]["orders"])


def _refused(response: Any) -> None:
    assert response.status_code == 400, response.text
    body = response.json()
    assert "data" not in body
    assert [e["extensions"]["code"] for e in body["errors"]] == ["INVALID_QUERY"]


def no_engine(monkeypatch: pytest.MonkeyPatch) -> list[object]:
    calls: list[object] = []

    async def record(self: Any, *args: Any, **kwargs: Any) -> Any:
        calls.append(kwargs)
        raise AssertionError("a refused request ran a query")

    monkeypatch.setattr(SlayerQueryEngine, "execute", record)
    return calls


@pytest.fixture
def no_status(tmp_path: Path) -> TestClient:
    """The shop with order 3 holding no status."""
    storage = build_shop(tmp_path)
    with transaction(str(tmp_path / "shop.db")) as con:
        con.execute("UPDATE orders SET status = NULL WHERE id = 3")
    return serving(create_app(storage=storage))


def _same_as_rest(client: TestClient, *, where: str, rest_filter: str, variables: dict[str, Any]) -> None:
    """The root field answers as POST /query answers the filter with ``variables`` bound."""
    rest = client.post("/query", json={"population": "orders", "dimensions": ["orders.id"],
                                       "filter": [rest_filter], "variables": variables})
    response = gql(client, f"{{ shop {{ orders(where: {where}) {{ id }} }} }}")
    assert response.status_code == 200, response.text
    body = response.json()
    if rest.status_code == 200:
        assert _ids(response) == sorted(r["orders.id"] for r in rest.json()["data"])
        return
    assert rest.status_code == 400, rest.text
    assert body["data"] == {"shop": {"orders": None}}
    [error] = body["errors"]
    assert (error["extensions"]["code"], error["path"]) == ("BAD_QUERY", ["shop", "orders"])


@pytest.mark.parametrize(("op", "rest_op"), [("in", "in"), ("notIn", "not in")])
def test_an_empty_list(client: TestClient, op: str, rest_op: str) -> None:
    _same_as_rest(client, where=f"{{status: {{{op}: []}}}}", rest_filter=f"orders.status {rest_op} {{_w0}}",
                  variables={"_w0": []})


@pytest.mark.parametrize(("op", "rest_op"), [("in", "in"), ("notIn", "not in")])
def test_a_null_element_of_a_list(client: TestClient, op: str, rest_op: str) -> None:
    _same_as_rest(client, where=f'{{status: {{{op}: ["paid", null]}}}}',
                  rest_filter=f"orders.status {rest_op} {{_w0}}", variables={"_w0": ["paid", None]})


def test_null_tests(no_status: TestClient) -> None:
    def ids(test: str) -> list[int]:
        return _ids(gql(no_status, f"{{ shop {{ orders(where: {{status: {test}}}) {{ id }} }} }}"))

    assert ids("{eq: null}") == ids("{isNull: true}") == [3]
    assert ids("{ne: null}") == ids("{isNull: false}") == [1, 2, 4, 5]
    assert ids("{isNull: null}") == [1, 2, 3, 4, 5]


def test_an_eq_variable_set_to_null(no_status: TestClient) -> None:
    query = "query($s: String) { shop { orders(where: {status: {eq: $s}}) { id } } }"
    assert _ids(gql(no_status, query, {"s": None})) == [3]
    assert _ids(gql(no_status, query)) == [1, 2, 3, 4, 5]


@pytest.mark.parametrize("paging", ["limit: -1", "offset: -1"])
def test_negative_paging(client: TestClient, no_engine: list[object], paging: str) -> None:
    _refused(gql(client, f"{{ shop {{ orders({paging}) {{ id }} }} }}"))
    assert no_engine == []


def test_offset_defaults_to_zero(client: TestClient) -> None:
    rows = [gql(client, f"{{ shop {{ orders(limit: 2, orderBy: [{{id: ASC}}]{paging}) {{ id status }} }} }}")
            for paging in ("", ", offset: 0")]
    assert rows[0].json() == rows[1].json()
    assert len(rows[0].json()["data"]["shop"]["orders"]) == 2


def test_a_document_nested_too_deeply_to_parse(client: TestClient) -> None:
    _refused(gql(client, "{ a " * 10_000 + "}" * 10_000))
    assert _ids(gql(client, "{ shop { orders(limit: 1, orderBy: [{id: ASC}]) { id } } }")) == [1]


def test_a_document_with_no_operation(client: TestClient) -> None:
    response = gql(client, "fragment F on Query { __typename }")
    _refused(response)
    assert "no operation" in response.json()["errors"][0]["message"]


def test_extensions_and_a_null_operation_name(client: TestClient) -> None:
    response = client.post("/graphql", json={"query": "{ __typename }", "operationName": None,
                                             "extensions": {"trace": True}})
    assert response.status_code == 200, response.text
    assert response.json() == {"data": {"__typename": "Query"}}


def _with_referrer(storage: YAMLStorage) -> YAMLStorage:
    dataset = customers_dataset()
    asyncio.run(storage.save_dataset(dataset.model_copy(update={
        "fields": [*dataset.fields, DatasetField(name="referrer_id", datatype=DataType.INTEGER)],
        "relationships": [DatasetRelationship(name="referrer", to="customers", from_columns=["referrer_id"],
                                              to_columns=["id"])]})))
    return storage


def _type_fields(client: TestClient, name: str) -> set[str]:
    response = gql(client, "query($n: String!) { __type(name: $n) { fields { name } } }", {"n": name})
    return {f["name"] for f in response.json()["data"]["__type"]["fields"]}


def _skipped(client: TestClient) -> list[dict[str, Any]]:
    response = gql(client, "{ _meta { skipped { datasource dataset member reason } } }")
    assert response.status_code == 200, response.text
    return response.json()["data"]["_meta"]["skipped"]


def test_a_relationship_to_its_own_dataset(tmp_path: Path) -> None:
    client = serving(create_app(storage=_with_referrer(build_shop(tmp_path))))
    assert "referrer" not in _type_fields(client, "shop_customers")
    assert {"datasource": "shop", "dataset": "customers", "member": "referrer",
            "reason": "not a simple path"} in _skipped(client)


def test_a_datasource_named_meta(tmp_path: Path) -> None:
    storage = build_shop(tmp_path)

    async def save() -> None:
        await storage.save_datasource(DatasourceConfig(name="_meta", type="sqlite", database=str(tmp_path / "shop.db")))
        await storage.save_dataset(orders_dataset(data_source="_meta").model_copy(update={"relationships": []}))

    asyncio.run(save())
    client = serving(create_app(storage=storage))
    assert {"datasource": "_meta", "dataset": None, "member": None, "reason": "reserved name"} in _skipped(client)


def test_a_dataset_type_name_that_meets_a_namespace_type(tmp_path: Path) -> None:
    storage = build_shop(tmp_path)

    async def save() -> None:
        await storage.save_datasource(DatasourceConfig(name="Namespace", type="sqlite",
                                                       database=str(tmp_path / "shop.db")))
        await storage.save_dataset(orders_dataset(data_source="Namespace").model_copy(
            update={"name": "shop", "relationships": []}))
        await storage.save_dataset(orders_dataset(data_source="Namespace").model_copy(update={"relationships": []}))

    asyncio.run(save())
    client = serving(create_app(storage=storage))
    root = gql(client, "{ __schema { queryType { fields { name type { ofType { name } } } } } }").json()["data"]
    types = {f["name"]: f["type"]["ofType"]["name"] for f in root["__schema"]["queryType"]["fields"]}
    assert types["shop"] == "Namespace_shop"
    assert "orders" in _type_fields(client, "Namespace_shop")
    assert _type_fields(client, types["Namespace"]) == {"orders"}
    assert {"datasource": "Namespace", "dataset": "shop", "member": None,
            "reason": "coinciding type names"} in _skipped(client)


def test_a_skipped_name_is_logged_once(tmp_path: Path, caplog: pytest.LogCaptureFixture) -> None:
    storage = build_shop(tmp_path)
    dataset = orders_dataset()
    asyncio.run(storage.save_dataset(dataset.model_copy(update={
        "fields": [*dataset.fields, DatasetField(name="not", datatype=DataType.STRING, expression="status")]})))
    client = serving(create_app(storage=storage))
    with caplog.at_level(logging.WARNING):
        assert gql(client, "{ shop { orders(limit: 1) { id } } }").status_code == 200
        region = customers_dataset().model_copy(update={"description": "Where customers live."})
        assert client.put("/datasets/customers", json=region.model_dump(mode="json", exclude_none=True)).is_success
        rebuilt(client)
        schema = gql(client, '{ __type(name: "shop_customers") { description } }').json()["data"]["__type"]
        assert schema["description"] == "Where customers live."
    assert len([r for r in caplog.records if "'not' skipped" in r.getMessage()]) == 1
