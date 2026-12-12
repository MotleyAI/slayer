"""Introspection off: __schema, __type and _meta refused, __typename answered, and no error suggests a name, on
graphql-core 3.3 (hide_suggestions) and on the 3.2 path (suggestions removed from the text)."""

from __future__ import annotations

from typing import Any

import pytest
from fastapi.testclient import TestClient

from slayer.api.server import create_app
from slayer.graphql import route
from slayer.graphql.settings import GraphQLSettings
from slayer.storage.yaml_storage import YAMLStorage
from tests._graphql_fixtures import gql, serving


@pytest.fixture(params=["3.3", "3.2"])
def closed(request: pytest.FixtureRequest, shop: YAMLStorage, monkeypatch: pytest.MonkeyPatch) -> TestClient:
    """A client with introspection off, on the suggestion handling of each graphql-core release line."""
    monkeypatch.setenv("SLAYER_GRAPHQL_INTROSPECTION", "off")
    if request.param == "3.2":
        monkeypatch.setattr(route, "HIDE_SUGGESTIONS", {})
    return serving(create_app(storage=shop))


def _refused(response: Any) -> list[str]:
    assert response.status_code == 400, response.text
    body = response.json()
    assert "data" not in body
    assert {e["extensions"]["code"] for e in body["errors"]} == {"INVALID_QUERY"}
    return [e["message"] for e in body["errors"]]


@pytest.mark.parametrize("query", [
    "{ __schema { types { name } } }",
    '{ __type(name: "shop_orders") { name } }',
    "{ _meta { skipped { reason } } }",
])
def test_introspection_off_refuses_the_schema(closed: TestClient, query: str) -> None:
    _refused(gql(closed, query))


def test_introspection_off_keeps_typename(closed: TestClient) -> None:
    body = gql(closed, "{ __typename shop { __typename } }").json()
    assert body == {"data": {"__typename": "Query", "shop": {"__typename": "Namespace_shop"}}}


def test_introspection_off_suggests_no_field(closed: TestClient) -> None:
    for message in _refused(gql(closed, "{ shop { ordrs { id } } }")):
        assert "orders" not in message
        assert "Did you mean" not in message


def test_introspection_off_suggests_no_input_key(closed: TestClient) -> None:
    query = "query($w: shop_orders_Where) { shop { orders(where: $w) { id } } }"
    for message in _refused(gql(closed, query, {"w": {"stauts": {"eq": "paid"}}})):
        assert "stauts" in message
        assert "status" not in message.replace("stauts", "")
        assert "Did you mean" not in message


def test_introspection_on_suggests(client: TestClient) -> None:
    assert "orders" in gql(client, "{ shop { ordrs { id } } }").json()["errors"][0]["message"]


@pytest.mark.parametrize(("value", "on"), [("OFF", False), ("Off", False), ("0", False), ("false", False),
                                           ("ON", True), ("1", True), ("True", True)])
def test_introspection_setting_values(value: str, on: bool) -> None:
    assert GraphQLSettings.from_env({"SLAYER_GRAPHQL_INTROSPECTION": value}).introspection is on


def test_an_invalid_introspection_setting_fails_startup(shop: YAMLStorage, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SLAYER_GRAPHQL_INTROSPECTION", "maybe")
    with pytest.raises(ValueError, match="SLAYER_GRAPHQL_INTROSPECTION"):
        create_app(storage=shop)
