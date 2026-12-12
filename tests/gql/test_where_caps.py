"""A ``where`` is bounded per dataset root field: list elements and conditions, counted on the coerced variables."""

from __future__ import annotations

from typing import Any

import pytest
from fastapi.testclient import TestClient

from slayer.api.server import create_app
from slayer.graphql.settings import GraphQLSettings
from slayer.storage.yaml_storage import YAMLStorage
from tests._graphql_fixtures import gql

_IN = "query($ids: [Long]) { shop { orders(where: {id: {in: $ids}}) { id } } }"


def _refused(response: Any, *, naming: str) -> None:
    assert response.status_code == 400, response.text
    body = response.json()
    assert "data" not in body
    [error] = body["errors"]
    assert error["extensions"]["code"] == "INVALID_QUERY"
    assert "shop.orders" in error["message"]
    assert naming in error["message"].replace(",", "")


def _ran(response: Any) -> None:
    assert response.status_code == 200, response.text
    assert "errors" not in response.json(), response.text


def _or(count: int) -> str:
    return "{or: [%s]}" % ", ".join("{id: {eq: %d}}" % i for i in range(count))


def test_a_list_at_the_maximum(client: TestClient) -> None:
    _ran(gql(client, _IN, {"ids": list(range(1000))}))


def test_a_list_over_the_maximum(client: TestClient, no_engine: list[object]) -> None:
    ids = list(range(1001))
    _refused(gql(client, "{ shop { orders(where: {id: {in: %s}}) { id } } }" % ids), naming="1000")
    _refused(gql(client, _IN, {"ids": ids}), naming="1000")
    assert no_engine == []


def test_too_many_conditions(client: TestClient, no_engine: list[object]) -> None:
    _refused(gql(client, "{ shop { orders(where: %s) { id } } }" % _or(101)), naming="100")
    assert no_engine == []


@pytest.mark.parametrize("grain", ["value", "month"])
def test_a_time_list_counts_each_element(client: TestClient, grain: str) -> None:
    query = "query($t: [DateTime]) { shop { orders(where: {ordered_at: {%s: {in: $t}}}) { id } } }" % grain
    _refused(gql(client, query, {"t": ["2025-01-01 00:00:00"] * 101}), naming="100")
    _ran(gql(client, query, {"t": ["2025-01-01 00:00:00"] * 100}))


def test_each_root_field_is_counted_alone(client: TestClient) -> None:
    _ran(gql(client, "{ shop { a: orders(where: %s) { id } b: orders(where: %s) { id } } }" % (_or(60), _or(60))))


@pytest.mark.parametrize("name", ["SLAYER_GRAPHQL_MAX_LIST_VALUES", "SLAYER_GRAPHQL_MAX_WHERE_CONDITIONS"])
def test_a_setting_that_is_not_a_positive_integer(
    shop: YAMLStorage, monkeypatch: pytest.MonkeyPatch, name: str,
) -> None:
    monkeypatch.setenv(name, "0")
    with pytest.raises(ValueError, match=name):
        create_app(storage=shop)


def test_the_maxima_follow_the_settings(shop: YAMLStorage, monkeypatch: pytest.MonkeyPatch) -> None:
    settings = GraphQLSettings.from_env({"SLAYER_GRAPHQL_MAX_LIST_VALUES": "3",
                                         "SLAYER_GRAPHQL_MAX_WHERE_CONDITIONS": "2"})
    assert (settings.max_list_values, settings.max_where_conditions) == (3, 2)
    monkeypatch.setenv("SLAYER_GRAPHQL_MAX_LIST_VALUES", "3")
    monkeypatch.setenv("SLAYER_GRAPHQL_MAX_WHERE_CONDITIONS", "2")
    client = TestClient(create_app(storage=shop))
    _refused(gql(client, _IN, {"ids": [1, 2, 3, 4]}), naming="3")
    _ran(gql(client, _IN, {"ids": [1, 2, 3]}))
    _refused(gql(client, "{ shop { orders(where: %s) { id } } }" % _or(3)), naming="2")
