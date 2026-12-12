"""GraphQL over HTTP: media types, request caps, field caps, the schema-unavailable answer and hidden suggestions."""

from __future__ import annotations


import pytest
from fastapi.testclient import TestClient

from slayer.api.server import create_app
from slayer.storage.yaml_storage import YAMLStorage
from tests._graphql_fixtures import GRAPHQL_RESPONSE, gql, serving


def test_media_type_follows_accept(client: TestClient) -> None:
    strict = gql(client, "mutation { x }")
    plain = gql(client, "mutation { x }", accept="application/json")
    assert (strict.status_code, strict.headers["content-type"]) == (400, GRAPHQL_RESPONSE)
    assert (plain.status_code, plain.headers["content-type"]) == (200, "application/json")
    for response in (strict, plain):
        body = response.json()
        assert "data" not in body
        assert [e["extensions"]["code"] for e in body["errors"]] == ["INVALID_QUERY"]


def test_a_body_that_is_not_json_is_refused_in_both_media_types(client: TestClient) -> None:
    for accept in (GRAPHQL_RESPONSE, "application/json"):
        response = client.post("/graphql", content="{not json", headers={"Content-Type": "application/json",
                                                                          "Accept": accept})
        assert response.status_code == 400


def test_a_body_nested_too_deeply_is_not_json(client: TestClient) -> None:
    body = '{"query": "{ shop { orders { id } } }", "variables": {"v": ' + "[" * 100_000 + "]" * 100_000 + "}}"
    response = client.post("/graphql", content=body, headers={"Content-Type": "application/json"})
    assert response.status_code == 400


def test_request_too_large(shop: YAMLStorage, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SLAYER_GRAPHQL_MAX_REQUEST_BYTES", "2000")
    monkeypatch.setenv("SLAYER_GRAPHQL_MAX_DOCUMENT_BYTES", "1000")
    client = serving(create_app(storage=shop))
    response = gql(client, "query($v: String) { shop { orders { id } } }", {"v": "x" * 3000})
    assert response.status_code == 400
    assert "data" not in response.json()


def test_too_many_field_selections(client: TestClient) -> None:
    document = "{ shop { orders { " + "status " * 9000 + "} } }"
    response = gql(client, document)
    assert response.status_code == 400
    assert response.json()["errors"][0]["extensions"]["code"] == "INVALID_QUERY"


def test_a_document_nested_too_deeply_is_refused(client: TestClient) -> None:
    response = gql(client, "{ shop { orders(where: " + "{not: " * 3000 + "{}" + "}" * 3000 + ") { id } } }")
    assert response.status_code == 400
    assert response.json()["errors"][0]["extensions"]["code"] == "INVALID_QUERY"


def test_merged_fields_count_once(client: TestClient) -> None:
    body = gql(client, "{ shop { " + "orders { id } " * 11 + "} }").json()
    assert "errors" not in body
    assert len(body["data"]["shop"]["orders"]) == 5
