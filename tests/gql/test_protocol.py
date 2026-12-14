"""GraphQL over HTTP: the body rules, the operation that runs, the order of the checks, the 405 answer and the
GraphiQL page."""

from __future__ import annotations

import logging
import re
from typing import Any

import pytest
from fastapi.testclient import TestClient

from slayer.api.server import create_app
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.graphql import schema as schema_module
from slayer.storage.yaml_storage import YAMLStorage
from tests._graphql_fixtures import GRAPHQL_RESPONSE, gql, serving

_ACCEPTS = [GRAPHQL_RESPONSE, "application/json"]


def no_engine(monkeypatch: pytest.MonkeyPatch) -> list[object]:
    calls: list[object] = []

    async def record(self: Any, *args: Any, **kwargs: Any) -> Any:
        calls.append(kwargs)
        raise AssertionError("a refused request ran a query")

    monkeypatch.setattr(SlayerQueryEngine, "execute", record)
    return calls


def _post(client: TestClient, body: Any, *, accept: str = GRAPHQL_RESPONSE) -> Any:
    return client.post("/graphql", json=body, headers={"Accept": accept})


def _one_error(response: Any, *, status: int, code: str, media_type: str = GRAPHQL_RESPONSE) -> str:
    """The message of the one error ``response`` holds, after checking its status, code and media type."""
    assert (response.status_code, response.headers["content-type"]) == (status, media_type), response.text
    body = response.json()
    assert "data" not in body
    [error] = body["errors"]
    assert error["extensions"]["code"] == code
    return error["message"]


@pytest.mark.parametrize("accept", _ACCEPTS)
@pytest.mark.parametrize(("body", "key"), [
    ({"query": "{ __typename }", "variables": [1]}, "variables"),
    ({"query": 1}, "query"),
    ({}, "query"),
    ({"query": "{ __typename }", "operationName": 3}, "operationName"),
    ({"query": "{ __typename }", "extensions": "x"}, "extensions"),
])
def test_a_body_key_of_the_wrong_type_is_named(client: TestClient, body: dict[str, Any], key: str,
                                               accept: str) -> None:
    message = _one_error(_post(client, body, accept=accept), status=400, code="INVALID_QUERY", media_type=accept)
    assert key in message


@pytest.mark.parametrize("accept", _ACCEPTS)
def test_a_batched_body(client: TestClient, no_engine: list[object], accept: str) -> None:
    batch = [{"query": "{ shop { orders { id } } }"}, {"query": "{ shop { customers { id } } }"}]
    message = _one_error(_post(client, batch, accept=accept), status=400, code="INVALID_QUERY", media_type=accept)
    assert "batched requests are not supported" in message
    assert no_engine == []


def test_a_body_that_is_not_an_object(client: TestClient) -> None:
    _one_error(_post(client, "{ __typename }"), status=400, code="INVALID_QUERY")


def test_a_persisted_query(client: TestClient) -> None:
    body = {"extensions": {"persistedQuery": {"version": 1, "sha256Hash": "abc"}}}
    _one_error(_post(client, body), status=400, code="PERSISTED_QUERY_NOT_SUPPORTED")


def test_other_keys_are_ignored(client: TestClient) -> None:
    response = _post(client, {"query": "{ __typename }", "variables": None, "id": 7})
    assert response.json() == {"data": {"__typename": "Query"}}


def test_several_operations_and_no_name(client: TestClient) -> None:
    query = "query A { __typename } query B { __typename }"
    unnamed = _one_error(gql(client, query), status=400, code="INVALID_QUERY")
    unknown = _one_error(gql(client, query, operationName="C"), status=400, code="INVALID_QUERY")
    assert "operationName" in unnamed
    assert "'C'" in unknown


def test_media_type_parameters(client: TestClient) -> None:
    response = client.post("/graphql", content='{"query": "{ __typename }"}',
                           headers={"Content-Type": "Application/JSON; charset=utf-8"})
    assert response.status_code == 200
    assert response.json() == {"data": {"__typename": "Query"}}


@pytest.mark.parametrize("accept", _ACCEPTS)
def test_another_content_type(client: TestClient, no_engine: list[object], accept: str) -> None:
    response = client.post("/graphql", content="query={shop{orders{id}}}",
                           headers={"Content-Type": "application/x-www-form-urlencoded", "Accept": accept})
    _one_error(response, status=415, code="INVALID_QUERY", media_type=accept)
    assert no_engine == []


def _failing_build(**_kwargs: Any) -> Any:
    raise RuntimeError("cannot build")


def test_the_order_of_the_checks(shop: YAMLStorage, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(schema_module, "build_schema", _failing_build)
    client = serving(create_app(storage=shop))
    _one_error(gql(client, "{ __typename }"), status=503, code="INTERNAL")  # the first build fails
    as_text = client.post("/graphql", content="{not json", headers={"Content-Type": "text/plain"})
    as_json = client.post("/graphql", content="{not json", headers={"Content-Type": "application/json"})
    no_schema = gql(client, "{ __typename }")
    assert [r.status_code for r in (as_text, as_json, no_schema)] == [415, 400, 503]
    for response in (as_text, as_json, no_schema):
        assert len(response.json()["errors"]) == 1


def test_no_schema_yet_has_retry_after(
    shop: YAMLStorage, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture,
) -> None:
    monkeypatch.setattr(schema_module, "build_schema", _failing_build)
    with caplog.at_level(logging.WARNING, logger="slayer.graphql.schema"):
        response = gql(serving(create_app(storage=shop)), "{ __typename }")
    _one_error(response, status=503, code="INTERNAL")
    assert 1 <= int(response.headers["retry-after"]) <= 10
    assert any("build failed" in r.getMessage() for r in caplog.records)


def _method_not_allowed(response: Any, *, allow: str) -> None:
    _one_error(response, status=405, code="METHOD_NOT_ALLOWED", media_type="application/json")
    assert response.headers["allow"] == allow


def test_graphiql_is_off_by_default(client: TestClient) -> None:
    response = client.get("/graphql", headers={"Accept": "text/html"})
    _method_not_allowed(response, allow="POST")
    assert "graphiql" not in response.text.lower()


@pytest.mark.parametrize("accept", ["application/json", "*/*", "text/*", "text/html;q=0"])
def test_a_query_in_the_url(shop: YAMLStorage, no_engine: list[object], accept: str) -> None:
    client = serving(create_app(storage=shop, graphiql=True))
    _method_not_allowed(client.get("/graphql", params={"query": "{__typename}"}, headers={"Accept": accept}),
                        allow="GET, POST")
    assert no_engine == []


def test_page_headers(shop: YAMLStorage) -> None:
    client = serving(create_app(storage=shop, graphiql=True))
    response = client.get("/graphql", headers={"Accept": "text/html"})
    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/html")
    policy = response.headers["content-security-policy"]
    assert "frame-ancestors 'none'" in policy
    assert "connect-src 'self'" in policy
    assert "script-src" in policy


def test_the_page_pins_its_files(shop: YAMLStorage) -> None:
    client = serving(create_app(storage=shop, graphiql=True))
    page = client.get("/graphql", headers={"Accept": "text/html"}).text
    loaded = re.findall(r'(?:src|href)="(https://[^"]+)"\s+integrity="(sha384-[A-Za-z0-9+/=]+)"', page)
    assert len(loaded) == 4  # the style sheet, React, ReactDOM and GraphiQL
    assert len(re.findall(r'(?:src|href)="https://', page)) == 4  # nothing loads without a hash
    for url, _hash in loaded:
        assert re.search(r"@\d+\.\d+\.\d+/", url), url  # an exact version, never a range or a tag


def test_behind_a_path_prefix(shop: YAMLStorage) -> None:
    client = serving(create_app(storage=shop, graphiql=True))
    page = client.get("/graphql", headers={"Accept": "text/html"}).text
    [url] = re.findall(r'createFetcher\(\{ url: "([^"]*)" \}\)', page)
    assert url == "graphql"  # relative: under /analytics/graphql it posts to /analytics/graphql


@pytest.mark.parametrize(("graphiql", "allow"), [(True, "GET, POST"), (False, "POST")])
def test_another_method(shop: YAMLStorage, graphiql: bool, allow: str) -> None:
    client = serving(create_app(storage=shop, graphiql=graphiql))
    for method in ("PUT", "DELETE", "PATCH"):
        _method_not_allowed(client.request(method, "/graphql", json={"query": "{ __typename }"}), allow=allow)
