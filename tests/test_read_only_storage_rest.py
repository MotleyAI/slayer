"""A read-only REST server registers no write route, keeps every read route as it is, and answers a refused storage
write with 403."""

from __future__ import annotations

import shutil
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

import slayer.api.server as api_server
from slayer.api.server import create_app
from tests._graphql_fixtures import rebuilt
from tests._read_only_storage_fixtures import (
    DS,
    MEMORY_ID,
    READ_REQUESTS,
    answer,
    changed,
    read_only,
    seed_store,
    snapshot,
    store_root,
    writable,
)

#: (method, path template, request path, status on a read-only server): 405 where the path also serves a read.
WRITE_ROUTES: list[tuple[str, str, str, int]] = [
    ("POST", "/datasets", "/datasets", 405),
    ("PUT", "/datasets/{name}", "/datasets/orders", 405),
    ("DELETE", "/datasets/{name}", "/datasets/orders", 405),
    ("POST", "/models", "/models", 405),
    ("PUT", "/models/{name}", "/models/orders", 405),
    ("DELETE", "/models/{name}", "/models/orders", 405),
    ("POST", "/semantic-models", "/semantic-models", 405),
    ("PUT", "/semantic-models/{data_source}/{name}", f"/semantic-models/{DS}/catalog", 405),
    ("PATCH", "/semantic-models/{data_source}/{name}", f"/semantic-models/{DS}/catalog", 405),
    ("DELETE", "/semantic-models/{data_source}/{name}", f"/semantic-models/{DS}/catalog", 405),
    ("POST", "/ontologies", "/ontologies", 405),
    ("PUT", "/ontologies/{name}", "/ontologies/spare", 405),
    ("DELETE", "/ontologies/{name}", "/ontologies/spare", 405),
    ("POST", "/ontology-mappings", "/ontology-mappings", 405),
    ("PUT", "/ontology-mappings/{data_source}/{name}", f"/ontology-mappings/{DS}/shop_mapping", 405),
    ("DELETE", "/ontology-mappings/{data_source}/{name}", f"/ontology-mappings/{DS}/shop_mapping", 405),
    ("PUT", "/datasources/priority", "/datasources/priority", 405),
    ("POST", "/datasources", "/datasources", 405),
    ("DELETE", "/datasources/{name}", f"/datasources/{DS}", 405),
    ("POST", "/ingest", "/ingest", 404),
    ("POST", "/memories", "/memories", 404),
    ("DELETE", "/memories/{memory_id}", f"/memories/{MEMORY_ID}", 404),
]
WRITE_TEMPLATES = {(method.lower(), template) for method, template, _, _ in WRITE_ROUTES}
READ_TEMPLATES = {
    ("get", "/health"), ("post", "/query"), ("get", "/datasets"), ("get", "/datasets/{name}"), ("get", "/models"),
    ("get", "/models/{name}"), ("get", "/semantic-models"), ("get", "/semantic-models/{data_source}/{name}"),
    ("get", "/ontologies"), ("get", "/ontologies/{name}"), ("get", "/ontology-mappings"),
    ("get", "/ontology-mappings/{data_source}/{name}"), ("get", "/datasources/priority"), ("get", "/datasources"),
    ("get", "/datasources/{name}"), ("post", "/validate-datasets"), ("post", "/validate-models"),
    ("post", "/recommend-population"), ("post", "/recommend-root-model"), ("post", "/search"), ("post", "/inspect"),
    ("post", "/graphql"),
}


def _read_only_app(path: Path) -> FastAPI:
    return create_app(storage=read_only("yaml", path), read_only_storage=True)


@pytest.fixture
async def seeded(tmp_path: Path) -> Path:
    return await seed_store("yaml", tmp_path, help_topics=True)


@pytest.fixture
def read_only_client(seeded: Path) -> Iterator[TestClient]:
    with TestClient(_read_only_app(seeded), raise_server_exceptions=False) as client:
        yield client


def _routes(schema: dict[str, Any]) -> set[tuple[str, str]]:
    return {(method, path) for path, item in schema["paths"].items() for method in item}


# --------------------------------------------------------------------------- #
# Write routes are not served
# --------------------------------------------------------------------------- #
class TestWriteRoutes:
    @pytest.mark.parametrize("method,template,path,status", WRITE_ROUTES)
    def test_write_route_is_not_served(self, tmp_path: Path, read_only_client: TestClient, method: str,
                                       template: str, path: str, status: int) -> None:
        before = snapshot(store_root("yaml", tmp_path))
        response = read_only_client.request(method, path, json={})
        assert response.status_code == status, (template, response.text)
        assert changed(before, snapshot(store_root("yaml", tmp_path))) == []

    def test_deleted_dataset_is_still_stored(self, read_only_client: TestClient) -> None:
        assert read_only_client.delete("/datasets/orders").status_code == 405
        assert read_only_client.get("/datasets/orders").status_code == 200

    async def test_posted_memory_is_not_stored(self, seeded: Path, read_only_client: TestClient) -> None:
        response = read_only_client.post("/memories", json={"learning": "x", "linked_entities": [], "id": "kb.x"})
        assert response.status_code == 404
        assert await read_only("yaml", seeded).get_memory_row("kb.x") is None

    def test_openapi_lists_every_read_route_and_no_write_route(self, seeded: Path, tmp_path: Path) -> None:
        copy = tmp_path / "writable"
        shutil.copytree(seeded, copy)
        with TestClient(create_app(storage=writable("yaml", copy))) as client:
            every = _routes(client.get("/openapi.json").json())
        assert WRITE_TEMPLATES <= every
        with TestClient(_read_only_app(seeded)) as client:
            served = _routes(client.get("/openapi.json").json())
        assert READ_TEMPLATES <= served
        assert served == every - WRITE_TEMPLATES


# --------------------------------------------------------------------------- #
# Read routes are unchanged
# --------------------------------------------------------------------------- #
def test_read_routes_answer_as_on_a_writable_server(seeded: Path, tmp_path: Path) -> None:
    copy = tmp_path / "writable"
    shutil.copytree(seeded, copy)
    answers: dict[str, list[tuple[int, Any]]] = {}
    for mode, app in (("writable", create_app(storage=writable("yaml", copy))), ("read-only", _read_only_app(seeded))):
        with TestClient(app) as client:
            rebuilt(client)
            answers[mode] = [answer(client, method=method, path=path, body=body)
                             for method, path, body in READ_REQUESTS]
    for (method, path, body), ours, theirs in zip(READ_REQUESTS, answers["read-only"], answers["writable"],
                                                  strict=True):
        assert ours == theirs, (method, path, body)
        assert ours[0] == 200, (method, path, ours)


# --------------------------------------------------------------------------- #
# Route declarations and the refusal status
# --------------------------------------------------------------------------- #
def test_an_undeclared_route_fails_the_app_build(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    real = api_server.add_graphql_route

    def with_an_undeclared_route(app: FastAPI, **kwargs: Any) -> Any:
        async def undeclared() -> dict[str, str]:
            return {}

        app.add_api_route("/undeclared", undeclared, methods=["GET"])
        return real(app, **kwargs)

    monkeypatch.setattr(api_server, "add_graphql_route", with_an_undeclared_route)
    storage = writable("yaml", tmp_path / "store")
    with pytest.raises(Exception, match="/undeclared"):
        create_app(storage=storage)


def test_a_refused_storage_write_answers_403(seeded: Path) -> None:
    storage = read_only("yaml", seeded)
    app = create_app(storage=storage, read_only_storage=True)

    @app.get("/probe-write")
    async def probe_write() -> dict[str, str]:
        await storage.set_datasource_priority([DS])
        return {}

    with TestClient(app, raise_server_exceptions=False) as client:
        response = client.get("/probe-write")
    assert response.status_code == 403
    assert "read-only" in response.text.lower()


def test_a_writable_store_is_refused(seeded: Path) -> None:
    storage = writable("yaml", seeded)
    before = snapshot(store_root("yaml", seeded))
    with pytest.raises(ValueError, match="opened read-only"):
        create_app(storage=storage, read_only_storage=True)
    assert changed(before, snapshot(store_root("yaml", seeded))) == []
