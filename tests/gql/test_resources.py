"""Bounded resources: the request size read in chunks, lone surrogates, the row budget, root fields at a time, settings
that contradict, and other requests answered while a large response is encoded."""

from __future__ import annotations

import asyncio
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import httpx
import pytest
from fastapi.testclient import TestClient

import slayer.api.query_runner as query_runner
from slayer.api.server import create_app
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.graphql.settings import GraphQLSettings
from slayer.storage.sqlite_conn import transaction
from slayer.storage.yaml_storage import YAMLStorage
from tests._graphql_fixtures import GRAPHQL_RESPONSE, build_shop, gql, serving

_ACCEPTS = [GRAPHQL_RESPONSE, "application/json"]


def no_engine(monkeypatch: pytest.MonkeyPatch) -> list[object]:
    calls: list[object] = []

    async def record(self: Any, *args: Any, **kwargs: Any) -> Any:
        calls.append(kwargs)
        raise AssertionError("a refused request ran a query")

    monkeypatch.setattr(SlayerQueryEngine, "execute", record)
    return calls


def _grown(tmp_path: Path, *, rows: int) -> YAMLStorage:
    """The shop with ``rows`` orders in all."""
    storage = build_shop(tmp_path)
    with transaction(str(tmp_path / "shop.db")) as con:
        con.executemany("INSERT INTO orders VALUES (?, '1.00', 'paid', '2025-04-01 00:00:00', 1)",
                        [(i,) for i in range(6, rows + 1)])
    return storage


def _refused(response: Any) -> str:
    assert response.status_code == 400, response.text
    body = response.json()
    assert "data" not in body
    [error] = body["errors"]
    assert error["extensions"]["code"] == "INVALID_QUERY"
    return error["message"]


def _chunks(body: bytes) -> Iterator[bytes]:
    for start in range(0, len(body), 100):
        yield body[start:start + 100]


def test_a_body_one_byte_over_the_cap_sent_in_chunks(shop: YAMLStorage, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SLAYER_GRAPHQL_MAX_REQUEST_BYTES", "2000")
    monkeypatch.setenv("SLAYER_GRAPHQL_MAX_DOCUMENT_BYTES", "1000")
    client = serving(create_app(storage=shop))
    head = b'{"query": "{ __typename }", "variables": {"v": "'
    fits = head + b"x" * (2000 - len(head) - 3) + b'"}}'
    assert len(fits) == 2000
    over = head + b"x" * (2001 - len(head) - 3) + b'"}}'
    headers = {"Content-Type": "application/json", "Accept": GRAPHQL_RESPONSE}
    assert client.post("/graphql", content=_chunks(fits), headers=headers).json() == {"data": {"__typename": "Query"}}
    message = _refused(client.post("/graphql", content=_chunks(over), headers=headers))
    assert "2000" in message


@pytest.mark.parametrize("accept", _ACCEPTS)
@pytest.mark.parametrize("body", [
    r'{"query": "{ __typename } # \ud800"}',
    r'{"query": "query($v: String) { __typename }", "variables": {"v": "a\ud800"}}',
    r'{"query": "query($v: String) { __typename }", "variables": {"\udc00": 1}}',
    r'{"query": "{ shop { a\ud800: orders { id } } }"}',
    r'{"query": "{ __typename }", "operationName": "\ud800"}',
])
def test_a_lone_surrogate(client: TestClient, no_engine: list[object], body: str, accept: str) -> None:
    response = client.post("/graphql", content=body, headers={"Content-Type": "application/json", "Accept": accept})
    assert (response.status_code, response.headers["content-type"]) == (400, accept)
    assert [e["extensions"]["code"] for e in response.json()["errors"]] == ["INVALID_QUERY"]
    assert no_engine == []


def test_explicit_limits_over_the_row_budget(client: TestClient, no_engine: list[object]) -> None:
    _refused(gql(client, "{ shop { a: orders(limit: 60000) { id } b: orders(limit: 60000) { id } } }"))
    assert no_engine == []


def _truncated(body: dict[str, Any], *, path: str) -> bool:
    return [w["kind"] for w in body.get("extensions", {}).get("warnings", {}).get(path, [])] == ["truncated"]


def test_fields_without_limit_share_the_row_budget(tmp_path: Path) -> None:
    client = serving(create_app(storage=_grown(tmp_path, rows=3000)))
    body = gql(client, "{ shop { a: orders(limit: 95000) { id } b: orders { id } c: orders { id } } }").json()
    data = body["data"]["shop"]
    assert [len(data[k]) for k in ("a", "b", "c")] == [3000, 2500, 2500]
    assert _truncated(body, path="shop.b")
    assert _truncated(body, path="shop.c")
    assert "shop.a" not in body["extensions"]["warnings"]


def test_a_share_that_does_not_divide_evenly(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SLAYER_GRAPHQL_MAX_ROWS", "5000")
    client = serving(create_app(storage=_grown(tmp_path, rows=2000)))
    body = gql(client, "{ shop { a: orders { id } b: orders { id } c: orders { id } } }").json()
    assert [len(body["data"]["shop"][k]) for k in ("a", "b", "c")] == [1666, 1666, 1666]
    assert all(_truncated(body, path=f"shop.{k}") for k in ("a", "b", "c"))


def test_a_share_below_one_row_is_refused(shop: YAMLStorage, monkeypatch: pytest.MonkeyPatch,
                                          no_engine: list[object]) -> None:
    monkeypatch.setenv("SLAYER_GRAPHQL_MAX_ROWS", "100")
    client = serving(create_app(storage=shop))
    _refused(gql(client, "{ shop { a: orders(limit: 100) { id } b: orders { id } } }"))
    assert no_engine == []


def test_four_root_fields_at_a_time(shop: YAMLStorage, monkeypatch: pytest.MonkeyPatch) -> None:
    running: list[int] = [0]
    most: list[int] = [0]
    real = query_runner._execute

    async def held(**kwargs: Any) -> Any:
        running[0] += 1
        most[0] = max(most[0], running[0])
        await asyncio.sleep(0.05)
        running[0] -= 1
        return await real(**kwargs)

    monkeypatch.setattr(query_runner, "_execute", held)
    fields = " ".join(f"f{i}: orders {{ id }}" for i in range(6))
    body = gql(serving(create_app(storage=shop)), f"{{ shop {{ {fields} }} }}").json()
    assert "errors" not in body, body
    assert most[0] == 4


@pytest.mark.parametrize(("env", "named"), [
    ({"SLAYER_GRAPHQL_MAX_DOCUMENT_BYTES": "2000000"}, "SLAYER_GRAPHQL_MAX_DOCUMENT_BYTES"),
    ({"SLAYER_GRAPHQL_DEFAULT_LIMIT": "20000", "SLAYER_GRAPHQL_MAX_LIMIT": "5000"}, "SLAYER_GRAPHQL_DEFAULT_LIMIT"),
    ({"SLAYER_GRAPHQL_MAX_ROWS": "2147483648"}, "SLAYER_GRAPHQL_MAX_ROWS"),
    ({"SLAYER_GRAPHQL_MAX_CONCURRENT_FIELDS": "0"}, "SLAYER_GRAPHQL_MAX_CONCURRENT_FIELDS"),
    ({"SLAYER_GRAPHQL_REBUILD_BACKOFF_SECONDS": "x"}, "SLAYER_GRAPHQL_REBUILD_BACKOFF_SECONDS"),
])
def test_settings_that_contradict_fail_startup(env: dict[str, str], named: str) -> None:
    with pytest.raises(ValueError, match=named):
        GraphQLSettings.from_env(env)


def test_a_lower_maximum_lowers_the_default_limit(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    assert GraphQLSettings.from_env({"SLAYER_GRAPHQL_MAX_LIMIT": "5000"}).default_limit == 5000
    assert GraphQLSettings.from_env({"SLAYER_GRAPHQL_MAX_LIMIT": "2147483647"}).default_limit == 10_000
    monkeypatch.setenv("SLAYER_GRAPHQL_MAX_LIMIT", "5000")
    body = gql(serving(create_app(storage=_grown(tmp_path, rows=6000))), "{ shop { orders { id } } }").json()
    assert len(body["data"]["shop"]["orders"]) == 5000
    assert _truncated(body, path="shop.orders")


def test_a_large_response_keeps_health_answering(tmp_path: Path) -> None:
    app = create_app(storage=_grown(tmp_path, rows=100_000))
    query = {"query": "{ shop { orders(limit: 100000) { id status } } }"}

    async def scenario() -> tuple[int, float]:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            await client.post("/graphql", json={"query": "{ __typename }"})  # the schema is built
            big = asyncio.create_task(client.post("/graphql", json=query))
            slowest = 0.0
            while not big.done():
                started = time.perf_counter()
                assert (await client.get("/health")).status_code == 200
                slowest = max(slowest, time.perf_counter() - started)
                await asyncio.sleep(0.02)
            return len((await big).json()["data"]["shop"]["orders"]), slowest

    rows, slowest = asyncio.run(scenario())
    assert rows == 100_000
    assert slowest < 0.2
