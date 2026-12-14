"""The live schema: built at startup in the background, rebuilt when the stored models change, answered from the
last schema meanwhile, and retried after a failed build."""

from __future__ import annotations

import ast
import asyncio
import inspect
import json
import logging
import threading
import time
from collections.abc import Callable, Iterator
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import httpx
import pytest
import yaml
from fastapi.testclient import TestClient
from graphql import GraphQLError, get_named_type

import slayer.graphql.catalog as catalog
import slayer.graphql.route as route
import slayer.graphql.schema as schema_module
import slayer.graphql.types as types_module
import slayer.storage.base as storage_base
from slayer.api.server import create_app
from slayer.core.enums import DataType
from slayer.core.models import DatasetField
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.graphql.catalog import ANSWERS_PER_SCHEMA
from slayer.graphql.snapshot import StoredSnapshot
from slayer.storage.yaml_storage import YAMLStorage
from tests._graphql_fixtures import GRAPHQL_RESPONSE, build_shop, gql, live_schema, on_loop, orders_dataset, rebuilt


class _Builds:
    """Counts the schema builds started and released, and holds each one while ``hold`` is an event not yet set."""

    def __init__(self) -> None:
        self.count = 0
        self.released = 0
        self.hold: asyncio.Event | None = None
        self.fail = False

    async def __call__(self, *args: Any, **kwargs: Any) -> Any:
        self.count += 1
        if self.hold is not None:
            await self.hold.wait()
        self.released += 1
        if self.fail:
            raise OSError("the stored models cannot be read")
        return await _BUILT(*args, **kwargs)


_BUILT = schema_module.built_schema


@pytest.fixture
def builds(monkeypatch: pytest.MonkeyPatch) -> _Builds:
    counter = _Builds()
    monkeypatch.setattr(schema_module, "built_schema", counter)
    return counter


@pytest.fixture
def clock(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    """A monotonic clock the test moves by hand."""
    now = [time.monotonic()]
    monkeypatch.setattr(schema_module, "time", SimpleNamespace(monotonic=lambda: now[0]))
    return now


@pytest.fixture
def stored(tmp_path: Path) -> YAMLStorage:
    return build_shop(tmp_path)


@pytest.fixture
def served(stored: YAMLStorage) -> Iterator[TestClient]:
    """A client of the app on ``stored`` with its lifespan running, so builds run on one event loop."""
    with TestClient(create_app(storage=stored)) as client:
        on_loop(client, live_schema(client).wait_built)
        yield client


def _orders_fields(client: TestClient) -> set[str]:
    data = gql(client, '{ __type(name: "shop_orders") { fields { name } } }').json()["data"]
    return {f["name"] for f in data["__type"]["fields"]}


def _add_note(storage: YAMLStorage) -> None:
    fields = [*orders_dataset().fields, DatasetField(name="note", datatype=DataType.STRING, expression="status")]
    asyncio.run(storage.save_dataset(orders_dataset().model_copy(update={"fields": fields})))


def test_a_saved_field_appears(served: TestClient, stored: YAMLStorage) -> None:
    _add_note(stored)
    assert gql(served, "{ shop { orders(limit: 1) { id } } }").status_code == 200
    on_loop(served, live_schema(served).wait_built)
    assert "note" in _orders_fields(served)


def test_a_deleted_dataset_disappears(served: TestClient, stored: YAMLStorage) -> None:
    storage = stored
    asyncio.run(storage.save_dataset(orders_dataset().model_copy(update={"relationships": []})))
    asyncio.run(storage.delete_dataset("customers", data_source="shop"))
    assert gql(served, "{ shop { orders(limit: 1) { id } } }").status_code == 200
    on_loop(served, live_schema(served).wait_built)
    response = gql(served, "{ shop { customers { aggregate { count } } } }")
    assert response.status_code == 400
    assert response.json()["errors"][0]["extensions"]["code"] == "INVALID_QUERY"


async def _event() -> asyncio.Event:
    """An event of the running loop."""
    return asyncio.Event()


def test_requests_during_a_rebuild(served: TestClient, stored: YAMLStorage, builds: _Builds) -> None:
    """The build a save starts is held until both requests have their answers, so they cannot have waited for it."""
    hold = on_loop(served, _event)
    builds.hold = hold
    _add_note(stored)
    answers: list[Any] = []

    def ask() -> None:
        for _ in range(2):
            answers.append(gql(served, '{ __type(name: "shop_orders") { fields { name } } }'))

    async def release() -> None:
        hold.set()

    asking = threading.Thread(target=ask)
    asking.start()
    asking.join(timeout=60)
    if asking.is_alive():  # a request waits for the held build: let it finish, then fail
        on_loop(served, release)
        asking.join()
        pytest.fail("a request during a rebuild waited for the build")

    async def started() -> None:
        async with asyncio.timeout(10):
            while builds.count == 0:
                await asyncio.sleep(0.01)

    on_loop(served, started)
    assert (builds.count, builds.released) == (1, 0)
    assert len(answers) == 2
    for response in answers:
        assert response.status_code == 200, response.text
        assert "note" not in {f["name"] for f in response.json()["data"]["__type"]["fields"]}
    on_loop(served, release)
    on_loop(served, live_schema(served).wait_built)
    assert builds.released == 1
    assert "note" in _orders_fields(served)


def test_built_at_startup(served: TestClient, builds: _Builds) -> None:
    assert gql(served, "{ shop { orders(limit: 1) { id } } }").status_code == 200
    assert builds.count == 0


def test_startup_on_storage_that_cannot_be_read(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    storage = build_shop(tmp_path)

    async def broken() -> list[str]:
        raise OSError("the stored models cannot be read")

    monkeypatch.setattr(storage, "list_datasources", broken)
    with TestClient(create_app(storage=storage)) as client:
        on_loop(client, live_schema(client).wait_built)
        rest = client.post("/query", json={"population": "orders", "metrics": ["count(*)"]})
        assert rest.status_code == 200, rest.text


def test_a_first_failed_build_is_retried(
    tmp_path: Path, builds: _Builds, clock: list[float], monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("SLAYER_GRAPHQL_REBUILD_BACKOFF_SECONDS", "10")
    builds.fail = True
    client = TestClient(create_app(storage=build_shop(tmp_path)))
    for _ in range(3):
        response = gql(client, "{ shop { orders(limit: 1) { id } } }")
        assert response.status_code == 503
        assert response.json()["errors"][0]["extensions"]["code"] == "INTERNAL"
        assert 1 <= int(response.headers["retry-after"]) <= 10
    assert builds.count == 1
    builds.fail = False
    clock[0] += 10
    response = gql(client, "{ shop { orders(limit: 1) { id } } }")
    assert response.status_code == 200, response.text
    assert builds.count == 2


def test_a_failed_build_is_logged_once_per_run_of_failures(
    stored: YAMLStorage, builds: _Builds, clock: list[float], caplog: pytest.LogCaptureFixture,
) -> None:
    client = TestClient(create_app(storage=stored))
    builds.fail = True
    with caplog.at_level(logging.WARNING, logger="slayer.graphql.schema"):
        for _ in range(3):
            gql(client, "{ shop { orders(limit: 1) { id } } }")
            clock[0] += 60
        builds.fail = False
        assert gql(client, "{ shop { orders(limit: 1) { id } } }").status_code == 200
        builds.fail = True
        _add_note(stored)
        rebuilt(client)
    failures = [r for r in caplog.records if "build failed" in r.getMessage()]
    assert len(failures) == 2


async def _request(app: Any, query: str) -> httpx.Response:
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        return await client.post("/graphql", json={"query": query}, headers={"Accept": GRAPHQL_RESPONSE})


def test_a_request_waits_for_the_first_build_which_fails(tmp_path: Path, builds: _Builds) -> None:
    app = create_app(storage=build_shop(tmp_path))
    live = app.state.graphql_schema

    async def scenario() -> httpx.Response:
        builds.hold = asyncio.Event()
        builds.fail = True
        acquiring = asyncio.Event()
        real_get = live.get

        async def get() -> Any:
            acquiring.set()
            return await real_get()

        live.get = get
        live.start()
        waiting = asyncio.create_task(_request(app, "{ shop { orders(limit: 1) { id } } }"))
        await asyncio.wait_for(acquiring.wait(), timeout=10)
        await asyncio.sleep(0)
        assert not waiting.done()
        builds.hold.set()
        return await waiting

    response = asyncio.run(scenario())
    assert response.status_code == 503
    assert response.json()["errors"][0]["extensions"]["code"] == "INTERNAL"
    assert "retry-after" in response.headers
    assert builds.count == 1


class _NoFingerprint(YAMLStorage):
    async def graph_fingerprint(self) -> str | None:
        return None


class _RaisingFingerprint(YAMLStorage):
    raising = False

    async def graph_fingerprint(self) -> str | None:
        if self.raising:
            raise OSError("the fingerprint cannot be read")
        return await super().graph_fingerprint()


def test_a_storage_with_no_fingerprint(tmp_path: Path, builds: _Builds, clock: list[float]) -> None:
    storage = _NoFingerprint(base_dir=str(build_shop(tmp_path).base_dir))
    with TestClient(create_app(storage=storage)) as client:
        for _ in range(100):
            assert gql(client, "{ shop { orders(limit: 1) { id } } }").status_code == 200
        assert builds.count == 1
        clock[0] += 10
        assert gql(client, "{ shop { orders(limit: 1) { id } } }").status_code == 200
        on_loop(client, live_schema(client).wait_built)
        assert builds.count == 2


def test_a_fingerprint_read_that_raises(tmp_path: Path, builds: _Builds, clock: list[float]) -> None:
    storage = _RaisingFingerprint(base_dir=str(build_shop(tmp_path).base_dir))
    client = TestClient(create_app(storage=storage))
    assert gql(client, "{ shop { orders(limit: 1) { id } } }").status_code == 200
    storage.raising = True
    for _ in range(100):
        response = gql(client, "{ shop { orders(limit: 1) { id } } }")
        assert response.status_code == 200, response.text
    assert builds.count <= 2


def test_readings_that_differ_record_no_fingerprint(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    storage = build_shop(tmp_path)
    client = TestClient(create_app(storage=storage))
    calls = {"n": 0}

    async def saving_while_loading(engine: Any, *, resolve: Any) -> Any:
        calls["n"] += 1
        built = await _BUILT(engine, resolve=resolve)
        if calls["n"] == 1:
            await storage.save_dataset(orders_dataset().model_copy(update={"description": "changed while loading"}))
        return built

    monkeypatch.setattr(schema_module, "built_schema", saving_while_loading)
    assert gql(client, "{ shop { orders(limit: 1) { id } } }").status_code == 200
    assert calls["n"] == 1
    rebuilt(client)
    assert calls["n"] == 2
    rebuilt(client)
    assert calls["n"] == 2


def _shop_fields(client: TestClient) -> set[str]:
    data = gql(client, '{ __type(name: "Namespace_shop") { fields { name } } }').json()["data"]
    return {f["name"] for f in data["__type"]["fields"]}


def _skipped(client: TestClient) -> list[dict[str, Any]]:
    body = gql(client, "{ _meta { skipped { datasource dataset member kind reason } } }").json()
    return body["data"]["_meta"]["skipped"]


def _with_returns(tmp_path: Path) -> YAMLStorage:
    storage = build_shop(tmp_path)
    asyncio.run(storage.save_dataset(orders_dataset().model_copy(update={"name": "returns", "relationships": []})))
    return storage


def test_a_dataset_whose_types_fail_to_build(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture,
) -> None:
    storage = _with_returns(tmp_path)
    spec = catalog._spec

    def failing(dataset: Any, **kwargs: Any) -> Any:
        if dataset.name == "returns":
            raise RuntimeError("cannot build the types of returns")
        return spec(dataset, **kwargs)

    monkeypatch.setattr(catalog, "_spec", failing)
    client = TestClient(create_app(storage=storage))
    with caplog.at_level(logging.WARNING):
        assert _shop_fields(client) == {"orders", "customers"}
    assert {"datasource": "shop", "dataset": "returns", "member": None, "kind": "dataset",
            "reason": "failed to build"} in _skipped(client)
    assert any("'returns'" in r.getMessage() and "failed to build" in r.getMessage() for r in caplog.records)


@pytest.mark.parametrize("step", ["__init__", "_fields"])
def test_a_dataset_whose_graphql_types_fail_to_build(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, step: str,
) -> None:
    storage = _with_returns(tmp_path)
    real = getattr(types_module._DatasetTypes, step)

    def failing(self: Any, *args: Any, **kwargs: Any) -> Any:
        spec = args[0] if step == "__init__" else self.spec
        if spec.name == "returns":
            raise RuntimeError("cannot build the types of returns")
        return real(self, *args, **kwargs)

    monkeypatch.setattr(types_module._DatasetTypes, step, failing)
    client = TestClient(create_app(storage=storage))
    with caplog.at_level(logging.WARNING):
        assert _shop_fields(client) == {"orders", "customers"}
    assert {"datasource": "shop", "dataset": "returns", "member": None, "kind": "dataset",
            "reason": "failed to build"} in _skipped(client)
    assert any("'returns'" in r.getMessage() and "failed to build" in r.getMessage() for r in caplog.records)


_UNREADABLE = "name: returns\nfields: [unclosed\n"


def _stored(tmp_path: Path, file: str) -> Path:
    return tmp_path / "store" / "semantic_models" / "shop" / file


def _detailed(client: TestClient) -> list[dict[str, Any]]:
    body = gql(client, "{ _meta { skipped { datasource dataset member kind reason detail } } }").json()
    return body["data"]["_meta"]["skipped"]


def _with_refunds(tmp_path: Path) -> YAMLStorage:
    """``_with_returns`` with ``returns`` moved into the semantic model ``refunds``."""
    storage = _with_returns(tmp_path)
    asyncio.run(storage.create_semantic_model(data_source="shop", name="refunds", datasets=["returns"]))
    return storage


def _edited_shop_model(tmp_path: Path, edit: Callable[[dict[str, Any]], None]) -> None:
    path = _stored(tmp_path, "shop.semantic_model.yaml")
    doc = yaml.safe_load(path.read_text())
    edit(doc)
    path.write_text(yaml.safe_dump(doc, sort_keys=False))


def _with_customers_twice(tmp_path: Path) -> YAMLStorage:
    """``customers`` declared by the semantic models ``crm`` and ``shop``."""
    storage = build_shop(tmp_path)
    asyncio.run(storage.create_semantic_model(data_source="shop", name="crm", datasets=["customers"]))
    _edited_shop_model(tmp_path, lambda doc: doc["datasets"].append(
        {"name": "customers", "iri": "customers.dataset.yaml"}))
    return storage


def test_a_document_that_fails_to_load(tmp_path: Path) -> None:
    storage = _with_refunds(tmp_path)
    _stored(tmp_path, "returns.dataset.yaml").write_text(_UNREADABLE)
    client = TestClient(create_app(storage=storage))
    assert _shop_fields(client) == {"orders", "customers"}
    assert {"datasource": "shop", "dataset": "returns", "member": None, "kind": "dataset",
            "reason": "failed to load"} in _skipped(client)


def test_the_datasource_model_fails_to_load(tmp_path: Path) -> None:
    storage = _with_returns(tmp_path)
    _stored(tmp_path, "returns.dataset.yaml").write_text(_UNREADABLE)
    client = TestClient(create_app(storage=storage))
    assert gql(client, '{ __type(name: "Namespace_shop") { name } }').json()["data"]["__type"] is None
    failed = [e for e in _detailed(client) if e["reason"] == "failed to load"]
    assert sorted(e["dataset"] for e in failed) == ["customers", "orders", "returns"]
    assert all(e["kind"] == "dataset" and e["member"] is None and "shop" in (e["detail"] or "") for e in failed)


def test_a_semantic_model_document_whose_text_does_not_read(tmp_path: Path) -> None:
    storage = _with_refunds(tmp_path)
    _stored(tmp_path, "refunds.semantic_model.yaml").write_text("name: refunds\ndatasets: [unclosed\n")
    client = TestClient(create_app(storage=storage))
    assert _shop_fields(client) == {"orders", "customers"}
    assert {"datasource": "shop", "dataset": None, "member": "refunds", "kind": "semantic_model",
            "reason": "failed to load"} in _skipped(client)


def test_a_semantic_model_declared_by_two_files(tmp_path: Path) -> None:
    storage = _with_refunds(tmp_path)
    asyncio.run(storage.save_dataset(orders_dataset().model_copy(update={"name": "credits", "relationships": []})))
    asyncio.run(storage.create_semantic_model(data_source="shop", name="refunds_b", datasets=["credits"]))
    twin = _stored(tmp_path, "refunds_b.semantic_model.yaml")
    twin.write_text(twin.read_text().replace("name: refunds_b", "name: refunds"))
    skipped = _skipped(TestClient(create_app(storage=storage)))
    failed = [e for e in skipped if e["reason"] == "failed to load"]
    assert sorted((e["dataset"], e["kind"]) for e in failed) == [("credits", "dataset"), ("returns", "dataset")]


def test_a_relationship_that_fails_to_load(tmp_path: Path) -> None:
    client = TestClient(create_app(storage=_with_customers_twice(tmp_path)))
    skipped = _skipped(client)
    assert {"datasource": "shop", "dataset": "orders", "member": "customers", "kind": "relationship",
            "reason": "failed to load"} in skipped
    assert {"datasource": "shop", "dataset": "customers", "member": None, "kind": "dataset",
            "reason": "failed to load"} in skipped
    assert {"id", "amount", "revenue"} <= _orders_fields(client)


def test_identical_entries_are_listed_once(tmp_path: Path) -> None:
    skipped = _skipped(TestClient(create_app(storage=_with_customers_twice(tmp_path))))
    assert skipped.count({"datasource": "shop", "dataset": "customers", "member": None, "kind": "dataset",
                          "reason": "failed to load"}) == 1


def test_a_model_scoped_metric_that_fails_to_load(tmp_path: Path) -> None:
    storage = build_shop(tmp_path)
    _edited_shop_model(tmp_path, lambda doc: doc.update(
        metrics=[{"name": "margin", "expression": {"sql": "SUM(orders.nope)"}}]))
    client = TestClient(create_app(storage=storage))
    assert _shop_fields(client) == {"orders", "customers"}
    assert {"datasource": "shop", "dataset": None, "member": "margin", "kind": "metric",
            "reason": "failed to load"} in _skipped(client)


def test_a_dataset_skipped_with_its_semantic_model_names_the_model(tmp_path: Path) -> None:
    storage = _with_refunds(tmp_path)
    _stored(tmp_path, "returns.dataset.yaml").write_text(_UNREADABLE)
    [entry] = [e for e in _detailed(TestClient(create_app(storage=storage))) if e["dataset"] == "returns"]
    assert (entry["kind"], entry["reason"]) == ("dataset", "failed to load")
    assert "refunds" in (entry["detail"] or "")


def test_a_datasource_document_that_fails_to_load(tmp_path: Path) -> None:
    storage = build_shop(tmp_path, extra_datasource="other")
    (tmp_path / "store" / "datasources" / "other.yaml").write_text("name: other\ntype: [unclosed\n")
    client = TestClient(create_app(storage=storage))
    assert _shop_fields(client) == {"orders", "customers"}
    assert {"datasource": "other", "dataset": None, "member": None, "kind": "datasource",
            "reason": "failed to load"} in _skipped(client)


_BY_NAME = "query($n: String!) { __type(name: $n) { name } }"


def test_introspection_answers_are_cached_per_operation(served: TestClient) -> None:
    first = gql(served, _BY_NAME, {"n": "shop_orders"}).json()["data"]["__type"]["name"]
    second = gql(served, _BY_NAME, {"n": "shop_customers"}).json()["data"]["__type"]["name"]
    assert (first, second) == ("shop_orders", "shop_customers")


def test_an_introspection_answer_is_computed_once(served: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
    executed = {"n": 0}
    execute = route.execute

    def counting(*args: Any, **kwargs: Any) -> Any:
        executed["n"] += 1
        return execute(*args, **kwargs)

    monkeypatch.setattr(route, "execute", counting)
    for _ in range(3):
        assert gql(served, '{ __type(name: "shop_orders") { name } }').json()["data"]["__type"]["name"] == "shop_orders"
    for _ in range(2):
        gql(served, _BY_NAME, {"n": "shop_orders"})
    assert executed["n"] == 1 + 2


def test_at_most_32_answers_per_schema(served: TestClient) -> None:
    built = on_loop(served, live_schema(served).get)
    for i in range(ANSWERS_PER_SCHEMA + 1):
        gql(served, "{ a%d: __typename }" % i)
    assert built.answers.get(("{ a0: __typename }", None)) is None
    assert json.loads(built.answers.get(("{ a1: __typename }", None)) or b"null") == {"data": {"a1": "Query"}}
    assert built.answers.get(("{ a%d: __typename }" % ANSWERS_PER_SCHEMA, None)) is not None


def _hash(client: TestClient) -> str:
    return gql(client, "{ _meta { schemaHash } }").json()["data"]["_meta"]["schemaHash"]


def test_the_schema_hash_follows_the_schema(served: TestClient, stored: YAMLStorage) -> None:
    storage = stored
    before = _hash(served)
    _add_note(storage)
    rebuilt(served)
    after = _hash(served)
    assert after != before
    _add_note(storage)
    rebuilt(served)
    assert _hash(served) == after


def _planned_on_build(storage: YAMLStorage, monkeypatch: pytest.MonkeyPatch) -> tuple[list[tuple[str, int]], Any]:
    """The engine planning calls one schema build of ``storage`` makes, as (dataset, metrics planned), and the
    schema it builds."""
    calls: list[tuple[str, int]] = []
    plan = SlayerQueryEngine.returned_column_types

    async def counted(self: SlayerQueryEngine, query: Any, **kwargs: Any) -> Any:
        calls.append((query["population"], len(query["metrics"])))
        return await plan(self, query, **kwargs)

    with monkeypatch.context() as patched:
        patched.setattr(SlayerQueryEngine, "returned_column_types", counted)
        built = asyncio.run(create_app(storage=storage).state.graphql_schema.get())
    return sorted(calls), built.graphql_schema


def _function_fields(schema: Any, *, function: str) -> dict[str, str]:
    """The fields of ``shop_orders``'s ``aggregate { <function> }`` with their GraphQL types."""
    aggregate = get_named_type(schema.get_type("shop_orders").fields["aggregate"].type)
    return {name: str(f.type) for name, f in get_named_type(aggregate.fields[function].type).fields.items()}


def test_a_300_field_dataset_builds_fast(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """The build types one representative call per function and declared data type and reuses it, so 300 more
    string fields add no engine planning: the work, not the wall time, is what does not grow."""
    base = build_shop(tmp_path / "base")
    wide = build_shop(tmp_path / "wide")
    extra = [f"f{i}" for i in range(300)]
    fields = [*orders_dataset().fields, *(DatasetField(name=name, datatype=DataType.STRING) for name in extra)]
    asyncio.run(wide.save_dataset(orders_dataset().model_copy(update={"fields": fields})))

    base_calls, _ = _planned_on_build(base, monkeypatch)
    wide_calls, schema = _planned_on_build(wide, monkeypatch)

    assert [dataset for dataset, _ in base_calls] == ["customers", "orders"]
    assert wide_calls == base_calls
    assert set(extra) <= set(schema.get_type("shop_orders").fields)
    for function in ("max", "count_distinct"):
        typed = _function_fields(schema, function=function)
        assert {typed[name] for name in extra} == {typed["status"]}


_ASKED = ['{ __type(name: "shop_orders") { name } }', '{  __type(name: "shop_orders") { name } }',
          '{   __type(name: "shop_orders") { name } }']


def _cached(built: Any, query: str) -> bool:
    return built.answers.get((query, None)) is not None


def test_answers_past_the_byte_maximum(stored: YAMLStorage, monkeypatch: pytest.MonkeyPatch) -> None:
    size = len(gql(TestClient(create_app(storage=stored)), _ASKED[0]).content)
    monkeypatch.setenv("SLAYER_GRAPHQL_INTROSPECTION_CACHE_BYTES", str(2 * size + 1))
    with TestClient(create_app(storage=stored)) as client:
        for query in _ASKED:
            assert gql(client, query).json() == {"data": {"__type": {"name": "shop_orders"}}}
        built = on_loop(client, live_schema(client).get)
        assert [_cached(built, q) for q in _ASKED] == [False, True, True]
        assert gql(client, _ASKED[0]).json() == {"data": {"__type": {"name": "shop_orders"}}}
        assert _cached(built, _ASKED[0])


def test_the_least_recently_used_answer_is_dropped(stored: YAMLStorage, monkeypatch: pytest.MonkeyPatch) -> None:
    size = len(gql(TestClient(create_app(storage=stored)), _ASKED[0]).content)
    monkeypatch.setenv("SLAYER_GRAPHQL_INTROSPECTION_CACHE_BYTES", str(2 * size + 1))
    with TestClient(create_app(storage=stored)) as client:
        for query in (_ASKED[0], _ASKED[1], _ASKED[0], _ASKED[2]):
            assert gql(client, query).status_code == 200
        built = on_loop(client, live_schema(client).get)
        assert [_cached(built, q) for q in (_ASKED[1], _ASKED[0], _ASKED[2])] == [False, True, True]


def test_an_answer_larger_than_the_maximum(stored: YAMLStorage, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SLAYER_GRAPHQL_INTROSPECTION_CACHE_BYTES", "10")
    with TestClient(create_app(storage=stored)) as client:
        assert gql(client, _ASKED[0]).json() == {"data": {"__type": {"name": "shop_orders"}}}
        assert not _cached(on_loop(client, live_schema(client).get), _ASKED[0])


def test_a_cached_answer_is_sent_as_first_encoded(served: TestClient) -> None:
    first = gql(served, _ASKED[0]).content
    assert on_loop(served, live_schema(served).get).answers.get((_ASKED[0], None)) == first
    assert gql(served, _ASKED[0]).content == first


def test_a_cache_size_that_is_not_a_positive_integer(stored: YAMLStorage, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SLAYER_GRAPHQL_INTROSPECTION_CACHE_BYTES", "-1")
    with pytest.raises(ValueError, match="SLAYER_GRAPHQL_INTROSPECTION_CACHE_BYTES"):
        create_app(storage=stored)


def test_one_datasets_type_fails_validation(
    stored: YAMLStorage, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture,
) -> None:
    validate = types_module.validate_schema

    def failing(schema: Any) -> Any:
        if schema.get_type("shop_orders") is not None:
            return [GraphQLError("The type of shop_orders.broken must be Output Type but got: shop_orders_Where.")]
        return validate(schema)

    monkeypatch.setattr(types_module, "validate_schema", failing)
    client = TestClient(create_app(storage=stored))
    with caplog.at_level(logging.WARNING):
        assert _shop_fields(client) == {"customers"}
    assert {"datasource": "shop", "dataset": "orders", "member": None, "kind": "dataset",
            "reason": "failed to build"} in _skipped(client)
    assert any("'orders'" in r.getMessage() and "failed to build" in r.getMessage() for r in caplog.records)


def test_an_error_that_names_no_dataset(
    served: TestClient, stored: YAMLStorage, monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(types_module, "validate_schema",
                        lambda _schema: [GraphQLError("Query root type must be provided.")])
    _add_note(stored)
    rebuilt(served)
    assert _shop_fields(served) == {"orders", "customers"}
    assert "note" not in _orders_fields(served)


def _empty(value: ast.expr | None) -> bool:
    """Whether ``value`` is ``None``, a constant or an empty collection."""
    return value is None or isinstance(value, ast.Constant) or (
        isinstance(value, (ast.List, ast.Tuple, ast.Set)) and not value.elts) or (
        isinstance(value, ast.Dict) and not value.keys)


def _silent_default(function: ast.FunctionDef | ast.AsyncFunctionDef) -> bool:
    """Whether a storage read answers empty by default, or when its backend lacks a kind of document."""
    body = [s for s in function.body if not (isinstance(s, ast.Expr) and isinstance(s.value, (ast.Constant, ast.Await)))]
    first = body[0] if body else None
    if isinstance(first, ast.Return):
        value = first.value
        return len(body) == 1 and _empty(value) or (
            isinstance(value, ast.IfExp) and "_supports_" in ast.unparse(value.test) and _empty(value.orelse))
    return (isinstance(first, ast.If) and "_supports_" in ast.unparse(first.test) and len(first.body) == 1
            and isinstance(first.body[0], ast.Return) and _empty(first.body[0].value))


def test_the_snapshot_answers_no_read_with_an_empty_default() -> None:
    tree = ast.parse(inspect.getsource(storage_base))
    backend = next(n for n in tree.body if isinstance(n, ast.ClassDef) and n.name == "StorageBackend")
    silent = {f.name for f in backend.body if isinstance(f, (ast.FunctionDef, ast.AsyncFunctionDef))
              and _silent_default(f)}
    assert {"list_ontologies", "_list_semantic_model_identities"} <= silent  # the rule finds both shapes
    assert sorted(silent - set(StoredSnapshot.__dict__)) == []


def test_retry_after_is_the_back_off_where_float_addition_rounds_up(
    tmp_path: Path, builds: _Builds, clock: list[float], monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Just below a power of two, ``(t + 10) - t`` exceeds 10 by a bit; the header still says 10."""
    monkeypatch.setenv("SLAYER_GRAPHQL_REBUILD_BACKOFF_SECONDS", "10")
    clock[0] = 2047.123456789123
    builds.fail = True
    client = TestClient(create_app(storage=build_shop(tmp_path)))
    response = gql(client, "{ shop { orders(limit: 1) { id } } }")
    assert response.status_code == 503
    assert response.headers["retry-after"] == "10"
