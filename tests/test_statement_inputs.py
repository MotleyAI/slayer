"""A SLayer SQL statement wherever a query is saved or searched by, on every surface, stored as its JSON query and text.

Spec: lang/statement-inputs › A statement is accepted where a query is saved or searched by; › A statement that
cannot be stored is refused.
"""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any

import pytest
import yaml
from fastapi.testclient import TestClient
from pydantic import BaseModel

from slayer.api.server import create_app
from slayer.client.slayer_client import SlayerClient
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.search.service import SearchService
from tests._cli_inprocess import run_cli_in_process
from tests._mcp_flavours import call, flavoured_server, rows
from tests._ossie_l3_binding_fixtures import routed
from tests._slayer_sql_fixtures import converted
from tests._slayer_sql_surfaces import open_store, scott_store, store_dir

DOORS = ("mcp json", "mcp sql", "rest", "cli", "client", "remote client")
ONE = "SELECT emp.job, SUM(emp.sal) AS total FROM emp WHERE emp.deptno = 10 GROUP BY 1"
TWO = ("WITH per_job AS (SELECT emp.job AS job, SUM(emp.sal) AS total FROM emp GROUP BY 1) "
       "SELECT MAX(per_job.total) AS top FROM per_job")
TWO_LOW = ("WITH per_job AS (SELECT emp.job AS job, SUM(emp.sal) AS total FROM emp GROUP BY 1) "
           "SELECT MIN(per_job.total) AS top FROM per_job")
UNION = "SELECT emp.job FROM emp WHERE emp.deptno = 10 UNION SELECT emp.job FROM emp WHERE emp.deptno = 20"
POSITIONAL = "SELECT emp.job, SUM(emp.sal) AS total FROM emp WHERE emp.deptno = $1 GROUP BY 1"
UNPARSED = "SELEC 1"
LEARNING = "Department 10 payroll by job"


class Outcome(BaseModel):
    ok: bool
    text: str


@pytest.fixture
async def base(tmp_path: Path) -> Path:
    await scott_store(tmp_path)
    return tmp_path


async def _json_query(base: Path, text: str) -> dict[str, Any]:
    engine = SlayerQueryEngine(storage=open_store(base))
    try:
        (query,) = await converted(engine, text)
    finally:
        await engine.aclose()
    return query


def _client(base: Path, door: str, monkeypatch: pytest.MonkeyPatch) -> SlayerClient:
    if door == "client":
        return SlayerClient(storage=open_store(base))
    routed(monkeypatch, create_app(storage=open_store(base)))
    return SlayerClient(url="http://testserver")


def _cli_query(value: Any) -> str:
    return value if isinstance(value, str) else json.dumps(value)


async def save_on(door: str, base: Path, monkeypatch: pytest.MonkeyPatch, *, linked: Any, id: str) -> Outcome:  # noqa: A002
    if door.startswith("mcp"):
        server = flavoured_server(open_store(base), flavor=door.split()[1])
        try:
            text = await call(server, "save_memory", learning=LEARNING, linked_entities=linked, id=id)
        except Exception as exc:  # noqa: BLE001 — a raised refusal is an outcome
            return Outcome(ok=False, text=str(exc))
        finally:
            await getattr(server, "_slayer_engine").aclose()
        return Outcome(ok=not text.startswith("Error"), text=text)
    if door == "rest":
        def post() -> Any:
            with TestClient(create_app(storage=open_store(base))) as client:
                return client.post("/memories", json={"learning": LEARNING, "linked_entities": linked, "id": id})
        response = await asyncio.to_thread(post)
        return Outcome(ok=response.status_code == 200, text=response.text)
    if door == "cli":
        result = await asyncio.to_thread(run_cli_in_process, [
            "memory", "save", "--learning", LEARNING, "--query", _cli_query(linked), "--id", id,
            "--storage", str(store_dir(base))])
        return Outcome(ok=result.returncode == 0, text=result.stdout + result.stderr)
    try:
        await _client(base, door, monkeypatch).save_memory(learning=LEARNING, linked_entities=linked, id=id)
    except Exception as exc:  # noqa: BLE001
        return Outcome(ok=False, text=f"{type(exc).__name__}: {exc}")
    return Outcome(ok=True, text="")


async def search_on(door: str, base: Path, monkeypatch: pytest.MonkeyPatch, *, query: Any) -> list[str]:
    if door.startswith("mcp"):
        server = flavoured_server(open_store(base), flavor=door.split()[1])
        try:
            text = await call(server, "search", query=query)
        finally:
            await getattr(server, "_slayer_engine").aclose()
        return [hit["id"] for hit in json.loads(text)["results"]]
    if door == "rest":
        def post() -> Any:
            with TestClient(create_app(storage=open_store(base))) as client:
                return client.post("/search", json={"query": query})
        response = await asyncio.to_thread(post)
        assert response.status_code == 200, response.text
        return [hit["id"] for hit in response.json()["results"]]
    if door == "cli":
        result = await asyncio.to_thread(run_cli_in_process, [
            "search", "--query", _cli_query(query), "--format", "json", "--storage", str(store_dir(base))])
        assert result.returncode == 0, result.stderr
        return [hit["id"] for hit in json.loads(result.stdout)["results"]]
    response = await _client(base, door, monkeypatch).search(query=query)
    return [hit.id for hit in response.results]


async def _stored(base: Path, memory_id: str) -> Any:
    return await open_store(base).get_memory_row(memory_id)


# --------------------------------------------------------------------------- #
# Accepted
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("door", DOORS)
async def test_a_memory_saved_with_a_statement(base: Path, monkeypatch: pytest.MonkeyPatch, door: str) -> None:
    by_object = await save_on(door, base, monkeypatch, linked=await _json_query(base, ONE), id="kb.object")
    by_statement = await save_on(door, base, monkeypatch, linked=ONE, id="kb.statement")
    assert by_object.ok, by_object.text
    assert by_statement.ok, by_statement.text
    want, got = await _stored(base, "kb.object"), await _stored(base, "kb.statement")
    assert got is not None
    assert got.query is not None
    assert got.query.model_dump(mode="json") == want.query.model_dump(mode="json")
    assert sorted(got.entities) == sorted(want.entities)
    hits = (await SearchService(storage=open_store(base)).search(question=LEARNING, kinds=["memory"])).results
    assert any(hit.id == "kb.statement" and hit.query is not None for hit in hits), hits


@pytest.mark.parametrize("door", DOORS)
async def test_a_search_by_a_statement(base: Path, monkeypatch: pytest.MonkeyPatch, door: str) -> None:
    assert (await save_on("client", base, monkeypatch, linked=await _json_query(base, ONE), id="kb.seed")).ok
    by_statement = await search_on(door, base, monkeypatch, query=ONE)
    by_object = await search_on(door, base, monkeypatch, query=await _json_query(base, ONE))
    assert by_statement == by_object
    assert "kb.seed" in by_statement


# --------------------------------------------------------------------------- #
# Refused, nothing stored
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("door", DOORS)
@pytest.mark.parametrize(("statement", "named"), [
    (UNPARSED, None), (POSITIONAL, "$1"), (UNION, None), (TWO, None),
], ids=["does-not-parse", "positional", "set-statement", "two-stages"])
async def test_a_statement_a_memory_cannot_hold_is_refused(base: Path, monkeypatch: pytest.MonkeyPatch, door: str,
                                                           statement: str, named: str | None) -> None:
    outcome = await save_on(door, base, monkeypatch, linked=statement, id="kb.refused")
    assert not outcome.ok, outcome.text
    if named is not None:
        assert named in outcome.text, outcome.text
    assert await _stored(base, "kb.refused") is None
    assert await open_store(base).list_memories() == []


@pytest.mark.parametrize("flavour", ["json", "sql"])
async def test_an_unparsed_statement_fails_with_its_syntax_error(base: Path, monkeypatch: pytest.MonkeyPatch,
                                                                 flavour: str) -> None:
    outcome = await save_on(f"mcp {flavour}", base, monkeypatch, linked=UNPARSED, id="kb.syntax")
    assert not outcome.ok
    assert "SlayerSqlSyntaxError" in outcome.text, outcome.text


# --------------------------------------------------------------------------- #
# Datasets
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("flavour", ["json", "sql"])
async def test_a_dataset_created_and_edited_from_a_statement(base: Path, flavour: str) -> None:
    storage = open_store(base)
    server = flavoured_server(storage, flavor=flavour)
    try:
        created = await call(server, "create_dataset", name="job_top", query=TWO)
        assert not created.startswith("Error"), created
        dataset = await storage.get_dataset("job_top")
        assert dataset is not None
        assert dataset.source_queries is not None
        assert len(dataset.source_queries) == 2
        read = {"population": "job_top", "dimensions": ["job_top.top"]}
        # A SQL-flavour server takes no query object: read through a JSON-flavour one over the same store.
        reader = server if flavour == "json" else flavoured_server(storage)
        assert [list(r.values()) for r in await rows(reader, query=read)] == [
            list(r.values()) for r in await rows(server, sql=TWO)]
        edited = await call(server, "edit_dataset", dataset_name="job_top", source_queries=TWO_LOW)
        assert not edited.startswith("Error"), edited
        assert [list(r.values()) for r in await rows(reader, query=read)] == [
            list(r.values()) for r in await rows(server, sql=TWO_LOW)]
        if reader is not server:
            await getattr(reader, "_slayer_engine").aclose()
    finally:
        await getattr(server, "_slayer_engine").aclose()


@pytest.mark.parametrize("flavour", ["json", "sql"])
async def test_a_dataset_from_a_statement_with_a_positional_parameter_is_refused(base: Path, flavour: str) -> None:
    storage = open_store(base)
    server = flavoured_server(storage, flavor=flavour)
    try:
        try:
            text = await call(server, "create_dataset", name="by_dept", query=POSITIONAL)
        except Exception as exc:  # noqa: BLE001
            text = f"Error: {exc}"
    finally:
        await getattr(server, "_slayer_engine").aclose()
    assert text.startswith("Error"), text
    assert "$1" in text
    assert await storage.get_dataset("by_dept") is None


# --------------------------------------------------------------------------- #
# Datasets on every surface
# --------------------------------------------------------------------------- #
DATASET_DOORS = ("rest", "cli", "client", "remote client")
READ_TOP = {"population": "job_top", "dimensions": ["job_top.top"]}


async def create_on(door: str, base: Path, monkeypatch: pytest.MonkeyPatch, *, body: dict[str, Any]) -> Outcome:
    if door == "rest":
        def post() -> Any:
            with TestClient(create_app(storage=open_store(base))) as client:
                return client.post("/datasets", json=body)
        response = await asyncio.to_thread(post)
        return Outcome(ok=response.status_code == 200, text=response.text)
    if door == "cli":
        path = base / f"{body['name']}.yaml"
        path.write_text(yaml.safe_dump(body), encoding="utf-8")
        result = await asyncio.to_thread(run_cli_in_process, [
            "datasets", "--storage", str(store_dir(base)), "create", str(path)])
        return Outcome(ok=result.returncode == 0, text=result.stdout + result.stderr)
    try:
        await _client(base, door, monkeypatch).create_dataset(body)
    except Exception as exc:  # noqa: BLE001
        return Outcome(ok=False, text=f"{type(exc).__name__}: {exc}")
    return Outcome(ok=True, text="")


async def _read_rows(base: Path, **arguments: Any) -> list[list[Any]]:
    server = flavoured_server(open_store(base))
    try:
        return [list(r.values()) for r in await rows(server, **arguments)]
    finally:
        await getattr(server, "_slayer_engine").aclose()


@pytest.mark.parametrize("door", DATASET_DOORS)
async def test_a_dataset_created_from_a_statement_on_every_surface(base: Path, monkeypatch: pytest.MonkeyPatch,
                                                                   door: str) -> None:
    outcome = await create_on(door, base, monkeypatch, body={"name": "job_top", "source_queries": TWO})
    assert outcome.ok, outcome.text
    dataset = await open_store(base).get_dataset("job_top")
    assert dataset is not None
    assert dataset.source_queries is not None
    assert len(dataset.source_queries) == 2
    assert await _read_rows(base, query=READ_TOP) == await _read_rows(base, sql=TWO)


async def test_a_dataset_edited_from_a_statement_over_rest(base: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    assert (await create_on("rest", base, monkeypatch, body={"name": "job_top", "source_queries": TWO})).ok

    def put() -> Any:
        with TestClient(create_app(storage=open_store(base))) as client:
            return client.put("/datasets/job_top", json={"name": "job_top", "source_queries": TWO_LOW})

    response = await asyncio.to_thread(put)
    assert response.status_code == 200, response.text
    assert await _read_rows(base, query=READ_TOP) == await _read_rows(base, sql=TWO_LOW)


@pytest.mark.parametrize("door", DATASET_DOORS)
async def test_a_dataset_statement_with_a_positional_parameter_is_refused_on_every_surface(
    base: Path, monkeypatch: pytest.MonkeyPatch, door: str,
) -> None:
    outcome = await create_on(door, base, monkeypatch, body={"name": "by_dept", "source_queries": POSITIONAL})
    assert not outcome.ok, outcome.text
    assert "$1" in outcome.text
    assert await open_store(base).get_dataset("by_dept") is None


@pytest.mark.parametrize("door", DATASET_DOORS)
async def test_a_dataset_statement_that_does_not_parse_is_refused(base: Path, monkeypatch: pytest.MonkeyPatch,
                                                                  door: str) -> None:
    outcome = await create_on(door, base, monkeypatch, body={"name": "broken", "source_queries": UNPARSED})
    assert not outcome.ok, outcome.text
    assert await open_store(base).get_dataset("broken") is None


# DEV-2838 will store a statement's `{name}` binding with the query.
BY_JOB = "SELECT emp.job AS job, SUM(emp.sal) AS total FROM emp WHERE emp.job = {job} GROUP BY 1"


@pytest.mark.xfail(strict=True, reason="a stored statement binds a bare {name} as a number or boolean only")
async def test_a_dataset_from_a_statement_binds_a_text_variable_as_a_direct_run_does(base: Path) -> None:
    server = flavoured_server(open_store(base), flavor="sql")
    try:
        direct = await rows(server, sql=BY_JOB, variables={"job": "CLERK"})
        created = await call(server, "create_dataset", name="by_job", query=BY_JOB, variables={"job": "CLERK"})
        assert not created.startswith("Error"), created
        stored = await rows(server, sql="SELECT by_job.job, by_job.total FROM by_job", variables={"job": "CLERK"})
    finally:
        await getattr(server, "_slayer_engine").aclose()
    assert [list(r.values()) for r in stored] == [list(r.values()) for r in direct]


@pytest.mark.parametrize(("path", "method"), [("/datasets", "post"), ("/datasets/{name}", "put")])
def test_the_rest_dataset_schema_lists_a_statement_for_source_queries(base: Path, path: str, method: str) -> None:
    with TestClient(create_app(storage=open_store(base))) as client:
        schema = client.get("/openapi.json").json()
    ref = schema["paths"][path][method]["requestBody"]["content"]["application/json"]["schema"]["$ref"]
    body = schema["components"]["schemas"][ref.rsplit("/", 1)[-1]]
    types = [branch.get("type") for branch in body["properties"]["source_queries"]["anyOf"]]
    assert types == ["array", "null", "string"]
