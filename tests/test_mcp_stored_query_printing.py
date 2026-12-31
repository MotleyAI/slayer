"""On a SQL-flavour MCP server, ``inspect`` and ``search`` print stored queries as SLayer SQL statements.

Spec: mcp/flavours › A stored query is printed in the flavour's language.
"""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient
from pydantic import BaseModel

from slayer.api.server import create_app
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.engine.slayer_sql import printed_statement
from tests._mcp_flavours import call, fences, flavoured_server, query_object_fences, rows, statement_fences
from tests._slayer_sql_fixtures import converted
from tests._slayer_sql_roundtrip import to_slayer_sql
from tests._slayer_sql_surfaces import open_store, scott_store

ONE = "SELECT emp.job, SUM(emp.sal) AS total FROM emp WHERE emp.deptno = 10 GROUP BY 1"
TWO = ("WITH per_job AS (SELECT emp.job AS job, SUM(emp.sal) AS total FROM emp GROUP BY 1) "
       "SELECT MAX(per_job.total) AS top FROM per_job")
SET_QUERY = [
    {"name": "ten", "population": "emp", "dimensions": ["emp.job"], "filters": ["emp.deptno = 10"]},
    {"name": "twenty", "population": "emp", "dimensions": ["emp.job"], "filters": ["emp.deptno = 20"]},
    {"operation": "union", "inputs": ["ten", "twenty"]},
]
MEMORY = "kb.payroll"
_STATEMENT = re.compile(r"^\s*(SELECT|WITH)\b", re.I)


class Store(BaseModel):
    base: Path
    one: dict[str, Any]


@pytest.fixture
async def store(tmp_path: Path) -> Store:
    """The scott store holding a memory with an example query, a two-stage dataset and a set-query dataset."""
    await scott_store(tmp_path)
    engine = SlayerQueryEngine(storage=open_store(tmp_path))
    try:
        (one,) = await converted(engine, ONE)
        two = await converted(engine, TWO)
    finally:
        await engine.aclose()
    server = flavoured_server(open_store(tmp_path))
    try:
        for reply in (
            await call(server, "save_memory", learning="Department 10 payroll by job", linked_entities=one, id=MEMORY),
            await call(server, "create_dataset", name="job_top", query=two),
            await call(server, "create_dataset", name="jobs_union", query=SET_QUERY),
        ):
            assert not reply.startswith("Error"), reply
    finally:
        await getattr(server, "_slayer_engine").aclose()
    return Store(base=tmp_path, one=one)


async def _on(store: Store, flavour: str, tool: str, **arguments: Any) -> str:
    server = flavoured_server(open_store(store.base), flavor=flavour)
    try:
        return await call(server, tool, **arguments)
    finally:
        await getattr(server, "_slayer_engine").aclose()


async def _rows(store: Store, **arguments: Any) -> list[list[Any]]:
    server = flavoured_server(open_store(store.base))
    try:
        return sorted((list(r.values()) for r in await rows(server, **arguments)), key=repr)
    finally:
        await getattr(server, "_slayer_engine").aclose()


def _statements(node: Any) -> list[str]:
    if isinstance(node, str):
        return [node] if _STATEMENT.match(node) else []
    if isinstance(node, dict):
        return [s for v in node.values() for s in _statements(v)]
    if isinstance(node, list):
        return [s for v in node for s in _statements(v)]
    return []


# --------------------------------------------------------------------------- #
# A memory's example query
# --------------------------------------------------------------------------- #
async def test_a_memory_in_markdown_on_a_sql_server(store: Store) -> None:
    text = await _on(store, "sql", "inspect", reference=f"memory:{MEMORY}", entity_type="memory", compact=False)
    (statement,) = statement_fences(text)
    assert query_object_fences(text) == []
    assert await _rows(store, sql=statement) == await _rows(store, query=store.one)


async def test_a_memory_in_json_on_a_sql_server(store: Store) -> None:
    payload = json.loads(await _on(store, "sql", "inspect", reference=f"memory:{MEMORY}", entity_type="memory",
                                   compact=False, format="json"))
    assert isinstance(payload["query"], str)
    assert await _rows(store, sql=payload["query"]) == await _rows(store, query=store.one)


async def test_a_search_hit_on_a_sql_server(store: Store) -> None:
    payload = json.loads(await _on(store, "sql", "search", question="payroll", kinds=["memory"]))
    (hit,) = [h for h in payload["results"] if h["id"] == MEMORY]
    assert isinstance(hit["query"], str)
    assert await _rows(store, sql=hit["query"]) == await _rows(store, query=store.one)


# --------------------------------------------------------------------------- #
# A query-backed dataset
# --------------------------------------------------------------------------- #
async def test_a_two_stage_dataset_prints_as_one_statement(store: Store) -> None:
    read = {"population": "job_top", "dimensions": ["job_top.top"]}
    markdown = await _on(store, "sql", "inspect", reference="job_top", entity_type="dataset", compact=False)
    (statement,) = statement_fences(markdown)
    assert await _rows(store, sql=statement) == await _rows(store, query=read)
    payload = json.loads(await _on(store, "sql", "inspect", reference="job_top", entity_type="dataset",
                                   compact=False, format="json"))
    (in_json,) = _statements(payload["backing_query"])
    assert await _rows(store, sql=in_json) == await _rows(store, query=read)


async def test_a_set_query_dataset_is_shown_as_a_statement(store: Store) -> None:
    read = {"population": "jobs_union", "dimensions": ["jobs_union.job"]}
    markdown = await _on(store, "sql", "inspect", reference="jobs_union", entity_type="dataset", compact=False)
    (statement,) = statement_fences(markdown)
    assert [body for language, body in fences(markdown) if language == "json"] == []
    assert await _rows(store, sql=statement) == await _rows(store, query=read)
    payload = json.loads(await _on(store, "sql", "inspect", reference="jobs_union", entity_type="dataset",
                                   compact=False, format="json"))
    assert "stages" not in payload["backing_query"]
    (in_json,) = _statements(payload["backing_query"])
    assert await _rows(store, sql=in_json) == await _rows(store, query=read)


def test_every_stored_query_prints() -> None:
    assert printed_statement(SET_QUERY) == to_slayer_sql(SET_QUERY)


# --------------------------------------------------------------------------- #
# Other surfaces are unchanged
# --------------------------------------------------------------------------- #
async def test_the_json_flavour_returns_the_json_query(store: Store) -> None:
    payload = json.loads(await _on(store, "json", "inspect", reference=f"memory:{MEMORY}", entity_type="memory",
                                   compact=False, format="json"))
    assert isinstance(payload["query"], dict)
    markdown = await _on(store, "json", "inspect", reference="job_top", entity_type="dataset", compact=False)
    assert statement_fences(markdown) == []


async def test_rest_returns_the_json_query(store: Store) -> None:
    with TestClient(create_app(storage=open_store(store.base), flavor="sql")) as client:
        response = client.post("/inspect", json={"reference": f"memory:{MEMORY}", "entity_type": "memory",
                                                 "compact": False, "format": "json"})
    assert response.status_code == 200, response.text
    assert isinstance(json.loads(response.json()["result"])["query"], dict)
