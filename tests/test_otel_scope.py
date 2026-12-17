"""Each surface opens one ``request`` span that names the surface and its operation, as usage reporting counts it."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path

import pyarrow.flight as fl
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from mcp.client import Client
from mcp.server.mcpserver.exceptions import ToolError

from opentelemetry.trace import SpanKind

from slayer import otel
from slayer.api.server import create_app
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.flight.handlers import FlightHandlers
from slayer.mcp.server import create_mcp_server
from slayer.storage.yaml_storage import YAMLStorage
from tests._mcp_http_helpers import served
from tests._otel_helpers import OtelCapture
from tests._saved_query_refinement_fixtures import build_refine_storage
from tests._usage_reporting_helpers import build_storage, cli
from tests.pg_facade.test_connection import _query, _run, _startup, _terminate

_QUERY = {"population": "orders", "metrics": ["count(orders.*)"]}
_FACADE_SQL = "SELECT region, SUM(amount) FROM orders GROUP BY region"


@pytest.fixture
def storage(tmp_path: Path) -> YAMLStorage:
    return asyncio.run(build_refine_storage(str(tmp_path)))


def _request(otel_env: OtelCapture) -> tuple[str, str]:
    assert otel_env.span_names().count("slayer.request") == 1, otel_env.span_names()
    attributes = otel_env.attributes("slayer.request")
    return attributes["slayer.surface"], attributes["slayer.operation"]


# --- REST ----------------------------------------------------------------------------


def test_a_rest_query_is_one_request_span_over_the_query(otel_env: OtelCapture, storage: YAMLStorage) -> None:
    with TestClient(create_app(storage=storage)) as client:
        response = client.post("/query", json=_QUERY)
    assert (response.status_code, _request(otel_env), otel_env.parent_name("slayer.query")) == (
        200, ("rest", "/query"), "slayer.request",
    )


def test_a_rest_route_is_named_by_its_template(otel_env: OtelCapture, storage: YAMLStorage) -> None:
    with TestClient(create_app(storage=storage)) as client:
        client.get("/datasets/orders")
    assert _request(otel_env) == ("rest", "/datasets/{name}")


def test_an_unknown_rest_path_is_other(otel_env: OtelCapture, storage: YAMLStorage) -> None:
    with TestClient(create_app(storage=storage)) as client:
        response = client.get("/zqxj/unknown")
    assert (response.status_code, _request(otel_env)) == (404, ("rest", "other"))


def test_an_uncaught_rest_failure_is_a_500_request(otel_env: OtelCapture) -> None:
    app = FastAPI()

    @app.get("/boom")
    async def boom() -> None:
        raise RuntimeError("handler bug")

    app.add_middleware(otel.RequestMiddleware, mounted="/mcp")
    with TestClient(app, raise_server_exceptions=False) as client:
        response = client.get("/boom")
    status = otel_env.attributes("slayer.request").get("http.response.status_code")
    assert (response.status_code, status) == (500, 500)


def test_the_mcp_mount_opens_no_rest_request(otel_env: OtelCapture, storage: YAMLStorage) -> None:
    with TestClient(create_app(storage=storage)) as client:
        client.post("/mcp", json={})
    surfaces = [dict(span.attributes or {}).get("slayer.surface") for span in otel_env.spans()]
    assert "rest" not in surfaces


# --- MCP -----------------------------------------------------------------------------


async def test_an_mcp_tool_call_follows_the_otel_mcp_conventions(otel_env: OtelCapture, tmp_path: Path) -> None:
    server = create_mcp_server(storage=await build_refine_storage(str(tmp_path)), _seed_help=False)
    await server.call_tool(name="query", arguments={"query": _QUERY, "format": "json"})
    request = _request(otel_env)
    attributes = otel_env.attributes("slayer.request")
    assert (
        request, attributes["mcp.method.name"], attributes["gen_ai.operation.name"], attributes["gen_ai.tool.name"],
    ) == (("mcp", "query"), "tools/call", "execute_tool", "query")


async def test_a_streamable_http_tool_call_is_one_mcp_request(otel_env: OtelCapture, storage: YAMLStorage) -> None:
    with served(create_app(storage=storage)) as url:
        async with Client(f"{url}/mcp", mode="legacy") as client:
            await client.call_tool("query", {"query": _QUERY, "format": "json"})
    assert _request(otel_env) == ("mcp", "query")
    surfaces = [dict(span.attributes or {}).get("slayer.surface") for span in otel_env.spans()]
    assert "rest" not in surfaces


async def test_an_unknown_mcp_tool_is_named_other(otel_env: OtelCapture, tmp_path: Path) -> None:
    server = create_mcp_server(storage=await build_refine_storage(str(tmp_path)), _seed_help=False)
    with pytest.raises((ToolError, ValueError)):
        await server.call_tool(name="zqxj_tool", arguments={})
    request = _request(otel_env)
    assert (request, otel_env.attributes("slayer.request")["gen_ai.tool.name"]) == (("mcp", "other"), "other")


# --- CLI -----------------------------------------------------------------------------


def test_a_cli_query_is_one_request_span(otel_env: OtelCapture, tmp_path: Path) -> None:
    store = build_storage(tmp_path)
    result = cli(["query", json.dumps(_QUERY), "--storage", store])
    assert (result.returncode, _request(otel_env), otel_env.parent_name("slayer.query")) == (
        0, ("cli", "query"), "slayer.request",
    )


# --- Flight SQL and the Postgres facade --------------------------------------------------


def _facade_request(otel_env: OtelCapture) -> tuple[str, str, SpanKind, str | None]:
    surface, operation = _request(otel_env)
    return surface, operation, otel_env.span("slayer.request").kind, otel_env.parent_name("slayer.query")


def test_a_flight_schema_call_reads_no_database(otel_env: OtelCapture, storage: YAMLStorage) -> None:
    handlers = FlightHandlers(engine=SlayerQueryEngine(storage=storage))
    descriptor = fl.FlightDescriptor.for_command(b"q")  # pyright: ignore[reportPrivateImportUsage]
    assert handlers.get_flight_info_for_sql(descriptor, _FACADE_SQL).schema.names == ["region", "SUM(amount)"]
    assert "slayer.db.execute" not in otel_env.span_names()


def test_a_flight_query_is_one_request_span_over_the_query(otel_env: OtelCapture, storage: YAMLStorage) -> None:
    FlightHandlers(engine=SlayerQueryEngine(storage=storage)).do_get_for_sql(_FACADE_SQL)
    assert _facade_request(otel_env) == ("flight", "query", SpanKind.SERVER, "slayer.request")


async def test_a_pg_query_is_one_request_span_over_the_query(otel_env: OtelCapture, tmp_path: Path) -> None:
    storage = await build_refine_storage(str(tmp_path))
    inp = _startup(user="u", database="test") + _query(_FACADE_SQL) + _terminate()
    await _run(inp, engine=SlayerQueryEngine(storage=storage), storage=storage)
    assert _facade_request(otel_env) == ("pg", "query", SpanKind.SERVER, "slayer.request")
