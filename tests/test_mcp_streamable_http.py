"""``slayer serve``'s MCP mount: Streamable HTTP at ``/mcp``, SSE as a deprecated alias, and the mount's lifecycle.

Spec: mcp/server-runtime.
"""

from __future__ import annotations

import asyncio
import contextlib
import signal
import sys
from collections.abc import Generator
from pathlib import Path
from typing import Any

import httpx
import pytest
from fastapi.testclient import TestClient
from mcp.client import Client
from mcp.types import Tool

from slayer.api.server import create_app
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.storage.yaml_storage import YAMLStorage
from tests._compat_helpers import future_warnings, recorded
from tests._mcp_http_helpers import (
    COUNT_ORDERS,
    INITIALIZE,
    LIST_TOOLS,
    ORDERS_ROWS,
    POST_HEADERS,
    SESSION_HEADER,
    initialize,
    row_count,
    served,
    served_here,
    session_headers,
    sse_session,
)
from tests._read_only_storage_fixtures import READ_ONLY_TOOLS, read_only, seed_store
from tests._usage_reporting_helpers import build_storage, free_port, is_posix, quiet_config, wait_for_port
from tests.test_server_shutdown import _Watched

# A Host the default loopback bind's DNS-rebinding check admits.
LOOPBACK = "http://127.0.0.1:5143"

@pytest.fixture
def store(tmp_path: Path) -> str:
    (tmp_path / "data").mkdir()
    return build_storage(tmp_path / "data")


def _app(store: str, **kwargs: Any) -> Any:
    return create_app(storage=YAMLStorage(base_dir=store), **kwargs)


def _dumped(tools: list[Tool]) -> list[dict[str, Any]]:
    return sorted((t.model_dump(mode="json") for t in tools), key=lambda t: t["name"])


@contextlib.contextmanager
def warnings_ignored() -> Generator[None]:
    """SSE's deprecation, kept out of tests that are not about it."""
    with recorded():
        yield


# --- Streamable HTTP ------------------------------------------------------------------------------


class TestStreamableHttp:
    async def test_client_lists_the_tools_and_runs_a_query(self, store: str) -> None:
        with served(_app(store)) as url:
            async with Client(f"{url}/mcp", mode="legacy") as client:
                names = {t.name for t in (await client.list_tools()).tools}
                result = await client.call_tool("query", COUNT_ORDERS)
        assert "query" in names
        assert row_count(result) == ORDERS_ROWS

    @pytest.mark.parametrize("path", ["/mcp", "/mcp/"])
    def test_initialize_is_answered_directly(self, store: str, path: str) -> None:
        with TestClient(_app(store), base_url=LOOPBACK, follow_redirects=False) as client:
            response = client.post(path, json=INITIALIZE, headers=POST_HEADERS)
        assert response.status_code == 200, response.text
        assert response.headers[SESSION_HEADER]

    @pytest.mark.parametrize("path", ["/mcp", "/mcp/"])
    async def test_get_then_delete_ends_the_session(self, store: str, path: str) -> None:
        app = _app(store)
        async with (served_here(app) as url, app.router.lifespan_context(app),
                    httpx.AsyncClient(base_url=url, timeout=30) as http):
            session_id = await initialize(http, path)
            async with http.stream("GET", path, headers={
                **session_headers(session_id), "Accept": "text/event-stream",
            }) as stream:
                opened = stream.status_code
            deleted = await http.delete(path, headers=session_headers(session_id))
            later = await http.post(path, json=LIST_TOOLS, headers=session_headers(session_id))
        assert opened == 200
        assert deleted.status_code in (200, 204), deleted.text
        assert later.status_code == 404, later.text


# --- One server on both transports ----------------------------------------------------------------


class TestOneServer:
    async def test_sse_still_connects(self, store: str) -> None:
        with served(_app(store)) as url, warnings_ignored():
            async with sse_session(url) as session:
                result = await session.call_tool("query", COUNT_ORDERS)
        assert row_count(result) == ORDERS_ROWS

    async def test_same_tools_on_both_transports(self, store: str) -> None:
        with served(_app(store)) as url, warnings_ignored():
            async with Client(f"{url}/mcp", mode="legacy") as client:
                streamable = (await client.list_tools()).tools
            async with sse_session(url) as session:
                sse = (await session.list_tools()).tools
        assert _dumped(streamable) == _dumped(sse)

    async def test_read_only_server_lists_the_read_only_rows(self, tmp_path: Path) -> None:
        seeded = await seed_store("yaml", tmp_path)
        with served(create_app(storage=read_only("yaml", seeded), read_only_storage=True)) as url:
            async with Client(f"{url}/mcp", mode="legacy") as client:
                names = {t.name for t in (await client.list_tools()).tools}
        assert names == READ_ONLY_TOOLS

    async def test_a_tool_call_is_not_held_by_startup_preparation(self, store: str) -> None:
        reported: list[tuple[float, str | None]] = []

        async def on_progress(progress: float, total: float | None, message: str | None) -> None:
            del total
            reported.append((progress, message))

        with served(_app(store)) as url:
            async with Client(f"{url}/mcp", mode="legacy") as client:
                result = await client.call_tool("query", COUNT_ORDERS, read_timeout_seconds=30, progress_callback=on_progress)
        assert row_count(result) == ORDERS_ROWS
        assert reported == []


# --- SSE is a deprecated alias --------------------------------------------------------------------


async def _open_sse_and_post(url: str) -> tuple[httpx.Response, httpx.Response]:
    """The ``GET /mcp/sse`` response and that of an ``initialize`` posted to the endpoint it announces."""
    async with httpx.AsyncClient(base_url=url, timeout=30) as http, http.stream("GET", "/mcp/sse") as stream:
        endpoint = None
        async for line in stream.aiter_lines():
            if line.startswith("data: "):
                endpoint = line.removeprefix("data: ")
                break
        assert endpoint is not None
        posted = await http.post(endpoint, json=INITIALIZE, headers=POST_HEADERS)
    return stream, posted


class TestSseDeprecation:
    async def test_sse_paths_carry_the_deprecation_header(self, store: str) -> None:
        with served(_app(store)) as url, warnings_ignored():
            stream, posted = await _open_sse_and_post(url)
        assert posted.request.url.path == "/mcp/messages/"
        assert (stream.headers.get("deprecation"), posted.headers.get("deprecation")) == ("true", "true")

    @pytest.mark.parametrize("path", ["/mcp", "/mcp/"])
    def test_streamable_http_carries_no_deprecation_header(self, store: str, path: str) -> None:
        with TestClient(_app(store), base_url=LOOPBACK, follow_redirects=False) as client:
            response = client.post(path, json=INITIALIZE, headers=POST_HEADERS)
            listed = client.post(path, json=LIST_TOOLS, headers=session_headers(response.headers[SESSION_HEADER]))
        assert response.status_code == 200, response.text
        assert "deprecation" not in response.headers
        assert "deprecation" not in listed.headers

    @pytest.mark.parametrize("connections", [1, 2])
    async def test_one_future_warning_per_sse_connection(self, store: str, connections: int) -> None:
        app = _app(store)
        with recorded() as caught:
            async with served_here(app) as url, app.router.lifespan_context(app):
                for _ in range(connections):
                    async with sse_session(url):
                        pass
        messages = [str(w.message) for w in future_warnings(caught)]
        assert len(messages) == connections, messages
        for message in messages:
            assert all(token in message for token in ("SSE", "/mcp", "SLayer 3.0")), message

    async def test_tool_calls_over_streamable_http_emit_no_future_warning(self, store: str) -> None:
        app = _app(store)
        with recorded() as caught:
            async with served_here(app) as url, app.router.lifespan_context(app):
                async with Client(f"{url}/mcp", mode="legacy") as client:
                    await client.call_tool("query", COUNT_ORDERS)
        assert future_warnings(caught) == []

    @pytest.mark.skipif(not is_posix(), reason="POSIX signals")
    async def test_slayer_serve_prints_the_deprecation_once(self, store: str, usage_reporting_env) -> None:
        quiet_config()
        port = free_port()
        proc = _Watched(
            [sys.executable, "-m", "slayer", "serve", "--storage", store, "--host", "127.0.0.1", "--port", str(port)],
            env=usage_reporting_env.subprocess_env(),
        )
        try:
            assert wait_for_port(port, pid=proc.proc.pid), proc.stderr
            for _ in range(2):
                async with sse_session(f"http://127.0.0.1:{port}"):
                    pass
        finally:
            proc.send(signal.SIGTERM)
            proc.finish()
        deprecated = [line for line in proc.err if line.startswith("Deprecated: ")]
        assert len(deprecated) == 1, proc.stderr
        assert "SSE" in deprecated[0]


# --- Lifecycle ------------------------------------------------------------------------------------


class TestLifecycle:
    async def test_shutdown_ends_open_sessions_and_closes_the_engines(
        self, store: str, monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        calls: list[tuple[int, str]] = []
        real_aclose, real_close = SlayerQueryEngine.aclose, SlayerQueryEngine.close

        async def aclose(self: SlayerQueryEngine) -> None:
            calls.append((id(self), "aclose"))
            await real_aclose(self)

        def close(self: SlayerQueryEngine) -> None:
            calls.append((id(self), "close"))
            real_close(self)

        monkeypatch.setattr(SlayerQueryEngine, "aclose", aclose)
        monkeypatch.setattr(SlayerQueryEngine, "close", close)
        app = _app(store)
        async with served_here(app) as url, httpx.AsyncClient(base_url=url, timeout=30) as http:
            run = app.router.lifespan_context(app)
            await run.__aenter__()
            session_id = await initialize(http)
            async with http.stream("GET", "/mcp", headers={
                **session_headers(session_id), "Accept": "text/event-stream",
            }) as stream:
                assert stream.status_code == 200
                await run.__aexit__(None, None, None)
                async with asyncio.timeout(10):
                    async for _ in stream.aiter_bytes():
                        pass
        by_engine: dict[int, list[str]] = {}
        for engine, step in calls:
            by_engine.setdefault(engine, []).append(step)
        assert len(by_engine) == 2, calls
        assert all(steps == ["aclose", "close"] for steps in by_engine.values()), calls

    async def test_restart_on_the_same_app(self, store: str) -> None:
        app = _app(store)
        async with served_here(app) as url, httpx.AsyncClient(base_url=url, timeout=30) as http:
            async with app.router.lifespan_context(app):
                first = await initialize(http)
            async with app.router.lifespan_context(app):
                async with Client(f"{url}/mcp", mode="legacy") as client:
                    result = await client.call_tool("query", COUNT_ORDERS)
                stale = await http.post("/mcp", json=LIST_TOOLS, headers=session_headers(first))
        assert row_count(result) == ORDERS_ROWS
        assert stale.status_code == 404, stale.text

    @pytest.mark.parametrize("path", ["/mcp", "/mcp/"])
    async def test_not_running_answers_503(self, store: str, path: str) -> None:
        app = _app(store)
        async with served_here(app) as url, httpx.AsyncClient(base_url=url, timeout=30) as http:
            before = await http.post(path, json=INITIALIZE, headers=POST_HEADERS)
            async with app.router.lifespan_context(app):
                await initialize(http)
            after = await http.post(path, json=INITIALIZE, headers=POST_HEADERS)
        assert (before.status_code, after.status_code) == (503, 503)


