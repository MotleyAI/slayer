"""The REST app served over real HTTP, and raw Streamable HTTP / SSE requests, for the MCP transport tests."""

from __future__ import annotations

import asyncio
import contextlib
import json
import threading
from collections.abc import AsyncGenerator, Generator
from typing import Any

import httpx
import uvicorn
from mcp import ClientSession
from mcp.client.sse import sse_client
from mcp.types import CallToolResult, Implementation, TextContent
from mcp_types.version import LATEST_HANDSHAKE_VERSION

from tests._usage_reporting_helpers import free_port, wait_until

SESSION_HEADER = "mcp-session-id"
VERSION_HEADER = "mcp-protocol-version"
POST_HEADERS = {"Accept": "application/json, text/event-stream", "Content-Type": "application/json"}
INITIALIZE = {
    "jsonrpc": "2.0", "id": 1, "method": "initialize",
    "params": {"protocolVersion": LATEST_HANDSHAKE_VERSION, "capabilities": {},
               "clientInfo": {"name": "probe", "version": "1.0"}},
}
INITIALIZED = {"jsonrpc": "2.0", "method": "notifications/initialized"}
LIST_TOOLS = {"jsonrpc": "2.0", "id": 2, "method": "tools/list"}
COUNT_ORDERS = {"query": {"population": "orders", "metrics": ["count(orders.*)"]}, "format": "json"}
ORDERS_ROWS = 5


def session_headers(session_id: str) -> dict[str, str]:
    """Headers of a request within the session ``session_id``."""
    return {**POST_HEADERS, SESSION_HEADER: session_id, VERSION_HEADER: LATEST_HANDSHAKE_VERSION}


def row_count(result: CallToolResult) -> int:
    """The ``count(orders.*)`` of a JSON-format ``query`` result."""
    assert not result.is_error, result
    (block,) = result.content
    assert isinstance(block, TextContent)
    (row,) = json.loads(block.text)["data"]
    return row["orders._count"]


@contextlib.contextmanager
def served(app: Any) -> Generator[str]:
    """``app``, lifespan included, under uvicorn on a free loopback port in a background thread; yields its URL."""
    port = free_port()
    server = uvicorn.Server(uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error"))
    thread = threading.Thread(target=server.run, daemon=True)
    thread.start()
    assert wait_until(lambda: server.started, timeout=30)
    try:
        yield f"http://127.0.0.1:{port}"
    finally:
        server.should_exit = True
        thread.join(timeout=10)
        assert not thread.is_alive(), "uvicorn did not stop"


class _NoSignalsServer(uvicorn.Server):
    """Installs no signal handlers: sse-starlette reads the SIGTERM handler's server, and its exit, as the
    process's, ending every later SSE response in the process."""

    @contextlib.contextmanager
    def capture_signals(self) -> Generator[None]:
        yield


@contextlib.asynccontextmanager
async def served_here(app: Any) -> AsyncGenerator[str]:
    """``app`` under uvicorn on this loop with its lifespan off, for the caller to drive; yields its URL."""
    port = free_port()
    server = _NoSignalsServer(uvicorn.Config(app, host="127.0.0.1", port=port, log_level="error", lifespan="off"))
    task = asyncio.create_task(server.serve())
    async with asyncio.timeout(30):
        while not server.started:
            await asyncio.sleep(0.01)
    try:
        yield f"http://127.0.0.1:{port}"
    finally:
        server.should_exit = server.force_exit = True
        await task


async def initialize(client: httpx.AsyncClient, path: str = "/mcp") -> str:
    """A new initialized Streamable HTTP session's id."""
    response = await client.post(path, json=INITIALIZE, headers=POST_HEADERS)
    assert response.status_code == 200, response.text
    session_id = response.headers[SESSION_HEADER]
    initialized = await client.post(path, json=INITIALIZED, headers=session_headers(session_id))
    assert initialized.status_code == 202, initialized.text
    return session_id


@contextlib.asynccontextmanager
async def sse_session(url: str, *, client_info: Implementation | None = None) -> AsyncGenerator[ClientSession]:
    """An initialized MCP session over SSE at ``url``."""
    async with sse_client(f"{url}/mcp/sse") as (read, write), ClientSession(read, write, client_info=client_info) as session:
        await session.initialize()
        yield session
