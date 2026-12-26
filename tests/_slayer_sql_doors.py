"""One statement through each SQL door that takes an argument list: MCP, REST, the CLI and the Python client (local
and remote), over a store ``tests._slayer_sql_surfaces.scott_store`` wrote."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient
from mcp.server.mcpserver.exceptions import ToolError
from pydantic import BaseModel

from slayer.api.server import create_app
from slayer.client.slayer_client import SlayerClient
from slayer.mcp.server import create_mcp_server
from tests._cli_inprocess import run_cli_in_process
from tests._mcp_results import text_blocks
from tests._ossie_l3_binding_fixtures import routed
from tests._slayer_sql_surfaces import open_store, store_dir

DOORS = ("mcp", "rest", "cli", "client", "remote client")
MCP_PREFIX = "Error executing tool query: "


class Answer(BaseModel):
    """A door's rows (column name to value) and the text of each warning."""

    rows: list[dict[str, Any]]
    warnings: list[str]


class Refusal(BaseModel):
    """A door's refusal: the error's class name, when the door reports it, and its text."""

    error: str | None
    text: str


def _warning_text(warning: Any) -> str:
    if isinstance(warning, dict):
        return json.dumps(warning)
    return f"{warning.model_dump_json()} {warning.human_message()}"


def _arguments(variables: dict[str, Any] | None, parameters: list[Any] | None,
               data_source: str | None) -> dict[str, Any]:
    given = {"variables": variables, "parameters": parameters, "data_source": data_source}
    return {k: v for k, v in given.items() if v is not None}


async def _mcp(base: Path, text: str, **given: Any) -> Answer:
    server = create_mcp_server(storage=open_store(base), _seed_help=False)
    reply = await server.call_tool(name="query", arguments={"sql": text, "format": "json", **given})
    payload = json.loads(text_blocks(reply)[0].text)
    if isinstance(payload, list):
        return Answer(rows=payload, warnings=[])
    return Answer(rows=payload.get("data", []), warnings=[_warning_text(w) for w in payload.get("warnings", [])])


def _rest(base: Path, text: str, **given: Any) -> Any:
    with TestClient(create_app(storage=open_store(base))) as client:
        return client.post("/sql", json={"sql": text, **given})


def _cli(base: Path, text: str, *, variables: dict[str, Any] | None = None, parameters: list[Any] | None = None,
         data_source: str | None = None, dry_run: bool = False) -> Any:
    args = ["query", "--sql", text, "--storage", str(store_dir(base)), "--format", "json"]
    if dry_run:
        args.append("--dry-run")
    if variables is not None:
        args += ["--variables-json", json.dumps(variables)]
    if parameters is not None:
        args += ["--parameters", json.dumps(parameters)]
    if data_source is not None:
        args += ["--data-source", data_source]
    return run_cli_in_process(args)


def _client(base: Path, door: str, monkeypatch: pytest.MonkeyPatch) -> SlayerClient:
    storage = open_store(base)
    if door == "client":
        return SlayerClient(storage=storage)
    routed(monkeypatch, create_app(storage=storage))
    return SlayerClient(url="http://testserver")


async def door_run(door: str, base: Path, text: str, *, monkeypatch: pytest.MonkeyPatch,
                   variables: dict[str, Any] | None = None, parameters: list[Any] | None = None,
                   data_source: str | None = None) -> Answer:
    """``text`` run through ``door``; fails the test on a refusal."""
    given = _arguments(variables, parameters, data_source)
    if door == "mcp":
        return await _mcp(base, text, **given)
    if door == "rest":
        response = await asyncio.to_thread(_rest, base, text, **given)
        assert response.status_code == 200, response.text
        body = response.json()
        return Answer(rows=body["data"], warnings=[_warning_text(w) for w in body.get("warnings") or []])
    if door == "cli":
        result = await asyncio.to_thread(_cli, base, text, **given)
        assert result.returncode == 0, result.stderr
        lines = [line.removeprefix("warning: ") for line in result.stderr.splitlines() if line.startswith("warning: ")]
        return Answer(rows=json.loads(result.stdout), warnings=lines)
    client = _client(base, door, monkeypatch)
    response = await client.execute_slayer_sql(text, variables, parameters=parameters, data_source=data_source)
    return Answer(rows=response.data, warnings=[_warning_text(w) for w in response.warnings or []])


async def door_refusal(door: str, base: Path, text: str, *, monkeypatch: pytest.MonkeyPatch,
                       variables: dict[str, Any] | None = None, parameters: list[Any] | None = None,
                       data_source: str | None = None, dry_run: bool = False) -> Refusal:
    """``text`` refused through ``door``; fails the test if it runs."""
    given = _arguments(variables, parameters, data_source)
    if dry_run:
        given["dry_run"] = True
    if door == "mcp":
        with pytest.raises(ToolError) as raised:
            await _mcp(base, text, **given)
        message = str(raised.value).removeprefix(MCP_PREFIX)
        return Refusal(error=message.split(":", 1)[0], text=message)
    if door == "rest":
        response = await asyncio.to_thread(_rest, base, text, **given)
        assert response.status_code == 400, response.text
        body = response.json()
        return Refusal(error=body.get("error"), text=body["detail"])
    if door == "cli":
        result = await asyncio.to_thread(_cli, base, text, **given)
        assert result.returncode == 1, (result.stdout, result.stderr)
        message = result.stderr.strip().removeprefix("Error: ")
        return Refusal(error=message.split(":", 1)[0], text=message)
    client = _client(base, door, monkeypatch)
    with pytest.raises(ValueError) as raised:  # noqa: PT011 — every SlayerError is a ValueError; the class is asserted
        await client.execute_slayer_sql(text, variables, parameters=parameters, data_source=data_source,
                                        dry_run=dry_run)
    return Refusal(error=type(raised.value).__name__, text=str(raised.value))
