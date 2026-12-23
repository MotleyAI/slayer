"""Spec: models/semantic-model-documents › Surfaces create, list, inspect, edit and delete documents (inspecting a
dataset names its document)."""

from __future__ import annotations

import asyncio
import json
import re
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from slayer.api.server import create_app
from slayer.client.slayer_client import SlayerClient
from slayer.mcp.server import create_mcp_server
from tests._cli_inprocess import run_cli_in_process
from tests._mcp_results import text_blocks
from tests._ossie_l3_binding_fixtures import routed
from tests._slayer_sql_surfaces import OTHER_DS, SCOTT_DS, open_store, scott_store, store_dir

MODEL = "scott_model"
SURFACES = ("mcp", "rest", "cli", "client", "remote client")
FORMATS = ("markdown", "json")


@pytest.fixture(scope="module")
def scott_base(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """The scott store plus datasource ``other`` holding a dataset ``emp`` no document declares."""
    base = tmp_path_factory.mktemp("inspect_semantic_model")
    asyncio.run(scott_store(base, second_emp=True))
    return base


async def _inspect(surface: str, base: Path, monkeypatch: pytest.MonkeyPatch, *, reference: str, fmt: str,
                   compact: bool) -> str:
    arguments: dict[str, Any] = {"reference": reference, "entity_type": "dataset", "format": fmt, "compact": compact}
    if surface == "mcp":
        server = create_mcp_server(storage=open_store(base), _seed_help=False)
        return text_blocks(await server.call_tool(name="inspect", arguments=arguments))[0].text
    if surface == "rest":
        with TestClient(create_app(storage=open_store(base))) as client:
            response = client.post("/inspect", json=arguments)
        assert response.status_code == 200, response.text
        return response.json()["result"]
    if surface == "cli":
        flags = ["--format", fmt, *([] if compact else ["--no-compact"])]
        result = await asyncio.to_thread(run_cli_in_process, [
            "inspect", reference, "--type", "dataset", *flags, "--storage", str(store_dir(base))])
        assert result.returncode == 0, result.stderr
        return result.stdout
    storage = open_store(base)
    if surface == "client":
        client = SlayerClient(storage=storage)
    else:
        routed(monkeypatch, create_app(storage=storage))
        client = SlayerClient(url="http://testserver")
    return await client.inspect(**arguments)


def _named_model(payload: dict[str, Any]) -> str | None:
    """The semantic model's name a JSON inspect payload carries, if any."""
    model = payload.get("semantic_model")
    return model.get("name") if isinstance(model, dict) else model


@pytest.mark.parametrize("compact", [True, False], ids=["compact", "full"])
@pytest.mark.parametrize("fmt", FORMATS)
@pytest.mark.parametrize("surface", SURFACES)
async def test_inspecting_a_dataset_names_its_document(scott_base: Path, monkeypatch: pytest.MonkeyPatch,
                                                       surface: str, fmt: str, compact: bool) -> None:
    text = await _inspect(surface, scott_base, monkeypatch, reference=f"{SCOTT_DS}.emp", fmt=fmt, compact=compact)
    if fmt == "json":
        assert _named_model(json.loads(text)) == MODEL, text
    else:
        assert re.search(rf"(?im)^.*semantic model.*\b{MODEL}\b", text), text


@pytest.mark.parametrize("compact", [True, False], ids=["compact", "full"])
@pytest.mark.parametrize("fmt", FORMATS)
@pytest.mark.parametrize("surface", SURFACES)
async def test_a_dataset_no_document_declares_shows_none(scott_base: Path, monkeypatch: pytest.MonkeyPatch,
                                                         surface: str, fmt: str, compact: bool) -> None:
    text = await _inspect(surface, scott_base, monkeypatch, reference=f"{OTHER_DS}.emp", fmt=fmt, compact=compact)
    if fmt == "json":
        assert _named_model(json.loads(text)) is None, text
    else:
        assert "semantic model" not in text.lower(), text
        assert MODEL not in text, text
