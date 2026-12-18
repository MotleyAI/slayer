"""Agent-facing text names help topics as ``help:<topic>`` ids of the built-in catalog, and describes ``kinds``.

Spec: mcp/tool-surface › Server instructions fit the budget and name the help call; › Every help reference names a
catalog topic; › The search tool describes kinds and help. cli/read-only-storage › Agent-facing text names only served
tools.
"""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

import pytest

from slayer.help import builtin_catalog
from slayer.mcp.server import MAX_TOOL_DESCRIPTION_CHARS, create_mcp_server
from slayer.storage.yaml_storage import YAMLStorage
from tests._help_fixtures import HELP_REF, KINDS, mcp_call, tail, topic
from tests._read_only_storage_fixtures import read_only, seed_store

CATALOG = builtin_catalog()
INSPECT_CALL = re.compile(r"inspect\((.*?)\)", re.S)


async def _surface(server: Any) -> tuple[str, dict[str, Any]]:
    try:
        tools = {t.name: t for t in await server.list_tools()}
    finally:
        await getattr(server, "_slayer_engine").aclose()
    return server.instructions or "", tools


@pytest.fixture(params=["writable", "read_only"])
async def surface(request, tmp_path: Path) -> tuple[str, dict[str, Any]]:
    if request.param == "writable":
        return await _surface(create_mcp_server(storage=YAMLStorage(base_dir=str(tmp_path))))
    path = await seed_store("yaml", tmp_path)
    return await _surface(create_mcp_server(storage=read_only("yaml", path), read_only_storage=True))


def _texts(instructions: str, tools: dict[str, Any]) -> dict[str, str]:
    out = {"instructions": instructions}
    for name, tool in tools.items():
        out[f"{name} description"] = tool.description or ""
        out[f"{name} schema"] = json.dumps(tool.input_schema)
    for t in CATALOG.topics:
        out[f"help:{t.id} body"] = t.body
    return out


def _help_calls(text: str) -> list[str]:
    return [c for c in INSPECT_CALL.findall(text) if re.search(r"""entity_type\s*=\s*['"]help['"]""", c)]


class TestHelpReferences:
    async def test_instructions_within_budget_and_pointing_at_help(self, surface: tuple[str, dict[str, Any]]) -> None:
        instructions, _ = surface
        assert len(instructions) <= MAX_TOOL_DESCRIPTION_CHARS
        calls = _help_calls(instructions)
        assert calls, instructions
        for call in calls:
            quoted = re.findall(r"""['"]([^'"]+)['"]""", call)
            refs = [q for q in quoted if q != "help"]
            assert refs, call
            assert all(HELP_REF.fullmatch(r) for r in refs), call

    async def test_every_help_reference_resolves(self, surface: tuple[str, dict[str, Any]]) -> None:
        texts = _texts(*surface)
        refs = {(where, ref) for where, text in texts.items() for ref in HELP_REF.findall(text)}
        assert refs, "no help reference advertised"
        unknown = sorted((where, ref) for where, ref in refs if CATALOG.get(ref) is None)
        assert unknown == []

    async def test_the_old_spelling_is_gone_from_the_surface(self, surface: tuple[str, dict[str, Any]]) -> None:
        found = [where for where, text in _texts(*surface).items() if "memory:help." in text]
        assert found == []

    def test_the_intro_names_every_deep_dive(self) -> None:
        intro = topic(CATALOG, "intro").body
        for t in CATALOG.topics[1:]:
            assert f"help:{t.id}" in intro, t.id



class TestSearchDescription:
    async def test_the_description_points_at_kinds_and_the_listing(self, tmp_path: Path) -> None:
        _, tools = await _surface(create_mcp_server(storage=YAMLStorage(base_dir=str(tmp_path))))
        search = tools["search"]
        description = search.description or ""
        assert len(description) <= MAX_TOOL_DESCRIPTION_CHARS
        assert "kinds" in description
        assert "help" in description
        assert _help_calls(description), description
        kinds_doc = search.input_schema["properties"]["kinds"].get("description", "")
        for kind in KINDS:
            assert kind in kinds_doc, kind



class TestReadOnlyHelp:
    async def test_a_read_only_server_serves_the_topics_unchanged(self, tmp_path: Path) -> None:
        path = await seed_store("yaml", tmp_path)
        text = await mcp_call(read_only("yaml", path), "inspect", reference="help:intro", entity_type="help",
                              read_only=True)
        assert tail(topic(CATALOG, "intro").body) in text
        assert topic(CATALOG, "intro").body.strip()[:80] in text
