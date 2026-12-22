"""The agent skills under ``skills/``: the marketplace serves them, and the tools, commands and examples they
name work on this SLayer."""

from __future__ import annotations

import asyncio
import json
import re
import warnings
from pathlib import Path

import pytest

from slayer.cli import main as cli_main
from slayer.core.models import DatasourceConfig
from slayer.mcp.server import create_mcp_server
from slayer.storage.base import resolve_storage

_ROOT = Path(__file__).resolve().parents[1]
_SKILLS_DIR = _ROOT / "skills"
_SKILLS = sorted(_SKILLS_DIR.glob("*/SKILL.md"))
_FRONT_MATTER = re.compile(r"---\nname: (?P<name>\S+)\ndescription: (?P<description>.+)\n---\n")
#: A tool named in backticks, alone or with arguments. Every SLayer tool that takes a verb starts with one of these.
_TOOL = re.compile(
    r"`((?:create|edit|delete|describe|ingest|validate|save|forget|list|set|get|recommend|import|show|resolve|switch)"
    r"_[a-z_]+)"
)
_COMMAND = re.compile(r"`(?:slayer )((?:datasources |storage )?[a-z]+(?:-[a-z]+)*)([^`]*)`")
_JSON = re.compile(r"```json\n(.*?)```", re.DOTALL)


def _text(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def test_the_marketplace_serves_the_skills_folder() -> None:
    marketplace = json.loads(_text(_ROOT / ".claude-plugin" / "marketplace.json"))
    (entry,) = marketplace["plugins"]
    assert [(_ROOT / entry["source"] / path).resolve() for path in entry["skills"]] == [_SKILLS_DIR]


def test_the_skills_are_the_two_we_ship() -> None:
    assert [p.parent.name for p in _SKILLS] == ["slayer-bootstrap", "slayer-maintenance"]


@pytest.mark.parametrize("path", _SKILLS, ids=lambda p: p.parent.name)
def test_front_matter(path: Path) -> None:
    match = _FRONT_MATTER.match(_text(path))
    assert match, "the skill must open with a name and a one-line description"
    assert match["name"] == path.parent.name
    assert len(match["description"]) <= 1024


@pytest.mark.parametrize("path", _SKILLS, ids=lambda p: p.parent.name)
def test_every_tool_named_exists(path: Path, tmp_path: Path) -> None:
    server = create_mcp_server(storage=resolve_storage(str(tmp_path / "store")))
    tools = {tool.name for tool in asyncio.run(server.list_tools())}
    named = set(_TOOL.findall(_text(path)))
    assert len(named) >= 3
    assert named <= tools


@pytest.mark.parametrize("path", _SKILLS, ids=lambda p: p.parent.name)
def test_every_command_named_exists(
    path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    commands = _COMMAND.findall(_text(path))
    assert commands
    for command, arguments in commands:
        monkeypatch.setattr("sys.argv", ["slayer", *command.split(), "--help"])
        with pytest.raises(SystemExit) as stop:
            cli_main()
        assert stop.value.code == 0, command
        usage = capsys.readouterr().out
        for flag in re.findall(r"--[a-z-]+", arguments):
            assert flag in usage, f"slayer {command} has no {flag}"


async def test_the_memory_example_saves_without_warnings(tmp_path: Path) -> None:
    (example,) = _JSON.findall(_text(_SKILLS_DIR / "slayer-bootstrap" / "SKILL.md"))
    storage = resolve_storage(str(tmp_path / "store"))
    await storage.save_datasource(DatasourceConfig(name="shop", type="sqlite", database=str(tmp_path / "shop.db")))
    server = create_mcp_server(storage=storage)
    await server.call_tool("create_dataset", {
        "name": "invoices",
        "data_source": "shop",
        "source": "invoices",
        "fields": [{"name": "amount", "datatype": "Decimal"}, {"name": "issued_at", "datatype": "DateTime"}],
        "metrics": [{"name": "invoiced_volume", "expression": "sum(amount)"}],
    })
    with warnings.catch_warnings():
        warnings.simplefilter("error", FutureWarning)
        await server.call_tool("save_memory", json.loads(example))
    (memory,) = await storage.list_memories()
    assert set(memory.entities) == {
        "shop.invoices", "shop.invoices.invoiced_volume", "shop.invoices.issued_at",
    }
    assert memory.query is not None
