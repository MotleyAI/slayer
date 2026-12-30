"""``scripts/mcp_surface_report.py``: the size of the tool surface ``slayer mcp`` serves, and the tool-config flags it
shares with ``slayer mcp`` and ``slayer serve``."""

from __future__ import annotations

import argparse
import asyncio
import json
import math
from pathlib import Path
from typing import Any

import pytest
from mcp.types import Tool

from scripts.mcp_surface_report import (
    TOOL_GROUPS, build_parser, estimated_tokens, main, report, served_tools, surface_size,
)
from slayer import cli
from slayer.mcp.server import create_mcp_server
from slayer.storage.yaml_storage import YAMLStorage

_ENV = ("SLAYER_READ_ONLY_STORAGE", "SLAYER_MCP_ALWAYS_LOAD_QUERY", "SLAYER_INGEST_ON_STARTUP", "SLAYER_STORAGE",
        "SLAYER_MCP_FLAVOR", "SLAYER_MCP_TOOLSET")
_HELP = {"-h", "--help"}


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in _ENV:
        monkeypatch.delenv(name, raising=False)


def _served(*argv: str) -> list[Tool]:
    return served_tools(build_parser().parse_args(list(argv)))


def _formula(tool: Tool) -> int:
    """The spec's surface size: description + JSON input schema + JSON output schema, if any."""
    output = json.dumps(tool.output_schema) if tool.output_schema is not None else ""
    return len(tool.description or "") + len(json.dumps(tool.input_schema)) + len(output)


def _full_server_tools(tmp_path: Path) -> list[Tool]:
    server = create_mcp_server(storage=YAMLStorage(base_dir=str(tmp_path)), _seed_help=False)
    try:
        return asyncio.run(server.list_tools())
    finally:
        asyncio.run(getattr(server, "_slayer_engine").aclose())


def _options(parser: argparse.ArgumentParser) -> set[str]:
    return {s for action in parser._actions for s in action.option_strings} - _HELP


def _subparsers(parser: argparse.ArgumentParser) -> dict[str, argparse.ArgumentParser]:
    return next(a for a in parser._actions if isinstance(a, argparse._SubParsersAction)).choices


def _shared_options() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser()
    cli.add_tool_config_args(parser)
    return parser


# --------------------------------------------------------------------------- #
# The report adds up
# --------------------------------------------------------------------------- #
def test_the_report_lists_every_served_tool_once() -> None:
    tools = _served()
    listed = [row.name for row in report(tools=tools).tools]
    assert sorted(listed) == sorted(t.name for t in tools)
    assert len(listed) == len(set(listed)) == 28


def test_each_tool_sits_in_its_group() -> None:
    group_of = {name: title for title, names in TOOL_GROUPS for name in names}
    assert {row.name: row.group for row in report(tools=_served()).tools} == {
        t.name: group_of[t.name] for t in _served()
    }


def test_group_subtotals_sum_to_the_total() -> None:
    result = report(tools=_served())
    assert sum(group.chars for group in result.groups) == result.chars
    assert sum(row.chars for row in result.tools) == result.chars
    for group in result.groups:
        assert group.chars == sum(row.chars for row in result.tools if row.group == group.name), group.name


def test_tokens_are_chars_over_four_rounded_up() -> None:
    result = report(tools=_served())
    for item in [*result.tools, *result.groups, result]:
        assert item.tokens == math.ceil(item.chars / 4)
    assert [estimated_tokens(n) for n in (0, 1, 4, 5, 8)] == [0, 1, 1, 2, 2]


def test_the_total_is_the_surface_size_of_the_full_server(tmp_path: Path) -> None:
    full = _full_server_tools(tmp_path)
    assert report(tools=_served()).chars == sum(_formula(t) for t in full)
    assert {t.name: surface_size(t) for t in full} == {t.name: _formula(t) for t in full}


def test_tool_groups_cover_the_full_server_once(tmp_path: Path) -> None:
    grouped = [name for _, names in TOOL_GROUPS for name in names]
    assert sorted(grouped) == sorted(t.name for t in _full_server_tools(tmp_path))
    assert len(grouped) == len(set(grouped))


def test_a_served_tool_missing_from_the_groups_fails() -> None:
    groups = tuple((title, tuple(n for n in names if n != "query")) for title, names in TOOL_GROUPS)
    tools = _served()
    with pytest.raises(ValueError, match="query"):
        report(tools=tools, groups=groups)


@pytest.mark.parametrize("argv", [[], ["--read-only-storage"]])
def test_main_prints_every_tool_and_the_total(capsys: pytest.CaptureFixture[str], argv: list[str]) -> None:
    main(argv)
    out = capsys.readouterr().out
    result = report(tools=_served(*argv))
    for row in result.tools:
        assert row.name in out, row.name
    for group in result.groups:
        assert group.name in out, group.name
    assert str(result.chars) in out or f"{result.chars:,}" in out
    assert str(result.tokens) in out or f"{result.tokens:,}" in out


# --------------------------------------------------------------------------- #
# The report follows the server options
# --------------------------------------------------------------------------- #
def test_read_only_storage_lists_exactly_the_read_only_tools(tmp_path: Path) -> None:
    read_only = {t.name for t in _full_server_tools(tmp_path) if t.annotations and t.annotations.read_only_hint}
    served = _served("--read-only-storage")
    assert {t.name for t in served} == read_only
    assert sorted(row.name for row in report(tools=served).tools) == sorted(read_only)


def test_the_read_only_env_var_is_followed(monkeypatch: pytest.MonkeyPatch) -> None:
    flagged = {t.name for t in _served("--read-only-storage")}
    monkeypatch.setenv("SLAYER_READ_ONLY_STORAGE", "1")
    assert {t.name for t in _served()} == flagged


def test_always_load_query_reaches_the_served_query_tool() -> None:
    [query] = [t for t in _served("--always-load-query") if t.name == "query"]
    assert query.meta == {"anthropic/alwaysLoad": True}
    assert report(tools=_served("--always-load-query")).chars == report(tools=_served()).chars


# --------------------------------------------------------------------------- #
# One registration of the tool-config flags
# --------------------------------------------------------------------------- #
def test_the_report_takes_exactly_the_tool_config_flags() -> None:
    assert _options(build_parser()) == _options(_shared_options()) == {
        "--always-load-query", "--read-only-storage", "--flavor", "--toolset", "--function-names",
        "--no-function-names", "--capability-list", "--no-capability-list"}


@pytest.mark.parametrize("command", ["mcp", "serve"])
def test_servers_take_the_tool_config_flags_from_the_shared_registration(
    monkeypatch: pytest.MonkeyPatch, command: str,
) -> None:
    shared = cli.add_tool_config_args

    def with_probe(parser: argparse.ArgumentParser) -> None:
        shared(parser)
        parser.add_argument("--probe-tool-config", action="store_true")

    monkeypatch.setattr(cli, "add_tool_config_args", with_probe)
    assert "--probe-tool-config" in _options(_subparsers(cli._build_parser())[command])


def test_servers_map_the_tool_config_through_the_shared_mapping(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: list[argparse.Namespace] = []

    def mapped(args: argparse.Namespace) -> dict[str, bool]:
        seen.append(args)
        return {"always_load_query": True, "read_only_storage": True}

    monkeypatch.setattr(cli, "tool_config", mapped)
    args = cli._build_parser().parse_args(["mcp"])
    flags = cli._server_flags(args)
    assert seen == [args]
    assert (flags["always_load_query"], flags["read_only_storage"]) == (True, True)


@pytest.mark.parametrize("command", ["mcp", "serve"])
def test_server_flag_help_is_the_shared_help(command: str) -> None:
    sub = _subparsers(cli._build_parser())[command]
    shared = {s: a.help for a in _shared_options()._actions for s in a.option_strings if s not in _HELP}
    assert {s: a.help for a in sub._actions for s in a.option_strings if s in shared} == shared


_DEFAULTS = {"always_load_query": False, "read_only_storage": False, "flavor": "json", "toolset": "all",
             "function_names": None, "capability_list": None}


@pytest.mark.parametrize(("argv", "env", "expected"), [
    ([], {}, _DEFAULTS),
    (["--always-load-query"], {}, {**_DEFAULTS, "always_load_query": True}),
    (["--read-only-storage"], {}, {**_DEFAULTS, "read_only_storage": True}),
    ([], {"SLAYER_MCP_ALWAYS_LOAD_QUERY": "1"}, {**_DEFAULTS, "always_load_query": True}),
    ([], {"SLAYER_READ_ONLY_STORAGE": "true"}, {**_DEFAULTS, "read_only_storage": True}),
])
def test_tool_config_maps_flags_and_env_vars(
    monkeypatch: pytest.MonkeyPatch, argv: list[str], env: dict[str, str], expected: dict[str, Any],
) -> None:
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    config = cli.tool_config(_shared_options().parse_args(argv))
    assert {k: getattr(v, "value", v) for k, v in config.items()} == expected
