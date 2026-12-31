"""Spec: mcp/flavours › The SQL flavour takes two ablation switches; › Function names are documented where the
flavour's agent reads them. mcp/tool-surface › Server instructions hold the workflow and the one-query rule."""

from __future__ import annotations

import re
import sys
import types
from collections import Counter
from itertools import product
from pathlib import Path
from typing import Any

import pytest

import slayer.api.server as api_server
from scripts.mcp_surface_report import build_parser, report, served_tools, surface_size
from slayer import cli
from slayer.api.server import create_app
from slayer.core.enums import ALL_TRANSFORMS, BUILTIN_AGGREGATIONS
from slayer.core.keys import SCALAR_SPECS
from slayer.mcp.server import create_mcp_server
from slayer.mcp.texts import CAPABILITY_LINE
from slayer.storage.yaml_storage import YAMLStorage
from tests._cli_inprocess import CliResult, run_cli_in_process
from tests._fake_uvicorn import fake_uvicorn
from tests._mcp_flavours import TOOLSETS, clean_switch_env, schema_descriptions, surface
from tests._read_only_storage_fixtures import seed_store

FUNCTION_NAMES = frozenset(BUILTIN_AGGREGATIONS) | frozenset(ALL_TRANSFORMS) | frozenset(SCALAR_SPECS)
INSTRUCTIONS_LIMIT = 1000
SQL_ARGUMENT = "query schema properties/sql"
#: (toolset, read-only storage, function names, capability list)
SQL_COMBOS = list(product(TOOLSETS, (False, True), (False, True), (False, True)))
SQL_COMBO_IDS = [f"{t}-{'ro' if ro else 'rw'}-fn{int(fn)}-cap{int(cap)}" for t, ro, fn, cap in SQL_COMBOS]
#: CLI flag → the factory argument it sets and the value.
FLAGS = {"--function-names": ("function_names", True), "--no-function-names": ("function_names", False),
         "--capability-list": ("capability_list", True), "--no-capability-list": ("capability_list", False)}


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch: pytest.MonkeyPatch) -> None:
    clean_switch_env(monkeypatch)


@pytest.fixture
def started(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    """The kwargs of every ``create_app`` / ``create_mcp_server`` call; no server runs."""
    calls: list[dict[str, Any]] = []

    class _Server:
        def run(self) -> None:
            return None

    def app(**kwargs: Any) -> str:
        calls.append({"surface": "rest", **kwargs})
        return "APP"

    def mcp_server(**kwargs: Any) -> _Server:
        calls.append({"surface": "mcp", **kwargs})
        return _Server()

    api = types.ModuleType("slayer.api.server")
    api.create_app = app  # type: ignore[attr-defined]
    mcp = types.ModuleType("slayer.mcp.server")
    mcp.create_mcp_server = mcp_server  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "slayer.api.server", api)
    monkeypatch.setitem(sys.modules, "slayer.mcp.server", mcp)
    monkeypatch.setitem(sys.modules, "uvicorn", fake_uvicorn())
    return calls


@pytest.fixture
def opened(monkeypatch: pytest.MonkeyPatch) -> list[Any]:
    """Every store the CLI opens."""
    seen: list[Any] = []
    for name in ("resolve_storage", "_resolve_storage"):
        original = getattr(cli, name)

        def recording(*args: Any, _original: Any = original, **kwargs: Any) -> Any:
            seen.append(args)
            return _original(*args, **kwargs)

        monkeypatch.setattr(cli, name, recording)
    return seen


def _run(*args: str) -> CliResult:
    return run_cli_in_process(list(args), uncaught_exit=True)


def _words(text: str) -> set[str]:
    return set(re.findall(r"[A-Za-z_][A-Za-z0-9_]*", text))


def _listing(tools: dict[str, Any]) -> dict[str, Any]:
    return {name: tool.model_dump() for name, tool in tools.items()}


def _sql_argument(tools: dict[str, Any]) -> str:
    found = {"/".join(path): text for path, text in schema_descriptions(tools["query"].input_schema)}
    return found.get("properties/sql", "")


# --------------------------------------------------------------------------- #
# The surface each switch serves
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("toolset", TOOLSETS)
def test_the_default_surface(toolset: str) -> None:
    unset, default = surface("sql", toolset), surface("sql", toolset, function_names=False, capability_list=True)
    assert default.instructions == unset.instructions
    assert default.description == unset.description
    assert _listing(default.tools) == _listing(unset.tools)


def test_function_names_on() -> None:
    texts = surface("sql", function_names=True).texts()
    assert FUNCTION_NAMES - _words(texts.get(SQL_ARGUMENT, "")) == set()
    repeats = [where for where, text in texts.items()
               if where != SQL_ARGUMENT and len(FUNCTION_NAMES & _words(text)) > len(FUNCTION_NAMES) // 2]
    assert repeats == []


def test_function_names_off_lists_none() -> None:
    assert len(FUNCTION_NAMES & _words(surface("sql").texts().get(SQL_ARGUMENT, ""))) <= len(FUNCTION_NAMES) // 2


@pytest.mark.parametrize("toolset", TOOLSETS)
@pytest.mark.parametrize("read_only", [False, True], ids=["writable", "read_only"])
def test_capability_list_on(toolset: str, read_only: bool) -> None:
    off = surface("sql", toolset, read_only, capability_list=False).instructions
    on = surface("sql", toolset, read_only, capability_list=True).instructions
    assert len(on) > len(off)
    assert Counter(on.split()) - Counter(off.split()), on
    assert not Counter(off.split()) - Counter(on.split()), on
    assert len(on) < INSTRUCTIONS_LIMIT


@pytest.mark.parametrize(("toolset", "read_only", "function_names", "capability_list"), SQL_COMBOS, ids=SQL_COMBO_IDS)
def test_instructions_within_the_limit_with_every_switch(toolset: str, read_only: bool, function_names: bool,
                                                         capability_list: bool) -> None:
    instructions = surface("sql", toolset, read_only, function_names=function_names,
                           capability_list=capability_list).instructions
    assert 0 < len(instructions) < INSTRUCTIONS_LIMIT
    assert "help:" not in instructions


# --------------------------------------------------------------------------- #
# The factories
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("factory", [create_mcp_server, create_app], ids=["mcp", "rest"])
@pytest.mark.parametrize(("argument", "value"), [("function_names", False), ("function_names", True),
                                                 ("capability_list", True), ("capability_list", False)])
@pytest.mark.parametrize("flavor", [None, "json"], ids=["default", "json"])
def test_a_json_flavour_factory_refuses_a_switch(tmp_path: Path, factory: Any, argument: str, value: bool,
                                                 flavor: str | None) -> None:
    flavoured = {} if flavor is None else {"flavor": flavor}
    storage = YAMLStorage(base_dir=str(tmp_path))
    with pytest.raises(ValueError) as raised:  # noqa: PT011 — the message is asserted
        factory(storage=storage, **flavoured, **{argument: value})
    assert argument in str(raised.value)


async def test_the_mounted_server_follows_the_app(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    built: list[Any] = []

    def spy(*args: Any, **kwargs: Any) -> Any:
        server = create_mcp_server(*args, **kwargs)
        built.append(server)
        return server

    monkeypatch.setattr(api_server, "create_mcp_server", spy)
    create_app(storage=YAMLStorage(base_dir=str(tmp_path)), flavor="sql", function_names=True)
    (server,) = built
    tools = {t.name: t for t in await server.list_tools()}
    assert FUNCTION_NAMES - _words(_sql_argument(tools)) == set()


@pytest.mark.parametrize(("given", "held"), [(None, True), (False, False)], ids=["unset", "off"])
def test_the_mounted_servers_capability_line(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, given: bool | None,
                                             held: bool) -> None:
    built: list[Any] = []

    def spy(*args: Any, **kwargs: Any) -> Any:
        server = create_mcp_server(*args, **kwargs)
        built.append(server)
        return server

    monkeypatch.setattr(api_server, "create_mcp_server", spy)
    create_app(storage=YAMLStorage(base_dir=str(tmp_path)), flavor="sql", capability_list=given)
    (server,) = built
    assert (CAPABILITY_LINE in (server.instructions or "")) is held


# --------------------------------------------------------------------------- #
# The command line
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("command", ["mcp", "serve"])
@pytest.mark.parametrize("flag", FLAGS)
async def test_a_flag_reaches_the_factory(tmp_path: Path, started: list[dict[str, Any]], command: str,
                                          flag: str) -> None:
    path = await seed_store("yaml", tmp_path)
    result = _run(command, "--flavor", "sql", flag, "--storage", str(path))
    assert result.returncode == 0, result.stderr
    (call,) = started
    argument, value = FLAGS[flag]
    assert call[argument] is value
    other = "capability_list" if argument == "function_names" else "function_names"
    assert call.get(other) is None


@pytest.mark.parametrize("command", ["mcp", "serve"])
async def test_unset_switches_reach_the_factory_unset(tmp_path: Path, started: list[dict[str, Any]],
                                                      command: str) -> None:
    path = await seed_store("yaml", tmp_path)
    assert _run(command, "--flavor", "sql", "--storage", str(path)).returncode == 0
    (call,) = started
    assert (call.get("function_names"), call.get("capability_list")) == (None, None)


@pytest.mark.parametrize("command", ["mcp", "serve"])
@pytest.mark.parametrize("argv", [["--flavor", "json", "--capability-list"], ["--no-function-names"]],
                         ids=["json flavour", "no flavour"])
async def test_a_json_flavour_server_refuses_a_switch_before_the_store_opens(
    tmp_path: Path, started: list[dict[str, Any]], opened: list[Any], command: str, argv: list[str],
) -> None:
    path = await seed_store("yaml", tmp_path)
    opened.clear()
    result = _run(command, *argv, "--storage", str(path))
    assert result.returncode != 0
    assert "unrecognized arguments" not in result.stderr, result.stderr
    assert argv[-1].removeprefix("--no-").removeprefix("--") in result.stderr, result.stderr
    assert started == []
    assert opened == []


@pytest.mark.parametrize("command", ["pg-serve", "flight-serve"])
def test_the_bi_protocol_servers_do_not_take_the_switches(command: str) -> None:
    result = _run(command, "--function-names")
    assert result.returncode == 2
    assert "unrecognized arguments" in result.stderr


# --------------------------------------------------------------------------- #
# The surface-size report
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("argv", [["--flavor", "sql", "--function-names"], ["--flavor", "sql", "--capability-list"]])
def test_the_report_takes_the_switches(argv: list[str]) -> None:
    tools = served_tools(build_parser().parse_args(argv))
    switch = "function_names" if "--function-names" in argv else "capability_list"
    served = surface("sql", **{switch: True}).tools
    assert report(tools=tools).chars == sum(surface_size(t) for t in served.values())


def test_the_report_measures_the_function_names() -> None:
    on = report(tools=served_tools(build_parser().parse_args(["--flavor", "sql", "--function-names"]))).chars
    off = report(tools=served_tools(build_parser().parse_args(["--flavor", "sql"]))).chars
    assert on > off
