"""``--flavor`` and ``--toolset``: the flags, their environment variables and the factory arguments.

Spec: mcp/flavours › A server has one flavour; › A server has one toolset. cli/commands › serve and mcp take --flavor
and --toolset.
"""

from __future__ import annotations

import argparse
import sys
import types
from pathlib import Path
from typing import Any

import pytest

import slayer.api.server as api_server
from slayer import cli
from slayer.api.server import create_app
from slayer.mcp.server import create_mcp_server
from slayer.storage.yaml_storage import YAMLStorage
from tests._cli_inprocess import CliResult, run_cli_in_process
from tests._fake_uvicorn import fake_uvicorn
from tests._mcp_flavours import ADVERTISED, FLAVOUR_ENV, QUERY_TOOLSET, TOOLSET_ENV, clean_switch_env, flavoured_server
from tests._read_only_storage_fixtures import seed_store

SWITCHES = [("--flavor", FLAVOUR_ENV, "flavor", ("json", "sql")), ("--toolset", TOOLSET_ENV, "toolset", ("all", "query"))]
SWITCH_IDS = ["flavor", "toolset"]
SERVERS = [("serve", "rest"), ("mcp", "mcp")]


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch: pytest.MonkeyPatch) -> None:
    clean_switch_env(monkeypatch)


@pytest.fixture
def started(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    """The kwargs of every ``create_app`` / ``create_mcp_server`` call, tagged by surface; no server runs."""
    calls: list[dict[str, Any]] = []

    def app(**kwargs: Any) -> str:
        calls.append({"surface": "rest", **kwargs})
        return "APP"

    class _Server:
        def run(self) -> None:
            return None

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


def _named(value: Any) -> str:
    return str(getattr(value, "value", value))


def _subparser(command: str) -> argparse.ArgumentParser:
    parser = cli._build_parser()
    return next(a for a in parser._actions if isinstance(a, argparse._SubParsersAction)).choices[command]


def _shared_options(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    cli.add_tool_config_args(parser)
    return parser.parse_args(argv)


# --------------------------------------------------------------------------- #
# The command line
# --------------------------------------------------------------------------- #
class TestCommandLine:
    @pytest.mark.parametrize(("command", "surface"), SERVERS)
    async def test_defaults(self, tmp_path: Path, started: list[dict[str, Any]], command: str, surface: str) -> None:
        path = await seed_store("yaml", tmp_path)
        assert _run(command, "--storage", str(path)).returncode == 0
        (started_call,) = started
        assert started_call["surface"] == surface
        assert (_named(started_call["flavor"]), _named(started_call["toolset"])) == ("json", "all")

    @pytest.mark.parametrize(("command", "surface"), SERVERS)
    async def test_the_flags_are_accepted(self, tmp_path: Path, started: list[dict[str, Any]], command: str,
                                          surface: str) -> None:
        path = await seed_store("yaml", tmp_path)
        result = _run(command, "--flavor", "sql", "--toolset", "query", "--storage", str(path))
        assert result.returncode == 0, result.stderr
        (started_call,) = started
        assert started_call["surface"] == surface
        assert (_named(started_call["flavor"]), _named(started_call["toolset"])) == ("sql", "query")

    @pytest.mark.parametrize(("command", "surface"), SERVERS)
    async def test_the_environment_variables(self, tmp_path: Path, started: list[dict[str, Any]],
                                             monkeypatch: pytest.MonkeyPatch, command: str, surface: str) -> None:
        path = await seed_store("yaml", tmp_path)
        monkeypatch.setenv(FLAVOUR_ENV, "sql")
        monkeypatch.setenv(TOOLSET_ENV, "query")
        assert _run(command, "--storage", str(path)).returncode == 0
        (started_call,) = started
        assert (_named(started_call["flavor"]), _named(started_call["toolset"])) == ("sql", "query")

    async def test_a_flag_wins_over_its_variable(self, tmp_path: Path, started: list[dict[str, Any]],
                                                 monkeypatch: pytest.MonkeyPatch) -> None:
        path = await seed_store("yaml", tmp_path)
        monkeypatch.setenv(FLAVOUR_ENV, "sql")
        monkeypatch.setenv(TOOLSET_ENV, "query")
        assert _run("mcp", "--flavor", "json", "--toolset", "all", "--storage", str(path)).returncode == 0
        (started_call,) = started
        assert (_named(started_call["flavor"]), _named(started_call["toolset"])) == ("json", "all")

    @pytest.mark.parametrize(("flag", "variable", "_key", "values"), SWITCHES, ids=SWITCH_IDS)
    @pytest.mark.parametrize("source", ["flag", "env"])
    @pytest.mark.parametrize("command", ["serve", "mcp"])
    async def test_an_unknown_value_is_refused_before_the_store_opens(
        self, tmp_path: Path, started: list[dict[str, Any]], opened: list[Any], monkeypatch: pytest.MonkeyPatch,
        command: str, source: str, flag: str, variable: str, _key: str, values: tuple[str, str],
    ) -> None:
        path = await seed_store("yaml", tmp_path)
        opened.clear()
        if source == "env":
            monkeypatch.setenv(variable, "yaml")
            result = _run(command, "--storage", str(path))
        else:
            result = _run(command, flag, "yaml", "--storage", str(path))
        assert result.returncode != 0
        assert "yaml" in result.stderr
        for value in values:
            assert value in result.stderr, value
        assert started == []
        assert opened == []

    @pytest.mark.parametrize("command", ["pg-serve", "flight-serve"])
    @pytest.mark.parametrize(("flag", "value"), [("--flavor", "sql"), ("--toolset", "query")])
    def test_the_bi_protocol_servers_do_not_take_the_options(self, command: str, flag: str, value: str) -> None:
        result = _run(command, flag, value)
        assert result.returncode == 2
        assert "unrecognized arguments" in result.stderr
        assert flag in result.stderr

    @pytest.mark.parametrize("command", ["serve", "mcp"])
    @pytest.mark.parametrize(("flag", "variable", "_key", "values"), SWITCHES, ids=SWITCH_IDS)
    def test_the_help_text_lists_values_and_variable(self, command: str, flag: str, variable: str, _key: str,
                                                     values: tuple[str, str]) -> None:
        (action,) = [a for a in _subparser(command)._actions if flag in a.option_strings]
        text = " ".join(f"{action.help or ''} {' '.join(map(str, action.choices or ()))}".split())
        assert variable in text
        for value in values:
            assert value in text, value


# --------------------------------------------------------------------------- #
# The shared mapping
# --------------------------------------------------------------------------- #
class TestToolConfig:
    @pytest.mark.parametrize(("argv", "env", "expected"), [
        ([], {}, ("json", "all")),
        (["--flavor", "sql"], {}, ("sql", "all")),
        (["--toolset", "query"], {}, ("json", "query")),
        ([], {FLAVOUR_ENV: "sql", TOOLSET_ENV: "query"}, ("sql", "query")),
        (["--flavor", "json"], {FLAVOUR_ENV: "sql"}, ("json", "all")),
        (["--toolset", "all"], {TOOLSET_ENV: "query"}, ("json", "all")),
    ])
    def test_flags_and_variables_map_to_the_factory_arguments(
        self, monkeypatch: pytest.MonkeyPatch, argv: list[str], env: dict[str, str], expected: tuple[str, str],
    ) -> None:
        for name, value in env.items():
            monkeypatch.setenv(name, value)
        config = cli.tool_config(_shared_options(argv))
        actual = (_named(config["flavor"]), _named(config["toolset"]))
        assert actual == expected


# --------------------------------------------------------------------------- #
# The factories
# --------------------------------------------------------------------------- #
class TestFactories:
    async def test_the_default_flavour_and_toolset(self, tmp_path: Path) -> None:
        server = create_mcp_server(storage=YAMLStorage(base_dir=str(tmp_path)))
        tools = {t.name: t for t in await server.list_tools()}
        assert set(tools["query"].input_schema["properties"]) == ADVERTISED["json"]
        assert set(tools) > QUERY_TOOLSET

    async def test_the_arguments_set_flavour_and_toolset(self, tmp_path: Path) -> None:
        server = flavoured_server(YAMLStorage(base_dir=str(tmp_path)), flavor="sql", toolset="query")
        tools = {t.name: t for t in await server.list_tools()}
        assert set(tools) == QUERY_TOOLSET
        assert set(tools["query"].input_schema["properties"]) == ADVERTISED["sql"]

    @pytest.mark.parametrize(("argument", "values"), [("flavor", ("json", "sql")), ("toolset", ("all", "query"))])
    @pytest.mark.parametrize("factory", [create_mcp_server, create_app], ids=["mcp", "rest"])
    def test_an_unknown_value_is_refused(self, tmp_path: Path, factory: Any, argument: str,
                                         values: tuple[str, str]) -> None:
        storage = YAMLStorage(base_dir=str(tmp_path))
        with pytest.raises(ValueError) as raised:  # noqa: PT011 — the message is asserted
            factory(storage=storage, **{argument: "yaml"})
        assert "yaml" in str(raised.value)
        for value in values:
            assert value in str(raised.value), value

    async def test_the_mounted_server_follows_the_app(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        built: list[Any] = []

        def spy(*args: Any, **kwargs: Any) -> Any:
            server = create_mcp_server(*args, **kwargs)
            built.append(server)
            return server

        monkeypatch.setattr(api_server, "create_mcp_server", spy)
        create_app(storage=YAMLStorage(base_dir=str(tmp_path)), flavor="sql", toolset="query")
        (server,) = built
        tools = {t.name: t for t in await server.list_tools()}
        assert set(tools) == QUERY_TOOLSET
        assert set(tools["query"].input_schema["properties"]) == ADVERTISED["sql"]
