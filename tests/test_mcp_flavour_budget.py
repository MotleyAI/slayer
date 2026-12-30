"""One total-surface budget per flavour, and the surface report following ``--flavor`` and ``--toolset``.

Spec: mcp/tool-surface › The tool list fits a total size budget; › A surface-size report.
"""

from __future__ import annotations

import argparse

import pytest

from scripts.mcp_surface_report import build_parser, main, report, served_tools, surface_size
from slayer import cli
from tests._mcp_flavours import FLAVOURS, QUERY_TOOLSET, clean_switch_env, surface

#: The pinned total per flavour: its measured size plus about 1%, at most 62,000 characters each.
TOTAL_SURFACE_BUDGET = {"json": 51_840, "sql": 29_190}
SURFACE_OPTIONS = {"--always-load-query", "--read-only-storage", "--flavor", "--toolset", "--function-names",
                   "--no-function-names", "--capability-list", "--no-capability-list"}
_HELP = {"-h", "--help"}


@pytest.fixture(autouse=True)
def _clean_env(monkeypatch: pytest.MonkeyPatch) -> None:
    clean_switch_env(monkeypatch)


def _options(parser: argparse.ArgumentParser) -> set[str]:
    return {s for action in parser._actions for s in action.option_strings} - _HELP


def _served(*argv: str) -> list:
    return served_tools(build_parser().parse_args(list(argv)))


def test_the_budgets_are_within_the_cap() -> None:
    assert set(TOTAL_SURFACE_BUDGET) == set(FLAVOURS)
    assert all(budget <= 62_000 for budget in TOTAL_SURFACE_BUDGET.values())


@pytest.mark.parametrize("flavour", FLAVOURS)
def test_the_full_surface_is_within_its_flavours_budget(flavour: str) -> None:
    total = report(tools=_served("--flavor", flavour)).chars
    assert total <= TOTAL_SURFACE_BUDGET[flavour], f"the {flavour} tool list is {total} chars"


def test_the_report_takes_every_surface_option() -> None:
    parser = argparse.ArgumentParser()
    cli.add_tool_config_args(parser)
    assert _options(build_parser()) == _options(parser) == SURFACE_OPTIONS


def test_the_report_follows_the_flavour_and_the_toolset(capsys: pytest.CaptureFixture[str]) -> None:
    tools = _served("--flavor", "sql", "--toolset", "query")
    assert {t.name for t in tools} == QUERY_TOOLSET
    result = report(tools=tools)
    assert result.chars == sum(surface_size(t) for t in surface("sql", "query").tools.values())
    main(["--flavor", "sql", "--toolset", "query"])
    out = capsys.readouterr().out
    assert "sql" in out
    assert "query" in out
    for row in result.tools:
        assert row.name in out, row.name
    assert f"{result.chars:,}" in out or str(result.chars) in out


@pytest.mark.parametrize(("argv", "named"), [
    ([], ("json", "all")),
    (["--read-only-storage"], ("json", "all", "read-only")),
    (["--flavor", "sql", "--toolset", "query"], ("sql", "query")),
])
def test_the_report_prints_the_configuration_it_measured(capsys: pytest.CaptureFixture[str], argv: list[str],
                                                         named: tuple[str, ...]) -> None:
    main(argv)
    header = capsys.readouterr().out.split("Tool", 1)[0].lower().replace("_", "-")
    for word in named:
        assert word in header, (word, header)
