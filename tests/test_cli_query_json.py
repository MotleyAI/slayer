"""Spec: cli/commands › slayer query takes its JSON query as --json; slayer query runs a SLayer SQL statement (Both or
neither form is refused)."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path

import pytest

from tests._cli_inprocess import CliResult, run_cli_in_process
from tests._ossie_l3_binding_fixtures import retail_store

COUNT = json.dumps({"population": "orders", "metrics": ["count(orders.*)"]})
L3 = json.dumps({"dimensions": ["customers.region"], "metrics": ["orders.total_revenue"]})


@pytest.fixture(scope="module")
def retail_base(tmp_path_factory: pytest.TempPathFactory) -> Path:
    base = tmp_path_factory.mktemp("cli_query_json")
    asyncio.run(retail_store(base))
    return base


def _query(base: Path, *args: str, stdin: str = "") -> CliResult:
    return run_cli_in_process(["query", *args, "--storage", str(base / "store")], stdin=stdin)


def _ok(result: CliResult) -> str:
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip()
    return result.stdout


def _one_error_line(result: CliResult) -> str:
    assert result.returncode == 1, (result.returncode, result.stdout, result.stderr)
    lines = result.stderr.splitlines()
    assert len(lines) == 1, result.stderr
    return lines[0]


def test_json_runs_as_the_positional_query(retail_base: Path, tmp_path: Path) -> None:
    query = tmp_path / "q.json"
    query.write_text(COUNT, encoding="utf-8")
    positional = _ok(_query(retail_base, COUNT))
    assert "row(s)" in positional
    assert _ok(_query(retail_base, "--json", COUNT)) == positional
    assert _ok(_query(retail_base, "--json", f"@{query}")) == positional
    assert _ok(_query(retail_base, "--json", "-", stdin=COUNT)) == positional


def test_json_with_a_dry_run_and_a_conformance(retail_base: Path) -> None:
    flags = ("--conformance", "ossie", "--dry-run")
    assert _ok(_query(retail_base, "--json", L3, *flags)) == _ok(_query(retail_base, L3, *flags))


@pytest.mark.parametrize("args", [
    pytest.param([COUNT, "--json", COUNT], id="positional and --json"),
    pytest.param(["--json", COUNT, "--sql", "SELECT 1 AS n"], id="--json and --sql"),
    pytest.param([COUNT, "--sql", "SELECT 1 AS n"], id="positional and --sql"),
    pytest.param([], id="none"),
])
def test_two_forms_or_none_are_refused(retail_base: Path, args: list[str]) -> None:
    line = _one_error_line(_query(retail_base, *args))
    assert "--json" in line
    assert "--sql" in line
    assert "positional" in line


def test_refine_with_json_is_refused(retail_base: Path) -> None:
    line = _one_error_line(_query(retail_base, "--json", COUNT, "--refine", '{"dimensions": ["customers.region"]}'))
    assert "--refine" in line


def test_json_takes_no_saved_query_name(retail_base: Path) -> None:
    result = _query(retail_base, "--json", "orders")
    _one_error_line(result)
    assert result.stdout == ""
