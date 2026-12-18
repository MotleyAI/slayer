"""Spec: cli/commands › slayer query runs a SLayer SQL statement; slayer query takes a conformance (The deprecated
spellings)."""

from __future__ import annotations

import asyncio
import json
from pathlib import Path

import pytest

from tests._cli_inprocess import CliResult, run_cli_in_process
from tests._ossie_l3_binding_fixtures import retail_store
from tests._slayer_sql_surfaces import (
    BY_DEPT, COUNT, HIRED_AFTER, MEASURE_MISUSE, OTHER_DS, SCOTT_DS, TYPED_DATE, VARIABLE_FORMS, names_ossie,
    scott_store, spy_statements, store_dir,
)

EMP_COUNT = json.dumps({"population": "emp", "metrics": ["emp.emp_count"]})
PARTIAL = json.dumps({"dimensions": ["customers.region"], "metrics": ["orders.total_revenue", "tickets.ticket_count"]})


@pytest.fixture(scope="module")
def scott_base(tmp_path_factory: pytest.TempPathFactory) -> Path:
    base = tmp_path_factory.mktemp("cli_scott")
    asyncio.run(scott_store(base))
    return base


@pytest.fixture(scope="module")
def two_base(tmp_path_factory: pytest.TempPathFactory) -> Path:
    base = tmp_path_factory.mktemp("cli_two")
    asyncio.run(scott_store(base, second_emp=True))
    return base


def cli(base: Path, *args: str, stdin: str = "") -> CliResult:
    return run_cli_in_process(["query", *args, "--storage", str(store_dir(base))], stdin=stdin)


def _table(result: CliResult) -> list[list[str]]:
    """The header and data lines of table output, cells stripped."""
    assert result.returncode == 0, result.stderr
    lines = [line for line in result.stdout.splitlines() if " | " in line and not set(line) <= set("-| ")]
    return [[cell.strip() for cell in line.split(" | ")] for line in lines]


def _one_error_line(result: CliResult) -> str:
    assert result.returncode == 1, (result.returncode, result.stdout, result.stderr)
    lines = result.stderr.splitlines()
    assert len(lines) == 1, result.stderr
    return lines[0]


def _n(result: CliResult) -> int:
    assert result.returncode == 0, result.stderr
    [row] = json.loads(result.stdout)
    return row["n"]


# --------------------------------------------------------------------------- #
# slayer query runs a SLayer SQL statement
# --------------------------------------------------------------------------- #
def test_a_statement_runs_from_each_source(scott_base: Path, tmp_path: Path) -> None:
    statement = tmp_path / "stmt.sql"
    statement.write_text(BY_DEPT, encoding="utf-8")
    for result in (cli(scott_base, "--sql", BY_DEPT), cli(scott_base, "--sql", f"@{statement}"),
                   cli(scott_base, "--sql", "-", stdin=BY_DEPT)):
        header, *rows = _table(result)
        assert header == ["deptno", "s"]
        assert [r[0] for r in rows] == ["10", "20", "30"]


def test_standard_input_is_read_whole(scott_base: Path) -> None:
    text = "SELECT AGG(emp_count) AS n\nFROM scott_model.emp\nWHERE job <> 'Ärzt'\n"
    assert _n(cli(scott_base, "--sql", "-", "--format", "json", stdin=text)) == 14


@pytest.mark.parametrize(("text", "variables"), VARIABLE_FORMS)
def test_parameters_variables_and_a_datasource(two_base: Path, text: str, variables: dict[str, object]) -> None:
    pairs = [arg for name, value in variables.items() for arg in ("--variables", f"{name}={value}")]
    base = ["--sql", text, "--parameters", "[10]", *pairs, "--format", "json"]
    assert _n(cli(two_base, *base, "--data-source", SCOTT_DS)) == 2
    line = _one_error_line(cli(two_base, *base))
    assert "scott_model.emp" in line
    assert f"{OTHER_DS}.emp" in line


def test_variables_json_applies_to_a_statement(scott_base: Path) -> None:
    text = "SELECT AGG(emp_count) AS n FROM scott_model.emp WHERE deptno = {d}"
    assert _n(cli(scott_base, "--sql", text, "--variables-json", '{"d": 20}', "--format", "json")) == 5


def test_a_typed_parameter(scott_base: Path, tmp_path: Path) -> None:
    typed = json.dumps([TYPED_DATE])
    assert _n(cli(scott_base, "--sql", HIRED_AFTER, "--parameters", typed, "--format", "json")) == 9
    file = tmp_path / "parameters.json"
    file.write_text(typed, encoding="utf-8")
    assert _n(cli(scott_base, "--sql", HIRED_AFTER, "--parameters", f"@{file}", "--format", "json")) == 9


def test_a_typed_parameter_reaches_the_engine_as_its_type(scott_base: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    calls = spy_statements(monkeypatch)
    cli(scott_base, "--sql", HIRED_AFTER, "--parameters", json.dumps([TYPED_DATE]), "--dry-run")
    cli(scott_base, "--sql", HIRED_AFTER, "--parameters", '["1981-06-01"]', "--dry-run")
    assert [type(c["parameters"][0]).__name__ for c in calls] == ["date", "str"]


@pytest.mark.parametrize("parameters", ['[{"type": "date"}]', "[[1, 2]]", '{"a": 1}', "not json"])
def test_malformed_parameters_are_refused(scott_base: Path, monkeypatch: pytest.MonkeyPatch, parameters: str) -> None:
    calls = spy_statements(monkeypatch)
    line = _one_error_line(cli(scott_base, "--sql", HIRED_AFTER, "--parameters", parameters))
    assert "parameter" in line.lower()
    assert calls == []


def test_both_or_neither_form_is_refused(scott_base: Path) -> None:
    for result in (cli(scott_base, EMP_COUNT, "--sql", "SELECT 1 AS n"), cli(scott_base)):
        line = _one_error_line(result)
        assert "--sql" in line
        assert "query" in line.replace("--sql", "")


@pytest.mark.parametrize(("args", "flag"), [
    pytest.param(["--sql", "SELECT 1 AS n", "--refine", '{"dimensions": ["emp.job"]}'], "--refine", id="refine"),
    pytest.param(["--sql", "SELECT 1 AS n", "--conformance", "ossie", "--result-binding", "sql"], "--result-binding",
                 id="result binding"),
    pytest.param([EMP_COUNT, "--parameters", "[1]"], "--parameters", id="parameters"),
    pytest.param([EMP_COUNT, "--data-source", SCOTT_DS], "--data-source", id="data source"),
])
def test_a_flag_of_the_other_form_is_refused(scott_base: Path, monkeypatch: pytest.MonkeyPatch, args: list[str],
                                             flag: str) -> None:
    calls = spy_statements(monkeypatch)
    line = _one_error_line(cli(scott_base, *args))
    assert flag in line
    assert calls == []


def test_a_typed_error_through_the_cli(scott_base: Path) -> None:
    assert _one_error_line(cli(scott_base, "--sql", MEASURE_MISUSE)).startswith("Error: MeasureTypeError: ")


def test_an_empty_statement_is_a_syntax_error(scott_base: Path) -> None:
    assert _one_error_line(cli(scott_base, "--sql", "")).startswith("Error: SlayerSqlSyntaxError: ")
    assert _one_error_line(cli(scott_base, "--sql", "-", stdin="")).startswith("Error: SlayerSqlSyntaxError: ")


def test_a_dry_run_prints_the_sql(scott_base: Path) -> None:
    result = cli(scott_base, "--sql", COUNT, "--dry-run")
    assert result.returncode == 0, result.stderr
    assert "SELECT" in result.stdout.upper()
    assert "row(s)" not in result.stdout
    assert "14" not in result.stdout


def test_explain_and_json_output(scott_base: Path) -> None:
    explained = cli(scott_base, "--sql", COUNT, "--explain")
    assert explained.returncode == 0, explained.stderr
    assert "Query Plan:" in explained.stdout
    assert json.loads(cli(scott_base, "--sql", BY_DEPT, "--format", "json").stdout)[0]["deptno"] == 10


def test_a_statement_runs_through_the_engine_entry_point(scott_base: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    calls = spy_statements(monkeypatch)
    cli(scott_base, "--sql", COUNT, "--conformance", "ossie", "--format", "json")
    assert [c["text"] for c in calls] == [COUNT]
    assert str(calls[0]["conformance"]) == "ossie"


# --------------------------------------------------------------------------- #
# slayer query takes a conformance
# --------------------------------------------------------------------------- #
@pytest.fixture(scope="module")
def retail_base(tmp_path_factory: pytest.TempPathFactory) -> Path:
    base = tmp_path_factory.mktemp("cli_retail")
    asyncio.run(retail_store(base))
    return base


def _retail(base: Path, *args: str) -> CliResult:
    return run_cli_in_process(["query", PARTIAL, "--storage", str(base / "store"), *args])


def _deprecation_lines(result: CliResult, *, old: str) -> list[str]:
    lines = [line for line in result.stderr.splitlines() if "deprecat" in line.lower()]
    for line in lines:
        assert names_ossie(line.replace(old, "")), line
    return lines


def test_the_deprecated_spellings(retail_base: Path, scott_base: Path) -> None:
    native = _retail(retail_base, "--conformance", "ossie-l3")
    assert native.returncode != 0
    assert sum(line.startswith("OssieQueryError: E_PARTIAL_DIMENSION_REACHABILITY")
               for line in native.stderr.splitlines()) == 1, native.stderr
    assert len(_deprecation_lines(native, old="ossie-l3")) == 1
    statement = cli(scott_base, "--sql", "SELECT deptno, sum_sal FROM scott_model.emp", "--conformance", "ossie-l2")
    assert statement.returncode != 0
    assert "OssieL2RefusalError" in statement.stderr
    assert len(_deprecation_lines(statement, old="ossie-l2")) == 1
    crossed = _retail(retail_base, "--conformance", "ossie-l2")
    assert crossed.returncode != 0
    assert "slayer" in crossed.stderr
    assert names_ossie(crossed.stderr.replace("ossie-l2", ""))
    assert "E_PARTIAL_DIMENSION_REACHABILITY" not in crossed.stderr


def test_ossie_l3_with_a_statement_is_refused(scott_base: Path) -> None:
    result = cli(scott_base, "--sql", COUNT, "--conformance", "ossie-l3")
    assert result.returncode != 0
    assert "slayer" in result.stderr
    assert names_ossie(result.stderr.replace("ossie-l3", ""))


def test_ossie_selects_layer_2_for_a_statement(scott_base: Path) -> None:
    refused = cli(scott_base, "--sql", "SELECT deptno, sum_sal FROM scott_model.emp", "--conformance", "ossie")
    assert _one_error_line(refused).startswith("Error: OssieL2RefusalError: ")
    assert cli(scott_base, "--sql", BY_DEPT, "--conformance", "ossie").returncode == 0


def test_an_unknown_conformance_is_refused_by_the_parser(scott_base: Path) -> None:
    result = cli(scott_base, "--sql", COUNT, "--conformance", "strict")
    assert result.returncode == 2
    assert "slayer" in result.stderr
    assert names_ossie(result.stderr)
