"""Spec: cli/compile › An offline compile opens nothing (The base install); compile takes a datasource document as its
target (--connect without its driver; A variable in the connection string; Other surfaces keep their driver hint)."""

from __future__ import annotations

import asyncio
import json
import os
import re
import subprocess
import sys
import tomllib
from importlib import metadata
from pathlib import Path

import pytest
import yaml
from packaging.requirements import Requirement
from pydantic import BaseModel

from slayer.core.enums import DataType
from slayer.core.models import DatasetField, DatasourceConfig, SlayerDataset
from slayer.storage.yaml_storage import YAMLStorage

from tests._compile_fixtures import RETAIL, SCOTT, TIER1_TYPES, write_datasource
from tests._ossie_gate_suite import query_cases

REPO_ROOT = Path(__file__).resolve().parent.parent
L3 = json.dumps({"dimensions": ["customers.region"], "metrics": ["orders.total_revenue"]})
BY_DEPT = "SELECT deptno, AGG(sum_sal) AS s FROM scott_model.emp GROUP BY deptno"
UNTYPED_CASE = "join_without_measures.7"
PASSWORD = "COMPILE_TEST_SNOWFLAKE_PASSWORD"
URL_PASSWORD = "COMPILE_TEST_SNOWFLAKE_URL_PASSWORD"
UVX_HINT = "uvx --from 'motley-slayer[snowflake]' slayer compile"
PIP_HINT = "pip install 'motley-slayer[snowflake]'"
#: Driver modules the derived block must hold, so a derivation that misses them fails loudly.
DRIVERS = ("psycopg", "pymysql", "clickhouse_sqlalchemy", "pyodbc", "snowflake", "trino", "pyhive", "google",
           "sqlalchemy_bigquery", "redshift_connector", "sqlalchemy_redshift", "oracledb")

_DRIVER = '''
import io, json, os, sys
from contextlib import redirect_stderr, redirect_stdout

spec = json.loads(open(sys.argv[1], encoding="utf-8").read())
blocked, attempts = tuple(spec["blocked"]), []


class Hide:
    """A finder that finds no blocked module, as when its distribution is not installed."""

    def __init__(self, inner):
        self.inner = inner

    def find_spec(self, name, path=None, target=None):
        if any(name == m or name.startswith(m + ".") for m in blocked):
            attempts.append(name)
            return None
        return self.inner.find_spec(name, path, target)

    def __getattr__(self, attribute):
        return getattr(self.inner, attribute)


sys.meta_path[:] = [Hide(finder) for finder in sys.meta_path]
from slayer.cli import main

import_attempts, results = list(attempts), []
for run in spec["runs"]:
    attempts.clear()
    held = {name: os.environ.get(name) for name in run.get("env", {})}
    for name, value in run.get("env", {}).items():
        os.environ.pop(name, None) if value is None else os.environ.__setitem__(name, value)
    sys.argv, sys.stdin = ["slayer", *run["argv"]], io.StringIO("")
    out, err, code = io.StringIO(), io.StringIO(), 0
    try:
        with redirect_stdout(out), redirect_stderr(err):
            main()
    except SystemExit as exc:
        code = 0 if exc.code is None else exc.code if isinstance(exc.code, int) else 1
    except Exception as exc:
        code = 1
        err.write(f"uncaught {type(exc).__name__}: {exc}")
    for name, value in held.items():
        os.environ.pop(name, None) if value is None else os.environ.__setitem__(name, value)
    results.append({"id": run["id"], "returncode": code, "stdout": out.getvalue(), "stderr": err.getvalue(),
                    "attempts": list(attempts)})
open(spec["out"], "w", encoding="utf-8").write(json.dumps({"results": results, "import_attempts": import_attempts}))
'''


class _Run(BaseModel):
    id: str
    returncode: int
    stdout: str
    stderr: str
    #: The blocked modules the run tried to import.
    attempts: list[str]


class _BaseInstall(BaseModel):
    runs: dict[str, _Run]
    #: The blocked modules importing the CLI tried to import.
    import_attempts: list[str]


def _canonical(name: str) -> str:
    return re.sub(r"[-_.]+", "-", name).lower()


def _closure(names: set[str]) -> set[str]:
    """``names`` and every installed distribution they require without an extra."""
    seen: set[str] = set()
    todo = list(names)
    while todo:
        name = todo.pop()
        if name in seen:
            continue
        try:
            dist = metadata.distribution(name)
        except metadata.PackageNotFoundError:
            continue
        seen.add(name)
        for text in dist.requires or []:
            req = Requirement(text)
            if req.marker is None or req.marker.evaluate({"extra": ""}):
                todo.append(_canonical(req.name))
    return seen


def optional_only_modules() -> list[str]:
    """Every top-level module only ``pyproject.toml``'s optional dependencies (and theirs) install."""
    deps = tomllib.loads((REPO_ROOT / "pyproject.toml").read_text(encoding="utf-8"))["tool"]["poetry"]["dependencies"]
    optional = {_canonical(n) for n, spec in deps.items() if isinstance(spec, dict) and spec.get("optional")}
    base = {_canonical(n) for n in deps if n != "python"} - optional
    only = _closure(optional) - _closure(base)
    owners = metadata.packages_distributions()
    return sorted(m for m, dists in owners.items()
                  if m not in sys.stdlib_module_names and dists and all(_canonical(d) in only for d in dists))


def _runs(tmp_path: Path) -> list[dict]:
    case = next(c for c in query_cases() if c.name == UNTYPED_CASE)
    inline = []
    for name, text in case.inline_models.items():
        inline += ["--model", str(tmp_path / f"{name}.ossie.yaml")]
        (tmp_path / f"{name}.ossie.yaml").write_text(text, encoding="utf-8")
    runs = []
    for ds_type in TIER1_TYPES:
        runs += [
            {"id": f"l2:{ds_type}", "argv": ["compile", "--model", str(SCOTT), "--dialect", ds_type, "--sql", BY_DEPT]},
            {"id": f"l3:{ds_type}", "argv": ["compile", "--model", str(RETAIL), "--dialect", ds_type, "--json", L3,
                                            "--conformance", "ossie"]},
            {"id": f"untyped:{ds_type}", "argv": ["compile", "--model", str(SCOTT), *inline, "--dialect", ds_type,
                                                 "--sql", case.query]},
        ]
    snowflake = write_datasource(tmp_path, {"type": "snowflake", "host": "acme", "username": "u", "password": "p",
                                            "database": "d"}, name="snowflake")
    runs.append({"id": "connect:snowflake",
                 "argv": ["compile", "--model", str(RETAIL), "--datasource", str(snowflake), "--connect", "--json", L3]})
    return runs + _connect_runs(tmp_path) + _store_runs(tmp_path)


def _warehouse(directory: Path, fields: dict) -> str:
    """``warehouse.yaml`` in ``directory``, by its path from the runs' working directory."""
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / "warehouse.yaml"
    path.write_text(yaml.safe_dump(fields, sort_keys=False), encoding="utf-8")
    return str(path.relative_to(directory.parent))


def _connect_runs(tmp_path: Path) -> list[dict]:
    """``--connect`` on Snowflake documents reading ``${…}``, each variable unset or set."""
    by_field = _warehouse(tmp_path / "by_field", {"type": "snowflake", "host": "acme", "username": "u",
                                                  "password": f"${{{PASSWORD}}}", "database": "d"})
    by_url = _warehouse(tmp_path / "by_url", {"type": "snowflake",
                                              "connection_string": f"snowflake://u:${{{URL_PASSWORD}}}@acme/d"})
    compile_on = ["compile", "--model", str(RETAIL), "--connect", "--json", L3, "--datasource"]
    return [
        {"id": "connect:var-unset", "argv": [*compile_on, by_field], "env": {PASSWORD: None}},
        {"id": "connect:var-set", "argv": [*compile_on, by_field], "env": {PASSWORD: "p"}},
        {"id": "connect:url-var-unset", "argv": [*compile_on, by_url], "env": {URL_PASSWORD: None}},
    ]


def _store_runs(tmp_path: Path) -> list[dict]:
    """``slayer query`` and ``slayer datasources test`` on a stored Snowflake datasource."""
    store = tmp_path / "snowflake_store"

    async def fill() -> None:
        storage = YAMLStorage(base_dir=str(store))
        await storage.save_datasource(DatasourceConfig(name="snow", type="snowflake", host="acme", username="u",
                                                       password="p", database="d"))
        await storage.save_dataset(SlayerDataset(name="orders", source="orders", data_source="snow",
                                                 fields=[DatasetField(name="id", datatype=DataType.INTEGER)]))

    asyncio.run(fill())
    return [
        {"id": "store:query", "argv": ["query", json.dumps({"population": "orders", "metrics": ["count(orders.*)"]}),
                                       "--storage", str(store)]},
        {"id": "store:test", "argv": ["datasources", "--storage", str(store), "test", "snow"]},
    ]


@pytest.fixture(scope="module")
def base_install(tmp_path_factory: pytest.TempPathFactory) -> _BaseInstall:
    """Every run's result in one interpreter where no optional dependency imports."""
    tmp = tmp_path_factory.mktemp("base_install")
    blocked = optional_only_modules()
    spec, out, driver = tmp / "spec.json", tmp / "out.json", tmp / "driver.py"
    spec.write_text(json.dumps({"blocked": blocked, "runs": _runs(tmp), "out": str(out)}), encoding="utf-8")
    driver.write_text(_DRIVER, encoding="utf-8")
    env = {**os.environ, "SLAYER_USAGE_REPORTING": "off", "DO_NOT_TRACK": "1", "SLAYER_STORAGE": str(tmp / "storage")}
    done = subprocess.run([sys.executable, "-I", str(driver), str(spec)], cwd=tmp, env=env, capture_output=True,
                          text=True, timeout=600, check=False)
    assert done.returncode == 0, done.stdout + done.stderr
    payload = json.loads(out.read_text(encoding="utf-8"))
    return _BaseInstall(runs={r["id"]: _Run.model_validate(r) for r in payload["results"]},
                        import_attempts=payload["import_attempts"])


def test_the_block_holds_every_driver() -> None:
    blocked = optional_only_modules()
    for module in DRIVERS:
        assert module in blocked
    assert "sqlalchemy" not in blocked
    assert "duckdb" not in blocked


@pytest.mark.parametrize("kind", ["l2", "l3", "untyped"])
@pytest.mark.parametrize("ds_type", TIER1_TYPES)
def test_the_base_install_compiles_on_every_tier1_type(base_install: _BaseInstall, ds_type: str, kind: str) -> None:
    run = base_install.runs[f"{kind}:{ds_type}"]
    assert run.returncode == 0, run.stderr
    assert "SELECT" in run.stdout.upper(), run.stderr
    assert run.attempts == []


def test_importing_the_cli_tries_no_driver(base_install: _BaseInstall) -> None:
    assert [m for m in base_install.import_attempts if m.partition(".")[0] in DRIVERS] == []


def test_connect_without_its_driver_names_the_extra(base_install: _BaseInstall) -> None:
    run = base_install.runs["connect:snowflake"]
    assert run.returncode == 1, run.stderr
    lines = run.stderr.splitlines()
    assert len(lines) == 1, run.stderr
    assert lines[0].startswith("Error: MissingDriverError")
    assert "motley-slayer[snowflake]" in lines[0]
    assert "snowflake" in {m.partition(".")[0] for m in run.attempts}


def _one_line(run: _Run) -> str:
    assert run.returncode == 1, run.stderr
    lines = [line for line in run.stderr.splitlines() if line.strip()]
    assert len(lines) == 1, run.stderr
    return lines[0]


@pytest.mark.parametrize("run_id", ["connect:var-unset", "connect:var-set"])
def test_connect_checks_the_driver_before_the_credentials(base_install: _BaseInstall, run_id: str) -> None:
    line = _one_line(base_install.runs[run_id])
    assert line.startswith("Error: MissingDriverError"), line
    assert "by_field/warehouse.yaml" in line
    assert UVX_HINT in line
    assert "pip install" not in line


def test_a_variable_in_the_connection_string(base_install: _BaseInstall) -> None:
    line = _one_line(base_install.runs["connect:url-var-unset"])
    assert line.startswith("Error: MissingDriverError"), line
    assert URL_PASSWORD not in line


@pytest.mark.parametrize("run_id", ["store:query", "store:test"])
def test_other_surfaces_keep_their_driver_hint(base_install: _BaseInstall, run_id: str) -> None:
    """A regression pin: only ``slayer compile`` hints ``uvx``."""
    run = base_install.runs[run_id]
    assert run.returncode == 1, run.stdout + run.stderr
    assert "MissingDriverError" in run.stdout + run.stderr
    assert PIP_HINT in run.stdout + run.stderr
    assert "uvx" not in run.stdout + run.stderr
