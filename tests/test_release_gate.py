"""The release gate: a freshly installed wheel runs the README's queries through the CLI and MCP, or the upload stops."""

from __future__ import annotations

import asyncio
import json
import os
import shlex
import shutil
import subprocess
import sys
import zipfile
from importlib.metadata import version
from pathlib import Path
from typing import Any

import pytest
import yaml
from pydantic import BaseModel

from scripts import release_gate
from tests._compile_fixtures import TIER1_TYPES
from tests._doc_examples import load_page

pytestmark = pytest.mark.nightly(group="release-gate")

REPO_ROOT = Path(__file__).resolve().parent.parent
DEV_SLAYER = Path(sys.executable).parent / "slayer"
WORKFLOWS = ("publish.yml", "publish-test.yml")
HEADLINE = {
    "population": "orders",
    "metrics": ["sum(orders.order_total)", "change_pct(sum(orders.order_total))"],
    "dimensions": ["stores.name", "date_trunc('month', orders.ordered_at)"],
}

_FAKE_SLAYER = '''#!{interpreter}
import json, os, sys, time
from pathlib import Path
from typing import Any

B = json.loads({behaviour!r})
ROWS = [{{"orders.stores.name": "Brooklyn", "orders.order_total_sum": 1.0}}]
args = sys.argv[1:]
record = Path(B["record_dir"])
n = len(list(record.glob("*.json")))
(record / f"{{n:03d}}.json").write_text(json.dumps({{"argv": args, "env": dict(os.environ), "cwd": os.getcwd()}}))


def record_query(leg, query):
    (record / f"{{leg}}-query-{{time.time_ns()}}.out").write_text(json.dumps(query))


def mcp_server():
    from mcp.server.mcpserver import MCPServer  # only the mcp leg pays for the import

    if B["mcp"] == "hang":
        time.sleep(3600)
    time.sleep(B["mcp_start_delay"])
    server = MCPServer("fake-slayer")
    first_call = [True]

    @server.tool()
    def query(query: Any, variables: Any = None, refine: Any = None, show_sql: bool = False,
              dry_run: bool = False, explain: bool = False, format: str = "markdown") -> Any:
        if first_call:
            first_call.clear()
            time.sleep(B["mcp_first_call_delay"])
        record_query("mcp", query)
        if B["mcp"] == "is_error":
            raise ValueError("fake failure")
        if B["mcp"] == "query_hang":
            time.sleep(3600)
        return {{
            "ok": json.dumps(ROWS),
            "inspect_hang": json.dumps(ROWS),
            "envelope_rows": json.dumps({{"data": ROWS, "warnings": [{{"type": "truncated"}}]}}),
            "non_json": "| a |\\n|---|\\n| 1 |",
            "empty": "[]",
            "envelope_empty": json.dumps({{"data": [], "warnings": []}}),
            "two_items": [json.dumps(ROWS), json.dumps(ROWS)],
            "no_items": [],
        }}[B["mcp"]]

    @server.tool()
    def inspect(entity_type: str, reference: Any = None, compact: bool = True, format: str = "markdown",
                num_rows: int = 3, show_sql: bool = False, sections: Any = None,
                descriptions_max_chars: Any = None) -> str:
        if B["mcp"] == "inspect_hang":
            time.sleep(3600)
        return json.dumps({{"name": "orders", "entity_type": "dataset", "relationships_to": B["mcp_relationships"]}})

    server.run()


def main():
    if "--version" in args:
        print(f"slayer {{B['version']}}")
        return 0
    command = next(a for a in args if not a.startswith("-"))
    if command == "datasources":
        if B["ingest"] == "error":
            print("Error: jafgen failed with exit code 1", file=sys.stderr)
            return 1
        print("Ingested: orders (9 columns, 8 measures)")
    elif command == "query":
        literal = next(a for a in reversed(args) if a.startswith(("{{", "[", "@")))
        record_query("cli", json.loads(Path(literal[1:]).read_text() if literal.startswith("@") else literal))
        if B["cli_query"] == "error":
            print("Error: Unknown column 'order_total'", file=sys.stderr)
            return 1
        print({{"rows": json.dumps(ROWS), "empty": "[]", "non_json": "| a |\\n|---|\\n| 1 |",
               "object": json.dumps({{"rows": 1}})}}[B["cli_query"]])
    elif command == "inspect":
        print(json.dumps({{"name": "orders", "entity_type": "dataset", "relationships_to": B["cli_relationships"]}}))
    elif command == "compile":
        dialect = args[args.index("--dialect") + 1]
        if dialect == B["compile_fails_on"]:
            print("Error: MissingDriverError: needs 'snowflake.sqlalchemy'", file=sys.stderr)
            return 1
        print("" if B["compile"] == "empty" else "SELECT 1")
    elif command == "mcp":
        mcp_server()
    return 0


sys.exit(main())
'''


class Behaviour(BaseModel):
    """What the fake ``slayer`` does; the defaults pass every check."""

    version: str = "9.9.9"
    ingest: str = "ok"
    cli_query: str = "rows"
    cli_relationships: list[str] = ["customers", "stores"]
    mcp: str = "ok"
    mcp_relationships: list[str] = ["customers", "stores"]
    mcp_start_delay: float = 0.0
    mcp_first_call_delay: float = 0.0
    compile: str = "sql"
    compile_fails_on: str | None = None


class Invocation(BaseModel):
    argv: list[str]
    env: dict[str, str]
    cwd: str


def _wheel(directory: Path, wheel_version: str, *, typed: bool = True) -> Path:
    """A stand-in wheel carrying only its metadata and, when ``typed``, the typing marker."""
    path = directory / f"motley_slayer-{wheel_version}-py3-none-any.whl"
    with zipfile.ZipFile(path, "w") as zf:
        zf.writestr(
            f"motley_slayer-{wheel_version}.dist-info/METADATA",
            f"Metadata-Version: 2.1\nName: motley-slayer\nVersion: {wheel_version}\n",
        )
        if typed:
            zf.writestr("slayer/py.typed", "")
    return path


def _fake_slayer(directory: Path, behaviour: Behaviour, *, interpreter: str = sys.executable) -> Path:
    record_dir = directory / "record"
    record_dir.mkdir()
    path = directory / "bin" / "slayer"
    path.parent.mkdir()
    payload = json.dumps({**behaviour.model_dump(), "record_dir": str(record_dir)})
    path.write_text(_FAKE_SLAYER.format(interpreter=interpreter, behaviour=payload), encoding="utf-8")
    path.chmod(0o755)
    return path


def _pythonpath_interpreter(directory: Path, entry: Path) -> str:
    """A ``sys.executable`` wrapper that puts ``entry`` on ``PYTHONPATH``."""
    wrapper = directory / "python-wrapper"
    wrapper.write_text(f'#!/bin/sh\nPYTHONPATH="{entry}" exec "{sys.executable}" "$@"\n')
    wrapper.chmod(0o755)
    return str(wrapper)


def _invocations(directory: Path) -> list[Invocation]:
    return [Invocation.model_validate_json(p.read_text()) for p in sorted((directory / "record").glob("*.json"))]


def _queries(directory: Path, leg: str) -> list[Any]:
    return [json.loads(p.read_text()) for p in sorted((directory / "record").glob(f"{leg}-query-*.out"))]


def _gate(
    *,
    slayer: Path,
    wheel: Path,
    checkout: Path | None,
    extra: tuple[str, ...] = (),
    cwd: Path = REPO_ROOT,
    env: dict[str, str] | None = None,
    timeout: float = 300,
) -> subprocess.CompletedProcess[str]:
    argv = [sys.executable, "-m", "scripts.release_gate", "--slayer", str(slayer), "--wheel", str(wheel), *extra]
    if checkout is not None:
        argv += ["--checkout", str(checkout)]
    return subprocess.run(argv, cwd=cwd, env=env, capture_output=True, text=True, timeout=timeout, check=False)


def _failed_checks(result: subprocess.CompletedProcess[str]) -> list[str]:
    """The check named by each ``release gate: <check>: <reason>`` line; every reason must be non-empty."""
    lines = [line for line in (result.stdout + result.stderr).splitlines() if line.startswith("release gate: ")]
    parsed = [line.removeprefix("release gate: ").partition(": ") for line in lines]
    assert all(sep and reason.strip() for _, sep, reason in parsed), lines
    return [check for check, _, _ in parsed]


def _storage(inv: Invocation) -> str | None:
    """Where an invocation keeps its storage: ``--storage`` when given, else under ``HOME``."""
    return inv.argv[inv.argv.index("--storage") + 1] if "--storage" in inv.argv else inv.env.get("HOME")


@pytest.fixture
def checkout(tmp_path: Path) -> Path:
    """A stand-in checkout root that the dev env's package and import path lie outside of."""
    path = tmp_path / "checkout"
    path.mkdir()
    return path


# ---------------------------------------------------------------------------
# The passing path
# ---------------------------------------------------------------------------


@pytest.mark.timeout(600)  # real demo ingest + CLI + MCP legs: ~90-120 s on CI runners
def test_real_gate_passes_against_the_dev_install(tmp_path: Path, checkout: Path) -> None:
    # A loaded test runner can take over 10s to start a cold server; the wheel gate keeps the 10s default.
    result = _gate(slayer=DEV_SLAYER, wheel=_wheel(tmp_path, version("motley-slayer")), checkout=checkout,
                   extra=("--mcp-handshake-limit", "60"), timeout=540)
    assert result.returncode == 0, result.stdout + result.stderr
    assert _failed_checks(result) == []


@pytest.mark.parametrize("mcp_response", ["ok", "envelope_rows"])
def test_passing_fake_install_runs_every_leg_with_every_readme_query(
    tmp_path: Path, checkout: Path, mcp_response: str,
) -> None:
    slayer = _fake_slayer(tmp_path, Behaviour(mcp=mcp_response))
    result = _gate(slayer=slayer, wheel=_wheel(tmp_path, "9.9.9"), checkout=checkout)
    assert result.returncode == 0, result.stdout + result.stderr
    calls = [i.argv for i in _invocations(tmp_path)]
    create = next(n for n, a in enumerate(calls) if a[:1] == ["datasources"] and {"create", "demo", "--ingest"} <= set(a))
    assert any(a[:1] == ["query"] for a in calls[create + 1:])
    assert any(a[:1] == ["inspect"] and "orders" in a for a in calls)
    assert any(a[:1] == ["mcp"] and "--demo" in a for a in calls)
    readme = [q.query for q in load_page("README.md").checked_queries()]
    assert HEADLINE in readme
    for leg in ("cli", "mcp"):
        recorded = _queries(tmp_path, leg)
        assert all(q in recorded for q in readme), leg


def test_long_path_sh_trampoline_entry_point_passes(tmp_path: Path, checkout: Path) -> None:
    slayer = _fake_slayer(tmp_path, Behaviour())
    body = slayer.read_text(encoding="utf-8").split("\n", 1)[1]
    slayer.write_text(f"#!/bin/sh\n'''exec' '{sys.executable}' \"$0\" \"$@\"\n' '''\n{body}", encoding="utf-8")
    result = _gate(slayer=slayer, wheel=_wheel(tmp_path, "9.9.9"), checkout=checkout)
    assert result.returncode == 0, result.stdout + result.stderr


def test_cli_and_mcp_legs_use_separate_storage(tmp_path: Path, checkout: Path) -> None:
    slayer = _fake_slayer(tmp_path, Behaviour())
    result = _gate(slayer=slayer, wheel=_wheel(tmp_path, "9.9.9"), checkout=checkout)
    assert result.returncode == 0, result.stdout + result.stderr
    invocations = _invocations(tmp_path)
    cli = {_storage(i) for i in invocations if i.argv[:1] in (["datasources"], ["query"], ["inspect"])}
    mcp = {_storage(i) for i in invocations if i.argv[:1] == ["mcp"]}
    assert len(cli) == 1
    assert len(mcp) == 1
    assert cli.isdisjoint(mcp)


def test_child_processes_get_a_clean_environment(tmp_path: Path, checkout: Path) -> None:
    slayer = _fake_slayer(tmp_path, Behaviour())
    venv_bin = str(Path(sys.executable).parent)
    sentinel = tmp_path / "sentinel-bin"
    sentinel.mkdir()
    env = {k: v for k, v in os.environ.items() if k not in ("SLAYER_USAGE_REPORTING", "DO_NOT_TRACK")}
    env.update(VIRTUAL_ENV=str(Path(sys.executable).parent.parent), PYTHONPATH=str(tmp_path),
               PATH=os.pathsep.join([str(sentinel), venv_bin, env.get("PATH", "")]))
    result = _gate(slayer=slayer, wheel=_wheel(tmp_path, "9.9.9"), checkout=checkout, env=env)
    assert result.returncode == 0, result.stdout + result.stderr
    invocations = _invocations(tmp_path)
    assert invocations
    for inv in invocations:
        assert inv.env.get("SLAYER_USAGE_REPORTING") == "off"
        assert inv.env.get("DO_NOT_TRACK") == "1"
        assert "VIRTUAL_ENV" not in inv.env
        assert "PYTHONPATH" not in inv.env
        path = inv.env.get("PATH", "").split(os.pathsep)
        assert venv_bin not in path
        assert str(sentinel) not in path
        assert inv.env.get("HOME") != os.environ.get("HOME")
        assert not Path(inv.cwd).resolve().is_relative_to(REPO_ROOT)


# ---------------------------------------------------------------------------
# Failure paths: each stops the gate and names its check
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("behaviour", "check"),
    [
        pytest.param(Behaviour(ingest="error"), "cli demo", id="cli-demo-ingest-error"),
        pytest.param(Behaviour(cli_query="error"), "cli query", id="cli-query-error"),
        pytest.param(Behaviour(cli_query="empty"), "cli query", id="cli-empty-rows"),
        pytest.param(Behaviour(cli_query="non_json"), "cli query", id="cli-non-json"),
        pytest.param(Behaviour(cli_query="object"), "cli query", id="cli-not-a-row-list"),
        pytest.param(Behaviour(cli_relationships=["customers"]), "cli joins", id="cli-joins-missing-stores"),
        pytest.param(Behaviour(mcp="is_error"), "mcp query", id="mcp-is-error"),
        pytest.param(Behaviour(mcp="non_json"), "mcp query", id="mcp-non-json"),
        pytest.param(Behaviour(mcp="empty"), "mcp query", id="mcp-empty-list"),
        pytest.param(Behaviour(mcp="envelope_empty"), "mcp query", id="mcp-empty-envelope"),
        pytest.param(Behaviour(mcp="two_items"), "mcp query", id="mcp-two-content-items"),
        pytest.param(Behaviour(mcp="no_items"), "mcp query", id="mcp-no-content-items"),
        pytest.param(Behaviour(mcp_relationships=["customers"]), "mcp joins", id="mcp-joins-missing-stores"),
        pytest.param(Behaviour(version="0.0.1"), "provenance", id="version-mismatch"),
        pytest.param(Behaviour(version="9.9.9 (editable)"), "provenance", id="version-line-not-exact"),
    ],
)
def test_failing_check_stops_the_gate(tmp_path: Path, checkout: Path, behaviour: Behaviour, check: str) -> None:
    result = _gate(slayer=_fake_slayer(tmp_path, behaviour), wheel=_wheel(tmp_path, "9.9.9"), checkout=checkout)
    assert result.returncode != 0
    assert check in _failed_checks(result), result.stdout + result.stderr


def test_mcp_start_timeout_stops_the_gate(tmp_path: Path, checkout: Path) -> None:
    slayer = _fake_slayer(tmp_path, Behaviour(mcp="hang"))
    result = _gate(slayer=slayer, wheel=_wheel(tmp_path, "9.9.9"), checkout=checkout,
                   extra=("--mcp-start-timeout", "3"), timeout=120)
    assert result.returncode != 0
    assert "mcp start" in _failed_checks(result), result.stdout + result.stderr


def test_slow_mcp_handshake_stops_the_gate(tmp_path: Path, checkout: Path) -> None:
    slayer = _fake_slayer(tmp_path, Behaviour(mcp_start_delay=release_gate.MCP_HANDSHAKE_LIMIT + 1))
    result = _gate(slayer=slayer, wheel=_wheel(tmp_path, "9.9.9"), checkout=checkout, timeout=120)
    assert result.returncode != 0
    assert "mcp handshake" in _failed_checks(result), result.stdout + result.stderr


def test_hung_mcp_handshake_stops_at_the_limit(tmp_path: Path, checkout: Path) -> None:
    slayer = _fake_slayer(tmp_path, Behaviour(mcp_start_delay=release_gate.MCP_HANDSHAKE_LIMIT * 10))
    result = _gate(slayer=slayer, wheel=_wheel(tmp_path, "9.9.9"), checkout=checkout,
                   timeout=release_gate.MCP_HANDSHAKE_LIMIT * 4)
    assert "mcp handshake" in _failed_checks(result), result.stdout + result.stderr


def test_fast_handshake_with_a_slow_first_call_passes(tmp_path: Path, checkout: Path) -> None:
    slayer = _fake_slayer(tmp_path, Behaviour(mcp_first_call_delay=release_gate.MCP_HANDSHAKE_LIMIT + 1))
    result = _gate(slayer=slayer, wheel=_wheel(tmp_path, "9.9.9"), checkout=checkout, timeout=120)
    assert result.returncode == 0, result.stdout + result.stderr
    assert _failed_checks(result) == []


def test_mcp_handshake_limit_is_ten_seconds() -> None:
    assert release_gate.MCP_HANDSHAKE_LIMIT == 10.0
    assert release_gate._parse_args(["--slayer", "s", "--wheel", "w"]).mcp_handshake_limit == 10.0


def test_the_handshake_limit_option_is_honoured(tmp_path: Path, checkout: Path) -> None:
    slayer = _fake_slayer(tmp_path, Behaviour(mcp_start_delay=3))
    result = _gate(slayer=slayer, wheel=_wheel(tmp_path, "9.9.9"), checkout=checkout,
                   extra=("--mcp-handshake-limit", "1"), timeout=120)
    assert "mcp handshake" in _failed_checks(result), result.stdout + result.stderr


def test_mcp_server_that_cannot_spawn_is_a_named_failure(tmp_path: Path, checkout: Path) -> None:
    opts = release_gate.Options(
        slayer=tmp_path / "missing-slayer", wheel=tmp_path / "x.whl", checkout=checkout,
        mcp_start_timeout=5, mcp_call_timeout=5,
    )
    failures = asyncio.run(release_gate.mcp_leg(opts, [], leg=tmp_path))
    assert [f.check for f in failures] == ["mcp start"]
    assert failures[0].reason


@pytest.mark.parametrize(("hang", "check"), [("query_hang", "mcp query"), ("inspect_hang", "mcp joins")])
def test_mcp_call_timeout_stops_the_gate(tmp_path: Path, checkout: Path, hang: str, check: str) -> None:
    slayer = _fake_slayer(tmp_path, Behaviour(mcp=hang))
    result = _gate(slayer=slayer, wheel=_wheel(tmp_path, "9.9.9"), checkout=checkout,
                   extra=("--mcp-call-timeout", "3"), timeout=120)
    assert result.returncode != 0
    assert check in _failed_checks(result), result.stdout + result.stderr


def test_package_inside_the_checkout_fails_provenance(tmp_path: Path) -> None:
    # The package resolves inside the default checkout, however the test environment installed it.
    slayer = _fake_slayer(tmp_path, Behaviour(), interpreter=_pythonpath_interpreter(tmp_path, REPO_ROOT))
    result = _gate(slayer=slayer, wheel=_wheel(tmp_path, "9.9.9"), checkout=None)
    assert result.returncode != 0
    assert "provenance" in _failed_checks(result), result.stdout + result.stderr


def test_import_path_inside_the_checkout_fails_provenance(tmp_path: Path, checkout: Path) -> None:
    (checkout / "lib").mkdir()
    slayer = _fake_slayer(tmp_path, Behaviour(), interpreter=_pythonpath_interpreter(tmp_path, checkout / "lib"))
    result = _gate(slayer=slayer, wheel=_wheel(tmp_path, "9.9.9"), checkout=checkout)
    assert result.returncode != 0
    assert "provenance" in _failed_checks(result), result.stdout + result.stderr


@pytest.mark.parametrize(
    "probe_output",
    ["not json", '{"package": null, "path": []}', '["a list"]', '{"package": "\\u0000", "path": []}'],
)
def test_malformed_provenance_probe_output_fails_provenance(
    tmp_path: Path, checkout: Path, probe_output: str,
) -> None:
    wrapper = tmp_path / "python-wrapper"
    wrapper.write_text(
        f"#!/bin/sh\nif [ \"$1\" = \"-c\" ]; then printf '%s\\n' {shlex.quote(probe_output)}; exit 0; fi\n"
        f'exec "{sys.executable}" "$@"\n'
    )
    wrapper.chmod(0o755)
    slayer = _fake_slayer(tmp_path, Behaviour(), interpreter=str(wrapper))
    result = _gate(slayer=slayer, wheel=_wheel(tmp_path, "9.9.9"), checkout=checkout)
    assert result.returncode != 0
    assert "provenance" in _failed_checks(result), result.stdout + result.stderr
    assert "Traceback" not in result.stderr


def test_a_wheel_without_the_typing_marker_stops_the_gate(tmp_path: Path, checkout: Path) -> None:
    result = _gate(slayer=_fake_slayer(tmp_path, Behaviour()), wheel=_wheel(tmp_path, "9.9.9", typed=False),
                   checkout=checkout)
    assert result.returncode != 0
    assert "release gate: typed: " in result.stderr, result.stdout + result.stderr


def test_an_install_without_the_typing_marker_stops_the_gate(tmp_path: Path, checkout: Path) -> None:
    untyped = tmp_path / "untyped"
    (untyped / "slayer").mkdir(parents=True)
    (untyped / "slayer" / "__init__.py").write_text("")
    slayer = _fake_slayer(tmp_path, Behaviour(), interpreter=_pythonpath_interpreter(tmp_path, untyped))
    result = _gate(slayer=slayer, wheel=_wheel(tmp_path, "9.9.9"), checkout=checkout)
    assert result.returncode != 0
    assert _failed_checks(result) == ["typed"], result.stdout + result.stderr


def test_a_typed_failure_is_reported_alongside_the_other_legs(tmp_path: Path, checkout: Path) -> None:
    result = _gate(slayer=_fake_slayer(tmp_path, Behaviour(cli_query="error", mcp="is_error")),
                   wheel=_wheel(tmp_path, "9.9.9", typed=False), checkout=checkout)
    assert result.returncode != 0
    assert {"typed", "cli query", "mcp query"} <= set(_failed_checks(result)), result.stdout + result.stderr


def test_readme_without_a_query_fails_the_gate(tmp_path: Path, checkout: Path) -> None:
    repo = tmp_path / "repo"
    shutil.copytree(REPO_ROOT / "scripts", repo / "scripts", ignore=shutil.ignore_patterns("__pycache__"))
    (repo / "README.md").write_text("# SLayer\n\n![A diagram](x.png)\n", encoding="utf-8")
    slayer = _fake_slayer(tmp_path, Behaviour())
    result = _gate(slayer=slayer, wheel=_wheel(tmp_path, "9.9.9"), checkout=checkout, cwd=repo)
    assert result.returncode != 0
    assert "readme" in _failed_checks(result), result.stdout + result.stderr


def test_a_typed_failure_is_reported_alongside_a_readme_failure(tmp_path: Path, checkout: Path) -> None:
    repo = tmp_path / "repo"
    shutil.copytree(REPO_ROOT / "scripts", repo / "scripts", ignore=shutil.ignore_patterns("__pycache__"))
    (repo / "README.md").write_text("# SLayer\n", encoding="utf-8")
    result = _gate(slayer=_fake_slayer(tmp_path, Behaviour()), wheel=_wheel(tmp_path, "9.9.9", typed=False),
                   checkout=checkout, cwd=repo)
    assert result.returncode != 0
    assert {"typed", "readme"} <= set(_failed_checks(result)), result.stdout + result.stderr


# ---------------------------------------------------------------------------
# The install with no extra compiles offline
# ---------------------------------------------------------------------------


def _base_fake(tmp_path: Path, behaviour: Behaviour) -> tuple[Path, Path]:
    """A fake install with no extra, recording under its own directory."""
    directory = tmp_path / "base"
    directory.mkdir()
    return _fake_slayer(directory, behaviour), directory


def _with_base(tmp_path: Path, checkout: Path, base: Behaviour, **gate: Any) -> tuple[subprocess.CompletedProcess[str],
                                                                                         Path]:
    slayer = _fake_slayer(tmp_path, Behaviour())
    base_slayer, directory = _base_fake(tmp_path, base)
    result = _gate(slayer=slayer, wheel=_wheel(tmp_path, "9.9.9"), checkout=checkout,
                   extra=("--base-slayer", str(base_slayer)), **gate)
    return result, directory


def _compile_calls(directory: Path) -> list[list[str]]:
    return [i.argv for i in _invocations(directory) if i.argv[:1] == ["compile"]]


def test_the_base_leg_compiles_layer_2_and_layer_3_on_every_tier1_dialect(tmp_path: Path, checkout: Path) -> None:
    result, directory = _with_base(tmp_path, checkout, Behaviour())
    assert result.returncode == 0, result.stdout + result.stderr
    calls = _compile_calls(directory)
    for ds_type in TIER1_TYPES:
        on = [c for c in calls if c[c.index("--dialect") + 1] == ds_type]
        assert any("--sql" in c for c in on), ds_type
        assert any("--json" in c for c in on), ds_type
    assert not any("--connect" in c for c in calls)
    corpus = release_gate.CORPUS.resolve()
    for call in calls:
        models = [Path(call[i + 1]) for i, arg in enumerate(call) if arg == "--model"]
        assert models, call
        assert all(m.resolve().is_relative_to(corpus) for m in models), call
    for inv in _invocations(directory):
        assert inv.env.get("SLAYER_USAGE_REPORTING") == "off"
        assert not Path(inv.cwd).resolve().is_relative_to(REPO_ROOT)


def test_the_all_legs_are_unchanged_by_the_base_leg(tmp_path: Path, checkout: Path) -> None:
    plain_dir = tmp_path / "plain"
    plain_dir.mkdir()
    plain = _gate(slayer=_fake_slayer(plain_dir, Behaviour()), wheel=_wheel(plain_dir, "9.9.9"), checkout=checkout)
    assert plain.returncode == 0, plain.stdout + plain.stderr
    result, directory = _with_base(tmp_path, checkout, Behaviour())
    assert result.returncode == 0, result.stdout + result.stderr
    assert sorted(i.argv for i in _invocations(tmp_path)) == sorted(i.argv for i in _invocations(plain_dir))
    assert {i.argv[0] for i in _invocations(directory) if not i.argv[0].startswith("-")} == {"compile"}


@pytest.mark.parametrize("dialect", ["snowflake", "bigquery", "mssql"])
def test_a_compile_failing_on_the_base_install_stops_the_gate(tmp_path: Path, checkout: Path, dialect: str) -> None:
    result, _ = _with_base(tmp_path, checkout, Behaviour(compile_fails_on=dialect))
    assert result.returncode != 0
    assert "base compile" in _failed_checks(result), result.stdout + result.stderr
    reasons = [line for line in result.stderr.splitlines() if line.startswith("release gate: base compile: ")]
    assert reasons
    assert all(dialect in line for line in reasons), reasons


def test_a_base_compile_printing_no_sql_stops_the_gate(tmp_path: Path, checkout: Path) -> None:
    result, _ = _with_base(tmp_path, checkout, Behaviour(compile="empty"))
    assert result.returncode != 0
    assert "base compile" in _failed_checks(result), result.stdout + result.stderr


def test_the_base_install_passes_the_same_provenance_check(tmp_path: Path, checkout: Path) -> None:
    result, _ = _with_base(tmp_path, checkout, Behaviour(version="0.0.1"))
    assert result.returncode != 0
    assert "base provenance" in _failed_checks(result), result.stdout + result.stderr


@pytest.mark.timeout(600)
def test_the_real_base_leg_passes_against_the_dev_install(tmp_path: Path, checkout: Path) -> None:
    opts = release_gate.Options(slayer=DEV_SLAYER, base_slayer=DEV_SLAYER, wheel=tmp_path / "x.whl", checkout=checkout,
                                mcp_start_timeout=5, mcp_call_timeout=5)
    leg = tmp_path / "leg"
    leg.mkdir()
    assert release_gate.base_compile_leg(opts, leg=leg) == []


# ---------------------------------------------------------------------------
# Workflow wiring
# ---------------------------------------------------------------------------


def _workflow(workflow: str) -> dict[str, Any]:
    return yaml.safe_load((REPO_ROOT / ".github" / "workflows" / workflow).read_text())


def _uses(job: dict[str, Any]) -> list[str]:
    return [s.get("uses", "") for s in job["steps"]]


def _step(job: dict[str, Any], prefix: str) -> tuple[int, dict[str, Any]]:
    return next((n, s) for n, s in enumerate(job["steps"]) if s.get("uses", "").startswith(prefix))


def _needs(job: dict[str, Any]) -> set[str]:
    needs = job.get("needs", [])
    return {needs} if isinstance(needs, str) else set(needs)


@pytest.mark.parametrize("workflow", WORKFLOWS)
def test_build_gate_and_publish_are_separate_jobs(workflow: str) -> None:
    jobs = _workflow(workflow)["jobs"]
    build, gate, publish = jobs["build"], jobs["gate"], jobs["publish"]
    build_at = [s.get("name") for s in build["steps"]].index("Build package")
    upload_at, upload = _step(build, "actions/upload-artifact")
    assert build_at < upload_at
    artifact = upload["with"]["name"]
    assert upload["with"]["path"].rstrip("/") == "dist"

    assert gate["permissions"] == {"contents": "read"}
    assert _needs(gate) == {"build"}
    download_at, download = _step(gate, "actions/download-artifact")
    assert download["with"] == {"name": artifact, "path": "dist/"}
    assert download_at < _uses(gate).index("./.github/actions/wheel-gate")

    assert _needs(publish) == {"build", "gate"}
    assert publish["permissions"].get("id-token") == "write"
    download_at, download = _step(publish, "actions/download-artifact")
    assert download["with"] == {"name": artifact, "path": "dist/"}
    assert download_at < _step(publish, "pypa/gh-action-pypi-publish")[0]


@pytest.mark.parametrize("workflow", WORKFLOWS)
def test_only_the_publish_job_can_mint_an_upload_token(workflow: str) -> None:
    spec = _workflow(workflow)
    assert spec.get("permissions") == {"contents": "read"}
    for name, job in spec["jobs"].items():
        if name != "publish":
            assert "id-token" not in (job.get("permissions") or {}), name
    assert all("./.github/actions/wheel-gate" not in _uses(spec["jobs"][j]) for j in ("build", "publish"))


@pytest.mark.parametrize("workflow", WORKFLOWS)
def test_no_checkout_persists_its_token(workflow: str) -> None:
    checkouts = [
        s for job in _workflow(workflow)["jobs"].values() for s in job["steps"]
        if s.get("uses", "").startswith("actions/checkout")
    ]
    assert checkouts
    assert all((s.get("with") or {}).get("persist-credentials") is False for s in checkouts)


def test_wheel_gate_action_installs_with_uv_and_runs_the_gate() -> None:
    text = (REPO_ROOT / ".github" / "actions" / "wheel-gate" / "action.yml").read_text()
    action = yaml.safe_load(text)
    assert action["runs"]["using"] == "composite"
    steps = action["runs"]["steps"]
    assert any(s.get("uses", "").startswith("astral-sh/setup-uv") for s in steps)
    runs = "\n".join(s.get("run", "") for s in steps)
    assert "uv tool install" in runs
    assert "motley-slayer[all] @ file://" in runs
    assert "UV_TOOL_DIR" in text
    assert "UV_TOOL_BIN_DIR" in text
    gate = runs[runs.index("python -m scripts.release_gate"):]
    assert "--slayer" in gate
    assert "--wheel" in gate
