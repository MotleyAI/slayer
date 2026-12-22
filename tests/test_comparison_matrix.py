"""examples/comparisons/matrix.json (the website's feature matrix) matches matrix.yaml and probes.yaml."""

import datetime as dt
import importlib.util
import io
import json
import subprocess
import sys
import tomllib
from pathlib import Path

import pytest
import yaml
from pydantic import ValidationError

ROOT = Path(__file__).resolve().parent.parent
COMPARISONS = ROOT / "examples" / "comparisons"
SCRIPT = COMPARISONS / "export_matrix.py"
V2_RUNNER = COMPARISONS / "metricflow_v2" / "run_metricflow_v2.py"
TOOL_KEYS = ["slayer", "malloy", "cube", "metricflow", "metricflow_v2"]
NEW_ROWS = {"Q28": "Query semantics", "Q29": "Query semantics", "Q30": "Query semantics",
            "Q31": "Query semantics", "C30": "Beyond query semantics"}
# Rows no runnable MetricFlow v2 check can cover; each entry needs a reason comment.
NO_V2_PROBE: frozenset = frozenset({
    "Q31",  # no ontologies to query
    "C1",  # rendering: a UI concern
    "C2",  # pre-aggregation: not in open source
    "C4",  # other warehouses: only DuckDB runs here
    "C5",  # authoring workflow, not a query
    "C6",  # document indexes: dbt platform only
    "C10",  # BI endpoint: dbt platform only
    "C13",  # UI components
    "C16",  # cross-database: one DuckDB file
    "C23",  # no interchange export
    "C24",  # MCP: dbt platform only
    "C25",  # no agent memory
    "C26",  # search: a CLI command, not a query
    "C27",  # no ingestion
    "C28",  # no model-editing API
    "C30",  # no telemetry export
    "C31",  # evals need an LLM run (checked once, see README)
})


def _load(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


export_matrix = _load("export_matrix", SCRIPT)
run_slayer = _load("run_slayer", ROOT / "examples" / "comparisons" / "slayer" / "run_slayer.py")


@pytest.fixture(scope="module")
def run_metricflow_v2():
    return _load("run_metricflow_v2", V2_RUNNER)


@pytest.fixture(scope="module")
def run_cube():
    return _load("run_cube", COMPARISONS / "cube" / "run_cube.py")


def _matrix() -> dict:
    return yaml.safe_load(export_matrix.MATRIX.read_text())


def _probes() -> list:
    return yaml.safe_load(export_matrix.PROBES.read_text())["probes"]


def test_matrix_json_is_up_to_date():
    result = subprocess.run([sys.executable, str(SCRIPT), "--check"], capture_output=True, text=True)
    assert result.returncode == 0, result.stdout + result.stderr


@pytest.mark.parametrize("url", ["https://example.com/a?b=1&c=2", "http://x.org", "/docs/page", "#q4"])
def test_inline_links_safe_urls(url):
    out = export_matrix.inline(f"see [this]({url})")
    assert out.startswith('see <a href="')
    assert out.endswith('">this</a>')


@pytest.mark.parametrize("url", ["javascript:alert(1)", "data:text/html,x", "JavaScript:alert(1)", "vbscript:x"])
def test_inline_links_unsafe_urls_stay_text(url):
    out = export_matrix.inline(f"see [this]({url})")
    assert "<a" not in out
    assert out == f"see [this]({url})"


def test_list_columns_row_has_probes_on_every_engine():
    matrix = yaml.safe_load(export_matrix.MATRIX.read_text())
    rows = matrix if isinstance(matrix, list) else matrix["rows"]
    (row,) = [r for r in rows if r["id"] == "Q27"]
    assert row["group"] == "Query semantics"
    assert all(tool in row for tool, _ in export_matrix.TOOLS)
    probes = [p for p in yaml.safe_load(export_matrix.PROBES.read_text())["probes"] if p["row"] == "Q27"]
    assert len(probes) >= 5
    for probe in probes:
        assert all(engine in probe for engine in export_matrix.ENGINES), probe["id"]
    assert "tags" in (ROOT / "examples" / "comparisons" / "dataset.sql").read_text()


@pytest.mark.parametrize(("version", "ref"), [("1.8.5", "1.x"), ("2.0.0.dev0", "main"), ("2.1.0", "main")])
def test_probe_ref_follows_package_version(version, ref):
    assert export_matrix.probe_ref(version) == ref


def test_matrix_json_links_point_at_the_release_line():
    version = tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]["version"]
    repo = "https://github.com/MotleyAI/slayer"
    ref = export_matrix.probe_ref(version)
    data = json.loads(export_matrix.OUT.read_text())
    assert data["source"] == f"{repo}/tree/{ref}/examples/comparisons"
    urls = [p["url"] for r in data["rows"] for p in r["probes"]]
    assert urls
    assert all(u.startswith(f"{repo}/blob/{ref}/examples/comparisons/probes.yaml#L") for u in urls)


def test_probe_on_unknown_row_is_rejected(tmp_path, monkeypatch: pytest.MonkeyPatch):
    probes = tmp_path / "probes.yaml"
    probes.write_text("probes:\n  - id: x1\n    row: Q999\n    slayer: {}\n")
    monkeypatch.setattr(export_matrix, "PROBES", probes)
    with pytest.raises(SystemExit, match="row Q999 is not in matrix.yaml"):
        export_matrix.load_probes({"Q1"})


@pytest.mark.parametrize(
    "block",
    [
        {"osi_roundtrip": {}, "expect": {"same_datasets": True, "contains": ["## extension_only"]}},
        {"osi_roundtrip": {}, "expect": {"same_datasets": True, "warning": "w"}},
        {"osi_roundtrip": {}, "query": {"population": "orders"}, "expect": {"same_datasets": True}},
        {"query": {"population": "orders"}, "expect": {"same_datasets": True}},
    ],
)
def test_same_datasets_rejects_checks_it_would_skip(block):
    with pytest.raises(ValidationError, match="same_datasets"):
        run_slayer.SlayerBlock.model_validate(block)


_QUERY = {"population": "orders"}


@pytest.mark.parametrize("check", [{"contains": ["x"]}, {"lacks": ["x"]}])
@pytest.mark.parametrize(
    "source",
    [
        {"osi_roundtrip": {}, "query": _QUERY},
        {"query": _QUERY},
        {"run_by_name": "saved"},
        {"steps": [{"tool": "query", "args": {"format": "json"}}]},
    ],
)
def test_output_checks_reject_query_rows_they_would_skip(source, check):
    with pytest.raises(ValidationError, match="not query rows"):
        run_slayer.SlayerBlock.model_validate({**source, "expect": check})


@pytest.mark.parametrize("other", [{"error": "E"}, {"warning": "w"}, {"known_bug": "b"}, {"buggy_row_count": 1}])
def test_output_checks_take_no_other_expectation(other):
    with pytest.raises(ValidationError, match=": no other expectation"):
        run_slayer.SlayerBlock.model_validate(
            {"steps": [{"tool": "inspect", "args": {}}], "expect": {"contains": ["x"], **other}}
        )


@pytest.mark.parametrize(
    ("expect", "match"),
    [
        ({"error": "E", "warning": "w"}, "error: no other expectation"),
        ({"error": "E", "known_bug": "b"}, "error: no other expectation"),
        ({"buggy_rows": [[1]]}, "need known_bug"),
        ({"buggy_error": "E"}, "need known_bug"),
        ({"buggy_row_count": 0}, "need known_bug"),
        ({"known_bug": "b", "warning": "w"}, "known_bug ignores warning"),
        ({"known_bug": "b"}, "known_bug needs"),
        ({"known_bug": "b", "buggy_error": ""}, "known_bug needs"),
        ({"known_bug": "b", "buggy_error": "E", "buggy_rows": [[1]]}, "buggy_error excludes"),
        ({"known_bug": "b", "buggy_error": "E", "buggy_row_count": 0}, "buggy_error excludes"),
    ],
)
def test_expectations_that_would_be_skipped_are_rejected(expect, match):
    with pytest.raises(ValidationError, match=match):
        run_slayer.SlayerBlock.model_validate({"query": _QUERY, "expect": expect})


@pytest.mark.parametrize(
    "expect",
    [
        {"error": "E"},
        {"warning": "w"},
        {"known_bug": "b", "buggy_rows": [[1]], "buggy_row_count": 1},
        {"known_bug": "b", "buggy_error": "E"},
    ],
)
def test_expectations_that_all_run_are_accepted(expect):
    run_slayer.SlayerBlock.model_validate({"query": _QUERY, "expect": expect})


@pytest.mark.parametrize(
    "source", [{"osi_roundtrip": {}, "query": _QUERY}, {"steps": [{"tool": "query", "args": {"format": "json"}}]}]
)
def test_a_policy_on_a_source_that_ignores_it_is_rejected(source):
    with pytest.raises(ValidationError, match="options.policy applies only"):
        run_slayer.SlayerBlock.model_validate({**source, "options": {"policy": "north"}})


@pytest.mark.parametrize("source", [{"query": _QUERY}, {"run_by_name": "saved"}])
def test_a_policy_on_a_query_or_saved_query_is_accepted(source):
    run_slayer.SlayerBlock.model_validate({**source, "options": {"policy": "north"}})


@pytest.mark.parametrize(
    "source",
    [
        {"osi_roundtrip": {}},
        {"steps": [{"tool": "inspect", "args": {}}]},
        {"steps": [{"tool": "query", "args": {"dry_run": True}}]},
        {"steps": [{"tool": "query", "args": {"format": "json", "explain": True}}]},
        {"steps": [{"tool": "query", "args": {"format": "json", "show_sql": True}}]},
        {"steps": [{"tool": "query", "args": {}}]},
    ],
)
def test_output_checks_on_a_report_or_tool_output_are_accepted(source):
    run_slayer.SlayerBlock.model_validate({**source, "expect": {"contains": ["x"], "lacks": ["y"]}})


def test_same_datasets_alone_on_a_roundtrip_is_accepted():
    run_slayer.SlayerBlock.model_validate({"osi_roundtrip": {}, "expect": {"same_datasets": True}})


@pytest.mark.parametrize("extra", [{"sql": "SELECT 1"}, {"query": _QUERY, "otel": True}])
def test_a_roundtrip_rejects_sources_it_would_skip(extra):
    with pytest.raises(ValidationError, match="osi_roundtrip combines only with query"):
        run_slayer.SlayerBlock.model_validate({"osi_roundtrip": {}, **extra})


# ------------------------------------------------------------------ cell normalisation (Cube runner)


@pytest.mark.parametrize(
    ("a", "b", "equal"),
    [
        ("2025-03-01 09:14:59.120", dt.datetime(2025, 3, 1, 9, 14, 59, 120000), True),
        ("2025-03-01T09:14:59.000Z", dt.datetime(2025, 3, 1, 9, 14, 59), True),
        ("2025-03-01T09:14:59.1", "2025-03-01T09:14:59.2", False),
        ("2025-03-01T09:14:59.5", dt.datetime(2025, 3, 1, 9, 14, 59), False),
    ],
)
def test_cube_timestamps_keep_significant_fractional_seconds(run_cube, a, b, equal):
    assert run_cube.cell_eq(a, b, 1e-6) is equal


# ------------------------------------------------------------------ MetricFlow v2 EXPLAIN responses


def _compile_with(module, monkeypatch: pytest.MonkeyPatch, payload: dict, sql: str) -> str:
    monkeypatch.setattr(module.urllib.request, "urlopen", lambda *_, **__: io.BytesIO(json.dumps(payload).encode()))
    server = object.__new__(module.Server)
    server.url = "http://127.0.0.1:1"
    return server.compile(sql)


def test_v2_explain_needs_the_explain_flag(run_metricflow_v2, monkeypatch: pytest.MonkeyPatch):
    with pytest.raises(run_metricflow_v2.CompileError, match="explain=true"):
        _compile_with(run_metricflow_v2, monkeypatch, {"sql": "SELECT 1"}, "EXPLAIN SELECT AGG(revenue) FROM orders")


def test_v2_explain_with_the_flag_returns_the_sql(run_metricflow_v2, monkeypatch: pytest.MonkeyPatch):
    payload = {"sql": "SELECT 1", "explain": True}
    assert _compile_with(run_metricflow_v2, monkeypatch, payload, " explain SELECT AGG(revenue) FROM orders") == "SELECT 1"


def test_v2_select_needs_no_explain_flag(run_metricflow_v2, monkeypatch: pytest.MonkeyPatch):
    assert _compile_with(run_metricflow_v2, monkeypatch, {"sql": "SELECT 1"}, _SQL) == "SELECT 1"


# ------------------------------------------------------------------ five tools


def test_tools_are_the_five_engines_in_column_order():
    assert [key for key, _ in export_matrix.TOOLS] == TOOL_KEYS
    assert list(export_matrix.ENGINES) == TOOL_KEYS
    assert [t["key"] for t in _matrix()["tools"]] == TOOL_KEYS


def test_matrix_json_tools_carry_their_metadata():
    tools = json.loads(export_matrix.OUT.read_text())["tools"]
    assert [t["key"] for t in tools] == TOOL_KEYS
    assert all(set(t) == {"key", "label", "version", "prerelease"} for t in tools)
    by_key = {t["key"]: t for t in tools}
    assert by_key["metricflow"]["label"] == "MetricFlow v1"
    assert by_key["metricflow_v2"]["label"] == "MetricFlow v2"
    assert [k for k, t in by_key.items() if t["prerelease"] is True] == ["metricflow_v2"]
    assert all(t["prerelease"] is False for k, t in by_key.items() if k != "metricflow_v2")
    assert tools == _matrix()["tools"]


def test_every_row_has_a_cell_for_every_tool():
    matrix = _matrix()
    for row in matrix["rows"]:
        assert all(key in row for key in TOOL_KEYS), row["id"]
    for row in json.loads(export_matrix.OUT.read_text())["rows"]:
        assert list(row["cells"]) == TOOL_KEYS, row["id"]


def _pins() -> dict:
    def pkg(name: str, dep: str) -> str:
        return json.loads((COMPARISONS / name / "package.json").read_text())["dependencies"][dep]

    def req(name: str, dep: str) -> str:
        lines = (COMPARISONS / name / "requirements.txt").read_text().splitlines()
        (pin,) = [line.split("==")[1].strip() for line in lines if line.split("==")[0].strip() == dep]
        return pin

    return {
        "slayer": tomllib.loads((ROOT / "pyproject.toml").read_text())["project"]["version"],
        "malloy": pkg("malloy", "@malloydata/malloy"),
        "cube": pkg("cube", "@cubejs-backend/server"),
        "metricflow": req("metricflow", "metricflow"),
        "metricflow_v2": req("metricflow_v2", "metricflow-sql"),
    }


def test_tool_versions_equal_the_runner_pins():
    assert {t["key"]: t["version"] for t in _matrix()["tools"]} == _pins()


# ------------------------------------------------------------------ rows


def test_new_rows_exist_with_group_origin_and_slayer_probes():
    rows = {r["id"]: r for r in _matrix()["rows"]}
    for row_id, group in NEW_ROWS.items():
        assert rows[row_id]["group"] == group
        assert rows[row_id]["origin"] == "SLayer"
        assert any(p["row"] == row_id and "slayer" in p for p in _probes()), row_id
    if "C31" in rows:
        assert rows["C31"]["origin"] == "MetricFlow v2"
    assert len(rows) == 61 + ("C31" in rows)
    assert "MetricFlow v2" in export_matrix.ORIGINS


def test_origins_are_the_probe_engine_names():
    assert export_matrix.ORIGINS == set(export_matrix.ENGINES.values()) | {"all"}
    assert {r["origin"] for r in _matrix()["rows"]} <= export_matrix.ORIGINS
    assert "MetricFlow" not in export_matrix.ORIGINS


def test_rows_without_a_v2_probe_are_the_listed_ones():
    covered = {p["row"] for p in _probes() if "metricflow_v2" in p}
    assert {r["id"] for r in _matrix()["rows"]} - covered == NO_V2_PROBE


def test_every_v2_block_in_probes_validates(run_metricflow_v2):
    row_ids = {r["id"] for r in _matrix()["rows"]}
    blocks = [p for p in _probes() if "metricflow_v2" in p]
    assert blocks
    for probe in blocks:
        assert probe["row"] in row_ids, probe["id"]
        run_metricflow_v2.MfBlock.model_validate(probe["metricflow_v2"])


# ------------------------------------------------------------------ exporter checks on a temp matrix


def _cell(text: str = "x") -> dict:
    return {"verdict": "yes", "text": text}


def _row(row_id: str, **cells: dict) -> dict:
    return {"id": row_id, "group": "Query semantics", "name": row_id, "intent": "i", "origin": "SLayer",
            "comment": "c", **{key: cells.get(key, _cell()) for key in TOOL_KEYS}}


def _write_matrix(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, rows: list, probes: list) -> None:
    matrix = {
        "tools": [{"key": key, "label": key, "version": "1", "prerelease": key == "metricflow_v2"}
                  for key in TOOL_KEYS],
        "groups": [{"name": "Query semantics", "note": "n"}],
        "rows": rows,
    }
    (tmp_path / "matrix.yaml").write_text(yaml.safe_dump(matrix, sort_keys=False))
    lines = ["probes:" if probes else "probes: []"]
    for probe_id, row_id, engines in probes:
        lines += [f"  - id: {probe_id}", f"    row: {row_id}", f"    title: {probe_id}"]
        lines += [f"    {engine}: {{}}" for engine in engines]
    (tmp_path / "probes.yaml").write_text("\n".join(lines) + "\n")
    monkeypatch.setattr(export_matrix, "MATRIX", tmp_path / "matrix.yaml")
    monkeypatch.setattr(export_matrix, "PROBES", tmp_path / "probes.yaml")


def test_a_row_missing_a_tool_is_rejected(tmp_path, monkeypatch: pytest.MonkeyPatch):
    row = _row("Q1")
    del row["metricflow_v2"]
    _write_matrix(tmp_path, monkeypatch, [row], [])
    with pytest.raises(SystemExit, match=r"Q1\.metricflow_v2\b"):
        export_matrix.export()


@pytest.mark.parametrize("field", ["how", "text", "caveat"])
@pytest.mark.parametrize("word", ["verified", "Verified", "VERIFIED"])
def test_verified_without_a_probe_is_rejected(tmp_path, monkeypatch: pytest.MonkeyPatch, field, word):
    cube = {"verdict": "partial", field: f"Works ({word})."}
    _write_matrix(tmp_path, monkeypatch, [_row("Q1", cube=cube), _row("Q2")],
                  [("p1", "Q1", ["slayer", "malloy"]), ("p2", "Q2", ["cube"])])
    with pytest.raises(SystemExit, match=r"(?i)Q1\.cube:.*verified"):
        export_matrix.export()


@pytest.mark.parametrize("tool", TOOL_KEYS)
def test_verified_with_a_probe_on_its_row_is_accepted(tmp_path, monkeypatch: pytest.MonkeyPatch, tool):
    _write_matrix(tmp_path, monkeypatch, [_row("Q1", **{tool: _cell("Verified.")})], [("p1", "Q1", [tool])])
    data = json.loads(export_matrix.export())
    assert [t["key"] for t in data["tools"]] == TOOL_KEYS


# ------------------------------------------------------------------ metricflow_v2 block validation

_SQL = "SELECT AGG(revenue) FROM orders"


@pytest.mark.parametrize(
    "block",
    [
        {"sql": _SQL},
        {"sql": _SQL, "model_declared": True},
        {"sql": _SQL, "keys": ["city"], "values": ["rev"], "note": "n"},
        {"sql": _SQL, "expect": "match"},
        {"sql": _SQL, "expect": {"error": "E"}},
        {"sql": _SQL, "expect": {"known_bug": "b", "buggy_rows": [[1]], "buggy_row_count": 1}},
        {"sql": _SQL, "expect": {"known_bug": "b", "buggy_row_count": 0}},
        {"sql": _SQL, "expect": {"known_bug": "b", "buggy_error": "E"}},
    ],
)
def test_v2_blocks_that_run_are_accepted(run_metricflow_v2, block):
    run_metricflow_v2.MfBlock.model_validate(block)


@pytest.mark.parametrize(
    ("block", "match"),
    [
        ({}, "sql"),
        ({"model_declared": True}, "sql"),
        ({"sql": _SQL, "query": {"metrics": ["revenue"]}}, "query"),
        ({"sql": _SQL, "expect": "nomatch"}, "expect"),
        ({"sql": _SQL, "expect": {"warning": "w"}}, "warning"),
    ],
)
def test_v2_blocks_with_unknown_or_missing_keys_are_rejected(run_metricflow_v2, block, match):
    with pytest.raises(ValidationError, match=match):
        run_metricflow_v2.MfBlock.model_validate(block)


@pytest.mark.parametrize(
    ("expect", "match"),
    [
        ({"error": "E", "known_bug": "b"}, "error: no other expectation"),
        ({"error": "E", "buggy_rows": [[1]]}, "error: no other expectation"),
        ({"error": "E", "buggy_error": "E2"}, "error: no other expectation"),
        ({"buggy_rows": [[1]]}, "need known_bug"),
        ({"buggy_row_count": 0}, "need known_bug"),
        ({"buggy_error": "E"}, "need known_bug"),
        ({"known_bug": "b"}, "known_bug needs"),
        ({"known_bug": "b", "buggy_error": ""}, "known_bug needs"),
        ({"known_bug": "b", "buggy_error": "E", "buggy_rows": [[1]]}, "buggy_error excludes"),
        ({"known_bug": "b", "buggy_error": "E", "buggy_row_count": 0}, "buggy_error excludes"),
    ],
)
def test_v2_expectations_that_would_be_skipped_are_rejected(run_metricflow_v2, expect, match):
    with pytest.raises(ValidationError, match=match):
        run_metricflow_v2.MfBlock.model_validate({"sql": _SQL, "expect": expect})
