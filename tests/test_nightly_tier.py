"""The ``nightly`` tier: the SQLite half of every SQLite/DuckDB pair, the named groups, and what stays on PRs."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tomllib
from pathlib import Path

import pytest

from tests._nightly_tier import OSSIE_PR_MODULES

_REPO_ROOT = Path(__file__).resolve().parents[1]
_INI = "[pytest]\nasyncio_default_fixture_loop_scope = function\nmarkers =\n    nightly: the nightly tier\n"

_PAIRS = '''
import pytest


@pytest.mark.parametrize("backend", ["sqlite", "duckdb"])
def test_direct(backend):
    pass


@pytest.mark.parametrize("dialect", ["duckdb", "sqlite"])
@pytest.mark.parametrize("n", [1, 2])
def test_two_params(dialect, n):
    pass


@pytest.fixture(params=["sqlite", "duckdb"])
def engine(request):
    return request.param


def test_fixture_param(engine):
    pass


@pytest.fixture
def db(request):
    return request.param


@pytest.mark.parametrize("db", ["sqlite", "duckdb"], indirect=True)
def test_indirect(db):
    pass


@pytest.mark.parametrize("store", [pytest.param("a", id="sqlite"), pytest.param("b", id="duckdb")])
def test_explicit_ids(store):
    pass


@pytest.mark.parametrize("backend", ["sqlite", "duckdb"])
class TestClassLevel:
    def test_one(self, backend):
        pass


@pytest.mark.parametrize("backend", ["sqlite", "postgres"])
def test_no_duckdb_sibling(backend):
    pass


def test_sqlite_named():
    pass


def test_duckdb_named():
    pass


@pytest.mark.parametrize("backend", ["sqlite_store", "duckdb_store"])
def test_token_is_whole(backend):
    pass


@pytest.mark.parametrize(("backend", "case"), [("sqlite", "a"), ("duckdb", "b")])
def test_lookalike(backend, case):
    pass
'''

_PAIRED = {
    "test_pairs.py::test_direct[sqlite]",
    "test_pairs.py::test_two_params[1-sqlite]",
    "test_pairs.py::test_two_params[2-sqlite]",
    "test_pairs.py::test_fixture_param[sqlite]",
    "test_pairs.py::test_indirect[sqlite]",
    "test_pairs.py::test_explicit_ids[sqlite]",
    "test_pairs.py::TestClassLevel::test_one[sqlite]",
}

_OUTCOMES = '''
import pytest


@pytest.mark.parametrize("backend", [pytest.param("sqlite", marks=pytest.mark.xfail(strict=True, reason="x")), "duckdb"])
def test_xfail_twin(backend):
    assert backend != "sqlite"


@pytest.mark.parametrize("backend", [pytest.param("sqlite", marks=pytest.mark.skip(reason="s")), "duckdb"])
def test_skip_twin(backend):
    pass
'''

_TWIN = '''
import pytest


@pytest.mark.parametrize("backend", ["sqlite", "duckdb"])
def test_twin(backend):
    pass
'''


def _collected(pytester: pytest.Pytester, *args: str) -> set[str]:
    result = pytester.runpytest("-p", "tests._nightly_tier", "--collect-only", "-q", *args)
    return {line for line in result.outlines if "::" in line}


@pytest.fixture
def pairs(pytester: pytest.Pytester) -> pytest.Pytester:
    pytester.makeini(_INI)
    pytester.makepyfile(test_pairs=_PAIRS)
    return pytester


class TestSqliteTwins:
    def test_only_the_sqlite_half_of_a_pair_is_nightly(self, pairs: pytest.Pytester) -> None:
        assert _collected(pairs, "-m", "nightly") == _PAIRED

    def test_everything_else_stays_out_of_the_tier(self, pairs: pytest.Pytester) -> None:
        everything = _collected(pairs)
        assert _PAIRED <= everything
        assert _collected(pairs, "-m", "not nightly") == everything - _PAIRED

    def test_xfail_and_skip_marks_survive(self, pytester: pytest.Pytester) -> None:
        pytester.makeini(_INI)
        pytester.makepyfile(test_outcomes=_OUTCOMES)
        result = pytester.runpytest("-p", "tests._nightly_tier", "-m", "nightly", "-rA")
        result.assert_outcomes(xfailed=1, skipped=1, deselected=2)

    def test_the_ossie_pr_modules_are_never_marked(self, pytester: pytest.Pytester) -> None:
        pytester.makeini(_INI)
        for module in OSSIE_PR_MODULES:
            path = pytester.path / module
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(_TWIN)
        (pytester.path / "tests" / "test_elsewhere.py").write_text(_TWIN)
        twins = {f"{module}::test_twin[{backend}]" for module in OSSIE_PR_MODULES for backend in ("sqlite", "duckdb")}
        assert twins <= _collected(pytester)
        assert _collected(pytester, "-m", "nightly") == {"tests/test_elsewhere.py::test_twin[sqlite]"}


# --- the real suite ------------------------------------------------------------------------------------------------

_PROBE = '''
import json
import os


def pytest_collection_finish(session):
    marks = {item.nodeid: sorted({m.name for m in item.iter_markers()}) for item in session.items}
    with open(os.environ["NIGHTLY_PROBE_OUT"], "w", encoding="utf-8") as f:
        json.dump(marks, f)
'''

#: ``compatibility/ossie-compliance`` › "The gate runs on pull requests and on a nightly schedule": each PR clause → its tests
#: (``module`` or ``module::function``), and whether the clause executes on SQLite and DuckDB.
OSSIE_PR_CLAUSES: dict[str, tuple[list[str], bool]] = {
    "the Layer 1 construct table": (["tests/test_ossie_gate.py::test_layer1_construct"], True),
    "the wide-table cases": ([
        "tests/test_ossie_gate.py::test_wide_table_case_under_strict",
        "tests/test_ossie_gate.py::test_wide_table_row_case_under_the_default",
    ], True),
    "the query cases": (["tests/test_ossie_gate.py::test_query_case"], True),
    "the generated Layer 2 queries": (["tests/test_ossie_l2_differential.py::test_generated_query"], True),
    "Appendix A": (["tests/test_ossie_l2_appendix.py::test_example"], True),
    "the mixed-case column": ([
        "tests/test_ossie_gate.py::test_a_mixed_case_column_read_through_a_relationship",
        "tests/test_ossie_gate.py::test_a_mixed_case_column_on_its_own_root",
    ], True),
    "the corpus compiled in every Tier-1 dialect": (["tests/test_dev2243_corpus.py::test_every_metric_binds_and_compiles"], False),
    "the wide-table cases compiled in every Tier-1 dialect": ([
        "tests/test_ossie_gate_compile.py::test_every_wide_table_case_compiles_alike_on_every_dialect",
    ], False),
    "the completeness check": (["tests/test_dev2446_required_constructs.py"], False),
    "the compliance-page check": (["tests/test_dev2220_compliance_page.py"], False),
}

#: An ordinary SQLite/DuckDB pair: shows the tier is in effect, so the guards below are not vacuous.
_CONTROL = "tests/test_dev1865_typing_errors.py"
_WHOLE_GROUP_MODULES = (
    "tests/test_upgrade_corpus_v0_10_2.py", "tests/test_hang_watchdog.py", "tests/test_release_gate.py",
    "tests/test_evals_agents.py",
)
_V0_10_2_PARAM_MODULES = (
    "tests/test_law_load_never_writes.py",
    "tests/test_ossie_vocabulary_stored_migration.py",
    "tests/test_dev2277_stored_migration.py",
)
_RELEASED_CORPUS = "tests/test_dev2119_stored_upgrade.py::TestReleasedCorpus"


def _target_modules() -> list[str]:
    targets = [t.split("::")[0] for tests, _ in OSSIE_PR_CLAUSES.values() for t in tests]
    return sorted({*targets, _CONTROL, *_WHOLE_GROUP_MODULES, *_V0_10_2_PARAM_MODULES, _RELEASED_CORPUS.split("::")[0]})


@pytest.fixture(scope="module")
def marks(tmp_path_factory: pytest.TempPathFactory) -> dict[str, list[str]]:
    """Every collected item of the target modules → its marker names, as the real conftest leaves them."""
    probe_dir = tmp_path_factory.mktemp("nightly_probe")
    (probe_dir / "nightly_probe.py").write_text(_PROBE)
    out = probe_dir / "marks.json"
    env = {**os.environ, "NIGHTLY_PROBE_OUT": str(out),
           "PYTHONPATH": os.pathsep.join([str(probe_dir), str(_REPO_ROOT), os.environ.get("PYTHONPATH", "")])}
    result = subprocess.run(
        [sys.executable, "-m", "pytest", "--collect-only", "-q", "-p", "no:cacheprovider", "-p", "nightly_probe",
         *_target_modules()],
        cwd=_REPO_ROOT, env=env, capture_output=True, text=True, timeout=300, check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    return json.loads(out.read_text(encoding="utf-8"))


def _matching(marks: dict[str, list[str]], target: str) -> list[str]:
    if "::" not in target:
        return [nodeid for nodeid in marks if nodeid.startswith(f"{target}::")]
    return [nodeid for nodeid in marks if nodeid.split("[")[0] == target]


def _tokens(nodeid: str) -> set[str]:
    params = nodeid.partition("[")[2].rstrip("]")
    return set(params.split("-")) if params else set()


def _on_prs(marks: dict[str, list[str]], nodeid: str) -> bool:
    return not {"nightly", "integration"} & set(marks[nodeid])


def test_the_marker_is_registered() -> None:
    config = tomllib.loads((_REPO_ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    markers = config["tool"]["pytest"]["ini_options"]["markers"]
    assert any(m.split(":")[0].strip() == "nightly" for m in markers)


def test_the_tier_is_in_effect(marks: dict[str, list[str]]) -> None:
    items = _matching(marks, _CONTROL)
    sqlite = [n for n in items if "sqlite" in _tokens(n)]
    duckdb = [n for n in items if "duckdb" in _tokens(n)]
    assert sqlite
    assert duckdb
    assert not [n for n in sqlite if _on_prs(marks, n)]
    assert all(_on_prs(marks, n) for n in duckdb)


@pytest.mark.parametrize("clause", sorted(OSSIE_PR_CLAUSES))
def test_every_ossie_pr_suite_stays_on_prs(marks: dict[str, list[str]], clause: str) -> None:
    targets, both_backends = OSSIE_PR_CLAUSES[clause]
    for target in targets:
        items = _matching(marks, target)
        assert items, f"{clause}: {target} collected nothing"
        assert [n for n in items if not _on_prs(marks, n)] == [], clause
        if both_backends:
            assert any("sqlite" in _tokens(n) for n in items), f"{clause}: no SQLite item in {target}"
            assert any("duckdb" in _tokens(n) for n in items), f"{clause}: no DuckDB item in {target}"


@pytest.mark.parametrize("module", _WHOLE_GROUP_MODULES)
def test_a_whole_group_module_is_nightly(marks: dict[str, list[str]], module: str) -> None:
    items = _matching(marks, module)
    assert items
    assert [n for n in items if _on_prs(marks, n)] == []


@pytest.mark.parametrize("module", _V0_10_2_PARAM_MODULES)
def test_v0_10_2_params_are_nightly(marks: dict[str, list[str]], module: str) -> None:
    items = [n for n in _matching(marks, module) if "v0_10_2" in _tokens(n)]
    assert items
    assert [n for n in items if _on_prs(marks, n)] == []


def test_the_other_load_never_writes_params_stay_on_prs(marks: dict[str, list[str]]) -> None:
    items = [n for n in _matching(marks, "tests/test_law_load_never_writes.py") if "v0_10_2" not in _tokens(n)]
    assert items
    assert all(_on_prs(marks, n) for n in items)


def test_the_released_corpus_class_is_nightly(marks: dict[str, list[str]]) -> None:
    items = [n for n in marks if n.startswith(f"{_RELEASED_CORPUS}::")]
    assert items
    assert [n for n in items if _on_prs(marks, n)] == []
