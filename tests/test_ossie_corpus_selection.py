"""Spec: compatibility/ossie-compliance › One corpus root: every corpus-reading test module is selected by the
``ossie_corpus`` marker, derived from its imports, and none reads the vendored snapshot by path."""

from __future__ import annotations

import importlib
import subprocess
import sys
from pathlib import Path
from types import ModuleType

REPO = Path(__file__).resolve().parent.parent
TESTS = REPO / "tests"
SELECTION = "ossie_corpus and not integration"
#: Suites the scheduled corpus selection must hold.
KNOWN_SUITES = frozenset({
    "tests.test_ossie_gate", "tests.test_ossie_gate_compile", "tests.test_dev2394_validity", "tests.test_dev2243_corpus",
    "tests.test_dev2243_wide_table_oracle", "tests.test_ossie_query_cases", "tests.test_ossie_l2_differential",
    "tests.test_ossie_l2_appendix", "tests.test_dev2446_required_constructs", "tests.test_dev2217_filter",
    "tests.integration.test_integration_ossie_gate",
})


def readers() -> ModuleType:
    return importlib.import_module("tests._ossie_corpus_readers")


def _tree(tmp_path: Path, modules: dict[str, str]) -> Path:
    """A ``tests`` package under ``tmp_path`` holding ``modules`` (relative path → source)."""
    tests = tmp_path / "tests"
    for path, source in {"__init__.py": "", "_ossie_gate.py": _ROOT_MODULE, **modules}.items():
        (tests / path).parent.mkdir(parents=True, exist_ok=True)
        (tests / path).write_text(source, encoding="utf-8")
    return tests


_ROOT_MODULE = ('from pathlib import Path\nVENDORED = Path(__file__).parent / "fixtures" / "ossie_corpus"\n'
                "def corpus_root():\n    return VENDORED\n")


# --------------------------------------------------------------------------- #
# The marker follows the imports
# --------------------------------------------------------------------------- #
def test_a_module_reaching_the_corpus_root_through_any_import_is_selected(tmp_path: Path) -> None:
    """A new corpus-reading test is selected, directly or through a shared helper."""
    tests = _tree(tmp_path, {
        "_helper.py": "from tests._ossie_gate import corpus_root\n",
        "_deeper.py": "import tests._helper as helper\n",
        "test_direct.py": "from tests import _ossie_gate\n",
        "test_via_helper.py": "from tests._helper import corpus_root\n",
        "test_two_hops.py": "from tests._deeper import helper\n",
        "integration/test_server.py": "import tests._ossie_gate\n",
        "test_unrelated.py": "import json\nfrom tests import _other\n",
        "_other.py": "OSSIE = 'ossie_corpus'\n",
    })
    assert readers().corpus_reading_modules(tests) == {
        "tests._ossie_gate", "tests._helper", "tests._deeper", "tests.test_direct", "tests.test_via_helper",
        "tests.test_two_hops", "tests.integration.test_server"}


def test_the_selection_holds_the_known_gate_suites() -> None:
    assert KNOWN_SUITES <= readers().corpus_reading_modules(TESTS)


def test_the_marker_is_applied_at_collection() -> None:
    run = subprocess.run(
        [sys.executable, "-m", "pytest", "--collect-only", "-q", "-p", "no:cacheprovider", "--strict-markers",
         "-m", SELECTION, "tests/test_dev2394_validity.py", "tests/test_sql_generator.py"],
        cwd=REPO, capture_output=True, text=True, check=False, timeout=300)
    assert run.returncode == 0, run.stdout[-4000:] + run.stderr[-4000:]
    collected = [line for line in run.stdout.splitlines() if "::" in line]
    assert collected
    assert all(line.startswith("tests/test_dev2394_validity.py::") for line in collected)


# --------------------------------------------------------------------------- #
# No module bypasses the root
# --------------------------------------------------------------------------- #
def test_a_module_reading_the_vendored_snapshot_by_path_fails(tmp_path: Path) -> None:
    """A vendored path bypassing the root fails, naming the module."""
    tests = _tree(tmp_path, {
        "test_joined.py": 'from pathlib import Path\nCORPUS = Path(__file__).parent / "fixtures" / "ossie_corpus"\n',
        "test_literal.py": 'PATH = "tests/fixtures/ossie_corpus/compliance/expressions/valid.txt"\n',
        "test_constant.py": "from tests._ossie_gate import VENDORED\n",
        "test_attribute.py": "import tests._ossie_gate as gate\nX = gate.VENDORED / 'provenance.yaml'\n",
        "test_rooted.py": "from tests._ossie_gate import corpus_root\nX = corpus_root() / 'provenance.yaml'\n",
        "test_marker.py": "import pytest\npytestmark = pytest.mark.ossie_corpus\nNAME = 'ossie_corpus'\n",
        "test_ossie_schema_drift.py": 'from pathlib import Path\nC = Path(__file__).parent / "fixtures" / "ossie_corpus"\n',
    })
    problems = readers().bypass_problems(tests)
    named = {module for module in ("test_joined", "test_literal", "test_constant", "test_attribute", "test_rooted",
                                   "test_marker", "test_ossie_schema_drift", "_ossie_gate")
             if any(f"tests.{module}:" in p for p in problems)}
    assert named == {"test_joined", "test_literal", "test_constant", "test_attribute"}


def test_no_test_module_bypasses_the_corpus_root() -> None:
    assert readers().bypass_problems(TESTS) == []
