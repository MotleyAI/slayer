"""Spec: compatibility/ossie-compliance › One corpus root: no test module reads the vendored snapshot by path."""

from __future__ import annotations

import importlib
from pathlib import Path
from types import ModuleType

REPO = Path(__file__).resolve().parent.parent
TESTS = REPO / "tests"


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


def test_a_module_reading_the_vendored_snapshot_by_path_fails(tmp_path: Path) -> None:
    """A vendored path bypassing the root fails, naming the module."""
    tests = _tree(tmp_path, {
        "test_joined.py": 'from pathlib import Path\nCORPUS = Path(__file__).parent / "fixtures" / "ossie_corpus"\n',
        "test_literal.py": 'PATH = "tests/fixtures/ossie_corpus/compliance/expressions/valid.txt"\n',
        "test_constant.py": "from tests._ossie_gate import VENDORED\n",
        "test_attribute.py": "import tests._ossie_gate as gate\nX = gate.VENDORED / 'provenance.yaml'\n",
        "test_rooted.py": "from tests._ossie_gate import corpus_root\nX = corpus_root() / 'provenance.yaml'\n",
        "test_named.py": "NAME = 'ossie_corpus'\n",
        "test_ossie_schema_drift.py": 'from pathlib import Path\nC = Path(__file__).parent / "fixtures" / "ossie_corpus"\n',
    })
    problems = readers().bypass_problems(tests)
    named = {module for module in ("test_joined", "test_literal", "test_constant", "test_attribute", "test_rooted",
                                   "test_named", "test_ossie_schema_drift", "_ossie_gate")
             if any(f"tests.{module}:" in p for p in problems)}
    assert named == {"test_joined", "test_literal", "test_constant", "test_attribute"}


def test_no_test_module_bypasses_the_corpus_root() -> None:
    assert readers().bypass_problems(TESTS) == []
