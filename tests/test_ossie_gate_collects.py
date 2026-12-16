"""Spec: compatibility/ossie-compliance › The scheduled corpus selection collects over the corpus root."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import pytest

from tests._ossie_gate import CORPUS_ENV, corpus_root

ROOT = Path(__file__).resolve().parent.parent
SELECTION = "ossie_corpus and not integration"


@pytest.fixture(scope="module")
def collection() -> subprocess.CompletedProcess[str]:
    """The scheduled in-process selection, collected over the corpus root."""
    return subprocess.run(
        [sys.executable, "-m", "pytest", "--collect-only", "-q", "-p", "no:cacheprovider", "-m", SELECTION, "tests"],
        cwd=ROOT, env={**os.environ, CORPUS_ENV: str(corpus_root())}, capture_output=True, text=True, check=False,
        timeout=900)


def test_the_selection_holds_the_gate_suites(collection: subprocess.CompletedProcess[str]) -> None:
    files = {line.split("::", 1)[0] for line in collection.stdout.splitlines() if "::" in line}
    assert {"tests/test_ossie_gate.py", "tests/test_ossie_query_cases.py", "tests/test_dev2243_corpus.py"} <= files
    assert not any(f.startswith("tests/integration/") for f in files)


def test_the_gate_suites_collect_over_the_corpus(collection: subprocess.CompletedProcess[str]) -> None:
    """Collection succeeds."""
    assert collection.returncode == 0, collection.stdout[-4000:] + collection.stderr[-4000:]
    assert " error" not in collection.stdout.splitlines()[-1], collection.stdout[-4000:]
