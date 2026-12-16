"""Spec: compatibility/ossie-compliance › A re-vendor surfaces each new failure as a gap: collection succeeds."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import yaml

from tests._ossie_gate import CORPUS_ENV, corpus_root

ROOT = Path(__file__).resolve().parent.parent
WORKFLOW = ROOT / ".github" / "workflows" / "ossie-compliance.yml"


def in_process_suites() -> list[str]:
    """The test files the scheduled workflow's in-process job runs."""
    steps = yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))["jobs"]["in-process"]["steps"]
    (command,) = [s["run"] for s in steps if "pytest" in s.get("run", "")]
    return [arg for arg in command.split() if arg.startswith("tests/") and arg.endswith(".py")]


def test_the_suites_are_read_from_the_workflow() -> None:
    suites = in_process_suites()
    assert {"tests/test_ossie_gate.py", "tests/test_ossie_query_cases.py", "tests/test_dev2243_corpus.py"} <= set(suites)
    assert all((ROOT / s).is_file() for s in suites)


def test_the_gate_suites_collect_over_the_corpus() -> None:
    """Collection succeeds."""
    run = subprocess.run(
        [sys.executable, "-m", "pytest", "--collect-only", "-q", "-p", "no:cacheprovider", *in_process_suites()],
        cwd=ROOT, env={**os.environ, CORPUS_ENV: str(corpus_root())}, capture_output=True, text=True, check=False,
        timeout=600)
    assert run.returncode == 0, run.stdout[-4000:] + run.stderr[-4000:]
    assert " error" not in run.stdout.splitlines()[-1], run.stdout[-4000:]
