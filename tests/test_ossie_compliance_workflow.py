"""Spec: compatibility/ossie-compliance › The gate runs on pull requests, on a nightly schedule and on a weekly schedule: the weekly suites."""

from __future__ import annotations

import re
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parent.parent
WORKFLOW = ROOT / ".github" / "workflows" / "ossie-compliance.yml"
LAYER2 = ("tests/test_ossie_query_cases.py", "tests/test_ossie_l2_differential.py", "tests/test_ossie_l2_appendix.py")


def _run(job: str) -> str:
    steps = yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))["jobs"][job]["steps"]
    return " ".join(step["run"] for step in steps if "pytest" in step.get("run", ""))


def _files(job: str) -> list[str]:
    return re.findall(r"tests/\S+\.py", _run(job))


def test_the_weekly_in_process_job_runs_the_layer2_suites() -> None:
    files = _files("in-process")
    assert set(LAYER2) | {"tests/test_ossie_gate.py"} <= set(files)


def test_every_listed_suite_exists() -> None:
    assert all((ROOT / name).is_file() for name in _files("in-process") + _files("server"))


def test_the_page_check_does_not_run_against_upstream() -> None:
    assert "tests/test_dev2220_compliance_page.py" not in _files("in-process")


def test_the_server_job_runs_the_gate_module() -> None:
    assert _files("server") == ["tests/integration/test_integration_ossie_gate.py"]
