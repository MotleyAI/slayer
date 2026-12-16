"""Spec: compatibility/ossie-compliance › The gate runs on pull requests, on a nightly schedule and on a weekly
schedule: the scheduled workflow's shape."""

from __future__ import annotations

import os
import re
import subprocess
import sys
from pathlib import Path
from typing import Any

import yaml

from tests._ossie_gate import CORPUS_ENV, corpus_root

ROOT = Path(__file__).resolve().parent.parent
WORKFLOW = ROOT / ".github" / "workflows" / "ossie-compliance.yml"
UPSTREAM_ACTION = ROOT / ".github" / "actions" / "ossie-upstream" / "action.yml"
SELECTION = '-m "ossie_corpus and not integration"'


def _workflow() -> dict[Any, Any]:
    return yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))


def _run(job: str) -> str:
    steps = _workflow()["jobs"][job]["steps"]
    return " ".join(step["run"] for step in steps if "pytest" in step.get("run", ""))


def test_the_in_process_job_runs_on_every_schedule() -> None:
    """A DuckDB failure fails the nightly run: the in-process job runs nightly as well as weekly."""
    job = _workflow()["jobs"]["in-process"]
    assert "if" not in job
    assert all("if" not in step for step in job["steps"] if "pytest" in step.get("run", ""))


def test_a_fetched_corpus_is_fetched_by_ref() -> None:
    """The weekly run reads upstream's newest release tag; a run by hand may name main."""
    for name in ("in-process", "server"):
        (step,) = [s for s in _workflow()["jobs"][name]["steps"] if s.get("uses") == "./.github/actions/ossie-upstream"]
        assert "ref" in step.get("with", {}), name
        assert "if" in step, name


def test_the_in_process_job_selects_the_corpus_suites_by_marker() -> None:
    command = _run("in-process")
    assert SELECTION in command
    assert not re.findall(r"tests/\S+\.py", command), "the selection names no file"
    assert re.search(r"-n logical\b", command)
    assert "--dist loadscope" in command
    assert "--timeout=600" in command


def test_the_in_process_job_has_a_time_limit() -> None:
    assert isinstance(_workflow()["jobs"]["in-process"].get("timeout-minutes"), int)


def test_every_run_requires_the_in_process_job() -> None:
    job = _workflow()["jobs"]["all-engines"]
    assert set(job["needs"]) == {"in-process", "server"}
    script = " ".join(step.get("run", "") for step in job["steps"])
    assert '[[ "$IN_PROCESS" == "success" ]]' in script
    assert '[[ "$SERVER" == "success" ]]' in script


def test_a_run_by_hand_names_the_corpus() -> None:
    """A run by hand reads upstream main."""
    inputs = _workflow()[True]["workflow_dispatch"]["inputs"]
    assert inputs["corpus"]["options"] == ["vendored", "release", "main"]
    assert inputs["corpus"]["default"] == "vendored"


def test_the_upstream_action_fetches_the_newest_release_tag_or_main() -> None:
    action = yaml.safe_load(UPSTREAM_ACTION.read_text(encoding="utf-8"))
    assert "ref" in action["inputs"]
    commands = " ".join(step.get("run", "") for step in action["runs"]["steps"])
    assert "scripts/ossie_schema_drift.py --newest-release" in commands


def test_the_server_job_runs_the_gate_module() -> None:
    assert re.findall(r"tests/\S+\.py", _run("server")) == ["tests/integration/test_integration_ossie_gate.py"]


def test_the_page_check_does_not_run_against_a_fetched_corpus() -> None:
    run = subprocess.run([sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider", "-rs",
                          "tests/test_dev2220_compliance_page.py"],
                         cwd=ROOT, env={**os.environ, CORPUS_ENV: str(corpus_root())}, capture_output=True, text=True,
                         check=False, timeout=300)
    assert run.returncode == 0, run.stdout[-4000:] + run.stderr[-4000:]
    summary = run.stdout.splitlines()[-1]
    assert "skipped" in summary, summary
    assert "passed" not in summary, summary
    assert "failed" not in summary, summary
