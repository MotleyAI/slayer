"""Spec: compatibility/ossie-compliance › The gate runs on pull requests and on a nightly schedule: the scheduled
workflow's shape."""

from __future__ import annotations

import json
import os
import re
import subprocess
import sys
from itertools import product
from pathlib import Path
from typing import Any

import yaml

from tests._ossie_gate import CORPUS_ENV, ENGINES_ENV, SERVER, corpus_root
from tests.integration._spark_container import IMAGE_ENV, IMAGES

ROOT = Path(__file__).resolve().parent.parent
WORKFLOW = ROOT / ".github" / "workflows" / "ossie-compliance.yml"
ENGINE_SETUP = ROOT / ".github" / "actions" / "engine-setup" / "action.yml"
ORACLE_RELEASE_ENV = "SLAYER_GATE_ORACLE_RELEASE"
#: The gate's in-process suites, which the nightly in-process job names.
GATE_SUITES = frozenset({
    "tests/test_ossie_gate.py", "tests/test_ossie_gate_compile.py", "tests/test_dev2394_validity.py",
    "tests/test_dev2243_corpus.py", "tests/test_dev2243_wide_table_oracle.py", "tests/test_ossie_query_cases.py",
    "tests/test_ossie_l2_differential.py", "tests/test_ossie_l2_appendix.py",
    "tests/test_dev2446_required_constructs.py", "tests/test_dev2217_filter.py",
})


def _workflow() -> dict[Any, Any]:
    return yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))


def _run(job: str) -> str:
    steps = _workflow()["jobs"][job]["steps"]
    return " ".join(step["run"] for step in steps if "pytest" in step.get("run", ""))


def test_the_workflow_runs_nightly_only() -> None:
    triggers = _workflow()[True]
    assert [entry["cron"] for entry in triggers["schedule"]] == ["17 18 * * *"]
    assert not (triggers["workflow_dispatch"] or {}).get("inputs")


def test_no_run_reads_upstream() -> None:
    """No run reads upstream: every job reads the vendored snapshot."""
    text = WORKFLOW.read_text(encoding="utf-8")
    assert "ossie-upstream" not in text
    assert CORPUS_ENV not in text
    assert not (ROOT / ".github" / "actions" / "ossie-upstream").exists()


def test_the_in_process_job_runs_on_every_run() -> None:
    """A DuckDB failure fails the nightly run."""
    job = _workflow()["jobs"]["in-process"]
    assert "if" not in job
    assert all("if" not in step for step in job["steps"])


def test_the_in_process_job_runs_the_gate_suites() -> None:
    command = _run("in-process")
    assert set(re.findall(r"tests/\S+\.py", command)) == GATE_SUITES
    assert all((ROOT / suite).is_file() for suite in GATE_SUITES)
    assert '-m "not integration"' in command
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


def _gate_step() -> dict[str, Any]:
    [gate] = [step for step in _workflow()["jobs"]["server"]["steps"] if "pytest" in step.get("run", "")]
    return gate


def test_the_server_matrix_is_every_server_engine() -> None:
    assert list(dict.fromkeys(combo["engine"] for combo in _server_combos())) == list(SERVER)
    assert "motherduck" in SERVER
    once = [e for e in SERVER if e not in ("oracle", "spark")]
    assert [combo["engine"] for combo in _server_combos() if combo["engine"] in once] == once


def test_spark_runs_one_job_per_version() -> None:
    """Spec scenario: Spark runs on both versions."""
    spark = [job for job in _server_combos() if job["engine"] == "spark"]
    assert len(spark) == len(IMAGES) == 2
    [key] = {k for job in spark for k in job} - {"engine"}
    assert [job[key] for job in spark] == list(IMAGES)
    assert str(_gate_step()["env"][IMAGE_ENV]).replace(" ", "") == "${{matrix.%s}}" % key
    assert _workflow()["jobs"]["server"]["strategy"]["fail-fast"] is False


def test_a_spark_job_fails_rather_than_skips() -> None:
    """Spec scenario: A Spark version that cannot start fails the run."""
    assert str(_gate_step()["env"][ENGINES_ENV]).replace(" ", "") == "${{matrix.engine}}"
    steps = yaml.safe_load(ENGINE_SETUP.read_text(encoding="utf-8"))["runs"]["steps"]
    checks = [step for step in steps if "spark" in str(step.get("if", "")) and "import" in step.get("run", "")]
    assert checks, "engine-setup has no import check for spark"
    script = " ".join(step["run"] for step in checks)
    assert "testcontainers.core" in script
    assert "impala.dbapi" in script
    setup = yaml.safe_load(ENGINE_SETUP.read_text(encoding="utf-8"))
    assert "spark" in setup["inputs"]["engine"]["description"]


def test_the_motherduck_job_gets_its_secret_and_settings() -> None:
    steps = _workflow()["jobs"]["server"]["steps"]
    [setup] = [step for step in steps if step.get("uses") == "./.github/actions/engine-setup"]
    assert setup["with"]["motherduck-token"] == "${{ secrets.SLAYER_MOTHERDUCK_TOKEN }}"
    [gate] = [step for step in steps if "pytest" in step.get("run", "")]
    env = {k: str(v) for k, v in gate["env"].items()}
    assert "secrets.SLAYER_MOTHERDUCK_TOKEN" in env["SLAYER_MOTHERDUCK_TOKEN"]
    assert "vars.SLAYER_MOTHERDUCK_REGION" in env["SLAYER_MOTHERDUCK_REGION"]
    assert "vars.SLAYER_MOTHERDUCK_DATABASE" in env["SLAYER_MOTHERDUCK_DATABASE"]


def test_the_server_job_runs_the_gate_module() -> None:
    assert re.findall(r"tests/\S+\.py", _run("server")) == ["tests/integration/test_integration_ossie_gate.py"]


def _server_combos() -> list[dict[str, Any]]:
    """The server job's matrix combinations, ``include`` applied as GitHub applies it."""
    matrix = _workflow()["jobs"]["server"]["strategy"]["matrix"]
    axes = {k: v for k, v in matrix.items() if k not in ("include", "exclude")}
    original = [dict(zip(axes, values)) for values in product(*axes.values())]
    added: list[dict[str, Any]] = []
    for extra in matrix.get("include", []):
        # Only the original combinations take an entry; one matching none is a combination of its own.
        hits = [c for c in original if all(c[k] == v for k, v in extra.items() if k in axes)]
        for combo in hits:
            combo.update(extra)
        if not hits:
            added.append(dict(extra))
    return original + added


def _gate_env(combo: dict[str, Any]) -> dict[str, str]:
    """The gate step's environment rendered for ``combo``; an empty value is unset."""
    [step] = [s for s in _workflow()["jobs"]["server"]["steps"] if "pytest" in s.get("run", "")]
    rendered = {k: re.sub(r"\$\{\{\s*matrix\.([\w-]+)\s*\}\}", lambda m: str(combo.get(m.group(1), "")), str(v))
                for k, v in step.get("env", {}).items()}
    return {k: v for k, v in rendered.items() if v}


def test_the_server_matrix_runs_every_tier1_server_engine() -> None:
    assert {combo["engine"] for combo in _server_combos()} == set(SERVER)


def test_oracle_runs_once_per_release() -> None:
    oracle = [combo for combo in _server_combos() if combo["engine"] == "oracle"]
    assert sorted(_gate_env(combo).get(ORACLE_RELEASE_ENV, "") for combo in oracle) == ["18", "21", "23"]
    assert all(_gate_env(combo)["SLAYER_GATE_ENGINES"] == "oracle" for combo in oracle)


def test_no_other_engine_selects_an_oracle_release() -> None:
    others = [combo for combo in _server_combos() if combo["engine"] != "oracle"]
    assert {combo["engine"] for combo in others} == set(SERVER) - {"oracle"}
    assert not [combo for combo in others if ORACLE_RELEASE_ENV in _gate_env(combo)]


def test_engine_setup_verifies_the_oracle_extra() -> None:
    action = yaml.safe_load(ENGINE_SETUP.read_text(encoding="utf-8"))
    [step] = [s for s in action["runs"]["steps"] if s.get("name") == "Verify the testcontainers extra is importable"]
    engines = re.search(r"fromJSON\('(\[.*?\])'\)", step["if"])
    assert engines is not None
    assert "oracle" in json.loads(engines.group(1))
    assert "oracle" in action["inputs"]["engine"]["description"]


def test_the_page_check_does_not_run_against_another_corpus() -> None:
    run = subprocess.run([sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider", "-rs",
                          "tests/test_dev2220_compliance_page.py"],
                         cwd=ROOT, env={**os.environ, CORPUS_ENV: str(corpus_root())}, capture_output=True, text=True,
                         check=False, timeout=300)
    assert run.returncode == 0, run.stdout[-4000:] + run.stderr[-4000:]
    summary = run.stdout.splitlines()[-1]
    assert "skipped" in summary, summary
    assert "passed" not in summary, summary
    assert "failed" not in summary, summary


def test_the_server_job_hands_engine_setup_the_redshift_secrets() -> None:
    [setup] = [s for s in _workflow()["jobs"]["server"]["steps"] if s.get("uses") == "./.github/actions/engine-setup"]
    assert {k: setup["with"].get(k) for k in ("redshift-host", "redshift-user", "redshift-password")} == {
        f"redshift-{k}": f"${{{{ secrets.REDSHIFT_{k.upper()} }}}}" for k in ("host", "user", "password")}


def test_engine_setup_fails_on_missing_redshift_secrets_and_exports_them() -> None:
    action = yaml.safe_load(ENGINE_SETUP.read_text(encoding="utf-8"))
    assert {"redshift-host", "redshift-user", "redshift-password"} <= set(action["inputs"])
    [step] = [s for s in action["runs"]["steps"] if s.get("if") == "inputs.engine == 'redshift'"]
    assert "exit 1" in step["run"]
    assert all(f"SLAYER_REDSHIFT_{k}" in step["run"] for k in ("HOST", "USER", "PASSWORD"))
    assert "GITHUB_ENV" in step["run"]
