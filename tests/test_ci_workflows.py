"""Structure of the GitHub Actions workflows: cancellation, the tiers and their tested-tree records, gates, triggers."""

from __future__ import annotations

import os
import re
import subprocess
from itertools import product
from pathlib import Path
from typing import Any

import pytest
import yaml

from scripts import expensive_ci_gate as gate
from tests._ossie_gate import ORACLE_RELEASE_ENV, SERVER
from tests.integration._ossie_gate_servers import ORACLE_IMAGES as ORACLE_RELEASE_IMAGES

ROOT = Path(__file__).resolve().parents[1]
WORKFLOWS = ROOT / ".github" / "workflows"
GATE_WORKFLOW = "./.github/workflows/expensive-job-gate.yml"
FULL_TIER = "./.github/workflows/full-tier.yml"
KEY_GATE = "./.github/workflows/tested-tree-gate.yml"
RECORD_ACTION = "./.github/actions/record-tested-tree"
PR_CONCURRENCY = {
    "group": "${{ github.workflow }}-${{ github.event_name == 'pull_request' && github.event.pull_request.number "
    "|| github.run_id }}",
    "cancel-in-progress": "${{ github.event_name == 'pull_request' }}",
}
#: ci.yml also runs on `labeled`: a run for a label other than full-ci gets its own group, so it never cancels.
CI_CONCURRENCY = {
    "group": "${{ github.workflow }}-${{ github.event_name == 'pull_request' && (github.event.action != 'labeled' "
    "|| github.event.label.name == 'full-ci') && github.event.pull_request.number || github.run_id }}",
    "cancel-in-progress": "${{ github.event_name == 'pull_request' }}",
}
EXPECTED_PR_WORKFLOWS = {
    "ci.yml",
    "examples.yml",
    "integration-clickhouse.yml",
    "integration-mysql.yml",
    "integration-redshift.yml",
    "integration-snowflake.yml",
    "integration-sqlserver.yml",
    "integration-trino.yml",
    "latest-deps.yml",
    "nightly.yml",
    "pg-facade-e2e.yml",
    "superset-e2e.yml",
}
DB_WORKFLOWS = (
    "integration-mysql.yml",
    "integration-clickhouse.yml",
    "integration-sqlserver.yml",
    "integration-trino.yml",
    "pg-facade-e2e.yml",
    "superset-e2e.yml",
)
BILLED_GATES = {
    ("ci.yml", "bigquery-gate"),
    ("integration-snowflake.yml", "snowflake-gate"),
    ("integration-athena.yml", "athena-gate"),
    ("integration-databricks.yml", "databricks-gate"),
    ("integration-redshift.yml", "redshift-gate"),
}
HEAD_REPO_GUARD = "github.event.pull_request.head.repo.full_name == github.repository"
STATUS_FUNCTIONS = ("always()", "cancelled()", "failure()", "success()")
#: (workflow, record job, needed job) a record may also accept as skipped: the 3.11 record's dependency-PR 3.14 call.
OPTIONAL_TIER_JOBS = {("ci.yml", "record-tested-tree", "full-tier-py314")}
TIER_OUTPUTS = {
    "full", "fast", "fast-unit", "fast-integration", "py314", "recorded", "key", "key-py314", "light", "record-light",
}
KEY_GATED_SUITES = {
    "integration-mysql.yml": "tests/integration/test_integration_mysql.py",
    "integration-clickhouse.yml": "tests/integration/test_integration_clickhouse.py",
    "integration-sqlserver.yml": "tests/integration/test_integration_sqlserver.py",
    "integration-trino.yml": "tests/integration/test_integration_trino.py",
    "pg-facade-e2e.yml": "tests/integration/conftest_metabase.py",
    "superset-e2e.yml": "tests/integration/conftest_superset.py",
}
EXPRESSION = re.compile(r"^\$\{\{\s*(.*?)\s*\}\}$", re.DOTALL)
CONTEXT_REF = re.compile(r"\$\{\{\s*([\w-]+)\.([\w-]+)\s*\}\}")
POETRY_ENV = "./.github/actions/poetry-env"
#: Shell stand-ins: ``python3`` prints its arguments one per line; git is a no-op; ``poetry run X`` runs X.
SHELL_STUBS = 'python3() { printf "%s\\n" "$@"; }\npython() { python3 "$@"; }\ngit() { :; }\npoetry() { shift; "$@"; }\n'

Workflow = dict[Any, Any]


def load(name: str) -> Workflow:
    return yaml.safe_load((WORKFLOWS / name).read_text())


def all_workflows() -> dict[str, Workflow]:
    return {path.name: load(path.name) for path in sorted(WORKFLOWS.glob("*.yml"))}


def triggers(workflow: Workflow) -> Any:
    return workflow[True]  # PyYAML (YAML 1.1) reads the `on:` key as True


def pr_workflows() -> list[str]:
    return [name for name, wf in all_workflows().items() if "pull_request" in triggers(wf)]


def bare(condition: str) -> str:
    match = EXPRESSION.match(condition.strip())
    return match.group(1) if match else condition.strip()


def needs(job: dict[str, Any]) -> list[str]:
    value = job.get("needs", [])
    return [value] if isinstance(value, str) else list(value)


def matrix_axes(job: dict[str, Any]) -> dict[str, list[Any]]:
    return {k: v for k, v in job.get("strategy", {}).get("matrix", {}).items() if k not in ("include", "exclude")}


def combos(job: dict[str, Any]) -> list[dict[str, Any]]:
    axes = matrix_axes(job)
    return [dict(zip(axes, values)) for values in product(*axes.values())]


def render(template: str, contexts: dict[str, dict[str, Any]], *, strict: bool = True) -> str:
    """Substitute ``${{ ctx.key }}`` references; an unresolvable one fails the test, or stays when not ``strict``."""

    def value(match: re.Match[str]) -> str:
        scope, key = match.groups()
        if key not in contexts.get(scope, {}):
            assert not strict, f"unresolvable {match.group(0)}"
            return match.group(0)
        return str(contexts[scope][key])

    return CONTEXT_REF.sub(value, template)


def job_contexts(workflow: Workflow, job: dict[str, Any], combo: dict[str, Any], **inputs: str) -> dict[str, dict[str, Any]]:
    return {"matrix": combo, "env": {**workflow.get("env", {}), **job.get("env", {})}, "inputs": inputs}


def api_names(job_id: str, job: dict[str, Any]) -> list[str]:
    """The job names the Actions API reports: ``id (v1, v2)`` per matrix combination."""
    assert "name" not in job, f"{job_id}: a custom name changes the API names"
    if not matrix_axes(job):
        return [job_id]
    return [f"{job_id} ({', '.join(str(v) for v in combo.values())})" for combo in combos(job)]


def merge_keys(text: str) -> int:
    tokens = list(yaml.scan(text))
    return sum(
        1
        for prev, token in zip(tokens, tokens[1:])
        if isinstance(prev, yaml.KeyToken) and isinstance(token, yaml.ScalarToken) and token.plain
        and token.value == "<<"
    )


def pytest_commands(job: dict[str, Any]) -> list[str]:
    return [step["run"] for step in job["steps"] if "pytest" in step.get("run", "")]


def unit_pytest_commands(job: dict[str, Any]) -> list[str]:
    return [command for command in pytest_commands(job) if "--shard" in command]


def callers(workflow: Workflow, uses: str) -> dict[str, dict[str, Any]]:
    return {job_id: job for job_id, job in workflow["jobs"].items() if job.get("uses") == uses}


def full_tier_caller(workflow: Workflow, python: str) -> tuple[str, dict[str, Any]]:
    [found] = [(i, j) for i, j in callers(workflow, FULL_TIER).items() if str(j["with"]["python-version"]) == python]
    return found


def record_jobs(workflow: Workflow) -> dict[str, dict[str, Any]]:
    return {
        job_id: job for job_id, job in workflow["jobs"].items()
        if any(step.get("uses") == RECORD_ACTION for step in job.get("steps", []))
    }


def record_step(job: dict[str, Any]) -> dict[str, Any]:
    [step] = [step for step in job["steps"] if step.get("uses") == RECORD_ACTION]
    return step


def step_running(job: dict[str, Any], text: str) -> dict[str, Any]:
    [step] = [step for step in job["steps"] if text in step.get("run", "")]
    return step


def stubbed_args(step: dict[str, Any], contexts: dict[str, dict[str, Any]]) -> list[str]:
    """Run ``step``'s script with python3 stubbed; returns the arguments python3 was called with."""
    env = {k: render(str(v), contexts, strict=False) for k, v in step.get("env", {}).items()}
    done = subprocess.run(
        ["bash", "--noprofile", "--norc", "-eo", "pipefail", "-c", SHELL_STUBS + render(step["run"], contexts, strict=False)],
        env={**os.environ, **env}, check=True, capture_output=True, text=True,
    )
    return done.stdout.splitlines()


def flag_values(args: list[str], flag: str) -> list[str]:
    return [args[i + 1] for i, arg in enumerate(args[:-1]) if arg == flag]


def full_tier_api_names(caller_id: str) -> list[str]:
    jobs = load("full-tier.yml")["jobs"]
    return [f"{caller_id} / {name}" for job_id, job in jobs.items() for name in api_names(job_id, job)]


# --- cancellation --------------------------------------------------------------------------------------------------


def test_the_pull_request_workflows_are_found() -> None:
    assert EXPECTED_PR_WORKFLOWS <= set(pr_workflows())


@pytest.mark.parametrize("name", pr_workflows())
def test_a_pull_request_workflow_cancels_only_the_same_prs_earlier_run(name: str) -> None:
    assert load(name).get("concurrency") == (CI_CONCURRENCY if name == "ci.yml" else PR_CONCURRENCY)


def test_ci_runs_on_labeled_pull_requests_too() -> None:
    assert triggers(load("ci.yml"))["pull_request"]["types"] == ["opened", "synchronize", "reopened", "labeled"]


def test_bigquery_runs_are_not_serialized() -> None:
    assert "concurrency" not in load("ci.yml")["jobs"]["bigquery-example"]


# --- the tiers in ci.yml -------------------------------------------------------------------------------------------


def test_the_old_test_job_layout_is_gone() -> None:
    jobs = load("ci.yml")["jobs"]
    assert not {"unit-tests", "integration-tests", "unit-tests-py314", "integration-tests-py314", "py314-gate"} & set(jobs)


def test_the_tiers_gate_reads_the_run_history_and_the_whole_checkout() -> None:
    tiers = load("ci.yml")["jobs"]["tiers"]
    assert not needs(tiers)
    assert tiers["permissions"] == {"contents": "read", "actions": "read"}
    checkouts = [s for s in tiers["steps"] if str(s.get("uses", "")).startswith("actions/checkout")]
    assert [s.get("with", {}).get("fetch-depth") for s in checkouts] == [0]
    assert TIER_OUTPUTS <= set(tiers["outputs"])


def test_the_tiers_gate_watches_both_tiers_by_their_api_names() -> None:
    jobs = load("ci.yml")["jobs"]
    caller_id, _ = full_tier_caller(load("ci.yml"), "3.11")
    args = stubbed_args(step_running(jobs["tiers"], "expensive_ci_gate"), {"github": {"token": "t"}})
    args = args[args.index("tiers"):]
    assert flag_values(args, "--workflow") == ["ci.yml"]
    assert flag_values(args, "--python") == ["3.11"]
    expected = full_tier_api_names(caller_id)
    assert len(expected) == 5
    assert sorted(flag_values(args, "--full-job")) == sorted(expected)
    assert flag_values(args, "--fast-job") == list(api_names("fast-tier", jobs["fast-tier"]))
    py314_id, _ = full_tier_caller(load("ci.yml"), "3.14")
    assert sorted(flag_values(args, "--py314-job")) == sorted(full_tier_api_names(py314_id))


def test_the_311_full_tier_runs_when_the_gate_says_full() -> None:
    caller_id, caller = full_tier_caller(load("ci.yml"), "3.11")
    assert caller_id == "full-tier"
    assert needs(caller) == ["tiers"]
    assert bare(caller["if"]) == "needs.tiers.outputs.full == 'true'"


def test_314_runs_on_a_pull_request_or_push_only_through_the_dependency_call() -> None:
    workflow = load("ci.yml")
    caller_id, caller = full_tier_caller(workflow, "3.14")
    assert needs(caller) == ["tiers"]
    assert bare(caller["if"]) == "needs.tiers.outputs.py314 == 'true'"
    others = {job_id: job for job_id, job in workflow["jobs"].items() if job_id != caller_id}
    assert [job_id for job_id, job in others.items() if "3.14" in yaml.safe_dump(job)] == []


def test_the_fast_tier_runs_when_the_gate_says_fast_or_light() -> None:
    job = load("ci.yml")["jobs"]["fast-tier"]
    assert needs(job) == ["tiers"]
    assert bare(job["if"]) == "needs.tiers.outputs.fast == 'true' || needs.tiers.outputs.light == 'true'"
    assert not matrix_axes(job)


def test_the_fast_tier_runs_its_unit_and_integration_passes() -> None:
    job = load("ci.yml")["jobs"]["fast-tier"]
    unit = [s for s in job["steps"] if '-m "not integration and not nightly"' in s.get("run", "")]
    integration = [
        s for s in job["steps"] if '-m "integration and not metabase_e2e and not superset_e2e and not nightly"' in s.get("run", "")
    ]
    assert len(unit) == len(integration) == 1
    assert len(pytest_commands(job)) == 2
    assert re.search(r"--dist[ =]worksteal\b", unit[0]["run"])
    assert re.search(r"--dist[ =]loadscope\b", integration[0]["run"])
    assert "--shard" not in unit[0]["run"]
    assert "needs.tiers.outputs.fast-unit" in yaml.safe_dump(unit[0])
    assert "needs.tiers.outputs.fast-integration" in yaml.safe_dump(integration[0])


@pytest.mark.parametrize(("pytest_rc", "passes"), [(0, True), (5, True), (1, False), (2, False)])
def test_the_fast_tiers_integration_pass_accepts_an_all_deselected_set(pytest_rc: int, passes: bool) -> None:
    job = load("ci.yml")["jobs"]["fast-tier"]
    [step] = [s for s in job["steps"] if "integration and not metabase_e2e and not superset_e2e and not nightly" in s.get("run", "")]
    env = {k: render(str(v), {}, strict=False) for k, v in step.get("env", {}).items()}
    stubs = f"poetry() {{ return {pytest_rc}; }}\npython() {{ return {pytest_rc}; }}\npython3() {{ return {pytest_rc}; }}\n"
    done = subprocess.run(
        ["bash", "--noprofile", "--norc", "-eo", "pipefail", "-c", stubs + step["run"]],
        env={**os.environ, **env}, capture_output=True, text=True, check=False,
    )
    assert (done.returncode == 0) is passes, done.stderr


def test_the_fast_tiers_integration_setup_runs_only_for_an_integration_subset() -> None:
    steps = load("ci.yml")["jobs"]["fast-tier"]["steps"]
    integration_steps = [
        s for s in steps
        if re.search(r"duckdb|demo", str(s.get("name", "")), re.IGNORECASE) or "metabase_e2e" in s.get("run", "")
    ]
    assert len(integration_steps) >= 3
    for step in integration_steps:
        assert "needs.tiers.outputs.fast-integration" in str(step.get("if", "")), step.get("name")


def test_the_311_record_needs_the_whole_full_tier_including_a_314_call() -> None:
    workflow = load("ci.yml")
    record = record_jobs(workflow)["record-tested-tree"]
    py314_id, _ = full_tier_caller(workflow, "3.14")
    assert {"tiers", "full-tier", py314_id} <= set(needs(record))
    assert record_step(record)["with"]["key"] == "${{ needs.tiers.outputs.key }}"


def test_ci_records_exactly_the_tier_lint_type_check_and_bigquery_keys() -> None:
    workflow = load("ci.yml")
    bigquery_gate, _ = key_gate(workflow, "bigquery-example")
    keys = {record_step(job)["with"]["key"] for job in record_jobs(workflow).values()}
    assert keys == {f"${{{{ needs.{ref} }}}}" for ref in (
        "tiers.outputs.key", "tiers.outputs.key-py314", "tiers.outputs.key-lint", "tiers.outputs.key-type-check",
        f"{bigquery_gate}.outputs.key")}


def test_a_dependency_prs_314_pass_records_the_314_key() -> None:
    workflow = load("ci.yml")
    record = record_jobs(workflow)["record-tested-tree-py314"]
    py314_id, py314 = full_tier_caller(workflow, "3.14")
    assert set(needs(record)) == {"tiers", py314_id}
    assert not any(term in str(record.get("if", "")) for term in STATUS_FUNCTIONS), "implicit success(): 3.14 passed"
    assert record_step(record)["with"]["key"] == "${{ needs.tiers.outputs.key-py314 }}"
    assert str(py314["with"]["python-version"]) == gate.PY314


TREE_TESTED_CASES = [
    ({"RECORDED": "true", "FULL": "skipped", "PY314": "skipped"}, True),
    ({"RECORDED": "false", "FULL": "success", "PY314": "skipped"}, True),
    ({"RECORDED": "false", "FULL": "success", "PY314": "success"}, True),
    ({"RECORDED": "false", "FULL": "success", "PY314": "failure"}, False),
    ({"RECORDED": "false", "FULL": "skipped", "PY314": "skipped"}, False),
    ({"RECORDED": "false", "FULL": "failure", "PY314": "skipped"}, False),
    ({"RECORDED": "false", "FULL": "cancelled", "PY314": "skipped"}, False),
    ({"RECORDED": "", "FULL": "skipped", "PY314": "skipped"}, False),
]


def tree_tested() -> dict[str, Any]:
    return load("ci.yml")["jobs"]["tree-tested"]


def test_tree_tested_always_runs_after_the_tiers() -> None:
    workflow = load("ci.yml")
    job = tree_tested()
    assert bare(str(job["if"])) == "always()"
    callers_ = {full_tier_caller(workflow, python)[0] for python in ("3.11", "3.14")}
    assert set(needs(job)) == {"tiers", "fast-tier", *callers_}
    [step] = job["steps"]
    assert step["env"] == {
        "RECORDED": "${{ needs.tiers.outputs.recorded }}",
        "FULL": f"${{{{ needs.{full_tier_caller(workflow, '3.11')[0]}.result }}}}",
        "PY314": f"${{{{ needs.{full_tier_caller(workflow, '3.14')[0]}.result }}}}",
        "LIGHT": "${{ needs.tiers.outputs.light }}",
        "FAST": "${{ needs.fast-tier.result }}",
    }


@pytest.mark.parametrize(("env", "passes"), TREE_TESTED_CASES)
def test_tree_tested_passes_only_on_a_recorded_tree_or_a_full_pass(env: dict[str, str], passes: bool) -> None:
    [step] = tree_tested()["steps"]
    done = subprocess.run(
        ["bash", "--noprofile", "--norc", "-eo", "pipefail", "-c", step["run"]],
        env={**os.environ, **env}, check=False, capture_output=True, text=True,
    )
    assert (done.returncode == 0) is passes, done.stdout


LIGHT_CASES = [
    ({"LIGHT": "true", "FAST": "success"}, True),
    ({"LIGHT": "true", "FAST": "failure"}, False),
    ({"LIGHT": "true", "FAST": "skipped"}, False),
    ({"LIGHT": "true", "FAST": "cancelled"}, False),
    ({"LIGHT": "false", "FAST": "success"}, False),
    ({"LIGHT": "", "FAST": "success"}, False),
]


@pytest.mark.parametrize(("env", "passes"), LIGHT_CASES)
def test_tree_tested_passes_on_a_light_pass(env: dict[str, str], passes: bool) -> None:
    [step] = tree_tested()["steps"]
    env = {"RECORDED": "false", "FULL": "skipped", "PY314": "skipped", **env}
    done = subprocess.run(
        ["bash", "--noprofile", "--norc", "-eo", "pipefail", "-c", step["run"]],
        env={**os.environ, **env}, check=False, capture_output=True, text=True,
    )
    assert (done.returncode == 0) is passes, done.stdout


def test_the_tiers_gate_exports_the_light_outputs() -> None:
    outputs = load("ci.yml")["jobs"]["tiers"]["outputs"]
    assert outputs["light"] == "${{ steps.tiers.outputs.light }}"
    assert outputs["record-light"] == "${{ steps.tiers.outputs.record-light }}"


def evaluate(condition: str, values: dict[str, str], *, cancelled: bool = False) -> bool:
    """A job ``if`` with each context reference replaced by its entry in ``values``."""
    expression = re.sub(r"[A-Za-z_][\w-]*(?:\.[\w-]+)+", lambda m: repr(values[m.group(0)]), bare(condition))
    expression = expression.replace("cancelled()", str(cancelled)).replace("always()", "True")
    expression = re.sub(r"!(?!=)", " not ", expression.replace("&&", " and ").replace("||", " or "))
    return bool(eval(expression, {"__builtins__": {}}))  # noqa: S307 - our own workflow file


RECORD_BASE = {
    "needs.tiers.result": "success",
    "needs.full-tier.result": "skipped",
    "needs.full-tier-py314.result": "skipped",
    "needs.fast-tier.result": "skipped",
    "needs.tiers.outputs.full": "false",
    "needs.tiers.outputs.fast": "false",
    "needs.tiers.outputs.light": "false",
    "needs.tiers.outputs.record-light": "false",
    "needs.tiers.outputs.recorded": "false",
    "needs.tiers.outputs.py314": "false",
    "needs.tiers.outputs.key": "k",
    "github.event_name": "pull_request",
    "github.event.pull_request.head.repo.full_name": "org/repo",
    "github.repository": "org/repo",
}
LIGHT_PASS = {"needs.tiers.outputs.light": "true", "needs.fast-tier.result": "success"}
RECORDING_LIGHT_PASS = {**LIGHT_PASS, "needs.tiers.outputs.record-light": "true"}
FULL_PASS = {"needs.tiers.outputs.full": "true", "needs.full-tier.result": "success"}


@pytest.mark.parametrize(
    ("values", "records"),
    [
        ({"needs.tiers.outputs.full": "true", "needs.full-tier.result": "success"}, True),
        ({**LIGHT_PASS, "needs.tiers.outputs.record-light": "true"}, True),
        (LIGHT_PASS, False),
        ({**LIGHT_PASS, "needs.tiers.outputs.record-light": "true", "needs.fast-tier.result": "failure"}, False),
        ({**LIGHT_PASS, "needs.tiers.outputs.record-light": "true", "needs.fast-tier.result": "skipped"}, False),
        ({**LIGHT_PASS, "needs.tiers.outputs.record-light": "true", "needs.tiers.outputs.key": ""}, False),
        ({**LIGHT_PASS, "needs.tiers.outputs.record-light": "true",
          "github.event.pull_request.head.repo.full_name": "fork/repo"}, False),
        ({"needs.tiers.outputs.fast": "true", "needs.fast-tier.result": "success"}, False),
    ],
    ids=["full-pass", "light-pass-on-a-recorded-base", "light-pass-on-an-unrecorded-base", "light-failed",
         "light-skipped", "no-key", "fork", "fast-pass"],
)
def test_the_311_record_follows_a_full_pass_or_a_light_pass_on_a_recorded_base(
    values: dict[str, str], records: bool
) -> None:
    record = record_jobs(load("ci.yml"))["record-tested-tree"]
    assert "fast-tier" in needs(record)
    assert evaluate(str(record["if"]), {**RECORD_BASE, **values}) is records


@pytest.mark.parametrize("values", [FULL_PASS, RECORDING_LIGHT_PASS], ids=["full-pass", "light-pass"])
@pytest.mark.parametrize("tiers", ["failure", "cancelled", "skipped"])
def test_the_311_record_needs_a_successful_tiers_job(values: dict[str, str], tiers: str) -> None:
    cond = str(record_jobs(load("ci.yml"))["record-tested-tree"]["if"])
    assert evaluate(cond, {**RECORD_BASE, **values, "needs.tiers.result": tiers}) is False


@pytest.mark.parametrize("values", [FULL_PASS, RECORDING_LIGHT_PASS], ids=["full-pass", "light-pass"])
def test_the_311_record_never_follows_a_cancelled_run(values: dict[str, str]) -> None:
    cond = str(record_jobs(load("ci.yml"))["record-tested-tree"]["if"])
    assert evaluate(cond, {**RECORD_BASE, **values}, cancelled=True) is False


# --- the push run on main ------------------------------------------------------------------------------------------

#: Runs a job on a PR always, on a push only when `tiers` found no record; a failed `tiers` runs it (fails open).
PUSH_GUARD = "!cancelled() && (github.event_name == 'pull_request' || needs.tiers.outputs.recorded != 'true')"
PUSH_GUARDED = ("bigquery-gate",)
#: `tiers` outputs that are 'false' on a recorded tree.
TIER_SWITCHES = ("full", "fast", "py314", "light")


def condition(job: dict[str, Any]) -> str:
    return bare(str(job.get("if", "")))


def test_ci_runs_on_a_push_to_main_and_on_pull_requests_only() -> None:
    on = triggers(load("ci.yml"))
    assert set(on) == {"push", "pull_request"}
    assert on["push"] == {"branches": ["main"]}


@pytest.mark.parametrize("job_id", PUSH_GUARDED)
def test_a_non_tier_job_runs_on_a_push_only_for_an_unrecorded_tree(job_id: str) -> None:
    job = load("ci.yml")["jobs"][job_id]
    assert needs(job) == ["tiers"]
    assert condition(job) == PUSH_GUARD


@pytest.mark.parametrize("job_id", PUSH_GUARDED)
def test_the_push_guard_survives_a_failed_tiers_job(job_id: str) -> None:
    cond = condition(load("ci.yml")["jobs"][job_id])
    assert "!cancelled()" in cond
    assert "needs.tiers.outputs.recorded != 'true'" in cond


def test_a_skipped_bigquery_gate_skips_the_example() -> None:
    job = load("ci.yml")["jobs"]["bigquery-example"]
    assert set(needs(job)) == {"bigquery-gate", "bigquery-tested-tree"}
    cond = condition(job)
    values = failed_gate_values(cond, event_name="push", gate="bigquery-tested-tree")
    assert not evaluate(cond, {**values, "needs.bigquery-gate.result": "skipped", "needs.bigquery-gate.outputs.run": ""})


# --- the reusable full tier ----------------------------------------------------------------------------------------


def test_the_full_tier_is_one_reusable_definition_per_python() -> None:
    workflow = load("full-tier.yml")
    inputs = triggers(workflow)["workflow_call"]["inputs"]
    assert inputs["python-version"]["required"] is True
    assert inputs["python-version"]["type"] == "string"
    assert set(workflow["jobs"]) == {"unit-tests", "integration-tests"}
    assert matrix_axes(workflow["jobs"]["unit-tests"]) == {"shard": [1, 2, 3, 4]}
    assert not matrix_axes(workflow["jobs"]["integration-tests"])


@pytest.mark.parametrize("job_id", ["unit-tests", "integration-tests"])
@pytest.mark.parametrize("python", ["3.11", "3.14"])
def test_each_full_tier_job_sets_up_the_requested_python(job_id: str, python: str) -> None:
    workflow = load("full-tier.yml")
    job = workflow["jobs"][job_id]
    templates = [s["with"]["python-version"] for s in job["steps"] if s.get("uses") == POETRY_ENV]
    assert len(templates) == 1
    rendered = {
        render(str(templates[0]), job_contexts(workflow, job, combo, **{"python-version": python}))
        for combo in combos(job) or [{}]
    }
    assert rendered == {python}


@pytest.mark.parametrize("python", ["3.11", "3.14"])
def test_unit_artifacts_keep_their_per_python_per_shard_names(python: str) -> None:
    workflow = load("full-tier.yml")
    job = workflow["jobs"]["unit-tests"]
    templates = [s["with"]["name"] for s in job["steps"] if "upload-artifact" in s.get("uses", "")]
    names = {
        render(t, job_contexts(workflow, job, combo, **{"python-version": python}))
        for t in templates for combo in combos(job)
    }
    assert names == {f"{kind}-{python}-{shard}" for kind in ("hang-reports", "shard-durations") for shard in range(1, 5)}


def _integration_suite_command() -> str:
    """The full tier's integration command over the whole ``tests/`` tree."""
    [command] = [c for c in pytest_commands(load("full-tier.yml")["jobs"]["integration-tests"]) if "pytest tests/ " in c]
    return command


def test_the_full_tiers_integration_job_ignores_the_db_specific_suites() -> None:
    assert set(re.findall(r"--ignore[ =](\S+)", _integration_suite_command())) == gate.DB_SPECIFIC


#: Each Tier-1 server engine's workflow and job, and the engine name the composite module selects there.
COMPOSITE_ENGINE_JOBS = {"postgres": ("full-tier.yml", "integration-tests"), "mysql": ("integration-mysql.yml", "pytest"),
                         "clickhouse": ("integration-clickhouse.yml", "pytest"),
                         "tsql": ("integration-sqlserver.yml", "pytest"), "trino": ("integration-trino.yml", "pytest"),
                         "snowflake": ("integration-snowflake.yml", "snowflake-integration"),
                         "bigquery": ("ci.yml", "bigquery-example"),
                         "mariadb": ("integration-mariadb.yml", "pytest"),
                         "presto": ("integration-presto.yml", "pytest"),
                         "motherduck": ("integration-motherduck.yml", "motherduck-integration"),
                         "redshift": ("integration-redshift.yml", "redshift-integration"),
                         "oracle": ("integration-oracle.yml", "pytest"), "spark": ("integration-spark.yml", "pytest")}


def test_composite_engine_jobs_cover_every_server_engine() -> None:
    assert set(COMPOSITE_ENGINE_JOBS) == set(SERVER)


@pytest.mark.parametrize("engine", sorted(COMPOSITE_ENGINE_JOBS))
def test_each_server_engines_job_runs_the_composite_module_on_it_alone(engine: str) -> None:
    workflow, job = COMPOSITE_ENGINE_JOBS[engine]
    steps = [s for s in load(workflow)["jobs"][job]["steps"]
             if re.search(r"(?<!--ignore=)tests/integration/test_integration_composites\.py", s.get("run", ""))]
    assert [s.get("env", {}).get("SLAYER_GATE_ENGINES") for s in steps] == [engine]


def test_no_workflow_uses_the_full_tiers_old_artifact_layout() -> None:
    assert "PYTHON_VERSION" not in (WORKFLOWS / "full-tier.yml").read_text()


# --- recording and key-only gates ----------------------------------------------------------------------------------


def test_the_record_action_uploads_the_keys_artifact_for_90_days() -> None:
    action = yaml.safe_load((ROOT / RECORD_ACTION / "action.yml").read_text())
    assert action["runs"]["using"] == "composite"
    assert action["inputs"]["key"]["required"] is True
    [upload] = [s for s in action["runs"]["steps"] if str(s.get("uses", "")).startswith("actions/upload-artifact@")]
    assert upload["with"]["name"] == "tested-tree-${{ inputs.key }}"
    assert int(upload["with"]["retention-days"]) == 90


def test_the_key_gate_is_reusable() -> None:
    workflow = load("tested-tree-gate.yml")
    call = triggers(workflow)["workflow_call"]
    assert {"tier", "python-version"} <= set(call["inputs"])
    assert {"run", "key"} <= set(call["outputs"])
    [(_, job)] = workflow["jobs"].items()
    assert job["permissions"] == {"contents": "read", "actions": "read"}


def test_the_key_gate_passes_its_tier_and_python() -> None:
    [(_, job)] = load("tested-tree-gate.yml")["jobs"].items()
    contexts = {"inputs": {"tier": "integration-mysql.yml", "python-version": "3.11"}, "github": {"token": "t"}}
    args = stubbed_args(step_running(job, "expensive_ci_gate"), contexts)
    args = args[args.index("key"):]
    assert flag_values(args, "--tier") == ["integration-mysql.yml"]
    assert flag_values(args, "--python") == ["3.11"]


def all_record_jobs() -> list[tuple[str, str, dict[str, Any]]]:
    return [(name, job_id, job) for name, wf in all_workflows().items() for job_id, job in record_jobs(wf).items()]


def test_the_record_jobs_are_found() -> None:
    assert {name for name, _, _ in all_record_jobs()} == {
        "ci.yml", "nightly.yml", *DB_WORKFLOWS, "examples.yml", "graphql-core.yml", "latest-deps.yml",
        "integration-snowflake.yml", "integration-redshift.yml",
    }


@pytest.mark.parametrize(("name", "job_id", "job"), all_record_jobs(), ids=lambda v: v if isinstance(v, str) else "")
def test_a_record_job_runs_only_after_a_complete_same_repository_pass(name: str, job_id: str, job: dict[str, Any]) -> None:
    condition = bare(str(job.get("if", "")))
    assert HEAD_REPO_GUARD in condition, (name, job_id)
    assert "github.event_name != 'pull_request'" in condition, (name, job_id)
    assert "failure()" not in condition, (name, job_id)
    if not any(term in condition for term in STATUS_FUNCTIONS):
        assert not any((name, job_id, j) in OPTIONAL_TIER_JOBS for j in needs(job)), "a skipped optional job skips it"
        return  # the implicit success(): every needed job succeeded
    for needed in needs(job):
        assert f"needs.{needed}.result == 'success'" in condition, (name, job_id, needed)
        skipped_ok = f"needs.{needed}.result == 'skipped'" in condition
        assert skipped_ok is ((name, job_id, needed) in OPTIONAL_TIER_JOBS), (name, job_id, needed)


@pytest.mark.parametrize(("name", "suite"), sorted(KEY_GATED_SUITES.items()))
def test_a_key_gated_workflow_fails_on_environment_skips(name: str, suite: str) -> None:
    workflow = load(name)
    [(gate_id, _)] = callers(workflow, KEY_GATE).items()
    [(record_id, _)] = record_jobs(workflow).items()
    tested = [job for job_id, job in workflow["jobs"].items() if job_id not in (gate_id, record_id)]
    assert tested
    for job in tested:
        assert job["env"]["SLAYER_REQUIRE_LIVE_ENV"] == "1"
    source = (ROOT / suite).read_text()
    assert "skip_unavailable(" in source
    assert not re.search(r"pytest\.skip\(\s*f?[\"'](Docker|Metabase container|No 'ODBC)", source)


@pytest.mark.parametrize("name", DB_WORKFLOWS)
def test_a_db_workflow_skips_a_tree_it_recorded(name: str) -> None:
    workflow = load(name)
    [(gate_id, gate_job)] = callers(workflow, KEY_GATE).items()
    assert gate_job["with"]["tier"] == name
    assert gate_job["permissions"] == {"contents": "read", "actions": "read"}
    [(record_id, record)] = record_jobs(workflow).items()
    tested = {job_id: job for job_id, job in workflow["jobs"].items() if job_id not in (gate_id, record_id)}
    assert tested
    for job_id, job in tested.items():
        assert gate_id in needs(job), job_id
        assert f"needs.{gate_id}.outputs.run == 'true'" in bare(str(job.get("if", ""))), job_id
    assert {gate_id, *tested} <= set(needs(record))
    assert record_step(record)["with"]["key"] == f"${{{{ needs.{gate_id}.outputs.key }}}}"


@pytest.mark.parametrize(
    "name",
    ["integration-athena.yml", "integration-databricks.yml"],
)
def test_the_billed_workflows_keep_the_expensive_job_gate_only(name: str) -> None:
    workflow = load(name)
    assert callers(workflow, GATE_WORKFLOW)
    assert not callers(workflow, KEY_GATE)
    assert not record_jobs(workflow)


# --- Oracle --------------------------------------------------------------------------------------------------------

ORACLE_WORKFLOW = "integration-oracle.yml"
ORACLE_SUITE = "tests/integration/test_integration_oracle.py"
ORACLE_IMAGES = ("gvenzl/oracle-xe:18-slim-faststart", "gvenzl/oracle-xe:21-slim", "gvenzl/oracle-free:23-slim-faststart")
ORACLE_IMAGE_ENV = "SLAYER_ORACLE_IMAGE"
COMPOSITE_SUITE = "tests/integration/test_integration_composites.py"
#: The step limit of the smoke-test workflow the live suite replaced.
SMOKE_STEP_MINUTES = 30


def oracle_job() -> tuple[Workflow, dict[str, Any]]:
    workflow = load(ORACLE_WORKFLOW)
    [job] = workflow["jobs"].values()
    return workflow, job


def test_oracle_runs_nightly_and_by_hand_only() -> None:
    assert set(triggers(load(ORACLE_WORKFLOW))) == {"schedule", "workflow_dispatch"}


def test_oracle_runs_one_independent_job_per_release_image() -> None:
    workflow, job = oracle_job()
    assert job["strategy"]["fail-fast"] is False
    images = [render(str(job["env"][ORACLE_IMAGE_ENV]), job_contexts(workflow, job, combo)) for combo in combos(job)]
    assert sorted(images) == sorted(ORACLE_IMAGES)


def test_oracle_runs_the_composites_on_each_images_release() -> None:
    workflow, job = oracle_job()
    [step] = [s for s in job["steps"] if COMPOSITE_SUITE in s.get("run", "")]
    images = {image: release for release, (image, _) in ORACLE_RELEASE_IMAGES.items()}
    for combo in combos(job):
        [extra] = [i for i in job["strategy"]["matrix"]["include"] if i["image"] == combo["image"]]
        contexts = job_contexts(workflow, job, {**combo, **extra})
        assert render(str(step["env"][ORACLE_RELEASE_ENV]), contexts) == str(images[combo["image"]])


def test_the_clickhouse_composites_pull_the_gates_image_first() -> None:
    [image] = re.findall(r'ClickHouseContainer\("([^"]+)"', (ROOT / "tests/integration/_ossie_gate_servers.py").read_text())
    steps = load("integration-clickhouse.yml")["jobs"]["pytest"]["steps"]
    [suite] = [i for i, s in enumerate(steps) if COMPOSITE_SUITE in s.get("run", "")]
    assert f"docker pull {image}" in steps[suite - 1].get("run", "")


def test_oracle_fails_on_environment_skips() -> None:
    _, job = oracle_job()
    assert job["env"]["SLAYER_REQUIRE_LIVE_ENV"] == "1"
    source = (ROOT / ORACLE_SUITE).read_text()
    assert "skip_unavailable(" in source
    assert ORACLE_IMAGE_ENV in source
    assert not re.search(r"pytest\.skip\(\s*f?[\"'](Docker|Oracle container)", source)


def test_oracle_runs_its_live_suite_under_a_raised_limit() -> None:
    _, job = oracle_job()
    [command] = [c for c in pytest_commands(job) if ORACLE_SUITE in c]
    assert re.findall(r"tests/\S+\.py", command) == [ORACLE_SUITE]
    [step] = [step for step in job["steps"] if step.get("run") == command]
    assert step["timeout-minutes"] > SMOKE_STEP_MINUTES


# --- the 3.14 nightly ----------------------------------------------------------------------------------------------


def test_314_runs_nightly_behind_its_key() -> None:
    workflow = load("nightly.yml")
    caller_id, caller = full_tier_caller(workflow, "3.14")
    condition = bare(caller["if"])
    for term in ("github.event_name == 'schedule'", "github.event_name == 'workflow_dispatch'"):
        assert term in condition, condition
    [(gate_id, gate_job)] = [(i, j) for i, j in callers(workflow, KEY_GATE).items() if j["with"]["tier"] == "ci-full"]
    assert gate_id in needs(caller)
    assert f"needs.{gate_id}.outputs.run == 'true'" in condition
    assert str(gate_job["with"]["python-version"]) == "3.14"
    assert gate_job["permissions"] == {"contents": "read", "actions": "read"}
    record = record_of(workflow, f"needs.{gate_id}.outputs.key")
    assert {gate_id, caller_id} <= set(needs(record))


# --- the expensive-job gate ----------------------------------------------------------------------------------------


def test_the_gate_takes_several_job_names() -> None:
    inputs = triggers(load("expensive-job-gate.yml"))["workflow_call"]["inputs"]
    assert "jobs" in inputs
    assert "job" not in inputs


def test_the_gate_passes_each_job_name_as_its_own_argument() -> None:
    step = next(s for s in load("expensive-job-gate.yml")["jobs"]["gate"]["steps"] if s.get("id") == "gate")
    contexts = {
        "inputs": {"workflow": "ci.yml", "jobs": "snowflake-integration (1)\nbigquery-example\n"},
        "github": {"token": "t"},
    }
    args = stubbed_args(step, contexts)
    assert args[args.index("--workflow"):] == [
        "--workflow", "ci.yml", "--job", "snowflake-integration (1)", "--job", "bigquery-example",
    ]


def test_every_gate_caller_passes_jobs() -> None:
    found = {
        (name, job_id): job["with"]
        for name, wf in all_workflows().items()
        for job_id, job in wf.get("jobs", {}).items()
        if job.get("uses") == GATE_WORKFLOW
    }
    assert set(found) == BILLED_GATES
    for key, inputs in found.items():
        assert "job" not in inputs, key
        assert inputs["jobs"].strip(), key
    assert found[("ci.yml", "bigquery-gate")]["jobs"].strip() == "bigquery-example"
    assert found[("integration-snowflake.yml", "snowflake-gate")]["jobs"].strip() == "snowflake-integration"


def test_api_names_follow_the_matrix() -> None:
    job = {"strategy": {"matrix": {"python-version": ["3.14"], "shard": [1, 2]}}}
    assert api_names("unit", job) == ["unit (3.14, 1)", "unit (3.14, 2)"]
    assert api_names("integration", {}) == ["integration"]


# --- latest deps ---------------------------------------------------------------------------------------------------


def test_latest_deps_uses_the_gates_dependency_rule() -> None:
    step = step_running(load("latest-deps.yml")["jobs"]["deps-changed"], "expensive_ci_gate")
    assert "tomllib" not in step["run"]
    args = stubbed_args(step, {"github": {"token": "t"}})
    args = args[args.index("deps"):]
    assert flag_values(args, "--also") == [".github/workflows/latest-deps.yml"]


#: The grammar test files latest-deps reruns with pyparsing at its declared floor.
GRAMMAR_TEST_FILES = [
    "tests/test_syntax.py", "tests/test_dev2101_grammar_parse.py", "tests/test_legacy_grammar_corpus.py",
    "tests/test_cast_type_grammar.py", "tests/test_dev2476_formula_grammar.py", "tests/test_dev2439_window_syntax.py",
    "tests/test_list_membership_syntax.py", "tests/test_mode_b_placeholder_parse.py",
    "tests/test_syntax_literal_comparisons.py", "tests/test_dev2187_syntax_readers.py",
    "tests/test_dev1737_date_functions_parse.py", "tests/test_time_points_parse.py", "tests/test_dev2458_parse.py",
    "tests/test_grammar_reading_cost.py",
]
#: ``python -m …`` / ``pip`` / ``pytest`` print their arguments; any other python3 call runs for real.
FLOOR_STUBS = (
    'python() { if [ "$1" = -m ]; then printf "%s\\n" "$@"; else command python3 "$@"; fi; }\n'
    'pip() { printf "%s\\n" -m pip "$@"; }\npytest() { printf "%s\\n" -m pytest "$@"; }\n'
)


def floor_steps() -> list[tuple[str, int, dict[str, Any]]]:
    return [
        (job_id, index, step) for job_id, job in load("latest-deps.yml")["jobs"].items()
        for index, step in enumerate(job.get("steps", [])) if "pyparsing" in step.get("run", "")
    ]


def floor_step_args(step: dict[str, Any], *, cwd: Path) -> list[str]:
    done = subprocess.run(
        ["bash", "--noprofile", "--norc", "-eo", "pipefail", "-c", FLOOR_STUBS + step["run"]],
        cwd=cwd, check=True, capture_output=True, text=True,
    )
    return done.stdout.splitlines()


def test_latest_deps_has_one_pyparsing_floor_step_after_the_unit_tests() -> None:
    [(job_id, index, _step)] = floor_steps()
    assert job_id == "unit-test-latest-deps"
    steps = load("latest-deps.yml")["jobs"][job_id]["steps"]
    [unit] = [i for i, s in enumerate(steps) if "--shard" in s.get("run", "")]
    assert index > unit


def unpoetried_unit_jobs() -> list[tuple[str, str]]:
    """(workflow, job) pairs running the unit suite with a bare ``python -m pytest``, outside Poetry."""
    return [
        (name, job_id) for name, workflow in all_workflows().items() for job_id, job in workflow["jobs"].items()
        if any(s.get("run", "").lstrip().startswith("python -m pytest tests/") for s in job.get("steps", []))
    ]


def test_the_unpoetried_unit_jobs_are_the_fresh_resolve_jobs() -> None:
    assert sorted(unpoetried_unit_jobs()) == [("latest-deps.yml", "unit-test-latest-deps"),
                                              ("latest-deps.yml", "unit-test-sqlglot")]


@pytest.mark.parametrize(("workflow", "job_id"), unpoetried_unit_jobs())
def test_an_unpoetried_unit_job_installs_the_ci_poetry_through_pipx_first(workflow: str, job_id: str) -> None:
    steps = load(workflow)["jobs"][job_id]["steps"]
    [unit] = [i for i, s in enumerate(steps) if s.get("run", "").lstrip().startswith("python -m pytest tests/")]
    [(index, run)] = [(i, s["run"]) for i, s in enumerate(steps) if s.get("run", "").startswith("pipx install poetry")]
    assert index < unit
    pin = re.compile(r"\bpoetry==[\w.]+")
    assert pin.findall(run) == pin.findall((ROOT / POETRY_ENV / "action.yml").read_text())


def test_the_floor_step_runs_only_on_the_311_shard_1_leg() -> None:
    [(_job_id, _index, step)] = floor_steps()
    terms = {term.split("==")[0].strip(): term.split("==")[1].strip() for term in bare(step["if"]).split("&&")}
    assert terms == {"matrix.python-version": "'3.11'", "matrix.shard": "1"}


def test_the_floor_step_reads_the_floor_from_pyproject(tmp_path: Path) -> None:
    [(_job_id, _index, step)] = floor_steps()
    pyproject = (ROOT / "pyproject.toml").read_text()
    assert re.search(r'^pyparsing = ">=3\.1"$', pyproject, re.MULTILINE)
    (tmp_path / "pyproject.toml").write_text(re.sub(r'^pyparsing = ".*"$', 'pyparsing = ">=7.8.9"', pyproject,
                                                    flags=re.MULTILINE))
    args = floor_step_args(step, cwd=tmp_path)
    assert "pyparsing==7.8.9" in args[args.index("pip"):]


def test_the_floor_step_reruns_the_grammar_test_files() -> None:
    [(_job_id, _index, step)] = floor_steps()
    args = floor_step_args(step, cwd=ROOT)
    run = args[args.index("pytest") + 1:]
    assert sorted(a for a in run if a.startswith("tests/")) == sorted(GRAMMAR_TEST_FILES)
    assert all((ROOT / path).is_file() for path in GRAMMAR_TEST_FILES)


# --- latest deps: a sqlglot release per leg (the floor, or by hand one or every release) ---------------------------

LEG_RESULT = "${{ needs.unit-test-sqlglot.result }}"


def latest_deps_job(job_id: str) -> dict[str, Any]:
    return load("latest-deps.yml")["jobs"][job_id]


def test_latest_deps_takes_a_sqlglot_release_by_hand() -> None:
    sqlglot = triggers(load("latest-deps.yml"))["workflow_dispatch"]["inputs"]["sqlglot"]
    assert sqlglot["type"] == "string"
    assert sqlglot.get("required", False) is False
    assert sqlglot.get("default", "") == ""


def test_the_release_discovery_is_gated_like_the_newest_leg() -> None:
    discovery, newest = latest_deps_job("sqlglot-releases"), latest_deps_job("unit-test-latest-deps")
    assert needs(discovery) == needs(newest)
    assert condition(discovery) == condition(newest)


@pytest.mark.parametrize("request_", ["", "all", "30.25.0"], ids=["floor", "all", "one"])
def test_the_release_discovery_passes_the_input_and_the_newest_legs_pythons(request_: str, tmp_path: Path) -> None:
    job = latest_deps_job("sqlglot-releases")
    step = step_running(job, "scripts.sqlglot_releases")
    output = tmp_path / "output"
    contexts = {"inputs": {"sqlglot": request_}}
    env = {k: render(str(v), contexts) for k, v in step.get("env", {}).items()}
    done = subprocess.run(
        ["bash", "--noprofile", "--norc", "-eo", "pipefail", "-c", SHELL_STUBS + render(step["run"], contexts)],
        env={**os.environ, **env, "GITHUB_OUTPUT": str(output)}, check=True, capture_output=True, text=True,
    )
    args = [*done.stdout.splitlines(), *(output.read_text().splitlines() if output.exists() else [])]
    args = args[args.index("scripts.sqlglot_releases") + 1:]
    assert flag_values(args, "--request") == [request_]
    pythons = matrix_axes(latest_deps_job("unit-test-latest-deps"))["python-version"]
    assert flag_values(args, "--python") == [str(p) for p in pythons]
    assert job["outputs"]["legs"] == f"${{{{ steps.{step['id']}.outputs.legs }}}}"


def test_each_release_leg_runs_the_newest_legs_unit_suite() -> None:
    job, newest = latest_deps_job("unit-test-sqlglot"), latest_deps_job("unit-test-latest-deps")
    assert "sqlglot-releases" in needs(job)
    assert job["strategy"]["fail-fast"] is False
    assert job["strategy"]["matrix"]["leg"] == "${{ fromJSON(needs.sqlglot-releases.outputs.legs) }}"
    assert job["strategy"]["matrix"]["shard"] == matrix_axes(newest)["shard"]
    [setup] = [s for s in job["steps"] if str(s.get("uses", "")).startswith("actions/setup-python")]
    assert setup["with"]["python-version"] == "${{ matrix.leg.python }}"
    assert unit_pytest_commands(job) == unit_pytest_commands(newest)


def test_each_release_leg_gives_its_unit_suite_the_newest_legs_time() -> None:
    def limits(job: dict) -> list:
        return [s.get("timeout-minutes") for s in job["steps"] if "--shard" in s.get("run", "")]
    assert limits(latest_deps_job("unit-test-sqlglot")) == limits(latest_deps_job("unit-test-latest-deps"))


def test_each_release_leg_installs_its_release_after_the_fresh_resolve() -> None:
    runs = [s.get("run", "") for s in latest_deps_job("unit-test-sqlglot")["steps"]]
    [resolve] = [i for i, r in enumerate(runs) if 'pip install ".[all]"' in r]
    [pin] = [i for i, r in enumerate(runs) if '"sqlglot[c]==${{ matrix.leg.sqlglot }}"' in r]
    [unit] = [i for i, r in enumerate(runs) if "--shard" in r]
    assert resolve <= pin < unit
    assert "--only-binary :all:" in runs[pin]


def test_the_release_summary_runs_whenever_legs_were_discovered() -> None:
    job = latest_deps_job("sqlglot-summary")
    assert {"sqlglot-releases", "unit-test-sqlglot"} <= set(needs(job))
    values = Values({"needs.sqlglot-releases.result": "success", "needs.unit-test-sqlglot.result": "failure"})
    assert evaluate(condition(job), values) is True
    assert evaluate(condition(job), Values({**values, "needs.sqlglot-releases.result": "skipped"})) is False


@pytest.mark.parametrize(("result", "passes"), [("success", True), ("failure", False), ("cancelled", False),
                                                ("skipped", False)])
def test_the_release_summary_fails_unless_every_leg_passed(result: str, passes: bool) -> None:
    ran = []
    for step in latest_deps_job("sqlglot-summary")["steps"]:
        if "run" not in step:
            continue
        script = step["run"].replace(LEG_RESULT, result)
        env = {k: str(v).replace(LEG_RESULT, result) for k, v in step.get("env", {}).items()}
        assert "${{" not in script + "".join(env.values()), step
        done = subprocess.run(["bash", "--noprofile", "--norc", "-eo", "pipefail", "-c", script],
                              env={**os.environ, **env}, capture_output=True, text=True)
        ran.append(done.returncode == 0)
    assert ran
    assert all(ran) is passes


def test_latest_deps_records_only_after_every_release_leg_passed() -> None:
    assert "sqlglot-summary" in needs(latest_deps_job("record-tested-tree"))


# --- Snowflake triggers --------------------------------------------------------------------------------------------


def test_snowflake_runs_on_main_only_for_its_pull_request_paths() -> None:
    on = triggers(load("integration-snowflake.yml"))
    assert on["push"]["branches"] == ["main"]
    assert "slayer/sql/dialects/snowflake.py" in on["pull_request"]["paths"]
    assert on["push"]["paths"] == on["pull_request"]["paths"]


def test_snowflake_runs_nightly_in_the_ossie_nightly_slot_and_on_demand() -> None:
    on = triggers(load("integration-snowflake.yml"))
    ossie_crons = [entry["cron"] for entry in triggers(load("ossie-compliance.yml"))["schedule"]]
    assert [entry["cron"] for entry in on["schedule"]] == [ossie_crons[0]]
    minute, hour, *rest = ossie_crons[0].split()
    # Once a day: a single minute and hour, every day.
    assert minute.isdigit(), ossie_crons[0]
    assert hour.isdigit(), ossie_crons[0]
    assert rest == ["*", "*", "*"], ossie_crons[0]
    assert "workflow_dispatch" in on


# --- Redshift ------------------------------------------------------------------------------------------------------

REDSHIFT = "integration-redshift.yml"
REDSHIFT_SECRETS = {f"SLAYER_REDSHIFT_{k}": f"${{{{ secrets.REDSHIFT_{k} }}}}" for k in ("HOST", "USER", "PASSWORD")}
REDSHIFT_SKIP = "steps.gate.outputs.skip != 'true'"


def test_redshift_runs_on_main_and_pull_requests_for_its_paths() -> None:
    on = triggers(load(REDSHIFT))
    assert on["push"]["branches"] == ["main"]
    assert on["pull_request"]["branches"] == ["**"]
    assert {"slayer/sql/dialects/redshift.py", "tests/integration/test_integration_redshift.py",
            f".github/workflows/{REDSHIFT}"} <= set(on["pull_request"]["paths"])
    assert on["push"]["paths"] == on["pull_request"]["paths"]


def test_redshift_runs_nightly_in_the_ossie_nightly_slot_and_on_demand() -> None:
    on = triggers(load(REDSHIFT))
    ossie_crons = [entry["cron"] for entry in triggers(load("ossie-compliance.yml"))["schedule"]]
    assert [entry["cron"] for entry in on["schedule"]] == [ossie_crons[0]]
    assert "workflow_dispatch" in on


def test_redshift_is_gated_as_a_billed_workflow() -> None:
    jobs = load(REDSHIFT)["jobs"]
    assert jobs["redshift-gate"]["with"] == {"workflow": REDSHIFT, "jobs": "redshift-integration"}
    suite = jobs["redshift-integration"]
    assert "redshift-gate" in needs(suite)
    condition = bare(str(suite["if"]))
    assert "needs.redshift-gate.outputs.run == 'true'" in condition
    assert HEAD_REPO_GUARD in condition


def test_redshift_skips_without_its_secrets_and_requires_them_when_present() -> None:
    steps = load(REDSHIFT)["jobs"]["redshift-integration"]["steps"]
    [gate] = [step for step in steps if step.get("id") == "gate"]
    assert gate["env"] == REDSHIFT_SECRETS
    assert "skip=true" in gate["run"]
    assert "skip=false" in gate["run"]
    [install] = [step for step in steps if step.get("uses") == POETRY_ENV]
    assert install["if"] == REDSHIFT_SKIP
    assert "install-args" not in install["with"]  # the default: the gate helper imports every driver
    [suite] = [step for step in steps if "tests/integration/test_integration_redshift.py" in step.get("run", "")]
    assert suite["if"] == REDSHIFT_SKIP
    assert suite["env"] == {**REDSHIFT_SECRETS, "SLAYER_REDSHIFT_REQUIRED": "1"}
    assert "tests/integration/test_integration_redshift.py" in suite["run"]
    assert "-m integration" in suite["run"]


# --- MotherDuck --------------------------------------------------------------------------------------------------

MOTHERDUCK = "integration-motherduck.yml"
MOTHERDUCK_TOKEN = "${{ secrets.SLAYER_MOTHERDUCK_TOKEN }}"
MOTHERDUCK_JOB = "motherduck-integration"
ENGINE_SETUP = ROOT / ".github" / "actions" / "engine-setup" / "action.yml"


def test_motherduck_runs_nightly_and_by_hand_only() -> None:
    on = triggers(load(MOTHERDUCK))
    assert set(on) == {"schedule", "workflow_dispatch"}
    [cron] = [entry["cron"] for entry in on["schedule"]]
    minute, hour, *rest = cron.split()
    assert minute.isdigit(), cron
    assert hour.isdigit(), cron
    assert rest == ["*", "*", "*"], cron
    assert MOTHERDUCK not in pr_workflows()


def test_motherduck_has_no_billing_gate() -> None:
    workflow = load(MOTHERDUCK)
    assert not callers(workflow, GATE_WORKFLOW)
    suite = workflow["jobs"][MOTHERDUCK_JOB]
    assert "needs" not in suite
    assert "if" not in suite


def _fails_without(script: str, *, env: dict[str, str]) -> bool:
    return subprocess.run(["bash", "-euo", "pipefail", "-c", script], env={"PATH": os.environ["PATH"], **env},
                          capture_output=True, check=False, timeout=30).returncode != 0


def test_motherduck_fails_without_its_token() -> None:
    steps = load(MOTHERDUCK)["jobs"][MOTHERDUCK_JOB]["steps"]
    assert all("if" not in step for step in steps)
    assert not [step for step in steps if step.get("id") == "gate"]
    [check] = [step for step in steps if step.get("env", {}).get("SLAYER_MOTHERDUCK_TOKEN") and "pytest" not in
               step.get("run", "")]
    assert check["env"]["SLAYER_MOTHERDUCK_TOKEN"] == MOTHERDUCK_TOKEN
    assert _fails_without(check["run"], env={"SLAYER_MOTHERDUCK_TOKEN": ""})
    assert not _fails_without(check["run"], env={"SLAYER_MOTHERDUCK_TOKEN": "t"})
    [install] = [step for step in steps if step.get("uses") == POETRY_ENV]
    assert "install-args" not in install["with"]  # the default: the gate helper imports every driver
    [suite] = [step for step in steps if "tests/integration/test_integration_motherduck.py" in step.get("run", "")]
    assert suite["env"] == {
        "SLAYER_MOTHERDUCK_TOKEN": MOTHERDUCK_TOKEN,
        "SLAYER_MOTHERDUCK_REGION": "${{ vars.SLAYER_MOTHERDUCK_REGION }}",
        "SLAYER_MOTHERDUCK_DATABASE": "${{ vars.SLAYER_MOTHERDUCK_DATABASE }}",
        "SLAYER_MOTHERDUCK_REQUIRED": "1",
    }
    assert "tests/integration/test_integration_motherduck.py" in suite["run"]
    assert "-m integration" in suite["run"]


def test_no_pull_request_workflow_reads_the_motherduck_token() -> None:
    """Spec scenario: MotherDuck runs on the schedule only."""
    assert [name for name in pr_workflows() if "SLAYER_MOTHERDUCK_TOKEN" in (WORKFLOWS / name).read_text()] == []


def _engine_setup() -> dict[str, Any]:
    return yaml.safe_load(ENGINE_SETUP.read_text(encoding="utf-8"))


def test_engine_setup_takes_motherduck() -> None:
    inputs = _engine_setup()["inputs"]
    assert "motherduck" in inputs["engine"]["description"]
    assert inputs["motherduck-token"]["default"] == ""


def test_engine_setup_fails_on_motherduck_without_its_token(tmp_path: Path) -> None:
    [check] = [step for step in _engine_setup()["runs"]["steps"]
               if step.get("if") == "inputs.engine == 'motherduck'" and "run" in step]
    assert set(check["env"].values()) == {"${{ inputs.motherduck-token }}"}
    github_env = {"GITHUB_ENV": str(tmp_path / "env")}
    assert _fails_without(check["run"], env={**github_env, **dict.fromkeys(check["env"], "")})
    assert not _fails_without(check["run"], env={**github_env, **dict.fromkeys(check["env"], "t")})


# --- pytest distribution -------------------------------------------------------------------------------------------


@pytest.mark.parametrize(("workflow", "job_id"), [("full-tier.yml", "unit-tests"), ("latest-deps.yml", "unit-test-latest-deps")])
def test_unit_shards_use_worksteal(workflow: str, job_id: str) -> None:
    commands = unit_pytest_commands(load(workflow)["jobs"][job_id])
    assert len(commands) == 1
    assert re.search(r"--dist[ =]worksteal\b", commands[0]), commands[0]


def test_the_integration_job_keeps_loadscope() -> None:
    command = _integration_suite_command()
    assert re.search(r"--dist[ =]loadscope\b", command), command


# --- the nightly tier ----------------------------------------------------------------------------------------------

NIGHTLY = "nightly.yml"
NIGHTLY_GROUPS = ("upgrade-corpus", "hang-watchdog", "release-gate", "sqlite-twins", "evals-agents")
#: The gate paths design D2 names literally (the rest are named by role).
NIGHTLY_GATE_PATHS = (
    "slayer/storage/", "tests/fixtures/upgrade/",
    "tests/_hang_watchdog.py", "tests/_sharding.py", ".github/workflows/ci.yml", "pyproject.toml", "poetry.lock",
    "scripts/release_gate.py", "scripts/doc_examples.py", "README.md", "publish", "slayer/cli/", "slayer/mcp/",
    "slayer/demo/",
)


def test_the_unit_run_leaves_the_nightly_tier_out() -> None:
    [command] = unit_pytest_commands(load("full-tier.yml")["jobs"]["unit-tests"])
    assert '-m "not integration and not nightly"' in command, command


def test_the_unit_run_uploads_per_test_durations() -> None:
    job = load("full-tier.yml")["jobs"]["unit-tests"]
    [command] = unit_pytest_commands(job)
    match = re.search(r'--store-test-durations[ =]"?\$RUNNER_TEMP/([^"\s]+)"?', command)
    assert match, command
    uploads = [s for s in job["steps"] if str(s.get("with", {}).get("name", "")).startswith("shard-durations-")]
    assert len(uploads) == 1
    assert match.group(1) in str(uploads[0]["with"]["path"])


def test_the_nightly_tier_runs_on_schedule_dispatch_and_pull_requests() -> None:
    on = triggers(load(NIGHTLY))
    assert {"schedule", "workflow_dispatch", "pull_request"} <= set(on)
    assert "merge_group" not in on


def test_the_changes_job_sees_the_whole_history() -> None:
    steps = load(NIGHTLY)["jobs"]["changes"]["steps"]
    checkouts = [s for s in steps if str(s.get("uses", "")).startswith("actions/checkout")]
    assert [s.get("with", {}).get("fetch-depth") for s in checkouts] == [0]
    assert "github.event.pull_request.base.sha" in yaml.safe_dump(load(NIGHTLY)["jobs"]["changes"])


@pytest.mark.parametrize("group", NIGHTLY_GROUPS)
def test_each_group_runs_on_schedule_dispatch_or_its_paths(group: str) -> None:
    job = load(NIGHTLY)["jobs"][group]
    assert "changes" in needs(job)
    condition = bare(str(job.get("if", "")))
    for term in ("schedule", "workflow_dispatch", "needs.changes.outputs"):
        assert term in condition, condition
    commands = pytest_commands(job)
    assert commands
    assert all(re.search(r"-m [\"']?[^\"']*\bnightly\b", c) for c in commands), commands


@pytest.mark.parametrize("group", NIGHTLY_GROUPS)
def test_each_group_uploads_per_test_durations(group: str) -> None:
    job = load(NIGHTLY)["jobs"][group]
    [command] = pytest_commands(job)
    match = re.search(r'--store-test-durations[ =]"?\$RUNNER_TEMP/([^"\s]+)"?', command)
    assert match, command
    uploads = [s for s in job["steps"] if str(s.get("with", {}).get("name", "")) == f"nightly-durations-{group}"]
    assert len(uploads) == 1
    assert match.group(1) in str(uploads[0]["with"]["path"])


@pytest.mark.parametrize("path", NIGHTLY_GATE_PATHS)
def test_the_named_gate_paths_are_watched(path: str) -> None:
    assert path in (WORKFLOWS / NIGHTLY).read_text()


def gate_paths(group: str) -> list[str]:
    script = step_running(load(NIGHTLY)["jobs"]["changes"], f"gate {group}")["run"]
    match = re.search(rf"gate {group}((?:[^\n]*\\\n)*[^\n]*)", script)
    assert match, script
    return [token for token in match.group(1).split() if token != "\\"]


def test_the_hang_watchdog_group_watches_the_full_tier() -> None:
    assert ".github/workflows/full-tier.yml" in gate_paths("hang-watchdog")


@pytest.mark.parametrize(("workflow", "job_id"), [("full-tier.yml", "unit-tests"), ("latest-deps.yml", "unit-test-latest-deps"),
                                             ("latest-deps.yml", "unit-test-sqlglot")])
def test_hang_reports_print_through_the_watchdogs_helper(
    workflow: str, job_id: str, monkeypatch: pytest.MonkeyPatch,
) -> None:
    [step] = [s for s in load(workflow)["jobs"][job_id]["steps"] if s.get("name") == "Print hang reports"]
    monkeypatch.setenv("RUNNER_TEMP", "/runner-temp")
    assert stubbed_args(step, {}) == ["-m", "tests._hang_watchdog", "print", "/runner-temp/hang-reports"]
    assert "cat " not in step["run"]


@pytest.mark.parametrize("path", [".github/workflows/nightly.yml", ".github/workflows/ci.yml",
                                  ".github/workflows/README.md"])
def test_no_workflow_names_the_retired_sqlglot_latest_job(path: str) -> None:
    assert "sqlglot-latest" not in (ROOT / path).read_text()


# --- Spark ---------------------------------------------------------------------------------------------------------

SPARK = "integration-spark.yml"
SPARK_SUITE = "tests/integration/test_integration_spark.py"
SPARK_IMAGES = ["apache/spark:3.5.10", "apache/spark:4.3.0"]


def spark_job() -> dict[str, Any]:
    [job] = load(SPARK)["jobs"].values()
    return job


def spark_suite_env(job: dict[str, Any], combo: dict[str, Any]) -> dict[str, str]:
    """The environment one matrix job's suite step runs under."""
    workflow = load(SPARK)
    contexts = job_contexts(workflow, job, combo)
    env = {**workflow.get("env", {}), **job.get("env", {}), **step_running(job, SPARK_SUITE).get("env", {})}
    return {name: render(str(value), contexts, strict=False) for name, value in env.items()}


def test_spark_runs_nightly_and_by_hand_only() -> None:
    """Spec: database/execution › Not on pull requests."""
    on = triggers(load(SPARK))
    assert set(on) == {"schedule", "workflow_dispatch"}
    assert SPARK not in pr_workflows()


def test_spark_runs_one_job_per_server_version() -> None:
    """Spec: database/execution › Both versions run."""
    job = spark_job()
    matrix = job["strategy"]["matrix"]
    assert "include" not in matrix, matrix  # combos would not see it
    assert "exclude" not in matrix, matrix
    images = [spark_suite_env(job, combo)["SLAYER_SPARK_IMAGE"] for combo in combos(job)]
    assert images == [combo["image"] for combo in combos(job)]
    assert sorted(images) == SPARK_IMAGES
    assert len(combos(job)) == len(SPARK_IMAGES)


def test_spark_fails_on_environment_skips() -> None:
    """Spec: database/execution › A missing environment fails the run."""
    job = spark_job()
    for combo in combos(job):
        assert spark_suite_env(job, combo).get("SLAYER_REQUIRE_LIVE_ENV") == "1"
    source = (ROOT / SPARK_SUITE).read_text()
    assert "skip_unavailable(" in source
    assert "importorskip" not in source
    assert not re.search(r"pytest\.skip\(\s*f?[\"']Docker", source)


def test_spark_checks_the_driver_before_the_suite() -> None:
    """Spec: database/execution › A missing environment fails the run."""
    steps = spark_job()["steps"]
    check = step_running(spark_job(), "impala.dbapi")
    assert "python -c" in check["run"]
    assert "import" in check["run"]
    assert steps.index(check) < steps.index(step_running(spark_job(), SPARK_SUITE))


# --- per-job records: lint, type-check, the nightly groups, the outside-input and billed workflows -----------------


class Values(dict):
    """Context values for ``evaluate``; a condition reading anything unlisted fails naming it."""

    def __missing__(self, key: str) -> str:
        raise AssertionError(f"the condition reads {key}, which this test gives no value")


SAME_REPO = {"github.event.pull_request.head.repo.full_name": "org/repo", "github.repository": "org/repo"}
FORK = {"github.event.pull_request.head.repo.full_name": "fork/repo"}
PER_JOB = {"lint": ("key-lint", "lint-recorded"), "type-check": ("key-type-check", "type-check-recorded")}


def key_gate(workflow: Workflow, tier: str) -> tuple[str, dict[str, Any]]:
    """The tested-tree gate of ``tier``: Python 3.11, with the permissions its lookup needs."""
    [(gate_id, job)] = [(i, j) for i, j in callers(workflow, KEY_GATE).items() if j["with"]["tier"] == tier]
    assert str(job["with"]["python-version"]) == "3.11"
    assert job["permissions"] == {"contents": "read", "actions": "read"}
    return gate_id, job


def record_of(workflow: Workflow, key: str) -> dict[str, Any]:
    """The record job uploading ``key`` (a ``needs.<job>.outputs.<name>`` reference)."""
    [job] = [j for j in record_jobs(workflow).values() if record_step(j)["with"]["key"] == f"${{{{ {key} }}}}"]
    return job


def check_record(record: dict[str, Any], *, key: str, passed: dict[str, str], events: tuple[str, ...]) -> None:
    """``record`` records after ``passed`` (every needed job's result) on each of ``events``, and on nothing less."""
    cond = condition(record)
    base = Values({**SAME_REPO, **passed, key: "k"})
    for event in events:
        assert evaluate(cond, {**base, "github.event_name": event}) is True, event
    pr = {**base, "github.event_name": "pull_request"}
    assert evaluate(cond, pr, cancelled=True) is False
    assert evaluate(cond, {**pr, key: ""}) is False
    assert evaluate(cond, {**pr, **FORK}) is False
    for job_result in passed:
        for result in ("failure", "skipped", "cancelled"):
            assert evaluate(cond, {**pr, job_result: result}) is False, (job_result, result)


def test_the_tiers_gate_exports_the_lint_and_type_check_records() -> None:
    outputs = load("ci.yml")["jobs"]["tiers"]["outputs"]
    for name in ("key-lint", "lint-recorded", "key-type-check", "type-check-recorded"):
        assert outputs[name] == f"${{{{ steps.tiers.outputs.{name} }}}}"


@pytest.mark.parametrize(("recorded", "runs"), [("true", False), ("false", True), ("", True)],
                         ids=["recorded", "unrecorded", "tiers-failed"])
@pytest.mark.parametrize("event_name", ["pull_request", "push"])
@pytest.mark.parametrize("job_id", PER_JOB)
def test_lint_and_type_check_skip_exactly_a_tree_with_their_own_record(
    job_id: str, event_name: str, recorded: str, runs: bool,
) -> None:
    job = load("ci.yml")["jobs"][job_id]
    assert needs(job) == ["tiers"]
    values = Values({"github.event_name": event_name, "needs.tiers.outputs.recorded": "true",
                     f"needs.tiers.outputs.{PER_JOB[job_id][1]}": recorded})
    assert evaluate(condition(job), values) is runs
    assert evaluate(condition(job), values, cancelled=True) is False


@pytest.mark.parametrize("job_id", PER_JOB)
def test_lint_and_type_check_record_their_own_pass(job_id: str) -> None:
    key = f"needs.tiers.outputs.{PER_JOB[job_id][0]}"
    record = record_of(load("ci.yml"), key)
    assert {"tiers", job_id} <= set(needs(record))
    passed = {f"needs.{n}.result": "success" for n in needs(record)}
    check_record(record, key=key, passed=passed, events=("pull_request", "push"))


#: (workflow, billed job, its expensive-job gate, its tested-tree tier).
BILLED_KEYED = [
    ("ci.yml", "bigquery-example", "bigquery-gate", "bigquery-example"),
    ("integration-snowflake.yml", "snowflake-integration", "snowflake-gate", "integration-snowflake.yml"),
    ("integration-redshift.yml", "redshift-integration", "redshift-gate", "integration-redshift.yml"),
]


def billed_values(billed_gate: str, gate_id: str, *, event_name: str = "pull_request", run: str = "true") -> Values:
    return Values({
        **SAME_REPO, "github.event_name": event_name,
        f"needs.{billed_gate}.result": "success", f"needs.{billed_gate}.outputs.run": "true",
        f"needs.{gate_id}.result": "success", f"needs.{gate_id}.outputs.run": run,
    })


@pytest.mark.parametrize(("name", "job_id", "billed_gate", "tier"), BILLED_KEYED)
def test_a_billed_pull_request_run_skips_a_tree_it_passed(name: str, job_id: str, billed_gate: str, tier: str) -> None:
    workflow = load(name)
    gate_id, _ = key_gate(workflow, tier)
    job = workflow["jobs"][job_id]
    assert {billed_gate, gate_id} <= set(needs(job))
    cond = condition(job)
    assert evaluate(cond, billed_values(billed_gate, gate_id)) is True
    assert evaluate(cond, billed_values(billed_gate, gate_id, run="false")) is False
    assert evaluate(cond, {**billed_values(billed_gate, gate_id), f"needs.{billed_gate}.outputs.run": "false"}) is False
    skipped_gate = {f"needs.{gate_id}.result": "skipped", f"needs.{gate_id}.outputs.run": ""}
    assert evaluate(cond, {**billed_values(billed_gate, gate_id), **skipped_gate}) is False


@pytest.mark.parametrize(("name", "job_id", "billed_gate", "tier"), BILLED_KEYED)
def test_a_billed_run_off_a_pull_request_never_reads_the_key(name: str, job_id: str, billed_gate: str, tier: str) -> None:
    workflow = load(name)
    gate_id, _ = key_gate(workflow, tier)
    cond = condition(workflow["jobs"][job_id])
    for event in set(triggers(workflow)) - {"pull_request"}:
        assert evaluate(cond, billed_values(billed_gate, gate_id, event_name=event, run="false")) is True, event


@pytest.mark.parametrize(("name", "job_id", "billed_gate", "tier"), BILLED_KEYED)
def test_a_billed_job_records_its_pass(name: str, job_id: str, billed_gate: str, tier: str) -> None:
    workflow = load(name)
    gate_id, _ = key_gate(workflow, tier)
    key = f"needs.{gate_id}.outputs.key"
    record = record_of(workflow, key)
    assert {gate_id, job_id} <= set(needs(record))
    check_record(record, key=key, passed={f"needs.{n}.result": "success" for n in needs(record)},
                 events=("pull_request", "push"))


@pytest.mark.parametrize(("name", "job_id", "billed_gate", "tier"), BILLED_KEYED)
def test_a_billed_record_needs_the_suite_to_have_run(name: str, job_id: str, billed_gate: str, tier: str) -> None:
    """A run without the secrets succeeds without running the suite, so it records nothing."""
    workflow = load(name)
    gate_id, _ = key_gate(workflow, tier)
    record = record_of(workflow, f"needs.{gate_id}.outputs.key")
    assert bare(str(record_step(record).get("if", ""))) == f"needs.{job_id}.outputs.ran == 'true'"
    assert workflow["jobs"][job_id]["outputs"]["ran"] == "${{ steps.gate.outputs.skip == 'false' }}"


def nightly_values(group: str, gate_id: str, *, event_name: str, hit: str = "true", run: str = "true",
                   gate: str = "success") -> Values:
    return Values({"github.event_name": event_name, "needs.changes.result": "success",
                   f"needs.changes.outputs.{group}": hit, f"needs.{gate_id}.result": gate,
                   f"needs.{gate_id}.outputs.run": run})


def nightly_gate(group: str) -> str:
    gate_id, gate_job = key_gate(load(NIGHTLY), f"nightly-{group}")
    assert "changes" in needs(gate_job)
    assert gate_id in needs(load(NIGHTLY)["jobs"][group])
    return gate_id


@pytest.mark.parametrize("group", NIGHTLY_GROUPS)
def test_each_nightly_gate_runs_only_when_its_group_would(group: str) -> None:
    gate_id = nightly_gate(group)
    cond = condition(load(NIGHTLY)["jobs"][gate_id])
    assert evaluate(cond, nightly_values(group, gate_id, event_name="pull_request")) is True
    assert evaluate(cond, nightly_values(group, gate_id, event_name="pull_request", hit="false")) is False
    for event in ("schedule", "workflow_dispatch"):
        assert evaluate(cond, nightly_values(group, gate_id, event_name=event, hit="false")) is True


@pytest.mark.parametrize(("hit", "run", "gate", "runs"), [
    ("true", "true", "success", True), ("true", "false", "success", False), ("false", "true", "success", False),
    ("true", "", "skipped", False), ("true", "", "failure", False),
], ids=["hit-unrecorded", "hit-recorded", "missed", "gate-skipped", "gate-failed"])
@pytest.mark.parametrize("group", NIGHTLY_GROUPS)
def test_a_pull_request_runs_a_nightly_group_on_its_paths_unless_recorded(
    group: str, hit: str, run: str, gate: str, runs: bool,
) -> None:
    gate_id = nightly_gate(group)
    values = nightly_values(group, gate_id, event_name="pull_request", hit=hit, run=run, gate=gate)
    assert evaluate(condition(load(NIGHTLY)["jobs"][group]), values) is runs


@pytest.mark.parametrize(("run", "runs"), [("true", True), ("false", False)], ids=["unrecorded", "recorded"])
@pytest.mark.parametrize("event_name", ["schedule", "workflow_dispatch"])
@pytest.mark.parametrize("group", NIGHTLY_GROUPS)
def test_a_scheduled_or_by_hand_run_skips_a_deterministic_group_it_passed(
    group: str, event_name: str, run: str, runs: bool,
) -> None:
    gate_id = nightly_gate(group)
    values = nightly_values(group, gate_id, event_name=event_name, hit="false", run=run)
    assert evaluate(condition(load(NIGHTLY)["jobs"][group]), values) is runs


@pytest.mark.parametrize("group", NIGHTLY_GROUPS)
def test_each_nightly_group_records_its_pass(group: str) -> None:
    gate_id = nightly_gate(group)
    key = f"needs.{gate_id}.outputs.key"
    record = record_of(load(NIGHTLY), key)
    assert {gate_id, group} <= set(needs(record))
    check_record(record, key=key, passed={f"needs.{n}.result": "success" for n in needs(record)},
                 events=("pull_request", "schedule", "workflow_dispatch"))


#: Workflows whose result depends on input outside the tree, and the job each runs.
OUTSIDE_INPUT = {"examples.yml": "verify-example", "graphql-core.yml": "graphql-core",
                 "latest-deps.yml": "unit-test-latest-deps"}


def outside_values(name: str, gate_id: str, *, event_name: str, run: str, gate: str = "success") -> Values:
    values = Values({"github.event_name": event_name, f"needs.{gate_id}.result": gate,
                     f"needs.{gate_id}.outputs.run": run})
    if name == "latest-deps.yml":
        values.update({"needs.deps-changed.result": "success", "needs.deps-changed.outputs.run": "true"})
    return values


def outside_gate(name: str) -> str:
    gate_id, _ = key_gate(load(name), name)
    assert gate_id in needs(load(name)["jobs"][OUTSIDE_INPUT[name]])
    return gate_id


@pytest.mark.parametrize(("run", "gate", "runs"), [
    ("true", "success", True), ("false", "success", False), ("", "skipped", False),
], ids=["unrecorded", "recorded", "gate-skipped"])
@pytest.mark.parametrize("name", OUTSIDE_INPUT)
def test_an_outside_input_pull_request_run_skips_a_tree_it_passed(name: str, run: str, gate: str, runs: bool) -> None:
    gate_id = outside_gate(name)
    values = outside_values(name, gate_id, event_name="pull_request", run=run, gate=gate)
    assert evaluate(condition(load(name)["jobs"][OUTSIDE_INPUT[name]]), values) is runs


@pytest.mark.parametrize("name", OUTSIDE_INPUT)
def test_an_outside_input_run_off_a_pull_request_never_skips_on_a_record(name: str) -> None:
    workflow = load(name)
    gate_id = outside_gate(name)
    cond = condition(workflow["jobs"][OUTSIDE_INPUT[name]])
    events = set(triggers(workflow)) - {"pull_request"}
    assert events
    for event in events:
        assert evaluate(cond, outside_values(name, gate_id, event_name=event, run="false")) is True, event


def test_latest_deps_still_runs_only_on_a_dependency_change() -> None:
    gate_id = outside_gate("latest-deps.yml")
    values = {**outside_values("latest-deps.yml", gate_id, event_name="pull_request", run="true"),
              "needs.deps-changed.outputs.run": "false"}
    assert evaluate(condition(load("latest-deps.yml")["jobs"]["unit-test-latest-deps"]), Values(values)) is False


@pytest.mark.parametrize("name", OUTSIDE_INPUT)
def test_an_outside_input_workflow_records_its_whole_pass(name: str) -> None:
    workflow = load(name)
    gate_id = outside_gate(name)
    key = f"needs.{gate_id}.outputs.key"
    record = record_of(workflow, key)
    job_id = OUTSIDE_INPUT[name]
    assert {gate_id, job_id} <= set(needs(record))
    check_record(record, key=key, passed={f"needs.{n}.result": "success" for n in needs(record)},
                 events=tuple(triggers(workflow)))


# --- the structural law: a PR push of a passed tree runs only deciding jobs ------------------------------------------

DECIDING = {"changes", "tiers", "deps-changed", "tree-tested"}


def deciding(workflow: Workflow, job_id: str) -> bool:
    job = workflow["jobs"][job_id]
    return job_id in DECIDING or job.get("uses") in (KEY_GATE, GATE_WORKFLOW) or job_id in record_jobs(workflow)


def passed_tree_values(workflow: Workflow, *, event_name: str) -> Values:
    """Every deciding job's outputs on a tree each job already passed; billed gates allow their jobs."""
    values = Values({**SAME_REPO, "github.event_name": event_name, "github.event.action": "synchronize",
                     "github.event.label.name": ""})
    for job_id, job in workflow["jobs"].items():
        outputs = job.get("outputs", {})
        if job.get("uses") == KEY_GATE:
            values.update({f"needs.{job_id}.outputs.run": "false", f"needs.{job_id}.outputs.key": "k"})
        elif job.get("uses") == GATE_WORKFLOW:
            values[f"needs.{job_id}.outputs.run"] = "true"
        elif job_id == "tiers":
            for name in outputs:
                found = ("true" if name.endswith("recorded") else "k" if name.startswith("key")
                         else "false" if name in (*TIER_SWITCHES, "record-light") else "")
                values[f"needs.tiers.outputs.{name}"] = found
        elif job_id == "changes":
            values.update({f"needs.changes.outputs.{name}": "true" for name in outputs})
        elif job_id == "deps-changed":
            values["needs.deps-changed.outputs.run"] = "true"
    return values


def _ordered(jobs: dict[str, dict[str, Any]]) -> list[str]:
    done: list[str] = []

    def visit(job_id: str) -> None:
        if job_id not in done:
            for needed in needs(jobs[job_id]):
                visit(needed)
            done.append(job_id)

    for job_id in jobs:
        visit(job_id)
    return done


def running_jobs(workflow: Workflow, *, event_name: str) -> list[str]:
    """The jobs that are not deciding jobs and still run on ``event_name`` for a tree every job already passed."""
    values = passed_tree_values(workflow, event_name=event_name)
    jobs = workflow["jobs"]
    skipped: set[str] = set()
    for job_id in _ordered(jobs):
        needed = needs(jobs[job_id])
        values.update({f"needs.{n}.result": "skipped" if n in skipped else "success" for n in needed})
        cond = condition(jobs[job_id])
        implicit_success = not any(term in cond for term in STATUS_FUNCTIONS)
        if (implicit_success and set(needed) & skipped) or (cond and not evaluate(cond, values)):
            skipped.add(job_id)
    return sorted(j for j in jobs if j not in skipped and not deciding(workflow, j))


LAW_CASES = [*((name, "pull_request") for name in pr_workflows()), ("ci.yml", "push")]


@pytest.mark.parametrize(("name", "event_name"), LAW_CASES, ids=[f"{n}-{e}" for n, e in LAW_CASES])
def test_a_push_of_a_passed_tree_runs_only_deciding_jobs(name: str, event_name: str) -> None:
    assert running_jobs(load(name), event_name=event_name) == []


def test_the_law_finds_the_jobs_a_passed_tree_still_runs() -> None:
    gated = "needs.tested-tree.result == 'success' && needs.tested-tree.outputs.run == 'true'"
    workflow: Workflow = {"jobs": {
        "tested-tree": {"uses": KEY_GATE},
        "guarded": {"needs": "tested-tree", "if": gated},
        "after-guarded": {"needs": "guarded"},
        "always-after-guarded": {"needs": "guarded", "if": "always()"},
        "free": {"runs-on": "ubuntu-latest"},
        "pr-only": {"if": "github.event_name == 'pull_request'"},
        "record": {"needs": ["tested-tree", "guarded"], "steps": [{"uses": RECORD_ACTION}]},
    }}
    assert running_jobs(workflow, event_name="pull_request") == ["always-after-guarded", "free", "pr-only"]


OUTSIDE_INPUT_JOBS = [
    ("examples.yml", "verify-example"), ("graphql-core.yml", "graphql-core"), ("latest-deps.yml", "unit-test-latest-deps"),
    ("ci.yml", "bigquery-example"), ("integration-snowflake.yml", "snowflake-integration"),
    ("integration-redshift.yml", "redshift-integration"), ("latest-deps.yml", "sqlglot-releases"),
]


def failed_gate_values(cond: str, *, event_name: str, gate: str) -> dict[str, str]:
    """Each reference in ``cond``: ``gate`` failed, every other needed job passed and says run."""
    fixed = {"github.event_name": event_name, "github.repository": "org/repo", HEAD_REPO_GUARD.split(" == ")[0]: "org/repo"}
    values: dict[str, str] = {}
    for ref in re.findall(r"[A-Za-z_][\w-]*(?:\.[\w-]+)+", cond):
        if ref in fixed:
            values[ref] = fixed[ref]
        elif ref.startswith(f"needs.{gate}."):
            values[ref] = "failure" if ref.endswith(".result") else ""
        elif ref.startswith("needs."):
            values[ref] = "success" if ref.endswith(".result") else "true"
    return values


@pytest.mark.parametrize(("name", "job_id"), OUTSIDE_INPUT_JOBS)
def test_a_failed_record_gate_skips_an_outside_input_job_only_on_a_pr(name: str, job_id: str) -> None:
    jobs = load(name)["jobs"]
    [gate] = [n for n in needs(jobs[job_id]) if jobs[n].get("uses") == KEY_GATE]
    cond = condition(jobs[job_id])
    assert any(term in cond for term in STATUS_FUNCTIONS), "the implicit success() skips every run on a failed gate"
    assert evaluate(cond, failed_gate_values(cond, event_name="schedule", gate=gate))
    assert not evaluate(cond, failed_gate_values(cond, event_name="pull_request", gate=gate))


# --- the CI description --------------------------------------------------------------------------------------------


def readme_table_workflows() -> set[str]:
    names: set[str] = set()
    for line in (WORKFLOWS / "README.md").read_text().splitlines():
        if line.lstrip().startswith("|"):
            first_cell = line.strip().strip("|").split("|")[0]
            names |= set(re.findall(r"`([\w.-]+\.yml)`", first_cell))
    return names


def test_the_ci_description_names_every_workflow() -> None:
    assert readme_table_workflows() == {path.name for path in WORKFLOWS.glob("*.yml")}


# --- the wheel gate ------------------------------------------------------------------------------------------------


def test_the_wheel_gate_installs_the_wheel_without_extras_and_gates_its_compile() -> None:
    """A second fresh uv tool environment holds the same wheel with no extra, and the gate's base leg runs on it."""
    text = (ROOT / ".github" / "actions" / "wheel-gate" / "action.yml").read_text()
    steps = yaml.safe_load(text)["runs"]["steps"]
    runs = "\n".join(s.get("run", "") for s in steps)
    assert "motley-slayer[all] @ file://" in runs
    assert re.search(r'uv tool install [^\n]*"motley-slayer @ file://\$wheel"', runs), runs
    gate_call = runs[runs.index("python -m scripts.release_gate"):]
    assert "--base-slayer" in gate_call
    assert "--slayer" in gate_call.replace("--base-slayer", "")


# --- YAML hygiene --------------------------------------------------------------------------------------------------


@pytest.mark.parametrize("path", sorted(WORKFLOWS.glob("*.yml")), ids=lambda p: p.name)
def test_no_workflow_uses_a_yaml_merge_key(path: Path) -> None:
    assert merge_keys(path.read_text()) == 0


def test_merge_keys_are_found_in_every_style() -> None:
    assert merge_keys("base: &b {x: 1}\njobs:\n  a:\n    <<: *b\n") == 1
    assert merge_keys("s: &s {x: 1}\nsteps:\n  - <<: *s\n") == 1
    assert merge_keys("b: &b {x: 1}\njob: {<<: *b, runs-on: ubuntu-latest}\n") == 1
    assert merge_keys("run: \"echo '<<: not a key'\"\nother: |\n  cat <<EOF\n  <<: x\n  EOF\n") == 0
