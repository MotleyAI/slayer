"""CI gates: the expensive-job gate, the tested-tree tiers, the key-only gate and the dependency rule.

Run from the repo root (stdlib only, so the gate jobs need no Poetry environment):

- ``python3 -m scripts.expensive_ci_gate --workflow <file> --job <name> ...``: ``run`` for billed jobs. On a PR push
  they run only if the PR was just opened, or any of them never finished on the PR, last finished with a failure, or
  had the PR's OpenSpec change archived since. Other events always run.
- ``... tiers --workflow <file> --python <v> --full-job ... --fast-job ... --py314-job ...``: which of ci.yml's tiers
  run (``full``, ``fast``, ``light``, ``fast-unit``, ``fast-integration``, ``py314``), ``recorded``, ``record-light``,
  ``key``, ``key-py314``, and ``lint``'s and ``type-check``'s own ``key-<job>`` and ``<job>-recorded``. The light tier's modules come from ``DOCS_READERS`` and ``VERSION_READERS``.
- ``... key --tier <name> --python <v>``: ``run`` unless the checked-out tree's key is recorded, and the ``key``.
- ``... deps [--also <path> ...]``: ``run`` if the PR changes dependencies.

Anything a gate cannot determine counts as a reason to run. The rules are described in .github/workflows/README.md.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import math
import os
import posixpath
import shlex
import statistics
import subprocess
import sys
import tomllib
import urllib.parse
import urllib.request
from collections.abc import Callable, Iterable, Iterator, Sequence
from typing import Any, NamedTuple

ARCHIVE_DIR = "openspec/changes/archive/"
OPENED_ACTIONS = frozenset({"opened", "reopened"})
UNFINISHED = frozenset({None, "skipped", "cancelled"})
FAILED = frozenset({"failure", "timed_out", "startup_failure"})
RUNS_LOOKBACK = 30
HTTP_TIMEOUT_S = 30

FULL_TIER = "ci-full"
LINT_TIER = "ci-lint"
TYPE_CHECK_TIER = "ci-type-check"
ONE_X = "origin/1.x"
PY314 = "3.14"
FULL_CI_LABEL = "full-ci"
RECORD_PREFIX = "tested-tree-"
KEY_EXCLUDED = frozenset({"openspec"})
CONTRACT_TEST = "tests/test_contributing_guide.py"
INTEGRATION_DIR = "tests/integration/"
DB_SPECIFIC = frozenset(
    f"tests/integration/test_integration_{db}.py"
    for db in ("mysql", "mariadb", "clickhouse", "sqlserver", "trino", "oracle", "presto", "spark", "ossie_gate", "composites")
)
ESCALATION_SHARE = 0.25
DURATIONS_PATH = "tests/shard_durations.json"
PYPROJECT = "pyproject.toml"
DEPENDENCY_PATHS = ("poetry.lock", ".github/actions/poetry-env")

DOCS, VERSION, OPENSPEC = "docs", "version", "openspec"
DOCS_CONFIG = "zensical.toml"
#: Test modules that read tracked paths under docs/ or zensical.toml; tests/_docs_readers.py fails any other.
DOCS_READERS: tuple[str, ...] = (
    "tests/facade/test_bi_corpora.py",
    "tests/gql/test_demo.py",
    "tests/integration/test_notebooks.py",
    CONTRACT_TEST,
    "tests/test_cube_import_example.py",
    "tests/test_demo_determinism.py",
    "tests/test_dev2169_dialect_library_support.py",
    "tests/test_dev2172_value_codec.py",
    "tests/test_dev2220_compliance_page.py",
    "tests/test_dev2243_export.py",
    "tests/test_dev2243_import.py",
    "tests/test_compile_page.py",
    "tests/test_dialect_driver_facts.py",
    "tests/test_doc_examples.py",
    "tests/test_doc_examples_without_population.py",
    "tests/test_docs_dev_1560.py",
    "tests/test_docs_duckdb_install.py",
    "tests/test_docs_engine_close.py",
    "tests/test_docs_guards.py",
    "tests/test_duckdb_transient_classifier.py",
    "tests/test_functional_emission.py",
    "tests/test_mcp_server_runtime.py",
    "tests/test_metricflow_setup.py",
    "tests/test_notebook_network_guard.py",
    "tests/test_osi_roundtrip.py",
    "tests/test_osi_schema.py",
    "tests/test_slayer_sql_round_trip.py",
    "tests/test_team_tutorial_role_sql.py",
)
#: Test modules that name the package version; a test in tests/test_expensive_ci_gate.py fails any other.
VERSION_READERS: tuple[str, ...] = (
    "tests/dialects/test_duckdb.py",
    "tests/facade/test_probe_queries.py",
    "tests/test_architecture_wiring.py",
    "tests/test_ci_workflows.py",
    "tests/test_cli_compile_base_install.py",
    "tests/test_cli_version.py",
    "tests/test_comparison_matrix.py",
    CONTRACT_TEST,
    "tests/test_datasource_snowflake.py",
    "tests/test_dev2171_bound_variables.py",
    "tests/test_dev2220_deprecation_catalogue.py",
    "tests/test_dialect_driver_facts.py",
    "tests/test_docs_duckdb_install.py",
    "tests/test_duckdb_dependency_pin.py",
    "tests/test_expensive_ci_gate.py",
    "tests/test_law_database_door.py",
    "tests/test_law_dataset_key_twins.py",
    "tests/test_law_ingest_door.py",
    "tests/test_law_one_text_reader.py",
    "tests/test_law_removal_tripwire.py",
    "tests/test_law_resource_ownership.py",
    "tests/test_law_search_checks_off_loop.py",
    "tests/test_law_unawaited_coroutines.py",
    "tests/test_mcp_dependency_pin.py",
    "tests/test_mcp_server_runtime.py",
    "tests/test_nightly_tier.py",
    "tests/test_ossie_vocabulary_moved_modules.py",
    "tests/test_ossie_vocabulary_type_checker.py",
    "tests/test_otel_controls.py",
    "tests/test_otel_guards.py",
    "tests/test_redshift_connection.py",
    "tests/test_release_gate.py",
    "tests/test_sqlalchemy_async_dependency.py",
    "tests/test_sqlglot_releases_script.py",
    "tests/test_usage_reporting_features.py",
    "tests/test_usage_reporting_vocabulary.py",
)

Json = dict[str, Any]
PriorRun = tuple[str, list[Json]]  # (head SHA, the run's jobs)


def _git(*args: str) -> str | None:
    done = subprocess.run(["git", *args], check=False, capture_output=True, text=True)
    return done.stdout if done.returncode == 0 else None


def archives_own_change(*, before: str, after: str, base_ref: str) -> bool | None:
    """Whether ``before..after`` adds archive files absent from ``base_ref``; None if git can't tell."""
    added = _git("diff", "--no-renames", "--name-only", "--diff-filter=A", before, after, "--", ARCHIVE_DIR)
    on_base = _git("ls-tree", "-r", "--name-only", base_ref, "--", ARCHIVE_DIR)
    if added is None or on_base is None:
        return None
    return bool(set(added.split()) - set(on_base.split()))


def fetch_commits(*shas_or_refspecs: str) -> None:
    """Shallow-fetch commits; failures surface later as a git error."""
    _git("fetch", "--no-tags", "--depth=1", "origin", *shas_or_refspecs)


def last_finished_each(runs: Iterable[PriorRun], jobs: Sequence[str]) -> dict[str, tuple[str, str]]:
    """Per job, ``(conclusion, head SHA)`` of the newest run that finished it; reads ``runs`` only as far as needed."""
    found: dict[str, tuple[str, str]] = {}
    for sha, entries in runs:
        for entry in entries:
            name = str(entry.get("name"))
            if name in jobs and name not in found and entry.get("conclusion") not in UNFINISHED:
                found[name] = (entry["conclusion"], sha)
        if len(found) == len(set(jobs)):
            break
    return found


def last_finished(runs: Iterable[PriorRun], job: str) -> tuple[str, str] | None:
    """``(conclusion, head SHA)`` of the newest run that finished ``job``, or None if no run did."""
    return last_finished_each(runs, [job]).get(job)


def decide(
    *,
    event_name: str,
    event: Json,
    jobs: Sequence[str],
    archived_since: Callable[[str], bool | None],
    previous_runs: Callable[[], Iterable[PriorRun]],
) -> tuple[bool, str]:
    """Whether the gated jobs run, and why."""
    if event_name != "pull_request":
        return True, f"{event_name} event"
    if event.get("action") in OPENED_ACTIONS:
        return True, f"pull request {event['action']}"
    try:
        finished = last_finished_each(previous_runs(), jobs)
    except (OSError, ValueError, KeyError) as exc:
        return True, f"could not read run history: {exc}"
    archived: dict[str, bool | None] = {}
    for job in jobs:
        if job not in finished:
            return True, f"{job} never finished on this pull request"
        conclusion, sha = finished[job]
        if conclusion in FAILED:
            return True, f"{job} last finished with {conclusion}"
        if sha not in archived:
            archived[sha] = archived_since(sha)
        if archived[sha] is None:
            return True, f"could not diff since {job} last finished ({sha[:12]})"
        if archived[sha]:
            return True, f"OpenSpec change archived since {job} last finished ({sha[:12]})"
    return False, "; ".join(f"{job} last finished with {finished[job][0]}" for job in jobs)


# --- the tested-tree key -------------------------------------------------------------------------------------------


def tree_key(
    *, commit: str, tier: str, python: str, with_openspec: bool = False, extra: Sequence[str] = (),
) -> str | None:
    """sha256 of the tier, the Python version, ``commit``'s top-level tree (outside openspec/ unless
    ``with_openspec``) and ``extra``; None if unreadable."""
    listing = _git("ls-tree", "--full-tree", commit)
    if listing is None:
        return None
    entries = []
    for line in listing.splitlines():
        meta, name = line.split("\t", 1)
        if with_openspec or name not in KEY_EXCLUDED:
            entries.append(f"{meta} {name}")
    return hashlib.sha256("\n".join([tier, python, *entries, *extra]).encode()).hexdigest()


def one_x_merge_bases(*revs: str) -> list[str] | None:
    """Each rev's merge bases with ``origin/1.x``, in order; None if any has none or git fails."""
    found = []
    for rev in revs:
        bases = _git("merge-base", "--all", rev, ONE_X)
        if not bases or not bases.split():
            return None
        found.append(" ".join(sorted(bases.split())))
    return found


def lint_key(*, event_name: str, event: Json, commit: str, python: str) -> str | None:
    """The ``ci-lint`` key: the whole tree, plus on a PR the forward-merge guard's inputs: the base's and head's merge
    bases with 1.x and the head's tree."""
    if event_name != "pull_request":
        return tree_key(commit=commit, tier=LINT_TIER, python=python, with_openspec=True)
    pr = event.get("pull_request") or {}
    base, head = (pr.get("base") or {}).get("sha"), (pr.get("head") or {}).get("sha")
    if not base or not head:
        return None
    _git("fetch", "--no-tags", "origin", f"+refs/heads/1.x:refs/remotes/{ONE_X}")
    bases = one_x_merge_bases(base, head)
    head_tree = (_git("rev-parse", f"{head}^{{tree}}") or "").strip()
    if bases is None or not head_tree:
        return None
    return tree_key(commit=commit, tier=LINT_TIER, python=python, with_openspec=True, extra=[*bases, head_tree])


def record_name(key: str) -> str:
    return f"{RECORD_PREFIX}{key}"


def _is_id(value: Any, expected: int) -> bool:
    return type(value) is int and value == expected


def counts_as_record(artifact: Json, *, repo_id: int) -> bool:
    """A live artifact uploaded by a run of this repository on a branch of this repository."""
    run = artifact.get("workflow_run")
    return (
        artifact.get("expired") is False
        and isinstance(run, dict)
        and _is_id(run.get("repository_id"), repo_id)
        and _is_id(run.get("head_repository_id"), repo_id)
    )


def is_recorded(*, api: str, repo: str, repo_id: int, key: str, get: Callable[[str], Json]) -> bool | None:
    """Whether a qualifying record of ``key`` exists; None if the lookup fails."""
    query = urllib.parse.urlencode({"name": record_name(key), "per_page": 100})
    try:
        artifacts = get(f"{api}/repos/{repo}/actions/artifacts?{query}").get("artifacts")
    except (OSError, ValueError, AttributeError) as exc:
        print(f"Record lookup failed: {exc}")
        return None
    if not isinstance(artifacts, list):
        return None
    return any(isinstance(a, dict) and counts_as_record(a, repo_id=repo_id) for a in artifacts)


# --- run history per tier ------------------------------------------------------------------------------------------


class TierState(NamedTuple):
    """One tier in one run: ``failed`` names the first failed job and its conclusion."""

    finished: bool
    failed: tuple[str, str] | None = None


def _latest_attempts(jobs: Iterable[Json]) -> dict[str, Json]:
    latest: dict[str, Json] = {}
    for entry in jobs:
        name = str(entry.get("name"))
        if name not in latest or (entry.get("run_attempt") or 0) >= (latest[name].get("run_attempt") or 0):
            latest[name] = entry
    return latest


def tier_state(jobs: dict[str, Json], expected: Sequence[str], optional: Sequence[str] = ()) -> TierState:
    """``expected`` jobs plus whichever ``optional`` ones ran: finished when one failed or all succeeded."""
    names = [*expected, *(n for n in optional if n in jobs)]
    unfinished = False
    for name in names:
        conclusion = jobs[name].get("conclusion") if name in jobs else None
        if conclusion not in UNFINISHED and conclusion != "success":
            return TierState(finished=True, failed=(name, str(conclusion)))
        unfinished = unfinished or conclusion != "success"
    return TierState(finished=not unfinished)


class Tiers(NamedTuple):
    """The tier decision: ``tier`` is ``none``, ``full``, ``fast`` or ``light``; the module sets are empty otherwise."""

    tier: str
    reason: str
    unit: tuple[str, ...] = ()
    integration: tuple[str, ...] = ()
    py314: bool = False
    recorded: bool = False
    record_light: bool = False


def _labels(event: Json) -> set[str]:
    labels = (event.get("pull_request") or {}).get("labels") or []
    return {str(label.get("name")) for label in labels if isinstance(label, dict)}


def _other_label(event: Json) -> str | None:
    """The label a ``labeled`` event added, unless it is ``full-ci``."""
    if event.get("action") != "labeled":
        return None
    name = str((event.get("label") or {}).get("name"))
    return None if name == FULL_CI_LABEL else name


def _history_rule(
    runs: Iterable[PriorRun], *, full_jobs: Sequence[str], fast_jobs: Sequence[str], py314_jobs: Sequence[str]
) -> tuple[str | None, str | None]:
    """``(reason to run the full tier, head SHA of the newest full finish)``; the reason is None when clean."""
    newest_finish_checked = False
    for sha, entries in runs:
        jobs = _latest_attempts(entries)
        full = tier_state(jobs, full_jobs, py314_jobs)
        fast = tier_state(jobs, fast_jobs)
        if not newest_finish_checked and (full.finished or fast.finished):
            newest_finish_checked = True
            failed = full.failed or fast.failed
            if failed is not None:
                return f"{failed[0]} last finished with {failed[1]}", None
        if full.finished:
            if full.failed is not None:
                return f"{full.failed[0]} last finished with {full.failed[1]}", None
            return None, sha
    return "the full tier never finished on this pull request", None


def module_weights(modules: Iterable[str], durations: dict[str, float]) -> float:
    median = statistics.median(durations.values())
    return sum(durations.get(module, median) for module in modules)


def escalates(modules: Sequence[str], *, durations: dict[str, float]) -> bool:
    """Whether the fast set's estimate exceeds one full-tier shard's share of the recorded unit total."""
    if not modules:
        return False
    if not durations:
        return True
    return module_weights(modules, durations) > ESCALATION_SHARE * sum(durations.values())


def integration_subset(modules: Iterable[str]) -> list[str]:
    return [module for module in modules if module.startswith(INTEGRATION_DIR)]


def decide_tiers(
    *,  # NOSONAR(S107) the tests drive the gate through these keyword inputs
    event_name: str,
    event: Json,
    full_jobs: Sequence[str],
    fast_jobs: Sequence[str],
    py314_jobs: Sequence[str],
    key_recorded: Callable[[], bool | None],
    previous_runs: Callable[[], Iterable[PriorRun]],
    archived_since: Callable[[str], bool | None],
    fast_modules: Callable[[], Sequence[str] | None],
    durations: dict[str, float],
    deps_changed: Callable[[], bool | None],
    light_change: Callable[[], frozenset[str] | None],
    base_recorded: Callable[[], bool | None],
    ignored: Sequence[str] = (),
) -> Tiers:
    """Which tier runs on this event, first matching rule wins."""
    recorded = key_recorded()
    if recorded:
        return Tiers(tier="none", reason="this tree already passed the full tier", recorded=True)
    pull_request = event_name == "pull_request"
    other = _other_label(event) if pull_request else None
    if other is not None:
        return Tiers(tier="none", reason=f"labeled {other}: no tier runs")
    if recorded is None:
        reason = "could not look up this tree's record"
    elif pull_request and FULL_CI_LABEL in _labels(event):
        reason = f"the pull request carries the {FULL_CI_LABEL} label"
    elif pull_request and (kinds := light_change()):
        modules = light_set(kinds, ignored=ignored)
        return Tiers(
            tier="light",
            reason=f"the pull request changes only light paths ({', '.join(sorted(kinds))})",
            unit=tuple(modules),
            integration=tuple(integration_subset(modules)),
            record_light=base_recorded() is True,
        )
    else:
        reason = _full_reason(
            event_name=event_name, event=event, full_jobs=full_jobs, fast_jobs=fast_jobs, py314_jobs=py314_jobs,
            previous_runs=previous_runs, archived_since=archived_since,
        )
    if reason is None:
        modules = fast_modules()
        if modules is None:
            reason = "could not list the changed test modules"
        elif escalates(modules, durations=durations):
            reason = f"the fast set ({len(modules)} modules) escalates: above a quarter of the unit total"
        else:
            return Tiers(
                tier="fast",
                reason="the last finished tier passed",
                unit=tuple(modules),
                integration=tuple(integration_subset(modules)),
            )
    return Tiers(tier="full", reason=reason, py314=event_name == "pull_request" and deps_changed() is not False)


def _full_reason(
    *,
    event_name: str,
    event: Json,
    full_jobs: Sequence[str],
    fast_jobs: Sequence[str],
    py314_jobs: Sequence[str],
    previous_runs: Callable[[], Iterable[PriorRun]],
    archived_since: Callable[[str], bool | None],
) -> str | None:
    if event_name != "pull_request":
        return f"{event_name} event"
    if event.get("action") in OPENED_ACTIONS:
        return f"pull request {event['action']}"
    try:
        reason, sha = _history_rule(previous_runs(), full_jobs=full_jobs, fast_jobs=fast_jobs, py314_jobs=py314_jobs)
    except (OSError, ValueError, KeyError, TypeError, AttributeError) as exc:
        return f"could not read run history: {exc}"
    if reason is not None or sha is None:
        return reason
    archived = archived_since(sha)
    if archived is None:
        return f"could not diff since the full tier last finished ({sha[:12]})"
    if archived:
        return f"OpenSpec change archived since the full tier last finished ({sha[:12]})"
    return None


# --- the fast set and the dependency rule --------------------------------------------------------------------------


def pytest_ignores(pyproject: str) -> list[str]:
    """The paths ``[tool.pytest.ini_options].addopts`` passes to ``--ignore``."""
    addopts = tomllib.loads(pyproject).get("tool", {}).get("pytest", {}).get("ini_options", {}).get("addopts", "")
    args = shlex.split(addopts) if isinstance(addopts, str) else [str(a) for a in addopts]
    ignored = [arg.split("=", 1)[1] for arg in args if arg.startswith("--ignore=")]
    ignored += [value for flag, value in zip(args, args[1:]) if flag == "--ignore"]
    return [posixpath.normpath(path) for path in ignored]


def _under(path: str, roots: Iterable[str]) -> bool:
    return any(path == root or path.startswith(f"{root}/") for root in roots)


def _is_test_module(path: str) -> bool:
    return path.startswith("tests/") and path.rsplit("/", 1)[-1].startswith("test_") and path.endswith(".py")


def ignored_at(commit: str) -> list[str] | None:
    """The pytest ``--ignore`` paths of ``commit``'s pyproject.toml; None if it does not parse."""
    pyproject = _git("show", f"{commit}:pyproject.toml")
    try:
        return pytest_ignores(pyproject) if pyproject is not None else []
    except ValueError:
        return None


def fast_set(*, commit: str) -> list[str] | None:
    """Test modules ``commit`` adds or changes against its first parent, runnable in the fast tier; None if unknown.

    A module path with whitespace cannot pass through the space-separated job output, so it makes the set unknown.
    """
    changed = _git("diff", "-z", "--no-renames", "--name-only", "--diff-filter=AM", f"{commit}^1", commit)
    if changed is None:
        return None
    paths = [path for path in changed.split("\0") if path]
    ignored = ignored_at(commit)
    if ignored is None:
        return None
    modules = {
        path for path in paths if _is_test_module(path) and path not in DB_SPECIFIC and not _under(path, ignored)
    }
    if any(len(module.split()) != 1 for module in modules):
        return None
    return sorted(modules | {CONTRACT_TEST})


def _without_version(pyproject: str) -> Json:
    doc = tomllib.loads(pyproject)
    doc.get("project", {}).pop("version", None)
    return doc


def _version_only(*, commit: str) -> bool:
    """Whether ``commit``'s pyproject.toml differs from its first parent's in nothing but ``[project].version``."""
    before, after = _git("show", f"{commit}^1:pyproject.toml"), _git("show", f"{commit}:pyproject.toml")
    if before is None or after is None:
        return False
    try:
        return _without_version(before) == _without_version(after)
    except ValueError:
        return False


def _light_kind(path: str, *, commit: str) -> str | None:
    if path == DOCS_CONFIG or _under(path, [DOCS]):
        return DOCS
    if _under(path, [OPENSPEC]):
        return OPENSPEC
    if path == PYPROJECT and _version_only(commit=commit):
        return VERSION
    return None


def light_change(*, commit: str) -> frozenset[str] | None:
    """The kinds of light path ``commit`` changes against its first parent; None if it changes any other path."""
    changed = _git("diff", "-z", "--no-renames", "--name-only", f"{commit}^1", commit)
    if changed is None:
        return None
    kinds = set()
    for path in filter(None, changed.split("\0")):
        kind = _light_kind(path, commit=commit)
        if kind is None:
            return None
        kinds.add(kind)
    return frozenset(kinds) or None


def light_set(kinds: Iterable[str], *, ignored: Sequence[str] = ()) -> list[str]:
    """The readers of what a light change changed, plus the contract test."""
    kinds = set(kinds)
    modules = {CONTRACT_TEST}
    if DOCS in kinds:
        modules.update(DOCS_READERS)
    if VERSION in kinds:
        modules.update(VERSION_READERS)
    return sorted(module for module in modules if module not in DB_SPECIFIC and not _under(module, ignored))


def deps_changed(*, event_name: str, commit: str, also: Sequence[str] = ()) -> bool | None:
    """Whether a PR's ``commit`` changes dependencies against its first parent; other events count as a change."""
    if event_name != "pull_request":
        return True
    parent = f"{commit}^1"
    changed = _git("diff", "--name-only", parent, commit, "--", *DEPENDENCY_PATHS, *also, PYPROJECT)
    if changed is None:
        return None
    paths = set(changed.split())
    if paths - {PYPROJECT}:
        return True
    if not paths:
        return False
    before, after = _git("show", f"{parent}:pyproject.toml"), _git("show", f"{commit}:pyproject.toml")
    if before is None or after is None:
        return True
    try:
        return _without_version(before) != _without_version(after)
    except ValueError:
        return True


# --- the Actions API -----------------------------------------------------------------------------------------------


def _api_get(url: str, token: str) -> Json:
    request = urllib.request.Request(
        url,
        headers={
            "Accept": "application/vnd.github+json",
            "Authorization": f"Bearer {token}",
            "X-GitHub-Api-Version": "2022-11-28",
        },
    )
    with urllib.request.urlopen(request, timeout=HTTP_TIMEOUT_S) as response:
        return json.load(response)


def _is_this_prs_run(run: Json, *, number: int, head_repo: str) -> bool:
    prs = run.get("pull_requests") or []
    if prs:
        return any(pr.get("number") == number for pr in prs)
    return (run.get("head_repository") or {}).get("full_name") == head_repo  # fork PRs list no pull_requests


def previous_runs(
    *, api: str, repo: str, workflow: str, event: Json, run_id: int, get: Callable[[str], Json]
) -> Iterator[PriorRun]:
    """``(head SHA, jobs)`` of the workflow's earlier runs for this PR, newest first."""
    pull_request = event["pull_request"]
    head = pull_request["head"]
    query = urllib.parse.urlencode({"branch": head["ref"], "event": "pull_request", "per_page": RUNS_LOOKBACK})
    runs = get(f"{api}/repos/{repo}/actions/workflows/{workflow}/runs?{query}")["workflow_runs"]
    for run in runs:
        if run["id"] == run_id or not _is_this_prs_run(
            run, number=pull_request["number"], head_repo=head["repo"]["full_name"]
        ):
            continue
        yield run["head_sha"], get(f"{run['jobs_url']}?per_page=100")["jobs"]


# --- command line --------------------------------------------------------------------------------------------------


class Context(NamedTuple):
    """The Actions environment a gate command runs in."""

    event_name: str
    event: Json
    api: str
    repo: str
    get: Callable[[str], Json]

    @property
    def repo_id(self) -> int | None:
        value = os.environ.get("GITHUB_REPOSITORY_ID") or (self.event.get("repository") or {}).get("id")
        try:
            return int(value) if value is not None else None
        except ValueError:
            return None

    def is_recorded(self, key: str | None) -> bool | None:
        repo_id = self.repo_id
        if key is None or repo_id is None:
            return None
        return is_recorded(api=self.api, repo=self.repo, repo_id=repo_id, key=key, get=self.get)

    def archived_since(self, sha: str) -> bool | None:
        base = self.event["pull_request"]["base"]["ref"]
        head = self.event.get("after") or self.event["pull_request"]["head"]["sha"]
        fetch_commits(sha, head, f"+refs/heads/{base}:refs/remotes/origin/{base}")
        return archives_own_change(before=sha, after=head, base_ref=f"origin/{base}")

    def history(self, workflow: str) -> Iterator[PriorRun]:
        return previous_runs(
            api=self.api, repo=self.repo, workflow=workflow, event=self.event,
            run_id=int(os.environ["GITHUB_RUN_ID"]), get=self.get,
        )


def _context() -> Context:
    env = os.environ
    with open(env["GITHUB_EVENT_PATH"], encoding="utf-8") as fh:
        event: Json = json.load(fh)
    token = env.get("GH_TOKEN", "")
    return Context(
        event_name=env["GITHUB_EVENT_NAME"],
        event=event,
        api=env.get("GITHUB_API_URL", "https://api.github.com"),
        repo=env["GITHUB_REPOSITORY"],
        get=lambda url: _api_get(url, token),
    )


def _write_outputs(outputs: dict[str, str]) -> None:
    with open(os.environ["GITHUB_OUTPUT"], "a", encoding="utf-8") as fh:
        fh.writelines(f"{name}={value}\n" for name, value in outputs.items())


def _head() -> str:
    return (_git("rev-parse", "HEAD") or "HEAD").strip()


def _read_durations() -> dict[str, float]:
    """Module durations; empty (so the fast set escalates) if any entry is not a finite non-negative number."""
    try:
        with open(DURATIONS_PATH, encoding="utf-8") as fh:
            data = json.load(fh)
        durations = {str(k): float(v) for k, v in data.items()}
    except (OSError, ValueError, TypeError, AttributeError, OverflowError):
        return {}
    return durations if all(math.isfinite(v) and v >= 0 for v in durations.values()) else {}


def _tiers_command(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(prog="expensive_ci_gate tiers", description="Decide which CI tiers run.")
    parser.add_argument("--workflow", required=True)
    parser.add_argument("--python", required=True)
    parser.add_argument("--full-job", action="append", dest="full_jobs", required=True)
    parser.add_argument("--fast-job", action="append", dest="fast_jobs", required=True)
    parser.add_argument("--py314-job", action="append", dest="py314_jobs", default=[])
    args = parser.parse_args(argv)

    ctx = _context()
    head = _head()
    key = tree_key(commit=head, tier=FULL_TIER, python=args.python)
    key_py314 = tree_key(commit=head, tier=FULL_TIER, python=PY314)
    tiers = decide_tiers(
        event_name=ctx.event_name,
        event=ctx.event,
        full_jobs=args.full_jobs,
        fast_jobs=args.fast_jobs,
        py314_jobs=args.py314_jobs,
        key_recorded=lambda: ctx.is_recorded(key),
        previous_runs=lambda: ctx.history(args.workflow),
        archived_since=ctx.archived_since,
        fast_modules=lambda: fast_set(commit=head),
        durations=_read_durations(),
        deps_changed=lambda: deps_changed(event_name=ctx.event_name, commit=head),
        light_change=lambda: light_change(commit=head),
        base_recorded=lambda: ctx.is_recorded(tree_key(commit=f"{head}^1", tier=FULL_TIER, python=args.python)),
        ignored=ignored_at(head) or [],
    )
    print(f"Tier {tiers.tier}{' + Python 3.14' if tiers.py314 else ''}: {tiers.reason}")
    if tiers.tier in ("fast", "light"):
        print(f"{tiers.tier.capitalize()} set: {' '.join(tiers.unit)}")
    if tiers.tier == "light":
        print(f"Records the full-tier key after a pass: {str(tiers.record_light).lower()}")
    key_lint = lint_key(event_name=ctx.event_name, event=ctx.event, commit=head, python=args.python)
    key_type_check = tree_key(commit=head, tier=TYPE_CHECK_TIER, python=args.python)
    lint_recorded, type_check_recorded = ctx.is_recorded(key_lint), ctx.is_recorded(key_type_check)
    print(f"lint recorded: {lint_recorded}; type-check recorded: {type_check_recorded}")
    _write_outputs({
        "full": str(tiers.tier == "full").lower(),
        "fast": str(tiers.tier == "fast").lower(),
        "light": str(tiers.tier == "light").lower(),
        "fast-unit": " ".join(tiers.unit),
        "fast-integration": " ".join(tiers.integration),
        "py314": str(tiers.py314).lower(),
        "recorded": str(tiers.recorded).lower(),
        "record-light": str(tiers.record_light).lower(),
        "key": key or "",
        "key-py314": key_py314 or "",
        "key-lint": key_lint or "",
        "lint-recorded": str(lint_recorded is True).lower(),
        "key-type-check": key_type_check or "",
        "type-check-recorded": str(type_check_recorded is True).lower(),
    })
    return 0


def _key_command(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(prog="expensive_ci_gate key", description="Skip a tree whose key is recorded.")
    parser.add_argument("--tier", required=True)
    parser.add_argument("--python", required=True)
    args = parser.parse_args(argv)

    ctx = _context()
    key = tree_key(commit=_head(), tier=args.tier, python=args.python)
    recorded = ctx.is_recorded(key)
    if recorded is None:
        lookup = "record lookup failed"
    elif recorded:
        lookup = "record found"
    else:
        lookup = "no record"
    print(f"{'Skipping' if recorded else 'Running'} {args.tier} on Python {args.python}: {lookup}")
    _write_outputs({"run": str(not recorded).lower(), "key": key or ""})
    return 0


def _deps_command(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(prog="expensive_ci_gate deps", description="Whether the PR changes dependencies.")
    parser.add_argument("--also", action="append", default=[], help="another path whose change counts")
    args = parser.parse_args(argv)

    event_name = os.environ["GITHUB_EVENT_NAME"]
    changed = deps_changed(event_name=event_name, commit=_head(), also=args.also)
    print(f"Dependencies changed: {'unknown' if changed is None else changed}")
    _write_outputs({"run": str(changed is not False).lower()})
    return 0


def _jobs_command(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description="Decide whether expensive CI jobs run on this event.")
    parser.add_argument("--workflow", required=True, help="workflow file name, e.g. ci.yml")
    parser.add_argument(
        "--job", required=True, action="append", dest="jobs", help="a gated job's name as the Actions API reports it"
    )
    args = parser.parse_args(argv)

    ctx = _context()
    run, reason = decide(
        event_name=ctx.event_name,
        event=ctx.event,
        jobs=args.jobs,
        archived_since=ctx.archived_since,
        previous_runs=lambda: ctx.history(args.workflow),
    )
    print(f"{'Running' if run else 'Skipping'} {', '.join(args.jobs)}: {reason}")
    _write_outputs({"run": str(run).lower()})
    return 0


COMMANDS = {"tiers": _tiers_command, "key": _key_command, "deps": _deps_command}


def main(argv: list[str] | None = None) -> int:
    args = sys.argv[1:] if argv is None else argv
    if args and args[0] in COMMANDS:
        return COMMANDS[args[0]](args[1:])
    return _jobs_command(args)


if __name__ == "__main__":
    sys.exit(main())
