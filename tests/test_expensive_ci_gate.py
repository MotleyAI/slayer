"""The CI gate: expensive jobs (first push, spec-archive push, failed last run) and the tested-tree tiers."""

from __future__ import annotations

import ast
import copy
import json
import os
import re
import subprocess
import urllib.parse
from collections.abc import Callable, Iterable, Sequence
from pathlib import Path
from typing import Any

import pytest
from pydantic import BaseModel

from scripts import expensive_ci_gate as gate

GIT_ENV = {
    **{k: v for k, v in os.environ.items() if not k.startswith("GIT_")},
    "GIT_CONFIG_NOSYSTEM": "1",
    "GIT_CONFIG_GLOBAL": os.devnull,
    "GIT_AUTHOR_NAME": "Test",
    "GIT_AUTHOR_EMAIL": "test@example.com",
    "GIT_COMMITTER_NAME": "Test",
    "GIT_COMMITTER_EMAIL": "test@example.com",
}
CHANGE = "openspec/changes/dev-1-thing/proposal.md"
OWN_ARCHIVE = "openspec/changes/archive/2026-01-02-dev-1-thing/proposal.md"
MAIN_ARCHIVE = "openspec/changes/archive/2026-01-01-dev-0-other/proposal.md"
PY314 = [
    "unit-tests-py314 (1)",
    "unit-tests-py314 (2)",
    "unit-tests-py314 (3)",
    "unit-tests-py314 (4)",
    "integration-tests-py314",
]
PR_EVENT: dict[str, Any] = {
    "action": "synchronize",
    "number": 7,
    "before": "b" * 40,
    "after": "a" * 40,
    "pull_request": {
        "number": 7,
        "base": {"ref": "main"},
        "head": {"ref": "feature", "sha": "a" * 40, "repo": {"full_name": "org/repo"}},
    },
}

PriorRun = tuple[str, list[dict[str, Any]]]


class GitRepo(BaseModel):
    path: Path

    def git(self, *args: str) -> str:
        done = subprocess.run(["git", *args], cwd=self.path, env=GIT_ENV, check=True, capture_output=True, text=True)
        return done.stdout.strip()

    def commit(
        self,
        message: str,
        *,
        write: Iterable[str] = (),
        move: tuple[str, str] | None = None,
        append: Iterable[str] = (),
        remove: Iterable[str] = (),
        files: dict[str, str] | None = None,
    ) -> str:
        for rel in write:
            target = self.path / rel
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(f"{rel}\n")
            self.git("add", rel)
        for rel, text in (files or {}).items():
            target = self.path / rel
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(text)
            self.git("add", rel)
        for rel in append:
            with (self.path / rel).open("a") as fh:
                fh.write(f"{message}\n")
            self.git("add", rel)
        for rel in remove:
            self.git("rm", "-q", rel)
        if move is not None:
            (self.path / move[1]).parent.mkdir(parents=True, exist_ok=True)
            self.git("mv", *move)
        self.git("commit", "-q", "-m", message)
        return self.git("rev-parse", "HEAD")

    def pr_merge(self, branch: str = "feature") -> str:
        """Check out GitHub's PR merge commit: ``branch`` merged into ``main``, detached."""
        self.git("checkout", "-q", "--detach", "main")
        self.git("merge", "-q", "--no-ff", "--no-edit", branch)
        return self.git("rev-parse", "HEAD")


@pytest.fixture
def repo(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> GitRepo:
    repo = GitRepo(path=tmp_path)
    repo.git("init", "-q", "-b", "main")
    repo.commit("root", write=["README.md"])
    monkeypatch.chdir(tmp_path)
    return repo


def job(name: str, conclusion: str | None) -> dict[str, Any]:
    return {"name": name, "conclusion": conclusion}


def no_call(*_: Any) -> Any:
    raise AssertionError("not expected to be called")


def prior(sha: str, *jobs: dict[str, Any]) -> PriorRun:
    return sha, list(jobs)


def all_jobs(conclusion: str | None, names: Iterable[str] = PY314) -> list[dict[str, Any]]:
    return [job(name, conclusion) for name in names]


def decide_many(history: list[PriorRun], *, archived: dict[str, bool | None] | None = None) -> tuple[bool, str]:
    archived = archived or {}
    return gate.decide(
        event_name="pull_request",
        event=PR_EVENT,
        jobs=PY314,
        archived_since=lambda sha: archived.get(sha, False),
        previous_runs=lambda: iter(history),
    )


# --- archive detection ---------------------------------------------------------------------------------------------


def test_archiving_own_change_is_detected(repo: GitRepo) -> None:
    repo.git("checkout", "-q", "-b", "feature")
    before = repo.commit("change", write=[CHANGE])
    after = repo.commit("archive", move=(CHANGE, OWN_ARCHIVE))
    assert gate.archives_own_change(before=before, after=after, base_ref="main") is True


def test_ordinary_push_is_not_an_archive(repo: GitRepo) -> None:
    repo.git("checkout", "-q", "-b", "feature")
    before = repo.commit("change", write=[CHANGE])
    after = repo.commit("code", write=["slayer/x.py"])
    assert gate.archives_own_change(before=before, after=after, base_ref="main") is False


def test_merging_main_with_other_archives_is_not_an_archive(repo: GitRepo) -> None:
    repo.git("checkout", "-q", "-b", "feature")
    before = repo.commit("change", write=[CHANGE])
    repo.git("checkout", "-q", "main")
    repo.commit("other PR archived", write=[MAIN_ARCHIVE])
    repo.git("checkout", "-q", "feature")
    repo.git("merge", "-q", "--no-edit", "main")
    after = repo.git("rev-parse", "HEAD")
    assert gate.archives_own_change(before=before, after=after, base_ref="main") is False


def test_unknown_before_commit_is_undecided(repo: GitRepo) -> None:
    after = repo.git("rev-parse", "HEAD")
    assert gate.archives_own_change(before="0" * 40, after=after, base_ref="main") is None


# --- run history ---------------------------------------------------------------------------------------------------


def test_last_finished_skips_unfinished_and_other_jobs() -> None:
    runs = [
        prior("s5", job("bq", "skipped"), job("other", "failure")),
        prior("s4", job("bq", "cancelled")),
        prior("s3", job("bq", None)),
        prior("s2", job("bq", "failure")),
        prior("s1", job("bq", "success")),
    ]
    assert gate.last_finished(runs, "bq") == ("failure", "s2")


def test_last_finished_is_none_without_a_finished_run() -> None:
    runs = [prior("s3", job("bq", "skipped")), prior("s2"), prior("s1", job("other", "success"))]
    assert gate.last_finished(runs, "bq") is None


def test_previous_runs_skip_the_current_run_and_foreign_heads() -> None:
    runs = [
        {"id": 3, "head_sha": "s3", "jobs_url": "https://api/runs/3/jobs", "head_repository": {"full_name": "org/repo"},
         "pull_requests": []},
        {"id": 2, "head_sha": "s2", "jobs_url": "https://api/runs/2/jobs", "head_repository": {"full_name": "fork/repo"},
         "pull_requests": []},
        {"id": 1, "head_sha": "s1", "jobs_url": "https://api/runs/1/jobs", "head_repository": {"full_name": "org/repo"},
         "pull_requests": []},
    ]
    urls: list[str] = []

    def get(url: str) -> dict[str, Any]:
        urls.append(url)
        if "/workflows/" in url:
            return {"workflow_runs": runs}
        return {"jobs": [job("bq", url)]}

    found = list(
        gate.previous_runs(api="https://api", repo="org/repo", workflow="ci.yml", event=PR_EVENT, run_id=3, get=get)
    )
    assert found == [("s1", [job("bq", "https://api/runs/1/jobs?per_page=100")])]
    assert urls[0] == (
        "https://api/repos/org/repo/actions/workflows/ci.yml/runs?branch=feature&event=pull_request&per_page=30"
    )


# --- decision ------------------------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("archived", "history", "expected"),
    [
        (True, [prior("s1", job("bq", "success"))], True),
        (None, [prior("s1", job("bq", "success"))], True),
        (False, [], True),
        (False, [prior("s1", job("bq", "failure"))], True),
        (False, [prior("s1", job("bq", "timed_out"))], True),
        (False, [prior("s2", job("bq", "skipped")), prior("s1", job("bq", "failure"))], True),
        (False, [prior("s1", job("bq", "success"))], False),
        (
            False,
            [prior("s3", job("bq", "skipped")), prior("s2", job("bq", "success")), prior("s1", job("bq", "failure"))],
            False,
        ),
    ],
    ids=[
        "archive-push",
        "undiffable-push",
        "never-finished",
        "last-failed",
        "last-timed-out",
        "failure-behind-a-skip",
        "last-succeeded",
        "success-behind-a-skip",
    ],
)
def test_a_later_push_runs_only_on_archive_or_after_failure(
    archived: bool | None, history: list[PriorRun], expected: bool
) -> None:
    run, _ = gate.decide(
        event_name="pull_request",
        event=PR_EVENT,
        jobs=["bq"],
        archived_since=lambda sha: archived,
        previous_runs=lambda: iter(history),
    )
    assert run is expected


def test_unreadable_history_runs() -> None:
    def broken() -> Iterable[PriorRun]:
        raise OSError("HTTP 502")

    assert gate.decide(
        event_name="pull_request", event=PR_EVENT, jobs=["bq"], archived_since=lambda sha: False, previous_runs=broken
    ) == (True, "could not read run history: HTTP 502")


# --- command line --------------------------------------------------------------------------------------------------


def run_main(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, *, event_name: str, event: dict[str, Any]) -> str:
    event_path = tmp_path / "event.json"
    event_path.write_text(json.dumps(event))
    output = tmp_path / "github_output"
    for name, value in {
        "GITHUB_EVENT_NAME": event_name,
        "GITHUB_EVENT_PATH": str(event_path),
        "GITHUB_OUTPUT": str(output),
        "GITHUB_REPOSITORY": "org/repo",
        "GITHUB_RUN_ID": "9",
        "GITHUB_API_URL": "https://api",
        "GH_TOKEN": "t",
    }.items():
        monkeypatch.setenv(name, value)
    assert gate.main(["--workflow", "ci.yml", "--job", "bq"]) == 0
    return output.read_text()


def test_main_writes_run_true_for_a_push(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    assert run_main(tmp_path, monkeypatch, event_name="push", event={}) == "run=true\n"


# --- several jobs --------------------------------------------------------------------------------------------------


def test_several_jobs_run_when_any_never_finished() -> None:
    history = [prior("s1", *all_jobs("success", PY314[:4]))]
    run, reason = decide_many(history)
    assert run
    assert "integration-tests-py314 never finished" in reason


def test_several_jobs_run_when_any_last_failed() -> None:
    history = [prior("s2", job(PY314[2], "failure")), prior("s1", *all_jobs("success"))]
    run, reason = decide_many(history)
    assert run
    assert f"{PY314[2]} last finished with failure" in reason


def test_the_first_listed_deciding_job_is_named() -> None:
    history = [prior("s1", job(PY314[0], "failure"), *all_jobs("success", PY314[1:4]))]
    run, reason = decide_many(history)
    assert run
    assert PY314[0] in reason
    assert "integration-tests-py314" not in reason


def test_several_jobs_skip_when_all_last_succeeded_and_name_each_conclusion() -> None:
    history = [prior("s1", *all_jobs("success", PY314[:4]), job(PY314[4], "neutral"))]
    run, reason = decide_many(history)
    assert not run
    for name in PY314[:4]:
        assert f"{name} last finished with success" in reason
    assert f"{PY314[4]} last finished with neutral" in reason


def test_cancelled_skipped_and_unfinished_runs_are_looked_past() -> None:
    history = [
        prior("s4", *all_jobs("cancelled")),
        prior("s3", *all_jobs("skipped")),
        prior("s2", *all_jobs(None)),
        prior("s1", *all_jobs("success")),
    ]
    assert decide_many(history)[0] is False


def test_jobs_finished_in_different_runs_are_each_found() -> None:
    history = [prior("s2", job(PY314[4], "success")), prior("s1", *all_jobs("success", PY314[:4]), job(PY314[4], "failure"))]
    assert decide_many(history)[0] is False


def test_the_history_is_read_once_even_as_a_one_shot_iterator() -> None:
    calls: list[int] = []

    def history() -> Iterable[tuple[str, list[dict[str, Any]]]]:
        calls.append(1)
        return (run for run in [prior("s1", *all_jobs("success"))])

    run, _ = gate.decide(
        event_name="pull_request", event=PR_EVENT, jobs=PY314, archived_since=lambda sha: False,
        previous_runs=history,
    )
    assert not run
    assert calls == [1]


def test_non_pull_request_events_run_without_history() -> None:
    assert gate.decide(
        event_name="schedule", event={}, jobs=PY314, archived_since=no_call, previous_runs=no_call
    ) == (True, "schedule event")


@pytest.mark.parametrize("action", ["opened", "reopened"])
def test_a_new_pull_request_runs_without_history(action: str) -> None:
    run, _ = gate.decide(
        event_name="pull_request", event={**PR_EVENT, "action": action}, jobs=PY314, archived_since=no_call,
        previous_runs=no_call,
    )
    assert run


# --- archive since the last finish ---------------------------------------------------------------------------------


def test_the_archive_check_starts_at_the_commit_each_job_last_finished_on() -> None:
    seen: list[str] = []

    def archived_since(sha: str) -> bool | None:
        seen.append(sha)
        return False

    history = [prior("s2", job(PY314[4], "success")), prior("s1", *all_jobs("success", PY314[:4]))]
    run, _ = gate.decide(
        event_name="pull_request", event=PR_EVENT, jobs=PY314, archived_since=archived_since,
        previous_runs=lambda: iter(history),
    )
    assert not run
    assert set(seen) == {"s1", "s2"}


def test_archive_added_since_a_jobs_last_finish_runs_and_names_it() -> None:
    history = [prior("s2", job(PY314[4], "success")), prior("s1", *all_jobs("success", PY314[:4]))]
    run, reason = decide_many(history, archived={"s2": True})
    assert run
    assert PY314[4] in reason
    assert "archive" in reason


def test_an_undeterminable_archive_check_runs() -> None:
    run, _ = decide_many([prior("s1", *all_jobs("success"))], archived={"s1": None})
    assert run


# --- history scoping -----------------------------------------------------------------------------------------------


def runs_page(*runs: dict[str, Any]) -> dict[str, Any]:
    return {"workflow_runs": list(runs)}


def api_run(run_id: int, *, sha: str, prs: list[int], head_repo: str = "org/repo") -> dict[str, Any]:
    return {
        "id": run_id,
        "head_sha": sha,
        "jobs_url": f"https://api/runs/{run_id}/jobs",
        "head_repository": {"full_name": head_repo},
        "pull_requests": [{"number": n} for n in prs],
    }


def test_history_is_matched_to_the_pull_request() -> None:
    runs = runs_page(
        api_run(9, sha="s9", prs=[7]),
        api_run(5, sha="s5", prs=[8]),
        api_run(4, sha="s4", prs=[7]),
        api_run(3, sha="s3", prs=[]),
        api_run(2, sha="s2", prs=[], head_repo="fork/repo"),
    )

    def get(url: str) -> dict[str, Any]:
        return runs if "/workflows/" in url else {"jobs": [job("bq", url)]}

    found = list(
        gate.previous_runs(api="https://api", repo="org/repo", workflow="ci.yml", event=PR_EVENT, run_id=9, get=get)
    )
    assert found == [
        ("s4", [job("bq", "https://api/runs/4/jobs?per_page=100")]),
        ("s3", [job("bq", "https://api/runs/3/jobs?per_page=100")]),
    ]


def test_a_fork_prs_history_matches_its_head_repository() -> None:
    head = {**PR_EVENT["pull_request"]["head"], "repo": {"full_name": "fork/repo"}}
    event = {**PR_EVENT, "pull_request": {**PR_EVENT["pull_request"], "head": head}}
    runs = runs_page(
        api_run(3, sha="s3", prs=[], head_repo="fork/repo"),
        api_run(2, sha="s2", prs=[], head_repo="other/repo"),
        api_run(1, sha="s1", prs=[], head_repo="org/repo"),
    )

    def get(url: str) -> dict[str, Any]:
        return runs if "/workflows/" in url else {"jobs": [job("bq", url)]}

    found = list(
        gate.previous_runs(api="https://api", repo="org/repo", workflow="ci.yml", event=event, run_id=9, get=get)
    )
    assert found == [("s3", [job("bq", "https://api/runs/3/jobs?per_page=100")])]


def test_a_success_older_than_the_lookback_counts_as_never_finished() -> None:
    all_runs = [api_run(100 - i, sha=f"s{i}", prs=[7]) for i in range(gate.RUNS_LOOKBACK + 1)]
    list_urls: list[str] = []

    def get(url: str) -> dict[str, Any]:
        if "/workflows/" in url:
            list_urls.append(url)
            return runs_page(*all_runs[: gate.RUNS_LOOKBACK])
        run_id = int(url.split("/runs/")[1].split("/")[0])
        conclusion = "success" if run_id == all_runs[-1]["id"] else "skipped"
        return {"jobs": all_jobs(conclusion)}

    run, reason = gate.decide(
        event_name="pull_request",
        event=PR_EVENT,
        jobs=PY314,
        archived_since=lambda sha: False,
        previous_runs=lambda: gate.previous_runs(
            api="https://api", repo="org/repo", workflow="ci.yml", event=PR_EVENT, run_id=1, get=get
        ),
    )
    assert run
    assert "never finished" in reason
    assert len(list_urls) == 1


# --- sequences through main() --------------------------------------------------------------------------------------


class Push(BaseModel):
    """One earlier CI run on the PR: its head commit and the 3.14 jobs' conclusion."""

    sha: str
    conclusion: str | None


def gate_main(
    repo: GitRepo, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], *, head: str, pushes: list[Push]
) -> tuple[str, str]:
    """Run main() for PY314 on a push of ``head``, with ``pushes`` (newest first) as the PR's history."""
    repo.git("update-ref", "refs/remotes/origin/main", "main")
    runs = [api_run(100 - i, sha=p.sha, prs=[7]) for i, p in enumerate(pushes)]
    pages: dict[str, Any] = {
        "https://api/repos/org/repo/actions/workflows/ci.yml/runs?branch=feature&event=pull_request&per_page=30": (
            runs_page(*runs)
        ),
        **{f"https://api/runs/{r['id']}/jobs?per_page=100": {"jobs": all_jobs(p.conclusion)} for r, p in zip(runs, pushes)},
    }
    monkeypatch.setattr(gate, "_api_get", lambda url, token: pages[url])
    event = {
        **PR_EVENT,
        "before": pushes[0].sha if pushes else "0" * 40,
        "after": head,
        "pull_request": {**PR_EVENT["pull_request"], "head": {**PR_EVENT["pull_request"]["head"], "sha": head}},
    }
    out = repo.path / ".out"
    out.mkdir(exist_ok=True)
    event_path = out / "event.json"
    event_path.write_text(json.dumps(event))
    output = out / "github_output"
    output.unlink(missing_ok=True)
    for name, value in {
        "GITHUB_EVENT_NAME": "pull_request",
        "GITHUB_EVENT_PATH": str(event_path),
        "GITHUB_OUTPUT": str(output),
        "GITHUB_REPOSITORY": "org/repo",
        "GITHUB_RUN_ID": "1",
        "GITHUB_API_URL": "https://api",
        "GH_TOKEN": "t",
    }.items():
        monkeypatch.setenv(name, value)
    argv = ["--workflow", "ci.yml"] + [arg for name in PY314 for arg in ("--job", name)]
    assert gate.main(argv) == 0
    return output.read_text(), capsys.readouterr().out


def test_main_with_several_jobs_writes_one_line_and_logs_the_decision(
    repo: GitRepo, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    repo.git("checkout", "-q", "-b", "feature")
    s1 = repo.commit("change", write=[CHANGE])
    s2 = repo.commit("code", write=["slayer/x.py"])
    output, log = gate_main(repo, monkeypatch, capsys, head=s2, pushes=[Push(sha=s1, conclusion="failure")])
    assert output == "run=true\n"
    assert f"{PY314[0]} last finished with failure" in log


def test_success_then_gated_skip_then_ordinary_push_skips(
    repo: GitRepo, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    repo.git("checkout", "-q", "-b", "feature")
    s1 = repo.commit("change", write=[CHANGE])
    s2 = repo.commit("code", write=["slayer/x.py"])
    s3 = repo.commit("more code", write=["slayer/y.py"])
    pushes = [Push(sha=s2, conclusion="skipped"), Push(sha=s1, conclusion="success")]
    output, log = gate_main(repo, monkeypatch, capsys, head=s3, pushes=pushes)
    assert output == "run=false\n"
    assert f"{PY314[4]} last finished with success" in log


def test_success_then_run_cancelled_before_its_gate_then_ordinary_push_skips(
    repo: GitRepo, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    repo.git("checkout", "-q", "-b", "feature")
    s1 = repo.commit("change", write=[CHANGE])
    s2 = repo.commit("code", write=["slayer/x.py"])
    s3 = repo.commit("more code", write=["slayer/y.py"])
    pushes = [Push(sha=s2, conclusion="cancelled"), Push(sha=s1, conclusion="success")]
    assert gate_main(repo, monkeypatch, capsys, head=s3, pushes=pushes)[0] == "run=false\n"


def test_success_then_cancelled_archive_push_then_ordinary_push_runs(
    repo: GitRepo, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    repo.git("checkout", "-q", "-b", "feature")
    s1 = repo.commit("change", write=[CHANGE])
    s2 = repo.commit("archive", move=(CHANGE, OWN_ARCHIVE))
    s3 = repo.commit("code", write=["slayer/x.py"])
    pushes = [Push(sha=s2, conclusion="cancelled"), Push(sha=s1, conclusion="success")]
    output, log = gate_main(repo, monkeypatch, capsys, head=s3, pushes=pushes)
    assert output == "run=true\n"
    assert "archive" in log


def test_finished_archive_push_then_ordinary_push_skips(
    repo: GitRepo, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    repo.git("checkout", "-q", "-b", "feature")
    s1 = repo.commit("change", write=[CHANGE])
    s2 = repo.commit("archive", move=(CHANGE, OWN_ARCHIVE))
    s3 = repo.commit("code", write=["slayer/x.py"])
    pushes = [Push(sha=s2, conclusion="success"), Push(sha=s1, conclusion="success")]
    assert gate_main(repo, monkeypatch, capsys, head=s3, pushes=pushes)[0] == "run=false\n"


def test_archive_push_after_a_success_runs(
    repo: GitRepo, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    repo.git("checkout", "-q", "-b", "feature")
    s1 = repo.commit("change", write=[CHANGE])
    s2 = repo.commit("archive", move=(CHANGE, OWN_ARCHIVE))
    assert gate_main(repo, monkeypatch, capsys, head=s2, pushes=[Push(sha=s1, conclusion="success")])[0] == (
        "run=true\n"
    )


def test_an_unfetchable_last_finished_commit_runs(
    repo: GitRepo, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    repo.git("checkout", "-q", "-b", "feature")
    s2 = repo.commit("code", write=["slayer/x.py"])
    pushes = [Push(sha="c" * 40, conclusion="success")]
    assert gate_main(repo, monkeypatch, capsys, head=s2, pushes=pushes)[0] == "run=true\n"


def test_main_skips_a_plain_push_after_a_success(repo: GitRepo, monkeypatch: pytest.MonkeyPatch) -> None:
    repo.git("update-ref", "refs/remotes/origin/main", "main")
    repo.git("checkout", "-q", "-b", "feature")
    before = repo.commit("change", write=[CHANGE])
    after = repo.commit("code", write=["slayer/x.py"])
    pages = {
        "https://api/repos/org/repo/actions/workflows/ci.yml/runs?branch=feature&event=pull_request&per_page=30": {
            "workflow_runs": [api_run(8, sha=before, prs=[7])]
        },
        "https://api/runs/8/jobs?per_page=100": {"jobs": [job("bq", "success")]},
    }
    monkeypatch.setattr(gate, "_api_get", lambda url, token: pages[url])
    event = {**PR_EVENT, "before": before, "after": after}
    output_dir = repo.path / ".out"
    output_dir.mkdir()
    assert run_main(output_dir, monkeypatch, event_name="pull_request", event=event) == "run=false\n"


# === tested-tree tiers ==============================================================================================

REPO_ID = 1184045599
FULL = "ci-full"
CONTRACT_TEST = "tests/test_contributing_guide.py"
FULL_JOBS = [*(f"full-tier / unit-tests ({n})" for n in range(1, 5)), "full-tier / integration-tests"]
FAST_JOBS = ["fast-tier"]
PY314_JOBS = [*(f"full-tier-py314 / unit-tests ({n})" for n in range(1, 5)), "full-tier-py314 / integration-tests"]
DB_SPECIFIC = [
    f"tests/integration/test_integration_{db}.py"
    for db in ("mysql", "mariadb", "clickhouse", "sqlserver", "trino", "oracle", "presto", "spark", "ossie_gate", "composites")
]
FAILING = ["failure", "timed_out", "startup_failure", "neutral", "stale", "action_required"]
#: Median 85, total 400: a fast set above 100 s escalates.
DURATIONS = {"tests/test_a.py": 10.0, "tests/test_b.py": 20.0, "tests/test_big.py": 150.0, "tests/test_rest.py": 220.0}
#: The durations file the commands read: the end-to-end fast sets stay far below a quarter.
FILE_DURATIONS = {
    "tests/test_rest.py": 1000.0, CONTRACT_TEST: 1.0, "tests/test_a.py": 1.0, "tests/integration/test_nb.py": 1.0
}
#: Copied from GET /repos/MotleyAI/slayer/actions/artifacts?name=shard-durations-3.11-1 (2026-12-06).
REAL_ARTIFACT: dict[str, Any] = {
    "id": 15992767559,
    "node_id": "MDg6QXJ0aWZhY3QxNTk5Mjc2NzU1OQ==",
    "name": "shard-durations-3.11-1",
    "size_in_bytes": 281994,
    "url": "https://api.github.com/repos/MotleyAI/slayer/actions/artifacts/15992767559",
    "archive_download_url": "https://api.github.com/repos/MotleyAI/slayer/actions/artifacts/15992767559/zip",
    "expired": False,
    "digest": "sha256:b29218db2fd359d6b19517473408c90b7e9d8c1f3da284bb3fd0c0a56d12981e",
    "created_at": "2026-12-06T14:47:48Z",
    "updated_at": "2026-12-06T14:47:48Z",
    "expires_at": "2026-12-20T14:47:47Z",
    "workflow_run": {
        "id": 47661780024,
        "repository_id": 1184045599,
        "head_repository_id": 1184045599,
        "head_branch": "egor/dev-2576-unit-suite-cut-the-test-side-cost-of-the",
        "head_sha": "3d8fb0f7d81b5cccd58acbf6434547d6792b6cb6",
    },
}
#: Copied from GET /repos/MotleyAI/slayer/actions/runs/47661780024/jobs (2026-12-06).
REAL_JOB: dict[str, Any] = {
    "id": 146120706792,
    "run_id": 47661780024,
    "workflow_name": "CI",
    "head_sha": "3d8fb0f7d81b5cccd58acbf6434547d6792b6cb6",
    "name": "py314-gate / gate",
    "status": "completed",
    "conclusion": "success",
    "run_attempt": 1,
}


def artifact(key: str, **changes: Any) -> dict[str, Any]:
    found = copy.deepcopy(REAL_ARTIFACT)
    found["name"] = f"tested-tree-{key}"
    found.update(changes)
    return found


def with_run(key: str, **run: Any) -> dict[str, Any]:
    return artifact(key, workflow_run={**REAL_ARTIFACT["workflow_run"], **run})


def api_job(name: str, conclusion: str | None, attempt: int = 1) -> dict[str, Any]:
    status = "completed" if conclusion else "in_progress"
    return {**REAL_JOB, "name": name, "conclusion": conclusion, "status": status, "run_attempt": attempt}


def tier_jobs(names: Sequence[str], conclusions: Sequence[str | None]) -> list[dict[str, Any]]:
    return [api_job(name, conclusion) for name, conclusion in zip(names, conclusions, strict=True)]


def full_run(sha: str, conclusion: str | None = "success", *, odd: tuple[str, str | None] | None = None) -> PriorRun:
    """A run of the full tier; ``odd`` = (job, conclusion) for the one job that differs."""
    jobs = [api_job(n, odd[1] if odd and n == odd[0] else conclusion) for n in FULL_JOBS]
    return sha, [api_job("lint", "success"), *jobs, api_job("fast-tier", "skipped")]


def fast_run(sha: str, conclusion: str | None = "success") -> PriorRun:
    return sha, [api_job("lint", "success"), *(api_job(n, "skipped") for n in FULL_JOBS), api_job("fast-tier", conclusion)]


def runs(*history: PriorRun) -> Callable[[], Iterable[PriorRun]]:
    return lambda: iter(history)


def decide_tiers(**overrides: Any) -> Any:
    """``gate.decide_tiers`` on a PR push after a green full run, with a small fast set; overrides replace inputs."""
    args: dict[str, Any] = {
        "event_name": "pull_request",
        "event": PR_EVENT,
        "full_jobs": FULL_JOBS,
        "fast_jobs": FAST_JOBS,
        "py314_jobs": PY314_JOBS,
        "key_recorded": lambda: False,
        "previous_runs": runs(full_run("s1")),
        "archived_since": lambda sha: False,
        "fast_modules": lambda: [CONTRACT_TEST, "tests/test_a.py"],
        "durations": DURATIONS,
        "deps_changed": lambda: False,
        "light_change": lambda: None,
        "base_recorded": no_call,
    }
    return gate.decide_tiers(**{**args, **overrides})


# --- the tested-tree key -------------------------------------------------------------------------------------------


def key_of(commit: str, *, tier: str = FULL, python: str = "3.11") -> str:
    key = gate.tree_key(commit=commit, tier=tier, python=python)
    assert key is not None
    return key


@pytest.mark.parametrize(
    "path",
    ["slayer/x.py", "tests/test_x.py", "architecture/index.yaml", "README.md", "CONTRIBUTING.md", "zensical.toml",
     "new_root_file"],
)
def test_the_key_changes_with_any_path_outside_openspec(repo: GitRepo, path: str) -> None:
    before = repo.commit("base", write=["slayer/x.py", "architecture/index.yaml", "zensical.toml", CHANGE])
    after = repo.commit("edit", append=[path]) if (repo.path / path).exists() else repo.commit("add", write=[path])
    assert key_of(before) != key_of(after)


def test_the_key_ignores_openspec(repo: GitRepo) -> None:
    before = repo.commit("change", write=["slayer/x.py", CHANGE])
    archived = repo.commit("archive", move=(CHANGE, OWN_ARCHIVE))
    edited = repo.commit("spec edit", append=[OWN_ARCHIVE], write=["openspec/specs/x/spec.md"])
    assert key_of(before) == key_of(archived) == key_of(edited)


def test_the_key_differs_by_tier_and_python(repo: GitRepo) -> None:
    head = repo.git("rev-parse", "HEAD")
    keys = {key_of(head), key_of(head, python="3.14"), key_of(head, tier="integration-mysql.yml")}
    assert len(keys) == 3
    assert all(len(k) == 64 and set(k) <= set("0123456789abcdef") for k in keys)


def test_the_key_is_the_checked_out_merge_commits_tree(repo: GitRepo) -> None:
    repo.git("checkout", "-q", "-b", "feature")
    feature = repo.commit("feature", write=["slayer/x.py"])
    repo.git("checkout", "-q", "main")
    repo.commit("main moved on", write=["slayer/y.py"])
    merge = repo.pr_merge()
    same_tree = repo.git("commit-tree", f"{merge}^{{tree}}", "-m", "same tree, no parents")
    assert key_of(merge) != key_of(feature)
    assert key_of(merge) == key_of(same_tree)


def test_an_unknown_commit_has_no_key(repo: GitRepo) -> None:
    assert gate.tree_key(commit="0" * 40, tier=FULL, python="3.11") is None


# --- record lookup -------------------------------------------------------------------------------------------------


def test_a_records_artifact_is_named_after_its_key() -> None:
    assert gate.record_name("abc") == "tested-tree-abc"


def test_a_live_same_repository_record_counts() -> None:
    assert gate.counts_as_record(artifact("k"), repo_id=REPO_ID) is True


@pytest.mark.parametrize(
    "found",
    [
        artifact("k", expired=True),
        {k: v for k, v in artifact("k").items() if k != "expired"},
        artifact("k", expired=None),
        artifact("k", expired="false"),
        with_run("k", head_repository_id=42),
        with_run("k", repository_id=42),
        with_run("k", head_repository_id=str(REPO_ID)),
        with_run("k", repository_id=None),
        with_run("k", repository_id=str(REPO_ID)),
        {**artifact("k"), "workflow_run": {k: v for k, v in REAL_ARTIFACT["workflow_run"].items() if k != "repository_id"}},
        {k: v for k, v in artifact("k").items() if k != "workflow_run"},
        artifact("k", workflow_run=None),
        artifact("k", workflow_run=[REAL_ARTIFACT["workflow_run"]]),
        artifact("k", workflow_run="47661780024"),
        {**artifact("k"), "workflow_run": {k: v for k, v in REAL_ARTIFACT["workflow_run"].items() if k != "head_repository_id"}},
    ],
    ids=[
        "expired",
        "expiry-unknown",
        "expiry-null",
        "expiry-a-string",
        "fork-run",
        "other-repository",
        "head-repository-id-a-string",
        "repository-id-null",
        "repository-id-a-string",
        "repository-id-missing",
        "workflow-run-missing",
        "workflow-run-null",
        "workflow-run-a-list",
        "workflow-run-a-string",
        "head-repository-id-missing",
    ],
)
def test_an_ill_formed_or_foreign_artifact_is_no_record(found: dict[str, Any]) -> None:
    assert gate.counts_as_record(found, repo_id=REPO_ID) is False


def lookup(page: dict[str, Any] | Exception, urls: list[str] | None = None) -> bool | None:
    def get(url: str) -> dict[str, Any]:
        if urls is not None:
            urls.append(url)
        if isinstance(page, Exception):
            raise page
        return page

    return gate.is_recorded(api="https://api", repo="org/repo", repo_id=REPO_ID, key="k", get=get)


def test_the_lookup_lists_the_keys_artifacts() -> None:
    urls: list[str] = []
    lookup({"total_count": 0, "artifacts": []}, urls)
    [url] = urls
    parsed = urllib.parse.urlsplit(url)
    assert parsed.path == "/repos/org/repo/actions/artifacts"
    assert urllib.parse.parse_qs(parsed.query)["name"] == ["tested-tree-k"]


@pytest.mark.parametrize(
    ("artifacts", "expected"),
    [
        ([artifact("k", expired=True), artifact("k")], True),
        ([artifact("k", expired=True), with_run("k", head_repository_id=42)], False),
        ([], False),
    ],
    ids=["one-live-record", "only-disqualified", "none"],
)
def test_the_lookup_counts_qualifying_records(artifacts: list[dict[str, Any]], expected: bool) -> None:
    assert lookup({"total_count": len(artifacts), "artifacts": artifacts}) is expected


@pytest.mark.parametrize(
    "page", [OSError("HTTP 502"), {"message": "Bad credentials"}, {"artifacts": "x"}], ids=["error", "no-list", "not-a-list"]
)
def test_an_undeterminable_lookup_is_none(page: dict[str, Any] | Exception) -> None:
    assert lookup(page) is None


# --- the tier decision ---------------------------------------------------------------------------------------------


def test_a_push_after_a_green_full_run_is_fast() -> None:
    tiers = decide_tiers()
    assert tiers.tier == "fast"
    assert tiers.unit == (CONTRACT_TEST, "tests/test_a.py")
    assert tiers.integration == ()
    assert tiers.py314 is False


@pytest.mark.parametrize(
    ("event_name", "action"),
    [("pull_request", "synchronize"), ("pull_request", "opened"), ("push", None), ("schedule", None),
     ("workflow_dispatch", None)],
)
def test_a_recorded_tree_runs_neither_tier(event_name: str, action: str | None) -> None:
    tiers = decide_tiers(
        event_name=event_name,
        event={**PR_EVENT, "action": action} if action else {},
        key_recorded=lambda: True,
        previous_runs=no_call,
        archived_since=no_call,
        fast_modules=no_call,
        deps_changed=no_call,
    )
    assert tiers.tier == "none"
    assert tiers.py314 is False


def labeled_event(added: str | None, *, carried: Iterable[str] = ()) -> dict[str, Any]:
    """A PR event: ``labeled`` with ``added`` (or ``synchronize`` when None), the PR carrying ``carried``."""
    labels = [{"name": name} for name in carried]
    event = {**PR_EVENT, "action": "synchronize", "pull_request": {**PR_EVENT["pull_request"], "labels": labels}}
    if added is not None:
        event = {**event, "action": "labeled", "label": {"name": added}}
    return event


def test_a_recorded_tree_is_reported_as_recorded() -> None:
    assert decide_tiers(key_recorded=lambda: True).recorded is True
    assert decide_tiers().recorded is False
    assert decide_tiers(event=labeled_event("full-ci", carried=["full-ci"])).recorded is False


@pytest.mark.parametrize("recorded", [False, None])
def test_another_label_runs_no_tier(recorded: bool | None) -> None:
    tiers = decide_tiers(
        event=labeled_event("bug", carried=["bug", "full-ci"]), key_recorded=lambda: recorded,
        previous_runs=no_call, archived_since=no_call, fast_modules=no_call, deps_changed=no_call,
    )
    assert (tiers.tier, tiers.recorded) == ("none", False)
    assert "bug" in tiers.reason


@pytest.mark.parametrize("added", ["full-ci", None], ids=["labeled", "later-push"])
def test_the_full_ci_label_runs_the_full_tier(added: str | None) -> None:
    tiers = decide_tiers(
        event=labeled_event(added, carried=["full-ci"]), previous_runs=no_call, archived_since=no_call,
        fast_modules=no_call,
    )
    assert tiers.tier == "full"
    assert "full-ci" in tiers.reason


def test_the_full_ci_label_yields_to_a_recorded_tree() -> None:
    assert decide_tiers(event=labeled_event("full-ci", carried=["full-ci"]), key_recorded=lambda: True).tier == "none"


def test_the_full_ci_label_runs_314_on_a_dependency_pr() -> None:
    tiers = decide_tiers(event=labeled_event("full-ci", carried=["full-ci"]), deps_changed=lambda: True)
    assert (tiers.tier, tiers.py314) == ("full", True)


def test_a_label_on_a_push_event_is_ignored() -> None:
    tiers = decide_tiers(event_name="push", event=labeled_event("bug"), previous_runs=no_call, fast_modules=no_call)
    assert tiers.tier == "full"


def test_an_older_failed_full_run_is_no_baseline_behind_a_newer_fast_pass() -> None:
    history = runs(fast_run("s2"), full_run("s1", odd=(FULL_JOBS[0], "failure")))
    assert decide_tiers(previous_runs=history).tier == "full"


def test_an_undeterminable_key_runs_the_full_tier() -> None:
    assert decide_tiers(key_recorded=lambda: None).tier == "full"


@pytest.mark.parametrize("event_name", ["push", "schedule", "workflow_dispatch"])
def test_other_events_run_the_full_tier_without_history(event_name: str) -> None:
    tiers = decide_tiers(
        event_name=event_name, event={}, previous_runs=no_call, archived_since=no_call, fast_modules=no_call,
        deps_changed=no_call,
    )
    assert tiers.tier == "full"
    assert tiers.py314 is False
    assert event_name in tiers.reason


@pytest.mark.parametrize("action", ["opened", "reopened"])
def test_a_new_pull_request_runs_the_full_tier(action: str) -> None:
    tiers = decide_tiers(event={**PR_EVENT, "action": action}, previous_runs=no_call, fast_modules=no_call)
    assert tiers.tier == "full"


@pytest.mark.parametrize(
    "history",
    [
        [],
        [fast_run("s2"), fast_run("s1")],
        [full_run("s1", odd=(FULL_JOBS[2], "cancelled"))],
        [full_run("s1", odd=(FULL_JOBS[4], "skipped"))],
        [full_run("s1", odd=(FULL_JOBS[0], None))],
        [("s1", [api_job(n, "success") for n in FULL_JOBS[:4]])],
        [("s1", [api_job(f"unit-tests (3.11, {n})", "success") for n in range(1, 5)])],
    ],
    ids=["no-runs", "fast-only", "a-shard-cancelled", "a-job-skipped", "a-job-unfinished", "a-job-missing",
         "old-job-names"],
)
def test_no_finished_full_tier_runs_the_full_tier(history: list[PriorRun]) -> None:
    tiers = decide_tiers(previous_runs=runs(*history))
    assert tiers.tier == "full"
    assert "never finished" in tiers.reason


def test_jobs_of_different_runs_are_never_combined() -> None:
    s2 = ("s2", [api_job(n, "success" if i < 2 else "cancelled") for i, n in enumerate(FULL_JOBS)])
    s1 = ("s1", [api_job(n, "cancelled" if i < 2 else "success") for i, n in enumerate(FULL_JOBS)])
    assert decide_tiers(previous_runs=runs(s2, s1)).tier == "full"


@pytest.mark.parametrize("conclusion", FAILING)
def test_a_full_tier_that_last_finished_unsuccessfully_runs_again(conclusion: str) -> None:
    history = runs(full_run("s2", odd=(FULL_JOBS[1], conclusion)), full_run("s1"))
    tiers = decide_tiers(previous_runs=history)
    assert tiers.tier == "full"
    assert FULL_JOBS[1] in tiers.reason
    assert conclusion in tiers.reason


@pytest.mark.parametrize("conclusion", FAILING)
def test_a_fast_tier_that_last_finished_unsuccessfully_runs_the_full_tier(conclusion: str) -> None:
    tiers = decide_tiers(previous_runs=runs(fast_run("s2", conclusion), full_run("s1")))
    assert tiers.tier == "full"
    assert "fast-tier" in tiers.reason


@pytest.mark.parametrize(
    "history",
    [
        [fast_run("s3"), full_run("s2"), full_run("s1", odd=(FULL_JOBS[0], "failure"))],
        [full_run("s4", "cancelled"), full_run("s3", "skipped"), fast_run("s2", None), full_run("s1")],
        [fast_run("s2", "cancelled"), fast_run("s1", "success"), full_run("s0")],
    ],
    ids=["older-failure-behind-successes", "unfinished-runs-looked-past", "cancelled-fast-run-looked-past"],
)
def test_the_newest_finished_tier_decides(history: list[PriorRun]) -> None:
    assert decide_tiers(previous_runs=runs(*history)).tier == "fast"


def test_a_failure_behind_unfinished_runs_still_counts() -> None:
    history = runs(full_run("s3", "cancelled"), fast_run("s2", "failure"), full_run("s1"))
    assert decide_tiers(previous_runs=history).tier == "full"


#: Tier-job conclusions of real runs, in FULL_JOBS / PY314_JOBS order: fail-fast cancelled the failing shard's
#: siblings (47354849680), and a newer push cancelled the run after the integration job failed (47347859689).
FAIL_FAST_311 = ["cancelled", "cancelled", "success", "failure", "success"]
FAIL_FAST_314 = ["cancelled", "success", "success", "success", "failure"]
CANCELLED_AFTER_FAILURE_311 = ["cancelled", "cancelled", "cancelled", "cancelled", "failure"]


@pytest.mark.parametrize(
    "jobs",
    [
        tier_jobs(FULL_JOBS, FAIL_FAST_311) + tier_jobs(PY314_JOBS, FAIL_FAST_314),
        tier_jobs(FULL_JOBS, CANCELLED_AFTER_FAILURE_311) + tier_jobs(PY314_JOBS, ["cancelled"] * 5),
        tier_jobs(FULL_JOBS, [None, None, "failure", None, None]),
        tier_jobs(FULL_JOBS[:3], [None, "failure", "cancelled"]),
    ],
    ids=["fail-fast-cancelled-siblings", "run-cancelled-after-a-failure", "siblings-still-running",
         "siblings-absent"],
)
def test_a_failed_full_tier_job_counts_beside_unfinished_siblings(jobs: list[dict[str, Any]]) -> None:
    tiers = decide_tiers(previous_runs=runs(("s2", jobs), full_run("s1")))
    assert tiers.tier == "full"
    assert "failure" in tiers.reason


def test_a_failed_fast_tier_counts_beside_a_cancelled_newer_run() -> None:
    history = runs(full_run("s3", "cancelled"), fast_run("s2", "timed_out"), full_run("s1"))
    assert decide_tiers(previous_runs=history).tier == "full"


def test_a_failed_dependency_pull_request_314_job_counts() -> None:
    s2 = ("s2", [*full_run("s2")[1], *tier_jobs(PY314_JOBS, ["success", "success", "failure", "success", "success"])])
    tiers = decide_tiers(previous_runs=runs(s2, full_run("s1")))
    assert tiers.tier == "full"
    assert PY314_JOBS[2] in tiers.reason


@pytest.mark.parametrize(
    "py314",
    [tier_jobs(PY314_JOBS, ["success"] * 5), [], [api_job("full-tier-py314", "skipped")]],
    ids=["passed", "not-called", "caller-skipped"],
)
def test_a_green_full_tier_without_a_failed_314_job_is_clean(py314: list[dict[str, Any]]) -> None:
    assert decide_tiers(previous_runs=runs(("s1", [*full_run("s1")[1], *py314]))).tier == "fast"


def test_a_314_job_alone_never_finishes_the_full_tier() -> None:
    s1 = ("s1", [*tier_jobs(FULL_JOBS, ["cancelled"] * 5), *tier_jobs(PY314_JOBS, ["success"] * 5)])
    tiers = decide_tiers(previous_runs=runs(s1))
    assert tiers.tier == "full"
    assert "never finished" in tiers.reason


def test_a_re_run_whose_failed_shards_now_pass_is_clean() -> None:
    first = tier_jobs(FULL_JOBS, FAIL_FAST_311)
    rerun = [api_job(job["name"], "success", attempt=2) for job in first if job["conclusion"] != "success"]
    assert decide_tiers(previous_runs=runs(("s2", [*first, *rerun]), full_run("s1"))).tier == "fast"


def test_a_re_run_that_fails_again_still_counts() -> None:
    first = tier_jobs(FULL_JOBS, ["success"] * 5)
    rerun = [api_job(FULL_JOBS[0], "failure", attempt=2)]
    assert decide_tiers(previous_runs=runs(("s2", [*first, *rerun]), full_run("s1"))).tier == "full"


def test_jobs_outside_the_tiers_are_ignored() -> None:
    s1 = ("s1", [api_job("lint", "failure"), api_job("type-check", "failure"), *full_run("s1")[1]])
    assert decide_tiers(previous_runs=runs(s1)).tier == "fast"


def test_the_archive_check_starts_at_the_newest_full_finish() -> None:
    seen: list[str] = []

    def archived_since(sha: str) -> bool | None:
        seen.append(sha)
        return sha == "s2"

    tiers = decide_tiers(previous_runs=runs(fast_run("s3"), full_run("s2"), full_run("s1")), archived_since=archived_since)
    assert tiers.tier == "full"
    assert "archive" in tiers.reason
    assert seen == ["s2"]


def test_an_undeterminable_archive_check_runs_the_full_tier() -> None:
    assert decide_tiers(archived_since=lambda sha: None).tier == "full"


def test_unreadable_history_runs_the_full_tier() -> None:
    def broken() -> Iterable[PriorRun]:
        raise OSError("HTTP 502")

    tiers = decide_tiers(previous_runs=broken)
    assert tiers.tier == "full"
    assert "HTTP 502" in tiers.reason


def test_an_undeterminable_fast_set_runs_the_full_tier() -> None:
    assert decide_tiers(fast_modules=lambda: None).tier == "full"


@pytest.mark.parametrize(
    ("modules", "tier"),
    [
        (["tests/test_big.py"], "full"),
        (["tests/test_a.py", "tests/test_b.py"], "fast"),
        ([f"tests/test_new_{i}.py" for i in range(2)], "full"),
        (["tests/test_new_0.py"], "fast"),
    ],
    ids=["recorded-above-a-quarter", "recorded-below", "unrecorded-weigh-the-median", "one-unrecorded-below"],
)
def test_a_fast_set_above_one_shards_share_escalates(modules: list[str], tier: str) -> None:
    tiers = decide_tiers(fast_modules=lambda: modules)
    assert tiers.tier == tier
    if tier == "full":
        assert "escalat" in tiers.reason


def test_the_history_rules_precede_escalation() -> None:
    tiers = decide_tiers(
        previous_runs=runs(full_run("s2", odd=(FULL_JOBS[0], "failure"))), fast_modules=lambda: ["tests/test_big.py"]
    )
    assert "failure" in tiers.reason


def test_the_fast_tier_reports_its_integration_subset() -> None:
    modules = [CONTRACT_TEST, "tests/integration/test_notebooks.py", "tests/test_a.py"]
    recorded = {**DURATIONS, CONTRACT_TEST: 1.0, "tests/integration/test_notebooks.py": 1.0}
    tiers = decide_tiers(fast_modules=lambda: modules, durations=recorded)
    assert tiers.tier == "fast"
    assert tiers.unit == tuple(modules)
    assert tiers.integration == ("tests/integration/test_notebooks.py",)


@pytest.mark.parametrize(("deps", "py314"), [(True, True), (False, False), (None, True)])
def test_a_full_tier_on_a_dependency_changing_pull_request_adds_314(deps: bool | None, py314: bool) -> None:
    tiers = decide_tiers(event={**PR_EVENT, "action": "opened"}, previous_runs=no_call, deps_changed=lambda: deps)
    assert tiers.tier == "full"
    assert tiers.py314 is py314


def test_a_fast_tier_never_adds_314() -> None:
    tiers = decide_tiers(deps_changed=no_call)
    assert tiers.tier == "fast"
    assert tiers.py314 is False


# --- the fast set --------------------------------------------------------------------------------------------------


def test_the_fast_set_is_the_test_modules_the_pull_request_adds_or_changes(repo: GitRepo) -> None:
    base = [
        "tests/test_old.py", "tests/test_gone.py", "tests/test_renamed_from.py", "tests/conftest.py",
        "tests/_helper.py", "tests/integration/test_integration_mysql.py", "tests/fixtures/data/thing.yaml",
    ]
    repo.commit("base", write=base)
    repo.git("checkout", "-q", "-b", "feature")
    repo.commit(
        "feature",
        write=["tests/test_new.py", "tests/sub/test_deep.py", "tests/integration/test_notebooks.py", "slayer/x.py",
               "tests/sample_test.py", "tests/_new_helper.py"],
        append=["tests/test_old.py", "tests/conftest.py", "tests/_helper.py",
                "tests/integration/test_integration_mysql.py", "tests/fixtures/data/thing.yaml"],
        remove=["tests/test_gone.py"],
        move=("tests/test_renamed_from.py", "tests/test_renamed_to.py"),
    )
    repo.git("checkout", "-q", "main")
    repo.commit("main moved on", write=["tests/test_main_only.py"])
    merge = repo.pr_merge()
    assert gate.fast_set(commit=merge) == sorted([
        CONTRACT_TEST, "tests/integration/test_notebooks.py", "tests/sub/test_deep.py", "tests/test_new.py",
        "tests/test_old.py", "tests/test_renamed_to.py",
    ])


@pytest.mark.parametrize("db_file", DB_SPECIFIC)
def test_db_specific_modules_stay_out_of_the_fast_set(repo: GitRepo, db_file: str) -> None:
    repo.git("checkout", "-q", "-b", "feature")
    repo.commit("db suite", write=[db_file])
    modules = gate.fast_set(commit=repo.pr_merge())
    assert modules == [CONTRACT_TEST]
    assert gate.integration_subset(modules or []) == []


def test_helper_only_changes_select_only_the_contract_test(repo: GitRepo) -> None:
    repo.git("checkout", "-q", "-b", "feature")
    repo.commit("helpers", write=["tests/conftest.py", "tests/_x.py", "tests/fixtures/f.json", "tests/integration/_y.py"])
    assert gate.fast_set(commit=repo.pr_merge()) == [CONTRACT_TEST]


ADDOPTS_PYPROJECT = (
    '[tool.pytest.ini_options]\ntestpaths = ["tests"]\n'
    'addopts = "--ignore=tests/perf --ignore tests/fixtures/ossie_corpus -p no:cacheprovider"\n'
)


def test_modules_under_pytests_ignored_paths_stay_out_of_the_fast_set(repo: GitRepo) -> None:
    repo.commit("pytest config", files={"pyproject.toml": ADDOPTS_PYPROJECT})
    repo.git("checkout", "-q", "-b", "feature")
    repo.commit(
        "re-vendor",
        write=["tests/perf/test_bench.py", "tests/perf/compare/test_logic.py",
               "tests/fixtures/ossie_corpus/compliance/portability/grader/test_grade.py",
               "tests/fixtures/other/test_kept.py", "tests/perfect/test_kept.py"],
    )
    assert gate.fast_set(commit=repo.pr_merge()) == [
        "tests/fixtures/other/test_kept.py", "tests/perfect/test_kept.py", CONTRACT_TEST,
    ]


def test_the_ignored_paths_follow_the_checked_out_addopts(repo: GitRepo) -> None:
    repo.commit("pytest config", files={"pyproject.toml": ADDOPTS_PYPROJECT.replace("tests/perf", "tests/slow")})
    repo.git("checkout", "-q", "-b", "feature")
    repo.commit("tests", write=["tests/perf/test_bench.py", "tests/slow/test_x.py"])
    assert gate.fast_set(commit=repo.pr_merge()) == ["tests/perf/test_bench.py", CONTRACT_TEST]


def test_the_repos_pytest_ignores_are_read_from_addopts() -> None:
    pyproject = (Path(__file__).resolve().parents[1] / "pyproject.toml").read_text()
    assert gate.pytest_ignores(pyproject) == ["tests/perf", "tests/fixtures/ossie_corpus", "tests/fixtures/ossie_formula"]


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        (ADDOPTS_PYPROJECT, ["tests/perf", "tests/fixtures/ossie_corpus"]),
        ('[tool.pytest.ini_options]\naddopts = ["--ignore=a", "-q", "--ignore", "b/"]\n', ["a", "b"]),
        ('[tool.pytest.ini_options]\naddopts = "--ignore=./tests/perf/ --ignore tests//x/../y"\n', ["tests/perf", "tests/y"]),
        ('[tool.pytest.ini_options]\ntestpaths = ["tests"]\n', []),
        ('[project]\nname = "x"\n', []),
    ],
    ids=["string", "list", "unnormalized", "no-addopts", "no-pytest-section"],
)
def test_pytest_ignores(text: str, expected: list[str]) -> None:
    assert gate.pytest_ignores(text) == expected


@pytest.mark.parametrize("name", ["tests/test_two words.py", "tests/test_tab\there.py"])
def test_a_module_path_the_job_output_cannot_carry_has_no_fast_set(repo: GitRepo, name: str) -> None:
    repo.git("checkout", "-q", "-b", "feature")
    repo.commit("tests", write=[name])
    assert gate.fast_set(commit=repo.pr_merge()) is None


def test_a_module_path_git_would_quote_is_selected_verbatim(repo: GitRepo) -> None:
    repo.git("checkout", "-q", "-b", "feature")
    repo.commit("tests", write=['tests/test_"quoted".py'])
    assert gate.fast_set(commit=repo.pr_merge()) == ['tests/test_"quoted".py', CONTRACT_TEST]


def test_the_db_specific_list_is_the_nine_ignored_suites() -> None:
    assert gate.DB_SPECIFIC == set(DB_SPECIFIC)


def test_an_unknown_commit_has_no_fast_set(repo: GitRepo) -> None:
    assert gate.fast_set(commit="0" * 40) is None


def test_the_integration_subset_is_the_modules_under_tests_integration() -> None:
    modules = [CONTRACT_TEST, "tests/integration/test_a.py", "tests/integration/sub/test_b.py", "tests/test_c.py"]
    assert gate.integration_subset(modules) == ["tests/integration/test_a.py", "tests/integration/sub/test_b.py"]


@pytest.mark.parametrize(
    ("modules", "expected"),
    [
        (["tests/test_big.py"], True),
        (["tests/test_a.py", "tests/test_b.py"], False),
        ([f"tests/test_new_{i}.py" for i in range(2)], True),
        (["tests/test_new_0.py", "tests/test_a.py"], False),
        ([], False),
    ],
)
def test_escalation_is_above_a_quarter_of_the_recorded_unit_total(modules: list[str], expected: bool) -> None:
    assert gate.escalates(modules, durations=DURATIONS) is expected


def test_escalation_at_exactly_a_quarter_does_not_escalate() -> None:
    assert gate.escalates(["tests/x.py"], durations={"tests/x.py": 1.0, "tests/y.py": 3.0}) is False


# --- the dependency rule -------------------------------------------------------------------------------------------

PYPROJECT = '[project]\nname = "x"\nversion = "1.0.0"\ndependencies = ["a>=1"]\n'


@pytest.fixture
def deps_repo(repo: GitRepo) -> GitRepo:
    repo.commit("deps", files={"pyproject.toml": PYPROJECT, "poetry.lock": "lock\n", ".github/actions/poetry-env/action.yml": "a\n"})
    return repo


@pytest.mark.parametrize(
    ("change", "expected"),
    [
        ({"files": {"pyproject.toml": PYPROJECT.replace("1.0.0", "1.0.1")}}, False),
        ({"files": {"pyproject.toml": PYPROJECT.replace("a>=1", "a>=2")}}, True),
        ({"files": {"pyproject.toml": PYPROJECT + "[tool.x]\ny = 1\n"}}, True),
        ({"append": ["poetry.lock"]}, True),
        ({"append": [".github/actions/poetry-env/action.yml"]}, True),
        ({"write": [".github/actions/poetry-env/new.sh"]}, True),
        ({"write": ["slayer/x.py"]}, False),
    ],
    ids=["version-only", "dependency", "other-pyproject-edit", "lock", "poetry-env", "poetry-env-new-file", "unrelated"],
)
def test_the_dependency_rule(deps_repo: GitRepo, change: dict[str, Any], expected: bool) -> None:
    head = deps_repo.commit("change", **change)
    assert gate.deps_changed(event_name="pull_request", commit=head) is expected


def test_the_dependency_rule_takes_extra_paths(deps_repo: GitRepo) -> None:
    head = deps_repo.commit("workflow", write=[".github/workflows/latest-deps.yml"])
    assert gate.deps_changed(event_name="pull_request", commit=head) is False
    assert gate.deps_changed(event_name="pull_request", commit=head, also=[".github/workflows/latest-deps.yml"]) is True


@pytest.mark.parametrize("event_name", ["push", "schedule", "workflow_dispatch"])
def test_other_events_count_as_a_dependency_change(event_name: str) -> None:
    assert gate.deps_changed(event_name=event_name, commit="0" * 40) is True


def test_an_undeterminable_dependency_change_is_none(repo: GitRepo) -> None:
    assert gate.deps_changed(event_name="pull_request", commit="0" * 40) is None


# --- the tier and key commands -------------------------------------------------------------------------------------


def run_command(
    repo: GitRepo, monkeypatch: pytest.MonkeyPatch, argv: list[str], *, event_name: str, event: dict[str, Any],
    get: Callable[[str], dict[str, Any]],
) -> dict[str, str]:
    """Run ``gate.main(argv)`` in ``repo`` with ``get`` as the API; returns its ``$GITHUB_OUTPUT`` entries."""
    repo.git("update-ref", "refs/remotes/origin/main", "main")
    monkeypatch.setattr(gate, "_api_get", lambda url, token: get(url))
    out = repo.path.parent / f"{repo.path.name}-out"
    out.mkdir(exist_ok=True)
    (out / "event.json").write_text(json.dumps(event))
    output = out / "github_output"
    output.unlink(missing_ok=True)
    for name, value in {
        "GITHUB_EVENT_NAME": event_name,
        "GITHUB_EVENT_PATH": str(out / "event.json"),
        "GITHUB_OUTPUT": str(output),
        "GITHUB_REPOSITORY": "org/repo",
        "GITHUB_REPOSITORY_ID": str(REPO_ID),
        "GITHUB_RUN_ID": "1",
        "GITHUB_API_URL": "https://api",
        "GH_TOKEN": "t",
    }.items():
        monkeypatch.setenv(name, value)
    assert gate.main(argv) == 0
    return dict(line.split("=", 1) for line in output.read_text().splitlines())


def api(records: Iterable[str] = (), pages: dict[str, Any] | None = None) -> Callable[[str], dict[str, Any]]:
    """A fake Actions API: ``records`` are the keys with a live record; ``pages`` answer other URLs."""
    recorded = {f"tested-tree-{k}" for k in records}

    def get(url: str) -> dict[str, Any]:
        parsed = urllib.parse.urlsplit(url)
        if parsed.path.endswith("/actions/artifacts"):
            [name] = urllib.parse.parse_qs(parsed.query)["name"]
            found = [artifact(name.removeprefix("tested-tree-"))] if name in recorded else []
            return {"total_count": len(found), "artifacts": found}
        return (pages or {})[url]

    return get


def tiers_argv() -> list[str]:
    jobs = [arg for name in FULL_JOBS for arg in ("--full-job", name)]
    jobs += [arg for name in PY314_JOBS for arg in ("--py314-job", name)]
    return ["tiers", "--workflow", "ci.yml", "--python", "3.11", *jobs, "--fast-job", "fast-tier"]


def write_durations(repo: GitRepo, text: str) -> Path:
    """Write the durations file the tier command reads from the working tree, untracked."""
    path = repo.path / gate.DURATIONS_PATH
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)
    return path


def pr_event(*, before: str, after: str, action: str = "synchronize") -> dict[str, Any]:
    head = {**PR_EVENT["pull_request"]["head"], "sha": after}
    return {**PR_EVENT, "action": action, "before": before, "after": after,
            "pull_request": {**PR_EVENT["pull_request"], "head": head},
            "repository": {"id": REPO_ID, "full_name": "org/repo"}}


@pytest.fixture
def durations_file(repo: GitRepo) -> Path:
    return write_durations(repo, json.dumps(FILE_DURATIONS))


def history_pages(*shas: str) -> dict[str, Any]:
    """The PR's earlier ci.yml runs, newest first, each a green full tier."""
    listed = [api_run(100 - i, sha=sha, prs=[7]) for i, sha in enumerate(shas)]
    return {
        "https://api/repos/org/repo/actions/workflows/ci.yml/runs?branch=feature&event=pull_request&per_page=30": (
            runs_page(*listed)
        ),
        **{f"https://api/runs/{r['id']}/jobs?per_page=100": {"jobs": full_run(r["head_sha"])[1]} for r in listed},
    }


def test_an_archive_only_push_after_a_full_pass_runs_neither_tier(
    repo: GitRepo, monkeypatch: pytest.MonkeyPatch, durations_file: Path
) -> None:
    repo.git("checkout", "-q", "-b", "feature")
    s1 = repo.commit("change", write=[CHANGE, "slayer/x.py", "tests/test_x.py"])
    passed = key_of(repo.pr_merge())
    repo.git("checkout", "-q", "feature")
    s2 = repo.commit("archive", move=(CHANGE, OWN_ARCHIVE))
    repo.pr_merge()
    out = run_command(
        repo, monkeypatch, tiers_argv(), event_name="pull_request", event=pr_event(before=s1, after=s2),
        get=api(records=[passed]),
    )
    assert (out["full"], out["fast"], out["py314"]) == ("false", "false", "false")
    assert out["key"] == passed


def test_a_test_only_push_after_a_full_pass_runs_the_fast_tier(
    repo: GitRepo, monkeypatch: pytest.MonkeyPatch, durations_file: Path
) -> None:
    repo.git("checkout", "-q", "-b", "feature")
    s1 = repo.commit("change", write=[CHANGE, "slayer/x.py"])
    s2 = repo.commit("tests", write=["tests/test_a.py", "tests/integration/test_nb.py"])
    merge = repo.pr_merge()
    out = run_command(
        repo, monkeypatch, tiers_argv(), event_name="pull_request", event=pr_event(before=s1, after=s2),
        get=api(pages=history_pages(s1)),
    )
    assert (out["full"], out["fast"], out["py314"]) == ("false", "true", "false")
    assert out["fast-unit"].split() == ["tests/integration/test_nb.py", "tests/test_a.py", CONTRACT_TEST]
    assert out["fast-integration"].split() == ["tests/integration/test_nb.py"]
    assert out["key"] == key_of(merge)


@pytest.mark.parametrize(
    "durations", ['{"tests/test_a.py": "x"}', '{"tests/test_a.py": NaN}', '{"tests/test_a.py": -1}', "[1]", "{"],
    ids=["not-a-number", "nan", "negative", "not-a-mapping", "unparsable"],
)
def test_an_unusable_durations_file_runs_the_full_tier(
    repo: GitRepo, monkeypatch: pytest.MonkeyPatch, durations: str
) -> None:
    write_durations(repo, durations)
    repo.git("checkout", "-q", "-b", "feature")
    s1 = repo.commit("change", write=["slayer/x.py"])
    s2 = repo.commit("tests", write=["tests/test_a.py"])
    repo.pr_merge()
    out = run_command(
        repo, monkeypatch, tiers_argv(), event_name="pull_request", event=pr_event(before=s1, after=s2),
        get=api(pages=history_pages(s1)),
    )
    assert (out["full"], out["fast"]) == ("true", "false")


def test_a_first_push_changing_dependencies_runs_the_full_tier_and_314(
    repo: GitRepo, monkeypatch: pytest.MonkeyPatch, durations_file: Path
) -> None:
    repo.git("checkout", "-q", "-b", "feature")
    s1 = repo.commit("lock", write=["poetry.lock"])
    repo.pr_merge()
    out = run_command(
        repo, monkeypatch, tiers_argv(), event_name="pull_request",
        event=pr_event(before="0" * 40, after=s1, action="opened"), get=api(),
    )
    assert (out["full"], out["fast"], out["py314"]) == ("true", "false", "true")
    assert out["fast-unit"] == ""


@pytest.mark.parametrize(("recorded", "full"), [(False, "true"), (True, "false")])
def test_a_push_to_main_runs_the_full_tier_unless_its_tree_passed(
    repo: GitRepo, monkeypatch: pytest.MonkeyPatch, durations_file: Path, recorded: bool, full: str
) -> None:
    head = repo.commit("merged", write=["slayer/x.py", "poetry.lock"])
    key = key_of(head)
    out = run_command(
        repo, monkeypatch, tiers_argv(), event_name="push",
        event={"after": head, "repository": {"id": REPO_ID}}, get=api(records=[key] if recorded else []),
    )
    assert (out["full"], out["fast"], out["py314"], out["key"]) == (full, "false", "false", key)
    assert out["recorded"] == str(recorded).lower()
    assert out["key-py314"] == key_of(head, python=gate.PY314)


def test_the_tier_command_logs_its_rule(
    repo: GitRepo, monkeypatch: pytest.MonkeyPatch, durations_file: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    out = run_command(repo, monkeypatch, tiers_argv(), event_name="schedule", event={}, get=api())
    assert out["full"] == "true"
    assert "schedule" in capsys.readouterr().out


@pytest.mark.parametrize(("recorded", "run"), [(False, "true"), (True, "false")])
def test_the_key_gate(repo: GitRepo, monkeypatch: pytest.MonkeyPatch, recorded: bool, run: str) -> None:
    key = key_of(repo.git("rev-parse", "HEAD"), tier="integration-mysql.yml")
    out = run_command(
        repo, monkeypatch, ["key", "--tier", "integration-mysql.yml", "--python", "3.11"], event_name="pull_request",
        event=pr_event(before="0" * 40, after="a" * 40), get=api(records=[key] if recorded else []),
    )
    assert out == {"run": run, "key": key}


def test_the_key_gate_runs_when_the_lookup_fails(repo: GitRepo, monkeypatch: pytest.MonkeyPatch) -> None:
    def broken(url: str) -> dict[str, Any]:
        raise OSError("HTTP 502")

    out = run_command(
        repo, monkeypatch, ["key", "--tier", "integration-mysql.yml", "--python", "3.11"], event_name="push",
        event={}, get=broken,
    )
    assert out["run"] == "true"


@pytest.mark.parametrize(
    ("event_name", "write", "run"),
    [
        ("pull_request", ".github/workflows/latest-deps.yml", "true"),
        ("pull_request", "slayer/x.py", "false"),
        ("schedule", "slayer/x.py", "true"),
    ],
)
def test_the_dependency_command(
    deps_repo: GitRepo, monkeypatch: pytest.MonkeyPatch, event_name: str, write: str, run: str
) -> None:
    deps_repo.commit("change", write=[write])
    out = run_command(
        deps_repo, monkeypatch, ["deps", "--also", ".github/workflows/latest-deps.yml"], event_name=event_name, event={},
        get=api(),
    )
    assert out == {"run": run}


# --- the lint and type-check records -------------------------------------------------------------------------------

LINT, TYPE_CHECK = "ci-lint", "ci-type-check"


def with_one_x(repo: GitRepo, *, orphan: bool = False) -> None:
    """``origin/1.x``: a fix on top of the root commit (``orphan``: on unrelated history)."""
    if orphan:
        repo.git("checkout", "-q", "--orphan", "1.x")
        repo.git("rm", "-rq", "--cached", ".")
    else:
        repo.git("checkout", "-q", "-b", "1.x")
    repo.commit("1.x fix", write=["slayer/fix.py"])
    repo.git("checkout", "-q", "-f", "main")
    repo.git("update-ref", "refs/remotes/origin/1.x", "1.x")


def lint_event(*, base: str, head: str) -> dict[str, Any]:
    event = pr_event(before="0" * 40, after=head)
    return {**event, "pull_request": {**event["pull_request"], "base": {"ref": "main", "sha": base}}}


def tiers_outputs(
    repo: GitRepo, monkeypatch: pytest.MonkeyPatch, *, event_name: str = "pull_request",
    event: dict[str, Any] | None = None, records: Iterable[str] = (),
) -> dict[str, str]:
    return run_command(repo, monkeypatch, tiers_argv(), event_name=event_name,
                       event=event or {"repository": {"id": REPO_ID}}, get=api(records=records))


def feature_merge(repo: GitRepo, *, write: Iterable[str] = ("slayer/x.py",)) -> tuple[str, str]:
    """A PR from ``feature`` (created if absent) checked out as its merge commit: (base SHA, head SHA)."""
    if "feature" not in repo.git("branch", "--list", "feature"):
        repo.git("checkout", "-q", "-b", "feature", "main")
    else:
        repo.git("checkout", "-q", "feature")
    head = repo.commit("change", write=write)
    base = repo.git("rev-parse", "main")
    repo.pr_merge()
    return base, head


def test_the_tiers_command_writes_the_lint_and_type_check_keys(repo: GitRepo, monkeypatch: pytest.MonkeyPatch) -> None:
    with_one_x(repo)
    base, head = feature_merge(repo)
    out = tiers_outputs(repo, monkeypatch, event=lint_event(base=base, head=head))
    merge = repo.git("rev-parse", "HEAD")
    assert out["key-type-check"] == key_of(merge, tier=TYPE_CHECK)
    assert re.fullmatch(r"[0-9a-f]{64}", out["key-lint"])
    assert len({out["key"], out["key-lint"], out["key-type-check"]}) == 3
    assert (out["lint-recorded"], out["type-check-recorded"]) == ("false", "false")


def test_only_the_lint_key_reads_openspec(repo: GitRepo, monkeypatch: pytest.MonkeyPatch) -> None:
    first = tiers_outputs(repo, monkeypatch, event_name="push")
    repo.commit("spec edit", write=["openspec/specs/x/spec.md"])
    second = tiers_outputs(repo, monkeypatch, event_name="push")
    assert second["key-type-check"] == first["key-type-check"]
    assert second["key"] == first["key"]
    assert second["key-lint"] != first["key-lint"]


@pytest.mark.parametrize("side", ["head", "base"])
def test_the_lint_key_follows_the_merge_bases_with_1x(repo: GitRepo, monkeypatch: pytest.MonkeyPatch, side: str) -> None:
    """A forward merge of 1.x that keeps the tree byte-identical still changes the lint key."""
    with_one_x(repo)
    base, head = feature_merge(repo)
    before = tiers_outputs(repo, monkeypatch, event=lint_event(base=base, head=head))
    repo.git("checkout", "-q", "feature" if side == "head" else "main")
    repo.git("merge", "-q", "-s", "ours", "--no-edit", "1.x")
    head, base = repo.git("rev-parse", "feature"), repo.git("rev-parse", "main")
    repo.pr_merge()
    after = tiers_outputs(repo, monkeypatch, event=lint_event(base=base, head=head))
    assert after["key-type-check"] == before["key-type-check"]
    assert after["key-lint"] != before["key-lint"]


@pytest.mark.parametrize("side", ["head", "base"])
def test_an_empty_commit_keeps_the_lint_key(repo: GitRepo, monkeypatch: pytest.MonkeyPatch, side: str) -> None:
    with_one_x(repo)
    base, head = feature_merge(repo)
    before = tiers_outputs(repo, monkeypatch, event=lint_event(base=base, head=head))
    repo.git("checkout", "-q", "feature" if side == "head" else "main")
    repo.git("commit", "-q", "--allow-empty", "-m", "empty")
    head, base = repo.git("rev-parse", "feature"), repo.git("rev-parse", "main")
    repo.pr_merge()
    after = tiers_outputs(repo, monkeypatch, event=lint_event(base=base, head=head))
    assert after["key-lint"] == before["key-lint"] != ""


def test_the_lint_key_follows_the_head_tree(repo: GitRepo, monkeypatch: pytest.MonkeyPatch) -> None:
    """The guard reads the head's specs: one merge tree from two head trees gives two keys."""
    spec = "openspec/specs/x/spec.md"
    with_one_x(repo)
    feature_merge(repo)
    repo.git("checkout", "-q", "main")
    base = repo.commit("spec on main", write=[spec])
    merge_without = repo.pr_merge()
    without = tiers_outputs(repo, monkeypatch, event=lint_event(base=base, head=repo.git("rev-parse", "feature")))
    repo.git("checkout", "-q", "feature")
    head = repo.commit("same spec on the head", write=[spec])
    merge_with = repo.pr_merge()
    with_spec = tiers_outputs(repo, monkeypatch, event=lint_event(base=base, head=head))
    assert repo.git("rev-parse", f"{merge_with}^{{tree}}") == repo.git("rev-parse", f"{merge_without}^{{tree}}")
    assert with_spec["key-lint"] != without["key-lint"]


@pytest.mark.parametrize("one_x", ["missing", "unrelated"])
def test_a_lint_key_without_merge_bases_is_empty(repo: GitRepo, monkeypatch: pytest.MonkeyPatch, one_x: str) -> None:
    if one_x == "unrelated":
        with_one_x(repo, orphan=True)
    base, head = feature_merge(repo)
    out = tiers_outputs(repo, monkeypatch, event=lint_event(base=base, head=head))
    assert (out["key-lint"], out["lint-recorded"]) == ("", "false")
    assert out["key-type-check"] != ""


def test_a_push_lint_key_carries_no_history(repo: GitRepo, monkeypatch: pytest.MonkeyPatch) -> None:
    without = tiers_outputs(repo, monkeypatch, event_name="push")
    with_one_x(repo)
    with_history = tiers_outputs(repo, monkeypatch, event_name="push")
    assert with_history["key-lint"] == without["key-lint"] != ""


def test_lint_and_type_check_are_recorded_by_their_own_keys(repo: GitRepo, monkeypatch: pytest.MonkeyPatch) -> None:
    first = tiers_outputs(repo, monkeypatch, event_name="push")
    full_only = tiers_outputs(repo, monkeypatch, event_name="push", records=[first["key"]])
    assert (full_only["recorded"], full_only["lint-recorded"], full_only["type-check-recorded"]) == (
        "true", "false", "false")
    both = tiers_outputs(repo, monkeypatch, event_name="push", records=[first["key-lint"], first["key-type-check"]])
    assert (both["recorded"], both["lint-recorded"], both["type-check-recorded"]) == ("false", "true", "true")


def test_a_failed_lint_or_type_check_lookup_is_unrecorded(repo: GitRepo, monkeypatch: pytest.MonkeyPatch) -> None:
    def broken(url: str) -> dict[str, Any]:
        raise OSError("HTTP 502")

    out = run_command(repo, monkeypatch, tiers_argv(), event_name="push", event={"repository": {"id": REPO_ID}},
                      get=broken)
    assert (out["lint-recorded"], out["type-check-recorded"]) == ("false", "false")
    assert out["key-type-check"] != ""


@pytest.mark.parametrize(("failing", "kept"), [("lint", "type-check"), ("type-check", "lint")])
def test_one_failed_lookup_leaves_the_other_record(
    repo: GitRepo, monkeypatch: pytest.MonkeyPatch, failing: str, kept: str,
) -> None:
    keys = tiers_outputs(repo, monkeypatch, event_name="push")
    get = failing_for(keys[f"key-{failing}"], api(records=[keys["key-lint"], keys["key-type-check"]]))
    out = run_command(repo, monkeypatch, tiers_argv(), event_name="push", event={"repository": {"id": REPO_ID}},
                      get=get)
    assert (out[f"{failing}-recorded"], out[f"{kept}-recorded"]) == ("false", "true")


# === the light tier =================================================================================================

REPO_ROOT = Path(__file__).resolve().parents[1]
DOCS, VERSION, OPENSPEC = "docs", "version", "openspec"
LIGHT_DOCS = frozenset({DOCS})
#: Stand-in reader lists: a DB-specific suite and a module under a pytest-ignored path are listed to be left out.
FAKE_DOCS_READERS = ("tests/test_docs_a.py", "tests/integration/test_nb.py", DB_SPECIFIC[0], "tests/perf/test_docs_bench.py")
FAKE_VERSION_READERS = ("tests/test_version_a.py", "tests/test_docs_a.py")
DOCS_SET = ("tests/integration/test_nb.py", CONTRACT_TEST, "tests/test_docs_a.py")
VERSION_SET = (CONTRACT_TEST, "tests/test_docs_a.py", "tests/test_version_a.py")


@pytest.fixture
def readers(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(gate, "DOCS_READERS", FAKE_DOCS_READERS)
    monkeypatch.setattr(gate, "VERSION_READERS", FAKE_VERSION_READERS)


# --- the light-change classifier -----------------------------------------------------------------------------------

BUMPED = PYPROJECT.replace("1.0.0", "1.0.1")


def light_merge(repo: GitRepo, **change: Any) -> str:
    """Commit ``change`` on a feature branch over a base with docs and a pyproject; check out the PR merge."""
    repo.commit(
        "base",
        files={"pyproject.toml": PYPROJECT, "docs/old.md": "old\n", "docs/sub/b.md": "b\n", "zensical.toml": "x\n"},
    )
    repo.git("checkout", "-q", "-b", "feature")
    repo.commit("change", **change)
    return repo.pr_merge()


@pytest.mark.parametrize(
    ("change", "expected"),
    [
        ({"write": ["docs/new.md"]}, {DOCS}),
        ({"append": ["docs/sub/b.md"]}, {DOCS}),
        ({"remove": ["docs/old.md"]}, {DOCS}),
        ({"append": ["zensical.toml"]}, {DOCS}),
        ({"write": [CHANGE]}, {OPENSPEC}),
        ({"files": {"pyproject.toml": BUMPED}}, {VERSION}),
        ({"write": ["docs/new.md", CHANGE], "append": ["zensical.toml"], "files": {"pyproject.toml": BUMPED}},
         {DOCS, OPENSPEC, VERSION}),
        ({"write": ["docs/new.md", "slayer/x.py"]}, None),
        ({"write": ["docs/new.md", "tests/test_x.py"]}, None),
        ({"write": ["docs/new.md", ".github/workflows/x.yml"]}, None),
        ({"files": {"pyproject.toml": PYPROJECT.replace("a>=1", "a>=2")}}, None),
        ({"files": {"pyproject.toml": BUMPED + "[tool.x]\ny = 1\n"}}, None),
        ({"append": ["README.md"]}, None),
        ({"write": ["docsite/x.md"]}, None),
        ({"move": ("docs/old.md", "slayer/old.md")}, None),
    ],
    ids=["docs-added", "docs-edited", "docs-removed", "zensical", "openspec", "version", "all-light-kinds",
         "beside-source", "beside-tests", "beside-a-workflow", "dependency", "version-and-another-pyproject-edit",
         "readme", "docs-lookalike", "moved-out-of-docs"],
)
def test_the_light_change_classifier(repo: GitRepo, change: dict[str, Any], expected: set[str] | None) -> None:
    found = gate.light_change(commit=light_merge(repo, **change))
    assert found == (None if expected is None else frozenset(expected))


def test_an_unreadable_diff_is_no_light_change(repo: GitRepo) -> None:
    assert gate.light_change(commit="0" * 40) is None


# --- the rule order ------------------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("action", "history"),
    [
        ("synchronize", [full_run("s1")]),
        ("opened", []),
        ("reopened", []),
        ("synchronize", [full_run("s1", odd=(FULL_JOBS[0], "failure"))]),
        ("synchronize", [fast_run("s2", "failure"), full_run("s1")]),
        ("synchronize", []),
    ],
    ids=["synchronize", "opened", "reopened", "after-a-failed-full-tier", "after-a-failed-fast-tier",
         "full-tier-never-finished"],
)
def test_a_light_change_runs_the_light_tier(action: str, history: list[PriorRun]) -> None:
    tiers = decide_tiers(
        event={**PR_EVENT, "action": action}, previous_runs=runs(*history), archived_since=no_call,
        fast_modules=no_call, deps_changed=no_call, light_change=lambda: LIGHT_DOCS, base_recorded=lambda: True,
    )
    assert tiers.tier == "light"


def test_a_recorded_light_change_runs_no_tier() -> None:
    tiers = decide_tiers(key_recorded=lambda: True, light_change=no_call)
    assert (tiers.tier, tiers.recorded) == ("none", True)


def test_another_label_on_a_light_change_runs_no_tier() -> None:
    tiers = decide_tiers(event=labeled_event("bug"), light_change=no_call, previous_runs=no_call)
    assert tiers.tier == "none"


@pytest.mark.parametrize("added", ["full-ci", None], ids=["labeled", "later-push"])
def test_the_full_ci_label_runs_the_full_tier_on_a_light_change(added: str | None) -> None:
    tiers = decide_tiers(
        event=labeled_event(added, carried=["full-ci"]), light_change=lambda: LIGHT_DOCS, previous_runs=no_call,
        fast_modules=no_call,
    )
    assert tiers.tier == "full"


def test_a_failed_record_lookup_runs_the_full_tier_on_a_light_change() -> None:
    tiers = decide_tiers(key_recorded=lambda: None, light_change=lambda: LIGHT_DOCS, base_recorded=lambda: True)
    assert tiers.tier == "full"


@pytest.mark.parametrize("event_name", ["push", "schedule", "workflow_dispatch"])
def test_other_events_never_run_the_light_tier(event_name: str) -> None:
    tiers = decide_tiers(
        event_name=event_name, event={}, previous_runs=no_call, archived_since=no_call, fast_modules=no_call,
        deps_changed=no_call, light_change=no_call,
    )
    assert tiers.tier == "full"


def test_a_change_that_is_not_light_follows_the_other_rules() -> None:
    assert decide_tiers(light_change=lambda: None).tier == "fast"
    assert decide_tiers(event={**PR_EVENT, "action": "opened"}, light_change=lambda: None).tier == "full"


# --- the light set -------------------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("kinds", "unit"),
    [
        ({DOCS}, DOCS_SET),
        ({VERSION}, VERSION_SET),
        ({DOCS, VERSION}, tuple(sorted({*DOCS_SET, *VERSION_SET}))),
        ({OPENSPEC}, (CONTRACT_TEST,)),
        ({DOCS, OPENSPEC}, DOCS_SET),
    ],
    ids=["docs", "version", "docs-and-version", "openspec", "docs-and-openspec"],
)
def test_the_light_set_is_the_readers_of_what_changed(readers: None, kinds: set[str], unit: tuple[str, ...]) -> None:
    tiers = decide_tiers(light_change=lambda: frozenset(kinds), base_recorded=lambda: False, ignored=["tests/perf"])
    assert tiers.tier == "light"
    assert tiers.unit == unit
    assert tiers.integration == tuple(m for m in unit if m.startswith("tests/integration/"))


def test_the_light_tier_neither_escalates_nor_runs_314(readers: None) -> None:
    tiers = decide_tiers(
        event={**PR_EVENT, "action": "opened"}, light_change=lambda: frozenset({DOCS, VERSION}),
        base_recorded=lambda: True, durations={}, deps_changed=lambda: True, ignored=["tests/perf"],
    )
    assert (tiers.tier, tiers.py314) == ("light", False)


@pytest.mark.parametrize(("base", "record_light"), [(True, True), (False, False), (None, False)])
def test_a_light_pass_records_only_on_a_recorded_base(base: bool | None, record_light: bool) -> None:
    tiers = decide_tiers(light_change=lambda: LIGHT_DOCS, base_recorded=lambda: base)
    assert (tiers.tier, tiers.record_light, tiers.recorded) == ("light", record_light, False)


def test_only_the_light_tier_records_a_light_pass() -> None:
    assert decide_tiers().record_light is False
    assert decide_tiers(event={**PR_EVENT, "action": "opened"}).record_light is False


# --- the tier command on a light change ----------------------------------------------------------------------------


def failing_for(key: str, get: Callable[[str], dict[str, Any]]) -> Callable[[str], dict[str, Any]]:
    """``get``, except that looking up ``key``'s record fails."""

    def wrapped(url: str) -> dict[str, Any]:
        if gate.record_name(key) in url:
            raise OSError("HTTP 502")
        return get(url)

    return wrapped


#: The light repo's pyproject: its pytest ignore leaves the listed tests/perf reader out.
LIGHT_PYPROJECT = PYPROJECT + '[tool.pytest.ini_options]\naddopts = "--ignore=tests/perf"\n'


@pytest.fixture
def light_repo(repo: GitRepo, readers: None, durations_file: Path) -> GitRepo:
    repo.commit("base", files={"pyproject.toml": LIGHT_PYPROJECT, "docs/old.md": "old\n"})
    repo.git("checkout", "-q", "-b", "feature")
    return repo


@pytest.mark.parametrize(
    ("base", "record_light"), [("recorded", "true"), ("unrecorded", "false"), ("lookup-fails", "false")]
)
def test_the_tier_command_on_a_docs_only_pull_request(
    light_repo: GitRepo, monkeypatch: pytest.MonkeyPatch, base: str, record_light: str
) -> None:
    head = light_repo.commit("docs", append=["docs/old.md"], write=["zensical.toml"])
    merge = light_repo.pr_merge()
    base_key = key_of(light_repo.git("rev-parse", f"{merge}^1"))
    get = api(records=[base_key] if base == "recorded" else [])
    out = run_command(
        light_repo, monkeypatch, tiers_argv(), event_name="pull_request", event=pr_event(before="0" * 40, after=head),
        get=failing_for(base_key, get) if base == "lookup-fails" else get,
    )
    assert (out["full"], out["fast"], out["light"], out["py314"], out["recorded"]) == (
        "false", "false", "true", "false", "false"
    )
    assert out["record-light"] == record_light
    assert tuple(out["fast-unit"].split()) == DOCS_SET
    assert out["fast-integration"].split() == ["tests/integration/test_nb.py"]
    assert out["key"] == key_of(merge)


def test_the_tier_command_on_a_version_bump(light_repo: GitRepo, monkeypatch: pytest.MonkeyPatch) -> None:
    head = light_repo.commit("bump", files={"pyproject.toml": LIGHT_PYPROJECT.replace("1.0.0", "1.0.1")})
    light_repo.pr_merge()
    out = run_command(
        light_repo, monkeypatch, tiers_argv(), event_name="pull_request",
        event=pr_event(before="0" * 40, after=head, action="opened"), get=api(),
    )
    assert (out["light"], out["full"]) == ("true", "false")
    assert tuple(out["fast-unit"].split()) == VERSION_SET
    assert out["fast-integration"] == ""


def test_the_tier_command_on_a_change_that_is_not_light(light_repo: GitRepo, monkeypatch: pytest.MonkeyPatch) -> None:
    head = light_repo.commit("code", append=["docs/old.md"], write=["slayer/x.py"])
    merge = light_repo.pr_merge()
    base_key = key_of(light_repo.git("rev-parse", f"{merge}^1"))
    out = run_command(
        light_repo, monkeypatch, tiers_argv(), event_name="pull_request",
        event=pr_event(before="0" * 40, after=head, action="opened"), get=api(records=[base_key]),
    )
    assert (out["full"], out["light"], out["record-light"]) == ("true", "false", "false")


def test_the_tier_command_on_a_docs_only_push_to_main(light_repo: GitRepo, monkeypatch: pytest.MonkeyPatch) -> None:
    light_repo.git("checkout", "-q", "main")
    head = light_repo.commit("docs", append=["docs/old.md"])
    base_key = key_of(light_repo.git("rev-parse", f"{head}^1"))
    out = run_command(
        light_repo, monkeypatch, tiers_argv(), event_name="push", event={"after": head, "repository": {"id": REPO_ID}},
        get=api(records=[base_key]),
    )
    assert (out["full"], out["light"], out["record-light"]) == ("true", "false", "false")


# --- the reader lists ----------------------------------------------------------------------------------------------


@pytest.mark.parametrize("name", ["DOCS_READERS", "VERSION_READERS"])
def test_every_listed_reader_is_an_existing_file(name: str) -> None:
    entries = getattr(gate, name)
    assert entries
    assert [entry for entry in entries if not (REPO_ROOT / entry).is_file()] == []


def test_the_known_docs_readers_are_listed() -> None:
    assert {
        "tests/integration/test_notebooks.py", "tests/test_docs_guards.py", "tests/test_cube_import_example.py",
        "tests/test_doc_examples.py", "tests/test_slayer_sql_round_trip.py",
    } <= set(gate.DOCS_READERS)


# --- the version readers' scan -------------------------------------------------------------------------------------

VERSION_MENTION = re.compile(r"__version__|pyproject\.toml")
METADATA_IMPORT = re.compile(r"\bimportlib[._]metadata\b")
METADATA_LOOKUP = re.compile(r"\b(?:version|distribution)\b")


def names_the_version(text: str) -> bool:
    """``__version__``, ``pyproject.toml``, or ``importlib.metadata`` beside a version or distribution lookup."""
    return bool(VERSION_MENTION.search(text) or (METADATA_IMPORT.search(text) and METADATA_LOOKUP.search(text)))


def imported_files(root: Path, path: Path) -> set[Path]:
    """The files under ``root`` that ``path``'s import statements name."""
    try:
        tree = ast.parse(path.read_text(encoding="utf-8"))
    except (SyntaxError, UnicodeDecodeError):
        return set()
    package = path.relative_to(root).parent.parts
    names: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            names += [alias.name for alias in node.names]
        elif isinstance(node, ast.ImportFrom):
            base = ".".join(package[: len(package) - node.level + 1]) if node.level else ""
            module = ".".join(part for part in (base, node.module or "") if part)
            names += [module, *(f"{module}.{alias.name}" for alias in node.names)]
    found: set[Path] = set()
    for name in filter(None, names):
        rel = Path(*name.split("."))
        found |= {c for c in (root / f"{rel}.py", root / rel / "__init__.py") if c.is_file()}
    return found


def version_readers(root: Path) -> set[str]:
    """Collected test modules under ``root`` that name the package version, directly or through helpers."""
    pyproject = root / "pyproject.toml"
    ignored = gate.pytest_ignores(pyproject.read_text()) if pyproject.is_file() else []
    sources = [
        path for folder in ("tests", "scripts") for path in sorted((root / folder).rglob("*.py"))
        if not any(path.relative_to(root).as_posix().startswith(f"{i}/") for i in ignored)
    ]
    imports = {path: imported_files(root, path) for path in sources}
    readers = {path for path in sources if names_the_version(path.read_text(encoding="utf-8", errors="replace"))}
    while grown := {path for path in sources if imports[path] & readers} - readers:
        readers |= grown
    return {
        path.relative_to(root).as_posix() for path in readers
        if path.name.startswith("test_") and path.relative_to(root).parts[0] == "tests"
    }


def test_the_version_scan_follows_mentions_and_helpers(tmp_path: Path) -> None:
    sources = {
        "pyproject.toml": '[tool.pytest.ini_options]\naddopts = "--ignore=tests/perf"\n',
        "tests/__init__.py": "",
        "tests/test_dunder.py": "from slayer import __version__\n",
        "tests/test_pyproject.py": "TEXT = (ROOT / 'pyproject.toml').read_text()\n",
        "tests/test_metadata.py": "from importlib.metadata import version\nV = version('motley-slayer')\n",
        "tests/test_aliased_version.py": "import importlib.metadata as md\nV = md.version('motley-slayer')\n",
        "tests/test_aliased_distribution.py": "import importlib_metadata as im\nD = im.distribution('x')\n",
        "tests/_helper.py": "import importlib.metadata\nV = importlib.metadata.distribution('x')\n",
        "tests/_relay.py": "from tests._helper import V\n",
        "tests/integration/__init__.py": "",
        "tests/integration/test_via_relay.py": "from .._relay import V\n",
        "tests/test_via_helper.py": "from tests import _helper\n",
        "scripts/__init__.py": "",
        "scripts/tool.py": "import tomllib\nDOC = tomllib.loads(open('pyproject.toml').read())\n",
        "tests/test_via_script.py": "from scripts.tool import DOC\n",
        "tests/_quiet.py": "X = 1\n",
        "tests/test_clean.py": "from tests._quiet import X\nimport importlib.metadata as md\nE = md.entry_points()\n",
        "tests/perf/test_ignored.py": "__version__ = '1'\n",
        "tests/fixtures/test_broken.py": "def (:\n",
    }
    for rel, text in sources.items():
        (tmp_path / rel).parent.mkdir(parents=True, exist_ok=True)
        (tmp_path / rel).write_text(text)
    assert version_readers(tmp_path) == {
        "tests/test_dunder.py", "tests/test_pyproject.py", "tests/test_metadata.py", "tests/test_aliased_version.py",
        "tests/test_aliased_distribution.py", "tests/integration/test_via_relay.py", "tests/test_via_helper.py", "tests/test_via_script.py",
    }


def test_every_test_module_naming_the_version_is_listed() -> None:
    unlisted = sorted(version_readers(REPO_ROOT) - set(gate.VERSION_READERS))
    assert unlisted == [], f"these modules name the package version; add them to VERSION_READERS: {unlisted}"
