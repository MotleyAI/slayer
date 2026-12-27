"""evals/command: files, selection, concurrency, console output, exit codes and the per-trial record."""

from __future__ import annotations

import asyncio
import json
import os
import re
import signal
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

import pytest

from slayer.evals import runner
from slayer.evals.declaration import DeclarationProblems, load_declaration
from slayer.evals.runner import run_evals
from slayer.evals.selection import PlannedTrial, select_trials
from tests._eval_fixtures import (
    REVENUE_QUERY,
    FakeJudge,
    acp_agent,
    agent_events,
    alive,
    an_eval,
    answer,
    answering,
    case,
    cmdline,
    eval_file,
    events_store,
    judge,
    live_descendants,
    run_eval,
    say,
    shop_store,
    trial_lines,
)
from tests._usage_reporting_helpers import wait_until

pytestmark = pytest.mark.skipif(sys.platform != "linux", reason="process checks read /proc")

WRONG = [say(answer("1", {"sql": "select 1 as revenue"}))]
RECORD_KEYS = {
    "run_id", "started_at", "eval_name", "case_name", "agent_name", "agent_type", "ai_model", "isolation",
    "trial_index", "status", "reason", "min_pass_count", "question", "answer", "query", "result_row_count",
    "result_sample", "result_truncated", "result_error", "assertions", "tool_calls", "input_tokens",
    "cached_input_tokens", "output_tokens", "reasoning_output_tokens", "duration_ms",
}


def _plain_agent(name: str) -> dict[str, Any]:
    return {"name": name, "type": "acp", "ai_model": "scripted/model", "command": [sys.executable, "-c", "pass"]}


def _selected(tmp_path: Path, evals: list[dict[str, Any]], *, selectors: list[str] | None = None,
              agents: list[str] | None = None) -> set[tuple[str, str, str]]:
    path = eval_file(tmp_path / "evals.yaml", agents=[_plain_agent("alpha"), _plain_agent("beta")], evals=evals)
    trials = select_trials(load_declaration([path]), selectors=selectors, agents=agents)
    return {(t.eval_name, t.case_name, t.agent_name) for t in trials}


def _selection_problems(tmp_path: Path, evals: list[dict[str, Any]], **kwargs: Any) -> str:
    with pytest.raises(DeclarationProblems) as info:
        _selected(tmp_path, evals, **kwargs)
    return "\n".join(str(p) for p in info.value.problems)


REVENUE_AND_OTHERS = [
    an_eval("revenue", case("north"), case("south")),
    an_eval("revisions", case("latest")),
    an_eval("orders", case("count")),
]


# --- files and trials ---


async def test_every_trial_of_every_case_and_agent_runs(tmp_path: Path) -> None:
    store = await shop_store(tmp_path)
    agents = [acp_agent(n, workdir=tmp_path, script={"turns": [answering()]}) for n in ("a", "b")]
    path = eval_file(tmp_path / "evals.yaml", agents=agents,
                     evals=[an_eval("revenue", case("north"), case("south"), config={"trials": 2})])
    result = run_eval(path, "--storage", store, "--output", tmp_path / "out.jsonl")
    assert result.returncode == 0, result.stdout + result.stderr
    seen = sorted((x["case_name"], x["agent_name"], x["trial_index"]) for x in trial_lines(tmp_path / "out.jsonl"))
    assert seen == sorted((c, a, i) for c in ("north", "south") for a in ("a", "b") for i in (0, 1))


def test_no_file_is_a_usage_error() -> None:
    assert run_eval().returncode == 2


@pytest.mark.parametrize("value", ["0", "-1", "two"])
def test_concurrency_must_be_a_positive_integer(tmp_path: Path, value: str) -> None:
    result = run_eval(tmp_path / "evals.yaml", "--concurrency", value)
    assert result.returncode == 2
    assert "positive integer" in result.stderr


async def test_a_missing_file_is_a_problem(tmp_path: Path) -> None:
    store = await shop_store(tmp_path)
    result = run_eval(tmp_path / "missing.yaml", "--storage", store)
    assert result.returncode == 1
    assert "missing.yaml" in result.stderr
    assert len(result.stderr.strip().splitlines()) == 1


async def test_concurrency_bounds_the_trials_in_flight(tmp_path: Path) -> None:
    store = await shop_store(tmp_path)
    agent = acp_agent("a", workdir=tmp_path, script={"turns": [[{"sleep": 1}, *answering()]]})
    path = eval_file(tmp_path / "evals.yaml", agents=[agent], evals=[an_eval("revenue", config={"trials": 4})])
    result = run_eval(path, "--storage", store, "--output", tmp_path / "out.jsonl", "--concurrency", "2")
    assert result.returncode == 0, result.stdout + result.stderr
    edges = sorted([(e["time"], 1) for e in agent_events(tmp_path, "new_session")]
                   + [(e["time"], -1) for e in agent_events(tmp_path, "turn_end")])
    open_now = peak = 0
    for _, step in edges:
        open_now += step
        peak = max(peak, open_now)
    assert peak == 2


async def test_the_extra_is_required(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    store = await shop_store(tmp_path)
    for name in [m for m in sys.modules if m == "slayer.evals" or m.startswith("slayer.evals.")]:
        monkeypatch.delitem(sys.modules, name)
    monkeypatch.setitem(sys.modules, "acp", None)
    path = eval_file(tmp_path / "evals.yaml", agents=[_plain_agent("a")], evals=[an_eval("revenue")])
    result = run_eval(path, "--storage", store)
    assert result.returncode == 1
    lines = result.stderr.strip().splitlines()
    assert len(lines) == 1
    assert "motley-slayer[evals]" in lines[0]


# --- selection ---


def test_without_select_everything_is_selected(tmp_path: Path) -> None:
    assert {(e, c) for e, c, _ in _selected(tmp_path, REVENUE_AND_OTHERS)} == {
        ("revenue", "north"), ("revenue", "south"), ("revisions", "latest"), ("orders", "count")}


def test_an_eval_name_selects_all_its_cases(tmp_path: Path) -> None:
    assert {(e, c) for e, c, _ in _selected(tmp_path, REVENUE_AND_OTHERS, selectors=["revenue"])} == {
        ("revenue", "north"), ("revenue", "south")}


def test_a_case_name_selects_one_case(tmp_path: Path) -> None:
    assert {(e, c) for e, c, _ in _selected(tmp_path, REVENUE_AND_OTHERS, selectors=["revenue.north"])} == {
        ("revenue", "north")}


def test_a_glob_selects_by_pattern(tmp_path: Path) -> None:
    assert {e for e, _, _ in _selected(tmp_path, REVENUE_AND_OTHERS, selectors=["rev*"])} == {"revenue", "revisions"}


def test_a_glob_over_case_names_selects_cases(tmp_path: Path) -> None:
    assert {(e, c) for e, c, _ in _selected(tmp_path, REVENUE_AND_OTHERS, selectors=["*.so*"])} == {
        ("revenue", "south")}


def test_several_selectors_add_up(tmp_path: Path) -> None:
    assert {e for e, _, _ in _selected(tmp_path, REVENUE_AND_OTHERS, selectors=["orders", "revisions"])} == {
        "orders", "revisions"}


def test_trials_are_planned_per_case_trial_count(tmp_path: Path) -> None:
    path = eval_file(tmp_path / "evals.yaml", agents=[_plain_agent("a")],
                     evals=[an_eval("e", case("one", config={"trials": 1}), case("three"), config={"trials": 3})])
    trials = select_trials(load_declaration([path]), selectors=None, agents=None)
    assert sorted((t.case_name, t.trial_index) for t in trials) == [
        ("one", 0), ("three", 0), ("three", 1), ("three", 2)]


def test_agents_restricts_each_eval(tmp_path: Path) -> None:
    assert {a for _, _, a in _selected(tmp_path, [an_eval("revenue")], agents=["alpha"])} == {"alpha"}


def test_a_selection_matching_nothing_is_a_problem(tmp_path: Path) -> None:
    assert "nothing_like_this" in _selection_problems(tmp_path, REVENUE_AND_OTHERS, selectors=["nothing_like_this"])


def test_an_agent_outside_every_selected_eval_is_a_problem(tmp_path: Path) -> None:
    evals = [an_eval("revenue", config={"agents": ["alpha"]}), an_eval("orders", config={"agents": ["beta"]})]
    assert "beta" in _selection_problems(tmp_path, evals, selectors=["revenue"], agents=["beta"])


def test_an_eval_left_without_an_agent_is_a_problem(tmp_path: Path) -> None:
    evals = [an_eval("revenue", config={"agents": ["alpha"]}), an_eval("orders", config={"agents": ["beta"]})]
    assert "orders" in _selection_problems(tmp_path, evals, agents=["alpha"])


async def test_select_narrows_the_run(tmp_path: Path) -> None:
    store = await shop_store(tmp_path)
    agent = acp_agent("a", workdir=tmp_path, script={"turns": [answering()]})
    path = eval_file(tmp_path / "evals.yaml", agents=[agent], evals=REVENUE_AND_OTHERS)
    result = run_eval(path, "--storage", store, "--output", tmp_path / "out.jsonl", "--select", "revenue")
    assert result.returncode == 0, result.stdout + result.stderr
    assert sorted(x["case_name"] for x in trial_lines(tmp_path / "out.jsonl")) == ["north", "south"]


async def test_a_selection_matching_nothing_fails_before_any_agent(tmp_path: Path) -> None:
    store = await shop_store(tmp_path)
    agent = acp_agent("a", workdir=tmp_path, script={"turns": [answering()]})
    path = eval_file(tmp_path / "evals.yaml", agents=[agent], evals=REVENUE_AND_OTHERS)
    result = run_eval(path, "--storage", store, "--output", tmp_path / "out.jsonl", "--select", "nothing_like_this")
    assert result.returncode == 1
    assert "nothing_like_this" in result.stderr
    assert len(result.stderr.strip().splitlines()) == 1
    assert agent_events(tmp_path) == []


async def test_an_agent_outside_every_selected_eval_stops_the_run(tmp_path: Path) -> None:
    store = await shop_store(tmp_path)
    agents = [acp_agent(n, workdir=tmp_path, script={"turns": [answering()]}) for n in ("alpha", "beta", "charlie")]
    path = eval_file(tmp_path / "evals.yaml", agents=agents,
                     evals=[an_eval("revenue", config={"agents": ["alpha", "beta"]})])
    result = run_eval(path, "--storage", store, "--output", tmp_path / "out.jsonl", "--agents", "charlie")
    assert result.returncode == 1
    assert "charlie" in result.stderr
    assert agent_events(tmp_path) == []


async def test_an_eval_left_without_an_agent_stops_the_run(tmp_path: Path) -> None:
    store = await shop_store(tmp_path)
    agents = [acp_agent(n, workdir=tmp_path, script={"turns": [answering()]}) for n in ("a", "b")]
    path = eval_file(tmp_path / "evals.yaml", agents=agents, evals=[
        an_eval("revenue", config={"agents": ["a"]}), an_eval("orders_only_b", config={"agents": ["b"]})])
    result = run_eval(path, "--storage", store, "--output", tmp_path / "out.jsonl", "--agents", "a")
    assert result.returncode == 1
    assert "orders_only_b" in result.stderr
    assert agent_events(tmp_path) == []


# --- exit status and console ---


async def _three_evals(tmp_path: Path) -> tuple[Path, Any]:
    store = await shop_store(tmp_path)
    good = acp_agent("good", workdir=tmp_path, script={"turns": [answering()]})
    bad = acp_agent("bad", workdir=tmp_path, script={"turns": [WRONG]})
    path = eval_file(tmp_path / "evals.yaml", agents=[good, bad], evals=[
        an_eval("first", config={"agents": ["good"]}),
        an_eval("second", config={"agents": ["good"]}),
        an_eval("third", config={"agents": ["bad"]}),
    ])
    out = tmp_path / "out.jsonl"
    return out, run_eval(path, "--storage", store, "--output", out)


async def test_a_failed_eval_exits_non_zero_and_the_summary_names_the_output(tmp_path: Path) -> None:
    out, result = await _three_evals(tmp_path)
    assert result.returncode == 1
    last = result.stdout.strip().splitlines()[-1]
    assert "3 run, 2 passed, 1 failed, 0 not graded" in last
    assert str(out) in last


async def test_all_evals_passing_exits_zero_with_a_line_per_eval(tmp_path: Path) -> None:
    store = await shop_store(tmp_path)
    agent = acp_agent("a", workdir=tmp_path, script={"turns": [answering()]})
    path = eval_file(tmp_path / "evals.yaml", agents=[agent], evals=[an_eval("revenue", case("north"), case("south"))])
    result = run_eval(path, "--storage", store, "--output", tmp_path / "out.jsonl")
    assert result.returncode == 0, result.stdout + result.stderr
    assert any(re.search(r"\brevenue\b.*passed.*\b2 case results\b", line) for line in result.stdout.splitlines())


async def test_a_failing_eval_names_what_did_not_pass(tmp_path: Path) -> None:
    store = await shop_store(tmp_path)
    agent = acp_agent("claude", workdir=tmp_path, script={"turns": [answering(), WRONG, WRONG]})
    path = eval_file(tmp_path / "evals.yaml", agents=[agent],
                     evals=[an_eval("revenue", case("north"), config={"trials": 3, "min_pass_count": 2})])
    result = run_eval(path, "--storage", store, "--output", tmp_path / "out.jsonl", "--concurrency", "1")
    assert result.returncode == 1
    (line,) = [x for x in result.stdout.splitlines() if "revenue.north.claude" in x]
    assert "1 of 3 trials" in line
    assert "min 2" in line


async def test_a_multi_line_reason_stays_on_its_evals_line(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    FakeJudge(monkeypatch, reply=json.dumps({"verdict": "fail", "rationale": "Wrong total.\nMissing scope."}))
    store = await shop_store(tmp_path)
    agent = acp_agent("a", workdir=tmp_path, script={"turns": [answering()]})
    path = eval_file(tmp_path / "evals.yaml", agents=[agent], evals=[an_eval("revenue", case("north", judge()))])
    result = run_eval(path, "--storage", store, "--output", tmp_path / "out.jsonl")
    assert result.returncode == 1
    (line,) = [x for x in result.stdout.splitlines() if "revenue.north.a" in x]
    assert "Wrong total. Missing scope." in line


async def test_a_trial_that_raises_stops_its_siblings_first(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    store = await shop_store(tmp_path)
    agent = acp_agent("a", workdir=tmp_path, script={"turns": [answering()]})
    path = eval_file(tmp_path / "evals.yaml", agents=[agent], evals=[an_eval("revenue", config={"trials": 2})])
    stopped: list[int] = []

    async def trial(planned: PlannedTrial, **_: Any) -> Any:
        if planned.trial_index == 0:
            raise RuntimeError("boom")
        try:
            await asyncio.sleep(30)
        except asyncio.CancelledError:
            stopped.append(planned.trial_index)
            raise

    monkeypatch.setattr(runner, "_trial", trial)
    storage, output = str(store), tmp_path / "out.jsonl"
    with pytest.raises(ExceptionGroup) as info:
        await run_evals(files=[path], storage=storage, selectors=None, agents=None, concurrency=2, output=output)
    assert info.group_contains(RuntimeError, match="boom")
    assert stopped == [1]


async def test_an_eval_that_could_not_be_graded_exits_non_zero(tmp_path: Path) -> None:
    store = await shop_store(tmp_path)
    turn = [{"report": "Read", "arguments": {}, "output": ""}, *answering()]
    agent = acp_agent("a", workdir=tmp_path, script={"turns": [turn]})
    path = eval_file(tmp_path / "evals.yaml", agents=[agent], evals=[an_eval("revenue")])
    result = run_eval(path, "--storage", store, "--output", tmp_path / "out.jsonl")
    assert result.returncode == 1
    assert "1 run, 0 passed, 0 failed, 1 not graded" in result.stdout.strip().splitlines()[-1]


async def test_all_trials_run_after_the_minimum_is_reached(tmp_path: Path) -> None:
    store = await shop_store(tmp_path)
    agent = acp_agent("a", workdir=tmp_path, script={"turns": [answering()]})
    path = eval_file(tmp_path / "evals.yaml", agents=[agent],
                     evals=[an_eval("revenue", config={"trials": 3, "min_pass_count": 1})])
    result = run_eval(path, "--storage", store, "--output", tmp_path / "out.jsonl", "--concurrency", "1")
    assert result.returncode == 0, result.stdout + result.stderr
    assert len(trial_lines(tmp_path / "out.jsonl")) == 3
    assert len(agent_events(tmp_path, "prompt")) == 3


# --- the output file ---


async def test_a_passing_trials_line(tmp_path: Path) -> None:
    store = await shop_store(tmp_path)
    turn = [{"call": "query", "arguments": {**REVENUE_QUERY, "format": "json"}}, *answering()]
    agent = acp_agent("a", workdir=tmp_path, script={"turns": [turn], "usage": {"input": 10, "output": 5}})
    path = eval_file(tmp_path / "evals.yaml", agents=[agent], evals=[an_eval("revenue")])
    result = run_eval(path, "--storage", store, "--output", tmp_path / "out.jsonl")
    assert result.returncode == 0, result.stdout + result.stderr
    (line,) = trial_lines(tmp_path / "out.jsonl")
    assert set(line) == RECORD_KEYS
    assert (line["status"], line["reason"]) == ("pass", None)
    assert (line["eval_name"], line["case_name"], line["agent_name"], line["trial_index"]) == ("revenue", "total", "a", 0)
    assert (line["agent_type"], line["isolation"], line["ai_model"]) == ("acp", "unfenced", "scripted/model")
    assert line["question"] == "What is the total revenue?"
    assert line["answer"] == "35"
    assert line["query"] == REVENUE_QUERY
    assert (line["result_row_count"], line["result_sample"], line["result_truncated"]) == (1, [{"revenue": 35.0}], False)
    assert line["result_error"] is None
    (assertion,) = line["assertions"]
    assert {k: assertion[k] for k in ("name", "type", "status")} == {"name": "revenue_is_35", "type": "data_test",
                                                                      "status": "pass"}
    assert "sql" in assertion
    assert "message" in assertion
    (call,) = line["tool_calls"]
    assert call["name"].endswith("__query")
    assert call["arguments"] == {**REVENUE_QUERY, "format": "json"}
    assert "35" in call["output"]
    assert (line["input_tokens"], line["output_tokens"]) == (10, 5)
    assert isinstance(line["cached_input_tokens"], int)
    assert isinstance(line["reasoning_output_tokens"], int)
    assert isinstance(line["duration_ms"], int)
    assert line["min_pass_count"] == 1
    assert line["started_at"].endswith(("Z", "+00:00"))


async def test_every_line_of_a_run_shares_one_run_id(tmp_path: Path) -> None:
    store = await shop_store(tmp_path)
    agent = acp_agent("a", workdir=tmp_path, script={"turns": [answering()]})
    path = eval_file(tmp_path / "evals.yaml", agents=[agent], evals=[an_eval("revenue", config={"trials": 2})])
    run_eval(path, "--storage", store, "--output", tmp_path / "out.jsonl")
    assert len({x["run_id"] for x in trial_lines(tmp_path / "out.jsonl")}) == 1


async def test_the_file_is_emptied_at_the_start(tmp_path: Path) -> None:
    store = await shop_store(tmp_path)
    out = tmp_path / "out.jsonl"
    out.write_text('{"old": true}\n')
    agent = acp_agent("a", workdir=tmp_path, script={"turns": [answering()]})
    path = eval_file(tmp_path / "evals.yaml", agents=[agent], evals=[an_eval("revenue")])
    run_eval(path, "--storage", store, "--output", out)
    assert [x.get("old") for x in trial_lines(out)] == [None]


async def test_the_default_output_is_in_the_current_directory(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    store = await shop_store(tmp_path)
    monkeypatch.chdir(tmp_path)
    agent = acp_agent("a", workdir=tmp_path, script={"turns": [answering()]})
    path = eval_file(tmp_path / "evals.yaml", agents=[agent], evals=[an_eval("revenue")])
    result = run_eval(path, "--storage", store)
    assert result.returncode == 0, result.stdout + result.stderr
    assert len(trial_lines(tmp_path / "eval_trials.jsonl")) == 1


async def test_concurrent_trials_write_whole_lines(tmp_path: Path) -> None:
    store = await shop_store(tmp_path)
    agent = acp_agent("a", workdir=tmp_path, script={"turns": [answering()]})
    path = eval_file(tmp_path / "evals.yaml", agents=[agent], evals=[an_eval("revenue", config={"trials": 8})])
    result = run_eval(path, "--storage", store, "--output", tmp_path / "out.jsonl", "--concurrency", "4")
    assert result.returncode == 0, result.stdout + result.stderr
    lines = (tmp_path / "out.jsonl").read_text().splitlines()
    assert len(lines) == 8
    assert all(isinstance(json.loads(line), dict) for line in lines)


async def test_a_problem_before_any_agent_leaves_the_file_alone(tmp_path: Path) -> None:
    store = await shop_store(tmp_path)
    out = tmp_path / "out.jsonl"
    out.write_text("left by an earlier run\n")
    path = eval_file(tmp_path / "evals.yaml", agents=[_plain_agent("a")], evals=[an_eval("revenue", case("t", tags=[]))])
    assert run_eval(path, "--storage", store, "--output", out).returncode == 1
    assert out.read_text() == "left by an earlier run\n"


async def test_the_sample_is_capped(tmp_path: Path) -> None:
    store = await events_store(tmp_path)
    query = {"query": {"population": "events", "dimensions": ["events.id"], "limit": 150}}
    agent = acp_agent("a", workdir=tmp_path, script={"turns": [[say(answer("150 events", query))]]})
    path = eval_file(tmp_path / "evals.yaml", agents=[agent], evals=[
        an_eval("events", case("all", {"name": "count", "type": "data_test",
                                       "sql": "select 1 from result having count(*) <> 150"}))])
    result = run_eval(path, "--storage", store, "--output", tmp_path / "out.jsonl")
    assert result.returncode == 0, result.stdout + result.stderr
    (line,) = trial_lines(tmp_path / "out.jsonl")
    assert line["result_row_count"] == 150
    assert len(line["result_sample"]) == 100


async def test_a_tool_calls_output_is_cut(tmp_path: Path) -> None:
    store = await shop_store(tmp_path)
    turn = [{"report": "search", "slayer": True, "arguments": {}, "output": "x" * 10_000}, *answering()]
    agent = acp_agent("a", workdir=tmp_path, script={"turns": [turn]})
    path = eval_file(tmp_path / "evals.yaml", agents=[agent], evals=[an_eval("revenue")])
    run_eval(path, "--storage", store, "--output", tmp_path / "out.jsonl")
    (line,) = trial_lines(tmp_path / "out.jsonl")
    (call,) = line["tool_calls"]
    assert len(call["output"]) == 4000


async def test_an_interrupted_run_keeps_finished_trials_and_leaves_no_process(tmp_path: Path) -> None:
    store = await shop_store(tmp_path)
    fast_dir, slow_dir = tmp_path / "fast", tmp_path / "slow"
    fast_dir.mkdir()
    slow_dir.mkdir()
    fast = acp_agent("fast", workdir=fast_dir, script={"turns": [answering()]})
    slow = acp_agent("slow", workdir=slow_dir, script={"turns": [[{"list_tools": True}, {"sleep": 300}]]})
    path = eval_file(tmp_path / "evals.yaml", agents=[fast, slow], evals=[
        an_eval("quick", config={"agents": ["fast"], "trials": 3}),
        an_eval("stuck", config={"agents": ["slow"], "trials": 5}),
    ])
    out = tmp_path / "out.jsonl"
    proc = subprocess.Popen([sys.executable, "-m", "slayer", "eval", str(path), "--storage", str(store),
                             "--output", str(out), "--concurrency", "8"],
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    try:
        assert wait_until(lambda: out.exists() and len(out.read_text().splitlines()) >= 3, timeout=120)
        assert wait_until(lambda: len(agent_events(slow_dir, "turn_start")) == 5, timeout=60)
        proc.send_signal(signal.SIGINT)
        proc.wait(timeout=60)
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait()
    assert proc.returncode != 0
    assert len(trial_lines(out)) == 3
    pids = [e["pid"] for e in agent_events(slow_dir, "start")]
    assert pids
    assert not any(alive(pid) for pid in pids)
    assert wait_until(lambda: not [p for p in _all_pids() if str(store) in cmdline(p)], timeout=10)


def _all_pids() -> list[int]:
    return [int(p) for p in os.listdir("/proc") if p.isdigit() and alive(int(p))]


async def test_the_command_leaves_no_slayer_server_behind(tmp_path: Path) -> None:
    store = await shop_store(tmp_path)
    agent = acp_agent("a", workdir=tmp_path, script={"turns": [answering()]})
    path = eval_file(tmp_path / "evals.yaml", agents=[agent], evals=[an_eval("revenue")])
    before = set(live_descendants())
    run_eval(path, "--storage", store, "--output", tmp_path / "out.jsonl")
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline and [p for p in live_descendants() if p not in before and str(store) in cmdline(p)]:
        time.sleep(0.1)
    assert [p for p in live_descendants() if p not in before and str(store) in cmdline(p)] == []
