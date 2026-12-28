"""evals/agents: the read-only server, the ACP session, both agent types, the answer, limits and endings."""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path
from typing import Any, cast

import pytest

from slayer.evals.agents import Usage, _Trial
from slayer.evals.answer import parse_answer
from slayer.evals.declaration import AcpAgent
from slayer.evals import processes
from tests._eval_fixtures import (
    REVENUE_QUERY,
    SCRIPTED_AGENT,
    FakeJudge,
    acp_agent,
    agent_events,
    alive,
    an_eval,
    answer,
    answering,
    case,
    cmdline,
    data_test,
    eval_file,
    env_store,
    judge,
    live_descendants,
    live_slayer_servers,
    run_eval,
    say,
    shop_store,
    trial_lines,
)
from tests._read_only_storage_fixtures import READ_ONLY_TOOLS, changed, snapshot, store_root

COLUMNS_SENTENCE = "Your query must return these columns, named exactly so; it may return others:"
QUERY_CALL = {"call": "query", "arguments": {**REVENUE_QUERY, "format": "json"}}

pytestmark = [
    pytest.mark.skipif(sys.platform != "linux", reason="process checks read /proc"),
    pytest.mark.nightly(group="evals-agents"),  # each test spawns an agent and a server: CPU-heavy for the unit shards
]


async def _run(tmp_path: Path, agent: dict[str, Any], *cases: dict[str, Any], env: dict[str, str] | None = None,
               eval_config: dict[str, Any] | None = None) -> tuple[int, list[dict[str, Any]], str]:
    """One eval of ``cases`` run by ``agent``; the exit status, the trial lines and stderr."""
    store = await shop_store(tmp_path)
    fields = {"config": eval_config} if eval_config else {}
    path = eval_file(tmp_path / "evals.yaml", agents=[agent], evals=[an_eval("revenue", *cases, **fields)])
    out = tmp_path / "out.jsonl"
    result = run_eval(path, "--storage", store, "--output", out, env=env)
    return result.returncode, trial_lines(out) if out.exists() else [], result.stdout + result.stderr


def _agent(tmp_path: Path, *turns: list[dict[str, Any]], **fields: Any) -> dict[str, Any]:
    script = {"turns": list(turns or [answering()]), **fields.pop("script", {})}
    return acp_agent("scripted", workdir=tmp_path, script=script, **fields)


# --- the answer ---


def test_a_bare_json_object_is_read() -> None:
    parsed = parse_answer('{"answer": "705", "query": {"query": {"population": "orders"}}}')
    assert (parsed.found, parsed.answer, parsed.query) == (True, "705", {"query": {"population": "orders"}})


def test_a_fenced_object_with_a_sentence_before_it_is_read() -> None:
    parsed = parse_answer('Here is my answer.\n```json\n{"answer": "705", "query": {"sql": "select 1"}}\n```')
    assert (parsed.found, parsed.answer, parsed.query) == (True, "705", {"sql": "select 1"})


def test_the_last_qualifying_object_wins() -> None:
    message = ('The format is {"answer": "<words>", "query": null}. So:\n'
               '{"answer": "705", "query": {"sql": "select 705"}}')
    parsed = parse_answer(message)
    assert (parsed.answer, parsed.query) == ("705", {"sql": "select 705"})


def test_an_object_without_a_string_answer_does_not_qualify() -> None:
    parsed = parse_answer('{"answer": "705", "query": null} and then {"answer": 7, "query": null}')
    assert (parsed.found, parsed.answer) == (True, "705")


def test_a_null_query_is_accepted() -> None:
    parsed = parse_answer('{"answer": "The data cannot say.", "query": null}')
    assert (parsed.found, parsed.answer, parsed.query) == (True, "The data cannot say.", None)


def test_prose_alone_is_the_answer_with_no_query() -> None:
    parsed = parse_answer("The revenue is 705.")
    assert (parsed.found, parsed.answer, parsed.query) == (False, "The revenue is 705.", None)


async def test_prose_alone_fails_the_trial(tmp_path: Path) -> None:
    code, lines, _ = await _run(tmp_path, _agent(tmp_path, [say("The revenue is 705.")]), case("total"))
    assert code == 1
    assert lines[0]["status"] == "fail"
    assert "answer object" in lines[0]["reason"]
    assert lines[0]["answer"] == "The revenue is 705."
    assert lines[0]["query"] is None


async def test_a_null_query_is_graded(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    fake = FakeJudge(monkeypatch)
    agent = _agent(tmp_path, [say(answer("The data cannot say.", None))])
    code, lines, out = await _run(tmp_path, agent, case("total", judge()))
    assert code == 0, out
    assert lines[0]["status"] == "pass"
    assert len(fake.calls) == 1


# --- the read-only server ---


async def test_the_agents_server_lists_only_read_only_tools(tmp_path: Path) -> None:
    code, _, out = await _run(tmp_path, _agent(tmp_path, [{"list_tools": True}, *answering()]), case("total"))
    assert code == 0, out
    (tools,) = agent_events(tmp_path, "tools")
    assert "query" in tools["names"]
    assert set(tools["names"]) <= READ_ONLY_TOOLS


async def test_the_store_the_datasource_and_the_eval_files_are_unchanged_by_a_run(tmp_path: Path) -> None:
    store = await shop_store(tmp_path)
    path = eval_file(tmp_path / "evals.yaml", agents=[_agent(tmp_path, [QUERY_CALL, *answering()])],
                     evals=[an_eval("revenue", config={"trials": 2})])
    database = tmp_path / "shop.db"
    before, text, data = snapshot(store_root("sqlite", tmp_path)), path.read_bytes(), database.read_bytes()
    result = run_eval(path, "--storage", store, "--output", tmp_path / "out.jsonl")
    assert result.returncode == 0, result.stdout + result.stderr
    assert changed(before, snapshot(store_root("sqlite", tmp_path))) == []
    assert path.read_bytes() == text
    assert database.read_bytes() == data


async def test_datasource_credentials_reach_the_server(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    store = await env_store(tmp_path, var="EVAL_SHOP_DB", monkeypatch=monkeypatch)
    query = {"query": {"population": "orders", "metrics": [{"metric": "sum(orders.amount)", "alias": "revenue"}]}}
    call = {"call": "query", "arguments": {**query, "format": "json"}}
    path = eval_file(tmp_path / "evals.yaml", agents=[_agent(tmp_path, [call, say(answer("35", query))])],
                     evals=[an_eval("revenue")])
    result = run_eval(path, "--storage", store, "--output", tmp_path / "out.jsonl")
    assert result.returncode == 0, result.stdout + result.stderr
    line = trial_lines(tmp_path / "out.jsonl")[0]
    assert line["status"] == "pass"
    assert "35" in line["tool_calls"][0]["output"]


# --- the session ---


async def test_the_prompt_carries_the_question_and_the_columns(tmp_path: Path) -> None:
    columns = [{"name": "revenue", "description": "The total"}]
    await _run(tmp_path, _agent(tmp_path), case("total", columns=columns))
    (prompt,) = agent_events(tmp_path, "prompt")
    text = prompt["text"]
    assert text.startswith("What is the total revenue?")
    assert COLUMNS_SENTENCE in text
    assert any("revenue" in line and "The total" in line for line in text.split(COLUMNS_SENTENCE)[1].splitlines())


async def test_a_case_without_columns_sends_the_question_alone(tmp_path: Path) -> None:
    await _run(tmp_path, _agent(tmp_path), case("total"))
    assert [p["text"] for p in agent_events(tmp_path, "prompt")] == ["What is the total revenue?"]


async def test_template_syntax_reaches_the_agent_unchanged(tmp_path: Path) -> None:
    await _run(tmp_path, _agent(tmp_path), case("total", question="How many rows has {{ this }}?"))
    assert [p["text"] for p in agent_events(tmp_path, "prompt")] == ["How many rows has {{ this }}?"]


async def test_instructions_precede_the_contract_in_the_system_prompt(tmp_path: Path) -> None:
    await _run(tmp_path, _agent(tmp_path, instructions="Prefer saved metrics."), case("total"))
    (session,) = agent_events(tmp_path, "new_session")
    system = "".join(block["text"] for block in session["system_prompt"]["content"])
    assert session["system_prompt"]["mode"] == "append"
    assert system.startswith("Prefer saved metrics.")
    assert system.index('"answer"') > system.index("Prefer saved metrics.")
    assert '"query"' in system


async def test_an_agent_without_system_prompt_support_gets_the_contract_in_its_prompt(tmp_path: Path) -> None:
    agent = _agent(tmp_path, instructions="Prefer saved metrics.", script={"system_prompt_capability": False})
    code, _, out = await _run(tmp_path, agent, case("total"))
    assert code == 0, out
    (session,) = agent_events(tmp_path, "new_session")
    assert session.get("system_prompt") is None
    (prompt,) = agent_events(tmp_path, "prompt")
    text = prompt["text"]
    assert text.startswith("Prefer saved metrics.")
    assert text.index('"answer"') > 0
    assert text.endswith("\n\nWhat is the total revenue?")


async def test_the_working_directory_is_empty(tmp_path: Path) -> None:
    await _run(tmp_path, _agent(tmp_path), case("total"))
    (session,) = agent_events(tmp_path, "new_session")
    assert session["cwd_entries"] == []
    assert Path(session["cwd"]).resolve() not in (Path.cwd().resolve(), tmp_path.resolve())


async def test_the_session_names_exactly_one_mcp_server(tmp_path: Path) -> None:
    await _run(tmp_path, _agent(tmp_path), case("total"))
    (session,) = agent_events(tmp_path, "new_session")
    (server,) = session["mcp_servers"]
    assert "--read-only-storage" in server["args"]


async def test_a_slayer_tool_is_permitted_and_another_tool_refused(tmp_path: Path) -> None:
    turn = [{"permission": "query", "slayer": True}, {"permission": "Bash"}, *answering()]
    await _run(tmp_path, _agent(tmp_path, turn), case("total"))
    outcomes = {e["name"]: e["outcome"] for e in agent_events(tmp_path, "permission")}
    assert outcomes["Bash"] != "allow"
    assert [outcome for name, outcome in outcomes.items() if name.endswith("__query")] == ["allow"]


@pytest.mark.parametrize("version", [1, 2])
async def test_an_agent_of_either_protocol_version_runs(tmp_path: Path, version: int) -> None:
    code, lines, out = await _run(tmp_path, _agent(tmp_path, [QUERY_CALL, *answering()],
                                                    script={"protocols": [version]}), case("total"))
    assert code == 0, out
    assert lines[0]["status"] == "pass"
    assert [e["version"] for e in agent_events(tmp_path, "new_session")] == [version]


async def test_a_version_2_idle_snapshot_before_the_prompt_does_not_end_the_turn(tmp_path: Path) -> None:
    agent = _agent(tmp_path, [{"sleep": 0.5}, *answering()], script={"protocols": [2], "idle_before_prompt": True})
    code, lines, out = await _run(tmp_path, agent, case("total"))
    assert code == 0, out
    assert lines[0]["status"] == "pass"


async def test_a_relative_command_runs(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    _shim(tmp_path, "agent")
    monkeypatch.chdir(tmp_path)
    code, lines, out = await _run(tmp_path, {**_agent(tmp_path), "command": ["./agent"]}, case("total"))
    assert code == 0, out
    assert lines[0]["status"] == "pass"


async def test_a_version_2_session_gets_the_contract_in_its_prompt(tmp_path: Path) -> None:
    await _run(tmp_path, _agent(tmp_path, script={"protocols": [2]}), case("total"))
    (prompt,) = agent_events(tmp_path, "prompt")
    assert '"answer"' in prompt["text"]
    assert prompt["text"].endswith("\n\nWhat is the total revenue?")


# --- claude_code ---


def _shim(directory: Path, name: str, *, argv_file: Path | None = None) -> None:
    directory.mkdir(exist_ok=True)
    record = f'printf "%s\\n" "$@" > "{argv_file}"\n' if argv_file else ""
    (directory / name).write_text(f'#!/bin/sh\n{record}exec "{sys.executable}" "{SCRIPTED_AGENT}"\n')
    (directory / name).chmod(0o755)


def _claude_env(tmp_path: Path, *, path: str) -> dict[str, str]:
    script = tmp_path / "claude.script.json"
    script.write_text(json.dumps({"turns": [answering()]}))
    return {**os.environ, "PATH": path, "EVAL_AGENT_SCRIPT": str(script), "EVAL_AGENT_LOG": str(tmp_path / "agent.log")}


CLAUDE = {"name": "claude", "type": "claude_code", "ai_model": "anthropic/claude-haiku-5-5", "reasoning_effort": "low"}


async def test_the_claude_code_session_request_carries_the_fence(tmp_path: Path) -> None:
    _shim(tmp_path / "bin", "claude-agent-acp")
    env = _claude_env(tmp_path, path=f"{tmp_path / 'bin'}{os.pathsep}{os.environ['PATH']}")
    code, lines, out = await _run(tmp_path, dict(CLAUDE), case("total"), env=env)
    assert code == 0, out
    assert [e["protocol_version"] for e in agent_events(tmp_path, "initialize")] == [1]
    (session,) = agent_events(tmp_path, "new_session")
    options = session["field_meta"]["claudeCode"]["options"]
    assert options["model"] == "claude-haiku-5-5"
    assert options["effort"] == "low"
    assert options["tools"] == []
    assert options["settingSources"] == []
    assert options["settings"]["autoMemoryEnabled"] is False
    assert options["strictMcpConfig"] is True
    assert options["env"]["ENABLE_CLAUDEAI_MCP_SERVERS"] == "false"
    assert len(session["mcp_servers"]) == 1
    assert session["system_prompt"]["mode"] == "append"
    assert (lines[0]["agent_type"], lines[0]["isolation"], lines[0]["ai_model"]) == (
        "claude_code", "fenced", "anthropic/claude-haiku-5-5")


async def test_an_adapter_on_the_path_is_used(tmp_path: Path) -> None:
    _shim(tmp_path / "bin", "claude-agent-acp")
    env = _claude_env(tmp_path, path=f"{tmp_path / 'bin'}{os.pathsep}{os.environ['PATH']}")
    await _run(tmp_path, dict(CLAUDE), case("total"), env=env)
    (start,) = agent_events(tmp_path, "start")
    assert start["argv"][0] == str(SCRIPTED_AGENT)


async def test_without_an_adapter_the_pinned_one_runs_through_npx(tmp_path: Path) -> None:
    argv_file = tmp_path / "npx.argv"
    _shim(tmp_path / "bin", "npx", argv_file=argv_file)
    env = _claude_env(tmp_path, path=str(tmp_path / "bin"))
    code, _, out = await _run(tmp_path, dict(CLAUDE), case("total"), env=env)
    assert code == 0, out
    args = argv_file.read_text().split()
    assert any(a.startswith("@agentclientprotocol/claude-agent-acp@0.") for a in args), args


# --- acp agents ---


MODEL_OPTION = {"id": "model", "category": "model", "values": ["model-1", "model-2"]}
EFFORT_OPTION = {"id": "effort", "category": "thought_level", "values": ["low", "high"]}


@pytest.mark.parametrize("version", [1, 2])
async def test_the_model_and_effort_are_set_through_session_options(tmp_path: Path, version: int) -> None:
    agent = _agent(tmp_path, ai_model="model-2", reasoning_effort="high",
                   script={"config_options": [MODEL_OPTION, EFFORT_OPTION], "protocols": [version]})
    code, _, out = await _run(tmp_path, agent, case("total"))
    assert code == 0, out
    events = agent_events(tmp_path)
    sets = [(e["config_id"], e["value"]) for e in events if e["event"] == "set_config_option"]
    assert sorted(sets) == [("effort", "high"), ("model", "model-2")]
    order = [e["event"] for e in events]
    assert max(i for i, e in enumerate(order) if e == "set_config_option") < order.index("prompt")


async def test_an_unoffered_model_refuses_the_agent(tmp_path: Path) -> None:
    agent = _agent(tmp_path, ai_model="model-9", script={"config_options": [MODEL_OPTION]})
    code, lines, _ = await _run(tmp_path, agent, case("total"), eval_config={"trials": 2})
    assert code == 1
    assert [line["status"] for line in lines] == ["error", "error"]
    for word in ("ai_model", "model-9", "model-1", "model-2"):
        assert word in lines[0]["reason"]
    assert agent_events(tmp_path, "prompt") == []


async def test_a_declared_effort_with_no_thought_level_option_refuses_the_agent(tmp_path: Path) -> None:
    agent = _agent(tmp_path, ai_model="model-1", reasoning_effort="high", script={"config_options": [MODEL_OPTION]})
    code, lines, _ = await _run(tmp_path, agent, case("total"))
    assert code == 1
    assert lines[0]["status"] == "error"
    assert "reasoning_effort" in lines[0]["reason"]


async def test_an_acp_agents_env_is_set(tmp_path: Path) -> None:
    agent = _agent(tmp_path, [{"log_env": ["MODE"]}, *answering()], env={"MODE": "test"})
    await _run(tmp_path, agent, case("total"))
    assert [e["values"] for e in agent_events(tmp_path, "env")] == [{"MODE": "test"}]


async def test_a_foreign_tool_call_voids_the_trial(tmp_path: Path) -> None:
    turn = [{"report": "Read", "arguments": {"path": "/etc/hosts"}, "output": "localhost"}, *answering()]
    code, lines, _ = await _run(tmp_path, _agent(tmp_path, turn), case("total"))
    assert code == 1
    assert lines[0]["status"] == "error"
    assert "Read" in lines[0]["reason"]
    assert lines[0]["assertions"] == []


# --- limits ---


async def test_a_slow_agent_times_out(tmp_path: Path) -> None:
    started = time.monotonic()
    code, lines, _ = await _run(tmp_path, _agent(tmp_path, [{"sleep": 60}], timeout="2s"), case("total"))
    assert time.monotonic() - started < 40
    assert code == 1
    assert lines[0]["status"] == "fail"
    assert "in time" in lines[0]["reason"]
    assert agent_events(tmp_path, "cancel_received")


async def test_a_slow_start_does_not_count_toward_the_timeout(tmp_path: Path) -> None:
    code, lines, out = await _run(tmp_path, _agent(tmp_path, timeout="1s", script={"start_delay": 3}), case("total"))
    assert code == 0, out
    assert lines[0]["status"] == "pass"


async def test_a_context_over_budget_fails_a_finished_turn(monkeypatch: pytest.MonkeyPatch) -> None:
    agent = AcpAgent(name="a", type="acp", ai_model="scripted/model", command=["true"], max_tokens=1000)
    trial = _Trial(agent=agent, command=["true"], server=["true"], tools=["query"])
    trial.session.context_used = 1500
    trial.session.over_budget.set()

    async def turn(_text: str) -> tuple[str, Usage]:
        return "end_turn", Usage(input_tokens=400, output_tokens=400)

    monkeypatch.setattr(trial, "_turn", turn)
    never = asyncio.get_running_loop().create_future()
    outcome = await trial._answer(prompt="q", exited=never, stderr=asyncio.ensure_future(asyncio.sleep(0)))
    assert "1500" in (outcome.failure or "")


async def test_a_trial_over_budget_fails(tmp_path: Path) -> None:
    agent = _agent(tmp_path, max_tokens=1000, script={"usage": {"input": 800, "output": 400}})
    code, lines, _ = await _run(tmp_path, agent, case("total"))
    assert code == 1
    assert lines[0]["status"] == "fail"
    assert "1200" in lines[0]["reason"]
    assert "1000" in lines[0]["reason"]
    assert (lines[0]["input_tokens"], lines[0]["output_tokens"]) == (800, 400)


async def test_cached_input_counts_toward_the_budget(tmp_path: Path) -> None:
    agent = _agent(tmp_path, max_tokens=1000, script={"usage": {"input": 600, "cached": 300, "output": 200}})
    code, lines, _ = await _run(tmp_path, agent, case("total"))
    assert code == 1
    assert lines[0]["status"] == "fail"
    assert "1100" in lines[0]["reason"]
    assert (lines[0]["input_tokens"], lines[0]["cached_input_tokens"]) == (900, 300)


async def test_a_trial_within_budget_is_graded(tmp_path: Path) -> None:
    agent = _agent(tmp_path, max_tokens=1000, script={"usage": {"input": 600, "output": 300}})
    code, lines, out = await _run(tmp_path, agent, case("total"))
    assert code == 0, out
    assert lines[0]["status"] == "pass"


async def test_a_context_above_the_budget_cancels_the_session(tmp_path: Path) -> None:
    started = time.monotonic()
    agent = _agent(tmp_path, [{"context": 1500}, {"sleep": 60}], max_tokens=1000)
    code, lines, _ = await _run(tmp_path, agent, case("total"))
    assert time.monotonic() - started < 40
    assert code == 1
    assert lines[0]["status"] == "fail"
    assert "1000" in lines[0]["reason"]
    assert agent_events(tmp_path, "cancel_received")


# --- endings ---


async def test_a_refusal_fails_the_trial(tmp_path: Path) -> None:
    agent = _agent(tmp_path, [say("I won't.")], script={"stop_reason": "refusal"})
    code, lines, _ = await _run(tmp_path, agent, case("total"))
    assert code == 1
    assert lines[0]["status"] == "fail"
    assert "refused" in lines[0]["reason"]


async def test_an_empty_answer_fails_the_trial(tmp_path: Path) -> None:
    code, lines, _ = await _run(tmp_path, _agent(tmp_path, []), case("total"))
    assert code == 1
    assert lines[0]["status"] == "fail"
    assert "no answer" in lines[0]["reason"]


async def test_a_crashed_agent_is_an_error(tmp_path: Path) -> None:
    code, lines, _ = await _run(tmp_path, _agent(tmp_path, [{"crash": "boom"}]), case("total"))
    assert code == 1
    assert lines[0]["status"] == "error"
    assert "boom" in lines[0]["reason"]


async def test_a_failed_start_is_an_error_and_is_not_run_again(tmp_path: Path) -> None:
    code, lines, _ = await _run(tmp_path, _agent(tmp_path, script={"exit_at": "initialize"}), case("total"))
    assert code == 1
    assert [line["status"] for line in lines] == ["error"]
    assert "startup failed" in lines[0]["reason"]
    assert len(agent_events(tmp_path, "start")) == 1


# --- processes ---


async def test_a_finished_trials_processes_are_gone(tmp_path: Path) -> None:
    code, _, out = await _run(tmp_path, _agent(tmp_path, [QUERY_CALL, *answering()]), case("total"))
    assert code == 0, out
    (start,) = agent_events(tmp_path, "start")
    (server,) = agent_events(tmp_path, "server")
    assert server["children"]
    assert not any(alive(pid) for pid in [start["pid"], *server["children"]])
    assert live_slayer_servers() == []


async def test_a_timed_out_trials_processes_are_killed(tmp_path: Path) -> None:
    started = time.monotonic()
    turn = [QUERY_CALL, {"spawn_child": True}, {"sleep": 120}]
    # The timeout leaves the turn's own server start room under load.
    agent = _agent(tmp_path, turn, timeout="20s", script={"ignore_cancel": True, "ignore_sigterm": True})
    await _run(tmp_path, agent, case("total"))
    assert time.monotonic() - started < 60
    (start,) = agent_events(tmp_path, "start")
    (server,) = agent_events(tmp_path, "server")
    (child,) = agent_events(tmp_path, "child")
    assert not any(alive(pid) for pid in [start["pid"], child["child"], *server["children"]])
    assert live_slayer_servers() == []
    assert [pid for pid in live_descendants() if str(SCRIPTED_AGENT) in cmdline(pid)] == []


async def test_a_child_left_by_an_exited_agent_is_killed(tmp_path: Path) -> None:
    started = time.monotonic()
    agent = _agent(tmp_path, [{"spawn_child": True}, {"crash": "boom"}], timeout="60s")
    _, lines, _ = await _run(tmp_path, agent, case("total"))
    (child,) = agent_events(tmp_path, "child")
    try:
        assert time.monotonic() - started < 30  # the child holds the agent's pipes; the exit is still seen at once
        assert lines[0]["status"] == "error"
        assert not alive(child["child"])
    finally:
        with contextlib.suppress(ProcessLookupError):
            os.kill(child["child"], signal.SIGKILL)


class _ExitedLeader:
    """An agent process that exited, whose pid now names another live process."""

    def __init__(self, pid: int) -> None:
        self.pid = pid
        self.returncode = 0


async def test_a_reused_pid_s_group_is_left_alone() -> None:
    other = subprocess.Popen(["sleep", "30"], start_new_session=True)
    try:
        await processes.end_tree(cast(asyncio.subprocess.Process, _ExitedLeader(other.pid)), grace=0.2)
        assert other.poll() is None
    finally:
        other.kill()
        other.wait()


async def test_a_reused_descendant_pid_is_left_alone(monkeypatch: pytest.MonkeyPatch) -> None:
    other = subprocess.Popen(["sleep", "30"], start_new_session=True)
    leader = await asyncio.create_subprocess_exec("sleep", "30", start_new_session=True)

    async def seen(_pid: int) -> dict[int, str]:  # ``other`` holds the pid of a descendant that has since exited
        return {other.pid: "the exited descendant's start time"}

    monkeypatch.setattr(processes, "descendants", seen)
    try:
        await processes.end_tree(leader, grace=0.2)
        assert leader.returncode is not None
        assert other.poll() is None
    finally:
        other.kill()
        other.wait()


async def test_a_data_test_still_runs_after_an_ignored_argument(tmp_path: Path) -> None:
    query = {**REVENUE_QUERY, "format": "markdown"}
    code, lines, out = await _run(tmp_path, _agent(tmp_path, [say(answer("35", query))]), case("total", data_test()))
    assert code == 0, out
    assert lines[0]["query"] == query
