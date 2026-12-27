"""evals/declaration: the eval file format, its fallbacks, and the checks made before any agent runs."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from slayer.evals.declaration import Declaration, DeclarationProblems, load_declaration
from tests._eval_fixtures import (
    acp_agent,
    agent_events,
    an_eval,
    answering,
    case,
    data_test,
    eval_file,
    judge,
    run_eval,
    shop_store,
)


def _agent(name: str = "a", **fields: Any) -> dict[str, Any]:
    return {"name": name, "type": "acp", "ai_model": "scripted/model", "command": ["true"], **fields}


def _claude(name: str = "claude", **fields: Any) -> dict[str, Any]:
    return {"name": name, "type": "claude_code", "ai_model": "anthropic/claude-haiku-5-5", **fields}


def _load(tmp_path: Path, **body: Any) -> Declaration:
    return load_declaration([eval_file(tmp_path / "evals.yaml", **body)])


def _problems(*paths: Path) -> str:
    files = list(paths)
    with pytest.raises(DeclarationProblems) as info:
        load_declaration(files)
    return "\n".join(str(p) for p in info.value.problems)


def _problems_of(tmp_path: Path, **body: Any) -> str:
    return _problems(eval_file(tmp_path / "evals.yaml", **body))


def test_a_file_with_one_agent_and_one_eval_loads(tmp_path: Path) -> None:
    declaration = _load(tmp_path, agents=[_agent()], evals=[an_eval("revenue")])
    assert [a.name for a in declaration.agents] == ["a"]
    assert [e.name for e in declaration.evals] == ["revenue"]
    assert [c.name for c in declaration.evals[0].cases] == ["total"]
    assert len(declaration.evals[0].cases[0].assertions) == 1


def test_an_unknown_key_is_a_problem(tmp_path: Path) -> None:
    text = _problems_of(tmp_path, agents=[_agent()], evals=[an_eval("revenue", case("north", tags=["x"]))])
    assert "tags" in text
    assert "evals.yaml" in text
    assert "revenue" in text
    assert "north" in text


def test_an_unknown_top_level_key_is_a_problem(tmp_path: Path) -> None:
    assert "version" in _problems_of(tmp_path, agents=[_agent()], evals=[an_eval("revenue")], version=2)


def test_template_syntax_is_kept_literally(tmp_path: Path) -> None:
    declaration = _load(tmp_path, agents=[_agent()], evals=[an_eval("revenue", case("t", question="Rows of {{ this }}?"))])
    assert declaration.evals[0].cases[0].question == "Rows of {{ this }}?"


def test_timeout_defaults_to_five_minutes(tmp_path: Path) -> None:
    assert _load(tmp_path, agents=[_agent()], evals=[an_eval("e")]).agents[0].timeout_seconds == 300


@pytest.mark.parametrize("written", ["5", "30m 1h", "5m 5m", "0s", "1x"])
def test_a_malformed_duration_is_a_problem(tmp_path: Path, written: str) -> None:
    assert repr(written) in _problems_of(tmp_path, agents=[_agent(timeout=written)], evals=[an_eval("e")])


@pytest.mark.parametrize(("written", "seconds"), [("1h 30m", 5400), ("90s", 90), ("5m", 300), ("1h 5s", 3605)])
def test_a_duration_is_read(tmp_path: Path, written: str, seconds: int) -> None:
    declaration = _load(tmp_path, agents=[_agent(timeout=written)], evals=[an_eval("e")])
    assert declaration.agents[0].timeout_seconds == seconds


def test_a_claude_code_model_must_be_an_anthropic_model(tmp_path: Path) -> None:
    text = _problems_of(tmp_path, agents=[_claude(ai_model="openai/gpt-5")], evals=[an_eval("e")])
    assert "claude" in text
    assert "anthropic/<model>" in text


def test_a_claude_code_agent_refuses_an_effort_below_low(tmp_path: Path) -> None:
    text = _problems_of(tmp_path, agents=[_claude(reasoning_effort="minimal")], evals=[an_eval("e")])
    assert "claude" in text
    for value in ("low", "medium", "high", "xhigh", "max"):
        assert value in text


def test_a_claude_code_agent_refuses_a_command(tmp_path: Path) -> None:
    text = _problems_of(tmp_path, agents=[_claude(command=["claude-agent-acp"])], evals=[an_eval("e")])
    assert "claude" in text
    assert "command" in text


def test_an_acp_agent_needs_a_command(tmp_path: Path) -> None:
    agent = _agent("builder")
    del agent["command"]
    text = _problems_of(tmp_path, agents=[agent], evals=[an_eval("e")])
    assert "builder" in text
    assert "command" in text


def test_an_agent_name_with_a_space_is_a_problem(tmp_path: Path) -> None:
    assert "my agent" in _problems_of(tmp_path, agents=[_agent("my agent")], evals=[an_eval("e")])


def test_an_unknown_reasoning_effort_is_a_problem(tmp_path: Path) -> None:
    assert "huge" in _problems_of(tmp_path, agents=[_agent(reasoning_effort="huge")], evals=[an_eval("e")])


def test_an_eval_runs_every_declared_agent_by_default(tmp_path: Path) -> None:
    declaration = _load(tmp_path, agents=[_agent("a"), _agent("b")], evals=[an_eval("e")])
    assert declaration.evals[0].agents == ["a", "b"]


def test_an_empty_agents_list_is_a_problem(tmp_path: Path) -> None:
    assert "revenue" in _problems_of(tmp_path, agents=[_agent()], evals=[an_eval("revenue", config={"agents": []})])


def test_an_unknown_agent_name_is_a_problem(tmp_path: Path) -> None:
    text = _problems_of(tmp_path, agents=[_agent()], evals=[an_eval("revenue", config={"agents": ["ghost"]})])
    assert "revenue" in text
    assert "ghost" in text


def test_a_cases_trials_override_its_evals(tmp_path: Path) -> None:
    declaration = _load(tmp_path, agents=[_agent()], evals=[
        an_eval("e", case("one", config={"trials": 1}), case("other"), config={"trials": 3}),
    ])
    assert [c.trials for c in declaration.evals[0].cases] == [1, 3]


def test_trials_default_to_one(tmp_path: Path) -> None:
    case_ = _load(tmp_path, agents=[_agent()], evals=[an_eval("e")]).evals[0].cases[0]
    assert (case_.trials, case_.min_pass_count) == (1, 1)


def test_the_minimum_pass_count_defaults_to_the_trials(tmp_path: Path) -> None:
    declaration = _load(tmp_path, agents=[_agent()], evals=[an_eval("e", config={"trials": 3})])
    assert declaration.evals[0].cases[0].min_pass_count == 3


def test_a_case_inherits_its_evals_minimum_pass_count(tmp_path: Path) -> None:
    declaration = _load(tmp_path, agents=[_agent()], evals=[an_eval("e", config={"trials": 3, "min_pass_count": 2})])
    assert declaration.evals[0].cases[0].min_pass_count == 2


def test_a_minimum_pass_count_above_the_trials_is_a_problem(tmp_path: Path) -> None:
    text = _problems_of(tmp_path, agents=[_agent()], evals=[
        an_eval("revenue", case("north", config={"trials": 1}), config={"min_pass_count": 2}),
    ])
    assert "revenue" in text
    assert "north" in text


def test_a_case_without_assertions_is_a_problem(tmp_path: Path) -> None:
    bare = {"name": "north", "question": "What is the total revenue?"}
    text = _problems_of(tmp_path, agents=[_agent()], evals=[an_eval("revenue", bare)])
    assert "revenue" in text
    assert "north" in text


def test_a_case_with_an_empty_question_is_a_problem(tmp_path: Path) -> None:
    assert "north" in _problems_of(tmp_path, agents=[_agent()], evals=[an_eval("revenue", case("north", question=""))])


@pytest.mark.parametrize("name", ["re venue", "re.venue"])
def test_an_eval_name_with_a_space_or_dot_is_a_problem(tmp_path: Path, name: str) -> None:
    assert name in _problems_of(tmp_path, agents=[_agent()], evals=[an_eval(name)])


def test_a_case_name_with_a_dot_is_a_problem(tmp_path: Path) -> None:
    assert "no.rth" in _problems_of(tmp_path, agents=[_agent()], evals=[an_eval("revenue", case("no.rth"))])


def test_a_duplicate_case_name_is_a_problem(tmp_path: Path) -> None:
    assert "north" in _problems_of(tmp_path, agents=[_agent()], evals=[an_eval("revenue", case("north"), case("north"))])


def test_column_names_differing_only_in_case_are_a_problem(tmp_path: Path) -> None:
    columns = [{"name": "Revenue"}, {"name": "revenue", "description": "The total"}]
    text = _problems_of(tmp_path, agents=[_agent()], evals=[an_eval("e", case("north", columns=columns))])
    assert "north" in text
    assert "Revenue" in text
    assert "revenue" in text


def test_a_data_test_whose_sql_does_not_parse_is_a_problem(tmp_path: Path) -> None:
    text = _problems_of(tmp_path, agents=[_agent()], evals=[
        an_eval("revenue", case("north", data_test("bad_sql", "select from where"))),
    ])
    for name in ("revenue", "north", "bad_sql"):
        assert name in text


def test_a_data_test_with_two_statements_is_a_problem(tmp_path: Path) -> None:
    text = _problems_of(tmp_path, agents=[_agent()], evals=[
        an_eval("revenue", case("north", data_test("two", "select 1 from result; select 2 from result"))),
    ])
    assert "two" in text


def test_a_judge_model_without_a_provider_is_a_problem(tmp_path: Path) -> None:
    text = _problems_of(tmp_path, agents=[_agent()], evals=[
        an_eval("revenue", case("north", judge("judged", model="claude-sonnet-5-5"))),
    ])
    assert "judged" in text
    assert "provider/model" in text


def test_a_judge_without_a_rubric_is_a_problem(tmp_path: Path) -> None:
    text = _problems_of(tmp_path, agents=[_agent()], evals=[an_eval("revenue", case("north", judge("judged", rubric="")))])
    assert "judged" in text


def test_an_unknown_assertion_type_is_a_problem(tmp_path: Path) -> None:
    text = _problems_of(tmp_path, agents=[_agent()], evals=[
        an_eval("revenue", case("north", {"name": "cls", "type": "classifier"})),
    ])
    assert "cls" in text
    assert "data_test" in text
    assert "llm_judge" in text


def test_a_duplicate_assertion_name_is_a_problem(tmp_path: Path) -> None:
    text = _problems_of(tmp_path, agents=[_agent()], evals=[
        an_eval("revenue", case("north", data_test("dup_check"), data_test("dup_check"))),
    ])
    assert "dup_check" in text


def test_agents_in_one_file_serve_evals_in_another(tmp_path: Path) -> None:
    agents = eval_file(tmp_path / "agents.yaml", agents=[_agent("a")])
    evals = eval_file(tmp_path / "evals.yaml", evals=[an_eval("revenue", config={"agents": ["a"]})])
    declaration = load_declaration([agents, evals])
    assert declaration.evals[0].agents == ["a"]


def test_a_duplicate_eval_name_across_files_is_a_problem(tmp_path: Path) -> None:
    first = eval_file(tmp_path / "first.yaml", agents=[_agent()], evals=[an_eval("revenue")])
    second = eval_file(tmp_path / "second.yaml", evals=[an_eval("revenue")])
    text = _problems(first, second)
    assert "revenue" in text
    assert "first.yaml" in text
    assert "second.yaml" in text


def test_a_duplicate_agent_name_in_one_file_is_a_problem(tmp_path: Path) -> None:
    assert "twin" in _problems_of(tmp_path, agents=[_agent("twin"), _agent("twin")], evals=[an_eval("e")])


def test_two_problems_are_reported_together(tmp_path: Path) -> None:
    text = _problems_of(tmp_path, agents=[_agent()], evals=[
        an_eval("first", case("north", tags=["x"])),
        an_eval("second", case("south", data_test("bad_sql", "select from where"))),
    ])
    assert "tags" in text
    assert "bad_sql" in text


def test_a_file_that_is_not_a_mapping_is_a_problem(tmp_path: Path) -> None:
    path = tmp_path / "evals.yaml"
    path.write_text("- just\n- a list\n")
    assert "evals.yaml" in _problems(path)


def test_an_eval_naming_an_agent_twice_is_a_problem(tmp_path: Path) -> None:
    text = _problems_of(tmp_path, agents=[_agent("a")], evals=[an_eval("revenue", config={"agents": ["a", "a"]})])
    assert "'a' more than once" in text


def test_a_repeated_key_is_a_problem(tmp_path: Path) -> None:
    path = eval_file(tmp_path / "evals.yaml", agents=[_agent()], evals=[an_eval("revenue")])
    path.write_text(path.read_text().replace("    assertions:\n", "    assertions: []\n    assertions:\n", 1))
    assert "duplicate key 'assertions'" in _problems(path)


# --- checks of the environment, made by the command before any agent starts ---


async def test_problems_stop_the_run_before_any_agent_starts(tmp_path: Path) -> None:
    store = await shop_store(tmp_path)
    path = eval_file(tmp_path / "evals.yaml", agents=[acp_agent("a", workdir=tmp_path, script={"turns": [answering()]})],
                     evals=[an_eval("first", case("north", tags=["x"])),
                            an_eval("second", case("south", data_test("bad_sql", "select from where")))])
    result = run_eval(path, "--storage", store, "--output", tmp_path / "out.jsonl")
    assert result.returncode == 1
    assert "tags" in result.stderr
    assert "bad_sql" in result.stderr
    assert agent_events(tmp_path) == []


async def test_a_missing_agent_command_is_a_problem(tmp_path: Path) -> None:
    store = await shop_store(tmp_path)
    path = eval_file(tmp_path / "evals.yaml", agents=[_agent("remote_agent", command=["no-such-agent-binary-xyz"])],
                     evals=[an_eval("e")])
    result = run_eval(path, "--storage", store, "--output", tmp_path / "out.jsonl")
    assert result.returncode == 1
    assert "no-such-agent-binary-xyz" in result.stderr
    assert "remote_agent" in result.stderr


def test_a_store_that_cannot_be_served_is_a_problem(tmp_path: Path) -> None:
    path = eval_file(tmp_path / "evals.yaml", agents=[acp_agent("a", workdir=tmp_path, script={"turns": [answering()]})],
                     evals=[an_eval("e")])
    result = run_eval(path, "--storage", tmp_path / "no_store" / "slayer.db", "--output", tmp_path / "out.jsonl")
    assert result.returncode == 1
    assert "could not be served read-only" in result.stderr
    assert "Traceback" not in result.stderr
    assert agent_events(tmp_path) == []


def test_a_store_problem_is_reported_with_the_others(tmp_path: Path) -> None:
    path = eval_file(tmp_path / "evals.yaml", agents=[_agent("remote_agent", command=["no-such-agent-binary-xyz"])],
                     evals=[an_eval("e")])
    result = run_eval(path, "--storage", tmp_path / "no_store" / "slayer.db", "--output", tmp_path / "out.jsonl")
    assert result.returncode == 1
    assert "no-such-agent-binary-xyz" in result.stderr
    assert "could not be served read-only" in result.stderr


async def test_missing_judge_credentials_are_a_problem(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
    store = await shop_store(tmp_path)
    path = eval_file(tmp_path / "evals.yaml", agents=[acp_agent("a", workdir=tmp_path, script={"turns": [answering()]})],
                     evals=[an_eval("revenue", case("north", judge("judged", model="anthropic/claude-judge-test")))])
    result = run_eval(path, "--storage", store, "--output", tmp_path / "out.jsonl")
    assert result.returncode == 1
    assert "judged" in result.stderr
    assert "anthropic" in result.stderr
    assert agent_events(tmp_path) == []


async def test_an_unselected_judges_credentials_are_not_checked(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("ANTHROPIC_API_KEY", raising=False)
    store = await shop_store(tmp_path)
    path = eval_file(tmp_path / "evals.yaml", agents=[acp_agent("a", workdir=tmp_path, script={"turns": [answering()]})],
                     evals=[an_eval("judged_eval", case("north", judge("judged"))), an_eval("plain")])
    result = run_eval(path, "--storage", store, "--output", tmp_path / "out.jsonl", "--select", "plain")
    assert result.returncode == 0, result.stderr
    assert "anthropic" not in result.stderr.lower()
