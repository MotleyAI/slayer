"""evals/grading: re-running the declared query, the columns check, data tests and LLM judges."""

from __future__ import annotations

import datetime as dt
import decimal
import json
import math
from pathlib import Path
from typing import Any, cast

import pytest
from mcp import ClientSession
from mcp.shared.exceptions import MCPError

from slayer.core.format import encode_json
from slayer.evals.agents import SessionOutcome
from slayer.evals.declaration import Case, DataTest, LlmJudge
from slayer.evals.grading import (
    Grader,
    JudgeInput,
    ResultSet,
    missing_columns,
    open_grader,
    read_tool_response,
    run_data_test,
    run_judge,
)
from slayer.evals.runner import _grade
from tests._eval_fixtures import (
    JUDGE_MODEL,
    REVENUE_QUERY,
    FailingJudge,
    FakeJudge,
    acp_agent,
    an_eval,
    answer,
    case,
    data_test,
    eval_file,
    events_store,
    judge,
    run_eval,
    say,
    shop_store,
    trial_lines,
)


def _result(rows: list[dict[str, Any]]) -> ResultSet:
    """``rows`` as the query tool's JSON response carries them."""
    return read_tool_response(encode_json(rows))


def _judge(rubric: str = "States the total revenue.") -> LlmJudge:
    return LlmJudge(name="judged", type="llm_judge", model=JUDGE_MODEL, rubric=rubric)


def _input(**fields: Any) -> JudgeInput:
    base: dict[str, Any] = {"question": "What is the total revenue?", "answer": "35", "query": REVENUE_QUERY,
                            "result": _result([{"revenue": 35.0}]), "tool_calls": []}
    return JudgeInput.model_validate({**base, **fields})


def _case() -> Case:
    test = DataTest(name="revenue_is_35", type="data_test", sql="select 1 from result where false")
    return Case(name="total", question="What is the total revenue?", columns=[], assertions=[test], trials=1,
                min_pass_count=1)


def _object_and_rubric(text: str) -> tuple[dict[str, Any], str]:
    start = text.index("{")
    obj, end = json.JSONDecoder().raw_decode(text, start)
    return obj, text[start + end:]


# --- the tool's response ---


def test_a_bare_list_response_is_read() -> None:
    result = read_tool_response('[{"revenue": 35.0}, {"revenue": 1}]')
    assert result.columns == ["revenue"]
    assert result.rows == [[35.0], [1]]
    assert (result.row_count, result.truncated) == (2, False)


def test_a_data_response_with_a_cut_is_read_as_truncated() -> None:
    text = encode_json({"data": [{"id": 1}], "warnings": [{"kind": "truncated", "returned_rows": 1, "hint": "x"}]})
    result = read_tool_response(text)
    assert result.rows == [[1]]
    assert result.truncated is True


def test_a_positional_response_keeps_repeated_names() -> None:
    result = read_tool_response(encode_json({"columns": ["id", "id"], "rows": [[1, 2]]}))
    assert result.columns == ["id", "id"]
    assert result.rows == [[1, 2]]


def test_an_empty_response_has_no_columns() -> None:
    result = read_tool_response("[]")
    assert (result.columns, result.rows, result.row_count) == ([], [], 0)


def test_repeated_names_keep_every_cell_as_objects() -> None:
    result = read_tool_response(encode_json({"columns": ["id", "id", "id_1"], "rows": [[1, 2, 3]]}))
    assert result.records() == [{"id": 1, "id_2": 2, "id_1": 3}]


def test_a_decimal_keeps_its_digits() -> None:
    result = read_tool_response('[{"amount": 9007199254740993.10}]')
    assert result.rows == [[decimal.Decimal("9007199254740993.10")]]
    assert encode_json(result.records()) == '[{"amount": 9007199254740993.10}]'


class _BrokenSession:
    async def call_tool(self, name: str, arguments: dict[str, Any]) -> Any:
        raise MCPError(code=-32000, message="Connection closed")


async def test_a_broken_grader_leaves_the_trial_ungraded() -> None:
    grader = Grader(session=cast(ClientSession, _BrokenSession()), tools=["query"])
    outcome = SessionOutcome(message=answer("35", REVENUE_QUERY))
    graded, _, _ = await _grade(_case(), outcome=outcome, grader=grader)
    assert graded.status == "error"
    assert "Connection closed" in (graded.reason or "")


# --- the re-run ---


async def test_a_query_is_rerun_through_the_tool(tmp_path: Path) -> None:
    async with open_grader(storage=str(await shop_store(tmp_path))) as grader:
        rerun = await grader.rerun(REVENUE_QUERY)
    assert rerun.error is None
    assert rerun.reason is None
    assert rerun.result is not None
    assert (rerun.result.columns, rerun.result.rows) == (["revenue"], [[35.0]])


async def test_a_statement_is_rerun_as_a_statement(tmp_path: Path) -> None:
    async with open_grader(storage=str(await shop_store(tmp_path))) as grader:
        rerun = await grader.rerun({"sql": "select count(*) as n from orders"})
    assert rerun.result is not None
    assert (rerun.result.columns, rerun.result.rows) == (["n"], [[3]])


async def test_a_declared_format_and_show_sql_are_ignored(tmp_path: Path) -> None:
    async with open_grader(storage=str(await shop_store(tmp_path))) as grader:
        rerun = await grader.rerun({**REVENUE_QUERY, "format": "markdown", "show_sql": True})
    assert rerun.result is not None
    assert (rerun.result.columns, rerun.result.rows) == (["revenue"], [[35.0]])


@pytest.mark.parametrize("flag", ["dry_run", "explain"])
async def test_a_declared_dry_run_or_explain_fails_the_trial(tmp_path: Path, flag: str) -> None:
    async with open_grader(storage=str(await shop_store(tmp_path))) as grader:
        rerun = await grader.rerun({**REVENUE_QUERY, flag: True})
    assert rerun.result is None
    assert rerun.reason is not None
    assert "does not return rows" in rerun.reason


async def test_a_query_the_tool_refuses_fails_the_trial(tmp_path: Path) -> None:
    async with open_grader(storage=str(await shop_store(tmp_path))) as grader:
        rerun = await grader.rerun({"query": {"population": "no_such_dataset"}})
    assert rerun.result is None
    assert rerun.error is not None
    assert "no_such_dataset" in rerun.error
    assert rerun.reason is not None
    assert rerun.error in rerun.reason


async def test_a_cut_response_is_graded_as_returned(tmp_path: Path) -> None:
    query = {"query": {"population": "events", "dimensions": ["events.id"], "filters": ["events.id <= 50"]}}
    async with open_grader(storage=str(await events_store(tmp_path))) as grader:
        rerun = await grader.rerun(query)
    assert rerun.result is not None
    assert (rerun.result.row_count, rerun.result.truncated) == (20, True)


async def test_a_query_with_its_own_limit_is_graded_in_full(tmp_path: Path) -> None:
    query = {"query": {"population": "events", "dimensions": ["events.id"], "filters": ["events.id <= 50"],
                       "limit": 50}}
    async with open_grader(storage=str(await events_store(tmp_path))) as grader:
        rerun = await grader.rerun(query)
    assert rerun.result is not None
    assert (rerun.result.row_count, rerun.result.truncated) == (50, False)


async def test_the_result_comes_from_the_harnesss_own_call(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    fake = FakeJudge(monkeypatch)
    store = await shop_store(tmp_path)
    claimed = answer("Rows: [{\"revenue\": 999}]", REVENUE_QUERY)
    path = eval_file(tmp_path / "evals.yaml",
                     agents=[acp_agent("a", workdir=tmp_path, script={"turns": [[say(claimed)]]})],
                     evals=[an_eval("revenue", case("total", data_test(), judge()))])
    result = run_eval(path, "--storage", store, "--output", tmp_path / "out.jsonl")
    assert result.returncode == 0, result.stdout + result.stderr
    line = trial_lines(tmp_path / "out.jsonl")[0]
    assert line["result_sample"] == [{"revenue": 35.0}]
    obj, _ = _object_and_rubric(fake.user_text())
    assert obj["result"]["rows"] == [{"revenue": 35.0}]


# --- the columns check ---


def test_a_result_with_no_rows_passes_the_columns_check() -> None:
    assert missing_columns(declared=["revenue"], result=read_tool_response("[]")) == []


def test_all_declared_columns_present() -> None:
    assert missing_columns(declared=["revenue"], result=_result([{"region": "n", "revenue": 1}])) == []


def test_column_case_differences_are_ignored() -> None:
    assert missing_columns(declared=["Revenue"], result=_result([{"revenue": 1}])) == []


def test_every_missing_column_is_named() -> None:
    assert missing_columns(declared=["revenue", "region"], result=_result([{"revenue_sum": 1}])) == ["revenue", "region"]


async def test_a_missing_column_fails_the_trial_and_no_assertion_runs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake = FakeJudge(monkeypatch)
    store = await shop_store(tmp_path)
    columns = [{"name": "revenue"}, {"name": "region"}]
    query = {"query": {"population": "orders", "metrics": [{"metric": "sum(orders.amount)", "alias": "revenue_sum"}]}}
    path = eval_file(tmp_path / "evals.yaml",
                     agents=[acp_agent("a", workdir=tmp_path, script={"turns": [[say(answer("35", query))]]})],
                     evals=[an_eval("revenue", case("total", data_test(), judge(), columns=columns))])
    result = run_eval(path, "--storage", store, "--output", tmp_path / "out.jsonl")
    assert result.returncode == 1
    line = trial_lines(tmp_path / "out.jsonl")[0]
    assert line["status"] == "fail"
    assert "revenue" in line["reason"]
    assert "region" in line["reason"]
    assert line["assertions"] == []
    assert fake.calls == []


# --- data tests ---


def test_a_test_returning_no_row_passes() -> None:
    outcome = run_data_test(
        "select 1 from result having count(*) <> 1 or abs(max(revenue) - 705) > 0.001",
        result=_result([{"revenue": 705}]), declared_columns=[],
    )
    assert outcome.status == "pass"


def test_a_test_returning_a_row_fails() -> None:
    outcome = run_data_test(
        "select 1 from result having count(*) <> 1 or abs(max(revenue) - 705) > 0.001",
        result=_result([{"revenue": 700}]), declared_columns=[],
    )
    assert outcome.status == "fail"
    assert "1 row" in outcome.message


def test_a_failure_message_counts_every_returned_row() -> None:
    outcome = run_data_test("select * from result", result=_result([{"id": i} for i in range(15)]), declared_columns=[])
    assert outcome.status == "fail"
    assert "15 rows" in outcome.message


def test_numbers_arrive_as_numbers() -> None:
    result = _result([{"i": 2, "d": decimal.Decimal("1.50")}])
    assert run_data_test("select 1 from result where abs(i + d - 3.5) > 0.0001", result=result,
                         declared_columns=[]).status == "pass"


def test_dates_and_timestamps_arrive_as_dates_and_timestamps() -> None:
    result = _result([
        {"day": dt.date(2024, 1, 2), "stamp": dt.datetime(2024, 1, 2, 3, 4, 5),
         "zoned": dt.datetime(2024, 1, 2, 3, 4, 5, tzinfo=dt.timezone.utc)},
        {"day": dt.date(2024, 2, 3), "stamp": dt.datetime(2024, 2, 3, 0, 0, 1, 120000),
         "zoned": dt.datetime(2024, 2, 3, 0, 0, 1, 500000, tzinfo=dt.timezone.utc)},
        {"day": None, "stamp": None, "zoned": None},
    ])
    sql = ("select 1 from result where typeof(day) <> 'DATE' or typeof(stamp) <> 'TIMESTAMP'"
           " or typeof(zoned) <> 'TIMESTAMP WITH TIME ZONE' or stamp < timestamp '2024-01-01'")
    outcome = run_data_test(sql, result=result, declared_columns=[])
    assert outcome.status == "pass", outcome.message


def test_a_text_column_that_is_not_all_date_times_stays_text() -> None:
    result = _result([{"label": "2024-01-02T03:04:05"}, {"label": "soon"}])
    assert run_data_test("select 1 from result where typeof(label) <> 'VARCHAR'", result=result,
                         declared_columns=[]).status == "pass"


def test_booleans_and_nulls_arrive_as_themselves() -> None:
    result = _result([{"flag": True}, {"flag": False}, {"flag": None}])
    assert run_data_test("select 1 from result where typeof(flag) <> 'BOOLEAN' limit 1", result=result,
                         declared_columns=[]).status == "pass"
    outcome = run_data_test("select 1 from result where flag is null", result=result, declared_columns=[])
    assert outcome.status == "fail"
    assert "1 row" in outcome.message


def test_a_non_finite_number_arrives_as_null() -> None:
    outcome = run_data_test("select 1 from result where x is null", result=_result([{"x": 1.5}, {"x": math.nan}]),
                            declared_columns=[])
    assert outcome.status == "fail"
    assert "1 row" in outcome.message


def test_an_empty_result_is_an_empty_table_of_the_declared_columns() -> None:
    empty = read_tool_response("[]")
    assert run_data_test("select 1 from result having count(*) <> 0", result=empty,
                         declared_columns=["revenue"]).status == "pass"
    assert run_data_test("select revenue from result", result=empty, declared_columns=["revenue"]).status == "pass"


def test_an_empty_result_without_declared_columns_still_has_a_table() -> None:
    outcome = run_data_test("select 1 from result having count(*) <> 0", result=read_tool_response("[]"),
                            declared_columns=[])
    assert outcome.status == "pass", outcome.message


def test_no_query_fails_the_test() -> None:
    outcome = run_data_test("select 1 from result having count(*) = 0", result=None, declared_columns=[])
    assert outcome.status == "fail"
    assert "no query" in outcome.message


@pytest.mark.parametrize("columns", [["id", "id"], ["ID", "id"]])
def test_repeated_column_names_fail_the_test(columns: list[str]) -> None:
    result = read_tool_response(encode_json({"columns": columns, "rows": [[1, 2]]}))
    outcome = run_data_test("select 1 from result where false", result=result, declared_columns=[])
    assert outcome.status == "fail"
    assert "id" in outcome.message.lower()


def test_a_test_reading_a_column_the_result_lacks_is_ungraded() -> None:
    outcome = run_data_test("select revenue from result", result=_result([{"x": 1}]), declared_columns=[])
    assert outcome.status == "error"
    assert "revenue" in outcome.message


# --- LLM judges ---


async def test_a_pass_verdict_passes(monkeypatch: pytest.MonkeyPatch) -> None:
    FakeJudge(monkeypatch, reply='{"verdict": "pass", "rationale": "States the scope."}')
    outcome = await run_judge(judge=_judge(), judge_input=_input())
    assert (outcome.status, outcome.message) == ("pass", "States the scope.")


async def test_a_fail_verdict_fails(monkeypatch: pytest.MonkeyPatch) -> None:
    FakeJudge(monkeypatch, reply='{"verdict": "fail", "rationale": "Scope is missing."}')
    outcome = await run_judge(judge=_judge(), judge_input=_input())
    assert (outcome.status, outcome.message) == ("fail", "Scope is missing.")


async def test_a_verdict_wrapped_in_text_is_read(monkeypatch: pytest.MonkeyPatch) -> None:
    FakeJudge(monkeypatch, reply='Having checked it: ```json\n{"verdict": "fail", "rationale": "No."}\n```')
    outcome = await run_judge(judge=_judge(), judge_input=_input())
    assert outcome.status == "fail"


async def test_the_judge_sees_the_rerun_rows_and_then_the_rubric(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = FakeJudge(monkeypatch)
    calls = [{"name": "mcp__slayer__query", "arguments": REVENUE_QUERY, "output": "[]"}]
    await run_judge(judge=_judge("Mentions the unit."), judge_input=_input(tool_calls=calls))
    assert len(fake.calls) == 1
    assert fake.calls[0]["model"] == JUDGE_MODEL
    assert fake.calls[0]["temperature"] == 0
    obj, after = _object_and_rubric(fake.user_text())
    assert obj["question"] == "What is the total revenue?"
    assert obj["answer"] == "35"
    assert obj["query"] == REVENUE_QUERY
    assert obj["result"]["rows"] == [{"revenue": 35.0}]
    assert obj["result"]["row_count"] == 1
    assert obj["result"]["truncated"] is False
    assert obj["tool_calls"][0]["name"] == "mcp__slayer__query"
    assert "Mentions the unit." in after


async def test_the_judge_is_told_how_to_reply(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = FakeJudge(monkeypatch)
    await run_judge(judge=_judge(), judge_input=_input())
    told = "\n".join(m["content"] for m in fake.calls[0]["messages"])
    assert '"verdict"' in told
    assert '"rationale"' in told


async def test_the_judge_sees_at_most_100_rows_and_32_kib_of_tool_calls(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = FakeJudge(monkeypatch)
    calls = [{"name": "mcp__slayer__inspect", "arguments": {}, "output": "x" * 100_000}]
    await run_judge(judge=_judge(), judge_input=_input(result=_result([{"id": i} for i in range(150)]),
                                                       tool_calls=calls))
    obj, _ = _object_and_rubric(fake.user_text())
    assert len(obj["result"]["rows"]) == 100
    assert obj["result"]["row_count"] == 150
    assert len(json.dumps(obj["tool_calls"])) <= 32 * 1024


async def test_a_judge_grades_a_trial_with_no_query(monkeypatch: pytest.MonkeyPatch) -> None:
    fake = FakeJudge(monkeypatch, reply='{"verdict": "pass", "rationale": "Says it cannot tell."}')
    outcome = await run_judge(judge=_judge(), judge_input=_input(query=None, result=None, answer="The data cannot say."))
    obj, _ = _object_and_rubric(fake.user_text())
    assert obj["query"] is None
    assert obj["result"] is None
    assert outcome.status == "pass"


async def test_a_failed_call_is_ungraded(monkeypatch: pytest.MonkeyPatch) -> None:
    FailingJudge(monkeypatch)
    outcome = await run_judge(judge=_judge(), judge_input=_input())
    assert outcome.status == "error"
    assert "judge model unavailable" in outcome.message


async def test_an_unreadable_verdict_is_ungraded(monkeypatch: pytest.MonkeyPatch) -> None:
    FakeJudge(monkeypatch, reply="Looks fine to me.")
    outcome = await run_judge(judge=_judge(), judge_input=_input())
    assert outcome.status == "error"
