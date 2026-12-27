"""``slayer eval``: check everything, then run every trial, grade it, write it, and report each eval."""

from __future__ import annotations

import asyncio
import datetime as dt
import time
import uuid
from collections.abc import Sequence
from contextlib import AsyncExitStack
from pathlib import Path
from typing import Any

import litellm
from pydantic import BaseModel

from slayer.evals.agents import CLAUDE_ADAPTER, SessionOutcome, case_prompt, launch_command, run_session
from slayer.evals.answer import parse_answer
from slayer.evals.declaration import (
    AcpAgent,
    Case,
    DataTest,
    Declaration,
    DeclarationProblems,
    Eval,
    LlmJudge,
    Problem,
    load_declaration,
)
from slayer.evals.grading import (
    AssertionOutcome,
    Grader,
    GraderUnavailable,
    JudgeInput,
    ResultSet,
    missing_columns,
    open_grader,
    run_data_test,
    run_judge,
)
from slayer.evals.records import (
    SAMPLE_ROWS,
    DataTestResult,
    JudgeResult,
    TrialRecord,
    TrialWriter,
    recorded_calls,
)
from slayer.evals.selection import PlannedTrial, select_trials
from slayer.evals.server import server_command
from slayer.evals.statuses import Status, case_status, eval_status, trial_status

_SHOWN_RESULTS = 5


class _Graded(BaseModel):
    status: Status
    reason: str | None = None
    result: ResultSet | None = None
    result_error: str | None = None
    assertions: list[DataTestResult | JudgeResult] = []


def _command_problems(declaration: Declaration, planned: Sequence[PlannedTrial]) -> tuple[
        dict[str, list[str]], list[Problem]]:
    """Each selected agent's launch command, and a problem per agent whose command is not on this machine."""
    commands: dict[str, list[str]] = {}
    problems: list[Problem] = []
    for name in dict.fromkeys(t.agent_name for t in planned):
        agent = declaration.agent(name)
        command = launch_command(agent)
        if command is not None:
            commands[name] = command
            continue
        wanted = agent.command[0] if isinstance(agent, AcpAgent) else f"{CLAUDE_ADAPTER} (or npx)"
        problems.append(Problem(message=f"its command {wanted!r} is not an executable on this machine",
                                where=[f"agent {name!r}"]))
    return commands, problems


def _credential_problems(declaration: Declaration, planned: Sequence[PlannedTrial]) -> list[Problem]:
    """A problem per judge of a selected case whose provider has no credentials in the environment."""
    selected = {(t.eval_name, t.case_name) for t in planned}
    problems: list[Problem] = []
    for evaluation in declaration.evals:
        judges = [(case, a) for case in evaluation.cases if (evaluation.name, case.name) in selected
                  for a in case.assertions if isinstance(a, LlmJudge)]
        for case, judge in judges:
            found = litellm.validate_environment(model=judge.model)
            if found.get("keys_in_environment", False):
                continue
            keys = ", ".join(found.get("missing_keys") or []) or "its API key"
            problems.append(Problem(
                message=f"no credentials for the provider {judge.model.partition('/')[0]!r}: set {keys}",
                file=evaluation.file,
                where=[f"eval {evaluation.name!r}", f"case {case.name!r}", f"assertion {judge.name!r}"]))
    return problems


async def _assert(case: Case, *, answer: str, query: dict[str, Any] | None, result: ResultSet | None,
                  outcome: SessionOutcome) -> list[DataTestResult | JudgeResult]:
    declared = [c.name for c in case.columns]
    graded: list[DataTestResult | JudgeResult] = []
    for assertion in case.assertions:
        if isinstance(assertion, DataTest):
            done: AssertionOutcome = await asyncio.to_thread(run_data_test, assertion.sql, result=result,
                                                             declared_columns=declared)
            graded.append(DataTestResult(name=assertion.name, status=done.status, message=done.message,
                                         sql=assertion.sql))
        else:
            judge_input = JudgeInput(question=case.question, answer=answer, query=query, result=result,
                                     tool_calls=outcome.tool_calls)
            done = await run_judge(judge=assertion, judge_input=judge_input)
            graded.append(JudgeResult(name=assertion.name, status=done.status, message=done.message,
                                      rubric=assertion.rubric))
    return graded


async def _grade(case: Case, *, outcome: SessionOutcome, grader: Grader) -> tuple[_Graded, str | None,
                                                                                 dict[str, Any] | None]:
    """The trial's grade, answer and declared query."""
    if outcome.error is not None:
        return _Graded(status="error", reason=outcome.error), outcome.message or None, None
    parsed = parse_answer(outcome.message)
    if outcome.failure is not None:
        return _Graded(status="fail", reason=outcome.failure), parsed.answer or None, parsed.query
    if not parsed.found:
        return _Graded(status="fail", reason="the agent did not end with the answer object"), parsed.answer, None
    result = None
    if parsed.query is not None:
        rerun = await grader.rerun(parsed.query)
        if rerun.reason is not None:
            graded = _Graded(status=rerun.status, reason=rerun.reason, result_error=rerun.error)
            return graded, parsed.answer, parsed.query
        result = rerun.result
        missing = missing_columns(declared=[c.name for c in case.columns], result=result) if result else []
        if missing:
            reason = f"the result lacks the declared columns {', '.join(map(repr, missing))}"
            return _Graded(status="fail", reason=reason, result=result), parsed.answer, parsed.query
    assertions = await _assert(case, answer=parsed.answer, query=parsed.query, result=result, outcome=outcome)
    status = trial_status([a.status for a in assertions])
    reason = next((f"{a.name}: {a.message}" for a in assertions if a.status == status), None)
    graded = _Graded(status=status, reason=None if status == "pass" else reason, result=result, assertions=assertions)
    return graded, parsed.answer, parsed.query


class _Progress:
    """Trial results per eval, and each eval's line once its last trial is in."""

    def __init__(self, declaration: Declaration, planned: Sequence[PlannedTrial]) -> None:
        self.evals = {e.name: e for e in declaration.evals}
        self.left: dict[str, int] = {}
        for trial in planned:
            self.left[trial.eval_name] = self.left.get(trial.eval_name, 0) + 1
        self.results: dict[tuple[str, str, str], dict[int, tuple[Status, str | None]]] = {}
        self.statuses: dict[str, Status] = {}

    def add(self, trial: PlannedTrial, *, status: Status, reason: str | None) -> None:
        key = (trial.eval_name, trial.case_name, trial.agent_name)
        self.results.setdefault(key, {})[trial.trial_index] = (status, reason)
        self.left[trial.eval_name] -= 1
        if self.left[trial.eval_name] == 0:
            print(self._line(self.evals[trial.eval_name]), flush=True)

    def _line(self, evaluation: Eval) -> str:
        cases = {c.name: c for c in evaluation.cases}
        rows = []
        for (eval_name, case_name, agent_name), trials in self.results.items():
            if eval_name != evaluation.name:
                continue
            ordered = [trials[i] for i in sorted(trials)]
            minimum = cases[case_name].min_pass_count
            status = case_status([s for s, _ in ordered], min_pass_count=minimum)
            reason = next((r for s, r in ordered if s != "pass" and r), None)
            rows.append((f"{eval_name}.{case_name}.{agent_name}", status, ordered, minimum, reason))
        status = eval_status([r[1] for r in rows])
        self.statuses[evaluation.name] = status
        if status == "pass":
            return f"{evaluation.name}: passed, {len(rows)} case results"
        shown = [
            f"{name}: {sum(s == 'pass' for s, _ in ordered)} of {len(ordered)} trials passed, min {minimum}"
            + (f" ({' '.join(reason.split())})" if reason else "")
            for name, case_result, ordered, minimum, reason in rows if case_result != "pass"
        ]
        more = f"; and {len(shown) - _SHOWN_RESULTS} more" if len(shown) > _SHOWN_RESULTS else ""
        verdict = "failed" if status == "fail" else "could not be graded"
        return f"{evaluation.name}: {verdict}; " + "; ".join(shown[:_SHOWN_RESULTS]) + more

    def summary(self, output: Path) -> str:
        counts = [sum(s == wanted for s in self.statuses.values()) for wanted in ("pass", "fail", "error")]
        return (f"{len(self.statuses)} run, {counts[0]} passed, {counts[1]} failed, {counts[2]} not graded; "
                f"trials written to {output}")


async def _trial(trial: PlannedTrial, *, declaration: Declaration, command: list[str], grader: Grader,
                 storage: str, run_id: str) -> TrialRecord:
    agent = declaration.agent(trial.agent_name)
    evaluation = next(e for e in declaration.evals if e.name == trial.eval_name)
    case = next(c for c in evaluation.cases if c.name == trial.case_name)
    started, clock = dt.datetime.now(dt.UTC), time.monotonic()
    outcome = await run_session(agent=agent, command=command, prompt=case_prompt(case),
                                server=server_command(storage), tools=grader.tools)
    graded, answer, query = await _grade(case, outcome=outcome, grader=grader)
    result, usage = graded.result, outcome.usage
    return TrialRecord(
        run_id=run_id, started_at=started.isoformat(), eval_name=trial.eval_name, case_name=trial.case_name,
        agent_name=agent.name, agent_type=agent.type, ai_model=agent.ai_model, isolation=agent.isolation,
        trial_index=trial.trial_index, status=graded.status, reason=graded.reason,
        min_pass_count=case.min_pass_count, question=case.question, answer=answer, query=query,
        result_row_count=None if result is None else result.row_count,
        result_sample=[] if result is None else result.records(SAMPLE_ROWS),
        result_truncated=result is not None and result.truncated, result_error=graded.result_error,
        assertions=graded.assertions, tool_calls=recorded_calls(outcome.tool_calls),
        input_tokens=usage.input_tokens, cached_input_tokens=usage.cached_input_tokens,
        output_tokens=usage.output_tokens, reasoning_output_tokens=usage.reasoning_output_tokens,
        duration_ms=int((time.monotonic() - clock) * 1000),
    )


async def run_evals(*, files: Sequence[Path], storage: str, selectors: Sequence[str] | None,
                    agents: Sequence[str] | None, concurrency: int, output: Path) -> int:
    """Run the selected trials; the exit status. Raises :class:`DeclarationProblems` before any agent starts."""
    declaration = load_declaration(files)
    planned = select_trials(declaration, selectors=selectors, agents=agents)
    commands, problems = _command_problems(declaration, planned)
    problems += _credential_problems(declaration, planned)
    stack = AsyncExitStack()
    grader: Grader | None = None
    try:
        grader = await stack.enter_async_context(open_grader(storage=storage))
    except GraderUnavailable as exc:
        problems.append(Problem(message=str(exc)))
    if problems or grader is None:
        await stack.aclose()  # raised inside the open grader, they would come wrapped by its task group
        raise DeclarationProblems(problems)
    async with stack:
        return await _run_trials(declaration, planned, commands=commands, grader=grader, storage=storage,
                                 concurrency=concurrency, output=output)


async def _run_trials(declaration: Declaration, planned: Sequence[PlannedTrial], *, commands: dict[str, list[str]],
                      grader: Grader, storage: str, concurrency: int, output: Path) -> int:
    progress = _Progress(declaration, planned)
    writer = TrialWriter(output)
    slots = asyncio.Semaphore(concurrency)
    run_id = uuid.uuid4().hex

    async def run_one(trial: PlannedTrial) -> None:
        async with slots:
            record = await _trial(trial, declaration=declaration, command=commands[trial.agent_name],
                                  grader=grader, storage=storage, run_id=run_id)
        writer.write(record)
        progress.add(trial, status=record.status, reason=record.reason)

    try:
        async with asyncio.TaskGroup() as group:  # one trial raising cancels the rest before the writer closes
            for trial in planned:
                group.create_task(run_one(trial))
    finally:
        writer.close()
    print(progress.summary(output), flush=True)
    return 0 if all(s == "pass" for s in progress.statuses.values()) else 1
