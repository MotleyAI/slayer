"""Grading a trial: the declared query re-run through the query tool, the columns check, data tests and judges."""

from __future__ import annotations

import asyncio
import datetime as dt
import decimal
import json
import os
import re
import tempfile
from collections.abc import AsyncGenerator, Sequence
from contextlib import AsyncExitStack, asynccontextmanager
from pathlib import Path
from typing import Any, Literal

import duckdb
import litellm
from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client
from mcp.types import CallToolResult
from pydantic import BaseModel
from sqlglot import exp

from slayer.core.format import encode_json
from slayer.evals.answer import last_object
from slayer.evals.declaration import LlmJudge
from slayer.evals.server import server_command
from slayer.evals.statuses import Status

JUDGE_ROWS = 100
JUDGE_TOOL_CALL_BYTES = 32 * 1024
_SERVER_START_SECONDS = 120
_FAILURE_ROWS = 10
_DATE_TIME = re.compile(r"^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}")
_IGNORED = ("format", "show_sql")
_JUDGE_SYSTEM = (
    "You grade an AI agent's work on a data question against a rubric. The user message is a JSON object holding "
    "the question, the agent's answer, its query, the query's result and its tool calls, then the rubric. "
    "Decide whether the work meets every part "
    "of the rubric, and judge it only against the rubric. Reply with only a JSON object: "
    '{"verdict": "pass" or "fail", "rationale": <one or two sentences>}.'
)


class ResultSet(BaseModel):
    """A query tool response's rows, as the tool encoded their values."""

    columns: list[str]
    rows: list[list[Any]]
    row_count: int
    truncated: bool = False

    def records(self, limit: int | None = None) -> list[dict[str, Any]]:
        """The rows as objects; a repeated column name gets the first free ``<name>_<n>``."""
        keys = _distinct_names(self.columns)
        return [dict(zip(keys, row)) for row in self.rows[:limit]]


def _distinct_names(columns: Sequence[str]) -> list[str]:
    taken, seen, out = set(columns), set(), []
    for name in columns:
        if name in seen:
            n = 1
            while f"{name}_{n}" in taken:
                n += 1
            name = f"{name}_{n}"
            taken.add(name)
        seen.add(name)
        out.append(name)
    return out


def read_tool_response(text: str) -> ResultSet:
    """The rows of the query tool's JSON response: a list, ``{"data": ...}`` or ``{"columns", "rows"}``; non-integer
    numbers are read as decimals, keeping their digits."""
    try:
        payload = json.loads(text, parse_float=decimal.Decimal)
    except ValueError as exc:
        raise ValueError(f"the query tool's response is not JSON: {text[:200]}") from exc
    warnings = payload.get("warnings", []) if isinstance(payload, dict) else []
    truncated = any(isinstance(w, dict) and w.get("kind") == "truncated" for w in warnings)
    if isinstance(payload, dict) and isinstance(payload.get("columns"), list) and isinstance(payload.get("rows"), list):
        columns, rows = [str(c) for c in payload["columns"]], [list(r) for r in payload["rows"]]
        return ResultSet(columns=columns, rows=rows, row_count=len(rows), truncated=truncated)
    data = payload.get("data") if isinstance(payload, dict) else payload
    if not isinstance(data, list) or not all(isinstance(r, dict) for r in data):
        raise ValueError(f"the query tool's response holds no rows: {text[:200]}")
    columns = list(dict.fromkeys(k for r in data for k in r))
    rows = [[r.get(c) for c in columns] for r in data]
    return ResultSet(columns=columns, rows=rows, row_count=len(rows), truncated=truncated)


class Rerun(BaseModel):
    """The declared query's result, or why the trial has none and the status that gives it (``error`` when the
    grader itself failed)."""

    result: ResultSet | None = None
    error: str | None = None
    reason: str | None = None
    status: Status = "fail"


class GraderUnavailable(Exception):
    """The grader's SLayer server did not start."""


class Grader:
    """A read-only SLayer MCP server the run's declared queries are re-run through."""

    def __init__(self, *, session: ClientSession, tools: Sequence[str]) -> None:
        self._session = session
        self.tools = list(tools)

    async def rerun(self, declared: dict[str, Any]) -> Rerun:
        """``declared`` run through the query tool, as JSON; ``format`` and ``show_sql`` are dropped."""
        args = {k: v for k, v in declared.items() if k not in _IGNORED}
        for flag in ("dry_run", "explain"):
            if args.get(flag) is True:
                return Rerun(reason=f"the declared query does not return rows: it sets {flag}")
        try:
            response = await self._session.call_tool("query", {**args, "format": "json"})
        except Exception as exc:  # noqa: BLE001  # a broken grader connection ends this trial, not the run
            message = " ".join(str(exc).split()) or type(exc).__name__
            return Rerun(error=message, reason=f"the grader could not re-run the declared query: {message}",
                         status="error")
        content = response.content if isinstance(response, CallToolResult) else []
        text = "".join(getattr(block, "text", "") for block in content)
        if not isinstance(response, CallToolResult) or response.is_error:
            return Rerun(error=text, reason=f"the declared query failed: {text}")
        try:
            return Rerun(result=read_tool_response(text))
        except ValueError as exc:
            return Rerun(error=str(exc), reason=f"the declared query failed: {exc}")


@asynccontextmanager
async def open_grader(*, storage: str) -> AsyncGenerator[Grader]:
    """A grader over ``storage``; raises :class:`GraderUnavailable` naming the server's error output, once the
    client has closed (raised inside it, the client's task group would wrap it)."""
    command = server_command(storage)
    params = StdioServerParameters(command=command[0], args=command[1:], env=dict(os.environ))
    errlog = await asyncio.to_thread(tempfile.TemporaryFile, mode="w+", encoding="utf-8")
    failure: str | None = None
    with errlog:
        async with AsyncExitStack() as stack:
            try:
                read, write = await stack.enter_async_context(stdio_client(params, errlog=errlog))
                session = await stack.enter_async_context(ClientSession(read, write))
                async with asyncio.timeout(_SERVER_START_SECONDS):
                    await session.initialize()
                    listed = await session.list_tools()
            except Exception as exc:  # noqa: BLE001  # NOSONAR(S5754) — any start failure is reported as one
                failure = _start_failure(errlog, exc)
            else:
                yield Grader(session=session, tools=[t.name for t in listed.tools])
    if failure is not None:
        raise GraderUnavailable(failure)


def _start_failure(errlog: Any, exc: BaseException) -> str:
    errlog.seek(0)
    tail = " ".join(errlog.read()[-2000:].split())
    return f"the store could not be served read-only: {tail or exc}"


def missing_columns(*, declared: Sequence[str], result: ResultSet) -> list[str]:
    """The ``declared`` names no result column matches, ignoring case; a result with no rows names no columns."""
    if not result.columns:
        return []
    present = {c.lower() for c in result.columns}
    return [name for name in declared if name.lower() not in present]


class AssertionOutcome(BaseModel):
    status: Status
    message: str


def _date_time_type(values: list[Any]) -> Literal["TIMESTAMP", "TIMESTAMPTZ"] | None:
    """``TIMESTAMP`` / ``TIMESTAMPTZ`` when every non-null value is ISO 8601 date-time text, without / with offsets."""
    present = [v for v in values if v is not None]
    if not present or not all(isinstance(v, str) and _DATE_TIME.match(v) for v in present):
        return None
    try:
        zoned = [dt.datetime.fromisoformat(v).tzinfo is not None for v in present]
    except ValueError:
        return None
    if all(zoned):
        return "TIMESTAMPTZ"
    return None if any(zoned) else "TIMESTAMP"


def _load(con: duckdb.DuckDBPyConnection, *, result: ResultSet, declared_columns: Sequence[str]) -> None:
    """``result`` as the table ``result``: types inferred from the JSON values, ISO date-time text as timestamps."""
    if not result.rows:
        names = list(declared_columns) or ["no_column"]
        create = exp.Create(kind="TABLE", this=exp.Schema(this=exp.to_table("result"), expressions=[
            exp.ColumnDef(this=exp.to_identifier(name, quoted=True), kind=exp.DataType.build("VARCHAR"))
            for name in names
        ]))
        con.execute(create.sql(dialect="duckdb"))
        return
    with tempfile.TemporaryDirectory() as tmp:
        path = str(Path(tmp) / "result.json")
        Path(path).write_text(encode_json(result.records()), encoding="utf-8")
        inferred = con.read_json(path, format="array", sample_size=-1)
        types = {name: str(kind) for name, kind in zip(inferred.columns, inferred.types)}
        for i, name in enumerate(result.columns):
            stamp = _date_time_type([row[i] for row in result.rows])
            if stamp is not None:
                types[name] = stamp
        con.read_json(path, format="array", columns=types).create("result")


def _repeated_column(columns: Sequence[str]) -> str | None:
    seen: set[str] = set()
    for name in columns:
        if name.lower() in seen:
            return name
        seen.add(name.lower())
    return None


def run_data_test(sql: str, *, result: ResultSet | None, declared_columns: Sequence[str]) -> AssertionOutcome:
    """``sql`` over ``result``: passes on no row, fails on any, ungraded when DuckDB rejects it."""
    if result is None:
        return AssertionOutcome(status="fail", message="the agent gave no query, so there is no result to test")
    repeated = _repeated_column(result.columns)
    if repeated is not None:
        return AssertionOutcome(status="fail", message=f"the result repeats the column name {repeated!r}, "
                                                       "so a data test cannot name it")
    with duckdb.connect(":memory:") as con:
        _load(con, result=result, declared_columns=declared_columns)
        try:
            rows = con.execute(sql).fetchall()
        except duckdb.Error as exc:
            return AssertionOutcome(status="error", message=" ".join(str(exc).split()))
    if not rows:
        return AssertionOutcome(status="pass", message="returned no row")
    first = [list(r) for r in rows[:_FAILURE_ROWS]]
    noun = "row" if len(rows) == 1 else "rows"
    return AssertionOutcome(status="fail", message=f"returned {len(rows)} {noun}; the first: {encode_json(first)}")


class ToolCall(BaseModel):
    """One tool call the agent reported."""

    name: str
    arguments: Any = None
    output: str = ""


class JudgeInput(BaseModel):
    """What a judge sees of a trial."""

    question: str
    answer: str
    query: dict[str, Any] | None
    result: ResultSet | None
    tool_calls: list[ToolCall]


def _size(calls: list[dict[str, Any]]) -> int:
    return len(json.dumps(calls))


def _cut_tool_calls(calls: Sequence[ToolCall]) -> list[dict[str, Any]]:
    """``calls`` with their outputs cut evenly, then the latest dropped, to fit the judge's budget."""
    plain = [c.model_dump(mode="json") for c in calls]

    def capped(limit: int) -> list[dict[str, Any]]:
        return [{**c, "output": c["output"][:limit]} for c in plain]

    if _size(plain) <= JUDGE_TOOL_CALL_BYTES:
        return plain
    low, high = 0, max(len(c["output"]) for c in plain)
    while low < high:
        middle = (low + high + 1) // 2
        low, high = (middle, high) if _size(capped(middle)) <= JUDGE_TOOL_CALL_BYTES else (low, middle - 1)
    out = capped(low)
    while out and _size(out) > JUDGE_TOOL_CALL_BYTES:
        out.pop()
    return out


def _judge_text(judge_input: JudgeInput, *, rubric: str) -> str:
    result = judge_input.result
    work = {
        "question": judge_input.question,
        "answer": judge_input.answer,
        "query": judge_input.query,
        "result": None if result is None else {
            "row_count": result.row_count, "truncated": result.truncated, "rows": result.records(JUDGE_ROWS)},
        "tool_calls": _cut_tool_calls(judge_input.tool_calls),
    }
    return f"{encode_json(work)}\n\nThe rubric:\n{rubric}"


def _is_verdict(value: dict[str, Any]) -> bool:
    return value.get("verdict") in ("pass", "fail")


async def run_judge(*, judge: LlmJudge, judge_input: JudgeInput) -> AssertionOutcome:
    """One call to the judge's model; ungraded when the call fails or the reply has no verdict."""
    messages = [{"role": "system", "content": _JUDGE_SYSTEM},
                {"role": "user", "content": _judge_text(judge_input, rubric=judge.rubric)}]
    try:
        response = await litellm.acompletion(model=judge.model, messages=messages, temperature=0, drop_params=True)
    except Exception as exc:  # noqa: BLE001  # NOSONAR(S5754) — a failed judge call leaves the assertion ungraded
        return AssertionOutcome(status="error", message=f"the judge call failed: {exc}")
    message = getattr(response.choices[0], "message", None) if isinstance(response, litellm.ModelResponse) else None
    text = str(getattr(message, "content", None) or "")
    verdict = last_object(text, accept=_is_verdict)
    if verdict is None:
        return AssertionOutcome(status="error", message=f"the judge gave no readable verdict: {text[:300]}")
    return AssertionOutcome(status=verdict["verdict"], message=str(verdict.get("rationale", "")))
