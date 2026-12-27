"""One trial's agent session over the Agent Client Protocol, versions 1 and 2, and how it ends."""

from __future__ import annotations

import asyncio
import contextlib
import os
import shutil
import tempfile
from collections.abc import Collection, Sequence
from importlib.metadata import PackageNotFoundError, version
from typing import Any, TypeAlias

from acp import RequestError
from acp.connection import Connection
from pydantic import BaseModel, Field

from slayer.core.format import encode_json
from slayer.evals.declaration import AcpAgent, Case, ClaudeCodeAgent
from slayer.evals.grading import ToolCall
from slayer.evals.processes import end_tree
from slayer.evals.server import SERVER_NAME, is_slayer_tool

CLAUDE_ADAPTER = "claude-agent-acp"
CLAUDE_ADAPTER_PACKAGE = "@agentclientprotocol/claude-agent-acp@0.120.1"
COLUMNS_SENTENCE = "Your query must return these columns, named exactly so; it may return others:"
ANSWER_CONTRACT = (
    "You answer one question about data, using the SLayer tools. Nobody is there to answer questions from you, so "
    "decide for yourself. When you are done, end your reply with only this JSON object:\n"
    '{"answer": <your answer, in words>, "query": <the arguments of the one SLayer query tool call whose result '
    "supports the answer, or null>}\n"
    'The "query" value is the whole arguments object exactly as you passed it to the query tool, such as '
    '{"query": {...}} or {"sql": "..."}, not the query object inside it.'
)
_GRACE_SECONDS = 2.0
_START_SECONDS = 120.0
_POLL_SECONDS = 0.05
_STDERR_CHARS = 2000
_STREAM_LIMIT = 50 * 1024 * 1024
_STOPS = {
    "max_tokens": "the agent stopped at its output-token limit",
    "max_turn_requests": "the agent stopped at its limit of model requests",
    "refusal": "the agent refused to answer",
    "cancelled": "the agent cancelled its turn",
}

Agent: TypeAlias = ClaudeCodeAgent | AcpAgent


class Usage(BaseModel):
    input_tokens: int = 0
    cached_input_tokens: int = 0
    output_tokens: int = 0
    reasoning_output_tokens: int = 0


class SessionOutcome(BaseModel):
    """How a session ended: its final message, tool calls and usage; ``error`` or ``failure`` when not answered."""

    message: str = ""
    tool_calls: list[ToolCall] = Field(default_factory=list)
    usage: Usage = Field(default_factory=Usage)
    error: str | None = None
    failure: str | None = None


class _Refused(Exception):
    """The trial is an error before the prompt; its message is the reason."""


def launch_command(agent: Agent) -> list[str] | None:
    """The agent's process command, resolved on the path; ``None`` when it is not there."""
    if isinstance(agent, ClaudeCodeAgent):
        adapter = shutil.which(CLAUDE_ADAPTER)
        if adapter is not None:
            return [os.path.abspath(adapter)]
        npx = shutil.which("npx")
        return None if npx is None else [os.path.abspath(npx), "-y", CLAUDE_ADAPTER_PACKAGE]
    found = shutil.which(agent.command[0])
    return None if found is None else [os.path.abspath(found), *agent.command[1:]]


def case_prompt(case: Case) -> str:
    """The question, then the declared columns, one per line."""
    if not case.columns:
        return case.question
    lines = [f"- {c.name}: {c.description}" if c.description else f"- {c.name}" for c in case.columns]
    return "\n".join([case.question, "", COLUMNS_SENTENCE, *lines])


def system_text(agent: Agent) -> str:
    return f"{agent.instructions}\n\n{ANSWER_CONTRACT}" if agent.instructions else ANSWER_CONTRACT


def _client_version() -> str:
    try:
        return version("motley-slayer")
    except PackageNotFoundError:
        return "0"


def _explicit_name(call: dict[str, Any]) -> str | None:
    """The tool's name, as ACP's ``name`` or Claude Code's ``_meta.claudeCode.toolName`` gives it."""
    meta = call.get("_meta")
    claude = meta.get("claudeCode") if isinstance(meta, dict) else None
    for name in (call.get("name"), claude.get("toolName") if isinstance(claude, dict) else None):
        if isinstance(name, str) and name:
            return name
    return None


def _tool_name(call: dict[str, Any]) -> str | None:
    title = call.get("title")
    return _explicit_name(call) or (title if isinstance(title, str) and title else None)


def _output_text(value: Any) -> str:
    if isinstance(value, str):
        return value
    if isinstance(value, list) and all(isinstance(b, dict) and b.get("type") == "text" for b in value):
        return "".join(str(b.get("text", "")) for b in value)
    return encode_json(value)


def _option_values(option: dict[str, Any]) -> list[str]:
    values: list[str] = []
    for item in option.get("options") or []:
        if isinstance(item, dict) and isinstance(item.get("options"), list):
            values += [str(o.get("value")) for o in item["options"] if isinstance(o, dict)]
        elif isinstance(item, dict):
            values.append(str(item.get("value")))
    return values


class _Session:
    """The client side of one trial's ACP connection."""

    def __init__(self, *, agent: Agent, tools: Collection[str]) -> None:
        self.agent = agent
        self.tools = tools
        self.calls: dict[str, ToolCall] = {}
        self.text: list[str] = []
        self.idle: asyncio.Future[dict[str, Any]] = asyncio.get_running_loop().create_future()
        self.prompted = False  # an idle state ends the turn only after a busy state reported since the prompt
        self.busy = False
        self.over_budget = asyncio.Event()
        self.context_used = 0

    def allowed(self, name: str | None) -> bool:
        return name is not None and is_slayer_tool(name, tools=self.tools)

    async def handle(self, method: str, params: Any, is_notification: bool) -> Any:  # NOSONAR(S7503) — the ACP connection awaits its handler
        if method == "session/update" and isinstance(params, dict):
            update = params.get("update")
            if isinstance(update, dict):
                self._update(update)
            return None
        if method == "session/request_permission" and isinstance(params, dict):
            return self._permission(params)
        if is_notification:
            return None
        raise RequestError.method_not_found(method)

    def _update(self, update: dict[str, Any]) -> None:
        kind = update.get("sessionUpdate")
        if kind == "agent_message_chunk":
            content = update.get("content")
            if isinstance(content, dict) and content.get("type") == "text":
                self.text.append(str(content.get("text", "")))
        elif kind in ("tool_call", "tool_call_update"):
            self._tool_call(update)
        elif kind == "usage_update":
            used = update.get("used")
            if isinstance(used, int) and self.agent.max_tokens is not None and used > self.agent.max_tokens:
                self.context_used = used
                self.over_budget.set()
        elif kind == "state_update" and update.get("state") in ("running", "requires_action") and self.prompted:
            self.busy = True
        elif kind == "state_update" and update.get("state") == "idle" and self.busy and not self.idle.done():
            self.idle.set_result(update)

    def _tool_call(self, update: dict[str, Any]) -> None:
        call_id = str(update.get("toolCallId"))
        call = self.calls.get(call_id)
        if call is None:
            call = self.calls[call_id] = ToolCall(name="")
            self.text = []  # the final message is what follows the last tool call
        explicit = _explicit_name(update)
        if explicit is not None or not call.name:
            call.name = explicit or _tool_name(update) or call.name
        if update.get("rawInput") is not None:
            call.arguments = update["rawInput"]
        if update.get("rawOutput") is not None:
            call.output = _output_text(update["rawOutput"])
        elif isinstance(update.get("content"), list) and not call.output:
            texts = [c.get("content", {}).get("text", "") for c in update["content"] if isinstance(c, dict)]
            call.output = "".join(t for t in texts if isinstance(t, str))

    def _permission(self, params: dict[str, Any]) -> dict[str, Any]:
        subject = params.get("subject")
        call = params.get("toolCall") or (subject.get("toolCall") if isinstance(subject, dict) else None)
        name = _tool_name(call) if isinstance(call, dict) else None
        name = name or (params.get("title") if isinstance(params.get("title"), str) else None)
        kinds = ("allow_once", "allow_always") if self.allowed(name) else ("reject_once", "reject_always")
        options = [o for o in params.get("options") or [] if isinstance(o, dict)]
        chosen = next((o for k in kinds for o in options if o.get("kind") == k), None)
        if chosen is None:
            return {"outcome": {"outcome": "cancelled"}}
        return {"outcome": {"outcome": "selected", "optionId": chosen.get("optionId")}}

    def foreign_call(self) -> str | None:
        return next((c.name or "<unnamed>" for c in self.calls.values() if not self.allowed(c.name)), None)

    def outcome(self, **fields: Any) -> SessionOutcome:
        return SessionOutcome(message="".join(self.text), tool_calls=list(self.calls.values()), **fields)


def _usage(raw: Any) -> Usage:
    """ACP usage, whose ``inputTokens`` leaves out the cache, as all input tokens with the cache reads among them."""
    raw = raw if isinstance(raw, dict) else {}

    def tokens(key: str) -> int:
        value = raw.get(key)
        return value if isinstance(value, int) else 0

    cached = tokens("cachedReadTokens")
    return Usage(input_tokens=tokens("inputTokens") + cached + tokens("cachedWriteTokens"), cached_input_tokens=cached,
                 output_tokens=tokens("outputTokens"), reasoning_output_tokens=tokens("thoughtTokens"))


class _Trial:
    """One agent process and its session, from start to clean-up."""

    def __init__(self, *, agent: Agent, command: Sequence[str], server: Sequence[str], tools: Collection[str]) -> None:
        self.agent = agent
        self.command = list(command)
        self.server = list(server)
        self.session = _Session(agent=agent, tools=tools)
        self.stderr = ""
        self.process: asyncio.subprocess.Process | None = None
        self.conn: Connection | None = None
        self.version = 1
        self.session_id = ""
        self.system_prompt = False

    async def _read_stderr(self) -> None:
        assert self.process is not None and self.process.stderr is not None
        while chunk := await self.process.stderr.read(4096):
            self.stderr = (self.stderr + chunk.decode(errors="replace"))[-_STDERR_CHARS:]

    def _exited(self, *, when: str) -> str:
        code = self.process.returncode if self.process is not None else None
        tail = " ".join(self.stderr.split())
        return f"the agent process exited with status {code} {when}" + (f": {tail}" if tail else "")

    async def _request(self, method: str, params: dict[str, Any]) -> dict[str, Any]:
        assert self.conn is not None
        result = await self.conn.send_request(method, params)
        return result if isinstance(result, dict) else {}

    async def _start(self, *, cwd: str) -> None:
        info = {"name": "slayer-eval", "version": _client_version()}
        params: dict[str, Any] = {
            "protocolVersion": 1, "clientInfo": info, "info": info, "capabilities": {},
            "clientCapabilities": {"fs": {"readTextFile": False, "writeTextFile": False}, "terminal": False},
        }
        try:
            reply = await self._request("initialize", params)
        except RequestError:
            if isinstance(self.agent, ClaudeCodeAgent):
                raise
            reply = await self._request("initialize", {**params, "protocolVersion": 2})  # a version-2-only agent
        self.version = reply.get("protocolVersion", 0)
        allowed = (1,) if isinstance(self.agent, ClaudeCodeAgent) else (1, 2)
        if self.version not in allowed:
            raise _Refused(f"the agent speaks ACP version {self.version}; slayer eval speaks {allowed}")
        capabilities = reply.get("agentCapabilities") or {}
        session_caps = capabilities.get("sessionCapabilities") or {} if isinstance(capabilities, dict) else {}
        self.system_prompt = self.version == 1 and isinstance(session_caps, dict) and (
            session_caps.get("systemPrompt") is not None)
        created = await self._request("session/new", self._session_params(cwd=cwd))
        self.session_id = str(created.get("sessionId"))
        if isinstance(self.agent, AcpAgent):
            await self._configure(created.get("configOptions") or [])

    def _session_params(self, *, cwd: str) -> dict[str, Any]:
        server: dict[str, Any] = {
            "name": SERVER_NAME, "command": self.server[0], "args": self.server[1:],
            "env": [{"name": k, "value": v} for k, v in os.environ.items()],
        }
        if self.version == 2:
            return {"cwd": cwd, "mcpServers": [{**server, "type": "stdio"}]}
        params: dict[str, Any] = {"cwd": cwd, "mcpServers": [server]}
        if self.system_prompt:
            params["systemPrompt"] = {"mode": "append", "content": [{"type": "text", "text": system_text(self.agent)}]}
        if isinstance(self.agent, ClaudeCodeAgent):
            options: dict[str, Any] = {
                "tools": [], "settingSources": [], "settings": {"autoMemoryEnabled": False},
                "strictMcpConfig": True, "env": {"ENABLE_CLAUDEAI_MCP_SERVERS": "false"},
                "model": self.agent.ai_model.partition("/")[2],
            }
            if self.agent.reasoning_effort is not None:
                options["effort"] = self.agent.reasoning_effort
            params["_meta"] = {"claudeCode": {"options": options}}
        return params

    async def _configure(self, options: list[Any]) -> None:
        assert isinstance(self.agent, AcpAgent)
        id_key = "id" if self.version == 1 else "configId"
        wanted = (("ai_model", self.agent.ai_model, "model"),
                  ("reasoning_effort", self.agent.reasoning_effort, "thought_level"))
        for field, value, category in wanted:
            if value is None:
                continue
            option = next((o for o in options if isinstance(o, dict) and o.get("category") == category), None)
            offered = _option_values(option) if option is not None else []
            if value not in offered:
                listed = ", ".join(offered) if offered else f"no {category} option"
                raise _Refused(f"the agent does not offer {field} {value!r}; it offers {listed}")
            assert option is not None
            params: dict[str, Any] = {"sessionId": self.session_id, "configId": option.get(id_key), "value": value}
            if self.version == 2:
                params["type"] = "id"
            await self._request("session/set_config_option", params)

    async def _turn(self, text: str) -> tuple[str, Usage]:
        prompt = {"sessionId": self.session_id, "prompt": [{"type": "text", "text": text}]}
        if self.version == 1:
            reply = await self._request("session/prompt", prompt)
            return str(reply.get("stopReason")), _usage(reply.get("usage"))
        self.session.prompted = True
        await self._request("session/prompt", prompt)
        idle = await self.session.idle
        return str(idle.get("stopReason")), _usage(idle.get("usage"))

    async def _cancel(self) -> None:
        assert self.conn is not None
        with contextlib.suppress(Exception):
            await self.conn.send_notification("session/cancel", {"sessionId": self.session_id})

    async def run(self, prompt: str) -> SessionOutcome:
        """The session from start to answer; the processes end however it ends."""
        cwd = tempfile.mkdtemp(prefix="slayer-eval-")
        stderr: asyncio.Task[None] | None = None
        try:
            env = {**os.environ, **(self.agent.env if isinstance(self.agent, AcpAgent) else {})}
            try:
                self.process = await asyncio.create_subprocess_exec(
                    *self.command, stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE, env=env, cwd=cwd, limit=_STREAM_LIMIT, start_new_session=True)
            except OSError as exc:
                return self.session.outcome(error=f"the agent could not start: {exc}")
            assert self.process.stdin is not None and self.process.stdout is not None
            stderr = asyncio.ensure_future(self._read_stderr())
            self.conn = Connection(self.session.handle, self.process.stdin, self.process.stdout)
            return await self._drive(prompt=prompt, cwd=cwd, stderr=stderr)
        finally:
            await self._clean_up(stderr=stderr)
            shutil.rmtree(cwd, ignore_errors=True)

    async def _exit(self) -> int:
        """The agent's exit status, once it exits; unlike ``wait()``, not held back by a child keeping its pipes."""
        assert self.process is not None
        while (code := self.process.returncode) is None:
            await asyncio.sleep(_POLL_SECONDS)
        return code

    async def _drive(self, *, prompt: str, cwd: str, stderr: asyncio.Task[None]) -> SessionOutcome:
        assert self.process is not None
        exited = asyncio.ensure_future(self._exit())
        try:
            started = asyncio.ensure_future(self._start(cwd=cwd))
            done, _ = await asyncio.wait({started, exited}, timeout=_START_SECONDS, return_when=asyncio.FIRST_COMPLETED)
            if started not in done or started.exception() is not None:
                started.cancel()
                error = started.exception() if started in done else None
                if isinstance(error, _Refused):
                    return self.session.outcome(error=str(error))
                if exited in done or isinstance(error, ConnectionError):
                    await self._settle(stderr)
                    return self.session.outcome(error=self._exited(when="before the session started"))
                if error is not None:
                    return self.session.outcome(error=f"the agent could not start a session: {error}")
                return self.session.outcome(error="the agent did not start a session in time")
            return await self._answer(prompt=prompt, exited=exited, stderr=stderr)
        finally:
            exited.cancel()

    async def _answer(self, *, prompt: str, exited: asyncio.Future[int], stderr: asyncio.Task[None]) -> SessionOutcome:
        text = prompt if self.system_prompt else f"{system_text(self.agent)}\n\n{prompt}"
        turn = asyncio.ensure_future(self._turn(text))
        budget = asyncio.ensure_future(self.session.over_budget.wait())
        try:
            done, _ = await asyncio.wait({turn, exited, budget}, timeout=self.agent.timeout_seconds,
                                         return_when=asyncio.FIRST_COMPLETED)
            over = self.session.over_budget.is_set()
            if turn in done and turn.exception() is None and not over:
                stop, usage = turn.result()
                return self._ended(stop=stop, usage=usage)
            if (exited in done or turn in done) and not over:
                await self._settle(stderr)
                return self.session.outcome(error=self._exited(when="while working"))
            if turn not in done:
                await self._cancel()
                with contextlib.suppress(Exception):
                    await asyncio.wait_for(asyncio.shield(turn), timeout=_GRACE_SECONDS)
            if over:
                return self.session.outcome(failure=(
                    f"the agent's context reached {self.session.context_used} tokens, over its budget of "
                    f"{self.agent.max_tokens} tokens"))
            return self.session.outcome(failure=f"the agent did not answer in time ({self.agent.timeout})")
        finally:
            for task in (turn, budget):
                task.cancel()

    def _ended(self, *, stop: str, usage: Usage) -> SessionOutcome:
        foreign = self.session.foreign_call()
        if foreign is not None:
            return self.session.outcome(usage=usage, error=f"the agent called a tool outside SLayer: {foreign}")
        if stop in _STOPS:
            return self.session.outcome(usage=usage, failure=_STOPS[stop])
        if not "".join(self.session.text).strip():
            return self.session.outcome(usage=usage, failure="the agent ended its turn with no answer")
        total, budget = usage.input_tokens + usage.output_tokens, self.agent.max_tokens
        if budget is not None and total > budget:
            return self.session.outcome(usage=usage, failure=(
                f"the agent used {total} input and output tokens, over its budget of {budget} tokens"))
        return self.session.outcome(usage=usage)

    async def _settle(self, stderr: asyncio.Task[None]) -> None:
        """Let the error output of an exited agent arrive."""
        with contextlib.suppress(Exception):
            await asyncio.wait_for(asyncio.shield(stderr), timeout=_GRACE_SECONDS)
        if self.process is not None and self.process.returncode is None:
            with contextlib.suppress(Exception):
                await asyncio.wait_for(self.process.wait(), timeout=_GRACE_SECONDS)

    async def _clean_up(self, *, stderr: asyncio.Task[None] | None) -> None:
        if self.conn is not None:
            with contextlib.suppress(Exception):
                await asyncio.wait_for(self.conn.close(), timeout=_GRACE_SECONDS)
        if self.process is not None:
            if self.process.stdin is not None:
                with contextlib.suppress(Exception):
                    self.process.stdin.close()
            await end_tree(self.process, grace=_GRACE_SECONDS)
        if stderr is not None:
            stderr.cancel()


async def run_session(*, agent: Agent, command: Sequence[str], prompt: str, server: Sequence[str],
                      tools: Collection[str]) -> SessionOutcome:
    """Run ``agent`` (as ``command``) on ``prompt`` with the SLayer server ``server`` as its one MCP server."""
    return await _Trial(agent=agent, command=command, server=server, tools=tools).run(prompt)
