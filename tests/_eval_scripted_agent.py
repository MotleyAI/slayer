"""A scripted ACP agent for the ``slayer eval`` tests, run as ``python tests/_eval_scripted_agent.py``.

``EVAL_AGENT_SCRIPT`` names a JSON script; ``EVAL_AGENT_LOG`` a file it appends one JSON event per line to. Script keys:
``protocols`` (``[1, 2]``), ``system_prompt_capability`` (``true``), ``config_options`` (``[{"id", "category",
"values"}]``), ``exit_at`` (``"initialize"``), ``start_delay`` (seconds before ``initialize`` replies),
``idle_before_prompt`` (a version-2 idle state snapshot after ``session/new``), ``ignore_cancel``, ``ignore_sigterm``,
``stop_reason`` (``end_turn``),
``usage`` (``{"input", "output", "cached", "thought"}``) and ``turns``: a list of step lists, the n-th prompt any
process of this script gets taking ``turns[n % len(turns)]``. Steps: ``{"say": text}``, ``{"call": tool,
"arguments"}``, ``{"report": name, "arguments", "output", "slayer": bool}``, ``{"permission": name, "slayer": bool}``,
``{"context": tokens}``, ``{"sleep": seconds}``, ``{"list_tools": true}``, ``{"log_env": [names]}``,
``{"spawn_child": true}``, ``{"crash": text}``.
"""

from __future__ import annotations

import asyncio
import fcntl
import json
import os
import signal
import subprocess
import sys
import time
import uuid
from contextlib import AsyncExitStack
from pathlib import Path
from typing import Any

from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client
from pydantic import BaseModel, ConfigDict

from acp import schema as v1
from acp.experimental import AgentProtocolRouter
from acp.experimental.v2 import schema as v2

SCRIPT: dict[str, Any] = json.loads(Path(os.environ["EVAL_AGENT_SCRIPT"]).read_text())
LOG = Path(os.environ["EVAL_AGENT_LOG"])
COUNTER = Path(os.environ["EVAL_AGENT_SCRIPT"] + ".counter")


def _plain(value: Any) -> Any:
    if isinstance(value, BaseModel):
        return value.model_dump(mode="json", by_alias=True, exclude_none=True)
    if isinstance(value, (list, tuple)):
        return [_plain(v) for v in value]
    if isinstance(value, dict):
        return {k: _plain(v) for k, v in value.items()}
    return value


def log(event: str, **fields: Any) -> None:
    line = json.dumps({"event": event, "pid": os.getpid(), "time": time.time(), **_plain(fields)}) + "\n"
    with LOG.open("a", encoding="utf-8") as f:
        fcntl.flock(f, fcntl.LOCK_EX)
        f.write(line)


def next_turn() -> list[dict[str, Any]]:
    with COUNTER.open("a+", encoding="utf-8") as f:
        fcntl.flock(f, fcntl.LOCK_EX)
        f.seek(0)
        n = int(f.read() or 0)
        f.seek(0)
        f.truncate()
        f.write(str(n + 1))
    turns = SCRIPT.get("turns") or [[]]
    return turns[n % len(turns)]


def _children() -> list[int]:
    me = os.getpid()
    out = []
    for entry in Path("/proc").iterdir():
        if entry.name.isdigit():
            try:
                fields = (entry / "stat").read_text().rsplit(")", 1)[1].split()
            except OSError:
                continue
            if int(fields[1]) == me:
                out.append(int(entry.name))
    return out


class _PromptResponse(v1.PromptResponse):
    """A v1 prompt reply that keeps ``usage`` on the wire: ACP marks it unstable, and SDK 1.2 dropped it from the model
    while the Claude adapter still sends it."""

    model_config = ConfigDict(extra="allow")


def _options(version: int, chosen: dict[str, str]) -> list[Any]:
    out = []
    for option in SCRIPT.get("config_options", []):
        body = {
            "name": option["id"], "category": option["category"], "type": "select",
            "currentValue": chosen.get(option["id"], option["values"][0]),
            "options": [{"value": v, "name": v} for v in option["values"]],
        }
        if version == 1:
            out.append(v1.SessionConfigOptionSelect.model_validate({**body, "id": option["id"]}))
        else:
            out.append(v2.SelectSessionConfigOption.model_validate({**body, "configId": option["id"]}))
    return out


class Turn:
    """One prompt's steps, run against the session's SLayer server."""

    def __init__(self, agent: "Scripted", session_id: str) -> None:
        self.agent = agent
        self.session_id = session_id
        self.text: list[str] = []

    async def run(self, steps: list[dict[str, Any]]) -> None:
        async with AsyncExitStack() as stack:
            session: ClientSession | None = None
            for step in steps:
                if "call" in step or "list_tools" in step:
                    if session is None:
                        session = await self._connect(stack)
                    if "list_tools" in step:
                        tools = await session.list_tools()
                        log("tools", names=sorted(t.name for t in tools.tools))
                    else:
                        await self._call(session, step)
                elif "say" in step:
                    self.text.append(step["say"])
                    await self.agent.say(self.session_id, step["say"])
                elif "report" in step:
                    name = self.agent.slayer_name(step["report"]) if step.get("slayer") else step["report"]
                    await self.agent.tool_call(self.session_id, name=name, arguments=step.get("arguments"),
                                               output=step.get("output", ""))
                elif "permission" in step:
                    name = self.agent.slayer_name(step["permission"]) if step.get("slayer") else step["permission"]
                    outcome = await self.agent.permission(self.session_id, name=name)
                    log("permission", name=name, outcome=outcome)
                elif "context" in step:
                    await self.agent.context(self.session_id, used=step["context"])
                elif "sleep" in step:
                    await asyncio.sleep(step["sleep"])
                elif "log_env" in step:
                    log("env", values={k: os.environ.get(k) for k in step["log_env"]})
                elif "spawn_child" in step:
                    child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(600)"])
                    log("child", child=child.pid)
                elif "crash" in step:
                    sys.stderr.write(step["crash"] + "\n")
                    sys.stderr.flush()
                    os._exit(3)

    async def _connect(self, stack: AsyncExitStack) -> ClientSession:
        server = self.agent.server
        assert server is not None, "the session named no MCP server"
        env = {**os.environ, **{e["name"]: e["value"] for e in server.get("env") or []}}
        params = StdioServerParameters(command=server["command"], args=server.get("args") or [], env=env)
        read, write = await stack.enter_async_context(stdio_client(params))
        session = await stack.enter_async_context(ClientSession(read, write))
        await session.initialize()
        log("server", children=_children())
        return session

    async def _call(self, session: ClientSession, step: dict[str, Any]) -> None:
        result = await session.call_tool(step["call"], step.get("arguments") or {})
        output = "".join(getattr(block, "text", "") for block in result.content)
        await self.agent.tool_call(self.session_id, name=self.agent.slayer_name(step["call"]),
                                   arguments=step.get("arguments"), output=output)


class Scripted:
    """The behaviour both protocol versions share."""

    version = 1

    def __init__(self, conn: Any) -> None:
        self.conn = conn
        self.server: dict[str, Any] | None = None
        self.chosen: dict[str, str] = {}
        self.task: asyncio.Task[None] | None = None
        self.turn: Turn | None = None

    def slayer_name(self, tool: str) -> str:
        return f"mcp__{(self.server or {}).get('name', 'slayer')}__{tool}"

    async def say(self, session_id: str, text: str) -> None:
        raise NotImplementedError

    async def tool_call(self, session_id: str, *, name: str, arguments: Any, output: str) -> None:
        raise NotImplementedError

    async def permission(self, session_id: str, *, name: str) -> str:
        raise NotImplementedError

    async def context(self, session_id: str, *, used: int) -> None:
        raise NotImplementedError

    def _new_session(self, *, cwd: str, mcp_servers: list[Any] | None, **fields: Any) -> str:
        servers = [_plain(s) for s in mcp_servers or []]
        self.server = servers[0] if servers else None
        # The SDK hands the request's ``_meta`` entries over as keyword arguments; log them as ``field_meta``.
        request = v1.NewSessionRequest if self.version == 1 else v2.NewSessionRequest
        meta = {k: fields.pop(k) for k in list(fields) if k not in request.model_fields}
        if meta:
            fields["field_meta"] = meta
        log("new_session", version=self.version, cwd=cwd, cwd_entries=sorted(os.listdir(cwd)), mcp_servers=servers,
            **fields)
        return uuid.uuid4().hex

    def _set(self, config_id: str, value: Any) -> None:
        log("set_config_option", config_id=config_id, value=value)
        self.chosen[config_id] = value

    async def _run_turn(self, session_id: str, text: str) -> tuple[str, Turn]:
        log("prompt", text=text)
        log("turn_start")
        turn = Turn(self, session_id)
        self.turn = turn
        self.task = asyncio.ensure_future(turn.run(next_turn()))
        try:
            await asyncio.shield(self.task) if SCRIPT.get("ignore_cancel") else await self.task
        except asyncio.CancelledError:
            log("cancelled")
            return "cancelled", turn
        finally:
            log("turn_end")
        return SCRIPT.get("stop_reason", "end_turn"), turn

    def _cancel(self) -> None:
        log("cancel_received")
        if self.task is not None and not SCRIPT.get("ignore_cancel"):
            self.task.cancel()

    @staticmethod
    def _usage() -> dict[str, int]:
        usage = SCRIPT.get("usage", {})
        tokens = {
            "inputTokens": usage.get("input", 0), "outputTokens": usage.get("output", 0),
            "cachedReadTokens": usage.get("cached", 0), "thoughtTokens": usage.get("thought", 0),
        }
        return {**tokens, "totalTokens": tokens["inputTokens"] + tokens["outputTokens"] + tokens["cachedReadTokens"]}


class ScriptedV1(Scripted):
    version = 1

    async def initialize(self, protocol_version: int, **fields: Any) -> v1.InitializeResponse:
        log("initialize", version=1, protocol_version=protocol_version, **fields)
        await asyncio.sleep(SCRIPT.get("start_delay", 0))
        if SCRIPT.get("exit_at") == "initialize":
            sys.stderr.write("startup failed\n")
            sys.stderr.flush()
            os._exit(2)
        session = {"systemPrompt": {}} if SCRIPT.get("system_prompt_capability", True) else {}
        return v1.InitializeResponse.model_validate({
            "protocolVersion": 1, "agentInfo": {"name": "scripted", "version": "1.0.0"},
            "agentCapabilities": {"sessionCapabilities": session},
        })

    async def new_session(self, cwd: str, mcp_servers: list[Any] | None = None, **fields: Any) -> v1.NewSessionResponse:
        session_id = self._new_session(cwd=cwd, mcp_servers=mcp_servers, **fields)
        return v1.NewSessionResponse(session_id=session_id, config_options=_options(1, self.chosen) or None)

    async def set_config_option(self, config_id: str, session_id: str, value: Any, **_: Any) -> Any:
        self._set(config_id, value)
        return v1.SetSessionConfigOptionResponse(config_options=_options(1, self.chosen))

    async def prompt(self, session_id: str, prompt: list[Any], **_: Any) -> v1.PromptResponse:
        text = "".join(getattr(block, "text", "") for block in prompt)
        stop, _turn = await self._run_turn(session_id, text)
        return _PromptResponse.model_validate({"stopReason": stop, "usage": self._usage()})

    async def cancel(self, session_id: str, **_: Any) -> None:
        self._cancel()

    async def say(self, session_id: str, text: str) -> None:
        await self.conn.session_update(session_id=session_id, update=v1.AgentMessageChunk.model_validate(
            {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": text}}))

    async def tool_call(self, session_id: str, *, name: str, arguments: Any, output: str) -> None:
        call_id = uuid.uuid4().hex
        await self.conn.session_update(session_id=session_id, update=v1.ToolCallStart.model_validate({
            "sessionUpdate": "tool_call", "toolCallId": call_id, "title": name, "name": name, "kind": "other",
            "status": "in_progress", "rawInput": arguments,
        }))
        await self.conn.session_update(session_id=session_id, update=v1.ToolCallProgress.model_validate({
            "sessionUpdate": "tool_call_update", "toolCallId": call_id, "status": "completed", "rawOutput": output,
        }))

    async def permission(self, session_id: str, *, name: str) -> str:
        response = await self.conn.request_permission(
            session_id=session_id,
            tool_call=v1.ToolCallUpdate.model_validate(
                {"toolCallId": uuid.uuid4().hex, "title": name, "name": name, "kind": "other"}),
            options=[v1.PermissionOption.model_validate({"optionId": "allow", "name": "Allow", "kind": "allow_once"}),
                     v1.PermissionOption.model_validate({"optionId": "reject", "name": "Reject", "kind": "reject_once"})],
        )
        outcome = response.outcome
        return getattr(outcome, "option_id", None) or "cancelled"

    async def context(self, session_id: str, *, used: int) -> None:
        await self.conn.session_update(session_id=session_id, update=v1.UsageUpdate.model_validate(
            {"sessionUpdate": "usage_update", "used": used, "size": max(used * 2, 200000)}))


class ScriptedV2(Scripted):
    version = 2

    async def initialize(self, protocol_version: int, info: Any = None, **fields: Any) -> v2.InitializeResponse:
        log("initialize", version=2, protocol_version=protocol_version, info=info, **fields)
        await asyncio.sleep(SCRIPT.get("start_delay", 0))
        if SCRIPT.get("exit_at") == "initialize":
            sys.stderr.write("startup failed\n")
            sys.stderr.flush()
            os._exit(2)
        return v2.InitializeResponse.model_validate({
            "protocolVersion": 2, "info": {"name": "scripted", "version": "1.0.0"}, "capabilities": {"session": {}},
        })

    async def new_session(self, cwd: str, mcp_servers: list[Any] | None = None, **fields: Any) -> v2.NewSessionResponse:
        session_id = self._new_session(cwd=cwd, mcp_servers=mcp_servers, **fields)
        if SCRIPT.get("idle_before_prompt"):
            asyncio.ensure_future(self.conn.session_update(
                session_id=session_id, update=v2.IdleSessionStateUpdate.model_validate(
                    {"sessionUpdate": "state_update", "state": "idle", "stopReason": "end_turn"})))
        return v2.NewSessionResponse(session_id=session_id, config_options=_options(2, self.chosen) or None)

    async def set_config_option(self, config_id: str, session_id: str, value: Any, **_: Any) -> Any:
        self._set(config_id, value)
        return v2.SetSessionConfigOptionResponse(config_options=_options(2, self.chosen))

    async def prompt(self, session_id: str, prompt: list[Any], **_: Any) -> v2.PromptResponse:
        text = "".join(getattr(block, "text", "") for block in prompt)
        asyncio.ensure_future(self._turn_then_idle(session_id, text))
        return v2.PromptResponse(message_id=uuid.uuid4().hex)

    async def _turn_then_idle(self, session_id: str, text: str) -> None:
        await self.conn.session_update(session_id=session_id, update=v2.RunningSessionStateUpdate.model_validate(
            {"sessionUpdate": "state_update", "state": "running"}))
        stop, _turn = await self._run_turn(session_id, text)
        await self.conn.session_update(session_id=session_id, update=v2.IdleSessionStateUpdate.model_validate(
            {"sessionUpdate": "state_update", "state": "idle", "stopReason": stop, "usage": self._usage()}))

    async def cancel_session(self, session_id: str, **_: Any) -> None:
        self._cancel()

    async def say(self, session_id: str, text: str) -> None:
        await self.conn.session_update(session_id=session_id, update=v2.AgentMessageChunk.model_validate({
            "sessionUpdate": "agent_message_chunk", "messageId": "m1", "content": {"type": "text", "text": text}}))

    async def tool_call(self, session_id: str, *, name: str, arguments: Any, output: str) -> None:
        call_id = uuid.uuid4().hex
        for status, extra in (("in_progress", {"rawInput": arguments}), ("completed", {"rawOutput": output})):
            await self.conn.session_update(session_id=session_id, update=v2.SessionToolCallUpdate.model_validate({
                "sessionUpdate": "tool_call_update", "toolCallId": call_id, "title": name, "name": name,
                "kind": "other", "status": status, **extra,
            }))

    async def permission(self, session_id: str, *, name: str) -> str:
        response = await self.conn.request_permission(
            session_id=session_id, title=name,
            options=[v2.PermissionOption.model_validate({"optionId": "allow", "name": "Allow", "kind": "allow_once"}),
                     v2.PermissionOption.model_validate({"optionId": "reject", "name": "Reject", "kind": "reject_once"})],
            subject=v2.ToolCallPermissionSubjectVariant.model_validate(
                {"type": "tool_call", "toolCall": {"toolCallId": uuid.uuid4().hex, "title": name, "name": name}}),
        )
        outcome = response.outcome
        return getattr(outcome, "option_id", None) or "cancelled"

    async def context(self, session_id: str, *, used: int) -> None:
        await self.conn.session_update(session_id=session_id, update=v2.UsageUpdate.model_validate(
            {"sessionUpdate": "usage_update", "used": used, "size": max(used * 2, 200000)}))


def main() -> None:
    if SCRIPT.get("ignore_sigterm"):
        signal.signal(signal.SIGTERM, signal.SIG_IGN)
    log("start", argv=sys.argv, cwd=os.getcwd())
    protocols = SCRIPT.get("protocols", [1, 2])
    router = AgentProtocolRouter(
        v1=ScriptedV1 if 1 in protocols else None,  # pyright: ignore[reportArgumentType]  # a deliberately partial agent
        v2=ScriptedV2 if 2 in protocols else None,
    )
    asyncio.run(router.run())


if __name__ == "__main__":
    main()
