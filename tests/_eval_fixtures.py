"""Stores, eval files, the scripted ACP agent, a fake judge and process checks for the ``slayer eval`` tests."""

from __future__ import annotations

import json
import os
import sys
from collections.abc import Callable
from pathlib import Path
from typing import Any

import litellm
import pytest
import yaml

from slayer.core.enums import DataType
from slayer.core.models import DatasetField, DatasourceConfig, SlayerDataset
from slayer.storage.sqlite_conn import transaction
from slayer.storage.sqlite_storage import SQLiteStorage
from tests._cli_inprocess import CliResult, run_cli_in_process
from tests._read_only_storage_fixtures import seed_database, seed_store

SCRIPTED_AGENT = Path(__file__).with_name("_eval_scripted_agent.py")
JUDGE_MODEL = "anthropic/claude-judge-test"
#: The shop store's total of ``orders.amount``.
REVENUE = 35.0
REVENUE_QUERY: dict[str, Any] = {
    "query": {"population": "orders", "metrics": [{"metric": "sum(orders.amount)", "alias": "revenue"}]},
}
REVENUE_TEST = "select 1 from result having count(*) <> 1 or abs(max(revenue) - 35) > 0.001"


async def shop_store(base: Path) -> Path:
    """A SQLite store over ``orders`` (amounts 10, 20, 5) and ``customers``."""
    return await seed_store("sqlite", base)


async def events_store(base: Path, *, rows: int = 150) -> Path:
    """A SQLite store whose ``events`` dataset has ``rows`` rows, ``id`` 1 to ``rows``."""
    db = base / "events.db"
    with transaction(str(db)) as conn:
        conn.execute("CREATE TABLE events (id INTEGER PRIMARY KEY)")
        conn.executemany("INSERT INTO events VALUES (?)", [(i,) for i in range(1, rows + 1)])
    path = base / "events_store" / "slayer.db"
    path.parent.mkdir(parents=True)
    storage = SQLiteStorage(db_path=str(path))
    await storage.save_datasource(DatasourceConfig(name="ev", type="sqlite", database=str(db)))
    await storage.save_dataset(SlayerDataset(
        name="events", source="events", data_source="ev",
        fields=[DatasetField(name="id", datatype=DataType.INTEGER)], primary_key=["id"],
    ))
    return path


async def env_store(base: Path, *, var: str, monkeypatch: pytest.MonkeyPatch) -> Path:
    """A SQLite store whose datasource reads its database path, ``base / "shop.db"``, from ``${var}``, which is set."""
    seed_database(base / "shop.db")
    monkeypatch.setenv(var, str(base / "shop.db"))
    path = base / "env_store" / "slayer.db"
    path.parent.mkdir(parents=True)
    storage = SQLiteStorage(db_path=str(path))
    await storage.save_datasource(DatasourceConfig(name="shop", type="sqlite", database=f"${{{var}}}"))
    await storage.save_dataset(SlayerDataset(
        name="orders", source="orders", data_source="shop",
        fields=[DatasetField(name="order_id", datatype=DataType.INTEGER),
                DatasetField(name="amount", datatype=DataType.FLOAT)],
        primary_key=["order_id"],
    ))
    return path


def answer(text: str, query: dict[str, Any] | None) -> str:
    """The answer object an agent ends with."""
    return json.dumps({"answer": text, "query": query})


def say(text: str) -> dict[str, Any]:
    return {"say": text}


def answering(text: str = "35", query: dict[str, Any] | None = None) -> list[dict[str, Any]]:
    """One turn that ends with the answer object for ``query`` (default: the revenue query)."""
    return [say(answer(text, REVENUE_QUERY if query is None else query))]


def acp_agent(name: str, *, workdir: Path, script: dict[str, Any], **fields: Any) -> dict[str, Any]:
    """A ``type: acp`` agent running the scripted agent; its events go to ``workdir / "agent.log"``.

    Unless ``script`` names ``config_options``, the agent offers its own ``ai_model`` as its one model option.
    """
    ai_model = fields.pop("ai_model", "scripted/model")
    script = {"config_options": [{"id": "model", "category": "model", "values": [ai_model]}], **script}
    script_path = workdir / f"{name}.script.json"
    script_path.write_text(json.dumps(script))
    extra_env = fields.pop("env", {})
    return {
        "name": name, "type": "acp", "ai_model": ai_model,
        "command": [sys.executable, str(SCRIPTED_AGENT)],
        "env": {"EVAL_AGENT_SCRIPT": str(script_path), "EVAL_AGENT_LOG": str(workdir / "agent.log"), **extra_env},
        **fields,
    }


def data_test(name: str = "revenue_is_35", sql: str = REVENUE_TEST) -> dict[str, Any]:
    return {"name": name, "type": "data_test", "sql": sql}


def judge(name: str = "judged", rubric: str = "States the total revenue.", model: str = JUDGE_MODEL) -> dict[str, Any]:
    return {"name": name, "type": "llm_judge", "model": model, "rubric": rubric}


def case(name: str, *assertions: dict[str, Any], question: str = "What is the total revenue?",
         **fields: Any) -> dict[str, Any]:
    return {"name": name, "question": question, "assertions": list(assertions or [data_test()]), **fields}


def an_eval(name: str, *cases: dict[str, Any], **fields: Any) -> dict[str, Any]:
    return {"name": name, "cases": list(cases or [case("total")]), **fields}


def eval_file(path: Path, *, agents: list[dict[str, Any]] | None = None,
              evals: list[dict[str, Any]] | None = None, **extra: Any) -> Path:
    body: dict[str, Any] = {**extra}
    if agents is not None:
        body["agents"] = agents
    if evals is not None:
        body["evals"] = evals
    path.write_text(yaml.safe_dump(body, sort_keys=False))
    return path


def run_eval(*args: str | Path, env: dict[str, str] | None = None) -> CliResult:
    """``slayer eval ARGS`` in-process."""
    return run_cli_in_process(["eval", *(str(a) for a in args)], env=env, uncaught_exit=True)


def trial_lines(path: Path) -> list[dict[str, Any]]:
    return [json.loads(line) for line in path.read_text().splitlines()]


def agent_events(workdir: Path, event: str | None = None) -> list[dict[str, Any]]:
    log = workdir / "agent.log"
    if not log.exists():
        return []
    rows = [json.loads(line) for line in log.read_text().splitlines()]
    return [r for r in rows if event is None or r["event"] == event]


def _stat(pid: int) -> list[str] | None:
    try:
        return Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    except OSError:
        return None


def alive(pid: int) -> bool:
    """Whether ``pid`` is a running (not zombie) process."""
    fields = _stat(pid)
    return fields is not None and fields[0] != "Z"


def live_descendants(root: int | None = None) -> list[int]:
    """The running descendants of ``root`` (default: this process)."""
    parents: dict[int, list[int]] = {}
    for entry in Path("/proc").iterdir():
        if entry.name.isdigit() and (fields := _stat(int(entry.name))) is not None and fields[0] != "Z":
            parents.setdefault(int(fields[1]), []).append(int(entry.name))
    out: list[int] = []
    todo = [os.getpid() if root is None else root]
    while todo:
        for child in parents.get(todo.pop(), []):
            out.append(child)
            todo.append(child)
    return out


def cmdline(pid: int) -> str:
    try:
        return Path(f"/proc/{pid}/cmdline").read_bytes().replace(b"\0", b" ").decode()
    except OSError:
        return ""


def live_slayer_servers() -> list[int]:
    """Running descendants of this process that are a ``slayer mcp`` server."""
    return [pid for pid in live_descendants() if " slayer mcp " in f" {cmdline(pid)} "]


class FakeJudge:
    """``litellm.acompletion`` replaced: each call is recorded and answered by ``reply``."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch,
                 reply: str | Callable[[dict[str, Any]], str] = '{"verdict": "pass", "rationale": "Fine."}') -> None:
        self.calls: list[dict[str, Any]] = []
        self.reply = reply
        monkeypatch.setattr(litellm, "acompletion", self._complete)
        monkeypatch.setenv("ANTHROPIC_API_KEY", "test-key")

    async def _complete(self, **kwargs: Any) -> litellm.ModelResponse:
        self.calls.append(kwargs)
        text = self.reply(kwargs) if callable(self.reply) else self.reply
        return litellm.ModelResponse(choices=[litellm.Choices(message=litellm.Message(content=text, role="assistant"))])

    def user_text(self, index: int = 0) -> str:
        messages = self.calls[index]["messages"]
        return "\n".join(m["content"] for m in messages if m["role"] == "user")


class FailingJudge(FakeJudge):
    """A judge whose model call raises."""

    async def _complete(self, **kwargs: Any) -> litellm.ModelResponse:
        self.calls.append(kwargs)
        raise RuntimeError("judge model unavailable")
