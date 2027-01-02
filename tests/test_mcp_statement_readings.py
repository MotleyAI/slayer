"""Spec: mcp/query-tool › The query tool reads a refused statement that has one reading; and lang/readings › Every
strict door refuses with the reading as its fix."""

from __future__ import annotations

import asyncio
import contextlib
import json
import re
from collections.abc import AsyncGenerator
from pathlib import Path
from typing import Any

import pytest
from mcp.server.mcpserver.exceptions import ToolError

from slayer.engine import query_engine
from slayer.mcp import server as mcp_server
from tests._mcp_flavours import FLAVOURS, call, flavoured_server, refusal
from tests._readings_fixtures import CALL, HEAD, READ_AS, READ_E, STILL_REFUSED, TO_MANY, VALUE, VALUE_READ, reading_store
from tests._slayer_sql_doors import door_refusal, door_run
from tests._slayer_sql_surfaces import open_store

STRICT_DOORS = ("rest", "cli", "client", "remote client")
MODES = {"run": {}, "dry_run": {"dry_run": True}, "explain": {"explain": True}}
FORMATS = ("json", "markdown", "csv")
VALUE_PAIR = ("e.value", "e")
GROUPED = {
    "aggregate over a path": "SELECT tier, SUM(orders.amount) AS s FROM customers GROUP BY 1",
    "unnest call": "SELECT UNNEST(tags) AS t, COUNT(*) AS n FROM customers GROUP BY 1",
    "value member": "SELECT e.value AS t, COUNT(*) AS n FROM customers CROSS JOIN UNNEST(tags) AS e GROUP BY 1",
    "relationship head": "SELECT buyer.name, COUNT(*) AS n FROM orders o CROSS JOIN products p GROUP BY 1",
}
SAVED = "SELECT e.value AS t, COUNT(*) AS n FROM customers CROSS JOIN UNNEST(tags) AS e GROUP BY 1"


@pytest.fixture(scope="module")
def base(tmp_path_factory: pytest.TempPathFactory) -> Path:
    return asyncio.run(reading_store(tmp_path_factory.mktemp("mcp_readings")))


@contextlib.asynccontextmanager
async def _server(base: Path, *, flavour: str) -> AsyncGenerator[Any]:
    server = flavoured_server(open_store(base), flavor=flavour)
    try:
        yield server
    finally:
        await getattr(server, "_slayer_engine").aclose()


async def _ask(base: Path, *, flavour: str, **arguments: Any) -> str:
    async with _server(base, flavour=flavour) as server:
        return await call(server, "query", **arguments)


def _json_part(reply: str) -> Any:
    return json.loads(reply.rpartition("Query Plan:\n")[2] if "Query Plan:\n" in reply else reply)


def _json_readings(reply: str) -> list[tuple[str, str]]:
    payload = _json_part(reply)
    found = payload.get("warnings", []) if isinstance(payload, dict) else []
    return [(w["written"], w["read_as"]) for w in found if w.get("kind") == READ_AS]


def _json_sentences(reply: str) -> list[str]:
    payload = _json_part(reply)
    found = payload.get("warnings", []) if isinstance(payload, dict) else []
    return [w["message"] for w in found if w.get("kind") == READ_AS]


#: A plan's timings: no two runs of ``EXPLAIN ANALYZE`` share them.
_TIMING = re.compile(r"\d+\.\d+s")


def _without_readings(reply: str, *, fmt: str, sentences: list[str]) -> Any:
    """``reply`` with its ``read_as`` warnings and its plan's timings taken out, as the reply of a statement that
    made no reading."""
    reply = _TIMING.sub("<time>", reply)
    if fmt == "json":
        head, marker, _ = reply.rpartition("Query Plan:\n")
        payload = _json_part(reply)
        if isinstance(payload, dict) and "warnings" in payload:
            kept = [w for w in payload["warnings"] if w.get("kind") != READ_AS]
            payload = {k: v for k, v in payload.items() if k != "warnings"} | ({"warnings": kept} if kept else {})
            if set(payload) == {"data"}:
                payload = payload["data"]
        return (head + marker, payload)
    lines = [line for line in reply.splitlines() if not any(s in line for s in sentences)]
    return "\n".join(lines).rstrip().removesuffix("Warnings:").rstrip()


# --------------------------------------------------------------------------- #
# The query tool reads a refused statement that has one reading
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("fmt", FORMATS)
@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("flavour", FLAVOURS)
async def test_a_statement_is_read_in_each_flavour_mode_and_format(base: Path, flavour: str, mode: str,
                                                                   fmt: str) -> None:
    """Spec scenario: A statement is read, in each flavour, mode and format."""
    as_json = await _ask(base, flavour=flavour, sql=VALUE, format="json", **MODES[mode])
    assert _json_readings(as_json) == [VALUE_PAIR]
    sentences = _json_sentences(as_json)
    read = await _ask(base, flavour=flavour, sql=VALUE, format=fmt, **MODES[mode])
    strict = await _ask(base, flavour=flavour, sql=VALUE_READ, format=fmt, **MODES[mode])
    if fmt != "json":
        assert sum(s in read for s in sentences) == 1, read
    assert _without_readings(read, fmt=fmt, sentences=sentences) == _without_readings(strict, fmt=fmt,
                                                                                     sentences=sentences)


#: Each reading's rows, in any order, and the ``(written, read_as)`` its warning must start with.
EXPECTED = {
    "aggregate over a path": ([{"tier": "gold", "s": 10.0}, {"tier": "silver", "s": 20.0}],
                              ("SUM(orders.amount)", "AGG(SUM(orders.amount))")),
    "unnest call": ([{"t": "a", "n": 1}, {"t": "b", "n": 2}], ("UNNEST(tags)", "e")),
    "value member": ([{"t": "a", "n": 1}, {"t": "b", "n": 2}], ("e.value", "e")),
    "relationship head": ([{"name": "Ann", "n": 3}, {"name": "Bob", "n": 3}], ("buyer.name", "o.buyer.name")),
}


def _sorted(rows: list[dict[str, Any]]) -> list[list[tuple[str, Any]]]:
    return sorted(sorted(row.items()) for row in rows)


@pytest.mark.parametrize("case", GROUPED)
async def test_each_reading_runs_on_mcp(base: Path, case: str) -> None:
    """Spec scenario: Each reading runs on MCP."""
    reply = await _ask(base, flavour="sql", sql=GROUPED[case], format="json")
    rows, (written, spelling) = EXPECTED[case]
    assert _sorted(_json_part(reply)["data"]) == _sorted(rows), reply
    ((was, read_as),) = _json_readings(reply)
    assert was == written
    assert read_as == spelling or read_as.startswith(f"{spelling} "), read_as
    if case == "unnest call":
        assert "CROSS JOIN UNNEST(tags) AS e" in read_as, read_as


async def test_warnings_keep_their_order(base: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Spec scenario: Warnings keep their order."""
    monkeypatch.setattr(mcp_server, "_MCP_ROW_CAP", 1)
    reply = await _ask(base, flavour="sql", sql="SELECT e.value AS t FROM customers CROSS JOIN UNNEST(tags) AS e",
                       format="json")
    payload = _json_part(reply)
    assert len(payload["data"]) == 1, reply
    kinds = [w["kind"] for w in payload["warnings"]]
    assert sorted(kinds) == sorted([READ_AS, "truncated"]), kinds
    assert kinds[-1] == "truncated", kinds


@pytest.mark.parametrize("flavour", FLAVOURS)
async def test_a_statement_still_refused(base: Path, flavour: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """Spec scenario: A statement still refused."""
    async with _server(base, flavour=flavour) as server:
        with pytest.raises(ToolError) as raised:
            await call(server, "query", sql=STILL_REFUSED, format="json")
    shown = str(raised.value).removeprefix("Error executing tool query: ")
    assert shown.startswith("SlayerSqlColumnError: "), shown
    assert READ_E in shown, shown
    rest = await door_refusal("rest", base, STILL_REFUSED, monkeypatch=monkeypatch)
    assert rest.text in shown, (rest.text, shown)


async def test_the_strict_conformance(base: Path) -> None:
    """Spec scenario: The strict conformance."""
    async with _server(base, flavour="sql") as server:
        with pytest.raises(ToolError) as raised:
            await call(server, "query", sql=GROUPED["relationship head"], conformance="ossie", format="json")
    shown = str(raised.value).removeprefix("Error executing tool query: ")
    assert shown.startswith("SlayerSqlColumnError: "), shown
    assert "o.buyer.name" in shown, shown


@pytest.mark.parametrize("flavour", FLAVOURS)
async def test_a_save_is_never_read(tmp_path: Path, flavour: str) -> None:
    """Spec scenario: A save is never read."""
    store = await reading_store(tmp_path)
    async with _server(store, flavour=flavour) as server:
        memory = await refusal(server, "save_memory", learning="tags per customer", linked_entities=SAVED)
        dataset = await refusal(server, "create_dataset", name="tag_counts", query=SAVED)
    for shown in (memory, dataset):
        assert "SlayerSqlColumnError" in shown, shown
        assert READ_E in shown, shown
    storage = open_store(store)
    assert await storage.list_memories() == []
    assert "tag_counts" not in await storage.list_datasets()


# --------------------------------------------------------------------------- #
# Every strict door refuses
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("door", STRICT_DOORS)
async def test_every_strict_door_refuses_an_aggregate_over_a_path(base: Path, door: str,
                                                                  monkeypatch: pytest.MonkeyPatch) -> None:
    """Spec scenario (mcp/query-tool): Every strict door refuses."""
    refused = await door_refusal(door, base, GROUPED["aggregate over a path"], monkeypatch=monkeypatch)
    assert refused.error == "DistinctDimensionValuesError", refused
    assert "AGG(SUM(orders.amount))" in refused.text, refused


@pytest.mark.parametrize("door", STRICT_DOORS)
async def test_every_strict_door_refuses_with_the_reading_as_its_fix(base: Path, door: str,
                                                                     monkeypatch: pytest.MonkeyPatch) -> None:
    """Spec scenario (lang/readings): Every strict door refuses with the reading as its fix."""
    text = "SELECT e.value AS t FROM customers CROSS JOIN UNNEST(tags) AS e"
    refused = await door_refusal(door, base, text, monkeypatch=monkeypatch)
    assert "SlayerSqlColumnError" in f"{refused.error} {refused.text}", refused
    assert READ_E in refused.text, refused


async def test_the_mcp_door_answers_where_the_others_refuse(base: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    answered = await door_run("mcp", base, VALUE, monkeypatch=monkeypatch)
    assert answered.rows == [{"t": "a", "n": 1}, {"t": "b", "n": 2}]
    assert sum('"read_as"' in w for w in answered.warnings) == 1, answered.warnings


# --------------------------------------------------------------------------- #
# Only the MCP query tool asks for readings
# --------------------------------------------------------------------------- #
def _spy(monkeypatch: pytest.MonkeyPatch) -> list[bool]:
    """``forgiving`` of every statement the engine runs from now on."""
    seen: list[bool] = []
    original = query_engine.execute_slayer_sql

    async def recorded(*args: Any, **kwargs: Any) -> Any:
        seen.append(bool(kwargs.get("forgiving", False)))
        return await original(*args, **kwargs)

    monkeypatch.setattr(query_engine, "execute_slayer_sql", recorded)
    return seen


@pytest.mark.parametrize("door", ["mcp", *STRICT_DOORS])
async def test_only_the_query_tool_passes_forgiving(base: Path, door: str, monkeypatch: pytest.MonkeyPatch) -> None:
    seen = _spy(monkeypatch)
    if door == "mcp":
        answered = await door_run(door, base, VALUE, monkeypatch=monkeypatch)
        assert answered.rows == [{"t": "a", "n": 1}, {"t": "b", "n": 2}]
    else:
        refused = await door_refusal(door, base, VALUE, monkeypatch=monkeypatch)
        assert READ_E in refused.text, refused
    assert seen, door
    assert set(seen) == {door == "mcp"}, (door, seen)


@pytest.mark.parametrize("text", [TO_MANY, CALL, HEAD], ids=["aggregate", "call", "head"])
async def test_the_json_flavour_reads_too(base: Path, text: str) -> None:
    reply = await _ask(base, flavour="json", sql=text, format="json")
    assert len(_json_readings(reply)) == 1, reply
