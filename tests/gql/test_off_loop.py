"""The event loop only awaits: a request's parsing, validation, translation, shaping, completion and encoding, and a
schema build's naming, typing and type building, run on other threads."""

from __future__ import annotations

import asyncio
import gc
import threading
import time
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any, TypeVar

import httpx
import pytest
from graphql import GraphQLString
from graphql.language.parser import Parser
from graphql.validation.rules.executable_definitions import ExecutableDefinitionsRule

import slayer.core.value_codec as value_format
import slayer.graphql.translate as translate
from slayer.api.server import create_app
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.graphql.scalars import SCALARS
from tests._graphql_fixtures import GRAPHQL_RESPONSE, build_parameter_shop, build_shop, variable_orders

T = TypeVar("T")
# graphql-core 3.3 completes a leaf with ``coerce_output_value``; 3.2 with ``serialize``.
_WRITER = "coerce_output_value" if "coerce_output_value" in vars(GraphQLString) else "serialize"
_STALL = 0.3
_ALLOWED_GAP = 0.1


def _spin(seconds: float) -> None:
    """Hold the processor for ``seconds``, as CPU-bound work does."""
    end = time.perf_counter() + seconds
    while time.perf_counter() < end:
        pass


async def _longest_gap(work: Awaitable[T]) -> tuple[T, float]:
    """``work``'s result, and the longest gap between wake-ups of a task that wakes every 10 ms meanwhile; the heap is
    frozen, so a full collection's pause, which stalls every thread, is not measured."""
    gc.collect()
    gc.freeze()
    try:
        return await _gap_while(work)
    finally:
        gc.unfreeze()


async def _gap_while(work: Awaitable[T]) -> tuple[T, float]:
    gaps: list[float] = []
    done = asyncio.Event()

    async def beat() -> None:
        last = time.perf_counter()
        while not done.is_set():
            await asyncio.sleep(0.01)
            now = time.perf_counter()
            gaps.append(now - last)
            last = now

    beating = asyncio.create_task(beat())
    await asyncio.sleep(0.05)
    try:
        result = await work
    finally:
        done.set()
        await beating
    return result, max(gaps)


async def _post(app: Any, query: str) -> httpx.Response:
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        return await client.post("/graphql", json={"query": query}, headers={"Accept": GRAPHQL_RESPONSE})


def _once_slow(write: Callable[[Any], Any]) -> Callable[[Any], Any]:
    """``write`` that holds the processor for the stall on its first call."""
    calls = {"n": 0}

    def slow(value: Any) -> Any:
        calls["n"] += 1
        if calls["n"] == 1:
            _spin(_STALL)
        return write(value)

    return slow


@pytest.mark.parametrize(("query", "scalar"), [
    ('{ __type(name: "shop_orders") { name } }', GraphQLString),
    ("{ shop { orders(limit: 1) { id } } }", SCALARS["Long"]),
], ids=["introspection", "dataset"])
def test_slow_completion_does_not_stall_the_server(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, query: str, scalar: Any,
) -> None:
    app = create_app(storage=build_shop(tmp_path))

    async def scenario() -> tuple[httpx.Response, float]:
        await app.state.graphql_schema.get()
        monkeypatch.setattr(scalar, _WRITER, _once_slow(getattr(scalar, _WRITER)))
        return await _longest_gap(_post(app, query))

    response, gap = asyncio.run(scenario())
    assert response.status_code == 200, response.text
    assert "errors" not in response.json(), response.text
    assert gap <= _ALLOWED_GAP, gap


class _Threads:
    """The threads each spied step ran on."""

    def __init__(self) -> None:
        self.by_step: dict[str, set[int]] = {}

    def spy(self, step: str, fn: Callable[..., Any]) -> Callable[..., Any]:
        def spied(*args: Any, **kwargs: Any) -> Any:
            self.by_step.setdefault(step, set()).add(threading.get_ident())
            return fn(*args, **kwargs)

        return spied


def test_request_steps_run_off_the_event_loop(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    app = create_app(storage=build_shop(tmp_path))
    threads = _Threads()

    async def scenario() -> tuple[httpx.Response, int]:
        await app.state.graphql_schema.get()
        monkeypatch.setattr(Parser, "parse_document", threads.spy("parse", Parser.parse_document))
        monkeypatch.setattr(ExecutableDefinitionsRule, "enter_document",
                            threads.spy("validate", ExecutableDefinitionsRule.enter_document))
        monkeypatch.setattr(translate._Builder, "where", threads.spy("translate", translate._Builder.where))
        monkeypatch.setattr(translate, "finite_or_null", threads.spy("shape", translate.finite_or_null))
        write = value_format._write_json

        def encoding(value: Any, **kwargs: Any) -> Any:
            if kwargs.get("depth") == 0:
                threads.by_step.setdefault("encode", set()).add(threading.get_ident())
            return write(value, **kwargs)

        monkeypatch.setattr(value_format, "_write_json", encoding)
        response = await _post(app, "{ __schema { queryType { name } } shop { orders(limit: 2) { id } } }")
        return response, threading.get_ident()

    response, loop_thread = asyncio.run(scenario())
    assert response.status_code == 200, response.text
    assert "errors" not in response.json(), response.text
    assert set(threads.by_step) == {"parse", "validate", "translate", "shape", "encode"}
    assert {step: loop_thread in ran for step, ran in threads.by_step.items()} == dict.fromkeys(threads.by_step, False)


def test_arguments_are_read_off_the_event_loop(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    app = create_app(storage=build_parameter_shop(tmp_path, orders=variable_orders()))
    threads = _Threads()

    async def scenario() -> tuple[httpx.Response, int]:
        await app.state.graphql_schema.get()
        monkeypatch.setattr(translate, "_segment", threads.spy("arguments", translate._segment))
        monkeypatch.setattr(translate._Builder, "_arguments", threads.spy("call", translate._Builder._arguments))
        response = await _post(app, '{ shop { orders(variables: {max_amount: 1000, wanted: "paid"}) '
                                    "{ big_orders aggregate { trimmed_mean(high: 100) { amount } } } } }")
        return response, threading.get_ident()

    response, loop_thread = asyncio.run(scenario())
    assert response.status_code == 200, response.text
    assert response.json() == {"data": {"shop": {"orders": [
        {"big_orders": 4, "aggregate": {"trimmed_mean": {"amount": 25.0}}}]}}}
    assert set(threads.by_step) == {"arguments", "call"}
    assert {step: loop_thread in ran for step, ran in threads.by_step.items()} == dict.fromkeys(threads.by_step, False)


def _planning_spy(*, record: list[int], stall_on: str | None) -> Callable[..., Any]:
    plan = SlayerQueryEngine.returned_column_types

    async def spied(self: SlayerQueryEngine, query: Any, **kwargs: Any) -> Any:
        record.append(threading.get_ident())
        if query["population"] == stall_on:
            _spin(_STALL)
        return await plan(self, query, **kwargs)

    return spied


def test_a_slow_build_does_not_stall_the_server(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    app = create_app(storage=build_shop(tmp_path))
    monkeypatch.setattr(SlayerQueryEngine, "returned_column_types", _planning_spy(record=[], stall_on="orders"))
    built, gap = asyncio.run(_longest_gap(app.state.graphql_schema.get()))
    assert built.graphql_schema.get_type("shop_orders") is not None
    assert gap <= _ALLOWED_GAP, gap


def test_typing_runs_off_the_event_loop(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    app = create_app(storage=build_shop(tmp_path))
    planned: list[int] = []
    monkeypatch.setattr(SlayerQueryEngine, "returned_column_types", _planning_spy(record=planned, stall_on=None))

    async def scenario() -> int:
        await app.state.graphql_schema.get()
        return threading.get_ident()

    loop_thread = asyncio.run(scenario())
    assert planned
    assert loop_thread not in planned
