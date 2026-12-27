"""The absent-value warning on every surface: Python warning, REST, Python client, MCP and CLI
(spec: queries/string-matching)."""

from __future__ import annotations

import json
import os
from collections.abc import AsyncGenerator
from typing import Any

import pytest
from fastapi.testclient import TestClient
from pydantic import TypeAdapter

from slayer.api.server import create_app
from slayer.core.warnings import AbsentValueWarning, AnySlayerWarning, SlayerAbsentValueWarning
from slayer.engine.query_engine import SlayerQueryEngine
from tests._absent_value_fixtures import KIND, filtered, shop_engine, shop_store
from tests._cli_inprocess import run_cli_in_process
from tests._dataset_access_fixtures import mcp_text
from tests._deprecated_input_helpers import http_client
from tests._dev2215_fixtures import recorded_warnings

QUERY: dict[str, Any] = filtered("orders.status = 'Completed'").model_dump(mode="json", exclude_defaults=True)


@pytest.fixture
async def engine() -> AsyncGenerator[SlayerQueryEngine]:
    async with shop_engine("sqlite") as eng:
        yield eng


def _payload(resp_warnings: list[Any]) -> AbsentValueWarning:
    [w] = [w for w in resp_warnings if isinstance(w, AbsentValueWarning)]
    return w


def _expected_message(engine_response: Any) -> str:
    return _payload(engine_response.warnings).human_message()


class TestPython:
    async def test_raised_as_a_python_warning(self, engine: SlayerQueryEngine) -> None:
        with recorded_warnings() as caught:
            resp = await engine.execute(QUERY)
        [raised] = [m for w in caught if isinstance(m := w.message, SlayerAbsentValueWarning)]
        assert raised.payload == _payload(resp.warnings)
        assert str(raised) == raised.payload.human_message()

    async def test_raised_once_at_the_statement_text_in_slayer_sql(self, engine: SlayerQueryEngine) -> None:
        with recorded_warnings() as caught:
            resp = await engine.execute_slayer_sql("SELECT COUNT(*) FROM orders WHERE status = 'Completed'")
        [raised] = [m for w in caught if isinstance(m := w.message, SlayerAbsentValueWarning)]
        assert raised.payload == _payload(resp.warnings)
        assert raised.payload.location == "status = 'Completed'"

    async def test_raised_on_a_dry_run(self, engine: SlayerQueryEngine) -> None:
        with recorded_warnings() as caught:
            await engine.execute(QUERY, dry_run=True)
        assert [w for w in caught if isinstance(w.message, SlayerAbsentValueWarning)]

    async def test_round_trips_the_warning_union(self, engine: SlayerQueryEngine) -> None:
        payload = _payload((await engine.execute(QUERY)).warnings)
        again = TypeAdapter(AnySlayerWarning).validate_python(payload.model_dump(mode="json"))
        assert isinstance(again, AbsentValueWarning)
        assert again == payload
        assert payload.kind == KIND


class TestRemote:
    async def test_rest(self, engine: SlayerQueryEngine) -> None:
        with recorded_warnings():
            resp = TestClient(create_app(storage=engine.storage)).post("/query", json=QUERY)
        assert resp.status_code == 200, resp.text
        [w] = [w for w in resp.json()["warnings"] if w["kind"] == KIND]
        assert (w["field"], w["value"], w["suggestion"]) == ("orders.status", "Completed", "completed")

    async def test_python_client(self, engine: SlayerQueryEngine, monkeypatch: pytest.MonkeyPatch) -> None:
        with recorded_warnings():
            resp = http_client(engine, monkeypatch).query_sync(QUERY)
        assert _payload(resp.warnings).value == "Completed"


class TestMcp:
    async def test_json(self, engine: SlayerQueryEngine) -> None:
        with recorded_warnings():
            text = await mcp_text(engine.storage, "query", query=QUERY, format="json")
        [w] = [w for w in json.loads(text).get("warnings", []) if w.get("kind") == KIND]
        assert (w["field"], w["value"]) == ("orders.status", "Completed")

    @pytest.mark.parametrize("fmt", ["csv", "markdown"])
    async def test_text_formats(self, engine: SlayerQueryEngine, fmt: str) -> None:
        with recorded_warnings():
            expected = _expected_message(await engine.execute(QUERY))
            text = await mcp_text(engine.storage, "query", query=QUERY, format=fmt)
        assert expected in text, text


class TestCli:
    async def test_printed_on_stderr(self) -> None:
        async with shop_store("sqlite") as (_, _, root):
            with recorded_warnings():
                result = run_cli_in_process(["query", json.dumps(QUERY), "--storage", os.path.join(root, "store")])
        assert result.returncode == 0, result.stderr
        lines = [ln for ln in result.stderr.splitlines() if "Completed" in ln and "orders.status" in ln]
        assert len(lines) == 1, result.stderr
