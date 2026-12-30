"""Spec: mcp/flavours › The SQL flavour shows how a statement passes a variable and reads a list.

``inspect`` of a query-backed dataset and ``help:sql_queries`` on a SQL-flavour server; the JSON flavour unchanged.
"""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from slayer.api.server import create_app
from slayer.core.enums import McpFlavor
from slayer.core.models import SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.inspect.dataset_render import _backing_query_markdown_section
from tests._mcp_flavours import call, flavoured_server, statement_fences
from tests._slayer_sql_surfaces import SCOTT_DS, open_store, scott_store

#: The spelling that passes variables to a statement.
SETTING = "WITH (variables = ("
#: dataset name -> the filters of its backing query
DATASETS = {
    "tiered": ["emp.job = {tier}"],
    "ranged": ["emp.job = {tier}", "emp.sal > {floor}"],
    "plain": [],
}
FORMATS = ("markdown", "json")


def _backed(name: str, filters: list[str]) -> SlayerDataset:
    query = SlayerQuery.model_validate({"population": "emp", "dimensions": ["emp.job"], "filters": filters,
                                        "metrics": [{"metric": "sum(emp.sal)", "alias": "total"}]})
    return SlayerDataset(name=name, data_source=SCOTT_DS, source_queries=[query])


@pytest.fixture
async def base(tmp_path: Path) -> Path:
    """The scott store with a query-backed dataset per entry of ``DATASETS``."""
    storage = await scott_store(tmp_path)
    for name, filters in DATASETS.items():
        await storage.save_dataset(_backed(name, filters))
    return tmp_path


async def _on(base: Path, flavour: str, tool: str, **arguments: Any) -> str:
    server = flavoured_server(open_store(base), flavor=flavour)
    try:
        return await call(server, tool, **arguments)
    finally:
        await getattr(server, "_slayer_engine").aclose()


async def _inspected(base: Path, flavour: str, dataset: str, *, fmt: str = "markdown") -> str:
    return await _on(base, flavour, "inspect", reference=dataset, entity_type="dataset", compact=False, format=fmt)


def _shown(text: str) -> list[str]:
    """Every statement ``text`` shows: its SQL fences, then its inline code spans."""
    inline = re.findall(r"`([^`\n]+)`", re.sub(r"```.*?```", "", text, flags=re.S))
    return [*statement_fences(text), *(span.strip() for span in inline)]


def _passed(text: str, *, dataset: str) -> list[str]:
    """What each shown ``SELECT`` from ``dataset`` ending in the variables setting passes, between its parentheses."""
    ending = re.compile(rf"SELECT\b.*\bFROM\s+\S*\b{dataset}\b.*{re.escape(SETTING)}(.*)\)\)\s*;?", re.S | re.I)
    return [m.group(1) for m in map(ending.fullmatch, _shown(text)) if m is not None]


def _rest_inspected(base: Path, dataset: str, *, fmt: str) -> str:
    with TestClient(create_app(storage=open_store(base))) as client:
        response = client.post("/inspect", json={"reference": dataset, "entity_type": "dataset", "compact": False,
                                                 "format": fmt})
    assert response.status_code == 200, response.text
    return response.json()["result"]


# --------------------------------------------------------------------------- #
# Scenario: A dataset with a required variable
# --------------------------------------------------------------------------- #
async def test_a_required_variable_is_shown_with_its_statement(base: Path) -> None:
    text = await _inspected(base, "sql", "tiered")
    assert [line for line in text.splitlines() if "tier" in line and "required" in line] != []
    assert f"{SETTING}tier = " in text
    (passed,) = _passed(text, dataset="tiered")
    assert passed.startswith("tier = ")


async def test_the_statement_reads_the_dataset_by_its_datasource(base: Path) -> None:
    text = await _inspected(base, "sql", "tiered")
    assert [s for s in _shown(text) if SETTING in s and f"FROM {SCOTT_DS}.tiered" not in s] == []


def test_a_backtick_in_the_statement_does_not_close_its_code_span() -> None:
    statement = 'SELECT * FROM "a`b" WITH (variables = (tier = <value>))'
    text = _backing_query_markdown_section({"variables_statement": statement}, flavor=McpFlavor.SQL)
    assert f"`` {statement} ``" in text


async def test_the_statement_names_every_required_variable(base: Path) -> None:
    text = await _inspected(base, "sql", "ranged")
    (passed,) = _passed(text, dataset="ranged")
    assert re.search(r"\btier = ", passed)
    assert re.search(r"\bfloor = ", passed)


# --------------------------------------------------------------------------- #
# Scenario: A dataset with no variable
# --------------------------------------------------------------------------- #
async def test_a_dataset_with_no_variable_shows_no_setting(base: Path) -> None:
    text = await _inspected(base, "sql", "plain")
    assert statement_fences(text) != []
    assert "WITH (variables" not in text


# --------------------------------------------------------------------------- #
# Scenario: The help topic
# --------------------------------------------------------------------------- #
async def test_the_help_topic_names_the_setting_and_the_value_member(base: Path) -> None:
    text = await _on(base, "sql", "inspect", reference="help:sql_queries", entity_type="help")
    assert SETTING in text
    assert ".value" in text


# --------------------------------------------------------------------------- #
# Scenario: The JSON flavour
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("fmt", FORMATS)
@pytest.mark.parametrize("dataset", DATASETS)
async def test_the_json_flavour_shows_no_statement(base: Path, dataset: str, fmt: str) -> None:
    text = await _inspected(base, "json", dataset, fmt=fmt)
    assert "WITH (variables" not in text
    assert text == _rest_inspected(base, dataset, fmt=fmt)


async def test_the_json_flavours_backing_query_keeps_its_keys(base: Path) -> None:
    backing = json.loads(await _inspected(base, "json", "tiered", fmt="json"))["backing_query"]
    assert set(backing) == {"variables", "required_variables", "stages"}
    assert backing["required_variables"] == ["tier"]
    assert statement_fences(await _inspected(base, "json", "tiered")) == []
