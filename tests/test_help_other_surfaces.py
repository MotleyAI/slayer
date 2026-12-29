"""REST, the CLI and the Python client keep serving the JSON set; stored queries there are covered by
``test_stored_statements`` (a JSON-flavour server and the other inspects reply as for a JSON query).

Spec: help/topics › Surfaces serve the catalog they are given (a surface given no catalog serves the built-in
`json` one).
"""

from __future__ import annotations

import asyncio
from pathlib import Path

import pytest

from slayer.storage.yaml_storage import YAMLStorage
from tests._help_fixtures import inspect_on, tail, topic, warehouse
from tests._mcp_flavours import NINE_TOPICS, catalog, query_object_fences, statement_fences

SURFACES = ("rest", "cli", "client")


@pytest.fixture
def store(tmp_path: Path) -> YAMLStorage:
    return asyncio.run(warehouse(tmp_path / "store"))


@pytest.mark.parametrize("surface", SURFACES)
@pytest.mark.parametrize("topic_id", ["time", "sql_queries"])
def test_a_topic_reads_from_the_json_set(store: YAMLStorage, surface: str, topic_id: str) -> None:
    text = inspect_on(surface, store, reference=f"help:{topic_id}", entity_type="help")
    assert tail(topic(catalog("json"), topic_id).body) in text, text[:300]


@pytest.mark.parametrize("surface", SURFACES)
def test_time_keeps_its_query_objects(store: YAMLStorage, surface: str) -> None:
    text = inspect_on(surface, store, reference="help:time", entity_type="help")
    assert query_object_fences(text)
    assert statement_fences(text) == []


@pytest.mark.parametrize("surface", SURFACES)
def test_the_listing_is_the_nine_topics(store: YAMLStorage, surface: str) -> None:
    text = inspect_on(surface, store, reference=None, entity_type="help")
    assert [t for t in NINE_TOPICS if f"help:{t}" not in text] == []
