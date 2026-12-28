"""On a SQL catalog, the id of a topic only the JSON set holds reads as ``help:sql_queries``.

Spec: help/topics › A topic of the JSON set reads as the statement reference on a SQL catalog; › Renamed topics and
sections keep resolving (on the `sql` catalog).
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest
from mcp.server.mcpserver.exceptions import ToolError

from slayer.help.catalog import RETIRED_TOPIC_IDS
from slayer.storage.yaml_storage import YAMLStorage
from tests._deprecated_input_helpers import recorded
from tests._help_fixtures import tail, topic
from tests._mcp_flavours import JSON_ONLY_TOPICS, call, catalog, flavoured_server

MEMORY = "kb.lookback"
LEARNING = "Look back with [time](help:time#date_range)."
REFERENCE = tail(topic(catalog("sql"), "sql_queries").body)


async def _on(storage: YAMLStorage, flavour: str, tool: str, **arguments: Any) -> str:
    server = flavoured_server(storage, flavor=flavour)
    try:
        return await call(server, tool, **arguments)
    except ToolError as exc:
        return f"Error: {exc}"
    finally:
        await getattr(server, "_slayer_engine").aclose()


def _texts(warnings: list[Any]) -> list[str]:
    return [w if isinstance(w, str) else json.dumps(w) for w in warnings]


# --------------------------------------------------------------------------- #
# The catalog lookup
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("topic_id", JSON_ONLY_TOPICS)
def test_a_json_only_id_reads_as_the_reference(topic_id: str) -> None:
    found = catalog("sql").get(f"help:{topic_id}")
    assert found is not None
    assert found.id == "sql_queries"


@pytest.mark.parametrize("topic_id", JSON_ONLY_TOPICS)
def test_nothing_changes_on_a_json_catalog(topic_id: str) -> None:
    found = catalog("json").get(f"help:{topic_id}")
    assert found is not None
    assert found.id == topic_id


@pytest.mark.parametrize("old", sorted(RETIRED_TOPIC_IDS))
def test_a_retired_id_reads_as_a_topic_the_sql_catalog_holds(old: str) -> None:
    with recorded():
        found = catalog("sql").get(f"help:{old}")
    assert found is not None
    assert found.id == "sql_queries"


def test_an_unknown_id_stays_unknown() -> None:
    assert catalog("sql").get("help:nope") is None


# --------------------------------------------------------------------------- #
# inspect and search on a SQL-flavour server
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("reference", ["help:time", "help:intro", "help:time#time-zones", "help:json_queries"])
async def test_inspected_on_a_sql_server(tmp_path: Path, reference: str) -> None:
    text = await _on(YAMLStorage(base_dir=str(tmp_path)), "sql", "inspect", reference=reference, entity_type="help")
    assert REFERENCE in text, text[:300]


async def test_an_unknown_topic_on_a_sql_server(tmp_path: Path) -> None:
    text = await _on(YAMLStorage(base_dir=str(tmp_path)), "sql", "inspect", reference="help:nope", entity_type="help")
    assert "help:sql_queries" in text
    assert "help:datasets" in text
    assert "help:time" not in text


async def test_search_entities_read_a_json_only_id(tmp_path: Path) -> None:
    payload = json.loads(await _on(YAMLStorage(base_dir=str(tmp_path)), "sql", "search", entities=["help:time"],
                                   kinds=["help"]))
    ids = [hit["id"] for hit in payload["results"]]
    assert any(i.startswith("help:sql_queries") for i in ids), ids
    assert not any(i.startswith("help:time") for i in ids), ids


# --------------------------------------------------------------------------- #
# Memories
# --------------------------------------------------------------------------- #
async def test_a_memory_stored_by_a_json_server(tmp_path: Path) -> None:
    storage = YAMLStorage(base_dir=str(tmp_path))
    saved = await _on(storage, "json", "save_memory", learning=LEARNING, linked_entities=["help:relationships"],
                      id=MEMORY)
    assert not saved.startswith("Error"), saved
    before = await storage.get_memory_row(MEMORY)
    inspected = json.loads(await _on(storage, "sql", "inspect", reference=f"memory:{MEMORY}", entity_type="memory",
                                     format="json", compact=False))
    helps = [e["id"] for e in inspected["linked_entities"] if e["kind"] == "help"]
    assert helps, inspected
    assert set(helps) == {"help:sql_queries"}, helps
    found = json.loads(await _on(storage, "sql", "search", entities=["help:sql_queries"]))
    assert MEMORY in [hit["id"] for hit in found["results"]], found
    assert await storage.get_memory_row(MEMORY) == before


async def test_a_memory_saved_on_a_sql_server(tmp_path: Path) -> None:
    storage = YAMLStorage(base_dir=str(tmp_path))
    reply = await _on(storage, "sql", "save_memory", learning="Look back with [time](help:time#date_range).",
                      linked_entities=["help:relationships"], id=MEMORY)
    assert not reply.startswith("Error"), reply
    stored = await storage.get_memory(MEMORY)
    assert stored is not None
    assert "help:sql_queries" in stored.learning
    assert "help:time" not in stored.learning
    assert "#date_range" not in stored.learning
    assert set(stored.entities) == {"help:sql_queries"}
    notes = _texts(json.loads(reply).get("warnings") or [])
    naming = [n for n in notes if "help:time" in n and "help:sql_queries" in n]
    assert naming, notes
    assert not [n for n in naming if "deprecat" in n.lower()], naming
