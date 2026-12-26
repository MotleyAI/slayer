"""``inspect`` reads a help topic and lists the catalog on every surface; ``memory:help.<topic>`` still reads, with a
deprecation.

Spec: help/topics › inspect reads and lists help topics; › The reference spelling memory:help.<topic> is deprecated.
"""

from __future__ import annotations

import asyncio
import json
from pathlib import Path

import pytest

from slayer.help import builtin_catalog
from slayer.inspect.service import InspectService
from slayer.storage.yaml_storage import YAMLStorage
from tests._deprecated_input_helpers import recorded
from tests._help_fixtures import (
    BUILTIN_IDS,
    SURFACES,
    host_catalog,
    in_order,
    inspect_on,
    json_strings,
    mcp_call,
    tail,
    topic,
    warehouse,
)

CATALOG = builtin_catalog()


@pytest.fixture
def store(tmp_path: Path) -> YAMLStorage:
    return asyncio.run(warehouse(tmp_path / "store"))


def _deprecation_names(text: str, new: str) -> bool:
    return any("deprecated" in line and new in line and "3.0" in line for line in text.splitlines())


# --------------------------------------------------------------------------- #
# Reading one topic
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("surface", SURFACES)
class TestReadOnEverySurface:
    def test_default_inspect_returns_the_body(self, store: YAMLStorage, surface: str) -> None:
        text = inspect_on(surface, store, reference="help:intro", entity_type="help")
        assert tail(topic(CATALOG, "intro").body) in text

    def test_a_bare_name_is_accepted(self, store: YAMLStorage, surface: str) -> None:
        assert inspect_on(surface, store, reference="time", entity_type="help") == inspect_on(
            surface, store, reference="help:time", entity_type="help")

    def test_the_topics_are_listed_in_markdown(self, store: YAMLStorage, surface: str) -> None:
        text = inspect_on(surface, store, reference=None, entity_type="help")
        assert in_order(text, [f"help:{i}" for i in BUILTIN_IDS]), text
        for t in CATALOG.topics:
            assert t.description in text, t.id

    def test_the_topics_are_listed_in_json(self, store: YAMLStorage, surface: str) -> None:
        text = inspect_on(surface, store, reference=None, entity_type="help", format="json")
        strings = json_strings(json.loads(text))
        ids = [s for s in strings if s.startswith("help:")]
        assert ids == [f"help:{i}" for i in BUILTIN_IDS], ids
        for t in CATALOG.topics:
            assert t.description in strings, t.id

    def test_a_batch_of_topics(self, store: YAMLStorage, surface: str) -> None:
        text = inspect_on(surface, store, reference=["help:time", "help:json_queries"], entity_type="help")
        assert in_order(text, [tail(topic(CATALOG, "time").body), tail(topic(CATALOG, "json_queries").body)]), text

    def test_an_unknown_topic(self, store: YAMLStorage, surface: str) -> None:
        text = inspect_on(surface, store, reference="help:nope", entity_type="help")
        assert "nope" in text
        for topic_id in BUILTIN_IDS:
            assert f"help:{topic_id}" in text, topic_id


class TestReadOptions:
    @pytest.mark.parametrize("compact", [True, False])
    @pytest.mark.parametrize("fmt", ["markdown", "json"])
    async def test_compact_never_shortens_a_topic(self, tmp_path: Path, compact: bool, fmt: str) -> None:
        text = await InspectService(storage=YAMLStorage(base_dir=str(tmp_path))).inspect(
            reference="help:transforms", entity_type="help", compact=compact, format=fmt)
        body = topic(CATALOG, "transforms").body
        found = text if fmt == "markdown" else "\n".join(json_strings(json.loads(text)))
        assert tail(body) in found
        assert body.strip()[:80] in found

    async def test_host_help_topics_are_included(self, tmp_path: Path) -> None:
        text = await InspectService(storage=YAMLStorage(base_dir=str(tmp_path)), help_catalog=host_catalog()).inspect(
            reference="help:motley.x", entity_type="help", compact=True)
        assert "MOTLEYMARK" in text

    async def test_explicit_truncation_still_applies(self, tmp_path: Path) -> None:
        body = topic(CATALOG, "json_queries").body
        text = await InspectService(storage=YAMLStorage(base_dir=str(tmp_path))).inspect(
            reference="help:json_queries", entity_type="help", descriptions_max_chars=40)
        assert tail(body) not in text
        assert len(text) < len(body) // 2
        assert "truncated" in text

    @pytest.mark.parametrize("reference", ["help:json_queries", None], ids=["topic", "listing"])
    async def test_explicit_truncation_shortens_the_descriptions(self, tmp_path: Path, reference: str | None) -> None:
        text = await InspectService(storage=YAMLStorage(base_dir=str(tmp_path))).inspect(
            reference=reference, entity_type="help", format="json", descriptions_max_chars=5)
        assert topic(CATALOG, "json_queries").description not in text

    async def test_a_json_batch_carries_every_body(self, tmp_path: Path) -> None:
        text = await InspectService(storage=YAMLStorage(base_dir=str(tmp_path))).inspect(
            reference=["help:intro", "help:time"], entity_type="help", format="json")
        items = json.loads(text)
        assert isinstance(items, list)
        assert len(items) == 2
        assert tail(topic(CATALOG, "intro").body) in "\n".join(json_strings(items[0]))
        assert tail(topic(CATALOG, "time").body) in "\n".join(json_strings(items[1]))

    async def test_other_memories_stay_compact(self, tmp_path: Path) -> None:
        storage = YAMLStorage(base_dir=str(tmp_path))
        await storage.save_memory(id="kb.note", learning="First paragraph.\n\nSECOND PARAGRAPH BODY.",
                                  description="One line.", entities=[])
        text = await InspectService(storage=storage).inspect(reference="memory:kb.note", entity_type="memory")
        assert "One line." in text
        assert "SECOND PARAGRAPH BODY." not in text

    async def test_the_listing_follows_the_catalog(self, tmp_path: Path) -> None:
        text = await InspectService(storage=YAMLStorage(base_dir=str(tmp_path)), help_catalog=host_catalog()).inspect(
            reference=None, entity_type="help")
        assert in_order(text, [*(f"help:{i}" for i in BUILTIN_IDS), "help:motley.x"]), text


# --------------------------------------------------------------------------- #
# The deprecated spelling memory:help.<topic>
# --------------------------------------------------------------------------- #
class TestDeprecatedSpelling:
    @pytest.mark.parametrize("entity_type", ["memory", "help"])
    async def test_the_old_spelling_is_inspected(self, tmp_path: Path, entity_type: str) -> None:
        with recorded():
            text = await mcp_call(YAMLStorage(base_dir=str(tmp_path)), "inspect", reference="memory:help.intro",
                                  entity_type=entity_type)
        assert tail(topic(CATALOG, "intro").body) in text
        assert _deprecation_names(text, "help:intro"), text

    async def test_the_old_spelling_in_a_batch(self, tmp_path: Path) -> None:
        with recorded():
            text = await mcp_call(YAMLStorage(base_dir=str(tmp_path)), "inspect",
                                  reference=["memory:help.time", "memory:help.queries"], entity_type="memory")
        assert in_order(text, [tail(topic(CATALOG, "time").body), tail(topic(CATALOG, "json_queries").body)]), text

    async def test_a_user_memory_named_like_help(self, tmp_path: Path) -> None:
        storage = YAMLStorage(base_dir=str(tmp_path))
        await storage.save_memory(id="help.mynotes", learning="My own notes about MYNOTESMARK.", entities=[])
        with recorded() as caught:
            text = await mcp_call(storage, "inspect", reference="memory:help.mynotes", entity_type="memory",
                                  compact=False)
        assert "MYNOTESMARK" in text
        assert "deprecated" not in text
        assert not [w for w in caught if "help" in str(w.message)]
