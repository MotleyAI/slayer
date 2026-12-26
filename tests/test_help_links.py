"""Help topics link each other, checked when a catalog is composed; inspect lists a topic's links and reads a section.

Spec: help/links-and-sections › The built-in catalog composes; › A broken link refuses the catalog; › The intro's links;
› A memory linking help under a Cypher filter. search/sections › Reading a section; › An unknown anchor (help topics).
"""

from __future__ import annotations

import asyncio
import json
import re
from pathlib import Path

import pytest

from slayer.help import HelpCatalog, HelpTopic, builtin_catalog
from slayer.memories.service import MemoryService
from slayer.search import graph as search_graph
from slayer.search.service import SearchService
from slayer.storage.yaml_storage import YAMLStorage
from tests._deprecated_input_helpers import recorded
from tests._help_fixtures import BUILTIN_IDS, inspect_on, topic, warehouse

CATALOG = builtin_catalog()
LINK = re.compile(r"\]\(<?(help:[\w.]+(?:#[\w-]+)?)>?")
MEMORY_ID = "kb.links"
PAID = "warehouse.orders.amount_paid"
#: The backticked ``help:<topic>`` cross-references each built-in topic held before they became links.
BACKTICKED_TODAY: dict[str, set[str]] = {
    "intro": {"help:aggregations", "help:datasets", "help:queries", "help:relationships", "help:time",
              "help:transforms", "help:workflow"},
}


def _host(body: str, *, topic_id: str = "motley.links") -> HelpCatalog:
    return CATALOG.compose(extra=[HelpTopic(id=topic_id, description="Host topic.", body=body)])


@pytest.fixture
def store(tmp_path: Path) -> YAMLStorage:
    return asyncio.run(warehouse(tmp_path / "store"))


# --------------------------------------------------------------------------- #
# Composition
# --------------------------------------------------------------------------- #
class TestComposition:
    def test_the_builtin_catalog_composes(self) -> None:
        assert CATALOG.compose().ids == list(BUILTIN_IDS)

    def test_the_intro_links_aggregations(self) -> None:
        assert "help:aggregations" in LINK.findall(topic(CATALOG, "intro").body)

    @pytest.mark.parametrize(("topic_id", "linked"), list(BACKTICKED_TODAY.items()))
    def test_each_backticked_reference_becomes_a_link(self, topic_id: str, linked: set[str]) -> None:
        links = {m.split("#", 1)[0] for m in LINK.findall(topic(CATALOG, topic_id).body)}
        assert linked <= links, sorted(linked - links)

    def test_every_builtin_cross_reference_is_a_link(self) -> None:
        for t in CATALOG.topics:
            bare = re.findall(r"`help:[\w.]+`", t.body)
            assert not [b for b in bare if not b.startswith("`help:<")], (t.id, bare)

    @pytest.mark.parametrize(("body", "link"), [
        pytest.param("See [nope](help:nope).", "help:nope", id="unknown-topic"),
        pytest.param("See [ranges](help:time#nowhere).", "help:time#nowhere", id="unknown-anchor"),
        pytest.param("See [orders](shop.orders).", "shop.orders", id="not-a-help-topic"),
    ])
    def test_a_broken_link_refuses_the_catalog(self, body: str, link: str) -> None:
        with pytest.raises(ValueError) as caught:
            _host(body)
        assert "motley.links" in str(caught.value)
        assert link in str(caught.value)

    def test_a_broken_link_in_an_override_refuses_the_catalog(self) -> None:
        intro = topic(CATALOG, "intro")
        broken = HelpTopic(id="intro", description=intro.description, body=f"{intro.body}\n\n[x](help:nope)\n")
        with pytest.raises(ValueError) as caught:
            CATALOG.compose(override={"intro": broken})
        assert "intro" in str(caught.value)
        assert "help:nope" in str(caught.value)

    def test_valid_links_compose(self) -> None:
        catalog = _host("## Setup\n\nSee [ranges](help:time#date_range), [time](help:time), [below](#setup), "
                        "[docs](https://example.com/x) and [host](help:motley.links).\n")
        assert "motley.links" in catalog.ids

    def test_a_host_topic_may_link_another_host_topic(self) -> None:
        catalog = CATALOG.compose(extra=[
            HelpTopic(id="motley.a", description="A.", body="See [b](help:motley.b)."),
            HelpTopic(id="motley.b", description="B.", body="See [a](help:motley.a)."),
        ])
        assert {"motley.a", "motley.b"} <= set(catalog.ids)


# --------------------------------------------------------------------------- #
# inspect lists linked topics
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("surface", ["service", "mcp", "rest", "client"])
class TestLinkedTopics:
    def test_markdown_lists_the_linked_topics(self, store: YAMLStorage, surface: str) -> None:
        text = inspect_on(surface, store, reference="help:intro", entity_type="help")
        body_end = text.find(topic(CATALOG, "intro").body.strip()[-60:])
        assert body_end >= 0, text
        linked = text[body_end:]
        assert "Linked entities" in linked, text
        assert "`help:aggregations`" in linked
        assert topic(CATALOG, "aggregations").description in linked

    def test_json_lists_the_linked_topics(self, store: YAMLStorage, surface: str) -> None:
        payload = json.loads(inspect_on(surface, store, reference="help:intro", entity_type="help", format="json"))
        entries = {e["id"]: e for e in payload["linked_entities"]}
        assert entries["help:aggregations"]["kind"] == "help"
        assert entries["help:aggregations"]["description"] == topic(CATALOG, "aggregations").description
        assert entries["help:aggregations"]["dangling"] is False


# --------------------------------------------------------------------------- #
# Reading a help section
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("surface", ["service", "mcp"])
class TestHelpSection:
    def test_reading_a_section(self, store: YAMLStorage, surface: str) -> None:
        text = inspect_on(surface, store, reference="help:time#date_range", entity_type="help")
        assert "## date_range" in text, text
        assert "## Time zones" not in text
        assert "## Time points" not in text

    def test_an_unknown_anchor(self, store: YAMLStorage, surface: str) -> None:
        text = inspect_on(surface, store, reference="help:time#nowhere", entity_type="help")
        assert "nowhere" in text
        assert "date_range" in text
        assert "time-zones" in text


# --------------------------------------------------------------------------- #
# Help links stay out of the search graph
# --------------------------------------------------------------------------- #
@pytest.fixture
async def linked_store(tmp_path: Path) -> YAMLStorage:
    if not search_graph.is_available():
        pytest.skip("the graph extra is not installed")
    storage = await warehouse(tmp_path / "store")
    await MemoryService(storage=storage).save_memory(
        id=MEMORY_ID, linked_entities=["warehouse.customers"],
        learning=f"Look back with [ranges](help:time) over [paid]({PAID}) amounts.")
    return storage


class TestGraph:
    async def test_the_graph_holds_no_help_node(self, linked_store: YAMLStorage) -> None:
        mentioned = await search_graph.get_filtered_ids(
            "MATCH (m:Memory)-[:MENTIONS]->(n) RETURN n.id AS id", linked_store)
        assert {PAID, "warehouse.customers"} <= mentioned
        assert not [i for i in mentioned if i.startswith("help:")]

    async def test_a_cypher_filter_selects_no_help_hit(self, linked_store: YAMLStorage) -> None:
        cypher = f"MATCH (m:Memory)-[:MENTIONS]->(f:DatasetField {{id: '{PAID}'}}) RETURN m.id AS id"
        with recorded():
            response = await SearchService(storage=linked_store).search(
                question="look back date range paid amounts", kinds=["memory", "help"], cypher_filter=cypher)
        assert MEMORY_ID in [h.id for h in response.results]
        assert "help" not in {h.kind for h in response.results}


def test_an_escaped_destination_composes() -> None:
    catalog = _host("## A_b\n\nSee [this](help:motley\\.links#a\\_b) and [here](#a\\_b).")
    assert "motley.links" in catalog.ids
