"""A help catalog has a flavour; the shape topics are renamed with their old ids and retired anchors still resolving;
shared topics show their examples in the catalog's flavour.

Spec: help/topics › Help topics are a read-only kind served from a catalog; › Surfaces serve the catalog they are
given; › Renamed topics and sections keep resolving; › Shared topics show their examples in the catalog's flavour.
"""

from __future__ import annotations

import json
import warnings
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from slayer.api.server import create_app
from slayer.core.markdown import section_anchors, section_subtree
from slayer.help import HelpTopic, builtin_catalog, help_links
from slayer.help.catalog import RETIRED_ANCHORS, RETIRED_TOPIC_IDS
from slayer.mcp.server import create_mcp_server
from slayer.storage.yaml_storage import YAMLStorage
from tests._help_fixtures import topic
from tests._mcp_flavours import (
    FLAVOURS,
    NINE_TOPICS,
    SHARED_TOPICS,
    call,
    catalog,
    fences,
    flavoured_server,
    query_object_fences,
    statement_fences,
    without_fences,
)

RENAMES = {"queries": "json_queries", "sql": "sql_queries"}
#: Every section anchor of the built-in topics before the rewrite, so a stored link to any of them still resolves.
ANCHORS_BEFORE: dict[str, tuple[str, ...]] = {
    "intro": ("deep-dives", "judgment-calls-the-tool-docs-cant-make-for-you", "slayer--conceptual-help"),
    "datasets": ("dataset-filters", "datasets", "fields", "keys", "other-settings", "relationships",
                 "result-keys-and-query-backed-datasets", "saved-metrics-and-custom-aggregations",
                 "semantic-models-and-model-scoped-metrics", "source"),
    "workflow": ("building-and-verifying", "connecting-a-database", "discovery", "error-decoder", "filter-literals",
                 "method", "workflow"),
    "aggregations": ("aggregations", "catalogue", "empty-input", "expressions-and-booleans", "nesting",
                     "partition_by", "result-names", "window"),
    "transforms": ("catalogue", "limits", "ranking", "time-axis", "transforms"),
    "time": ("date_range", "time", "time-buckets", "time-of-day", "time-points", "time-zones"),
    "relationships": ("aggregating-joined-fields", "choosing-the-root", "patterns",
                      "relationships-and-the-population"),
    "queries": ("concept-queries", "debugging", "functions", "joined-population", "names", "queries", "rows",
                "shapes", "stages", "variables"),
    "sql": ("conformance", "rows", "slayer-sql", "values", "when-to-use-it", "worth-knowing"),
}


def _deprecations(payload: Any) -> list[str]:
    """The text of each deprecation warning of a JSON reply."""
    found = (payload.get("warnings") or []) if isinstance(payload, dict) else []
    texts = [w if isinstance(w, str) else json.dumps(w) for w in found]
    return [t for t in texts if "deprecated" in t.lower()]


def _destination(old_topic: str, anchor: str) -> tuple[str, str]:
    new_topic = RENAMES.get(old_topic, old_topic)
    return new_topic, RETIRED_ANCHORS.get((new_topic, anchor), anchor)


# --------------------------------------------------------------------------- #
# A catalog's flavour
# --------------------------------------------------------------------------- #
class TestCatalogFlavour:
    @pytest.mark.parametrize("flavour", FLAVOURS)
    def test_nine_topics_in_order(self, flavour: str) -> None:
        assert tuple(catalog(flavour).ids) == NINE_TOPICS

    def test_the_default_flavour_is_json(self) -> None:
        assert str(builtin_catalog().flavor) == str(builtin_catalog(flavor="json").flavor)
        assert "json" in str(builtin_catalog().flavor)

    @pytest.mark.parametrize("flavour", FLAVOURS)
    def test_a_catalog_records_its_flavour(self, flavour: str) -> None:
        assert flavour in str(catalog(flavour).flavor)

    @pytest.mark.parametrize("shape", ["json_queries", "sql_queries"])
    def test_the_shape_topics_are_the_same_in_both_flavours(self, shape: str) -> None:
        assert topic(catalog("json"), shape).body == topic(catalog("sql"), shape).body

    def test_compose_keeps_the_flavour(self) -> None:
        extra = HelpTopic(id="motley.x", description="Host topic.", body="Decks in {{product}}.")
        composed = builtin_catalog(flavor="sql", context={"product": "Motley"}).compose(
            override={"time": HelpTopic(id="time", description="Host time.", body="Host time.")}, extra=[extra])
        assert composed.flavor == catalog("sql").flavor
        assert composed.ids == [*NINE_TOPICS, "motley.x"]
        assert all("{{product}}" not in t.body for t in composed.topics)

    @pytest.mark.parametrize("factory", ["mcp", "rest"])
    def test_a_factory_refuses_a_catalog_of_another_flavour(self, tmp_path: Path, factory: str) -> None:
        storage = YAMLStorage(base_dir=str(tmp_path))
        build = create_mcp_server if factory == "mcp" else create_app
        json_catalog = catalog("json")
        with pytest.raises(ValueError) as raised:  # noqa: PT011 — the message is asserted
            build(storage=storage, flavor="sql", help_catalog=json_catalog)
        assert "sql" in str(raised.value)
        assert "json" in str(raised.value)

    async def test_a_server_without_a_catalog_serves_its_flavours(self, tmp_path: Path) -> None:
        server = flavoured_server(YAMLStorage(base_dir=str(tmp_path)), flavor="sql")
        try:
            text = await call(server, "inspect", reference="help:time", entity_type="help")
        finally:
            await getattr(server, "_slayer_engine").aclose()
        assert statement_fences(text)
        assert query_object_fences(text) == []

    def test_serve_serves_its_flavours_catalog_on_rest(self, tmp_path: Path) -> None:
        app = create_app(storage=YAMLStorage(base_dir=str(tmp_path)), flavor="sql")
        with TestClient(app) as client:
            response = client.post("/inspect", json={"reference": "help:time", "entity_type": "help"})
        assert response.status_code == 200, response.text
        assert statement_fences(response.json()["result"])
        assert query_object_fences(response.json()["result"]) == []


# --------------------------------------------------------------------------- #
# Renamed topics and sections
# --------------------------------------------------------------------------- #
class TestRenames:
    def test_the_retired_topic_ids(self) -> None:
        assert dict(RETIRED_TOPIC_IDS) == RENAMES

    @pytest.mark.parametrize(("old", "new"), sorted(RENAMES.items()))
    @pytest.mark.parametrize("flavour", FLAVOURS)
    async def test_an_old_id_is_inspected(self, tmp_path: Path, flavour: str, old: str, new: str) -> None:
        server = flavoured_server(YAMLStorage(base_dir=str(tmp_path)), flavor=flavour)
        try:
            payload = json.loads(await call(server, "inspect", reference=f"help:{old}", entity_type="help",
                                            format="json"))
        finally:
            await getattr(server, "_slayer_engine").aclose()
        assert topic(catalog(flavour), new).body.strip()[-60:] in json.dumps(payload)
        notes = _deprecations(payload)
        assert notes, payload
        assert any(new in note for note in notes), notes

    @pytest.mark.parametrize(("old", "new"), sorted(RENAMES.items()))
    def test_the_catalog_lookup_reads_an_old_id(self, old: str, new: str) -> None:
        assert catalog("json").require(f"help:{old}").id == new

    async def test_search_entities_read_an_old_id(self, tmp_path: Path) -> None:
        server = flavoured_server(YAMLStorage(base_dir=str(tmp_path)))
        try:
            payload = json.loads(await call(server, "search", entities=["help:queries"], kinds=["help"]))
        finally:
            await getattr(server, "_slayer_engine").aclose()
        assert any(hit["id"].startswith("help:json_queries") for hit in payload["results"]), payload
        assert any("json_queries" in note for note in _deprecations(payload)), payload

    async def test_a_memory_linking_an_old_id_is_stored_under_the_new(self, tmp_path: Path) -> None:
        storage = YAMLStorage(base_dir=str(tmp_path))
        server = flavoured_server(storage)
        try:
            payload = json.loads(await call(server, "save_memory", learning="See [shapes](help:queries).",
                                            id="kb.shapes"))
        finally:
            await getattr(server, "_slayer_engine").aclose()
        assert any("json_queries" in note for note in _deprecations(payload)), payload
        stored = await storage.get_memory("kb.shapes")
        assert stored is not None
        assert "help:json_queries" in stored.learning
        assert "help:queries)" not in stored.learning

    def test_a_host_overrides_an_old_id(self) -> None:
        override = HelpTopic(id="queries", description="Host shapes.", body="Host shapes body.")
        served = catalog("json")
        with pytest.warns((DeprecationWarning, FutureWarning), match="json_queries"):
            composed = served.compose(override={"queries": override})
        assert composed.ids == list(NINE_TOPICS)
        assert topic(composed, "json_queries").body == "Host shapes body."

    @pytest.mark.parametrize("keys", [("queries", "json_queries"), ("json_queries", "queries")])
    def test_two_overrides_of_one_topic_are_refused(self, keys: tuple[str, str]) -> None:
        override = {k: HelpTopic(id=k, description="Host shapes.", body="Host shapes body.") for k in keys}
        served = catalog("json")
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            with pytest.raises(ValueError, match="json_queries"):
                served.compose(override=override)

    @pytest.mark.parametrize("link", ["help:queries", "help:sql#rows"])
    def test_a_host_topic_linking_an_old_name_warns(self, link: str) -> None:
        extra = HelpTopic(id="motley.x", description="Host topic.", body=f"See [shapes]({link}).")
        served = catalog("sql")
        with pytest.warns((DeprecationWarning, FutureWarning), match="_queries"):
            served.compose(extra=[extra])

    def test_a_host_topic_linking_an_old_id_resolves(self) -> None:
        extra = HelpTopic(id="motley.x", description="Host topic.", body="See [shapes](help:sql#rows).")
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            composed = catalog("sql").compose(extra=[extra])
        assert [t.id for t in help_links(topic(composed, "motley.x"), catalog=composed)] == ["sql_queries"]

    @pytest.mark.parametrize("flavour", FLAVOURS)
    def test_every_retired_name_has_a_destination(self, flavour: str) -> None:
        served = catalog(flavour)
        for old, new in RETIRED_TOPIC_IDS.items():
            assert served.get(new) is not None, old
        for (topic_id, old_anchor), new_anchor in RETIRED_ANCHORS.items():
            assert new_anchor in section_anchors(topic(served, topic_id).body), (topic_id, old_anchor)

    @pytest.mark.parametrize("flavour", FLAVOURS)
    def test_every_anchor_before_the_rewrite_still_resolves(self, flavour: str) -> None:
        served = catalog(flavour)
        lost = []
        for old_topic, anchors in ANCHORS_BEFORE.items():
            for anchor in anchors:
                new_topic, new_anchor = _destination(old_topic, anchor)
                if new_anchor not in section_anchors(topic(served, new_topic).body):
                    lost.append(f"help:{old_topic}#{anchor}")
        assert lost == []

    async def test_a_retired_anchor_is_inspected(self, tmp_path: Path) -> None:
        retired = [(t, a) for t, anchors in ANCHORS_BEFORE.items() for a in anchors
                   if (RENAMES.get(t, t), a) in RETIRED_ANCHORS]
        if not retired:
            pytest.skip("the rewrite retired no anchor")
        server = flavoured_server(YAMLStorage(base_dir=str(tmp_path)))
        try:
            for old_topic, anchor in retired:
                new_topic, new_anchor = _destination(old_topic, anchor)
                payload = json.loads(await call(server, "inspect", reference=f"help:{old_topic}#{anchor}",
                                                entity_type="help", format="json"))
                section = section_subtree(topic(catalog("json"), new_topic).body, new_anchor)
                assert section is not None, (new_topic, new_anchor)
                assert payload["text"].strip() == section.strip(), (old_topic, anchor)
                assert _deprecations(payload), (old_topic, anchor)
        finally:
            await getattr(server, "_slayer_engine").aclose()

    async def test_a_retired_anchor_reads_only_its_new_section(self, tmp_path: Path) -> None:
        server = flavoured_server(YAMLStorage(base_dir=str(tmp_path)))
        try:
            payload = json.loads(await call(server, "inspect", reference="help:sql#worth-knowing",
                                            entity_type="help", format="json"))
        finally:
            await getattr(server, "_slayer_engine").aclose()
        assert "## Grouping, time and windows" in payload["text"]
        assert "## PER and WITH FILL" not in payload["text"]

    async def test_inspecting_a_host_topic_linking_an_old_name_warns(self, tmp_path: Path) -> None:
        extra = HelpTopic(id="motley.x", description="Host topic.", body="See [shapes](help:queries).")
        with warnings.catch_warnings():
            warnings.simplefilter("ignore")
            composed = catalog("json").compose(extra=[extra])
        server = flavoured_server(YAMLStorage(base_dir=str(tmp_path)), help_catalog=composed)
        try:
            payload = json.loads(await call(server, "inspect", reference="help:motley.x", entity_type="help",
                                            format="json"))
        finally:
            await getattr(server, "_slayer_engine").aclose()
        assert any("help:json_queries" in w for w in _deprecations(payload)), payload

    def test_a_new_link_to_an_unknown_anchor_is_refused(self) -> None:
        extra = HelpTopic(id="motley.x", description="Host topic.", body="See [x](help:time#nowhere).")
        served = catalog("json")
        with pytest.raises(ValueError, match="nowhere"):
            served.compose(extra=[extra])

    async def test_a_stored_link_to_an_unknown_anchor_reads_as_the_listing(self, tmp_path: Path) -> None:
        server = flavoured_server(YAMLStorage(base_dir=str(tmp_path)))
        try:
            text = await call(server, "inspect", reference="help:time#nowhere", entity_type="help")
        finally:
            await getattr(server, "_slayer_engine").aclose()
        assert "nowhere" in text
        assert all(anchor in text for anchor in section_anchors(topic(catalog("json"), "time").body))


# --------------------------------------------------------------------------- #
# Shared topics show their flavour's examples
# --------------------------------------------------------------------------- #
class TestSharedTopics:
    @pytest.mark.parametrize("topic_id", SHARED_TOPICS)
    def test_one_language_per_catalog(self, topic_id: str) -> None:
        json_body = topic(catalog("json"), topic_id).body
        sql_body = topic(catalog("sql"), topic_id).body
        assert statement_fences(json_body) == [], topic_id
        assert query_object_fences(sql_body) == [], topic_id

    @pytest.mark.parametrize("topic_id", SHARED_TOPICS)
    def test_the_text_outside_the_examples_is_the_same(self, topic_id: str) -> None:
        json_body = topic(catalog("json"), topic_id).body
        sql_body = topic(catalog("sql"), topic_id).body
        assert without_fences(json_body) == without_fences(sql_body), topic_id
        assert len(fences(json_body)) == len(fences(sql_body)), topic_id

    def test_the_shared_topics_hold_examples_in_both_languages(self) -> None:
        assert any(query_object_fences(topic(catalog("json"), t).body) for t in SHARED_TOPICS)
        assert any(statement_fences(topic(catalog("sql"), t).body) for t in SHARED_TOPICS)
