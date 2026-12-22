"""Every ``inspect`` lists the memories that reference the inspected entity.

Spec: memories/learnings › An inspect lists the memories that reference the inspected entity; › Compact views preview
each memory and full views show it; › A query memory's full entry shows its query; › Learnings are the same on every
inspect surface; › A memory's inspect shows its query.
"""

from __future__ import annotations

import asyncio
import json
import re
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from slayer.api.server import create_app
from slayer.client.slayer_client import SlayerClient
from slayer.core.query import QueryMetric, SlayerQuery
from slayer.help import builtin_catalog
from slayer.inspect.truncation import truncate_description
from slayer.inspect.service import InspectService
from slayer.search.service import SearchService
from slayer.storage.access_filtered import AccessFilteredStorage
from slayer.storage.yaml_storage import YAMLStorage
from tests._cli_inprocess import run_cli_in_process
from tests._deprecated_input_helpers import recorded
from tests._dev2474_fixtures import FLIGHTS, FLIGHTS_DS, FLIGHTS_MAPPING, flights_store
from tests._help_fixtures import mcp_call
from tests._learnings_fixtures import (
    AMOUNT,
    STATUS,
    batch_blocks,
    inspect,
    learnings_block,
    listed,
    listed_order,
    one_entity,
    save,
    seed,
)

FORMATS = ("markdown", "json")
SEVEN_TEXT = "amount is in cents.\n\nDivide by 100."
#: (reference, entity_type, {memory id: matched entities}) of the tagged store.
KINDS = [
    ("shop.orders.amount", "field", {"t-field": [AMOUNT]}),
    ("shop.orders.revenue", "metric", {"t-metric": ["shop.orders.revenue"]}),
    ("shop.orders.p90", "aggregation", {"t-agg": ["shop.orders.p90"]}),
    ("arpu", "metric", {"t-scoped": ["shop.arpu"]}),
    ("shop.orders", "dataset", {"t-dataset": ["shop.orders"], "t-field": [AMOUNT],
                                "t-metric": ["shop.orders.revenue"], "t-agg": ["shop.orders.p90"]}),
    ("shop", "datasource", {"t-ds": ["shop"]}),
    ("memory:notes", "memory", {"t-memory": ["memory:notes"]}),
    ("help:time", "help", {"t-help": ["help:time"]}),
]


@pytest.fixture
async def storage(tmp_path: Path) -> YAMLStorage:
    store = YAMLStorage(base_dir=str(tmp_path / "store"))
    await seed(store)
    return store


@pytest.fixture
async def tagged(storage: YAMLStorage) -> YAMLStorage:
    """One memory tagged with each kind of entity, plus memory ``notes``."""
    await save(storage, learning="# Intro\n\nNotes body.", linked_entities=["shop.customers"], id="notes")
    for memory_id, entity in (("t-field", AMOUNT), ("t-metric", "shop.orders.revenue"), ("t-agg", "shop.orders.p90"),
                              ("t-dataset", "shop.orders"), ("t-ds", "shop"), ("t-memory", "memory:notes"),
                              ("t-help", "help:time")):
        await save(storage, learning=f"About {entity}.", linked_entities=[entity], id=memory_id)
    # Stored directly: saving a model-scoped metric tag is memories/links' (test_memory_model_scoped_references.py).
    await storage.save_memory(learning="About shop.arpu.", entities=["shop.arpu"], id="t-scoped")
    return storage


def _query(metric: str) -> SlayerQuery:
    return SlayerQuery(population="orders", metrics=[QueryMetric(metric=metric)])


async def _search_query(storage: YAMLStorage, memory_id: str, *, entity: str) -> Any:
    """The ``query`` of memory ``memory_id``'s ``search`` hit, as the response serializes it."""
    response = await SearchService(storage=storage).search(entities=[entity])
    payload = json.loads(response.model_dump_json())
    [hit] = [h for h in payload["results"] if h["kind"] == "memory" and h["id"] == memory_id]
    assert hit["query"] is not None
    return hit["query"]


def _json_blocks(markdown: str) -> list[Any]:
    return [json.loads(b) for b in re.findall(r"```json\n(.*?)\n```", markdown, re.DOTALL)]


# --------------------------------------------------------------------------- #
# An inspect lists the memories that reference the inspected entity
# --------------------------------------------------------------------------- #
class TestWhichMemories:
    @pytest.mark.parametrize("batch", [False, True], ids=["single", "batch"])
    @pytest.mark.parametrize("compact", [True, False], ids=["compact", "full"])
    @pytest.mark.parametrize("fmt", FORMATS)
    @pytest.mark.parametrize(("reference", "entity_type", "expected"), KINDS, ids=[k[0] for k in KINDS])
    async def test_each_kind_lists_the_memory_tagged_with_it(
        self, tagged: YAMLStorage, reference: str, entity_type: str, expected: dict[str, list[str]], fmt: str,
        compact: bool, batch: bool,
    ) -> None:
        with recorded():
            out = await inspect(tagged, [reference] if batch else reference, entity_type, compact=compact, format=fmt)
        assert listed(one_entity(out, fmt=fmt, batch=batch), fmt=fmt) == expected

    @pytest.mark.parametrize("fmt", FORMATS)
    async def test_a_siblings_memory_is_not_listed(self, storage: YAMLStorage, fmt: str) -> None:
        await save(storage, learning="Status codes.", linked_entities=[STATUS], id="sib")
        assert listed(await inspect(storage, AMOUNT, "field", format=fmt), fmt=fmt) == {}

    @pytest.mark.parametrize("fmt", FORMATS)
    async def test_a_memory_linked_in_the_text_is_listed(self, storage: YAMLStorage, fmt: str) -> None:
        await save(storage, learning="See [amount](shop.orders.amount).", id="linked")
        assert listed(await inspect(storage, AMOUNT, "field", format=fmt), fmt=fmt) == {"linked": [AMOUNT]}

    @pytest.mark.parametrize("compact", [True, False], ids=["compact", "full"])
    @pytest.mark.parametrize("fmt", FORMATS)
    async def test_a_query_memory_is_listed_by_its_text_links_only(self, storage: YAMLStorage, fmt: str,
                                                                    compact: bool) -> None:
        await save(storage, learning="Status mix. See [amount](orders.amount).",
                   linked_entities=_query("count(orders.status)"), id="q")
        assert listed(await inspect(storage, STATUS, "field", format=fmt, compact=compact), fmt=fmt) == {}
        assert listed(await inspect(storage, AMOUNT, "field", format=fmt, compact=compact), fmt=fmt) == \
            {"q": [AMOUNT]}
        assert listed(await inspect(storage, "shop.orders", "dataset", format=fmt, compact=compact), fmt=fmt) == \
            {"q": [AMOUNT]}

    @pytest.mark.parametrize("compact", [True, False], ids=["compact", "full"])
    @pytest.mark.parametrize("fmt", FORMATS)
    async def test_a_query_memory_with_no_text_links_is_listed_nowhere(self, storage: YAMLStorage, fmt: str,
                                                                       compact: bool) -> None:
        await save(storage, learning="Totals.", linked_entities=_query("sum(orders.amount)"), id="q")
        assert listed(await inspect(storage, "shop.orders", "dataset", format=fmt, compact=compact), fmt=fmt) == {}
        assert listed(await inspect(storage, AMOUNT, "field", format=fmt, compact=compact), fmt=fmt) == {}

    @pytest.mark.parametrize("fmt", FORMATS)
    async def test_a_memory_is_not_listed_on_its_own_inspect(self, storage: YAMLStorage, fmt: str) -> None:
        await save(storage, learning="B.", linked_entities=["shop.customers"], id="b")
        await save(storage, learning="A.", linked_entities=["shop.customers"], id="a")
        await save(storage, learning="A.", linked_entities=["memory:a", "memory:b"], id="a")
        await save(storage, learning="C.", linked_entities=["memory:a"], id="c")
        assert listed(await inspect(storage, "memory:a", "memory", format=fmt), fmt=fmt) == {"c": ["memory:a"]}
        assert listed(await inspect(storage, "memory:b", "memory", format=fmt), fmt=fmt) == {"a": ["memory:b"]}

    @pytest.mark.parametrize("fmt", FORMATS)
    @pytest.mark.parametrize(("reference", "entity_type"),
                             [("help:time", "help"), ("time", "help"), ("memory:help.time", "memory")])
    async def test_every_spelling_of_a_help_topic_lists_its_memories(self, storage: YAMLStorage, reference: str,
                                                                     entity_type: str, fmt: str) -> None:
        await save(storage, learning="Windows: see [time](help:time).", id="tz")
        with recorded():
            out = await inspect(storage, reference, entity_type, format=fmt)
        assert listed(out, fmt=fmt) == {"tz": ["help:time"]}

    @pytest.mark.parametrize("fmt", FORMATS)
    async def test_views_that_list_no_memories(self, storage: YAMLStorage, fmt: str) -> None:
        await save(storage, learning="# Intro\n\nNotes body.", linked_entities=["shop.customers"], id="notes")
        await save(storage, learning="VIEWMARK.", linked_entities=["shop.orders", "shop.payroll", "shop"], id="v")
        views = [("shop.kpis", "semantic_model", True), ("memory:notes#intro", "memory", True),
                 *((None, kind, compact) for kind in ("dataset", "datasource") for compact in (True, False))]
        for reference, entity_type, compact in views:
            out = await inspect(storage, reference, entity_type, format=fmt, compact=compact)
            assert "VIEWMARK" not in out, (reference, entity_type, compact)
            assert "memory:v" not in out, (reference, entity_type, compact)
            assert "learnings" not in out.lower(), (reference, entity_type, compact)
        full = await inspect(storage, "shop", "datasource", format=fmt, compact=False)
        assert listed(full, fmt=fmt) == {"v": ["shop"]}
        assert full.count("memory:v" if fmt == "markdown" else '"id": "v"') == 1
        assert full.lower().count("learnings") == 1

    @pytest.mark.parametrize("fmt", FORMATS)
    async def test_ontologies_and_mappings_list_no_memories(self, tmp_path: Path, fmt: str) -> None:
        store = await flights_store("yaml", tmp_path)
        await store.save_memory(learning="FLIGHTMARK.", entities=[FLIGHTS_DS], id="f")
        for reference, entity_type in ((FLIGHTS, "ontology"), (FLIGHTS_MAPPING, "ontology_mapping")):
            for compact in (True, False):
                out = await inspect(store, reference, entity_type, format=fmt, compact=compact)
                assert "FLIGHTMARK" not in out, (reference, compact)
                assert "learnings" not in out.lower(), (reference, compact)

    @pytest.mark.parametrize("fmt", FORMATS)
    async def test_the_access_view_decides(self, storage: YAMLStorage, fmt: str) -> None:
        await save(storage, learning="Salaries.", linked_entities=["shop.payroll.salary"], id="m1")
        await save(storage, learning="Orders; compare [salary](shop.payroll.salary).",
                   linked_entities=["shop.orders"], id="m2")
        payroll = await storage.get_dataset("payroll", data_source="shop")
        assert payroll is not None
        await storage.save_dataset(payroll.model_copy(update={"access_tags": ["hr"]}))
        view = AccessFilteredStorage(storage, tags={"fin"}, bypass=False)
        for compact in (True, False):
            out = await inspect(view, "shop.orders", "dataset", format=fmt, compact=compact)
            assert listed(out, fmt=fmt) == {"m2": ["shop.orders"]}

    @pytest.mark.parametrize("compact", [True, False], ids=["compact", "full"])
    @pytest.mark.parametrize("fmt", FORMATS)
    async def test_a_withheld_query_leaves_its_tags_implicit(self, storage: YAMLStorage, fmt: str,
                                                             compact: bool) -> None:
        payroll_query = SlayerQuery(population="payroll", metrics=[QueryMetric(metric="sum(payroll.salary)")])
        await storage.save_memory(learning="Pay mix.", entities=["shop.orders", "shop.payroll"], query=payroll_query,
                                  id="q")
        payroll = await storage.get_dataset("payroll", data_source="shop")
        assert payroll is not None
        await storage.save_dataset(payroll.model_copy(update={"access_tags": ["hr"]}))
        view = AccessFilteredStorage(storage, tags={"fin"}, bypass=False)
        assert listed(await inspect(view, "shop.orders", "dataset", format=fmt, compact=compact), fmt=fmt) == {}

    @pytest.mark.parametrize("compact", [True, False], ids=["compact", "full"])
    @pytest.mark.parametrize("fmt", FORMATS)
    async def test_store_order(self, storage: YAMLStorage, fmt: str, compact: bool) -> None:
        for memory_id in ("s3", "s1", "s2"):
            await save(storage, learning=f"Note {memory_id}.", linked_entities=[AMOUNT], id=memory_id)
        expected = [m.id for m in await storage.list_memories(entities=[AMOUNT])]
        out = await inspect(storage, AMOUNT, "field", format=fmt, compact=compact)
        assert listed_order(out, fmt=fmt) == expected


# --------------------------------------------------------------------------- #
# Compact views preview each memory and full views show it
# --------------------------------------------------------------------------- #
class TestRendering:
    async def _seven(self, storage: YAMLStorage, *, description: str | None = "In cents") -> None:
        await save(storage, learning=SEVEN_TEXT, linked_entities=[AMOUNT], id="7", description=description)

    async def test_a_compact_field_inspect_previews_the_memory(self, storage: YAMLStorage) -> None:
        await self._seven(storage)
        markdown = await inspect(storage, AMOUNT, "field", num_rows=5)
        before_warnings, _, _ = markdown.partition("\n\n> Warning:")
        assert before_warnings.endswith("## Learnings (1)\n\n- **memory:7** (`shop.orders.amount`): In cents")
        payload = json.loads(await inspect(storage, AMOUNT, "field", format="json"))
        assert payload["learnings"] == [{"id": "7", "description": "In cents", "matched_entities": [AMOUNT]}]

    async def test_a_memory_without_a_description_previews_its_first_paragraph(self, storage: YAMLStorage) -> None:
        await self._seven(storage, description=None)
        assert learnings_block(await inspect(storage, AMOUNT, "field")).rstrip().endswith(
            "- **memory:7** (`shop.orders.amount`): amount is in cents.")
        payload = json.loads(await inspect(storage, AMOUNT, "field", format="json"))
        assert payload["learnings"][0]["description"] == "amount is in cents."

    async def test_a_long_first_paragraph_is_cut_only_by_descriptions_max_chars(self, storage: YAMLStorage) -> None:
        paragraph = "x" * 600
        await save(storage, learning=f"{paragraph}\n\nMore.", linked_entities=[AMOUNT], id="long")
        payload = json.loads(await inspect(storage, AMOUNT, "field", format="json", descriptions_max_chars=None))
        assert payload["learnings"][0]["description"] == paragraph

    @pytest.mark.parametrize(("learning", "description"), [("amount is\nin cents.\n\nMore.", None),
                                                           ("Body.", "amount is\nin cents.")],
                             ids=["first-paragraph", "description"])
    async def test_a_compact_preview_stays_on_one_line(self, storage: YAMLStorage, learning: str,
                                                       description: str | None) -> None:
        await save(storage, learning=learning, linked_entities=[AMOUNT], id="wrap", description=description)
        assert learnings_block(await inspect(storage, AMOUNT, "field")).rstrip().endswith(
            "- **memory:wrap** (`shop.orders.amount`): amount is in cents.")

    async def test_a_full_field_inspect_shows_the_memory_whole(self, storage: YAMLStorage) -> None:
        await self._seven(storage)
        markdown = await inspect(storage, AMOUNT, "field", compact=False)
        assert f"- **memory:7** (`shop.orders.amount`): {SEVEN_TEXT}" in learnings_block(markdown)
        payload = json.loads(await inspect(storage, AMOUNT, "field", compact=False, format="json"))
        assert payload["learnings"] == [{"id": "7", "learning": SEVEN_TEXT, "matched_entities": [AMOUNT]}]

    async def test_descriptions_max_chars_cuts_the_preview_and_the_body(self, storage: YAMLStorage) -> None:
        await self._seven(storage)
        compact = json.loads(await inspect(storage, AMOUNT, "field", format="json", descriptions_max_chars=5))
        full = json.loads(await inspect(storage, AMOUNT, "field", format="json", compact=False,
                                        descriptions_max_chars=5))
        assert compact["learnings"][0]["description"] == truncate_description(text="In cents", max_chars=5)
        assert full["learnings"][0]["learning"] == truncate_description(text=SEVEN_TEXT, max_chars=5)
        compact_md = learnings_block(await inspect(storage, AMOUNT, "field", descriptions_max_chars=5))
        full_md = learnings_block(await inspect(storage, AMOUNT, "field", compact=False, descriptions_max_chars=5))
        assert f": {truncate_description(text='In cents', max_chars=5)}" in compact_md
        assert f": {truncate_description(text=SEVEN_TEXT, max_chars=5)}" in full_md
        assert "Divide by 100." not in full_md

    @pytest.mark.parametrize("fmt", FORMATS)
    async def test_a_compact_dataset_lists_its_memories(self, storage: YAMLStorage, fmt: str) -> None:
        class _ExplodingEngine:
            def __getattr__(self, name: str) -> Any:
                raise AssertionError(f"engine.{name} must not be called by a compact dataset inspect")

        await self._seven(storage)
        out = await InspectService(storage=storage, engine=_ExplodingEngine(),  # type: ignore[arg-type]
                                   help_catalog=builtin_catalog()).inspect(
            reference="shop.orders", entity_type="dataset", format=fmt)
        assert listed(out, fmt=fmt) == {"7": [AMOUNT]}
        if fmt == "markdown":
            assert "## Learnings (1)" in out

    @pytest.mark.parametrize("compact", [True, False], ids=["compact", "full"])
    @pytest.mark.parametrize("fmt", FORMATS)
    @pytest.mark.parametrize(("sections", "shown"), [(["fields"], False), (["learnings"], True), (None, True)],
                             ids=["fields", "learnings", "none"])
    async def test_dataset_sections_decide_the_block(self, storage: YAMLStorage, sections: list[str] | None,
                                                     shown: bool, fmt: str, compact: bool) -> None:
        await self._seven(storage)
        out = await inspect(storage, "shop.orders", "dataset", format=fmt, compact=compact, sections=sections)
        assert listed(out, fmt=fmt) == ({"7": [AMOUNT]} if shown else {})
        if fmt == "json":
            assert ("learnings" in json.loads(out)) is shown
        else:
            assert ("## Learnings" in out) is shown

    @pytest.mark.parametrize("compact", [True, False], ids=["compact", "full"])
    async def test_no_matching_memory_no_block(self, storage: YAMLStorage, compact: bool) -> None:
        await save(storage, learning="Customers.", linked_entities=["shop.customers"], id="other")
        assert "## Learnings" not in await inspect(storage, AMOUNT, "field", compact=compact)
        assert "learnings" not in json.loads(await inspect(storage, AMOUNT, "field", compact=compact, format="json"))

    async def test_a_help_topic_shows_its_memories_in_full(self, storage: YAMLStorage) -> None:
        text = "Windows use [time](help:time).\n\nHELPSECOND paragraph."
        await save(storage, learning=text, id="tz", description="Time note.")
        assert f"- **memory:tz** (`help:time`): {text}" in learnings_block(await inspect(storage, "help:time", "help"))
        payload = json.loads(await inspect(storage, "help:time", "help", format="json"))
        assert payload["learnings"] == [{"id": "tz", "learning": text, "matched_entities": ["help:time"]}]


# --------------------------------------------------------------------------- #
# A query memory's full entry shows its query; a memory's inspect shows its query
# --------------------------------------------------------------------------- #
class TestQueries:
    async def _q(self, storage: YAMLStorage) -> Any:
        await save(storage, learning="Status mix. See [amount](orders.amount).",
                   linked_entities=_query("count(orders.status)"), id="q")
        return await _search_query(storage, "q", entity=AMOUNT)

    async def test_the_query_follows_the_memory(self, storage: YAMLStorage) -> None:
        expected = await self._q(storage)
        full = learnings_block(await inspect(storage, AMOUNT, "field", compact=False))
        entry_at = full.index("- **memory:q**")
        assert _json_blocks(full[entry_at:]) == [expected]
        payload = json.loads(await inspect(storage, AMOUNT, "field", compact=False, format="json"))
        assert payload["learnings"][0]["query"] == expected
        compact = await inspect(storage, AMOUNT, "field")
        assert "```json" not in compact
        compact_json = json.loads(await inspect(storage, AMOUNT, "field", format="json"))
        assert "query" not in compact_json["learnings"][0]

    async def test_the_full_memory_view_holds_its_query(self, storage: YAMLStorage) -> None:
        expected = await self._q(storage)
        full = await inspect(storage, "memory:q", "memory", compact=False)
        assert _json_blocks(full[:full.index("## Linked entities")]) == [expected]
        payload = json.loads(await inspect(storage, "memory:q", "memory", compact=False, format="json"))
        assert payload["query"] == expected
        assert "```json" not in await inspect(storage, "memory:q", "memory")
        assert "query" not in json.loads(await inspect(storage, "memory:q", "memory", format="json"))

    async def test_a_section_read_holds_no_query(self, storage: YAMLStorage) -> None:
        await save(storage, learning="# Mix\n\nStatus mix. See [amount](orders.amount).",
                   linked_entities=_query("count(orders.status)"), id="q")
        assert "```json" not in await inspect(storage, "memory:q#mix", "memory", compact=False)
        assert "query" not in json.loads(await inspect(storage, "memory:q#mix", "memory", compact=False,
                                                       format="json"))


# --------------------------------------------------------------------------- #
# Learnings are the same on every inspect surface
# --------------------------------------------------------------------------- #
def _inspect_on(surface: str, storage: YAMLStorage, *, references: list[str], fmt: str) -> str:
    """``inspect`` of ``references`` as fields on ``surface``; one reference is passed bare."""
    reference: str | list[str] = references[0] if len(references) == 1 else references
    args: dict[str, Any] = {"reference": reference, "entity_type": "field", "format": fmt}
    if surface == "mcp":
        return asyncio.run(mcp_call(storage, "inspect", **args))
    if surface == "rest":
        with TestClient(create_app(storage=storage)) as client:
            response = client.post("/inspect", json=args)
        assert response.status_code == 200, response.text
        return response.json()["result"]
    if surface == "cli":
        result = run_cli_in_process(["inspect", *references, "--type", "field", "--format", fmt,
                                     "--storage", storage.base_dir])
        assert result.returncode == 0, result.stderr
        return result.stdout
    return asyncio.run(SlayerClient(storage=storage).inspect(**args))


class TestSurfaces:
    @pytest.mark.parametrize("fmt", FORMATS)
    @pytest.mark.parametrize("surface", ["mcp", "rest", "cli", "client"])
    def test_every_surface_lists_the_memory(self, tmp_path: Path, surface: str, fmt: str) -> None:
        storage = YAMLStorage(base_dir=str(tmp_path / "store"))
        asyncio.run(seed(storage))
        asyncio.run(save(storage, learning="In cents.", linked_entities=[AMOUNT], id="cents"))
        assert listed(_inspect_on(surface, storage, references=[AMOUNT], fmt=fmt), fmt=fmt) == {"cents": [AMOUNT]}

    @pytest.mark.parametrize("fmt", FORMATS)
    @pytest.mark.parametrize("surface", ["mcp", "rest", "cli", "client"])
    def test_a_batch_lists_each_entitys_memories(self, tmp_path: Path, surface: str, fmt: str) -> None:
        storage = YAMLStorage(base_dir=str(tmp_path / "store"))
        asyncio.run(seed(storage))
        asyncio.run(save(storage, learning="A.", linked_entities=[AMOUNT], id="a"))
        asyncio.run(save(storage, learning="B.", linked_entities=[STATUS], id="b"))
        out = _inspect_on(surface, storage, references=[AMOUNT, STATUS], fmt=fmt)
        if fmt == "json":
            amount, status = (json.dumps(e) for e in json.loads(out))
        else:
            blocks = batch_blocks(out.strip())
            amount, status = blocks[AMOUNT], blocks[STATUS]
        assert listed(amount, fmt=fmt) == {"a": [AMOUNT]}
        assert listed(status, fmt=fmt) == {"b": [STATUS]}
