"""Search scores memories and help topics by section, returns each once with its best section, and inspect reads one.

Spec: search/sections › Each section is indexed on its own (The matching section wins; A long memory does not flood the
results; A smaller cap is a prefix, with sections); › A hit carries its section (A full section hit); › A section is
read by its anchor (Reading a section; An unknown anchor).
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from slayer.core.enums import DataType
from slayer.core.models import DatasetField, DatasourceConfig, SlayerDataset
from slayer.help import HelpCatalog, HelpTopic, builtin_catalog
from slayer.inspect.service import InspectService
from slayer.memories.service import MemoryService
from slayer.search.service import SearchHit, SearchService
from slayer.storage.yaml_storage import YAMLStorage
from tests._help_fixtures import SURFACES, search_on, stub_embeddings

METHODS = ("unified", "per_kind")
GLOSSARY = """# Glossary

Terms used across the shop.

## Margin

Gross margin subtracts unit costs and freight costs from revenue.

## Escalation

Tickets stuck in the billing queue go to the finance desk.

### Contacts

The finance desk answers on the billing channel.
"""
ESCALATION_TEXT = "Tickets stuck in the billing queue go to the finance desk."
CONTACTS_TEXT = "The finance desk answers on the billing channel."
MARGIN_TEXT = "Gross margin subtracts unit costs and freight costs from revenue."
PREAMBLE_TEXT = "Terms used across the shop."
LONG = "\n\n".join(f"## Part {i}\n\nRevenue note {i} about revenue." for i in range(1, 11))
GUIDE = """# Guide

## Decks

Decks hold slides for the quarterly review.

## Escalation paths

ZEPHYR tickets go to the support desk.
"""


async def _store(base: Path) -> YAMLStorage:
    storage = YAMLStorage(base_dir=str(base / "store"))
    await storage.save_datasource(DatasourceConfig(name="shop", type="sqlite", database=":memory:"))
    await storage.save_dataset(SlayerDataset(
        name="orders", source="orders", data_source="shop", description="Placed orders.", primary_key=["id"],
        fields=[
            DatasetField(name="id", datatype=DataType.INTEGER),
            DatasetField(name="gross", datatype=DataType.FLOAT, description="Gross revenue before refunds."),
            DatasetField(name="net", datatype=DataType.FLOAT, description="Net revenue after refunds."),
            DatasetField(name="booked", datatype=DataType.FLOAT, description="Booked revenue at checkout."),
        ],
    ))
    await storage.save_memory(id="glossary", learning=GLOSSARY, description="Shop terms.", entities=[])
    await storage.save_memory(id="long", learning=LONG, entities=[])
    await storage.save_memory(id="plain", learning="Zebra stripes mark the pilot stores.", entities=[])
    return storage


@pytest.fixture
async def storage(tmp_path: Path) -> YAMLStorage:
    return await _store(tmp_path)


def _guide_catalog() -> HelpCatalog:
    return builtin_catalog().compose(extra=[HelpTopic(id="motley.guide", description="Host guide.", body=GUIDE)])


async def _search(storage: YAMLStorage, *, fusion: str | None = None, catalog: HelpCatalog | None = None,
                  **kwargs: Any) -> list[SearchHit]:
    return (await SearchService(storage=storage, fusion=fusion, help_catalog=catalog).search(**kwargs)).results


def _memory_hits(hits: list[SearchHit], memory_id: str) -> list[SearchHit]:
    return [h for h in hits if h.kind == "memory" and h.id == memory_id]


async def _inspect(storage: YAMLStorage, *, catalog: HelpCatalog | None = None, **kwargs: Any) -> str:
    try:
        return await InspectService(storage=storage, help_catalog=catalog).inspect(**kwargs)
    except ValueError as exc:
        return f"Error: {exc}"


# --------------------------------------------------------------------------- #
# Each section is indexed on its own
# --------------------------------------------------------------------------- #
class TestBestSection:
    async def test_the_matching_section_wins(self, storage: YAMLStorage) -> None:
        hits = _memory_hits(await _search(storage, question="billing queue", max_results=10), "glossary")
        assert len(hits) == 1
        assert hits[0].section == "memory:glossary#escalation"

    async def test_another_question_picks_another_section(self, storage: YAMLStorage) -> None:
        hits = _memory_hits(await _search(storage, question="gross margin freight costs", max_results=10), "glossary")
        assert [h.section for h in hits] == ["memory:glossary#margin"]

    @pytest.mark.parametrize("method", METHODS)
    async def test_a_long_memory_does_not_flood_the_results(self, storage: YAMLStorage, method: str) -> None:
        hits = await _search(storage, fusion=method, question="revenue", max_results=4)
        long_hits = _memory_hits(hits, "long")
        assert len(long_hits) <= 1
        assert long_hits, [h.id for h in hits]
        assert (long_hits[0].section or "").startswith("memory:long#part-"), long_hits[0].section

    @pytest.mark.parametrize("method", METHODS)
    async def test_a_smaller_cap_is_a_prefix_with_sections(self, storage: YAMLStorage, method: str) -> None:
        question = "revenue billing queue finance"
        for i in range(1, 6):
            await storage.save_memory(id=f"extra{i}", learning="## Part A\n\nRevenue note.\n\n## Part B\n\nFinance desk note.",
                                      entities=[])

        async def run(cap: int) -> list[tuple[str, str, str | None]]:
            hits = await _search(storage, fusion=method, question=question, max_results=cap)
            return [(h.kind, h.id, h.section) for h in hits]

        ten = await run(10)
        assert len(ten) == 10
        assert await run(3) == ten[:3]
        for _ in range(3):
            assert await run(10) == ten
        assert {s for k, _, s in ten if k == "memory"} >= {"memory:glossary#escalation"}, ten


TWINS = "## First\n\nKIWI orchard note.\n\n## Second\n\nKIWI orchard note.\n"
#: Matches no word of any text, so only the embedding channel can rank.
NONSENSE = "qqzzx vvbnm"


class TestTieBreak:
    @pytest.mark.parametrize("method", METHODS)
    async def test_equal_sections_go_to_the_first_on_full_text(self, storage: YAMLStorage, method: str) -> None:
        await storage.save_memory(id="twins", learning=TWINS, entities=[])
        hits = _memory_hits(await _search(storage, fusion=method, question="kiwi orchard", max_results=10), "twins")
        assert [h.section for h in hits] == ["memory:twins#first"]

    @pytest.mark.parametrize("method", METHODS)
    async def test_equal_sections_go_to_the_first_on_embeddings(self, storage: YAMLStorage, method: str,
                                                                monkeypatch: pytest.MonkeyPatch) -> None:
        pytest.importorskip("numpy")
        stub_embeddings(monkeypatch, vector_for=lambda _text: [1.0, 0.0, 0.0], query_vector=[1.0, 0.0, 0.0])
        await MemoryService(storage=storage).save_memory(learning=TWINS, linked_entities=["shop.orders"], id="twins")
        hits = _memory_hits(await _search(storage, fusion=method, question=NONSENSE, max_results=10), "twins")
        assert [h.section for h in hits] == ["memory:twins#first"]


# --------------------------------------------------------------------------- #
# A hit carries its section
# --------------------------------------------------------------------------- #
class TestSectionHit:
    async def test_a_full_section_hit(self, storage: YAMLStorage) -> None:
        [hit] = _memory_hits(await _search(storage, question="billing queue", compact=False), "glossary")
        assert hit.kind == "memory"
        assert hit.section == "memory:glossary#escalation"
        assert hit.heading_trail == ["Glossary", "Escalation"]
        assert hit.text.strip() == ESCALATION_TEXT

    async def test_a_compact_section_hit(self, storage: YAMLStorage) -> None:
        [hit] = _memory_hits(await _search(storage, question="billing queue"), "glossary")
        assert hit.section == "memory:glossary#escalation"
        assert hit.heading_trail == ["Glossary", "Escalation"]
        assert hit.description == "Shop terms."
        assert hit.text == ""

    async def test_a_headingless_memory_has_no_section(self, storage: YAMLStorage) -> None:
        [hit] = _memory_hits(await _search(storage, question="zebra stripes pilot stores", compact=False), "plain")
        assert hit.section is None
        assert hit.heading_trail == []
        assert hit.text == "Zebra stripes mark the pilot stores."

    @pytest.mark.parametrize("surface", SURFACES)
    def test_every_surface_carries_the_section(self, storage: YAMLStorage, surface: str) -> None:
        body = search_on(surface, storage, question="billing queue", compact=False)
        assert "error" not in body, body
        [hit] = [h for h in body["results"] if h["kind"] == "memory" and h["id"] == "glossary"]
        assert hit["section"] == "memory:glossary#escalation"
        assert hit["heading_trail"] == ["Glossary", "Escalation"]
        assert hit["text"].strip() == ESCALATION_TEXT

    async def test_a_help_hit_carries_its_section(self, storage: YAMLStorage) -> None:
        hits = await _search(storage, catalog=_guide_catalog(), question="zephyr tickets support desk",
                             kinds=["help"], compact=False)
        [hit] = [h for h in hits if h.id == "help:motley.guide"]
        assert hit.kind == "help"
        assert hit.section == "help:motley.guide#escalation-paths"
        assert hit.heading_trail == ["Guide", "Escalation paths"]
        assert hit.text.strip() == "ZEPHYR tickets go to the support desk."


# --------------------------------------------------------------------------- #
# A section is read by its anchor
# --------------------------------------------------------------------------- #
class TestReadSection:
    async def test_reading_a_section_in_markdown(self, storage: YAMLStorage) -> None:
        text = await _inspect(storage, reference="memory:glossary#escalation", entity_type="memory", compact=False)
        assert not text.startswith("Error"), text
        assert ESCALATION_TEXT in text
        assert CONTACTS_TEXT in text
        assert MARGIN_TEXT not in text
        assert PREAMBLE_TEXT not in text

    async def test_reading_a_section_in_json(self, storage: YAMLStorage) -> None:
        raw = await _inspect(storage, reference="memory:glossary#escalation", entity_type="memory", compact=False,
                             format="json")
        assert not raw.startswith("Error"), raw
        payload = json.loads(raw)
        assert ESCALATION_TEXT in payload["text"]
        assert CONTACTS_TEXT in payload["text"]
        assert MARGIN_TEXT not in payload["text"]
        assert PREAMBLE_TEXT not in payload["text"]

    async def test_an_unknown_anchor_lists_the_anchors(self, storage: YAMLStorage) -> None:
        text = await _inspect(storage, reference="memory:glossary#nowhere", entity_type="memory", compact=False)
        assert "nowhere" in text
        for anchor in ("margin", "escalation"):
            assert anchor in text, text

    async def test_reading_a_help_section(self, storage: YAMLStorage) -> None:
        text = await _inspect(storage, catalog=_guide_catalog(), reference="help:motley.guide#decks",
                              entity_type="help")
        assert "Decks hold slides" in text, text
        assert "ZEPHYR" not in text

    async def test_an_unknown_help_anchor_lists_the_anchors(self, storage: YAMLStorage) -> None:
        text = await _inspect(storage, catalog=_guide_catalog(), reference="help:motley.guide#nowhere",
                              entity_type="help")
        for anchor in ("decks", "escalation-paths"):
            assert anchor in text, text


async def test_a_heading_without_slug_text_is_its_own_section(storage: YAMLStorage) -> None:
    await storage.save_memory(id="punct", learning="## !!!\n\nQUOKKA burrow note.\n", entities=[])
    [hit] = _memory_hits(await _search(storage, question="quokka burrow", compact=False), "punct")
    assert (hit.section, hit.heading_trail, hit.text.strip()) == ("memory:punct#", ["!!!"], "QUOKKA burrow note.")


@pytest.mark.parametrize(("reference", "entity_type", "full"), [
    ("memory:glossary#escalation", "memory", ESCALATION_TEXT), ("help:motley.guide#escalation-paths", "help",
                                                                 "ZEPHYR tickets go to the support desk.")])
@pytest.mark.parametrize("fmt", ["markdown", "json"])
async def test_reading_a_section_keeps_the_text_cap(storage: YAMLStorage, reference: str, entity_type: str,
                                                    full: str, fmt: str) -> None:
    raw = await _inspect(storage, catalog=_guide_catalog(), reference=reference, entity_type=entity_type,
                         compact=False, descriptions_max_chars=16, format=fmt)
    assert not raw.startswith("Error"), raw
    text = json.loads(raw)["text"] if fmt == "json" else raw
    assert text.startswith("## Escalation")
    assert full not in text
