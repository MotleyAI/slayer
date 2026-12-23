"""Entity links in a memory's text: canonical at save, entities of the memory, never rewritten after, shown by inspect.

Spec: memories/links › Which markdown links are entity links (via save); › Entity links are stored as canonical ids
(A short form is stored canonical; Every destination form is rewritten in place; A bad link refuses the save
everywhere; An ambiguous link names the candidates; An unknown anchor is refused); › A memory's entities are its tags
and its links (A link-only memory is found by its entity; Tags and links together; Removing a link removes the entity;
Neither tags nor links); › Stored text is never rewritten after its save (A deleted entity leaves the text alone; A
hand-edited file); › inspect shows what a memory links (Linked entities are listed); › Learnings show the linking
sections (A glossary shows its matching section; A field shows its matching section; A tagged memory stays whole).
"""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from slayer.api.server import create_app
from slayer.client.slayer_client import SlayerClient
from slayer.core import errors as core_errors
from slayer.core.enums import DataType
from slayer.core.models import DatasetField, DatasourceConfig, SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.help import builtin_catalog
from slayer.inspect.service import InspectService
from slayer.memories.models import Memory
from slayer.memories.service import MemoryService
from slayer.search.render import memory_section_documents
from slayer.search.service import SearchService
from slayer.storage.base import StorageBackend
from slayer.storage.sqlite_storage import SQLiteStorage
from slayer.storage.yaml_storage import YAMLStorage
from tests._cli_inprocess import run_cli_in_process
from tests._help_fixtures import mcp_call

SURFACES = ("mcp", "rest", "cli", "client")
TAG = ["shop.customers"]
AMOUNT_DESCRIPTION = "Order total in USD."
CUSTOMERS_DESCRIPTION = "Customer master data."


def _orders(data_source: str) -> SlayerDataset:
    return SlayerDataset(name="orders", source="orders", data_source=data_source, description="Checkout orders.",
                         fields=[DatasetField(name="id", datatype=DataType.INTEGER),
                                 DatasetField(name="amount", datatype=DataType.FLOAT, description=AMOUNT_DESCRIPTION),
                                 DatasetField(name="note", datatype=DataType.STRING, description="Free-text note.")],
                         primary_key=["id"])


async def _seed(storage: StorageBackend) -> StorageBackend:
    for name in ("shop", "other"):
        await storage.save_datasource(DatasourceConfig(name=name, type="sqlite", database=":memory:"))
    await storage.save_dataset(_orders("shop"))
    await storage.save_dataset(SlayerDataset(name="customers", source="customers", data_source="shop",
                                             description=CUSTOMERS_DESCRIPTION,
                                             fields=[DatasetField(name="id", datatype=DataType.INTEGER)],
                                             primary_key=["id"]))
    await storage.save_dataset(SlayerDataset(name="misc", source="misc", data_source="other",
                                             fields=[DatasetField(name="id", datatype=DataType.INTEGER)],
                                             primary_key=["id"]))
    return storage


@pytest.fixture
def storage(tmp_path: Path) -> YAMLStorage:
    store = YAMLStorage(base_dir=str(tmp_path / "store"))
    asyncio.run(_seed(store))
    return store


@pytest.fixture(params=["yaml", "sqlite"])
def any_storage(request, tmp_path: Path) -> StorageBackend:
    store: StorageBackend = (YAMLStorage(base_dir=str(tmp_path / "store")) if request.param == "yaml"
                             else SQLiteStorage(db_path=str(tmp_path / "store.db")))
    asyncio.run(_seed(store))
    return store


def _service(storage: StorageBackend) -> MemoryService:
    return MemoryService(storage=storage, help_catalog=builtin_catalog())


async def _save(storage: StorageBackend, *, learning: str, linked_entities: list[str] | None = None,
                id: str | None = None) -> Any:  # noqa: A002
    kwargs: dict[str, Any] = {"learning": learning, "id": id}
    if linked_entities is not None:
        kwargs["linked_entities"] = linked_entities
    return await _service(storage).save_memory(**kwargs)


async def _inspect(storage: StorageBackend, reference: str, *, entity_type: str = "memory",
                   fmt: str = "markdown") -> str:
    return await InspectService(storage=storage, help_catalog=builtin_catalog()).inspect(
        reference=reference, entity_type=entity_type, compact=False, format=fmt)


def _linked(payload: str) -> dict[str, dict[str, Any]]:
    return {e["id"]: e for e in json.loads(payload)["linked_entities"]}


# --------------------------------------------------------------------------- #
# Surfaces
# --------------------------------------------------------------------------- #
def save_on(surface: str, storage: YAMLStorage, *, learning: str, id: str,  # noqa: A002
            linked_entities: list[str] | None = None) -> dict[str, Any]:
    """``save_memory`` on ``surface``: ``{"response": dict}``, ``{"stdout": str}`` (CLI), or ``{"error": str}`` plus
    the surface's failure shape (``status``, ``returncode`` / ``stdout``)."""
    args: dict[str, Any] = {"learning": learning, "id": id}
    if linked_entities is not None:
        args["linked_entities"] = linked_entities
    if surface == "mcp":
        text = asyncio.run(mcp_call(storage, "save_memory", **args))
        return {"error": text} if text.startswith("Error") else {"response": json.loads(text)}
    if surface == "rest":
        with TestClient(create_app(storage=storage)) as client:
            response = client.post("/memories", json=args)
        body = response.json()
        if response.status_code == 200:
            return {"response": body}
        return {"error": str(body.get("detail")), "status": response.status_code}
    if surface == "cli":
        argv = ["memory", "--storage", storage.base_dir, "save", "--learning", learning, "--id", id]
        if linked_entities:
            argv += ["--entities", ",".join(linked_entities)]
        result = run_cli_in_process(argv)
        if result.returncode == 0:
            return {"stdout": result.stdout}
        return {"error": result.stderr, "returncode": result.returncode, "stdout": result.stdout}
    assert surface == "client"
    try:
        return {"response": asyncio.run(SlayerClient(storage=storage).save_memory(**args)).model_dump(mode="json")}
    except ValueError as exc:
        return {"error": str(exc)}


def assert_refused(surface: str, outcome: dict[str, Any], needle: str) -> None:
    """``outcome`` is ``surface``'s refusal shape and its message names ``needle``."""
    assert needle in outcome.get("error", ""), outcome
    if surface == "mcp":
        assert outcome["error"].startswith("Error:"), outcome
    elif surface == "rest":
        assert outcome["status"] == 400, outcome
    elif surface == "cli":
        assert outcome["returncode"] != 0, outcome


# --------------------------------------------------------------------------- #
# Entity links are stored as canonical ids
# --------------------------------------------------------------------------- #
class TestStoredCanonical:
    @pytest.mark.parametrize("surface", SURFACES)
    def test_a_short_form_is_stored_canonical(self, storage: YAMLStorage, surface: str) -> None:
        outcome = save_on(surface, storage, learning="Use [amount](orders.amount) for revenue.", id=f"m-{surface}",
                          linked_entities=TAG)
        assert "error" not in outcome, outcome
        stored = asyncio.run(storage.get_memory(f"m-{surface}"))
        assert stored.learning == "Use [amount](shop.orders.amount) for revenue."
        if surface == "cli":
            assert "orders.amount" in outcome["stdout"]
            assert "shop.orders.amount" in outcome["stdout"]
        else:
            assert {"given": "orders.amount", "canonical": "shop.orders.amount"} in \
                outcome["response"]["rewritten_links"]

    async def test_every_destination_form_is_rewritten_in_place(self, storage: YAMLStorage) -> None:
        given = ('One [a](<orders.amount> "the total") two.\n\n[t]: orders.amount\n\n'
                 'Three four [a](memory:help.time).')
        expected = ('One [a](<shop.orders.amount> "the total") two.\n\n[t]: shop.orders.amount\n\n'
                    'Three four [a](help:time).')
        response = await _save(storage, learning=given, linked_entities=TAG, id="forms")
        assert (await storage.get_memory("forms")).learning == expected
        assert any("help:time" in w for w in response.warnings), response.warnings
        rewrites = {(r.given, r.canonical) for r in response.rewritten_links}
        assert {("orders.amount", "shop.orders.amount"), ("memory:help.time", "help:time")} <= rewrites

    async def test_non_entity_links_are_left_alone(self, storage: YAMLStorage) -> None:
        text = ("[docs](https://example.com/x) [mail](mailto:a@b.c) `[not](a.b)` ![chart](orders.png) "
                "[amount](shop.orders.amount)\n\n## Margin\n\n[below](#margin)")
        response = await _save(storage, learning=text, linked_entities=TAG, id="kinds")
        stored = await storage.get_memory("kinds")
        assert stored.learning == text
        assert stored.effective_entities == [*TAG, "shop.orders.amount"]
        assert response.rewritten_links == []

    @pytest.mark.parametrize("surface", SURFACES)
    def test_a_bad_link_refuses_the_save_everywhere(self, storage: YAMLStorage, surface: str) -> None:
        outcome = save_on(surface, storage, learning="See [amount](orders.amout).", id=f"bad-{surface}",
                          linked_entities=TAG)
        assert_refused(surface, outcome, "orders.amout")
        assert asyncio.run(storage.get_memory_row(f"bad-{surface}")) is None

    @pytest.mark.parametrize("surface", SURFACES)
    def test_an_unknown_anchor_refuses_the_save_everywhere(self, storage: YAMLStorage, surface: str) -> None:
        outcome = save_on(surface, storage, learning="See [below](#nowhere).\n\n## Here\n\nIt.", id=f"anc-{surface}",
                          linked_entities=TAG)
        assert_refused(surface, outcome, "#nowhere")
        assert asyncio.run(storage.get_memory_row(f"anc-{surface}")) is None

    async def test_a_bad_link_is_a_typed_error(self, storage: YAMLStorage) -> None:
        with pytest.raises(core_errors.MemoryLinkError, match="orders.amout"):
            await _save(storage, learning="See [amount](orders.amout).", linked_entities=TAG, id="bad")
        assert await storage.get_memory_row("bad") is None

    async def test_an_ambiguous_link_names_the_candidates(self, storage: YAMLStorage) -> None:
        await storage.save_datasource(DatasourceConfig(name="crm", type="sqlite", database=":memory:"))
        await storage.save_dataset(_orders("crm"))
        with pytest.raises(core_errors.MemoryLinkError) as caught:
            await _save(storage, learning="See [o](orders).", linked_entities=TAG, id="amb")
        assert "shop.orders" in str(caught.value)
        assert "crm.orders" in str(caught.value)

    async def test_an_unknown_memory_anchor_is_refused(self, storage: YAMLStorage) -> None:
        await _save(storage, learning="Intro.\n\n## Setup\n\nSteps.", linked_entities=["shop.orders"], id="notes")
        await _save(storage, learning="See [setup](memory:notes#setup).", linked_entities=TAG, id="ok")
        assert (await storage.get_memory("ok")).learning == "See [setup](memory:notes#setup)."
        with pytest.raises(core_errors.MemoryLinkError, match="memory:notes#nowhere"):
            await _save(storage, learning="See [n](memory:notes#nowhere).", linked_entities=["shop.orders"],
                        id="bad")

    async def test_an_unknown_in_text_anchor_is_refused(self, storage: YAMLStorage) -> None:
        await _save(storage, learning="See [below](#here).\n\n## Here\n\nIt.", linked_entities=["shop.orders"],
                    id="ok")
        with pytest.raises(core_errors.MemoryLinkError, match="#nowhere"):
            await _save(storage, learning="See [below](#nowhere).\n\n## Here\n\nIt.",
                        linked_entities=["shop.orders"], id="bad")
        assert await storage.get_memory_row("bad") is None

    async def test_an_anchor_after_a_field_is_refused(self, storage: YAMLStorage) -> None:
        with pytest.raises(core_errors.MemoryLinkError, match="orders.amount#notes"):
            await _save(storage, learning="See [a](orders.amount#notes).", linked_entities=TAG, id="bad")
        assert await storage.get_memory_row("bad") is None


# --------------------------------------------------------------------------- #
# A memory's entities are its tags and its links
# --------------------------------------------------------------------------- #
class TestEntities:
    async def test_a_link_only_memory_is_found_by_its_entity(self, any_storage: StorageBackend) -> None:
        await _save(any_storage, learning="See [amount](orders.amount).", id="linkonly")
        response = await SearchService(storage=any_storage).search(entities=["shop.orders.amount"])
        hit = next(h for h in response.results if h.kind == "memory" and h.id == "linkonly")
        assert "shop.orders.amount" in hit.matched_entities
        assert [m.id for m in await any_storage.list_memories(entities=["shop.orders.amount"])] == ["linkonly"]
        learnings = await _inspect(any_storage, "shop.orders", entity_type="dataset")
        assert "See [amount](shop.orders.amount)." in learnings

    async def test_the_datasource_filter_reads_links(self, storage: YAMLStorage) -> None:
        await _save(storage, learning="Refund policy: see [amount](orders.amount).", id="linkonly")
        shop = await SearchService(storage=storage).search(question="refund policy", datasource="shop")
        assert "linkonly" in [h.id for h in shop.results if h.kind == "memory"]
        other = await SearchService(storage=storage).search(question="refund policy", datasource="other")
        assert "linkonly" not in [h.id for h in other.results if h.kind == "memory"]

    async def test_tags_and_links_together(self, any_storage: StorageBackend) -> None:
        await _save(any_storage, learning="See [amount](shop.orders.amount).", linked_entities=TAG,
                    id="both")
        stored = await any_storage.get_memory("both")
        assert stored.entities == ["shop.customers"]
        assert stored.effective_entities == ["shop.customers", "shop.orders.amount"]

    async def test_removing_a_link_removes_the_entity(self, any_storage: StorageBackend) -> None:
        await _save(any_storage, learning="See [amount](shop.orders.amount).", linked_entities=TAG,
                    id="both")
        await _save(any_storage, learning="See the amount.", linked_entities=TAG, id="both")
        assert (await any_storage.get_memory("both")).effective_entities == ["shop.customers"]
        assert await any_storage.list_memories(entities=["shop.orders.amount"]) == []

    async def test_a_link_anchor_is_not_part_of_the_entity(self, storage: YAMLStorage) -> None:
        await _save(storage, learning="Intro.\n\n## Setup\n\nSteps.", linked_entities=["shop.orders"], id="notes")
        await _save(storage, learning="See [setup](memory:notes#setup).", id="ref")
        assert (await storage.get_memory("ref")).effective_entities == ["memory:notes"]

    @pytest.mark.parametrize("linked_entities", [None, []], ids=["omitted", "empty"])
    async def test_neither_tags_nor_links(self, storage: YAMLStorage, linked_entities: list[str] | None) -> None:
        with pytest.raises(ValueError, match="linked_entities"):
            await _save(storage, learning="A note about nothing in particular.", linked_entities=linked_entities,
                        id="none")
        assert await storage.get_memory_row("none") is None

    @pytest.mark.parametrize("surface", SURFACES)
    def test_linked_entities_may_be_omitted_on_every_surface(self, storage: YAMLStorage, surface: str) -> None:
        outcome = save_on(surface, storage, learning="See [amount](shop.orders.amount).", id=f"o-{surface}")
        assert "error" not in outcome, outcome
        stored = asyncio.run(storage.get_memory(f"o-{surface}"))
        assert stored.effective_entities == ["shop.orders.amount"]


# --------------------------------------------------------------------------- #
# Stored text is never rewritten after its save
# --------------------------------------------------------------------------- #
class TestStoredTextKept:
    async def test_a_deleted_entity_leaves_the_text_alone(self, storage: YAMLStorage) -> None:
        text = "The [note](shop.orders.note) is free text; see [amount](shop.orders.amount)."
        await _save(storage, learning=text, id="n")
        await SlayerQueryEngine(storage=storage).edit_dataset_remove(dataset_name="orders", data_source="shop",
                                                                     remove_fields=["note"])
        assert (await storage.get_memory("n")).learning == text
        linked = _linked(await _inspect(storage, "memory:n", fmt="json"))
        assert linked["shop.orders.note"]["dangling"] is True
        assert linked["shop.orders.amount"]["dangling"] is False
        hit = next(h for h in (await SearchService(storage=storage).search(entities=["shop.orders.amount"])).results
                   if h.id == "n")
        assert "shop.orders.note" not in hit.matched_entities

    async def test_a_hand_edited_file(self, storage: YAMLStorage) -> None:
        await _save(storage, learning="Placeholder.", linked_entities=TAG, id="hand")
        path = Path(storage.base_dir) / "memories" / "hand.md"
        path.write_text(path.read_text(encoding="utf-8").replace("Placeholder.", "See [amount](orders.amount)."),
                        encoding="utf-8")
        before = path.read_bytes()
        linked = _linked(await _inspect(storage, "memory:hand", fmt="json"))
        assert linked["orders.amount"]["canonical"] is False
        assert linked["orders.amount"]["dangling"] is True
        assert "not canonical" in await _inspect(storage, "memory:hand")
        assert path.read_bytes() == before
        stored = await storage.get_memory("hand")
        await _save(storage, learning=stored.learning, linked_entities=stored.entities, id="hand")
        assert "[amount](shop.orders.amount)" in path.read_text(encoding="utf-8")


# --------------------------------------------------------------------------- #
# inspect shows what a memory links
# --------------------------------------------------------------------------- #
class TestInspectLinkedEntities:
    TEXT = "Totals: [amount](shop.orders.amount), [time](help:time), [note](shop.orders.note)."

    async def _store(self, storage: YAMLStorage) -> None:
        await _save(storage, learning=self.TEXT, linked_entities=TAG, id="links")
        await SlayerQueryEngine(storage=storage).edit_dataset_remove(dataset_name="orders", data_source="shop",
                                                                     remove_fields=["note"])

    async def test_json(self, storage: YAMLStorage) -> None:
        await self._store(storage)
        linked = _linked(await _inspect(storage, "memory:links", fmt="json"))
        time_description = builtin_catalog().require("time").description
        assert set(linked) == {"shop.customers", "shop.orders.amount", "help:time", "shop.orders.note"}
        assert (linked["shop.customers"]["kind"], linked["shop.customers"]["description"]) == \
            ("dataset", CUSTOMERS_DESCRIPTION)
        assert (linked["shop.orders.amount"]["kind"], linked["shop.orders.amount"]["description"]) == \
            ("field", AMOUNT_DESCRIPTION)
        assert (linked["help:time"]["kind"], linked["help:time"]["description"]) == ("help", time_description)
        assert linked["shop.orders.note"]["dangling"] is True
        assert not any(linked[i]["dangling"] for i in ("shop.customers", "shop.orders.amount", "help:time"))

    async def test_markdown(self, storage: YAMLStorage) -> None:
        await self._store(storage)
        text = await _inspect(storage, "memory:links")
        block = text[text.index("Linked entities"):]
        for needle in ("`shop.customers`", "`shop.orders.amount`", "`help:time`", "`shop.orders.note`", "dataset",
                       "field", "help", "dangling", CUSTOMERS_DESCRIPTION, AMOUNT_DESCRIPTION):
            assert needle in block, needle
        note_line = next(line for line in block.splitlines() if "`shop.orders.note`" in line)
        assert "dangling" in note_line
        assert text.index(self.TEXT) < text.index("Linked entities")


# --------------------------------------------------------------------------- #
# Learnings show the linking sections
# --------------------------------------------------------------------------- #
GLOSSARY = ("# Glossary\n\n## Margin\n\nMARGINMARK is price minus cost per [customer](shop.customers).\n\n"
            "## Amount\n\nAMOUNTMARK is [amount](shop.orders.amount), net of refunds.")


class TestLearnings:
    async def test_a_glossary_shows_its_matching_section(self, storage: YAMLStorage) -> None:
        await _save(storage, learning=GLOSSARY, id="glossary")
        learnings = await _inspect(storage, "shop.orders", entity_type="dataset")
        assert "memory:glossary#amount" in learnings
        assert "AMOUNTMARK" in learnings
        assert "MARGINMARK" not in learnings

    async def test_a_field_shows_its_matching_section(self, storage: YAMLStorage) -> None:
        await _save(storage, learning=GLOSSARY, id="glossary")
        learnings = await _inspect(storage, "shop.orders.amount", entity_type="field")
        assert "memory:glossary#amount" in learnings
        assert "AMOUNTMARK" in learnings
        assert "MARGINMARK" not in learnings

    async def test_a_tagged_memory_stays_whole(self, storage: YAMLStorage) -> None:
        await _save(storage, learning=GLOSSARY, linked_entities=["shop.orders"], id="glossary")
        learnings = await _inspect(storage, "shop.orders", entity_type="dataset")
        assert "AMOUNTMARK" in learnings
        assert "MARGINMARK" in learnings
        assert "memory:glossary#amount" not in learnings


async def test_a_link_in_a_heading_selects_its_section(storage: YAMLStorage) -> None:
    text = "## Margin\n\nMARGINMARK costs.\n\n## [Amount](shop.orders.amount)\n\nAMOUNTMARK net of refunds."
    await _save(storage, learning=text, id="headed")
    learnings = await _inspect(storage, "shop.orders", entity_type="dataset")
    assert "AMOUNTMARK" in learnings
    assert "MARGINMARK" not in learnings


async def test_json_learnings_carry_only_the_linking_sections(storage: YAMLStorage) -> None:
    await _save(storage, learning=GLOSSARY, id="glossary")
    payload = json.loads(await _inspect(storage, "shop.orders", entity_type="dataset", fmt="json"))
    [entry] = [e for e in payload["learnings"] if e["id"] == "glossary"]
    assert "MARGINMARK" not in json.dumps(entry)
    assert [s["section"] for s in entry["sections"]] == ["memory:glossary#amount"]


async def test_an_escaped_in_text_anchor_names_its_section(storage: YAMLStorage) -> None:
    text = "## date_range\n\nSee [below](#date\\_range)."
    await _save(storage, learning=text, linked_entities=TAG, id="escaped")
    assert (await storage.get_memory("escaped")).learning == text


def test_a_headed_memory_keeps_its_tags_in_its_full_text_only() -> None:
    memory = Memory(id="advice", learning="# Advice\n\nUse net revenue.", entities=["shop.orders"])
    [section] = memory_section_documents(memory)
    assert "shop.orders" in section.lexical
    assert "shop.orders" not in section.embedding


async def test_a_link_to_a_deleted_entity_matches_nothing(any_storage: StorageBackend) -> None:
    await _save(any_storage, learning="The [note](shop.orders.note) and [amount](shop.orders.amount).", id="n")
    await SlayerQueryEngine(storage=any_storage).edit_dataset_remove(dataset_name="orders", data_source="shop",
                                                                     remove_fields=["note"])
    assert [m.id for m in await any_storage.list_memories(entities=["shop.orders.note"])] == []
    assert [m.id for m in await any_storage.list_memories(entities=["shop.orders.amount"])] == ["n"]


async def test_a_link_to_a_deleted_dataset_does_not_match_its_datasource(storage: YAMLStorage) -> None:
    await _save(storage, learning="Use [amount](shop.orders.amount) DEADMARK; see [misc](other.misc).", id="dead")
    await storage.delete_dataset("misc", data_source="other")
    service = SearchService(storage=storage)

    async def found(datasource: str) -> bool:
        response = await service.search(question="DEADMARK", datasource=datasource, max_results=50)
        return "dead" in [h.id for h in response.results if h.kind == "memory"]

    assert await found("shop")
    assert not await found("other")
