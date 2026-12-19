"""A memory's embeddings are one per section, refreshed per section on save, and forgetting a memory spares others.

Spec: search/sections › Section embeddings follow their text (One edited section is embedded again; A renamed heading
leaves no stale embedding; Forgetting a memory spares its dotted neighbour).
"""

from __future__ import annotations

import os
from pathlib import Path

import pytest

from slayer.memories.service import MemoryService
from slayer.storage.base import StorageBackend
from slayer.storage.sqlite_storage import SQLiteStorage
from slayer.storage.yaml_storage import YAMLStorage
from tests._help_fixtures import EmbedCalls, stub_embeddings
from tests.search_helpers import seed_warehouse_datasets

MODEL = "test-section-model"
TAGS = ["warehouse.orders"]
THREE = "## Alpha\n\nALPHA note.\n\n## Bravo\n\nBRAVO note.\n\n## Charlie\n\nCHARLIE note.\n"
GLOSSARY = "## Margin\n\nMARGIN costs.\n\n## Escalation\n\nESCALATION queue.\n\n## Contacts\n\nCONTACTS desk.\n"
RENAMED = "## Margin\n\nMARGIN costs.\n\n## Escalations\n\nESCALATION queue.\n"


@pytest.fixture(params=["yaml", "sqlite"])
async def storage(request: pytest.FixtureRequest, tmp_path: Path) -> StorageBackend:
    store: StorageBackend = (YAMLStorage(base_dir=str(tmp_path / "store")) if request.param == "yaml"
                             else SQLiteStorage(db_path=os.path.join(tmp_path, "store.db")))
    await seed_warehouse_datasets(store)
    return store


@pytest.fixture
def calls(monkeypatch: pytest.MonkeyPatch) -> EmbedCalls:
    return stub_embeddings(monkeypatch, vector_for=lambda _text: [1.0, 0.0, 0.0], query_vector=[1.0, 0.0, 0.0],
                           model=MODEL)


async def _save(storage: StorageBackend, *, memory_id: str, learning: str) -> None:
    response = await MemoryService(storage=storage).save_memory(learning=learning, linked_entities=TAGS, id=memory_id)
    assert not [w for w in response.warnings if "embedding" in w.lower()], response.warnings


async def _memory_rows(storage: StorageBackend, memory_id: str) -> set[str]:
    rows = await storage.list_embeddings(embedding_model_name=MODEL)
    own = f"memory:{memory_id}"
    return {r.canonical_id for r in rows if r.canonical_id == own or r.canonical_id.startswith(f"{own}#")}


async def test_one_section_per_row(storage: StorageBackend, calls: EmbedCalls) -> None:
    await _save(storage, memory_id="three", learning=THREE)
    assert await _memory_rows(storage, "three") == {"memory:three#alpha", "memory:three#bravo", "memory:three#charlie"}


async def test_one_edited_section_is_embedded_again(storage: StorageBackend, calls: EmbedCalls) -> None:
    await _save(storage, memory_id="three", learning=THREE)
    calls.batches.clear()
    await _save(storage, memory_id="three", learning=THREE.replace("BRAVO note.", "BRAVO2 changed."))
    embedded = [t for batch in calls.batches for t in batch]
    assert len(embedded) == 1, embedded
    assert "BRAVO2 changed." in embedded[0]
    assert "ALPHA" not in embedded[0]
    assert "CHARLIE" not in embedded[0]


async def test_an_unchanged_save_embeds_nothing(storage: StorageBackend, calls: EmbedCalls) -> None:
    await _save(storage, memory_id="three", learning=THREE)
    calls.batches.clear()
    await _save(storage, memory_id="three", learning=THREE)
    assert [t for batch in calls.batches for t in batch] == []


async def test_a_renamed_heading_leaves_no_stale_embedding(storage: StorageBackend, calls: EmbedCalls) -> None:
    await _save(storage, memory_id="glossary", learning=GLOSSARY)
    assert "memory:glossary#escalation" in await _memory_rows(storage, "glossary")
    await _save(storage, memory_id="glossary", learning=RENAMED)
    assert await _memory_rows(storage, "glossary") == {"memory:glossary#margin", "memory:glossary#escalations"}


async def test_forgetting_a_memory_spares_its_dotted_neighbour(storage: StorageBackend, calls: EmbedCalls) -> None:
    await _save(storage, memory_id="notes", learning="Notes on refunds.")
    await _save(storage, memory_id="notes.q1", learning="First-quarter notes on refunds.")
    assert await _memory_rows(storage, "notes.q1") == {"memory:notes.q1"}
    await MemoryService(storage=storage).forget_memory(identifier="notes")
    assert await _memory_rows(storage, "notes") == set()
    assert await _memory_rows(storage, "notes.q1") == {"memory:notes.q1"}


async def test_forgetting_a_sectioned_memory_deletes_its_sections_only(storage: StorageBackend,
                                                                        calls: EmbedCalls) -> None:
    await _save(storage, memory_id="notes", learning=THREE)
    await _save(storage, memory_id="notes.q1", learning=THREE)
    assert await _memory_rows(storage, "notes") == {"memory:notes#alpha", "memory:notes#bravo", "memory:notes#charlie"}
    await MemoryService(storage=storage).forget_memory(identifier="notes")
    assert await _memory_rows(storage, "notes") == set()
    assert await _memory_rows(storage, "notes.q1") == {
        "memory:notes.q1#alpha", "memory:notes.q1#bravo", "memory:notes.q1#charlie"}


async def test_a_case_variant_memory_keeps_its_sections(tmp_path: Path, calls: EmbedCalls) -> None:
    storage = SQLiteStorage(db_path=os.path.join(tmp_path, "cased.db"))  # YAML refuses ids differing only by case
    await seed_warehouse_datasets(storage)
    await _save(storage, memory_id="NOTES", learning=THREE)
    await _save(storage, memory_id="notes", learning=THREE)
    await _save(storage, memory_id="notes", learning="## Alpha\n\nALPHA note.\n")
    assert await _memory_rows(storage, "NOTES") == {"memory:NOTES#alpha", "memory:NOTES#bravo", "memory:NOTES#charlie"}
    await MemoryService(storage=storage).forget_memory(identifier="notes")
    assert await _memory_rows(storage, "notes") == set()
    assert len(await _memory_rows(storage, "NOTES")) == 3
