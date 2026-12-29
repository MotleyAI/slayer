"""Help rows an earlier version seeded read as deleted on every surface, are never deleted at load, and go at
``slayer storage upgrade``.

Spec: help/topics › Help rows left in a store read as deleted. compatibility/ossie-vocabulary › Surfaces follow the
vocabulary (An old help reference resolves; Retired help topics leave a warm store).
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
from slayer.embeddings.models import Embedding
from slayer.help import builtin_catalog
from slayer.memories.help_rows import without_help_rows
from slayer.storage.base import StorageBackend
from slayer.storage.yaml_storage import YAMLStorage
from tests._cli_inprocess import run_cli_in_process
from tests._deprecated_input_helpers import recorded
from tests._help_fixtures import host_catalog, mcp_call, stub_embeddings, tail, topic, warehouse
from tests._read_only_storage_fixtures import changed, seed_store, snapshot, store_path, store_root, writable
from tests._storage_upgrade_cli import upgrade

CATALOG = builtin_catalog()
MODEL = "test-help-model"
OLD_TIME_BODY = "Old seeded time body about ZEBRAFLUX windows."
USER_MEMORY = "kb.seed"


async def _with_old_rows(storage: StorageBackend, ids: tuple[str, ...]) -> None:
    for memory_id in ids:
        body = OLD_TIME_BODY if memory_id == "help.time" else f"Old seeded body of {memory_id} ZEBRAFLUX."
        await storage.save_memory(id=memory_id, learning=body, description="old", entities=[])
        await storage.save_embedding(Embedding(
            canonical_id=f"memory:{memory_id}", embedding_model_name=MODEL, entity_kind="memory",
            content_hash=f"hash-{memory_id}", embedding=[1.0, 0.0, 0.0],
        ))


@pytest.fixture(params=["yaml", "sqlite"])
async def seeded(request, tmp_path: Path) -> tuple[str, Path]:
    kind = request.param
    path = await seed_store(kind, tmp_path)
    await _with_old_rows(writable(kind, path), ("help.time", "help.joins"))
    return kind, path


class TestReadAsDeleted:
    @pytest.mark.parametrize("flavor", ["json", "sql"])
    async def test_a_store_seeded_by_an_earlier_version(self, seeded: tuple[str, Path], tmp_path: Path,
                                                        monkeypatch: pytest.MonkeyPatch, flavor: str) -> None:
        kind, path = seeded
        stub_embeddings(monkeypatch, vector_for=lambda _t: [1.0, 0.0, 0.0], query_vector=[1.0, 0.0, 0.0], model=MODEL)
        storage = writable(kind, path)
        before = snapshot(store_root(kind, tmp_path))
        found = json.loads(await mcp_call(storage, "search", question="ZEBRAFLUX windows", kinds=["memory"],
                                          flavor=flavor))
        listed = json.loads(await mcp_call(storage, "search", max_results=50, flavor=flavor))
        assert [h["id"] for h in found["results"] if h["id"].startswith("help.")] == []
        assert [h["id"] for h in listed["results"] if h["id"].startswith("help.")] == []
        assert USER_MEMORY in [h["id"] for h in listed["results"]]
        assert changed(before, snapshot(store_root(kind, tmp_path))) == []

    async def test_the_old_reference_reads_the_catalog_not_the_row(self, seeded: tuple[str, Path]) -> None:
        kind, path = seeded
        with recorded():
            text = await mcp_call(writable(kind, path), "inspect", reference="memory:help.time", entity_type="memory",
                                  compact=False)
        assert tail(topic(CATALOG, "time").body) in text
        assert "ZEBRAFLUX" not in text

    async def test_a_dataset_learnings_section_omits_them(self, seeded: tuple[str, Path]) -> None:
        kind, path = seeded
        text = await mcp_call(writable(kind, path), "inspect", reference="shop.orders", entity_type="dataset",
                              compact=False)
        assert "ZEBRAFLUX" not in text

    def test_the_cli_omits_them(self, seeded: tuple[str, Path]) -> None:
        kind, path = seeded
        result = run_cli_in_process(["search", "ZEBRAFLUX windows", "--kind", "memory", "--format", "json",
                                     "--storage", str(path)])
        assert result.returncode == 0, result.stderr
        assert [h["id"] for h in json.loads(result.stdout)["results"] if h["id"].startswith("help.")] == []


class TestUpgrade:
    async def test_upgrade_deletes_the_rows(self, seeded: tuple[str, Path]) -> None:
        kind, path = seeded
        user_before = await writable(kind, path).get_memory_row(USER_MEMORY)
        run = upgrade(str(path))
        assert run.code == 0, run.err
        storage = writable(kind, path)
        for memory_id in ("help.time", "help.joins"):
            assert await storage.get_memory_row(memory_id) is None, memory_id
            assert await storage.get_embedding(canonical_id=f"memory:{memory_id}",
                                               embedding_model_name=MODEL) is None, memory_id
        assert await storage.get_memory_row(USER_MEMORY) == user_before

    async def test_a_dry_run_reports_without_deleting(self, seeded: tuple[str, Path], tmp_path: Path) -> None:
        kind, path = seeded
        before = snapshot(store_root(kind, tmp_path))
        run = upgrade(str(path), "--dry-run")
        assert run.code == 0, run.err
        assert "help.time" in run.out
        assert "help.joins" in run.out
        assert changed(before, snapshot(store_root(kind, tmp_path))) == []

    async def test_a_user_memory_named_like_help_survives(self, tmp_path: Path) -> None:
        path = await seed_store("yaml", tmp_path)
        await writable("yaml", path).save_memory(id="help.mynotes", learning="Mine.", entities=[])
        assert upgrade(str(path)).code == 0
        assert await writable("yaml", path).get_memory_row("help.mynotes") is not None


# --------------------------------------------------------------------------- #
# compatibility/ossie-vocabulary: the renamed topics
# --------------------------------------------------------------------------- #
class TestRenamedTopics:
    @pytest.mark.parametrize(("old", "new"), [("memory:help.joins", "relationships"), ("memory:help.models", "datasets")])
    async def test_an_old_help_reference_resolves(self, tmp_path: Path, old: str, new: str) -> None:
        storage = writable("yaml", tmp_path / "store")
        with recorded():
            text = await mcp_call(storage, "inspect", reference=old, entity_type="memory", compact=False)
        assert tail(topic(CATALOG, new).body) in text
        assert any(old in line and f"help:{new}" in line and "3.0" in line for line in text.splitlines()), text

    @pytest.mark.parametrize("kind", ["yaml", "sqlite"])
    async def test_retired_help_topics_leave_a_warm_store(self, tmp_path: Path, kind: str) -> None:
        path = await seed_store(kind, tmp_path)
        await _with_old_rows(writable(kind, path), ("help.models", "help.joins"))
        storage = writable(kind, path)
        listed = json.loads(await mcp_call(storage, "search", max_results=50))
        assert [h["id"] for h in listed["results"] if h["id"].startswith("help.")] == []
        for new in ("datasets", "relationships"):
            text = await mcp_call(storage, "inspect", reference=f"help:{new}", entity_type="help")
            assert tail(topic(CATALOG, new).body) in text
        assert upgrade(str(store_path(kind, tmp_path))).code == 0
        upgraded = writable(kind, path)
        for memory_id in ("help.models", "help.joins"):
            assert await upgraded.get_memory_row(memory_id) is None, memory_id
            assert await upgraded.get_embedding(canonical_id=f"memory:{memory_id}",
                                                embedding_model_name=MODEL) is None, memory_id


async def test_the_view_keeps_documents_that_fail_to_load(tmp_path: Path) -> None:
    storage = await warehouse(tmp_path)
    await storage.create_semantic_model(data_source="warehouse", name="sales", datasets=["orders"])
    (tmp_path / "semantic_models" / "warehouse" / "orders.dataset.yaml").write_text("name: orders\nfields: [unclosed\n")
    _, failed = await without_help_rows(storage).load_datasets(data_source="warehouse")
    assert [(e.kind, e.name) for e in failed] == [("semantic_model", "sales")]


def _save_on(surface: str, storage: YAMLStorage, memory_id: str) -> str:
    """``save_memory`` under ``memory_id`` on ``surface``; the reply, or the error text."""
    args = {"learning": "Mine.", "linked_entities": ["warehouse.orders"], "id": memory_id}
    if surface == "mcp":
        return asyncio.run(mcp_call(storage, "save_memory", **args))
    if surface == "rest":
        with TestClient(create_app(storage=storage)) as client:
            return str(client.post("/memories", json=args).json())
    if surface == "cli":
        result = run_cli_in_process(["memory", "--storage", storage.base_dir, "save", "--learning", "Mine.",
                                     "--entities", "warehouse.orders", "--id", memory_id])
        return result.stdout + result.stderr
    try:
        return str(asyncio.run(SlayerClient(storage=storage).save_memory(**args)))
    except ValueError as exc:
        return str(exc)


class TestUnwritable:
    @pytest.mark.parametrize("surface", ["mcp", "rest", "cli", "client"])
    @pytest.mark.parametrize(("memory_id", "named"), [("help.time", "help:time"), ("help.formulas", "formulas")])
    def test_a_help_row_id_cannot_be_written(self, tmp_path: Path, surface: str, memory_id: str, named: str) -> None:
        storage = asyncio.run(warehouse(tmp_path))
        reply = _save_on(surface, storage, memory_id)
        assert "reserved until 3.0" in reply, reply
        assert named in reply, reply
        assert memory_id not in asyncio.run(storage._raw_memory_dicts())

    @pytest.mark.parametrize("memory_id", ["help.time", "help.joins", "help.formulas"])
    async def test_a_help_row_id_cannot_be_written_on_a_sql_server(self, tmp_path: Path, memory_id: str) -> None:
        storage = await warehouse(tmp_path)
        reply = await mcp_call(storage, "save_memory", learning="Mine.", linked_entities=["warehouse.orders"],
                               id=memory_id, flavor="sql")
        assert "reserved until 3.0" in reply, reply
        assert memory_id not in await storage._raw_memory_dicts()

    async def test_another_help_id_stays_writable(self, tmp_path: Path) -> None:
        storage = await warehouse(tmp_path)
        await without_help_rows(storage).save_memory(id="help.mynotes", learning="Mine.", entities=[])
        assert await without_help_rows(storage).get_memory_row("help.mynotes") is not None


class TestViews:
    async def test_views_hiding_different_rows_have_different_cache_identities(self, tmp_path: Path) -> None:
        storage = await warehouse(tmp_path)
        builtin = await without_help_rows(storage, catalog=CATALOG).cache_identity()
        assert builtin != await without_help_rows(storage, catalog=host_catalog()).cache_identity()

    async def test_a_view_for_another_catalog_hides_its_rows(self, tmp_path: Path) -> None:
        storage = await warehouse(tmp_path)
        await storage.save_memory(id="help.motley.x", learning="Old host row.", entities=[])
        view = without_help_rows(without_help_rows(storage, catalog=CATALOG), catalog=host_catalog())
        assert "help.motley.x" not in [m.id for m in await view.list_memories()]


async def test_the_upgrade_respells_links_to_a_seeded_row(seeded: tuple[str, Path]) -> None:
    kind, path = seeded
    await writable(kind, path).save_memory(id="kb.linked", learning="See time.", entities=[
        "memory:help.time", "warehouse.orders", "memory:help.joins", "warehouse.orders", "help:time"])
    assert upgrade(str(path)).code == 0
    linked = await writable(kind, path).get_memory_row("kb.linked")
    assert linked is not None
    assert linked.entities == ["warehouse.orders", "help:relationships", "warehouse.orders", "help:time"]


async def test_a_row_still_linked_after_a_conflict_is_kept(seeded: tuple[str, Path],
                                                           monkeypatch: pytest.MonkeyPatch) -> None:
    kind, path = seeded
    await writable(kind, path).save_memory(id="kb.linked", learning="See time.", entities=["memory:help.time"])
    store_class = type(writable(kind, path))
    original = store_class._write_raw_if_unchanged

    async def edited_meanwhile(self, *, kind: str, data_source: str | None, name: str, expected: Any, data: Any) -> bool:
        if name != "kb.linked":
            return await original(self, kind=kind, data_source=data_source, name=name, expected=expected, data=data)
        await self.save_memory(id="kb.linked", learning="See time.", entities=["memory:help.time", "memory:help.joins"])
        return False

    monkeypatch.setattr(store_class, "_write_raw_if_unchanged", edited_meanwhile)
    run = upgrade(str(path))
    monkeypatch.undo()
    assert run.code == 1, run.out
    storage = writable(kind, path)
    assert await storage.get_memory_row("help.time") is not None
    linked = await storage.get_memory_row("kb.linked")
    assert linked is not None
    assert linked.entities == ["memory:help.time", "memory:help.joins"]
    assert await storage.get_memory_row("help.joins") is not None
