"""A memory can reference a model-scoped metric, as a tag and as a text link.

Spec: memories/links › A memory can reference a model-scoped metric.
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
from slayer.core.errors import MemoryNotFoundError
from slayer.search.service import SearchService
from slayer.storage.access_filtered import AccessFilteredStorage
from slayer.storage.yaml_storage import YAMLStorage
from tests._cli_inprocess import run_cli_in_process
from tests._help_fixtures import mcp_call
from tests._learnings_fixtures import ARPU_DESCRIPTION, DS, KPIS_WITHOUT_ARPU, inspect, save, seed

ARPU = "shop.arpu"
SURFACES = ("mcp", "rest", "cli", "client")


@pytest.fixture
async def storage(tmp_path: Path) -> YAMLStorage:
    store = YAMLStorage(base_dir=str(tmp_path / "store"))
    await seed(store)
    return store


def _save_on(surface: str, storage: YAMLStorage, *, learning: str, id: str,  # noqa: A002
             linked_entities: list[str] | None = None) -> None:
    """``save_memory`` on ``surface``; asserts it succeeded."""
    args: dict[str, Any] = {"learning": learning, "id": id}
    if linked_entities is not None:
        args["linked_entities"] = linked_entities
    if surface == "mcp":
        text = asyncio.run(mcp_call(storage, "save_memory", **args))
        assert not text.startswith("Error"), text
    elif surface == "rest":
        with TestClient(create_app(storage=storage)) as client:
            response = client.post("/memories", json=args)
        assert response.status_code == 200, response.text
    elif surface == "cli":
        argv = ["memory", "--storage", storage.base_dir, "save", "--learning", learning, "--id", id]
        if linked_entities:
            argv += ["--entities", ",".join(linked_entities)]
        result = run_cli_in_process(argv)
        assert result.returncode == 0, result.stderr
    else:
        asyncio.run(SlayerClient(storage=storage).save_memory(**args))


def _linked(payload: str) -> dict[str, dict[str, Any]]:
    return {e["id"]: e for e in json.loads(payload)["linked_entities"]}


@pytest.mark.parametrize("surface", SURFACES)
def test_a_tag_and_a_link_are_stored_canonical(tmp_path: Path, surface: str) -> None:
    storage = YAMLStorage(base_dir=str(tmp_path / "store"))
    asyncio.run(seed(storage))
    _save_on(surface, storage, learning="Staff cost.", linked_entities=["arpu"], id="tag")
    _save_on(surface, storage, learning="See [arpu](arpu).", id="link")
    assert asyncio.run(storage.get_memory("tag")).entities == [ARPU]
    assert asyncio.run(storage.get_memory("link")).learning == "See [arpu](shop.arpu)."
    assert sorted(m.id for m in asyncio.run(storage.list_memories(entities=[ARPU]))) == ["link", "tag"]


@pytest.mark.parametrize("surface", SURFACES)
def test_the_qualified_form(tmp_path: Path, surface: str) -> None:
    storage = YAMLStorage(base_dir=str(tmp_path / "store"))
    asyncio.run(seed(storage))
    _save_on(surface, storage, learning="See [arpu](shop.arpu).", linked_entities=[ARPU], id="q")
    memory = asyncio.run(storage.get_memory("q"))
    assert memory.entities == [ARPU]
    assert memory.learning == "See [arpu](shop.arpu)."


async def test_a_bare_name_prefers_the_model_scoped_metric(tmp_path: Path) -> None:
    store = YAMLStorage(base_dir=str(tmp_path / "store"))
    await seed(store, extra_fields=("arpu",))
    await save(store, learning="Staff cost.", linked_entities=["arpu"], id="bare")
    assert (await store.get_memory("bare")).entities == [ARPU]


async def test_inspect_lists_it_as_a_metric(storage: YAMLStorage) -> None:
    await save(storage, learning="Staff cost.", linked_entities=[ARPU], id="m")
    entry = _linked(await inspect(storage, "memory:m", "memory", compact=False, format="json"))[ARPU]
    assert (entry["kind"], entry["description"], entry["dangling"]) == ("metric", ARPU_DESCRIPTION, False)
    markdown = await inspect(storage, "memory:m", "memory", compact=False)
    line = next(line for line in markdown.splitlines() if f"`{ARPU}`" in line)
    assert "metric" in line
    assert ARPU_DESCRIPTION in line
    assert "dangling" not in line


async def test_search_finds_it_by_the_bare_name(storage: YAMLStorage) -> None:
    await save(storage, learning="Staff cost.", linked_entities=[ARPU], id="m")
    response = await SearchService(storage=storage).search(entities=["arpu"])
    [hit] = [h for h in response.results if h.kind == "memory" and h.id == "m"]
    assert ARPU in hit.matched_entities


async def test_the_access_view_hides_it(storage: YAMLStorage) -> None:
    await save(storage, learning="ARPUONLY staff cost.", linked_entities=[ARPU], id="m1")
    await save(storage, learning="Orders; compare [arpu](shop.arpu).", linked_entities=["shop.orders"], id="m2")
    payroll = await storage.get_dataset("payroll", data_source=DS)
    assert payroll is not None
    await storage.save_dataset(payroll.model_copy(update={"access_tags": ["hr"]}))
    view = AccessFilteredStorage(storage, tags={"fin"}, bypass=False)
    assert "m1" not in {m.id for m in await view.list_memories()}
    response = await SearchService(storage=view).search(question="ARPUONLY staff cost", max_results=50)
    assert "m1" not in [h.id for h in response.results if h.kind == "memory"]
    by_entity = await SearchService(storage=storage).search(entities=[ARPU])
    assert "m1" in [h.id for h in by_entity.results if h.kind == "memory"]
    newest = await SearchService(storage=view).search(max_results=50)
    assert "m2" in [h.id for h in newest.results if h.kind == "memory"]
    assert "m1" not in [h.id for h in newest.results if h.kind == "memory"]
    with pytest.raises(MemoryNotFoundError):
        await view.get_memory("m1")
    assert "ARPUONLY" not in await inspect(view, "memory:m1", "memory", compact=False)
    assert _linked(await inspect(view, "memory:m2", "memory", compact=False, format="json"))[ARPU]["dangling"] is True


@pytest.mark.parametrize("removal", ["edit", "remove_metrics", "delete"])
async def test_removing_the_metric_strips_its_tag(storage: YAMLStorage, removal: str) -> None:
    text = "Orders vs [arpu](shop.arpu)."
    await save(storage, learning=text, linked_entities=["shop.orders", ARPU], id="m")
    if removal == "edit":
        await storage.save_semantic_model_text(data_source=DS, name="kpis", text=KPIS_WITHOUT_ARPU)
    elif removal == "remove_metrics":
        await storage.edit_semantic_model("kpis", data_source=DS, remove_metrics=["arpu"])
    else:
        assert await storage.delete_semantic_model("kpis", data_source=DS)
    memory = await storage.get_memory("m")
    assert memory.entities == ["shop.orders"]
    assert memory.learning == text
    assert _linked(await inspect(storage, "memory:m", "memory", compact=False, format="json"))[ARPU]["dangling"] is True
