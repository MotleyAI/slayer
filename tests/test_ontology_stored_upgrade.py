"""An ontology stored by 2.1–2.3 in the shape before Ossie 0.3.0 loads upgraded in memory, and ``slayer storage upgrade``
stores it in the current shape with every other byte kept.

Spec: ontologies/ontology-documents › The ontology shape before Ossie 0.3.0 is refused as input and upgraded when stored;
models/stored-upgrade › Stored documents in an earlier form SLayer wrote upgrade, › slayer storage upgrade persists the
current format.
"""

from __future__ import annotations

import asyncio
import json
import re
import threading
from pathlib import Path
from typing import Any

import pytest
import yaml

from slayer.storage import yaml_storage
from slayer.storage.base import StorageBackend
from slayer.storage.sqlite_storage import SQLiteStorage
from slayer.storage.yaml_storage import YAMLStorage
from tests._dev2243_fixtures import STORAGES
from tests._dev2474_fixtures import FLIGHTS, FLIGHTS_DS, FLIGHTS_MAPPING, FLIGHTS_MODEL, empty_store, example
from tests._storage_upgrade_cli import store_path, upgrade
from tests._stored_format_fixtures import recorded, upgrade_warning_names


def old_shape(text: str) -> str:
    """``text`` with its root ``concepts`` written ``ontology`` and each concept named in ``concept``."""
    text = re.sub(r"^concepts:", "ontology:", text, count=1, flags=re.MULTILINE)
    return re.sub(r"^- name: ", "- concept: ", text, flags=re.MULTILINE)


CURRENT_FLIGHTS = example("flights.ontology.yaml")
#: The flights ontology exactly as 2.1–2.3 vendored and stored it.
OLD_FLIGHTS = old_shape(CURRENT_FLIGHTS)
#: The CancelationReason identifier with a second role: a ternary identifying relationship.
TERNARY = OLD_FLIGHTS.replace("    - concept: CancelationCode\n",
                              "    - concept: CancelationCode\n    - concept: String\n", 1)
BACKENDS = {"yaml": YAMLStorage, "sqlite": SQLiteStorage}


def renamed(document: dict[str, Any]) -> dict[str, Any]:
    """An old-shape ontology with its two renames applied, every key kept in place."""
    out = {("concepts" if k == "ontology" else k): v for k, v in document.items()}
    out["concepts"] = [{("name" if k == "concept" else k): v for k, v in c.items()} for c in out["concepts"]]
    return out


async def stored(kind: str, base: Path, *, text: str = OLD_FLIGHTS) -> StorageBackend:
    """Ontology ``Flights`` stored as ``text`` past the save checks, beside the flights model and its mapping."""
    storage = await empty_store(kind, base, FLIGHTS_DS)
    await storage.save_semantic_model_text(data_source=FLIGHTS_DS, name=FLIGHTS_MODEL,
                                           text=example("flights.semantic_model.yaml"))
    await storage._save_ontology_text_impl(name=FLIGHTS, text=text)
    await storage._save_ontology_mapping_text_impl(data_source=FLIGHTS_DS, name=FLIGHTS_MAPPING,
                                                   text=example("flights.mapping.yaml"))
    return storage


def test_the_old_shape_keeps_comments_ordering_and_quoting() -> None:
    assert "# there must be at least one Airport" in OLD_FLIGHTS
    assert '  description: "Unit of measure for distance in feet"\n' in OLD_FLIGHTS
    assert OLD_FLIGHTS.index("\nname: Flights") < OLD_FLIGHTS.index("\nrequires:") < OLD_FLIGHTS.index("\nontology:")


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_stored_old_shape_ontology_loads_upgraded_with_one_warning(tmp_path: Path, kind: str) -> None:
    storage = await stored(kind, tmp_path)
    with recorded() as record:
        loaded, errors = await storage.load_ontologies()
    assert errors == []
    [ontology] = loaded
    assert ontology.name == FLIGHTS
    assert "ontology" not in ontology.data
    assert ontology.data["concepts"] == yaml.safe_load(CURRENT_FLIGHTS)["concepts"]
    assert upgrade_warning_names(record) == [FLIGHTS]
    assert await storage._get_ontology_text_impl(name=FLIGHTS) == OLD_FLIGHTS


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_stored_old_shape_ontology_upgrades(tmp_path: Path, kind: str) -> None:
    """Spec scenario: A stored old-shape ontology upgrades."""
    storage = await stored(kind, tmp_path)
    mapping = await storage._get_ontology_mapping_text_impl(data_source=FLIGHTS_DS, name=FLIGHTS_MAPPING)
    result = await asyncio.to_thread(upgrade, store_path(storage))
    assert result.code == 0, result
    assert f"ontology {FLIGHTS}: upgraded" in result.out.splitlines()
    assert await storage._get_ontology_text_impl(name=FLIGHTS) == CURRENT_FLIGHTS
    assert await storage._get_ontology_mapping_text_impl(data_source=FLIGHTS_DS, name=FLIGHTS_MAPPING) == mapping
    with recorded() as record:
        reopened = BACKENDS[kind](**({"base_dir": store_path(storage)} if kind == "yaml" else
                                     {"db_path": store_path(storage)}))
        _, errors = await reopened.load_ontologies()
        _, mapping_errors = await reopened.load_ontology_mappings()
    assert (errors, mapping_errors) == ([], [])
    assert upgrade_warning_names(record) == []
    again = await asyncio.to_thread(upgrade, store_path(storage))
    assert again.code == 0, again
    assert await storage._get_ontology_text_impl(name=FLIGHTS) == CURRENT_FLIGHTS


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_stored_old_shape_json_ontology_upgrades_keeping_its_text(tmp_path: Path, kind: str) -> None:
    old = yaml.safe_load(OLD_FLIGHTS)
    text = json.dumps(old, indent=2) + "\n"
    storage = await stored(kind, tmp_path, text=text)
    result = await asyncio.to_thread(upgrade, store_path(storage))
    assert result.code == 0, result
    assert await storage._get_ontology_text_impl(name=FLIGHTS) == json.dumps(renamed(old), indent=2) + "\n"


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_dry_run_shows_the_ontology_upgrade_and_writes_nothing(tmp_path: Path, kind: str) -> None:
    storage = await stored(kind, tmp_path)
    result = await asyncio.to_thread(upgrade, store_path(storage), "--dry-run")
    assert result.code == 0, result
    assert "\n-ontology:\n" in result.out
    assert "\n+concepts:\n" in result.out
    assert await storage._get_ontology_text_impl(name=FLIGHTS) == OLD_FLIGHTS


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_concurrent_edit_of_an_old_shape_ontology_is_not_overwritten(
        tmp_path: Path, kind: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """Spec scenario: A concurrent edit of an old-shape ontology is not overwritten."""
    storage = await stored(kind, tmp_path)
    edited = OLD_FLIGHTS.replace("description: Ontology of flights", "description: Edited meanwhile. Ontology of flights")
    assert edited != OLD_FLIGHTS
    backend = BACKENDS[kind]
    read = backend._get_ontology_text_impl
    edits: list[str] = []

    async def read_then_edit(self: Any, *, name: str) -> str | None:
        text = await read(self, name=name)
        if name == FLIGHTS and not edits:
            edits.append(name)
            await self._save_ontology_text_impl(name=name, text=edited)
        return text

    monkeypatch.setattr(backend, "_get_ontology_text_impl", read_then_edit)
    result = await asyncio.to_thread(upgrade, store_path(storage))
    monkeypatch.undo()
    assert edits == [FLIGHTS]
    assert result.code == 1, result
    assert any(FLIGHTS in line and "conflict" in line.lower() for line in (result.out + result.err).splitlines())
    assert await storage._get_ontology_text_impl(name=FLIGHTS) == edited


def test_a_yaml_ontology_edit_racing_the_upgrade_write_waits_for_it(
        tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    storage = asyncio.run(stored("yaml", tmp_path))
    edited = OLD_FLIGHTS.replace("description: Ontology of flights", "description: Edited meanwhile. Ontology of flights")
    other = YAMLStorage(base_dir=store_path(storage))
    write = yaml_storage._atomic_write_text
    racers: list[threading.Thread] = []

    def write_racing_an_edit(*, path: str, text: str, **kwargs: Any) -> None:
        if text == CURRENT_FLIGHTS and not racers:
            racer = threading.Thread(target=lambda: asyncio.run(other._save_ontology_text_impl(name=FLIGHTS, text=edited)))
            racers.append(racer)
            racer.start()
            racer.join(timeout=0.5)
            assert racer.is_alive(), "the edit landed inside the upgrade's compare-and-swap"
        write(path=path, text=text, **kwargs)

    monkeypatch.setattr(yaml_storage, "_atomic_write_text", write_racing_an_edit)
    result = upgrade(store_path(storage))
    [racer] = racers
    racer.join()
    monkeypatch.undo()
    assert result.code == 0, result
    assert asyncio.run(storage._get_ontology_text_impl(name=FLIGHTS)) == edited


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_stored_old_shape_ontology_failing_the_current_checks(tmp_path: Path, kind: str) -> None:
    """Spec scenario: A stored old-shape ontology failing the current checks."""
    assert TERNARY != OLD_FLIGHTS
    storage = await stored(kind, tmp_path, text=TERNARY)
    loaded, errors = await storage.load_ontologies()
    assert loaded == []
    [error] = errors
    assert (error.kind, error.name) == ("ontology", FLIGHTS)
    assert "an identifying relationship is binary" in error.cause_text
    assert "shape before Ossie 0.3.0" not in error.cause_text
    _, mapping_errors = await storage.load_ontology_mappings(data_source=FLIGHTS_DS)
    [unresolved] = mapping_errors
    assert unresolved.name == FLIGHTS_MAPPING
    assert FLIGHTS in unresolved.cause_text
    use = await storage.ontology_use(FLIGHTS_DS)
    assert [u.name for u in use.unresolved] == [FLIGHTS_MAPPING]
    result = await asyncio.to_thread(upgrade, store_path(storage))
    assert result.code == 1, result
    assert any(line.startswith(f"ontology {FLIGHTS}:") and not line.endswith(": upgraded")
               for line in result.out.splitlines()), result.out
    assert await storage._get_ontology_text_impl(name=FLIGHTS) == TERNARY
