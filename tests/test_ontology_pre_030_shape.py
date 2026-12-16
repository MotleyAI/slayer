"""An ontology in the shape before Ossie 0.3.0 (root ``ontology``, concepts named in ``concept``) is refused on every
surface with one reason, and one already stored loads upgraded, resolves its mappings and is never rewritten by a load.

Spec: ontologies/ontology-documents › The ontology shape before Ossie 0.3.0 is refused as input and upgraded when stored.
"""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

import pytest
import yaml
from fastapi.testclient import TestClient

from slayer.api.server import create_app
from slayer.client.slayer_client import SlayerClient
from slayer.storage.base import StorageBackend
from tests._cli_inprocess import run_cli_in_process
from tests._dataset_access_fixtures import mcp_text
from tests._dev2243_fixtures import STORAGES
from tests._stored_format_fixtures import recorded, upgrade_warning_names
from tests._dev2474_fixtures import (
    FLIGHTS, FLIGHTS_DS, FLIGHTS_MAPPING, FLIGHTS_MODEL, empty_store, example, offline, raises_refusal,
    refusal_text, run_import, write,
)

INVALID = "OntologyDocumentInvalidError"


def old_shape(text: str) -> str:
    """``text`` with its root ``concepts`` written ``ontology`` and each concept named in ``concept``."""
    text = re.sub(r"^concepts:", "ontology:", text, count=1, flags=re.MULTILINE)
    return re.sub(r"^- name: ", "- concept: ", text, flags=re.MULTILINE)


OLD_FLIGHTS = old_shape(example("flights.ontology.yaml"))


def names_both_renames(reason: str) -> bool:
    words = set(re.findall(r"\w+", reason))
    return {"ontology", "concepts", "concept", "name"} <= words


def strings(value: Any) -> str:
    """Every string in a JSON value, one per line."""
    if isinstance(value, dict):
        return "\n".join(strings(v) for v in value.values())
    if isinstance(value, list):
        return "\n".join(strings(v) for v in value)
    return str(value)


async def the_reason(base: Path) -> str:
    """The one reason a save of ``OLD_FLIGHTS`` is refused with."""
    storage = await empty_store("yaml", base)
    with raises_refusal(INVALID) as info:
        await storage.save_ontology_text(name=FLIGHTS, text=OLD_FLIGHTS)
    reasons = list(getattr(info.value, "reasons", []))
    assert len(reasons) == 1, reasons
    assert names_both_renames(reasons[0]), reasons[0]
    return reasons[0]


def test_the_old_shape_is_the_flights_example_before_the_renames() -> None:
    assert "\nontology:\n- concept: NrFeet\n" in OLD_FLIGHTS
    assert "\n- concept: Airport\n" in OLD_FLIGHTS
    assert "\nconcepts:" not in OLD_FLIGHTS


# --------------------------------------------------------------------------- #
# Refused on save, on every surface
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("kind", STORAGES)
async def test_an_old_shape_ontology_is_refused_on_save(tmp_path: Path, kind: str) -> None:
    """Spec scenario: An old-shape ontology is refused on save (the Python storage API)."""
    await the_reason(tmp_path / "reason")
    storage = await empty_store(kind, tmp_path / "store")
    with raises_refusal(INVALID):
        await storage.save_ontology_text(name=FLIGHTS, text=OLD_FLIGHTS)
    assert await storage.list_ontologies() == []


async def test_the_python_client_refuses_it(tmp_path: Path) -> None:
    reason = await the_reason(tmp_path / "reason")
    storage = await empty_store("yaml", tmp_path / "store")
    client = SlayerClient(storage=storage)
    with pytest.raises(ValueError) as info:
        await client.create_ontology(content=OLD_FLIGHTS)
    assert reason in str(info.value)
    assert await storage.list_ontologies() == []


async def test_rest_refuses_it(tmp_path: Path) -> None:
    reason = await the_reason(tmp_path / "reason")
    storage = await empty_store("yaml", tmp_path / "store")
    response = TestClient(create_app(storage=storage)).post("/ontologies", json={"content": OLD_FLIGHTS})
    assert response.status_code == 400
    assert reason in strings(response.json())
    assert await storage.list_ontologies() == []


async def test_the_cli_refuses_it(tmp_path: Path) -> None:
    reason = await the_reason(tmp_path / "reason")
    storage = await empty_store("yaml", tmp_path / "store")
    source = write(tmp_path / "flights.ontology.yaml", OLD_FLIGHTS)
    result = run_cli_in_process(["ontologies", "create", str(source), "--storage", str(tmp_path / "store" / "store")])
    assert result.returncode != 0
    assert reason in result.stderr
    assert await storage.list_ontologies() == []


async def test_mcp_refuses_it(tmp_path: Path) -> None:
    reason = await the_reason(tmp_path / "reason")
    storage = await empty_store("yaml", tmp_path / "store")
    assert reason in await mcp_text(storage, "create_ontology", content=OLD_FLIGHTS)
    assert await storage.list_ontologies() == []


async def test_an_old_shape_ontology_is_refused_on_import(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Spec scenario: An old-shape ontology is refused on import."""
    offline(monkeypatch)
    reason = await the_reason(tmp_path / "reason")
    storage = await empty_store("yaml", tmp_path / "store", FLIGHTS_DS)
    write(tmp_path / "in" / "flights.semantic_model.yaml", example("flights.semantic_model.yaml"))
    write(tmp_path / "in" / "flights.ontology.yaml", OLD_FLIGHTS)
    result = await run_import(storage, tmp_path / "in", data_source=FLIGHTS_DS)
    assert reason in refusal_text(result, "flights.ontology.yaml")
    assert await storage.list_ontologies() == []
    assert await storage.list_semantic_models(FLIGHTS_DS) == [(FLIGHTS_DS, FLIGHTS_MODEL)]


# --------------------------------------------------------------------------- #
# Stored in the old shape
# --------------------------------------------------------------------------- #
async def stored_old_shape(kind: str, base: Path) -> StorageBackend:
    """Ontology ``Flights`` stored in the old shape, the flights model, and ``flights_mapping`` targeting it, written
    past the save checks."""
    storage = await empty_store(kind, base, FLIGHTS_DS)
    await storage.save_semantic_model_text(data_source=FLIGHTS_DS, name=FLIGHTS_MODEL,
                                           text=example("flights.semantic_model.yaml"))
    await storage._save_ontology_text_impl(name=FLIGHTS, text=OLD_FLIGHTS)
    await storage._save_ontology_mapping_text_impl(data_source=FLIGHTS_DS, name=FLIGHTS_MAPPING,
                                                   text=example("flights.mapping.yaml"))
    return storage


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_stored_old_shape_ontology(tmp_path: Path, kind: str) -> None:
    """Spec scenario: A stored old-shape ontology."""
    storage = await stored_old_shape(kind, tmp_path / "store")

    assert await storage.list_ontologies() == [FLIGHTS]
    with recorded() as record:
        loaded, errors = await storage.load_ontologies()
    assert errors == []
    assert [o.name for o in loaded] == [FLIGHTS]
    assert "concepts" in loaded[0].data
    assert upgrade_warning_names(record) == [FLIGHTS]
    assert "Airport" in await mcp_text(storage, "inspect", entity_type="ontology", reference=FLIGHTS)

    assert await storage.ontology_mapping_problems(FLIGHTS_MAPPING, FLIGHTS_DS) == []
    _, mapping_errors = await storage.load_ontology_mappings(data_source=FLIGHTS_DS)
    assert mapping_errors == []
    assert await storage._get_ontology_text_impl(name=FLIGHTS) == OLD_FLIGHTS

    await storage.edit_ontology(FLIGHTS, description="Edited.", warnings_out=[])
    edited = yaml.safe_load(await storage._get_ontology_text_impl(name=FLIGHTS) or "")
    assert edited["description"] == "Edited."
    assert "ontology" not in edited
    assert [c["name"] for c in edited["concepts"]][:2] == ["NrFeet", "NrPounds"]
    assert all("concept" not in c for c in edited["concepts"])

    assert await storage.delete_ontology_mapping(FLIGHTS_MAPPING, FLIGHTS_DS) is True
    assert await storage.delete_ontology(FLIGHTS) is True
    assert await storage.list_ontologies() == []


async def test_ontology_use_lists_it_and_resolves_the_mapping(tmp_path: Path) -> None:
    storage = await stored_old_shape("yaml", tmp_path / "store")
    use = await storage.ontology_use(FLIGHTS_DS)
    assert FLIGHTS in use.ontologies
    assert [m.name for m in use.mappings] == [FLIGHTS_MAPPING]
    assert use.unresolved == []


async def test_saving_a_mapping_against_it_succeeds(tmp_path: Path) -> None:
    storage = await stored_old_shape("yaml", tmp_path / "store")
    await storage.save_ontology_mapping_text(data_source=FLIGHTS_DS, name=FLIGHTS_MAPPING,
                                             text=example("flights.mapping.yaml"))
    assert await storage.ontology_mapping_problems(FLIGHTS_MAPPING, FLIGHTS_DS) == []
    assert await storage._get_ontology_text_impl(name=FLIGHTS) == OLD_FLIGHTS


@pytest.mark.parametrize("kind", STORAGES)
async def test_no_load_rewrites_it(tmp_path: Path, kind: str) -> None:
    storage = await stored_old_shape(kind, tmp_path / "store")
    stored = tmp_path / "store" / "store" / "ontologies" / f"{FLIGHTS}.yaml"
    await storage.load_ontologies()
    await storage.ontology_use(FLIGHTS_DS)
    await storage.load_ontology_mappings()
    await mcp_text(storage, "inspect", entity_type="ontology", reference=FLIGHTS)
    await mcp_text(storage, "inspect", entity_type="ontology_mapping", reference=f"{FLIGHTS_DS}.{FLIGHTS_MAPPING}")
    assert await storage._get_ontology_text_impl(name=FLIGHTS) == OLD_FLIGHTS
    if kind == "yaml":
        assert stored.read_bytes() == OLD_FLIGHTS.encode("utf-8")
