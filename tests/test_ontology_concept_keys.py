"""An ontology's concepts are its root ``concepts``, each named in ``name``; SLayer reads, edits and writes those keys.

Spec: ontologies/ontology-documents › Ontology and mapping documents are recognised by Ossie's keys.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from tests._dataset_access_fixtures import mcp_text
from tests._dev2243_fixtures import STORAGES
from tests._dev2474_fixtures import (
    FLIGHTS, FLIGHTS_DS, FLIGHTS_MAPPING, component, empty_store, example, flights_store, load,
)
from tests._dev2475_fixtures import inspect_json

COUNTRY = {"name": "Country", "type": "EntityType"}
#: (file, stored name) of every vendored ontology example.
ONTOLOGIES = [("flights.ontology.yaml", FLIGHTS), ("flights.yaml", FLIGHTS),
              ("sap_business_partner.ontology.yaml", "sap_business_partner"), ("people.ontology.yaml", "people"),
              ("foaf_owl_import.yaml", "foaf")]


@pytest.mark.parametrize(("file", "name"), ONTOLOGIES, ids=[f for f, _ in ONTOLOGIES])
async def test_every_vendored_ontology_saves_as_an_ontology(tmp_path: Path, file: str, name: str) -> None:
    storage = await empty_store("yaml", tmp_path)
    await storage.save_ontology_text(name=name, text=example(file), warnings_out=[])
    assert await storage.get_ontology_text(name) == example(file)


@pytest.mark.parametrize("kind", STORAGES)
async def test_an_upstream_ontology_is_recognised(tmp_path: Path, kind: str) -> None:
    """Spec scenario: An upstream ontology is recognised."""
    text = example("flights.ontology.yaml")
    assert [c["name"] for c in load(text)["concepts"]][:2] == ["NrFeet", "NrPounds"]
    storage = await empty_store(kind, tmp_path)
    await storage.save_ontology_text(name=FLIGHTS, text=text)
    assert await storage.list_ontologies() == [FLIGHTS]


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_mapping_document_is_recognised(tmp_path: Path, kind: str) -> None:
    """Spec scenario: A mapping document is recognised."""
    storage = await flights_store(kind, tmp_path)
    assert await storage.list_ontology_mappings() == [(FLIGHTS_DS, FLIGHTS_MAPPING)]
    assert await storage.ontology_mapping_problems(FLIGHTS_MAPPING, FLIGHTS_DS) == []


def _added_at_the_end(before: str, after: str | None, added: dict[str, Any]) -> None:
    """``after`` is ``before`` with ``added`` listed last under ``concepts``, every other byte kept."""
    assert after is not None
    assert after.startswith(before)
    assert "\n- name: Country\n" in after[len(before) - 1:]
    assert load(after)["concepts"] == [*load(before)["concepts"], added]
    assert "ontology" not in load(after)


@pytest.mark.parametrize("kind", STORAGES)
async def test_an_edit_writes_the_new_keys(tmp_path: Path, kind: str) -> None:
    """Spec scenario: An edit writes the new keys."""
    storage = await flights_store(kind, tmp_path)
    await storage.edit_ontology(FLIGHTS, concepts=[COUNTRY], warnings_out=[])
    _added_at_the_end(example("flights.ontology.yaml"), await storage.get_ontology_text(FLIGHTS), COUNTRY)


async def test_an_mcp_edit_writes_the_new_keys(tmp_path: Path) -> None:
    storage = await flights_store("yaml", tmp_path)
    await mcp_text(storage, "edit_ontology", name=FLIGHTS, concepts=[COUNTRY])
    _added_at_the_end(example("flights.ontology.yaml"), await storage.get_ontology_text(FLIGHTS), COUNTRY)


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_concept_is_replaced_and_removed_by_name(tmp_path: Path, kind: str) -> None:
    storage = await flights_store(kind, tmp_path, mapping=False)
    described = {**COUNTRY, "description": "A country."}
    await storage.edit_ontology(FLIGHTS, concepts=[COUNTRY], warnings_out=[])
    await storage.edit_ontology(FLIGHTS, concepts=[described], warnings_out=[])
    assert component(load(await storage.get_ontology_text(FLIGHTS) or ""), "Country") == described
    await storage.edit_ontology(FLIGHTS, remove_concepts=["Country"], warnings_out=[])
    assert await storage.get_ontology_text(FLIGHTS) == example("flights.ontology.yaml")


async def test_mcp_replaces_and_removes_a_concept_by_name(tmp_path: Path) -> None:
    storage = await flights_store("yaml", tmp_path, mapping=False)
    described = {**COUNTRY, "description": "A country."}
    await mcp_text(storage, "edit_ontology", name=FLIGHTS, concepts=[COUNTRY])
    await mcp_text(storage, "edit_ontology", name=FLIGHTS, concepts=[described])
    assert component(load(await storage.get_ontology_text(FLIGHTS) or ""), "Country") == described
    await mcp_text(storage, "edit_ontology", name=FLIGHTS, remove_concepts=["Country"])
    assert await storage.get_ontology_text(FLIGHTS) == example("flights.ontology.yaml")


async def test_a_relationship_edit_still_names_its_concept(tmp_path: Path) -> None:
    storage = await flights_store("yaml", tmp_path)
    country = {"name": "country", "roles": [{"concept": "String"}], "verbalizes": ["{Carrier} is based in {String}"]}
    await storage.edit_ontology(FLIGHTS, relationships=[{"concept": "Carrier", "relationship": country}],
                                warnings_out=[])
    assert country in component(load(await storage.get_ontology_text(FLIGHTS) or ""), "Carrier")["relationships"]


async def test_the_concept_graph_names_each_concept_in_name(tmp_path: Path) -> None:
    storage = await flights_store("yaml", tmp_path)
    payload = await inspect_json(storage, FLIGHTS, "ontology")
    declared = [c["name"] for c in load(example("flights.ontology.yaml"))["concepts"]]
    assert [c.get("name") for c in payload["concept_graph"]] == declared
    assert all("concept" not in c for c in payload["concept_graph"])
    assert payload["concepts"] == declared
