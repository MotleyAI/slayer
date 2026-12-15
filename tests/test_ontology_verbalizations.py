"""Every ``verbalizes`` pattern names each role of its relationship exactly once, as ``{P}`` or ``{P:n}``.

The vendored validator predates apache/ossie #1014, so the rule is asserted directly. A problem names the
relationship, the pattern's position and the role (the placeholder as written).

Spec: ontologies/ontology-documents › Ontologies are checked when saved (Verbalizations in any role order; A
verbalization that repeats, misses or invents a role; Placeholders compare exactly).
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from tests._dev2243_fixtures import STORAGES
from tests._dev2474_fixtures import concept, empty_store, ontology_text, raises_refusal, refusal

INVALID = "OntologyDocumentInvalidError"
SHIPS = "Store.ships_to_in_days"


def stores(*verbalizes: str) -> str:
    """``Store.ships_to_in_days`` (roles ``Store`` named ``destination`` and ``NrDays``) verbalized as given."""
    return ontology_text(
        concept("NrDays", "ValueType", extends=["Integer"]),
        concept("Store", relationships=[{"name": "ships_to_in_days", "roles": [
            {"concept": "Store", "name": "destination"}, {"concept": "NrDays"}], "verbalizes": list(verbalizes)}]))


def flagged(*verbalizes: str) -> str:
    """Unary ``Store.closed`` verbalized as given."""
    return ontology_text(concept("Store", relationships=[{"name": "closed", "verbalizes": list(verbalizes)}]))


async def accepted(tmp_path: Path, text: str, *, kind: str = "yaml") -> None:
    storage = await empty_store(kind, tmp_path)
    await storage.save_ontology_text(name="shop", text=text, warnings_out=[])
    assert await storage.get_ontology_text("shop") == text


async def problems(tmp_path: Path, text: str, *, relationship: str, kind: str = "yaml") -> list[str]:
    """The refusal's verbalization problems of ``relationship``; nothing is stored."""
    storage = await empty_store(kind, tmp_path)
    with raises_refusal(INVALID) as info:
        await storage.save_ontology_text(name="shop", text=text)
    assert await storage.list_ontologies() == []
    found = [r for r in getattr(info.value, "reasons", []) if relationship in r and "verbaliz" in r.lower()]
    assert found, refusal(info.value)
    return found


def naming(lines: list[str], placeholder: str) -> list[str]:
    return [line for line in lines if placeholder in line]


def at(line: str, position: int) -> bool:
    return re.search(rf"(?<![\w{{:]){position}(?![\w}}])", line) is not None


# --------------------------------------------------------------------------- #
# Accepted
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("kind", STORAGES)
async def test_verbalizations_in_any_role_order(tmp_path: Path, kind: str) -> None:
    """Spec scenario: Verbalizations in any role order."""
    await accepted(tmp_path, stores("{Store:destination} receives shipments from { Store } in {NrDays}"), kind=kind)


async def test_every_role_in_declared_order(tmp_path: Path) -> None:
    await accepted(tmp_path, stores("{Store} ships to {Store:destination} in {NrDays}",
                                    "{ Store : destination } is shipped to by {Store} in {NrDays}"))


async def test_a_unary_relationship_names_its_concept(tmp_path: Path) -> None:
    await accepted(tmp_path, flagged("{Store} is closed"))


async def test_a_relationship_without_verbalizations_is_refused(tmp_path: Path) -> None:
    storage = await empty_store("yaml", tmp_path)
    with raises_refusal(INVALID) as info:
        await storage.save_ontology_text(name="shop", text=ontology_text(
            concept("Store", relationships=[{"name": "closed"}])))
    assert "verbalizes" in refusal(info.value)
    assert await storage.list_ontologies() == []


# --------------------------------------------------------------------------- #
# Refused
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("kind", STORAGES)
async def test_a_verbalization_that_repeats_misses_or_invents_a_role(tmp_path: Path, kind: str) -> None:
    """Spec scenario: A verbalization that repeats, misses or invents a role."""
    found = await problems(tmp_path, stores("{Store} ships to {Store} in {NrDays}", "{_} ships to {Store:destination}"),
                           relationship=SHIPS, kind=kind)
    assert len(found) == 5, found
    [invented] = naming(found, "{_}")
    assert at(invented, 1)
    [missed_name] = naming(found, "{Store:destination}")
    assert at(missed_name, 0)
    [missed_days] = naming(found, "{NrDays}")
    assert at(missed_days, 1)
    assert len([line for line in naming(found, "{Store}") if line != invented]) == 2


async def test_placeholders_compare_exactly(tmp_path: Path) -> None:
    """Spec scenario: Placeholders compare exactly."""
    text = ontology_text(concept("Salary", "ValueType", extends=["Decimal"]),
                         concept("Person", relationships=[{"name": "earns", "roles": [{"concept": "Salary"}],
                                                           "verbalizes": ["{person} earns {Salary}"]}]))
    found = await problems(tmp_path, text, relationship="Person.earns")
    assert len(found) == 2, found
    assert len(naming(found, "{person}")) == 1
    assert len(naming(found, "{Person}")) == 1
    assert not naming(found, "{Salary}")


async def test_a_second_pattern_is_checked_on_its_own(tmp_path: Path) -> None:
    found = await problems(tmp_path, stores("{Store} ships to {Store:destination} in {NrDays}",
                                            "{Store} ships to {Store:destination}"), relationship=SHIPS)
    [missed] = found
    assert "{NrDays}" in missed
    assert at(missed, 1)


async def test_a_pattern_with_no_placeholder_misses_every_role(tmp_path: Path) -> None:
    found = await problems(tmp_path, stores("ships somewhere"), relationship=SHIPS)
    assert len(found) == 3, found
    for placeholder in ("{Store}", "{Store:destination}", "{NrDays}"):
        assert len(naming(found, placeholder)) == 1, (placeholder, found)


@pytest.mark.parametrize(("verbalizes", "named"), [
    pytest.param(["{_} is closed"], ["{_}", "{Store}"], id="underscore"),
    pytest.param(["Store is closed"], ["{Store}"], id="no-placeholder"),
    pytest.param(["{Store} is closed by {Store}"], ["{Store}"], id="repeated"),
])
async def test_a_unary_relationship_is_checked_too(tmp_path: Path, verbalizes: list[str], named: list[str]) -> None:
    found = await problems(tmp_path, flagged(*verbalizes), relationship="Store.closed")
    assert len(found) == len(named), found
    for placeholder in named:
        assert naming(found, placeholder), (placeholder, found)


async def test_each_relationship_is_named_in_its_own_problems(tmp_path: Path) -> None:
    text = ontology_text(concept("Store", relationships=[{"name": "closed", "verbalizes": ["{_} is closed"]}]),
                         concept("Shop", relationships=[{"name": "closed", "verbalizes": ["{Store} is closed"]}]))
    found = await problems(tmp_path, text, relationship=".closed")
    assert len(naming(found, "Store.closed")) == 2, found
    assert len(naming(found, "Shop.closed")) == 2, found
