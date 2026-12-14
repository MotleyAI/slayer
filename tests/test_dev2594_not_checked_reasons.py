"""Every ``requires`` entry not checked, failed check and unresolved mapping is listed with a typed reason.

Spec: ontologies/ontology-use › Every rule not checked is listed with its reason.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from slayer.core.errors import ConceptQueryReason
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.ontology.ontology import Ontology
from slayer.ontology.rules import read_requires_rules
from tests._dev2474_fixtures import (
    FLIGHTS, FLIGHTS_DS, FLIGHTS_MAPPING, FLIGHTS_MODEL, component, concept, dump, edited, example, hide, load,
    ontology_text, rel, view,
)
from tests._dev2475_fixtures import flights_model, ontology_findings, text_of, validate
from tests._dev2476_fixtures import (
    ANCESTOR_RULES, PEOPLE, PEOPLE_DS, ancestors, documents_engine, not_evaluated, people, people_ontology,
)
from tests._dev2594_fixtures import SAME_CARRIER, flights_seeded, reason_of, unchecked
from tests._stored_format_fixtures import folder
from tests._stored_format_fixtures import model_file as stored_model_file

#: entry → (reason, what its detail names); each on ``Person``, save ``child.earns > 0`` on ``Person.parent_of``.
REASONS = {
    "Person.gain > 0": ("unknown_name", "gain"),
    "PERSONS.earns > 0": ("dataset_field", "PERSONS"),
    "child.earns > 0": ("not_functional", "parent_of"),
    "Person.earns <= SUM[Person.earns]": ("outside_subset", ""),
    "Person.ssn <> 'X'": ("not_mapped", "ssn"),
}
HIDDEN = ("AIRCRAFT", "serial_nr", "nr_seats")


def _with_reasons(document: dict[str, Any]) -> None:
    person = component(document, "Person")
    person["requires"] = [e for e in REASONS if e != "child.earns > 0"]
    [parent_of] = [r for r in person["relationships"] if r["name"] == "parent_of"]
    parent_of["requires"] = ["child.earns > 0"]


async def test_each_reason(tmp_path: Path) -> None:
    """Spec scenario: Each reason."""
    documents = people(without=("ssn",))
    documents.ontology = (PEOPLE, edited(people_ontology(), _with_reasons))
    async with documents_engine(documents, "duckdb", tmp_path) as engine:
        found = await validate(engine, PEOPLE_DS)
    for entry, (reason, naming) in REASONS.items():
        [listed] = unchecked(found, entry)
        assert (listed.ontology, reason_of(listed)) == (PEOPLE, reason), listed.summary
        assert listed.detail, listed.summary
        assert naming in listed.detail, listed.summary
        assert reason in listed.summary
        assert listed.detail in listed.summary
    [functional] = unchecked(found, "child.earns > 0")
    assert functional.relationship == "Person.parent_of"
    assert {f.concept for e in REASONS for f in unchecked(found, e)} == {"Person"}


async def test_a_rule_that_is_not_evaluated_is_listed(tmp_path: Path) -> None:
    """Spec scenario: A rule that is not evaluated is listed."""
    async with documents_engine(people(extra=(ancestors(),)), "duckdb", tmp_path) as engine:
        found = ontology_findings(await validate(engine, PEOPLE_DS))
    for entry in ANCESTOR_RULES:
        assert len(not_evaluated(found, "Person.ancestor_of", "recursive", entry)) == 1
        assert unchecked(found, entry) == []


async def test_a_rule_reading_a_member_that_is_not_evaluated(tmp_path: Path) -> None:
    """A rule reading the recursive ``Person.ancestor_of`` is not checked for its dependency, naming it."""
    entry = "EXISTS ( Person.ancestor_of ) OR Person.earns > 0"
    documents = people(extra=(ancestors(),))
    documents.ontology = (PEOPLE, edited(documents.ontology[1],
                                         lambda d: component(d, "Person").setdefault("requires", []).append(entry)))
    async with documents_engine(documents, "duckdb", tmp_path) as engine:
        [listed] = unchecked(await validate(engine, PEOPLE_DS), entry)
    assert (reason_of(listed), listed.detail) == ("unevaluated_dependency", "Person.ancestor_of")


def _broken_latitude(text: str) -> str:
    """The model with ``AIRPORT.latitude`` read as ``CAST(name AS DOUBLE)``, which the database refuses."""
    document = load(text)
    [airport] = [d for d in document["datasets"] if d["name"] == "AIRPORT"]
    [latitude] = [f for f in airport["fields"] if f["name"] == "latitude"]
    latitude["expression"] = {"sql": "CAST(name AS DOUBLE)"}
    return dump(document)


async def test_a_check_the_database_rejects(tmp_path: Path) -> None:
    """Spec scenario: A check the database rejects."""
    entry = "Airport.latitude <= 90"
    ontology = edited(example("flights.ontology.yaml"), lambda d: component(d, "Airport")["requires"].append(entry))
    documents = flights_seeded(ontology=ontology, model=_broken_latitude(flights_model(typed=True)))
    async with documents_engine(documents, "duckdb", tmp_path) as engine:
        found = await validate(engine)
    for failed in (*unchecked(found, entry), *unchecked(found, "DegreesLatitude <= 90")):
        assert reason_of(failed) == "query_failed", failed.summary
        assert any(s in (failed.detail or "") for s in ("Hartsfield", "onversion")), failed.detail
    assert unchecked(found, entry)
    assert unchecked(found, "DegreesLatitude <= 90")
    assert [f for f in ontology_findings(found, "rule") if f.constraint == "COUNT[Carrier] > 0"], "the rest still run"


async def test_an_unresolved_mapping(tmp_path: Path) -> None:
    async with documents_engine(flights_seeded(), "duckdb", tmp_path) as engine:
        model_file = folder(tmp_path, data_source=FLIGHTS_DS) / stored_model_file(
            "yaml", tmp_path, FLIGHTS_MODEL, data_source=FLIGHTS_DS)
        document = load(model_file.read_text(encoding="utf-8"))
        [flight_set] = [d for d in document["datasets"] if d["name"] == "FLIGHT"]
        flight_set["fields"] = [f for f in flight_set["fields"] if f["name"] != "dep_delay"]
        model_file.write_text(dump(document), encoding="utf-8")
        found = ontology_findings(await validate(engine))
    [listed] = [f for f in found if f.check == "not_checked" and f.mapping == FLIGHTS_MAPPING and f.constraint is None]
    assert (listed.ontology, reason_of(listed)) == (FLIGHTS, "unresolved_mapping")
    assert "dep_delay" in (listed.detail or "")


async def test_a_hidden_dataset(tmp_path: Path) -> None:
    """Spec scenario: A hidden dataset."""
    async with documents_engine(flights_seeded(), "duckdb", tmp_path) as engine:
        await hide(engine.storage, "AIRCRAFT", data_source=FLIGHTS_DS)
        caller = SlayerQueryEngine(storage=view(engine.storage))
        try:
            found = await validate(caller)
        finally:
            await caller.aclose()
    [listed] = unchecked(found, SAME_CARRIER)
    assert reason_of(listed) == "not_mapped"
    assert listed.detail
    assert not [text_of(f) for f in ontology_findings(found) if any(h in text_of(f) for h in HIDDEN)]


@pytest.mark.parametrize("entry", ["Delay < COUNT[Flight]", "COUNT[Flight WHERE Flight.route(Route) GROUP BY Route] > 0",
                                   "1 > 2"])
async def test_a_value_or_document_rule_outside_the_subset(tmp_path: Path, entry: str) -> None:
    def change(document: dict[str, Any]) -> None:
        if entry.startswith("Delay"):
            component(document, "Delay")["requires"] = [entry]
        else:
            document["requires"].append(entry)

    documents = flights_seeded(ontology=edited(example("flights.ontology.yaml"), change))
    async with documents_engine(documents, "duckdb", tmp_path) as engine:
        found = await validate(engine)
    [listed] = unchecked(found, entry)
    assert reason_of(listed) == "outside_subset"
    assert listed.position is None


# --------------------------------------------------------------------------- #
# Names resolve as Ossie compares them; list members keep the operand's kind
# --------------------------------------------------------------------------- #
def _readings(*components: dict[str, Any]) -> dict[str, Any]:
    """Each ``requires`` entry of an ontology of ``components``, read."""
    return {r.entry: r for r in read_requires_rules(Ontology.of(load(ontology_text(*components))))}


def test_a_list_member_of_another_kind() -> None:
    found = _readings(concept("Code", "ValueType", extends=["String"], requires=["Code IN (1)", "Code IN ('A', NULL)"]))
    assert (found["Code IN (1)"].reason, found["Code IN ('A', NULL)"].reason) == (ConceptQueryReason.TYPE_MISMATCH, None)


@pytest.mark.parametrize("entry", ["Airport.latitude", "airport.latitude", "AIRPORT.LATITUDE"])
def test_a_required_link_in_any_case(entry: str) -> None:
    found = _readings(concept("Lat", "ValueType", extends=["Decimal"]), concept(
        "Airport", identify_by=["code"], requires=[entry],
        relationships=[rel("code", "String", multiplicity="OneToOne"), rel("latitude", "Lat")]))
    assert found[entry].required_link


@pytest.mark.parametrize(("entry", "checked"), [
    ('Employee <> "manager"', True), ("Employee <> MANAGER", True), ('Employee <> "MANAGER"', False),
])
def test_a_quoted_role_is_its_declared_spelling(entry: str, checked: bool) -> None:
    found = _readings(concept("Employee", identify_by=["id"], relationships=[
        rel("id", "String", multiplicity="OneToOne"),
        rel("reports_to", {"concept": "Employee", "name": "manager"}, multiplicity="ManyToOne", requires=[entry])]))
    assert found[entry].evaluated is checked, found[entry].detail
