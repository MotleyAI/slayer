"""Document, entity and relationship ``requires`` entries checked against the data by ``validate_datasets``.

Spec: ontologies/ontology-use › Rules are checked against the data.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from slayer.core.policy import ColumnFilterRuleset, SessionPolicy
from tests._dev2474_fixtures import (
    FLIGHTS, FLIGHTS_DS, FLIGHTS_MAPPING, FLIGHTS_MODEL, component, dump, edited, example, load,
)
from tests._dev2475_fixtures import validate
from tests._dev2476_fixtures import BACKENDS, PEOPLE, SHOP, documents_engine, people, people_ontology, shop
from tests._dev2594_fixtures import (
    F7, F8, F9, FLIGHTS_RULES, HR_DS, POSITIVE_ID, R9, SAME_CARRIER, SCHEDULED, flight, flights_seeded, hr,
    payments, rule, rules_of, sampled, unchecked, with_rows,
)


async def findings_of(documents: Any, backend: str, base: Path, **engine_kwargs: Any) -> list[Any]:
    async with documents_engine(documents, backend, base, **engine_kwargs) as engine:
        return await validate(engine, documents.data_source)


@pytest.mark.parametrize("backend", BACKENDS)
async def test_the_flights_rules_are_checked(tmp_path: Path, backend: str) -> None:
    """Spec scenario: The flights rules are checked."""
    found = await findings_of(flights_seeded(), backend, tmp_path)
    for entry in FLIGHTS_RULES:
        checked = rule(found, entry)
        assert (checked.ontology, checked.mapping, checked.violations, checked.samples) == (
            FLIGHTS, FLIGHTS_MAPPING, 0, [])
        assert unchecked(found, entry) == []


@pytest.mark.parametrize("backend", BACKENDS)
async def test_each_rule_names_what_it_checks(tmp_path: Path, backend: str) -> None:
    """A relationship rule names its relationship, a document rule no concept or relationship."""
    found = await findings_of(flights_seeded(), backend, tmp_path)
    document = rule(found, "COUNT[Airport] > 0")
    assert (document.concept, document.relationship) == (None, None)
    assert rule(found, SCHEDULED).relationship == "Flight.scheduled_departure"
    assert rule(found, SAME_CARRIER).relationship == "Flight.aircraft"
    assert rule(found, "NOT Route.departure(Airport)").relationship == "Route.destination"
    assert all(rule(found, entry).summary for entry in FLIGHTS_RULES)


@pytest.mark.parametrize("backend", BACKENDS)
async def test_no_airports(tmp_path: Path, backend: str) -> None:
    """Spec scenario: No airports."""
    found = await findings_of(flights_seeded(empty=("AIRPORTS",)), backend, tmp_path)
    airports = rule(found, "COUNT[Airport] > 0")
    assert (airports.violations, airports.samples) == (1, [])
    assert rule(found, "COUNT[Carrier] > 0").violations == 0


@pytest.mark.parametrize("backend", BACKENDS)
async def test_arrival_before_departure(tmp_path: Path, backend: str) -> None:
    """Spec scenario: Arrival before departure."""
    found = await findings_of(flights_seeded(add={"FLIGHTS": [F9]}), backend, tmp_path)
    checked = rule(found, SCHEDULED)
    assert (checked.violations, sampled(checked)) == (1, ["F9"])
    assert rule(found, "Flight.departs_at < Flight.arrives_at").violations == 0


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_missing_link_violates(tmp_path: Path, backend: str) -> None:
    """Spec scenario: A missing link violates."""
    found = await findings_of(flights_seeded(add={"FLIGHTS": [F8]}), backend, tmp_path)
    checked = rule(found, SCHEDULED)
    assert (checked.violations, sampled(checked)) == (1, ["F8"])


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_flight_without_the_checked_link_is_not_checked(tmp_path: Path, backend: str) -> None:
    """Canceled F3 has no ``departs_at`` link, so ``Flight.departs_at`` checks no link of it."""
    found = await findings_of(flights_seeded(), backend, tmp_path)
    assert rule(found, "Flight.departs_at < Flight.arrives_at").violations == 0


@pytest.mark.parametrize("backend", BACKENDS)
async def test_an_aircraft_of_another_carrier(tmp_path: Path, backend: str) -> None:
    """Spec scenario: An aircraft of another carrier."""
    found = await findings_of(flights_seeded(add={"FLIGHTS": [F7]}), backend, tmp_path)
    checked = rule(found, SAME_CARRIER)
    assert (checked.violations, sampled(checked)) == (1, ["F7"])


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_route_back_to_its_own_airport(tmp_path: Path, backend: str) -> None:
    """Spec scenario: A route back to its own airport."""
    found = await findings_of(flights_seeded(add={"ROUTES": [R9]}), backend, tmp_path)
    for entry in ("NOT Route.departure(Airport)", "NOT Route.destination(Airport)"):
        checked = rule(found, entry)
        assert (checked.violations, sampled(checked)) == (1, ["R9"])


@pytest.mark.parametrize("backend", BACKENDS)
async def test_entity_inequality_between_roles(tmp_path: Path, backend: str) -> None:
    """Spec scenario: Entity inequality between roles."""
    documents = hr(("E1", "ACTIVE", "D1", None), ("E2", "ACTIVE", "D1", "E1"), ("E3", "ON_LEAVE", "D1", "E3"))
    found = await findings_of(documents, backend, tmp_path)
    checked = rule(found, "Employee <> manager")
    assert checked.relationship == "Employee.reports_to"
    assert (checked.violations, sampled(checked)) == (1, ["E3"])
    assert checked.data_source == HR_DS


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_subtypes_objects_are_checked(tmp_path: Path, backend: str) -> None:
    """Spec scenario: A subtype's objects are checked."""
    found = await findings_of(payments(cards=[3, -4]), backend, tmp_path)
    checked = rule(found, POSITIVE_ID)
    assert checked.concept == "Payment"
    assert (checked.violations, sampled(checked)) == (1, ["-4"])


@pytest.mark.parametrize("backend", BACKENDS)
async def test_an_object_mapped_twice_is_one_violation(tmp_path: Path, backend: str) -> None:
    """Card -4 mapped from two rows is one object, one violation."""
    found = await findings_of(payments(cards=[-4, -4]), backend, tmp_path)
    assert (rule(found, POSITIVE_ID).violations, sampled(rule(found, POSITIVE_ID))) == (1, ["-4"])


def _parent_of_requires(entry: str) -> str:
    def change(document: dict[str, Any]) -> None:
        [parent_of] = [r for r in component(document, "Person")["relationships"] if r["name"] == "parent_of"]
        parent_of["requires"] = [entry]
    return edited(people_ontology(), change)


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_subject_with_several_links(tmp_path: Path, backend: str) -> None:
    """Spec scenario: A subject with several links (person 1, earning 4000, is the parent of 2, 3 and 5)."""
    entry = "Person.earns > 5000"
    documents = with_rows(people(), "persons", (5, "S5", 1000.0, 100.0, False, 1))
    documents.ontology = (PEOPLE, _parent_of_requires(entry))
    found = await findings_of(documents, backend, tmp_path)
    checked = rule(found, entry)
    assert checked.relationship == "Person.parent_of"
    assert (checked.violations, sampled(checked)) == (1, ["1"])


def _split_mapping() -> tuple[str, str]:
    """The flights mapping without ``Carrier``, and a second mapping holding only ``Carrier``."""
    document = load(example("flights.mapping.yaml"))
    carrier = [m for m in document["concept_mappings"] if m["concept"] == "Carrier"]
    document["concept_mappings"] = [m for m in document["concept_mappings"] if m["concept"] != "Carrier"]
    second = {"version": document["version"], "name": "carriers_mapping", "ontology_ref": {"name": FLIGHTS},
              "semantic_model_ref": {"name": FLIGHTS_MODEL}, "concept_mappings": carrier}
    return dump(document), dump(second)


@pytest.mark.parametrize("backend", BACKENDS)
async def test_two_mappings_one_check(tmp_path: Path, backend: str) -> None:
    """Spec scenario: Two mappings, one check."""
    first, second = _split_mapping()
    documents = flights_seeded()
    documents.mappings = [(FLIGHTS_MAPPING, first), ("carriers_mapping", second)]
    found = await findings_of(documents, backend, tmp_path)
    for entry in FLIGHTS_RULES:
        assert len(rules_of(found, entry)) == 1, entry
        assert rule(found, entry).violations == 0
        assert unchecked(found, entry) == []


@pytest.mark.parametrize("backend", BACKENDS)
async def test_row_level_security_applies(tmp_path: Path, backend: str) -> None:
    """Spec scenario: Row-level security applies (F9 belongs to AA)."""
    policy = SessionPolicy(ruleset=ColumnFilterRuleset(column="carrier_code", value="DL", on_unapplicable="pass"))
    seen = await findings_of(flights_seeded(add={"FLIGHTS": [F9]}), backend, tmp_path / "all")
    restricted = await findings_of(flights_seeded(add={"FLIGHTS": [F9]}), backend, tmp_path / "dl", policy=policy)
    assert rule(seen, SCHEDULED).violations == 1
    assert (rule(restricted, SCHEDULED).violations, rule(restricted, SCHEDULED).samples) == (0, [])


@pytest.mark.parametrize("backend", BACKENDS)
async def test_at_most_five_samples(tmp_path: Path, backend: str) -> None:
    late = [flight(f"F{i}", scheduled_departure="2026-01-05 12:00:00") for i in range(10, 17)]
    found = await findings_of(flights_seeded(add={"FLIGHTS": late}), backend, tmp_path)
    checked = rule(found, SCHEDULED)
    assert checked.violations == 7
    assert len(checked.samples) == len(set(sampled(checked))) == 5
    assert checked.data_source == FLIGHTS_DS


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_ternary_rule_reading_only_its_first_role(tmp_path: Path, backend: str) -> None:
    """Item 10, sold twice, breaks ``Item.nr > 10`` once; ``Item.sold_in_for`` is ternary."""
    entry = "Item.nr > 10"
    documents = shop()

    def change(document: dict[str, Any]) -> None:
        [sold] = [r for r in component(document, "Item")["relationships"] if r["name"] == "sold_in_for"]
        sold["requires"] = [entry]

    documents.ontology = (SHOP, edited(documents.ontology[1], change))
    checked = rule(await findings_of(documents, backend, tmp_path), entry)
    assert checked.relationship == "Item.sold_in_for"
    assert (checked.violations, sampled(checked)) == (1, ["10"])


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_quoted_role_name(tmp_path: Path, backend: str) -> None:
    """``"manager"`` names the role declared ``manager``."""
    documents = hr(("E1", "ACTIVE", "D1", None), ("E3", "ON_LEAVE", "D1", "E3"))
    name, text = documents.ontology
    documents.ontology = (name, text.replace('"Employee <> manager"', "'Employee <> \"manager\"'"))
    checked = rule(await findings_of(documents, backend, tmp_path), 'Employee <> "manager"')
    assert (checked.violations, sampled(checked)) == (1, ["E3"])


@pytest.mark.parametrize("name", ["ontology_check_aggregates", "ONTOLOGY_CHECK_AGGREGATES"])
async def test_a_concept_named_like_a_check_stage(tmp_path: Path, name: str) -> None:
    """A concept spelled like a stage of a check is still checked, at entity and at document level."""
    counted = f"COUNT[{name}] > 2"
    documents = payments(cards=[-4])
    text = documents.ontology[1].replace("Payment", name)
    documents.ontology = (documents.ontology[0], edited(text, lambda d: d.setdefault("requires", []).append(counted)))
    documents.mappings = [(m, mapping.replace("Payment", name)) for m, mapping in documents.mappings]
    found = await findings_of(documents, "duckdb", tmp_path)
    checked = rule(found, POSITIVE_ID.replace("Payment", name))
    assert (checked.violations, sampled(checked)) == (1, ["-4"])
    assert rule(found, counted).violations == 0
