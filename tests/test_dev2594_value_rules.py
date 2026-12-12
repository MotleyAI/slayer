"""Value-type rules the formula compiler reads are checked at every mapped position and shown on the fields.

Spec: ontologies/ontology-use › Value constraints are checked against the data (A rule over a function; NULL is not a
violation); Value-type constraints are shown as domains (A checked rule that is no domain).
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from tests._dev2474_fixtures import SAP_DS, component, edited, load
from tests._dev2475_fixtures import (
    SEATING_DS, annotation, inspect_json, ontology_findings, seating_engine, seating_mapping, seating_ontology,
    validate, violating,
)
from tests._dev2476_fixtures import BACKENDS, documents_engine, sap
from tests._dev2594_fixtures import sampled, unchecked, with_rows

BP_LENGTH = "LENGTH(BusinessPartnerNumber) <= 10"
LONG_NUMBER = "P1234567890"


def sap_value_rules() -> set[str]:
    """Every value-type ``requires`` entry of the SAP ontology."""
    document = load(sap().ontology[1])
    return {e for c in document["ontology"] if c.get("type") == "ValueType" for e in c.get("requires") or []}


def broken(findings: list[Any], entry: str) -> list[Any]:
    return [f for f in violating(ontology_findings(findings, "constraint")) if f.constraint == entry]


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_rule_over_a_function(tmp_path: Path, backend: str) -> None:
    """Spec scenario: A rule over a function."""
    documents = with_rows(sap(), "business_partner", (LONG_NUMBER, "2", "Long Name Ltd", "US"))
    async with documents_engine(documents, backend, tmp_path) as engine:
        found = await validate(engine, SAP_DS)
    hits = broken(found, BP_LENGTH)
    assert hits, [f.summary for f in ontology_findings(found)]
    for hit in hits:
        assert "BUSINESS_PARTNER.BP_NUMBER" in hit.position
        assert (hit.concept, hit.violations, sampled(hit)) == ("BusinessPartnerNumber", 1, [LONG_NUMBER])


async def test_the_sap_value_rules_are_checked(tmp_path: Path) -> None:
    async with documents_engine(sap(), "duckdb", tmp_path) as engine:
        found = await validate(engine, SAP_DS)
    rules = sap_value_rules()
    assert BP_LENGTH in rules
    assert not [f.constraint for f in unchecked(found) if f.constraint in rules]
    assert BP_LENGTH in {f.constraint for f in ontology_findings(found, "constraint")}
    assert broken(found, BP_LENGTH) == []


@pytest.mark.parametrize("backend", BACKENDS)
async def test_null_is_not_a_violation(tmp_path: Path, backend: str) -> None:
    """Spec scenario: NULL is not a violation, at the identifying and at a referencing position."""
    documents = with_rows(with_rows(sap(), "customer", ("C3", None)), "business_partner", (None, "2", "Nameless", "US"))
    async with documents_engine(documents, backend, tmp_path) as engine:
        found = await validate(engine, SAP_DS)
    assert broken(found, BP_LENGTH) == []


async def test_a_checked_rule_that_is_no_domain(tmp_path: Path) -> None:
    """Spec scenario: A checked rule that is no domain."""
    async with documents_engine(sap(), "duckdb", tmp_path) as engine:
        payload = await inspect_json(engine.storage, f"{SAP_DS}.BUSINESS_PARTNER.BP_NUMBER", "field")
    found = annotation(list(payload.get("concepts") or []), concept="BusinessPartnerNumber")
    assert BP_LENGTH in found["domains"]
    assert BP_LENGTH not in (found.get("not_checked") or [])


# --------------------------------------------------------------------------- #
# Ossie's list and comparison spellings keep their checked meaning
# --------------------------------------------------------------------------- #
async def test_a_bracketed_list_is_checked_like_a_parenthesised_one(tmp_path: Path) -> None:
    ontology = edited(seating_ontology(),
                      lambda d: component(d, "SeatLetter").update(requires=["SeatLetter IN ['A', 'B', 'C']"]))
    async with seating_engine("yaml", tmp_path, ontology=ontology) as engine:
        [found] = broken(await validate(engine, SEATING_DS), "SeatLetter IN ['A', 'B', 'C']")
    assert "SEATS.letter" in found.position
    assert (found.violations, found.samples) == (1, ["Z"])


@pytest.mark.parametrize("entry", ["TicketNr <> 'VOID'", "TicketNr != 'VOID'"])
async def test_not_equals_keeps_its_checked_meaning(tmp_path: Path, entry: str) -> None:
    ontology = edited(seating_ontology(), lambda d: component(d, "TicketNr").update(requires=[entry]))
    async with seating_engine("yaml", tmp_path, ontology=ontology,
                              mapping=seating_mapping(ticket="BOOKINGS.ticket_nr")) as engine:
        [found] = [f for f in broken(await validate(engine, SEATING_DS), entry) if "BOOKINGS" in f.position]
    assert (found.violations, found.samples) == (1, ["VOID"])


@pytest.mark.parametrize("entry", ["SeatLetter IN ('A', 'B', NULL)", "seatletter IN ('A', 'B')"])
async def test_a_domain_as_the_check_reads_it(tmp_path: Path, entry: str) -> None:
    """A ``NULL`` member matches nothing, and the value type is named as Ossie compares names."""
    ontology = edited(seating_ontology(), lambda d: component(d, "SeatLetter").update(requires=[entry]))
    async with seating_engine("yaml", tmp_path, ontology=ontology) as engine:
        payload = await inspect_json(engine.storage, f"{SEATING_DS}.SEATS.letter", "field")
    found = annotation(list(payload.get("concepts") or []), concept="SeatLetter")
    assert found["domains"] == ["one of A, B"]
