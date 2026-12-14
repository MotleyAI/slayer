"""Seeded variants of the flights, People and payment documents, and readers of ``rule`` and ``not_checked`` findings.

Contract the tests read: a ``rule`` finding is an ``OntologyFinding`` with ``check == "rule"``, ``constraint`` (the
entry), ``concept`` (``None`` at document level), ``relationship`` (``Concept.relationship`` for a relationship rule),
``violations`` and up to five ``samples`` (the violating objects' identifiers). A ``not_checked`` finding carries
``reason`` (a ``ConceptQueryReason`` value) and ``detail``.
"""

from __future__ import annotations

import json
from typing import Any

from tests._dev2474_fixtures import concept, dump, mapping_text, ontology_text, rel
from tests._dev2475_fixtures import ontology_findings
from tests._dev2476_fixtures import (
    FLIGHT_ROWS, FLIGHT_TABLES, FORMULA_FIXTURES, Documents, flights,
)

#: The flights ``requires`` entries no check reads before this change.
FLIGHTS_RULES = frozenset({
    "COUNT[Airport] > 0", "COUNT[Carrier] > 0", "Flight.scheduled_departure < Flight.scheduled_arrival",
    "Flight.departs_at < Flight.arrives_at", "Flight.operated_by(Aircraft.carrier)", "NOT Route.departure(Airport)",
    "NOT Route.destination(Airport)",
})
SCHEDULED = "Flight.scheduled_departure < Flight.scheduled_arrival"
SAME_CARRIER = "Flight.operated_by(Aircraft.carrier)"
_FLIGHT_COLUMNS = [name for name, _ in FLIGHT_TABLES["FLIGHTS"]]


def flight(ident: str, **columns: Any) -> tuple[Any, ...]:
    """A ``FLIGHTS`` row copied from F1 (DL, aircraft N1, route R1, scheduled 08:00 → 10:00) with ``columns`` set."""
    row = dict(zip(_FLIGHT_COLUMNS, FLIGHT_ROWS["FLIGHTS"][0]))
    row.update(id=ident, nr=f"{columns.get('carrier_code', row['carrier_code'])}{ident[1:]}", **columns)
    return tuple(row[name] for name in _FLIGHT_COLUMNS)


#: F9 (AA, aircraft N4) is scheduled to depart after it is scheduled to arrive.
F9 = flight("F9", carrier_code="AA", tail_nr="N4", scheduled_departure="2026-01-05 12:00:00")
#: F8 has a scheduled departure and no scheduled arrival.
F8 = flight("F8", scheduled_arrival=None)
#: F7 is operated by DL with aircraft N4, which AA operates.
F7 = flight("F7", tail_nr="N4")
#: R9 departs from and connects to ATL.
R9 = ("ATL", "ATL", 0.0, 1, "R9", "ATL -> ATL")


def flights_seeded(*, add: dict[str, list[tuple[Any, ...]]] | None = None, empty: tuple[str, ...] = (),
                   **options: Any) -> Documents:
    """The flights documents over the DEV-2476 rows, with ``add`` rows appended and the ``empty`` tables emptied."""
    documents = flights(**options)
    rows = {table: [*found, *(add or {}).get(table, [])] for table, found in documents.rows.items()}
    rows.update({table: [] for table in empty})
    documents.rows = rows
    return documents


def with_rows(documents: Documents, table: str, *rows: tuple[Any, ...]) -> Documents:
    """``documents`` with ``rows`` appended to ``table``."""
    documents.rows = {**documents.rows, table: [*documents.rows.get(table, []), *rows]}
    return documents


# --------------------------------------------------------------------------- #
# The People example (Employee.reports_to requires Employee <> manager)
# --------------------------------------------------------------------------- #
HR_DS = "hr"
_HR = FORMULA_FIXTURES / "ossie" / "examples"


def hr(*employees: tuple[Any, ...]) -> Documents:
    """The vendored People example over unqualified tables holding ``employees`` (id, status, department, manager)."""
    def text(name: str) -> str:
        return (_HR / name).read_text(encoding="utf-8")

    return Documents(
        data_source=HR_DS, ontology=("people", text("people.ontology.yaml")),
        model=("people_hr", text("people.semantic_model.yaml").replace('"hr.', '"')),
        mappings=[("people_mapping", text("people.mapping.yaml"))],
        tables={"employee": [("EMPLOYEE_ID", "VARCHAR"), ("STATUS", "VARCHAR"), ("DEPARTMENT_CODE", "VARCHAR"),
                             ("MANAGER_ID", "VARCHAR")],
                "department": [("DEPARTMENT_CODE", "VARCHAR"), ("DEPARTMENT_NAME", "VARCHAR")],
                "employee_exit": [("EMPLOYEE_ID", "VARCHAR"), ("EXIT_DATE", "DATE"), ("REGRETTABLE", "BOOLEAN")]},
        rows={"employee": list(employees), "department": [("D1", "Operations")], "employee_exit": []})


# --------------------------------------------------------------------------- #
# Payments: Card extends Payment and is mapped on its own
# --------------------------------------------------------------------------- #
PAY, PAY_DS = "Pay", "pay"
POSITIVE_ID = "Payment.id > 0"


def payments(*, cards: list[int]) -> Documents:
    """``Payment`` (requiring ``Payment.id > 0``) from ``payments`` 1 and 2; ``Card`` from ``cards`` alone."""
    ontology = ontology_text(
        concept("Nr", "ValueType", extends=["Integer"]),
        concept("Payment", identify_by=["id"], requires=[POSITIVE_ID],
                relationships=[rel("id", "Nr", multiplicity="OneToOne")]),
        concept("Card", extends=["Payment"], identify_by=["id"]),
        name=PAY)
    model = dump({"version": "0.3.0.dev0", "name": "pay_model", "datasets": [
        {"name": name.upper(), "source": name, "fields": [{"name": "id", "expression": {"sql": "id"},
                                                            "datatype": "Integer"}]}
        for name in ("payments", "cards")]})
    mapping = mapping_text(
        *({"concept": name, "object_mappings": [{"referent_mappings": [
            {"relationship": "id", "expression": f"{name.upper()}S.id"}]}]} for name in ("Payment", "Card")),
        name="pay_mapping", ontology=PAY, semantic_model="pay_model")
    return Documents(data_source=PAY_DS, ontology=(PAY, ontology), model=("pay_model", model),
                     mappings=[("pay_mapping", mapping)],
                     tables={"payments": [("id", "INTEGER")], "cards": [("id", "INTEGER")]},
                     rows={"payments": [(1,), (2,)], "cards": [(c,) for c in cards]})


# --------------------------------------------------------------------------- #
# Findings
# --------------------------------------------------------------------------- #
def rules_of(findings: list[Any], entry: str) -> list[Any]:
    """The ``rule`` findings of ``entry``."""
    return [f for f in ontology_findings(findings, "rule") if f.constraint == entry]


def rule(findings: list[Any], entry: str) -> Any:
    """The one ``rule`` finding of ``entry``."""
    found = rules_of(findings, entry)
    assert len(found) == 1, [f.summary for f in ontology_findings(findings)]
    return found[0]


def unchecked(findings: list[Any], entry: str | None = None) -> list[Any]:
    """The ``not_checked`` findings, of ``entry`` when given."""
    return [f for f in ontology_findings(findings, "not_checked") if entry is None or f.constraint == entry]


def reason_of(finding: Any) -> str | None:
    return None if finding.reason is None else str(getattr(finding.reason, "value", finding.reason))


def sampled(finding: Any) -> list[str]:
    """Each sample of ``finding`` as text (a one-part identifier as its value)."""
    def text(sample: Any) -> str:
        if isinstance(sample, (list, tuple)) and len(sample) == 1:
            sample = sample[0]
        if isinstance(sample, dict) and len(sample) == 1:
            sample = next(iter(sample.values()))
        return sample if isinstance(sample, str) else json.dumps(sample, default=str)

    return [text(s) for s in finding.samples]
