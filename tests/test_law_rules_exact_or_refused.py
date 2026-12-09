"""Law (ontology §3.6): a rule SLayer does not evaluate exactly as Ossie reads it is reported with its reason, and
refuses every query that reads it; none is approximated."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pytest

from slayer.ontology.ontology import Ontology
from tests._dev2474_fixtures import load, offline
from tests._dev2476_fixtures import (
    FORMULA_FIXTURES, PEOPLE, PEOPLE_DS, concept_query, derived, errors, not_evaluated, offline_engine_store, people,
    people_ontology, rules_module, run,
)
from tests._engine_helpers import owned_query_engine

#: Every formula upstream's parser tests read, short enough to be a rule here, and forms outside the subset.
RULES = sorted({row["formula"] for row in json.loads((FORMULA_FIXTURES / "formulas.json").read_text(encoding="utf-8"))
                if row["verdict"] == "read" and len(row["formula"]) < 200} | {
    "Person.earns >", "Person.gain(Salary)", "Person.earns(Money) AND Person.ssn(Money)", "PERSONS.ssn > 0",
    "Person.parent_of.earns > 0 AND Money == 1", "Money == SUM[Person.earns] / COUNT[Person]",
    "Money == MAX[Person.earns]", "Person.derived_0 > 0", "Money == Person.earns OR Money == Person.monthly_income",
    "NOT (Money == Person.earns)", "Money == SUM[Person.earns WHERE Person.parent_of(Person) GROUP BY Person]",
    "Money == Person.earns", "Money == Person.child_of.earns + 1",
})


def reason_of(value: Any) -> str | None:
    return None if value is None else str(getattr(value, "value", value))


def rule_relationships() -> tuple[dict[str, Any], ...]:
    return tuple(derived(f"derived_{i}", "Money", rules=[rule]) for i, rule in enumerate(RULES))


async def test_every_rule_is_evaluated_or_reported_and_refused(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    extra = rule_relationships()
    text = people_ontology(*extra)
    readings = {r.relationship: r for r in rules_module().read_rules(Ontology.of(load(text)))
                if (r.relationship or "").startswith("derived_")}
    assert len(readings) == len(RULES)
    storage = await offline_engine_store(people(), tmp_path)
    notes: list[Any] = []
    await storage.save_ontology_text(name=PEOPLE, text=text, warnings_out=notes)
    assert await storage.get_ontology_text(PEOPLE) == text
    offline(monkeypatch)
    problems: list[str] = []
    rejected = 0
    async with owned_query_engine(storage=storage) as engine:
        for name, reading in readings.items():
            reason = reason_of(reading.reason)
            if (reading.form is None) == (reason is None):
                problems.append(f"{reading.entry!r}: form {reading.form!r} with reason {reason!r}")
            if reason is None:
                continue
            rejected += 1
            if len([n for n in not_evaluated(notes, reason) if n.member == f"Person.{name}"]) != 1:
                problems.append(f"{reading.entry!r}: the save does not report {reason}")
            try:
                await run(engine, concept_query(ontology=PEOPLE, dimensions=[f"Person.{name}"]), data_source=PEOPLE_DS)
            except errors().ConceptQueryError as refusal:
                if reason_of(refusal.reason) != reason:
                    problems.append(f"{reading.entry!r}: refused for {reason_of(refusal.reason)}, read as {reason}")
            except AssertionError:
                problems.append(f"{reading.entry!r}: the query reached the database")
            else:
                problems.append(f"{reading.entry!r}: the query was answered")
    assert not problems, "\n".join(problems)
    assert rejected >= 13
    assert len(not_evaluated(notes)) == rejected
