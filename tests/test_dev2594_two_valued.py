"""Rule conditions read two-valued, compare entities, and continue paths from bound roles.

Spec: ontologies/concept-queries › Conditions are two-valued; Row rules derive a relationship (An entity comparison; A
path from a bound role).
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from slayer.ontology.ontology import Ontology
from tests._dev2474_fixtures import load
from tests._dev2476_fixtures import (
    BACKENDS, PEOPLE, PEOPLE_DS, concept_query, derived, dim, documents_engine, people, people_ontology,
    rows_of, rules_module,
)
from tests._dev2594_fixtures import with_rows

ON_BACKENDS = pytest.mark.parametrize("backend", BACKENDS)
#: Person 5 earns 20000 and is recorded as their own parent; person 6, their child, earns 100.
OWN_PARENT = ((5, "S5", 20000.0, 1500.0, False, 5), (6, "S6", 100.0, None, False, 5))
RICH_PARENT = "rich_parent == Person.child_of AND rich_parent.earns > 10000"


async def holders(backend: str, base: Path, name: str, rule: str, *rows: tuple[Any, ...]) -> list[tuple[Any, ...]]:
    """The persons unary ``Person.<name>``, derived by ``rule``, holds for."""
    documents = with_rows(people(extra=(derived(name, rules=[rule]),)), "persons", *rows)
    async with documents_engine(documents, backend, base) as engine:
        return await rows_of(engine, concept_query(ontology=PEOPLE, dimensions=[dim("Person.nr", "nr")],
                                                   filter=[f"Person.{name}"]), data_source=PEOPLE_DS)


async def by_hand(backend: str, base: Path, condition: str, *rows: tuple[Any, ...]) -> list[tuple[Any, ...]]:
    """The persons ``condition`` over ``PERSONS`` holds for."""
    async with documents_engine(with_rows(people(), "persons", *rows), backend, base) as engine:
        return await rows_of(engine, {"population": "PERSONS", "dimensions": [dim("PERSONS.nr", "nr")],
                                      "filter": [condition]}, data_source=PEOPLE_DS)


# --------------------------------------------------------------------------- #
# Conditions are two-valued
# --------------------------------------------------------------------------- #
@ON_BACKENDS
async def test_not_over_a_missing_link(tmp_path: Path, backend: str) -> None:
    """Spec scenario: NOT over a missing link (person 4 has no monthly income)."""
    found = await holders(backend, tmp_path / "rule", "modest", "NOT (Person.monthly_income > 500)")
    assert found == await by_hand(backend, tmp_path / "hand", "PERSONS.monthly IS NULL OR PERSONS.monthly <= 500")
    assert found == [(1,), (4,)]


@ON_BACKENDS
async def test_or_over_a_missing_link(tmp_path: Path, backend: str) -> None:
    """Spec scenario: OR over a missing link (person 4 files single with no monthly income)."""
    found = await holders(backend, tmp_path / "rule", "flagged", "Person.monthly_income > 500 OR Person.files_single")
    assert found == await by_hand(backend, tmp_path / "hand",
                                  "(PERSONS.monthly IS NOT NULL AND PERSONS.monthly > 500) OR PERSONS.single")
    assert (4,) in found


@ON_BACKENDS
async def test_not_over_or_with_a_missing_link(tmp_path: Path, backend: str) -> None:
    """Person 5 files jointly and has no monthly income: neither disjunct holds, so the negation does."""
    joint = (5, "S5", 100.0, None, False, None)
    found = await holders(backend, tmp_path, "quiet", "NOT (Person.monthly_income > 500 OR Person.files_single)", joint)
    assert found == [(5,)]


@ON_BACKENDS
async def test_an_operand_without_a_value(tmp_path: Path, backend: str) -> None:
    """Spec scenario: An operand without a value (person 1 earns 4000)."""
    found = await holders(backend, tmp_path / "rule", "odd", "NOT (NULLIF(Person.earns, 4000) > 0)")
    assert found == await by_hand(backend, tmp_path / "hand", "PERSONS.earns = 4000")
    assert found == [(1,)]


@pytest.mark.parametrize(("name", "rule", "expected"), [
    ("not_null_income", "NOT (Person.monthly_income == NULL)", [(1,), (2,), (3,), (4,)]),
    ("earns_4000", "Person.earns IN (4000, NULL)", [(1,)]),
    ("not_4000", "NOT (Person.earns IN (4000, NULL))", [(2,), (3,), (4,)]),
    ("not_out_4000", "NOT (Person.earns NOT IN (4000, NULL))", [(1,)]),
    ("parent_not_null", "NOT (Person.child_of == NULL)", [(1,), (2,), (3,), (4,)]),
    ("no_null_parent", "NOT Person.child_of(NULL)", [(1,), (2,), (3,), (4,)]),
])
@ON_BACKENDS
async def test_a_null_operand_or_member_is_no_value(tmp_path: Path, backend: str, name: str, rule: str,
                                                    expected: list[tuple[Any, ...]]) -> None:
    """A comparison with NULL is false, and a NULL list member matches nothing."""
    assert await holders(backend, tmp_path, name, rule) == expected


@ON_BACKENDS
async def test_a_comparison_of_two_missing_links_is_false(tmp_path: Path, backend: str) -> None:
    """Person 4 has no monthly income, so ``<>`` does not hold for them and its negation does."""
    found = await holders(backend, tmp_path, "level", "NOT (Person.monthly_income <> Person.monthly_income)")
    assert found == [(1,), (2,), (3,), (4,)]


# --------------------------------------------------------------------------- #
# Entity comparisons and bound roles
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(("name", "rule"), [("own_parent", "Person.child_of == Person"),
                                            ("own_child", "Person.child_of(Person)")])
@ON_BACKENDS
async def test_an_entity_comparison(tmp_path: Path, backend: str, name: str, rule: str) -> None:
    """Spec scenario: An entity comparison."""
    found = await holders(backend, tmp_path / "rule", name, rule, *OWN_PARENT)
    assert found == await by_hand(backend, tmp_path / "hand", "PERSONS.parent_nr = PERSONS.nr", *OWN_PARENT)
    assert found == [(5,)]


@ON_BACKENDS
async def test_an_entity_inequality_over_a_missing_link(tmp_path: Path, backend: str) -> None:
    """Person 1 has no parent, so ``Person.child_of <> Person`` does not hold for them and its negation does."""
    found = await holders(backend, tmp_path, "not_other", "NOT (Person.child_of <> Person)", *OWN_PARENT)
    assert found == [(1,), (5,)]


@ON_BACKENDS
async def test_a_path_from_a_bound_role(tmp_path: Path, backend: str) -> None:
    """Spec scenario: A path from a bound role."""
    extra = derived("rich_parent", {"concept": "Person", "name": "rich_parent"}, rules=[RICH_PARENT],
                    multiplicity="ManyToOne")
    documents = with_rows(people(extra=(extra,)), "persons", *OWN_PARENT)
    query = concept_query(ontology=PEOPLE, dimensions=[dim("Person.nr", "nr"), dim("Person.rich_parent.nr", "parent")])
    async with documents_engine(documents, backend, tmp_path) as engine:
        assert await rows_of(engine, query, data_source=PEOPLE_DS) == [
            (1, None), (2, None), (3, None), (4, None), (5, 5), (6, 5)]


# --------------------------------------------------------------------------- #
# Readings
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize(("name", "roles", "rule"), [
    ("own_parent", (), "Person.child_of == Person"),
    ("own_child", (), "Person.child_of(Person)"),
    ("rich_parent", ({"concept": "Person", "name": "rich_parent"},), RICH_PARENT),
])
def test_entity_comparisons_and_bound_roles_are_row_rules(name: str, roles: tuple[Any, ...], rule: str) -> None:
    text = people_ontology(derived(name, *roles, rules=[rule], multiplicity="ManyToOne"))
    found = [r for r in rules_module().read_rules(Ontology.of(load(text))) if r.relationship == name]
    assert [(r.form, r.reason) for r in found] == [("row", None)]
