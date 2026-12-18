"""Upstream's multiplicity-arity and empty-rule checks refuse an ontology on save.

Spec: ontologies/ontology-documents › Ontologies are checked when saved (A OneToOne relationship that is not binary;
A ManyToOne relationship without roles; Multiplicities that fit their arity; An empty rule expression; A rule with a
trailing comment is not empty) and › Rule expressions are kept, not interpreted (A rule that holds nothing is refused).
"""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

import pytest

from tests._dev2243_fixtures import STORAGES
from tests._dev2474_fixtures import (
    concept, empty_store, ontology_text, raises_refusal, refusal, refusal_text, rel, run_import, write,
)

INVALID = "OntologyDocumentInvalidError"
ORDER_NR = concept("OrderNr", "ValueType", extends=["Integer"])
EMPTY_FORMS = ("   ", "-- todo", "/* c */", ";")
NOT_EMPTY = "Order.nr > 0 -- positive"


def shop(*relationships: dict[str, Any], nr: dict[str, Any] | None = None, top: dict[str, Any] | None = None,
         **order: Any) -> str:
    """``Order`` identified by ``nr`` (an ``OrderNr``), with ``relationships`` and ``order``'s keys."""
    return ontology_text(ORDER_NR, concept("Order", identify_by=["nr"],
                                           relationships=[rel("nr", "OrderNr", **(nr or {})), *relationships], **order),
                         **(top or {}))


#: site → (document holding ``entry`` there, owner label, key).
SITES: dict[str, tuple[Any, str, str]] = {
    "ontology-requires": (lambda entry: shop(top={"requires": [entry]}), "Ontology 'shop'", "requires"),
    "concept-derived_by": (lambda entry: shop(derived_by=[entry]), "Concept 'Order'", "derived_by"),
    "concept-requires": (lambda entry: shop(requires=[entry]), "Concept 'Order'", "requires"),
    "relationship-derived_by": (lambda entry: shop(nr={"derived_by": [entry]}), "Relationship 'Order.nr'",
                                "derived_by"),
    "relationship-requires": (lambda entry: shop(nr={"requires": [entry]}), "Relationship 'Order.nr'", "requires"),
}


async def accepted(tmp_path: Path, text: str, *, kind: str = "yaml") -> None:
    storage = await empty_store(kind, tmp_path)
    await storage.save_ontology_text(name="shop", text=text, warnings_out=[])
    assert await storage.get_ontology_text("shop") == text


async def refused(tmp_path: Path, text: str, *, kind: str = "yaml") -> list[str]:
    """The refusal's reasons; nothing is stored."""
    storage = await empty_store(kind, tmp_path)
    with raises_refusal(INVALID) as info:
        await storage.save_ontology_text(name="shop", text=text)
    assert await storage.list_ontologies() == []
    return [str(r) for r in getattr(info.value, "reasons", None) or [str(info.value)]]


def at(line: str, number: int) -> bool:
    return re.search(rf"(?<![\w.]){number}(?![\w.])", line) is not None


def arity_problem(reasons: list[str], *, relationship: str, arity: int, multiplicity: str) -> str:
    found = [r for r in reasons if f"'{relationship}'" in r and "arity" in r]
    assert len(found) == 1, reasons
    [line] = found
    assert at(line, arity), line
    assert multiplicity in line, line
    return line


def empty_problems(reasons: list[str], *expected: tuple[str, str, int]) -> None:
    """Exactly one empty-entry problem per (owner, key, position) in ``expected``, and no other."""
    found = [r for r in reasons if "empty" in r]
    assert len(found) == len(expected), reasons
    for owner, key, position in expected:
        hits = [r for r in found if owner in r and key in r and at(r, position)]
        assert len(hits) == 1, (owner, key, position, found)


# --------------------------------------------------------------------------- #
# Multiplicity arity
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("kind", STORAGES)
async def test_a_one_to_one_relationship_that_is_not_binary(tmp_path: Path, kind: str) -> None:
    """Spec scenario: A OneToOne relationship that is not binary."""
    reasons = await refused(tmp_path, shop(rel("purchased_on", "String", "Date", multiplicity="OneToOne")), kind=kind)
    arity_problem(reasons, relationship="Order.purchased_on", arity=3, multiplicity="OneToOne")


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_many_to_one_relationship_without_roles(tmp_path: Path, kind: str) -> None:
    """Spec scenario: A ManyToOne relationship without roles."""
    reasons = await refused(tmp_path, shop(rel("is_big", multiplicity="ManyToOne")), kind=kind)
    arity_problem(reasons, relationship="Order.is_big", arity=1, multiplicity="ManyToOne")


async def test_a_unary_one_to_one_relationship_is_refused(tmp_path: Path) -> None:
    reasons = await refused(tmp_path, shop(rel("is_big", multiplicity="OneToOne")))
    arity_problem(reasons, relationship="Order.is_big", arity=1, multiplicity="OneToOne")


async def test_every_ill_fitting_multiplicity_is_listed(tmp_path: Path) -> None:
    reasons = await refused(tmp_path, shop(rel("purchased_on", "String", "Date", multiplicity="OneToOne"),
                                           rel("is_big", multiplicity="ManyToOne")))
    arity_problem(reasons, relationship="Order.purchased_on", arity=3, multiplicity="OneToOne")
    arity_problem(reasons, relationship="Order.is_big", arity=1, multiplicity="ManyToOne")


@pytest.mark.parametrize("kind", STORAGES)
async def test_multiplicities_that_fit_their_arity(tmp_path: Path, kind: str) -> None:
    """Spec scenario: Multiplicities that fit their arity."""
    await accepted(tmp_path, shop(rel("code", "String", multiplicity="OneToOne"),
                                  rel("shipped", "String", "Date", multiplicity="ManyToOne"),
                                  rel("is_big")), kind=kind)


async def test_a_binary_many_to_one_relationship_is_accepted(tmp_path: Path) -> None:
    await accepted(tmp_path, shop(rel("code", "String", multiplicity="ManyToOne")))


# --------------------------------------------------------------------------- #
# Empty rule entries
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("kind", STORAGES)
async def test_an_empty_rule_expression(tmp_path: Path, kind: str) -> None:
    """Spec scenario: An empty rule expression."""
    text = shop(nr={"derived_by": [";", "/* c */"]}, requires=["-- todo", "Order.nr > 0"], top={"requires": ["   "]})
    reasons = await refused(tmp_path, text, kind=kind)
    empty_problems(reasons, ("Ontology 'shop'", "requires", 0), ("Concept 'Order'", "requires", 0),
                   ("Relationship 'Order.nr'", "derived_by", 0), ("Relationship 'Order.nr'", "derived_by", 1))


@pytest.mark.parametrize("form", EMPTY_FORMS, ids=["whitespace", "line-comment", "block-comment", "semicolon"])
@pytest.mark.parametrize("site", SITES)
async def test_every_empty_form_is_refused_at_every_site(tmp_path: Path, site: str, form: str) -> None:
    build, owner, key = SITES[site]
    reasons = await refused(tmp_path, build(form))
    empty_problems(reasons, (owner, key, 0))


@pytest.mark.parametrize("site", SITES)
async def test_a_rule_with_a_trailing_comment_is_not_empty(tmp_path: Path, site: str) -> None:
    """Spec scenario: A rule with a trailing comment is not empty."""
    build, _, _ = SITES[site]
    await accepted(tmp_path, build(NOT_EMPTY))


async def test_the_empty_entry_is_named_by_its_position(tmp_path: Path) -> None:
    reasons = await refused(tmp_path, shop(requires=[NOT_EMPTY, "Order.nr > 1", "-- todo"]))
    empty_problems(reasons, ("Concept 'Order'", "requires", 2))


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_rule_that_holds_nothing_is_refused(tmp_path: Path, kind: str) -> None:
    """Spec scenario: A rule that holds nothing is refused."""
    reasons = await refused(tmp_path, shop(requires=["-- todo"]), kind=kind)
    empty_problems(reasons, ("Concept 'Order'", "requires", 0))


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_refused_replacement_keeps_the_stored_ontology(tmp_path: Path, kind: str) -> None:
    storage = await empty_store(kind, tmp_path)
    kept = shop(requires=[NOT_EMPTY])
    await storage.save_ontology_text(name="shop", text=kept, warnings_out=[])
    with raises_refusal(INVALID) as info:
        await storage.save_ontology_text(name="shop", text=shop(requires=["-- todo"]))
    assert "empty" in refusal(info.value)
    assert await storage.get_ontology_text("shop") == kept


async def test_an_import_refuses_an_ontology_with_an_empty_rule(tmp_path: Path) -> None:
    storage = await empty_store("yaml", tmp_path, "shop")
    write(tmp_path / "in" / "shop.ontology.yaml", shop(requires=["-- todo"]))
    result = await run_import(storage, tmp_path / "in", data_source="shop")
    empty_problems(refusal_text(result, "shop.ontology.yaml").splitlines(), ("Concept 'Order'", "requires", 0))
    assert await storage.list_ontologies() == []
