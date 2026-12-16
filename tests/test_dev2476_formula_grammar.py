"""One reader of the formula language: ``slayer.core.syntax.read_formula``.

Spec: ontologies/concept-queries › One reader of the formula language.

Contract: ``read_formula(text)`` returns the formula's tree, equal for two texts that differ only in redundant
parentheses, whitespace, keyword case, or the spelling of ``=`` / ``==`` and ``<>`` / ``!=``; it raises ``ValueError``
for a text that does not read.
"""

from __future__ import annotations

import json
from typing import Any

import pytest

from slayer.core import syntax
from tests._dev2474_fixtures import example, load
from tests._dev2476_fixtures import FORMULA_FIXTURES, PEOPLE_EXAMPLE

UPSTREAM = json.loads((FORMULA_FIXTURES / "formulas.json").read_text(encoding="utf-8"))
UPSTREAM_READS = [row["formula"] for row in UPSTREAM if row["verdict"] == "read"]


def read(text: str) -> Any:
    return getattr(syntax, "read_formula")(text)


def rules_of(document: Any) -> list[str]:
    """Every ``requires`` and ``derived_by`` entry of an ontology document."""
    found: list[str] = []

    def visit(node: Any) -> None:
        if isinstance(node, dict):
            for key, value in node.items():
                if key in ("requires", "derived_by"):
                    found.extend(value)
                else:
                    visit(value)
        elif isinstance(node, list):
            for item in node:
                visit(item)

    visit(document)
    return found


EXAMPLE_RULES = sorted({
    *rules_of(load(example("flights.ontology.yaml"))), *rules_of(load(example("sap_business_partner.ontology.yaml"))),
    *rules_of(load((PEOPLE_EXAMPLE / "people.ontology.yaml").read_text(encoding="utf-8"))),
})


@pytest.mark.parametrize("formula", UPSTREAM_READS, ids=lambda f: f[:60])
def test_upstreams_parser_is_the_floor(formula: str) -> None:
    """Spec scenario: Upstream's parser is the floor."""
    assert read(formula) is not None


@pytest.mark.parametrize("formula", [
    "Employee <> manager", "LENGTH(BusinessPartnerNumber) <= 10", "NOT ( Person.single AND Person.earns > 0 )",
    "Money == SUM[Person.earns GROUP BY Person]",
])
def test_forms_upstreams_examples_use(formula: str) -> None:
    """Spec scenario: Forms upstream's examples use."""
    assert read(formula) is not None


@pytest.mark.parametrize("formula", EXAMPLE_RULES, ids=lambda f: f[:60])
def test_every_rule_of_the_vendored_examples_reads(formula: str) -> None:
    assert read(formula) is not None


@pytest.mark.parametrize("formula", [
    "Person.parent_of(descendant)", "Person.ancestor_of.parent_of(descendant)", "EXISTS ( Person.earns )",
    "Person.files_single AND Person.earns <= 11925 AND TaxRate == 10.0", "SUM[Person.earns] / COUNT[Person]",
    "COUNT[Flight WHERE Flight.route(Route) GROUP BY Route]", "MAX[x] - MIN[x]", "x IN (-3)", "x >= -5", "-x > 0",
    "a = 'it''s'", "Person.name WHERE ( Person.earns > 0 )", '"Tax Rate" == 10.0', "x == TRUE OR x == false",
    "1.5 * (a + b) / 2 - c", "x NOT IN ('A', 'B')",
])
def test_the_grammar_reads(formula: str) -> None:
    assert read(formula) is not None


@pytest.mark.parametrize("formula", [
    "Person.earns >", "", "   ", "AND x", "x ==", "SUM[", "SUM[x GROUP BY]", "SUM[x WHERE GROUP BY y]", "x IN ()",
    "x IN 'A'", "Person..earns", "Person.earns(", "(a AND b", "a b", "x NOT ('A')", "EXISTS Person.earns",
    "MEDIAN[x]", "x WHERE y > 0",
])
def test_a_formula_that_does_not_read(formula: str) -> None:
    """Spec scenario: A formula that does not read."""
    with pytest.raises(ValueError):
        read(formula)


@pytest.mark.parametrize(("written", "grouped", "other"), [
    ("a OR b AND c", "a OR (b AND c)", "(a OR b) AND c"),
    ("NOT a AND b", "(NOT a) AND b", "NOT (a AND b)"),
    ("NOT a OR b", "(NOT a) OR b", "NOT (a OR b)"),
    ("NOT x > 1", "NOT (x > 1)", "(NOT x) > 1"),
    ("a + b * c", "a + (b * c)", "(a + b) * c"),
    ("a - b - c", "(a - b) - c", "a - (b - c)"),
    ("a / b * c", "(a / b) * c", "a / (b * c)"),
    ("-a * b", "(-a) * b", "-(a * b)"),
    ("a + b > c", "(a + b) > c", "a + (b > c)"),
    ("x > 1 AND y < 2 OR z == 3", "((x > 1) AND (y < 2)) OR (z == 3)", "(x > 1) AND ((y < 2) OR (z == 3))"),
])
def test_precedence(written: str, grouped: str, other: str) -> None:
    assert read(written) == read(grouped)
    try:
        differs = read(other) != read(written)
    except ValueError:
        differs = True
    assert differs


@pytest.mark.parametrize(("one", "same"), [
    ("x = 1", "x == 1"), ("x <> 1", "x != 1"), ("a and b", "a AND b"), ("not a", "NOT a"), ("exists(a.b)", "EXISTS ( a.b )"),
    ("sum[x where y > 0 group by z]", "SUM[x WHERE y > 0 GROUP BY z]"), ("((a))", "a"), ("  a   +b ", "a + b"),
    ("x in (1,2)", "x IN (1, 2)"), ("x not in (1)", "x NOT IN (1)"),
])
def test_spellings_that_read_alike(one: str, same: str) -> None:
    assert read(one) == read(same)


@pytest.mark.parametrize(("one", "different"), [
    ("x == 1", "x != 1"), ("x < 1", "x <= 1"), ("SUM[x]", "AVG[x]"), ("a.b", "a.c"), ("a.b(c)", "a.b"),
    ("x == 1", "x == 1.5"), ("x == 'a'", "x == a"), ("SUM[x GROUP BY y]", "SUM[x WHERE y GROUP BY y]"),
    ("x IN (1, 2)", "x NOT IN (1, 2)"),
])
def test_forms_that_read_differently(one: str, different: str) -> None:
    assert read(one) != read(different)


def test_the_formula_grammar_lives_in_core_syntax_only() -> None:
    """The enforced one-grammar rule already bans a pyparsing grammar elsewhere; the reader is exported."""
    assert "read_formula" in syntax.__all__


def _flight_delay_as_g(node: object) -> syntax.DottedRef | None:
    hit = isinstance(node, syntax.DottedRef) and node.parts == ("Flight", "delay")
    return syntax.DottedRef(parts=("g", "delay")) if hit else None


@pytest.mark.parametrize(("written", "respelled"), [
    ("Flight.delay BETWEEN 1 AND 5", "g.delay BETWEEN 1 AND 5"),
    ("Flight.delay NOT BETWEEN 1 AND 5", "g.delay NOT BETWEEN 1 AND 5"),
    ("AGG(Flight.delay) + 1", "AGG(g.delay) + 1"),
])
def test_each_written_reference_is_respelled_once(written: str, respelled: str) -> None:
    assert syntax.respell_references(written, respell=_flight_delay_as_g) == respelled


@pytest.mark.parametrize("formula", ["x > 1e9999999999999999999", "x > " + " + ".join(["1"] * 1500)])
def test_a_formula_out_of_range_does_not_read(formula: str) -> None:
    with pytest.raises(ValueError):
        read(formula)


def test_a_negated_huge_list_literal_reads() -> None:
    assert read("x IN (-1e999999999999)") is not None
