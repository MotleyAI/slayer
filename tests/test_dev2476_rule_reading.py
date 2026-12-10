"""Every ``derived_by`` entry reads as a row rule, an aggregate rule, a derived-concept rule, or a typed reason.

Spec: ontologies/concept-queries › Row rules derive a relationship; Aggregate rules derive a relationship; Rules
derive a concept; Several rules are unioned, and a rule may read derived members; A rule that is not evaluated has a
typed reason.

Contract: ``slayer.ontology.rules.read_rules(ontology)`` returns one reading per ``derived_by`` entry, in document
order, each with ``concept``, ``relationship`` (its name; ``None`` for a concept's own rule), ``entry`` (the text),
``form`` (``"row"``, ``"aggregate"``, ``"concept"``; ``None`` when not evaluated), ``reason`` (the reason's value;
``None`` when evaluated) and ``detail`` (what the reason names).
"""

from __future__ import annotations

from typing import Any

import pytest

from slayer.ontology.ontology import Ontology
from tests._dev2474_fixtures import concept, example, load, ontology_text, rel
from tests._dev2476_fixtures import (
    ANCESTOR_RULES, ANNUAL_BY_VALUE, ANNUAL_BY_VARIABLE, IS_DELAYED_RULE, PEOPLE_EXAMPLE, ROUTE_FLIGHTS_RULE, TAX_10,
    TAX_12, ancestors, derived, flights_with, people_ontology, rules_module, shop_ontology,
)

FUNCTIONAL = {"multiplicity": "ManyToOne"}
ONE = {"multiplicity": "OneToOne"}
#: ``A`` identified through ``B``, ``B`` through ``A``.
CYCLIC = ontology_text(
    concept("A", identify_by=["b"], relationships=[rel("b", "B", **ONE), rel("flag", derived_by=["TRUE"])]),
    concept("B", identify_by=["a"], relationships=[rel("a", "A", **ONE)]),
    name="Cyc")


def readings(text: str, member: str | None = None) -> list[Any]:
    """The rule readings of ontology ``text``, of ``Concept`` or ``Concept.relationship`` when ``member`` is given."""
    found = rules_module().read_rules(Ontology.of(load(text)))
    if member is None:
        return found
    name, _, relationship = member.partition(".")
    return [r for r in found if r.concept == name and r.relationship == (relationship or None)]


def reason(reading: Any) -> str | None:
    return None if reading.reason is None else str(getattr(reading.reason, "value", reading.reason))


def forms(text: str, member: str) -> list[tuple[str | None, str | None]]:
    return [(r.form, reason(r)) for r in readings(text, member)]


def people_rule(*rules: str, roles: tuple[str | dict[str, Any], ...] = ("Money",), name: str = "derived",
                **extra: Any) -> str:
    """The people ontology with relationship ``Person.<name>`` derived by ``rules``."""
    return people_ontology(derived(name, *roles, rules=list(rules), **extra))


def card_flag() -> str:
    """``Card`` derived by an unparseable rule; ``Card.flag`` derived from ``Card``'s objects."""
    return ontology_text(
        concept("Nr", "ValueType", extends=["Integer"]),
        concept("Payment", identify_by=["id"], relationships=[rel("id", "Nr", **ONE)]),
        concept("Card", extends=["Payment"], identify_by=["id"], derived_by=["Payment.id >"],
                relationships=[rel("flag", derived_by=["Card.id > 1"])]),
        name="Pay")


def premium_orders() -> str:
    """``PremiumOrder`` redeclares ``Order.customer``."""
    return ontology_text(
        concept("Nr", "ValueType", extends=["Integer"]),
        concept("Customer", identify_by=["nr"], relationships=[
            rel("nr", "Nr", **ONE), rel("has_premium", derived_by=["EXISTS ( Customer.PremiumOrder )"])]),
        concept("Order", identify_by=["nr"], relationships=[rel("nr", "Nr", **ONE),
                                                           rel("customer", "Customer", **FUNCTIONAL)]),
        concept("PremiumOrder", extends=["Order"], relationships=[rel("customer", "Customer", **FUNCTIONAL)]),
        name="Orders")


# --------------------------------------------------------------------------- #
# Row rules
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("rule", [TAX_10, TAX_12, "10.0 == TaxRate AND Person.files_single",
                                  "(Person.earns <= 11925 OR NOT Person.files_single) AND TaxRate == 10.0",
                                  "EXISTS ( Person.ssn ) AND TaxRate == 10.0", "TaxRate == Person.earns / 1000"])
def test_a_condition_binding_the_last_role_is_a_row_rule(rule: str) -> None:
    """Spec scenario: A rate from conditions."""
    assert forms(people_ontology(taxed_at=[rule]), "Person.taxed_at") == [("row", None)]


@pytest.mark.parametrize("rule", [ANNUAL_BY_VARIABLE, ANNUAL_BY_VALUE, "annual_income == Person.monthly_income * 12",
                                  "Person.monthly_income * 12 == annual_income"])
def test_arithmetic_a_local_variable_and_the_entrys_own_value(rule: str) -> None:
    """Spec scenarios: A value from arithmetic and a local variable; The last role as the entry's value."""
    assert forms(people_ontology(annual_income=rule), "Person.annual_income") == [("row", None)]


def test_a_role_bound_by_a_path() -> None:
    assert forms(people_rule("Person.child_of.earns(Money)", multiplicity="ManyToOne"), "Person.derived") == [("row", None)]


def test_a_role_is_named_by_its_effective_name() -> None:
    text = people_rule("parent_pay == Person.child_of.earns", roles=({"concept": "Money", "name": "parent_pay"},))
    assert forms(text, "Person.derived") == [("row", None)]


def test_a_unary_rule_is_a_condition_alone() -> None:
    assert forms(people_rule("Person.earns > 10000", roles=()), "Person.derived") == [("row", None)]


def test_the_last_hop_of_an_existence_test_need_not_be_functional() -> None:
    text = people_rule("EXISTS ( Person.parent_of ) AND Money == Person.earns")
    assert forms(text, "Person.derived") == [("row", None)]


def test_a_fact_with_arguments_before_its_last_step_binds_no_role() -> None:
    text = people_rule("Person.child_of(Person).earns(Money)", multiplicity="ManyToOne")
    assert forms(text, "Person.derived") == [(None, "outside_subset")]


def test_a_reverse_hop_reads_the_nearest_declaration() -> None:
    assert forms(premium_orders(), "Customer.has_premium") == [("row", None)]


# --------------------------------------------------------------------------- #
# Aggregate rules
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("member", ["Airport.average_departure_delay", "Airport.average_arrival_delay",
                                    "Route.average_departure_delay", "Route.average_arrival_delay"])
def test_the_four_flights_rules_are_aggregate_rules(member: str) -> None:
    """Spec scenario: The four flights rules."""
    assert forms(example("flights.ontology.yaml"), member) == [("aggregate", None)]


@pytest.mark.parametrize("rule", [
    ROUTE_FLIGHTS_RULE, "COUNT[Flight WHERE Flight.route(Route) GROUP BY Route] == Integer",
    "COUNT[Flight WHERE Flight.route(Route) GROUP BY Route]",
    "Integer == COUNT[Flight WHERE Route == Flight.route GROUP BY Route]",
])
def test_the_aggregate_forms(rule: str) -> None:
    """Spec scenario: A count of anchor objects."""
    text = flights_with("Route", derived("flights", "Integer", rules=[rule], **FUNCTIONAL))
    assert forms(text, "Route.flights") == [("aggregate", None)]


def test_an_aggregate_grouped_by_two_roles() -> None:
    rule = ("NrMinutes == MAX[Flight.departure_delay WHERE Flight.route(Route) AND Flight.operated_by(Carrier) "
            "GROUP BY Route, Carrier]")
    text = flights_with("Route", derived("worst_delay_of", "Carrier", "NrMinutes", rules=[rule]))
    assert forms(text, "Route.worst_delay_of") == [("aggregate", None)]


def test_a_grouped_fact_with_arguments_before_its_last_step_binds_no_role() -> None:
    rule = "Integer == COUNT[Flight WHERE Flight.route(Flight).departure(Airport) GROUP BY Airport]"
    text = flights_with("Airport", derived("flights", "Integer", rules=[rule], **FUNCTIONAL))
    assert forms(text, "Airport.flights") == [(None, "outside_subset")]


@pytest.mark.parametrize(("role", "rule"), [
    ("String", "String == COUNT[Flight WHERE Flight.route(Route) GROUP BY Route]"),
    ("Airport", "Airport == COUNT[Flight WHERE Flight.route(Route) GROUP BY Route]"),
    ("Boolean", "Boolean == MAX[Flight.departure_delay WHERE Flight.route(Route) GROUP BY Route]"),
])
def test_an_aggregate_of_another_kind_than_its_last_role(role: str, rule: str) -> None:
    text = flights_with("Route", derived("probe", role, rules=[rule], **FUNCTIONAL))
    assert forms(text, "Route.probe") == [(None, "type_mismatch")]


# --------------------------------------------------------------------------- #
# Derived concepts, unions and derived members
# --------------------------------------------------------------------------- #
def test_a_condition_on_a_supertype_derives_a_concept() -> None:
    """Spec scenarios: Customers are business partners with a customer number; A comparison carves the subtype."""
    assert forms(example("sap_business_partner.ontology.yaml"), "Customer") == [("concept", None)]
    assert forms(shop_ontology(), "Card") == [("concept", None)]


def test_each_entry_of_a_list_is_read() -> None:
    """Spec scenario: Two rules both fire."""
    assert forms(people_ontology(taxed_at=[TAX_10, TAX_12]), "Person.taxed_at") == [("row", None), ("row", None)]


def test_a_rule_reads_a_derived_relationship_whatever_the_order() -> None:
    """Spec scenario: A rule over a derived relationship."""
    def delayed(document: dict[str, Any]) -> None:
        [airport] = [c for c in document["ontology"] if c["concept"] == "Airport"]
        airport["relationships"].insert(0, derived("is_delayed", rules=[IS_DELAYED_RULE]))

    document = load(example("flights.ontology.yaml"))
    delayed(document)
    found = rules_module().read_rules(Ontology.of(document))
    assert [(r.form, reason(r)) for r in found if r.relationship == "is_delayed"] == [("row", None)]


def test_a_rule_reads_a_derived_concept() -> None:
    assert forms(shop_ontology(big_cards=True), "BigCard") == [("concept", None)]


# --------------------------------------------------------------------------- #
# Reasons
# --------------------------------------------------------------------------- #
def test_recursion() -> None:
    """Spec scenario: Recursion."""
    assert forms(people_ontology(ancestors()), "Person.ancestor_of") == [(None, "recursive")] * len(ANCESTOR_RULES)
    people = (PEOPLE_EXAMPLE / "people.ontology.yaml").read_text(encoding="utf-8")
    assert forms(people, "Employee.reports_up_to") == [(None, "recursive"), (None, "recursive")]


def test_mutual_recursion() -> None:
    text = people_ontology(derived("a", "Money", rules=["Person.b(Money)"], **FUNCTIONAL),
                           derived("b", "Money", rules=["Person.a(Money)"], **FUNCTIONAL))
    assert forms(text, "Person.a") == forms(text, "Person.b") == [(None, "recursive")]


def test_an_identifier_reached_through_itself_is_recursive() -> None:
    assert forms(CYCLIC, "A.flag") == [(None, "recursive")]


@pytest.mark.parametrize(("rule", "expected", "naming"), [
    ("Person.earns >", "unparseable", ""),
    ("Person.gain(Salary)", "unknown_name", "gain"),
    ("FLOOR2(Person.earns) > 0 AND Money == 1", "unknown_name", "FLOOR2"),
    ("Person.earns(Money) AND Person.ssn(Money)", "type_mismatch", "ssn"),
    ("Person.ssn > 0 AND Money == 1", "type_mismatch", ""),
    ("Person.parent_of.earns > 0 AND Money == 1", "not_functional", "parent_of"),
    ("Money == SUM[Person.earns] / COUNT[Person]", "outside_subset", ""),
])
def test_each_reason(rule: str, expected: str, naming: str) -> None:
    """Spec scenario: Each reason."""
    [found] = readings(people_rule(rule), "Person.derived")
    assert (found.form, reason(found), found.entry) == (None, expected, rule)
    assert naming in (found.detail or "")


def test_a_rule_reading_an_unevaluated_rule() -> None:
    """Spec scenario: Each reason (``unevaluated_dependency``)."""
    text = people_ontology(derived("bonus", "Money", rules=["Person.gain(Salary)"], **FUNCTIONAL),
                           derived("rich", rules=["Person.bonus > 0"]))
    [found] = readings(text, "Person.rich")
    assert (found.form, reason(found)) == (None, "unevaluated_dependency")
    assert "Person.bonus" in (found.detail or "")


def test_a_relationship_rule_reads_its_concept() -> None:
    assert forms(card_flag(), "Card.flag") == [(None, "unevaluated_dependency")]


def test_a_concept_rule_not_on_its_supertype_is_outside_the_subset() -> None:
    text = ontology_text(*load(shop_ontology())["ontology"],
                         concept("Big", extends=["Payment"], identify_by=["id"], derived_by=["Store.nr > 1"]),
                         name="Shop")
    assert forms(text, "Big") == [(None, "outside_subset")]


def test_an_evaluated_and_an_unevaluated_entry_are_read_separately() -> None:
    assert forms(people_ontology(taxed_at=[TAX_10, "Person.earns >"]), "Person.taxed_at") == [
        ("row", None), (None, "unparseable")]


def test_every_entry_of_every_vendored_example_has_one_reading() -> None:
    for text in (example("flights.ontology.yaml"), example("sap_business_partner.ontology.yaml"),
                 (PEOPLE_EXAMPLE / "people.ontology.yaml").read_text(encoding="utf-8")):
        found = readings(text)
        assert found
        assert all((r.form is None) != (r.reason is None) for r in found)
    assert all(r.reason is None for r in readings(example("flights.ontology.yaml")))


@pytest.mark.parametrize("rule", ["Payment.id > 1e9999999999999999999", "Payment.id > " + " + ".join(["1"] * 1500)])
def test_a_rule_out_of_range_is_unparseable(rule: str) -> None:
    document = load(shop_ontology())
    [card] = [c for c in document["ontology"] if c["concept"] == "Card"]
    card["derived_by"] = [rule]
    found = [r for r in rules_module().read_rules(Ontology.of(document)) if r.concept == "Card"]
    assert [getattr(r.reason, "value", r.reason) for r in found] == ["unparseable"]
