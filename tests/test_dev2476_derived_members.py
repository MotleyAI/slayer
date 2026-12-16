"""Derived relationships and concepts read as data, each against its hand-written query.

Spec: ontologies/concept-queries › Row rules derive a relationship; Aggregate rules derive a relationship; Rules
derive a concept; Several rules are unioned, and a rule may read derived members.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from tests._dev2474_fixtures import SAP, SAP_DS
from tests._dev2476_fixtures import (
    AIRPORT_ARRIVAL_DELAY, AIRPORT_DEPARTURE_DELAY, ANNUAL_BY_VALUE, ANNUAL_BY_VARIABLE, BACKENDS, FLIGHT_ROUTE,
    IS_DELAYED_RULE, PEOPLE, PEOPLE_DS, ROUTE_ARRIVAL_DELAY, ROUTE_DEPARTURE, ROUTE_DEPARTURE_DELAY,
    ROUTE_DESTINATION, ROUTE_FLIGHTS, ROUTE_FLIGHTS_RULE, SHOP, SHOP_DS, TAX_10, TAX_10_AGAIN, TAX_12, concept_query,
    derived, dim, documents_engine, extended, flights_engine, flights_with, metric, people, rows_of, sap, shop,
)

pytestmark = pytest.mark.parametrize("backend", BACKENDS)

AIRPORTS = ("ATL", "BOS", "DCA", "SEA")
ROUTES = ("R1", "R2", "R3", "R4")


def with_absent(values: dict[str, Any], keys: tuple[str, ...]) -> list[tuple[Any, ...]]:
    """``values`` by key, ``None`` for each of ``keys`` it does not hold."""
    return [(key, values.get(key)) for key in keys]


async def person_values(backend: str, base: Path, member: str, **options: Any) -> list[tuple[Any, ...]]:
    async with documents_engine(people(**options), backend, base) as engine:
        query = concept_query(ontology=PEOPLE, dimensions=[dim("Person.nr", "nr"), dim(f"Person.{member}", "value")])
        return await rows_of(engine, query, data_source=PEOPLE_DS)


# --------------------------------------------------------------------------- #
# Aggregate rules
# --------------------------------------------------------------------------- #
async def test_average_departure_delay_per_airport(tmp_path: Path, backend: str) -> None:
    """Spec scenario: Average departure delay per airport."""
    query = concept_query(dimensions=[dim("Airport.code", "code"), dim("Airport.average_departure_delay", "d")])
    hand = {"population": "FLIGHT", "dimensions": [dim("ROUTE.orig_airport_code", "code")],
            "metrics": [metric("avg(FLIGHT.dep_delay)", "d")], "extensions": [extended("FLIGHT", FLIGHT_ROUTE)]}
    async with flights_engine(backend, tmp_path) as engine:
        found = await rows_of(engine, query)
        assert [row for row in found if row[1] is not None] == await rows_of(engine, hand)
    assert found == with_absent(AIRPORT_DEPARTURE_DELAY, AIRPORTS)


@pytest.mark.parametrize(("member", "keys", "expected"), [
    ("Airport.average_departure_delay", AIRPORTS, AIRPORT_DEPARTURE_DELAY),
    ("Airport.average_arrival_delay", AIRPORTS, AIRPORT_ARRIVAL_DELAY),
    ("Route.average_departure_delay", ROUTES, ROUTE_DEPARTURE_DELAY),
    ("Route.average_arrival_delay", ROUTES, ROUTE_ARRIVAL_DELAY),
])
async def test_the_four_flights_rules(tmp_path: Path, backend: str, member: str, keys: tuple[str, ...],
                                      expected: dict[str, float]) -> None:
    """Spec scenario: The four flights rules."""
    concept_name = member.split(".")[0]
    identifier = "code" if concept_name == "Airport" else "id"
    query = concept_query(dimensions=[dim(f"{concept_name}.{identifier}", "k"), dim(member, "d")])
    async with flights_engine(backend, tmp_path) as engine:
        assert await rows_of(engine, query) == with_absent(expected, keys)


@pytest.mark.parametrize(("member", "hop", "column"), [
    ("Airport.average_arrival_delay", ROUTE_DESTINATION, "arr_delay"),
    ("Airport.average_departure_delay", ROUTE_DEPARTURE, "dep_delay"),
])
async def test_an_airport_rule_equals_its_hand_written_query(tmp_path: Path, backend: str, member: str,
                                                            hop: dict[str, Any], column: str) -> None:
    query = concept_query(dimensions=[dim("Airport.code", "k"), dim(member, "d")], filter=[f"{member} IS NOT NULL"])
    hand = {"population": "FLIGHT", "dimensions": [dim("AIRPORT.code", "k")], "filter": ["AIRPORT.code IS NOT NULL"],
            "metrics": [metric(f"avg(FLIGHT.{column})", "d")],
            "extensions": [extended("FLIGHT", FLIGHT_ROUTE), extended("ROUTE", hop)]}
    async with flights_engine(backend, tmp_path) as engine:
        assert await rows_of(engine, query) == [r for r in await rows_of(engine, hand) if r[1] is not None]


async def test_a_derived_value_is_aggregated_again(tmp_path: Path, backend: str) -> None:
    """Spec scenario: A derived value is aggregated again."""
    query = concept_query(metrics=[metric("max(Airport.average_departure_delay)", "worst"),
                                   metric("count(Airport.average_departure_delay)", "n")])
    async with flights_engine(backend, tmp_path) as engine:
        assert await rows_of(engine, query) == [(35.0, 2)]


async def test_a_derived_value_is_read_through_a_path(tmp_path: Path, backend: str) -> None:
    query = concept_query(population="Route", dimensions=[dim("Route.id", "route"),
                                                          dim("Route.departure.average_departure_delay", "d")])
    async with flights_engine(backend, tmp_path) as engine:
        assert await rows_of(engine, query) == [("R1", 15.0), ("R2", 35.0), ("R3", 35.0), ("R4", None)]


async def test_a_count_of_anchor_objects(tmp_path: Path, backend: str) -> None:
    """Spec scenario: A count of anchor objects."""
    ontology = flights_with("Route", derived("flights", "Integer", rules=[ROUTE_FLIGHTS_RULE],
                                             multiplicity="ManyToOne"))
    query = concept_query(dimensions=[dim("Route.id", "route"), dim("Route.flights", "n")])
    async with flights_engine(backend, tmp_path, ontology=ontology) as engine:
        assert await rows_of(engine, query) == with_absent(ROUTE_FLIGHTS, ROUTES)


# --------------------------------------------------------------------------- #
# Row rules
# --------------------------------------------------------------------------- #
async def test_a_rate_from_conditions(tmp_path: Path, backend: str) -> None:
    """Spec scenario: A rate from conditions."""
    assert await person_values(backend, tmp_path, "taxed_at", taxed_at=[TAX_10]) == [
        (1, 10.0), (2, 10.0), (3, None), (4, None)]


@pytest.mark.parametrize("rule", [ANNUAL_BY_VARIABLE, ANNUAL_BY_VALUE])
async def test_a_value_from_arithmetic(tmp_path: Path, backend: str, rule: str) -> None:
    """Spec scenarios: A value from arithmetic and a local variable; The last role as the entry's value."""
    assert await person_values(backend, tmp_path, "annual_income", annual_income=rule) == [
        (1, 3600.0), (2, 8400.0), (3, 9600.0), (4, None)]


async def test_a_role_bound_by_a_path(tmp_path: Path, backend: str) -> None:
    extra = (derived("parent_pay", "Money", rules=["Person.child_of.earns(Money)"], multiplicity="ManyToOne"),)
    assert await person_values(backend, tmp_path, "parent_pay", extra=extra) == [
        (1, None), (2, 4000.0), (3, 4000.0), (4, 8000.0)]


async def test_a_derived_value_in_a_filter_and_a_metric(tmp_path: Path, backend: str) -> None:
    query = concept_query(ontology=PEOPLE, filter=["Person.annual_income > 5000"],
                          metrics=[metric("count(Person.*)", "n"), metric("sum(Person.annual_income)", "total")])
    async with documents_engine(people(), backend, tmp_path) as engine:
        assert await rows_of(engine, query, data_source=PEOPLE_DS) == [(2, 18000.0)]


# --------------------------------------------------------------------------- #
# Derived concepts
# --------------------------------------------------------------------------- #
async def test_customers_are_business_partners_with_a_customer_number(tmp_path: Path, backend: str) -> None:
    """Spec scenario: Customers are business partners with a customer number."""
    customers = concept_query(ontology=SAP, metrics=[metric("count(Customer.*)", "n")])
    partners = concept_query(ontology=SAP, metrics=[metric("count(BusinessPartner.*)", "n")],
                             filter=["BusinessPartner.customer_nr IS NOT NULL"])
    async with documents_engine(sap(), backend, tmp_path) as engine:
        assert await rows_of(engine, customers, data_source=SAP_DS) == await rows_of(
            engine, partners, data_source=SAP_DS) == [(2,)]


async def test_a_hop_to_a_derived_concept_reaches_only_its_objects(tmp_path: Path, backend: str) -> None:
    """Sales area P1 and P2 belong to customers; the population comes from ``extends``, never from the entry."""
    query = concept_query(ontology=SAP, dimensions=[dim("CustomerSalesArea.customer.nr", "nr")],
                          metrics=[metric("count(CustomerSalesArea.*)", "n")])
    async with documents_engine(sap(), backend, tmp_path) as engine:
        assert await rows_of(engine, query, data_source=SAP_DS) == [("P1", 1), ("P2", 1)]


async def test_a_comparison_carves_the_subtype(tmp_path: Path, backend: str) -> None:
    """Spec scenario: A comparison carves the subtype."""
    async with documents_engine(shop(big_cards=True), backend, tmp_path) as engine:
        assert await rows_of(engine, concept_query(ontology=SHOP, metrics=[metric("count(Card.*)", "n")]),
                             data_source=SHOP_DS) == [(2,)]
        assert await rows_of(engine, concept_query(ontology=SHOP, dimensions=[dim("Card.id", "id")]),
                             data_source=SHOP_DS) == [(1,), (3,)]
        assert await rows_of(engine, concept_query(ontology=SHOP, dimensions=[dim("BigCard.id", "id")]),
                             data_source=SHOP_DS) == [(3,)]


# --------------------------------------------------------------------------- #
# Unions and derived members
# --------------------------------------------------------------------------- #
async def test_two_rules_both_fire(tmp_path: Path, backend: str) -> None:
    """Spec scenario: Two rules both fire."""
    assert await person_values(backend, tmp_path, "taxed_at", taxed_at=[TAX_10, TAX_12], taxed_multiplicity=None) == [
        (1, 10.0), (2, 10.0), (2, 12.0), (3, None), (4, 12.0)]


async def test_two_rules_give_the_same_value(tmp_path: Path, backend: str) -> None:
    """Spec scenario: Two rules give the same value."""
    options: dict[str, Any] = {"taxed_at": [TAX_10, TAX_10_AGAIN], "taxed_multiplicity": None}
    assert await person_values(backend, tmp_path / "rows", "taxed_at", **options) == [
        (1, 10.0), (2, 10.0), (3, 10.0), (4, None)]
    count = concept_query(ontology=PEOPLE, metrics=[metric("count(Person.taxed_at)", "links")])
    async with documents_engine(people(**options), backend, tmp_path / "count") as engine:
        assert await rows_of(engine, count, data_source=PEOPLE_DS) == [(3,)]


async def test_a_rule_over_a_derived_relationship(tmp_path: Path, backend: str) -> None:
    """Spec scenario: A rule over a derived relationship."""
    ontology = flights_with("Airport", derived("is_delayed", rules=[IS_DELAYED_RULE]))
    query = concept_query(dimensions=[dim("Airport.code", "code"), dim("Airport.is_delayed", "delayed")])
    async with flights_engine(backend, tmp_path, ontology=ontology) as engine:
        found = await rows_of(engine, query)
    assert [(code, bool(delayed)) for code, delayed in found] == [
        ("ATL", False), ("BOS", False), ("DCA", True), ("SEA", False)]
