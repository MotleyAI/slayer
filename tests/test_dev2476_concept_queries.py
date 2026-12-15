"""Queries written in an ontology's concepts and relationships, each against its hand-written query.

Spec: ontologies/concept-queries › A query names an ontology; References read concepts and their members; A concept
query behaves as a query over datasets named like the concepts; An ontology reads as data through its mappings.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from slayer.core.query import SetQuery
from tests._dev2474_fixtures import (
    FLIGHTS, FLIGHTS_DS, SAP, SAP_DS, component, concept, concept_mapping, dump, edited, example, mapping_text,
    ontology_text, owned, rel,
)
from tests._dev2475_fixtures import _TABLES as FLIGHT_TABLES
from tests._dev2476_fixtures import (
    BACKENDS, FLIGHT_ROUTE, FLIGHT_ROWS, PEOPLE, PEOPLE_DS, ROUTE_DEPARTURE, SAP_CUSTOMER_NR, SHOP, SHOP_DS, SOLD_PER_STORE, Documents,
    concept_error, concept_query, dim, documents_engine, extended, flights, flights_engine, metric,
    named_like_the_concepts, people, rows_of, run, sap, shop, table,
)

pytestmark = pytest.mark.parametrize("backend", BACKENDS)

N = metric("count(Flight.*)", "n")
BY_NR = {"referent_mappings": [{"relationship": "nr", "expression": "PERSONS.nr"}]}
HAND_N = metric("count(FLIGHT.*)", "n")
ONE = {"multiplicity": "OneToOne"}


def truth(rows: list[tuple[Any, ...]]) -> list[tuple[Any, ...]]:
    """``rows`` with the first column read as a boolean."""
    return sorted((bool(first), *rest) for first, *rest in rows)


# --------------------------------------------------------------------------- #
# A query names an ontology
# --------------------------------------------------------------------------- #
async def test_a_stage_list_mixing_both_kinds(tmp_path: Path, backend: str) -> None:
    """Spec scenario: A stage list mixing both kinds."""
    final = {"population": "per_route", "metrics": [metric("max(per_route.d)", "worst")]}
    concept_stage = concept_query(name="per_route", dimensions=[dim("Route.id", "route")],
                                  metrics=[metric("avg(Flight.departure_delay)", "d")])
    hand_stage = {"name": "per_route", "population": "FLIGHT", "dimensions": [dim("FLIGHT.route_id", "route")],
                  "metrics": [metric("avg(FLIGHT.dep_delay)", "d")]}
    async with flights_engine(backend, tmp_path) as engine:
        assert await rows_of(engine, [concept_stage, final]) == await rows_of(engine, [hand_stage, final]) == [(40.0,)]


async def test_the_ontology_is_named_as_ossie_compares_identifiers(tmp_path: Path, backend: str) -> None:
    async with flights_engine(backend, tmp_path) as engine:
        assert await rows_of(engine, concept_query(ontology="FLIGHTS", metrics=[N])) == [(6,)]


def test_a_set_query_takes_no_ontology(backend: str) -> None:
    """Spec scenario: A set query takes no ontology."""
    with pytest.raises(ValueError, match="ontology"):
        SetQuery.model_validate({"operation": "union", "inputs": ["a", "b"], "ontology": "Flights"})


async def test_a_query_without_the_field_reads_datasets(tmp_path: Path, backend: str) -> None:
    async with flights_engine(backend, tmp_path) as engine:
        assert await rows_of(engine, {"population": "FLIGHT", "metrics": [HAND_N]}) == [(6,)]


# --------------------------------------------------------------------------- #
# References read concepts and their members
# --------------------------------------------------------------------------- #
async def test_a_path_over_three_relationships(tmp_path: Path, backend: str) -> None:
    """Spec scenario: A path over three relationships."""
    query = concept_query(dimensions=[dim("Flight.route.departure.city.name", "city")], metrics=[N])
    hand = {"population": "FLIGHT", "dimensions": [dim("AIRPORT.city_nm", "city")], "metrics": [HAND_N],
            "extensions": [extended("FLIGHT", FLIGHT_ROUTE), extended("ROUTE", ROUTE_DEPARTURE)]}
    async with flights_engine(backend, tmp_path) as engine:
        assert await rows_of(engine, query) == await rows_of(engine, hand) == [("Arlington", 3), ("Atlanta", 3)]


async def test_a_unary_relationship(tmp_path: Path, backend: str) -> None:
    """Spec scenario: A unary relationship."""
    query = concept_query(dimensions=[dim("Flight.canceled", "canceled")], metrics=[N])
    async with flights_engine(backend, tmp_path) as engine:
        assert truth(await rows_of(engine, query)) == [(False, 5), (True, 1)]


async def test_not_over_a_unary_relationship(tmp_path: Path, backend: str) -> None:
    async with flights_engine(backend, tmp_path) as engine:
        assert await rows_of(engine, concept_query(metrics=[N], filter=["NOT Flight.canceled"])) == [(5,)]
        assert await rows_of(engine, concept_query(metrics=[N], filter=["NOT Flight.diverted",
                                                                        "NOT Flight.canceled"])) == [(3,)]


async def test_a_reverse_hop(tmp_path: Path, backend: str) -> None:
    """Spec scenario: A reverse hop."""
    query = concept_query(population="Route", dimensions=[dim("Route.id", "route")],
                          metrics=[metric("count(Route.Flight.id)", "n")])
    async with flights_engine(backend, tmp_path) as engine:
        assert await rows_of(engine, query) == [("R1", 3), ("R2", 2), ("R3", 1), ("R4", 0)]


async def test_a_ternary_relationship(tmp_path: Path, backend: str) -> None:
    """Spec scenario: A ternary relationship."""
    query = concept_query(ontology=SHOP, population="Item", dimensions=[dim("Item.sold_in_for.Store.nr", "store")],
                          metrics=[metric("sum(Item.sold_in_for.Amount)", "amount")])
    async with documents_engine(shop(), backend, tmp_path) as engine:
        assert await rows_of(engine, query, data_source=SHOP_DS) == sorted(SOLD_PER_STORE.items())


async def test_an_inherited_relationship(tmp_path: Path, backend: str) -> None:
    """Spec scenario: An inherited relationship."""
    query = concept_query(ontology=SAP, dimensions=[dim("Customer.full_name", "name")])
    async with documents_engine(sap(), backend, tmp_path) as engine:
        assert await rows_of(engine, query, data_source=SAP_DS) == [("Acme Corp",), ("Ada Lovelace",)]


async def test_an_entity_read_as_a_value(tmp_path: Path, backend: str) -> None:
    """Spec scenario: An entity read as a value."""
    async with flights_engine(backend, tmp_path) as engine:
        with concept_error("entity_value", "Route", "id"):
            await run(engine, concept_query(dimensions=["Flight.route"]))


async def test_a_stage_shadows_a_concept(tmp_path: Path, backend: str) -> None:
    """Spec scenario: A stage shadows a concept."""
    stage = concept_query(name="Carrier", population="Flight", dimensions=[dim("Flight.operated_by.code", "code")],
                          metrics=[N])
    final = concept_query(population="Carrier", dimensions=[dim("Carrier.code", "code"), dim("Carrier.n", "n")])
    async with flights_engine(backend, tmp_path) as engine:
        assert await rows_of(engine, [stage, final]) == [("AA", 4), ("DL", 2)]


async def test_datasets_are_not_visible(tmp_path: Path, backend: str) -> None:
    async with flights_engine(backend, tmp_path) as engine:
        with concept_error("unknown_member", "carrier_code", "operated_by"):
            await run(engine, concept_query(dimensions=["FLIGHT.carrier_code"]))


# --------------------------------------------------------------------------- #
# A concept query behaves as a query over datasets named like the concepts
# --------------------------------------------------------------------------- #
KEYED_ITEMS = {"dimensions": ["Airport.city.name", "Airport.name", "Airport.city.state.name", '"Airport"."code"'],
               "metrics": ["count(Airport.*)", "avg(Airport.latitude)"]}


async def test_result_keys_follow_the_written_reference(tmp_path: Path, backend: str) -> None:
    """Spec scenario: Result keys follow the written reference (colliding last segments and a quoted reference
    included)."""
    async with documents_engine(named_like_the_concepts(), backend, tmp_path / "named") as engine:
        expected = (await run(engine, {"population": "Airport", **KEYED_ITEMS}, data_source="named")).columns
    async with flights_engine(backend, tmp_path / "flights") as engine:
        response = await run(engine, concept_query(population="Airport", **KEYED_ITEMS))
    assert response.columns == expected
    assert len(set(expected)) == len(expected) == 6


async def test_order_by_the_flat_column_name_with_the_population(tmp_path: Path, backend: str) -> None:
    """``Airport.city__name`` orders by the unaliased ``Airport.city.name``, as in the twin."""
    items = {"dimensions": ["Airport.city.name"], "metrics": ["count(Airport.*)"],
             "order": [{"field": "Airport.city__name", "direction": "desc"}]}
    async with documents_engine(named_like_the_concepts(), backend, tmp_path / "named") as engine:
        expected = await run(engine, {"population": "Airport", **items}, data_source="named")
    async with flights_engine(backend, tmp_path / "flights") as engine:
        found = await run(engine, concept_query(population="Airport", **items))
    assert found.columns == expected.columns
    assert [tuple(r.values()) for r in found.data] == [tuple(r.values()) for r in expected.data]
    assert len(found.data) == 4


async def test_a_reference_written_as_a_metric_is_keyed_as_written(tmp_path: Path, backend: str) -> None:
    """A field reference given as a metric moves to the dimensions, keyed as in the twin (a declared key: ``Airport``
    reads its dataset directly)."""
    items = {"metrics": ["Airport.code"]}
    async with documents_engine(named_like_the_concepts(), backend, tmp_path / "named") as engine:
        expected = await run(engine, {"population": "Airport", **items}, data_source="named")
    async with flights_engine(backend, tmp_path / "flights", keys=True) as engine:
        found = await run(engine, concept_query(population="Airport", **items))
    assert found.columns == expected.columns
    assert table(found.data) == table(expected.data)


async def test_an_alias_is_kept(tmp_path: Path, backend: str) -> None:
    query = concept_query(dimensions=[dim("Airport.code", "airport")], metrics=[metric("count(Airport.*)", "n")])
    async with flights_engine(backend, tmp_path) as engine:
        assert (await run(engine, query)).columns == ["airport", "n"]


async def test_no_stored_relationship_is_needed(tmp_path: Path, backend: str) -> None:
    """Spec scenario: No stored relationship is needed."""
    query = concept_query(dimensions=[dim("Flight.route.departure.code", "code")], metrics=[N])
    async with flights_engine(backend, tmp_path) as engine:
        stored = await engine.storage.load_datasets(data_source=FLIGHTS_DS)
        assert not any(d.relationships for d in stored[0])
        assert await rows_of(engine, query) == [("ATL", 3), ("DCA", 3)]


async def test_a_missing_link_reads_null(tmp_path: Path, backend: str) -> None:
    """Spec scenario: A missing link reads NULL."""
    query = concept_query(dimensions=[dim("Airport.code", "code"), dim("Airport.name", "name")])
    async with flights_engine(backend, tmp_path) as engine:
        assert await rows_of(engine, query) == [("ATL", "Hartsfield"), ("BOS", None), ("DCA", "Reagan"),
                                                ("SEA", "SeaTac")]


async def test_aggregates_over_a_value_count_each_object_once(tmp_path: Path, backend: str) -> None:
    """Spec scenario: Aggregates over a value count each object once."""
    query = concept_query(dimensions=[dim("Flight.operated_by.code", "code")], metrics=[
        N, metric("sum(Flight.distance)", "s"), metric("avg(Flight.departure_delay)", "a")])
    hand = {"population": "FLIGHT", "dimensions": [dim("FLIGHT.carrier_code", "code")], "metrics": [
        HAND_N, metric("sum(FLIGHT.distance)", "s"), metric("avg(FLIGHT.dep_delay)", "a")]}
    async with flights_engine(backend, tmp_path) as engine:
        assert await rows_of(engine, query) == await rows_of(engine, hand) == [
            ("AA", 4, 1756.0, round(95 / 3, 6)), ("DL", 2, 1107.0, 10.0)]


async def test_a_time_dimension(tmp_path: Path, backend: str) -> None:
    def bucketed(field: str, count: str) -> dict[str, Any]:
        return {"time_dimensions": [{"field": field, "granularity": "month", "alias": "month"}],
                "metrics": [metric(count, "n")]}

    query = concept_query(population="Flight", **bucketed("Flight.scheduled_departure", "count(Flight.*)"))
    hand = {"population": "FLIGHT", **bucketed("FLIGHT.scheduled_departure", "count(FLIGHT.*)")}
    async with flights_engine(backend, tmp_path) as engine:
        found = await rows_of(engine, query)
        assert found == await rows_of(engine, hand)
        assert [n for _, n in found] == [3, 3]


async def test_a_time_dimension_bound_by_a_variable_keeps_its_key(tmp_path: Path, backend: str) -> None:
    def bucketed(start: str) -> dict[str, Any]:
        return concept_query(population="Flight", metrics=[N], time_dimensions=[
            {"field": "Flight.scheduled_departure", "granularity": "month", "date_range": [start, "2026-12-31"]}])

    async with flights_engine(backend, tmp_path) as engine:
        literal = await run(engine, bucketed("2026-01-01"))
        bound = await run(engine, bucketed("{start}"), variables={"start": "2026-01-01"})
    assert bound.columns == literal.columns
    assert table(bound.data) == table(literal.data)


async def test_order_and_limit(tmp_path: Path, backend: str) -> None:
    query = concept_query(population="Flight", dimensions=[dim("Flight.route.id", "route")], metrics=[N],
                          order=[{"field": "n", "direction": "desc"}], limit=2)
    async with flights_engine(backend, tmp_path) as engine:
        assert [(r["route"], r["n"]) for r in (await run(engine, query)).data] == [("R1", 3), ("R2", 2)]


async def test_variables(tmp_path: Path, backend: str) -> None:
    query = concept_query(metrics=[N], filter=["Flight.operated_by.code = '{carrier}'"])
    async with flights_engine(backend, tmp_path) as engine:
        assert await rows_of(engine, query, variables={"carrier": "DL"}) == [(2,)]
        assert await rows_of(engine, {**query, "variables": {"carrier": "AA"}}) == [(4,)]


async def test_quoted_names(tmp_path: Path, backend: str) -> None:
    query = concept_query(population="Carrier", dimensions=[dim('"Carrier"."name"', "name")])
    async with flights_engine(backend, tmp_path) as engine:
        assert await rows_of(engine, query) == [("American",), ("Delta",), ("United",)]


async def test_a_duplicated_target_row_counts_each_object_once(tmp_path: Path, backend: str) -> None:
    """A second ``CARRIERS`` row for one carrier: no multiplicity is trusted, so no flight is counted twice."""
    documents = flights()
    documents.rows = {**FLIGHT_ROWS, "CARRIERS": [*FLIGHT_ROWS["CARRIERS"], ("DL", "Delta")]}
    query = concept_query(dimensions=[dim("Flight.operated_by.name", "name")], metrics=[N])
    async with documents_engine(documents, backend, tmp_path) as engine:
        assert await rows_of(engine, query) == [("American", 4), ("Delta", 2)]


# --------------------------------------------------------------------------- #
# An ontology reads as data through its mappings
# --------------------------------------------------------------------------- #
async def test_duplicate_rows_are_one_object(tmp_path: Path, backend: str) -> None:
    """Spec scenario: Duplicate rows are one object."""
    count = metric("count(Manufacturer.*)", "n")
    async with flights_engine(backend, tmp_path) as engine:
        assert await rows_of(engine, concept_query(metrics=[count])) == [(2,)]
        assert await rows_of(engine, concept_query(dimensions=[dim("Manufacturer.name", "name")], metrics=[count])) == [
            ("Airbus", 1), ("Boeing", 1)]


async def test_a_reference_to_no_object(tmp_path: Path, backend: str) -> None:
    """Spec scenario: A reference to no object."""
    query = concept_query(dimensions=[dim("Route.id", "route"), dim("Route.destination.code", "code")])
    async with flights_engine(backend, tmp_path) as engine:
        assert await rows_of(engine, query) == [("R1", "DCA"), ("R2", None), ("R3", "BOS"), ("R4", "ATL")]


async def test_a_filtered_mapping(tmp_path: Path, backend: str) -> None:
    """Spec scenario: A filtered mapping."""
    async with flights_engine(backend, tmp_path) as engine:
        assert await rows_of(engine, concept_query(metrics=[N], filter=["Flight.diverted"])) == [(2,)]


async def test_a_link_populated_from_two_datasets(tmp_path: Path, backend: str) -> None:
    """Spec scenario: A link populated from two datasets."""
    query = concept_query(ontology=SAP, dimensions=[dim("BusinessPartner.nr", "nr"),
                                                    dim("BusinessPartner.customer_nr", "customer")])
    async with documents_engine(sap(), backend, tmp_path) as engine:
        assert await rows_of(engine, query, data_source=SAP_DS) == sorted(SAP_CUSTOMER_NR.items())


async def test_every_mapping_of_the_datasource_is_read_together(tmp_path: Path, backend: str) -> None:
    """``Person.earns`` comes from a second mapping; the objects of both are one population."""
    pay = mapping_text({"concept": "Person", "object_mappings": [BY_NR], "link_mappings": [
        {"object_mapping": BY_NR, "children": [
            {"relationship": "earns", "object_mapping": {"concept": "Money", "expression": "PERSONS.earns"}}]}]},
        name="people_pay", ontology=PEOPLE, semantic_model=PEOPLE_DS)
    documents = people(without=("earns",))
    documents.mappings.append(("people_pay", pay))
    query = concept_query(ontology=PEOPLE, dimensions=[dim("Person.nr", "nr"), dim("Person.ssn", "ssn"),
                                                       dim("Person.earns", "earns"), dim("Person.taxed_at", "rate")])
    async with documents_engine(documents, backend, tmp_path) as engine:
        assert await rows_of(engine, query, data_source=PEOPLE_DS) == [
            (1, "S1", 4000.0, 10.0), (2, "S2", 8000.0, 10.0), (3, "S3", 9000.0, None), (4, "S4", 50000.0, None)]
        assert await rows_of(engine, concept_query(ontology=PEOPLE, metrics=[metric("count(Person.*)", "n")]),
                             data_source=PEOPLE_DS) == [(4,)]


async def test_a_proving_key_reads_rows_directly(tmp_path: Path, backend: str) -> None:
    """Spec scenario: A proving key reads rows directly."""
    async with flights_engine(backend, tmp_path / "keyed", keys=True) as engine:
        keyed = (await run(engine, concept_query(metrics=[N]), dry_run=True)).sql or ""
    async with flights_engine(backend, tmp_path / "bare") as engine:
        assert await rows_of(engine, concept_query(metrics=[N])) == [(6,)]
    assert "FLIGHTS" in keyed
    assert "DISTINCT" not in keyed.upper()
    assert "GROUP BY" not in keyed.upper()


async def test_a_duplicated_object_row_is_counted_once_without_a_key(tmp_path: Path, backend: str) -> None:
    async with flights_engine(backend, tmp_path) as engine:
        assert await rows_of(engine, concept_query(metrics=[metric("count(Model.*)", "n")])) == [(4,)]


# --------------------------------------------------------------------------- #
# Long names
# --------------------------------------------------------------------------- #
LONG = "the_kind_of_instrument_this_payment_was_settled_with_at_the_counter_x"


def long_named_shop() -> Documents:
    """The shop with ``Payment.<LONG>``, a second reading of the payment type."""
    documents = shop()

    def relationship(document: dict[str, Any]) -> None:
        component(document, "Payment")["relationships"].append(
            owned("Payment", rel(LONG, "PaymentType", multiplicity="ManyToOne")))

    def child(document: dict[str, Any]) -> None:
        concept_mapping(document, "Payment")["link_mappings"][0]["children"].append(
            {"relationship": LONG, "object_mapping": {"concept": "PaymentType", "expression": "PAYMENTS.type"}})

    documents.ontology = (SHOP, edited(documents.ontology[1], relationship))
    documents.mappings = [(name, edited(text, child)) for name, text in documents.mappings]
    return documents


def long_named_twin() -> Documents:
    model = dump({"version": "0.3.0.dev0", "name": "named", "datasets": [{"name": "Payment", "source": "payments", "fields": [
        {"name": "id", "expression": {"sql": "id"}}, {"name": LONG, "expression": {"sql": "type"}}]}]})
    twin = shop()
    return Documents(data_source="named", ontology=twin.ontology, model=("named", model), mappings=[],
                     tables=twin.tables, rows=twin.rows)


async def test_a_length_fitted_result_key(tmp_path: Path, backend: str) -> None:
    items = {"dimensions": [f"Payment.{LONG}"], "metrics": ["count(Payment.*)"]}
    async with documents_engine(long_named_twin(), backend, tmp_path / "named") as engine:
        expected = await run(engine, {"population": "Payment", **items}, data_source="named")
    async with documents_engine(long_named_shop(), backend, tmp_path / "shop") as engine:
        found = await run(engine, concept_query(ontology=SHOP, population="Payment", **items), data_source=SHOP_DS)
    assert found.columns == expected.columns
    assert table(found.data) == table(expected.data) == [("card", 2), ("cash", 1)]


async def test_a_between_filter(tmp_path: Path, backend: str) -> None:
    hand = {"population": "FLIGHT", "metrics": [HAND_N], "filter": ["FLIGHT.dep_delay BETWEEN 0 AND 1000"]}
    async with flights_engine(backend, tmp_path) as engine:
        written = await rows_of(engine, concept_query(metrics=[N], filter=["Flight.departure_delay BETWEEN 0 AND 1000"]))
        assert written == await rows_of(engine, hand)


async def test_a_concept_inside_agg_is_read_as_a_concept(tmp_path: Path, backend: str) -> None:
    async with flights_engine(backend, tmp_path) as engine:
        with concept_error("unknown_concept", "Nope"):
            await rows_of(engine, concept_query(metrics=[metric("AGG(Nope.x)", "a")]))


# --------------------------------------------------------------------------- #
# Two root-less concepts
# --------------------------------------------------------------------------- #
#: ``A`` and ``B``, unrelated, each identified by one number.
TWO = ontology_text(
    concept("Nr", "ValueType", extends=["Integer"]),
    concept("A", identify_by=["id"], relationships=[rel("id", "Nr", **ONE)]),
    concept("B", identify_by=["code"], relationships=[rel("code", "Nr", **ONE)]),
    name="Two")
TWO_ROWS = {"d": [(1,), (2,)], "e": [(1,), (2,)]}
TWO_ALIASED = concept_query(ontology="Two", dimensions=[dim("A.id", "a"), dim("B.code", "b")])


def _dataset(name: str, source: str, field: str, *, keyed: bool) -> dict[str, Any]:
    return {"name": name, "source": source, **({"primary_key": [field]} if keyed else {}),
            "fields": [{"name": field, "expression": {"sql": "id"}, "datatype": "Integer"}]}


def two(*, keyed: bool, b_from: str) -> Documents:
    """``A`` from ``D.id``, ``B`` from ``<b_from>.id``; ``keyed``: both datasets declare ``id`` their key."""
    model = dump({"version": "0.3.0.dev0", "name": "m", "datasets": [
        _dataset("D", "d", "id", keyed=keyed), _dataset("E", "e", "id", keyed=keyed)]})
    mapping = mapping_text(
        {"concept": "A", "object_mappings": [{"referent_mappings": [{"relationship": "id", "expression": "D.id"}]}]},
        {"concept": "B", "object_mappings": [{"referent_mappings": [{"relationship": "code",
                                                                      "expression": f"{b_from}.id"}]}]},
        name="mp", ontology="Two", semantic_model="m")
    return Documents(data_source="two", ontology=("Two", TWO), model=("m", model), mappings=[("mp", mapping)],
                     tables={"d": [("id", "INTEGER")], "e": [("id", "INTEGER")]}, rows=TWO_ROWS)


def two_twin() -> Documents:
    """Datasets ``A`` and ``B``, named like the concepts."""
    model = dump({"version": "0.3.0.dev0", "name": "m", "datasets": [
        _dataset("A", "d", "id", keyed=False), _dataset("B", "e", "code", keyed=False)]})
    return Documents(data_source="twin", ontology=("Two", TWO), model=("m", model), mappings=[],
                     tables={"d": [("id", "INTEGER")], "e": [("id", "INTEGER")]}, rows=TWO_ROWS)


async def test_two_concepts_read_from_one_keyed_field_stay_distinct(tmp_path: Path, backend: str) -> None:
    async with documents_engine(two(keyed=False, b_from="D"), backend, tmp_path / "staged") as engine:
        expected = table((await run(engine, TWO_ALIASED, data_source="two")).data)
    async with documents_engine(two(keyed=True, b_from="D"), backend, tmp_path / "direct") as engine:
        assert table((await run(engine, TWO_ALIASED, data_source="two")).data) == expected


@pytest.mark.parametrize(("keyed", "b_from"), [(False, "D"), (True, "E")])
async def test_a_second_root_less_concept_is_keyed_as_written(tmp_path: Path, backend: str, keyed: bool,
                                                              b_from: str) -> None:
    items: dict[str, Any] = {"dimensions": ["A.id", "B.code"]}
    async with documents_engine(two_twin(), backend, tmp_path / "twin") as engine:
        expected = (await run(engine, items, data_source="twin")).columns
    async with documents_engine(two(keyed=keyed, b_from=b_from), backend, tmp_path / "concepts") as engine:
        assert (await run(engine, concept_query(ontology="Two", **items), data_source="two")).columns == expected


# --------------------------------------------------------------------------- #
# Templated metrics and expression time dimensions
# --------------------------------------------------------------------------- #
TEMPLATED = {"population": "Flight", "metrics": ["sum(Flight.distance * {factor})"]}
SHIFTED = {"population": "Flight", "metrics": ["count(Flight.*)"], "time_dimensions": [
    {"field": "date_add(Flight.scheduled_departure, 1, 'day')", "granularity": "month"}]}


def flight_named_like_the_concept() -> Documents:
    """A dataset ``Flight`` over the flights table."""
    model = dump({"version": "0.3.0.dev0", "name": "named", "datasets": [{
        "name": "Flight", "source": "FLIGHTS", "fields": [
            {"name": c, "expression": {"sql": c}} for c in ("id", "distance", "scheduled_departure")]}]})
    return Documents(data_source="named", ontology=(FLIGHTS, example("flights.ontology.yaml")),
                     model=("named", model), mappings=[], tables={"FLIGHTS": FLIGHT_TABLES["FLIGHTS"]},
                     rows={"FLIGHTS": FLIGHT_ROWS["FLIGHTS"]})


async def test_a_templated_metric_is_keyed_as_in_the_twin(tmp_path: Path, backend: str) -> None:
    async with documents_engine(flight_named_like_the_concept(), backend, tmp_path / "named") as engine:
        expected = (await run(engine, TEMPLATED, data_source="named", variables={"factor": 2})).columns
    async with flights_engine(backend, tmp_path / "flights") as engine:
        found = await run(engine, concept_query(**TEMPLATED), variables={"factor": 2})
    assert found.columns == expected


async def test_a_templated_metric_key_does_not_hold_the_value(tmp_path: Path, backend: str) -> None:
    async with flights_engine(backend, tmp_path) as engine:
        doubled = await run(engine, concept_query(**TEMPLATED), variables={"factor": 2})
        tripled = await run(engine, concept_query(**TEMPLATED), variables={"factor": 3})
    assert doubled.columns == tripled.columns


async def test_an_expression_time_dimension_is_keyed_as_in_the_twin(tmp_path: Path, backend: str) -> None:
    async with documents_engine(flight_named_like_the_concept(), backend, tmp_path / "named") as engine:
        expected = (await run(engine, SHIFTED, data_source="named")).columns
    async with flights_engine(backend, tmp_path / "flights") as engine:
        found = await run(engine, concept_query(**SHIFTED))
    assert found.columns == expected
