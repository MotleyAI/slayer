"""The flights and SAP examples and small test ontologies over seeded SQLite and DuckDB tables, for concept queries.

Flights data: five ``AIRCRAFT`` rows name ``Boeing``; route R2 ends at ``ZZZ`` (no ``AIRPORT`` row); no flight departs
from BOS or SEA; BOS has no name; F2 and F4 are diverted, F3 is canceled; F3 has no delays and F2 no arrival delay;
route R4 and carrier UA have no flights.

Names new to this change are reached at call time, so a missing one fails the test that needs it.
"""

from __future__ import annotations

import contextlib
import importlib
import json
import re
from collections.abc import AsyncGenerator, Iterable
from pathlib import Path
from typing import Any

import duckdb
import pytest

from slayer.core.models import DatasourceConfig
from slayer.core.query import SetQuery, SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.storage.sqlite_conn import transaction
from slayer.storage.base import StorageBackend
from tests._dev2243_fixtures import make_storage
from tests._dev2474_fixtures import (
    FLIGHTS, FLIGHTS_DS, FLIGHTS_MAPPING, FLIGHTS_MODEL, SAP, SAP_DS, SAP_MAPPING, SAP_MODEL, component, concept,
    dump, edited, example, mapping_text, ontology_text, owned, rel,
)
from tests._dev2475_fixtures import _TABLES as FLIGHT_TABLES
from tests._dev2475_fixtures import flights_model
from tests._engine_helpers import owned_query_engine
from tests._ossie_gate import corpus_root

BACKENDS = ("sqlite", "duckdb")
#: Files vendored beside the managed corpus: the People example and upstream's formula-parser fixtures.
FORMULA_FIXTURES = Path(__file__).parent / "fixtures" / "ossie_formula"
PEOPLE_EXAMPLE = corpus_root() / "examples"
Tables = dict[str, list[tuple[str, str]]]
Rows = dict[str, list[tuple[Any, ...]]]


def _ts(day: str, hour: int) -> str:
    return f"{day} {hour:02d}:00:00"


def _flight(ident: str, *, route: str, carrier: str, tail: str, day: str, dep: float | None, arr: float | None,
            distance: float, diverted: bool = False, cancel: str | None = None) -> tuple[Any, ...]:
    """A ``FLIGHTS`` row in column order."""
    flown = cancel is None
    return (dep, 100.0 if flown else None, f"{carrier}{ident[1:]}", carrier, 120.0 if flown else None, _ts(day, 8),
            arr, not flown, cancel, distance, ident, _ts(day, 10), _ts(day, 10) if flown else None, day,
            _ts(day, 8) if flown else None, 120.0, tail, _ts(day, 8) if flown else None, route, diverted,
            _ts(day, 10) if flown else None)


FLIGHT_ROWS: Rows = {
    "RUNWAYS": [("ATL", 9000.0, None, "08L"), ("ATL", 9000.0, None, "26R")],
    "AIRCRAFT": [
        ("S1", "Peach", 160, "N1", "DL", "Boeing", "737", "2010", 80000),
        ("S2", "Plum", 160, "N2", "DL", "Boeing", "737", "2011", 80000),
        ("S3", "Pear", 180, "N3", "DL", "Boeing", "757", "2012", 99000),
        ("S4", "Fig", 180, "N4", "AA", "Boeing", "757", "2013", 99000),
        ("S5", "Lime", 300, "N5", "AA", "Boeing", "777", "2014", 150000),
        ("S6", "Eagle", 150, "N6", "AA", "Airbus", "A320", "2012", 78000),
        ("S7", "Hawk", 150, "N7", "AA", "Airbus", "A320", "2015", 78000),
    ],
    "AIRPORTS": [
        ("GA", "Atlanta", -84.4, None, "Georgia", "Atlanta", "Hartsfield", "ATL", 33.6),
        ("VA", "Washington", -77.0, None, "Virginia", "Arlington", "Reagan", "DCA", 38.9),
        ("MA", "Boston", -71.0, None, "Massachusetts", "Boston", None, "BOS", 42.4),
        ("WA", "Seattle", -122.3, None, "Washington", "Seattle", "SeaTac", "SEA", 47.4),
    ],
    "FLIGHTS": [
        _flight("F1", route="R1", carrier="DL", tail="N1", day="2026-01-05", dep=5.0, arr=3.0, distance=547.0),
        _flight("F2", route="R1", carrier="DL", tail="N2", day="2026-01-06", dep=15.0, arr=None, distance=560.0,
                diverted=True),
        _flight("F3", route="R2", carrier="AA", tail="N6", day="2026-01-07", dep=None, arr=None, distance=400.0,
                cancel="B"),
        _flight("F4", route="R2", carrier="AA", tail="N6", day="2026-02-02", dep=30.0, arr=20.0, distance=410.0,
                diverted=True),
        _flight("F5", route="R3", carrier="AA", tail="N7", day="2026-02-03", dep=40.0, arr=10.0, distance=399.0),
        _flight("F6", route="R1", carrier="AA", tail="N4", day="2026-02-04", dep=25.0, arr=7.0, distance=547.0),
    ],
    "CARRIERS": [("DL", "Delta"), ("AA", "American"), ("UA", "United")],
    "ROUTES": [("ATL", "DCA", 547.0, 3, "R1", "ATL -> DCA"), ("DCA", "ZZZ", 400.0, 2, "R2", "DCA -> ZZZ"),
               ("DCA", "BOS", 399.0, 2, "R3", "DCA -> BOS"), ("BOS", "ATL", 946.0, 4, "R4", "BOS -> ATL")],
}
#: Average departure delay by the departure airport of the flight's route, and by route; absent: no link.
AIRPORT_DEPARTURE_DELAY = {"ATL": 15.0, "DCA": 35.0}
AIRPORT_ARRIVAL_DELAY = {"DCA": 5.0, "BOS": 10.0}
ROUTE_DEPARTURE_DELAY = {"R1": 15.0, "R2": 30.0, "R3": 40.0}
ROUTE_ARRIVAL_DELAY = {"R1": 5.0, "R2": 20.0, "R3": 10.0}
ROUTE_FLIGHTS = {"R1": 3, "R2": 2, "R3": 1}
#: The key each flights dataset can declare.
FLIGHT_KEYS = {"FLIGHT": ["id"], "ROUTE": ["id"], "AIRPORT": ["code"], "CARRIER": ["code"], "AIRCRAFT": ["tail_nr"]}


def seed(backend: str, path: Path, *, tables: Tables, rows: Rows) -> Path:
    """Create ``tables`` holding ``rows`` in a SQLite or DuckDB file."""
    if backend != "duckdb":
        with transaction(str(path)) as connection:
            _filled(connection, tables=tables, rows=rows)
        return path
    connection = duckdb.connect(str(path))
    try:
        _filled(connection, tables=tables, rows=rows)
    finally:
        connection.close()
    return path


def _filled(connection: Any, *, tables: Tables, rows: Rows) -> None:
    for table, columns in tables.items():
        connection.execute(f"CREATE TABLE {table} ({', '.join(f'{c} {t}' for c, t in columns)})")
        marks = ", ".join("?" for _ in columns)
        for row in rows.get(table, []):
            connection.execute(f"INSERT INTO {table} VALUES ({marks})", list(row))


class Documents:
    """One datasource's ontology, semantic model and mappings, with the tables they read."""

    def __init__(self, *, data_source: str, ontology: tuple[str, str], model: tuple[str, str],
                 mappings: list[tuple[str, str]], tables: Tables, rows: Rows) -> None:
        self.data_source = data_source
        self.ontology = ontology
        self.model = model
        self.mappings = mappings
        self.tables = tables
        self.rows = rows


@contextlib.asynccontextmanager
async def documents_engine(documents: Documents, backend: str, base: Path, *, kind: str = "yaml",
                           **engine_kwargs: Any) -> AsyncGenerator[SlayerQueryEngine]:
    """An engine over ``documents`` seeded in ``backend``."""
    base.mkdir(parents=True, exist_ok=True)
    path = seed(backend, base / f"data.{'duckdb' if backend == 'duckdb' else 'db'}", tables=documents.tables,
                rows=documents.rows)
    storage = make_storage(kind, base)
    datasource = DatasourceConfig(name=documents.data_source, type=backend, database=str(path))
    async with owned_query_engine(storage=storage, datasources=[datasource], **engine_kwargs) as engine:
        await store(storage, documents)
        yield engine


async def store(storage: StorageBackend, documents: Documents) -> None:
    name, text = documents.ontology
    await storage.save_ontology_text(name=name, text=text)
    name, text = documents.model
    await storage.save_semantic_model_text(data_source=documents.data_source, name=name, text=text)
    for name, text in documents.mappings:
        await storage.save_ontology_mapping_text(data_source=documents.data_source, name=name, text=text)


def flights(*, ontology: str | None = None, model: str | None = None, mapping: str | None = None,
            keys: bool = False) -> Documents:
    """The vendored flights trio (``mapping=""``: no mapping; ``keys``: every dataset declares its key)."""
    primary_keys: dict[str, list[str]] = FLIGHT_KEYS if keys else {}
    model_text = model or flights_model(typed=True, relationships=None, **primary_keys)
    mapping_text_ = example("flights.mapping.yaml") if mapping is None else mapping
    return Documents(data_source=FLIGHTS_DS, ontology=(FLIGHTS, ontology or example("flights.ontology.yaml")),
                     model=(FLIGHTS_MODEL, model_text),
                     mappings=[(FLIGHTS_MAPPING, mapping_text_)] if mapping_text_ else [],
                     tables=FLIGHT_TABLES, rows=FLIGHT_ROWS)


def flights_engine(backend: str, base: Path, **options: Any) -> contextlib.AbstractAsyncContextManager[SlayerQueryEngine]:
    kind = options.pop("kind", "yaml")
    engine_kwargs = options.pop("engine_kwargs", {})
    return documents_engine(flights(**options), backend, base, kind=kind, **engine_kwargs)


def named_like_the_concepts() -> Documents:
    """Datasets ``Airport``, ``City`` and ``State`` over the airports table, related as the concepts are."""
    def dataset(name: str, *fields: tuple[str, str]) -> dict[str, Any]:
        return {"name": name, "source": "AIRPORTS", "fields": [{"name": n, "expression": {"sql": c}} for n, c in fields]}

    model = dump({"version": "0.3.0.dev0", "name": "named", "datasets": [
        dataset("Airport", ("code", "code"), ("name", "name"), ("latitude", "latitude"), ("city_nm", "city_nm"),
                ("state_code", "state_code")),
        dataset("City", ("name", "city_nm"), ("state_code", "state_code")),
        dataset("State", ("code", "state_code"), ("name", "state_nm"))],
        "relationships": [
            {"name": "city", "from": "Airport", "to": "City", "from_columns": ["city_nm", "state_code"],
             "to_columns": ["name", "state_code"]},
            {"name": "state", "from": "City", "to": "State", "from_columns": ["state_code"], "to_columns": ["code"]}]})
    return Documents(data_source="named", ontology=(FLIGHTS, example("flights.ontology.yaml")), model=("named", model),
                     mappings=[], tables={"AIRPORTS": FLIGHT_TABLES["AIRPORTS"]},
                     rows={"AIRPORTS": FLIGHT_ROWS["AIRPORTS"]})


def flights_with(concept_name: str, *relationships: dict[str, Any]) -> str:
    """The flights ontology with ``relationships`` added to ``concept_name``."""
    def change(document: dict[str, Any]) -> None:
        component(document, concept_name)["relationships"] += [owned(concept_name, r) for r in relationships]
    return edited(example("flights.ontology.yaml"), change)


#: ``Route.flights``: a count of anchor objects.
ROUTE_FLIGHTS_RULE = "Integer == COUNT[Flight WHERE Flight.route(Route) GROUP BY Route]"
#: ``Airport.is_delayed``: a unary rule over a derived relationship.
IS_DELAYED_RULE = "Airport.average_departure_delay > 15"


def derived(name: str, *roles: str | dict[str, Any], rules: list[str], **extra: Any) -> dict[str, Any]:
    return rel(name, *roles, derived_by=rules, **extra)


# --------------------------------------------------------------------------- #
# SAP business partners
# --------------------------------------------------------------------------- #
SAP_TABLES: Tables = {
    "business_partner": [("BP_NUMBER", "VARCHAR"), ("BP_CATEGORY", "VARCHAR"), ("BP_FULL_NAME", "VARCHAR"),
                         ("COUNTRY", "VARCHAR")],
    "customer": [("CUSTOMER", "VARCHAR"), ("BUSINESS_PARTNER", "VARCHAR")],
    "customer_sales_area": [("BUSINESS_PARTNER", "VARCHAR"), ("SALES_ORG", "VARCHAR"), ("DISTR_CHANNEL", "VARCHAR"),
                            ("DIVISION", "VARCHAR"), ("DELIVERY_BLOCK", "VARCHAR")],
}
#: P3 holds no customer role; customer C9 names a business partner that does not exist.
SAP_ROWS: Rows = {
    "business_partner": [("P1", "1", "Ada Lovelace", "GB"), ("P2", "2", "Acme Corp", "US"),
                         ("P3", "2", "Globex", "DE")],
    "customer": [("C1", "P1"), ("C2", "P2"), ("C9", "P9")],
    "customer_sales_area": [("P1", "1000", "10", "00", ""), ("P2", "1000", "10", "00", "01")],
}
SAP_CUSTOMER_NR = {"P1": "C1", "P2": "C2", "P3": None}


def sap() -> Documents:
    """The vendored SAP trio reading unqualified tables."""
    model = example("sap_business_partner.semantic_model.yaml")
    for schema in ("master_data.", "sales."):
        model = model.replace(schema, "")
    return Documents(data_source=SAP_DS, ontology=(SAP, example("sap_business_partner.ontology.yaml")),
                     model=(SAP_MODEL, model), mappings=[(SAP_MAPPING, example("sap_business_partner.mapping.yaml"))],
                     tables=SAP_TABLES, rows=SAP_ROWS)


# --------------------------------------------------------------------------- #
# People: row rules, unions, recursion and every reason
# --------------------------------------------------------------------------- #
PEOPLE, PEOPLE_DS, PEOPLE_MODEL, PEOPLE_MAPPING = "People", "people", "people_model", "people_mapping"
TAX_10 = "Person.files_single AND Person.earns <= 11925 AND TaxRate == 10.0"
TAX_12 = "Person.files_single AND Person.earns > 5000 AND TaxRate == 12.0"
TAX_10_AGAIN = "Person.earns <= 11925 AND TaxRate == 10.0"
ANNUAL_BY_VARIABLE = "monthly == Person.monthly_income AND annual_income == monthly * 12"
ANNUAL_BY_VALUE = "Person.monthly_income * 12"
#: ``ontology.md``'s recursive rules.
ANCESTOR_RULES = ["Person.parent_of(descendant)", "Person.ancestor_of.parent_of(descendant)"]

PEOPLE_TABLES: Tables = {
    "persons": [("nr", "INTEGER"), ("ssn", "VARCHAR"), ("earns", "DOUBLE"), ("monthly", "DOUBLE"),
                ("single", "BOOLEAN"), ("parent_nr", "INTEGER")],
}
#: 1: single, 4000; 2: single, 8000 (both tax rules fire); 3: joint, 9000; 4: single, 50000, no monthly income.
PEOPLE_ROWS: Rows = {
    "persons": [(1, "S1", 4000.0, 300.0, True, None), (2, "S2", 8000.0, 700.0, True, 1),
                (3, "S3", 9000.0, 800.0, False, 1), (4, "S4", 50000.0, None, True, 2)],
}


def people_ontology(*extra: dict[str, Any], taxed_at: list[str] | None = None,
                    annual_income: str = ANNUAL_BY_VARIABLE, taxed_multiplicity: str | None = "ManyToOne") -> str:
    """Persons with an income, a filing status and a parent; ``taxed_at`` and ``annual_income`` are derived."""
    functional = {"multiplicity": "ManyToOne"}
    taxed = derived("taxed_at", "TaxRate", rules=taxed_at or [TAX_10],
                    **({"multiplicity": taxed_multiplicity} if taxed_multiplicity else {}))
    return ontology_text(
        concept("PersonNr", "ValueType", extends=["Integer"]),
        concept("Ssn", "ValueType", extends=["String"]),
        concept("Money", "ValueType", extends=["Decimal"]),
        concept("TaxRate", "ValueType", extends=["Decimal"]),
        concept("Person", identify_by=["nr"], relationships=[
            rel("nr", "PersonNr", multiplicity="OneToOne"), rel("ssn", "Ssn", **functional),
            rel("earns", "Money", **functional), rel("monthly_income", "Money", **functional),
            rel("files_single"), rel("child_of", {"concept": "Person", "name": "parent"}, **functional),
            rel("parent_of", {"concept": "Person", "name": "child"}),
            taxed, derived("annual_income", {"concept": "Money", "name": "annual_income"}, rules=[annual_income],
                           **functional),
            *extra]),
        name=PEOPLE)


def people_model() -> str:
    types = {"INTEGER": "Integer", "VARCHAR": "String", "DOUBLE": "Float", "BOOLEAN": "Boolean"}
    return dump({"version": "0.3.0.dev0", "name": PEOPLE_MODEL, "datasets": [{
        "name": "PERSONS", "source": "persons", "primary_key": ["nr"],
        "fields": [{"name": c, "expression": {"sql": c}, "datatype": types[t]} for c, t in PEOPLE_TABLES["persons"]]}]})


def _person(expression: str = "PERSONS.nr") -> dict[str, Any]:
    return {"referent_mappings": [{"relationship": "nr", "expression": expression}]}


def people_mapping(*, without: tuple[str, ...] = ()) -> str:
    """``without``: relationships left unmapped."""
    def value(relationship: str, concept_name: str, expression: str) -> dict[str, Any]:
        return {"relationship": relationship, "object_mapping": {"concept": concept_name, "expression": expression}}

    def person(relationship: str, expression: str) -> dict[str, Any]:
        return {"relationship": relationship, "object_mapping": {"concept": "Person", **_person(expression)}}

    return mapping_text(
        {"concept": "Person", "object_mappings": [_person()], "link_mappings": [
            {"object_mapping": _person("PERSONS.nr WHERE ( PERSONS.single == TRUE )"), "relationship": "files_single"},
            {"object_mapping": _person("PERSONS.parent_nr"),
             "children": [person("parent_of", "PERSONS.nr")]},
            {"object_mapping": _person(), "children": [c for c in (
                value("ssn", "Ssn", "PERSONS.ssn"), value("earns", "Money", "PERSONS.earns"),
                value("monthly_income", "Money", "PERSONS.monthly"), person("child_of", "PERSONS.parent_nr"))
                if c["relationship"] not in without]}]},
        name=PEOPLE_MAPPING, ontology=PEOPLE, semantic_model=PEOPLE_MODEL)


def people(**ontology_options: Any) -> Documents:
    """The people trio; ``extra``: further relationships of ``Person``; ``without``: relationships left unmapped."""
    extra = ontology_options.pop("extra", ())
    without = ontology_options.pop("without", ())
    return Documents(data_source=PEOPLE_DS, ontology=(PEOPLE, people_ontology(*extra, **ontology_options)),
                     model=(PEOPLE_MODEL, people_model()),
                     mappings=[(PEOPLE_MAPPING, people_mapping(without=without))],
                     tables=PEOPLE_TABLES, rows=PEOPLE_ROWS)


def ancestors() -> dict[str, Any]:
    """``Person.ancestor_of``, derived recursively."""
    return derived("ancestor_of", {"concept": "Person", "name": "descendant"}, rules=ANCESTOR_RULES)


# --------------------------------------------------------------------------- #
# Shop: a derived subtype and a ternary relationship
# --------------------------------------------------------------------------- #
SHOP, SHOP_DS, SHOP_MODEL, SHOP_MAPPING = "Shop", "shop", "shop_model", "shop_mapping"
SHOP_TABLES: Tables = {
    "payments": [("id", "INTEGER"), ("type", "VARCHAR")],
    "sales": [("item_nr", "INTEGER"), ("store_nr", "INTEGER"), ("amount", "DOUBLE")],
    "stores": [("nr", "INTEGER")],
    "vouchers": [("code", "INTEGER"), ("series", "INTEGER")],
}
#: Two card payments of three; store 1 sold 30 (twice the same row), store 2 sold 5.
SHOP_ROWS: Rows = {
    "payments": [(1, "card"), (2, "cash"), (3, "card")],
    "sales": [(10, 1, 10.0), (11, 1, 20.0), (11, 1, 20.0), (10, 2, 5.0)],
    "stores": [(1,), (2,), (3,)],
    "vouchers": [(7, 1)],
}
SOLD_PER_STORE = {1: 30.0, 2: 5.0}


def shop_ontology(*, big_cards: bool = False, vouchers: bool = False) -> str:
    """``big_cards``: ``BigCard``, derived from the derived ``Card``; ``vouchers``: ``Voucher``, a ``Payment`` identified
    by two relationships."""
    one = {"multiplicity": "OneToOne"}
    big = [concept("BigCard", extends=["Card"], identify_by=["id"], derived_by=["Card.id > 1"])] if big_cards else []
    if vouchers:
        big.append(concept("Voucher", extends=["Payment"], identify_by=["code", "series"], relationships=[
            rel("code", "Nr", multiplicity="ManyToOne"), rel("series", "Nr", multiplicity="ManyToOne")]))
    return ontology_text(
        concept("Nr", "ValueType", extends=["Integer"]),
        concept("Amount", "ValueType", extends=["Decimal"]),
        concept("PaymentType", "ValueType", extends=["String"]),
        concept("Payment", identify_by=["id"], relationships=[rel("id", "Nr", **one),
                                                               rel("type", "PaymentType", multiplicity="ManyToOne")]),
        concept("Card", extends=["Payment"], identify_by=["id"], derived_by=["Payment.type == 'card'"]), *big,
        concept("Store", identify_by=["nr"], relationships=[rel("nr", "Nr", **one)]),
        concept("Item", identify_by=["nr"], relationships=[rel("nr", "Nr", **one),
                                                           rel("sold_in_for", "Store", "Amount")]),
        name=SHOP)


def shop_model() -> str:
    types = {"INTEGER": "Integer", "VARCHAR": "String", "DOUBLE": "Float"}
    return dump({"version": "0.3.0.dev0", "name": SHOP_MODEL, "datasets": [
        {"name": table.upper(), "source": table,
         "fields": [{"name": c, "expression": {"sql": c}, "datatype": types[t]} for c, t in columns]}
        for table, columns in SHOP_TABLES.items()]})


def _by(relationship: str, expression: str) -> dict[str, Any]:
    return {"referent_mappings": [{"relationship": relationship, "expression": expression}]}


def shop_mapping(*, store_role: str = "SALES.store_nr", vouchers: bool = False) -> str:
    """``store_role``: where the ternary's ``Store`` comes from; ``vouchers``: ``Voucher`` objects from ``VOUCHERS``."""
    sold = {"object_mapping": _by("nr", "SALES.item_nr"), "children": [
        {"object_mapping": {"concept": "Store", **_by("nr", store_role)}, "children": [
            {"relationship": "sold_in_for", "object_mapping": {"concept": "Amount", "expression": "SALES.amount"}}]}]}
    voucher = {"concept": "Voucher", "object_mappings": [{"referent_mappings": [
        {"relationship": "code", "expression": "VOUCHERS.code"},
        {"relationship": "series", "expression": "VOUCHERS.series"}]}]}
    return mapping_text(
        {"concept": "Payment", "object_mappings": [_by("id", "PAYMENTS.id")], "link_mappings": [
            {"object_mapping": _by("id", "PAYMENTS.id"), "children": [
                {"relationship": "type", "object_mapping": {"concept": "PaymentType",
                                                            "expression": "PAYMENTS.type"}}]}]},
        {"concept": "Store", "object_mappings": [_by("nr", "STORES.nr")]},
        {"concept": "Item", "object_mappings": [_by("nr", "SALES.item_nr")], "link_mappings": [sold]},
        *([voucher] if vouchers else []),
        name=SHOP_MAPPING, ontology=SHOP, semantic_model=SHOP_MODEL)


def shop(*, big_cards: bool = False, vouchers: bool = False, **mapping_options: Any) -> Documents:
    """The shop trio; ``vouchers`` gives ``Payment`` two sources identifying it differently."""
    mapping_options["vouchers"] = vouchers
    return Documents(data_source=SHOP_DS, ontology=(SHOP, shop_ontology(big_cards=big_cards, vouchers=vouchers)), model=(SHOP_MODEL, shop_model()),
                     mappings=[(SHOP_MAPPING, shop_mapping(**mapping_options))], tables=SHOP_TABLES, rows=SHOP_ROWS)


# --------------------------------------------------------------------------- #
# Running and reading
# --------------------------------------------------------------------------- #
def number(value: Any) -> Any:
    """``value`` with numbers as rounded floats and booleans as bools, so both databases compare equal."""
    if isinstance(value, bool) or value is None or isinstance(value, str):
        return value
    try:
        return round(float(value), 6)
    except (TypeError, ValueError):
        return str(value)


def table(rows: Iterable[dict[str, Any]], *keys: str) -> list[tuple[Any, ...]]:
    """``rows`` as sorted tuples of ``keys`` (every key, in order, when none is given)."""
    out = [tuple(number(row[k]) for k in (keys or tuple(row))) for row in rows]
    return sorted(out, key=lambda row: tuple((v is None, str(v)) for v in row))


async def run(engine: SlayerQueryEngine, query: Any, *, data_source: str | None = FLIGHTS_DS, **kwargs: Any) -> Any:
    return await engine.execute(query=query, data_source=data_source, **kwargs)


async def rows_of(engine: SlayerQueryEngine, query: Any, *keys: str, data_source: str = FLIGHTS_DS,
                  **kwargs: Any) -> list[tuple[Any, ...]]:
    return table((await run(engine, query, data_source=data_source, **kwargs)).data, *keys)


def concept_query(**clauses: Any) -> dict[str, Any]:
    """A concept query over ``Flights`` unless ``ontology`` says otherwise."""
    return {"ontology": clauses.pop("ontology", FLIGHTS), **clauses}


def dim(field: str, alias: str) -> dict[str, str]:
    return {"field": field, "alias": alias}


def metric(expression: str, alias: str) -> dict[str, str]:
    return {"metric": expression, "alias": alias}


def said(warning: Any) -> str:
    """Everything a save warning or a finding says."""
    if hasattr(warning, "model_dump_json"):
        human = warning.human_message() if hasattr(warning, "human_message") else ""
        return f"{human} {warning.model_dump_json()}"
    return json.dumps(warning, default=str) if isinstance(warning, (dict, list)) else str(warning)


def not_evaluated(notes: Iterable[Any], *naming: str) -> list[Any]:
    """The ``not_evaluated`` entries among save warnings or findings whose text holds every ``naming``."""
    return [n for n in notes if "not_evaluated" in said(n) and all(s in said(n) for s in naming)]


async def offline_engine_store(documents: Documents, base: Path, *, kind: str = "yaml") -> StorageBackend:
    """A store holding ``documents`` over a database that does not exist."""
    base.mkdir(parents=True, exist_ok=True)
    storage = make_storage(kind, base)
    await storage.save_datasource(DatasourceConfig(name=documents.data_source, type="duckdb",
                                                   database=str(base / "absent" / "none.duckdb")))
    await store(storage, documents)
    return storage


async def seeded_store(documents: Documents, base: Path) -> StorageBackend:
    """A store holding ``documents`` over a seeded DuckDB file."""
    base.mkdir(parents=True, exist_ok=True)
    path = seed("duckdb", base / "data.duckdb", tables=documents.tables, rows=documents.rows)
    storage = make_storage("yaml", base)
    await storage.save_datasource(DatasourceConfig(name=documents.data_source, type="duckdb", database=str(path)))
    await store(storage, documents)
    return storage


def errors() -> Any:
    return importlib.import_module("slayer.core.errors")


@contextlib.contextmanager
def concept_error(reason: str, *naming: str, absent: tuple[str, ...] = ()) -> Any:
    """Expect a ``ConceptQueryError`` of ``reason`` whose text holds every ``naming`` and none of ``absent``."""
    with pytest.raises(errors().ConceptQueryError) as info:
        yield info
    text = str(info.value)
    assert str(getattr(info.value, "reason", None)) == reason or getattr(info.value.reason, "value", None) == reason, text
    assert all(n in text for n in naming), text
    assert not any(a in text for a in absent), text


def rules_module() -> Any:
    """The ontology node's rule reading (``slayer.ontology.rules``)."""
    return importlib.import_module("slayer.ontology.rules")


def rewritten(entries: list[dict[str, Any]], use: Any) -> list[Any]:
    rewrite = importlib.import_module("slayer.ontology.rewrite")
    parsed = [SetQuery.model_validate(e) if "operation" in e else SlayerQuery.model_validate(e) for e in entries]
    return list(rewrite.rewrite_concept_queries(parsed, use=use))


def read_names(entry: Any) -> set[str]:
    """The datasets and stages ``entry`` names: its population, inputs, extension ends and reference heads."""
    if isinstance(entry, SetQuery):
        return set(entry.inputs)
    dumped = entry.model_dump(mode="json", exclude_none=True)
    names = {dumped["population"]} if isinstance(dumped.get("population"), str) else set()
    for extension in dumped.get("extensions") or []:
        names |= {extension["dataset"], *(r["to"] for r in extension.get("relationships") or [])}
    texts = [d["field"] if isinstance(d, dict) else d for d in dumped.get("dimensions") or []]
    texts += [m["metric"] if isinstance(m, dict) else m for m in dumped.get("metrics") or []]
    for text in texts:
        names |= {head for head in re.findall(r"(?<![\w.\"'])([A-Za-z_]\w*)\.", re.sub(r"'[^']*'", "''", text))}
    return names


def link(to: str, from_columns: list[str], to_columns: list[str], **extra: Any) -> dict[str, Any]:
    """A query-local relationship."""
    return {"to": to, "from_columns": from_columns, "to_columns": to_columns, **extra}


def extended(dataset: str, *relationships: dict[str, Any]) -> dict[str, Any]:
    return {"dataset": dataset, "relationships": list(relationships)}


#: ``FLIGHT → ROUTE``, ``ROUTE → AIRPORT`` (departure, destination), ``FLIGHT → CARRIER``, as declared to-one links.
FLIGHT_ROUTE = link("ROUTE", ["route_id"], ["id"], cardinality="many_to_one")
ROUTE_DEPARTURE = link("AIRPORT", ["orig_airport_code"], ["code"], cardinality="many_to_one", name="departure")
ROUTE_DESTINATION = link("AIRPORT", ["dest_airport_code"], ["code"], cardinality="many_to_one", name="destination")
FLIGHT_CARRIER = link("CARRIER", ["carrier_code"], ["code"], cardinality="many_to_one")
