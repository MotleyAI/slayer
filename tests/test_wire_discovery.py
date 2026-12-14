"""Spec: facade/discovery, and lang/discovery › DESCRIBE over the wire — the relation catalog as standard metadata
on the Postgres wire and Flight SQL."""

from __future__ import annotations

import asyncio
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pyarrow as pa
import pytest
import yaml

from slayer.async_utils import run_sync
from slayer.core.enums import DataType, RelationshipCardinality
from slayer.core.models import DatasetField, DatasetMetric, DatasetRelationship, SlayerDataset
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.flight import _flight_sql_pb2 as fsql_pb
from slayer.facade.pg_relations import PG14_COLUMNS
from slayer.pg_facade import protocol as proto
from slayer.pg_facade.types import pg_type_oid
from slayer.storage.access_filtered import AccessFilteredStorage
from tests._dev2172_fixtures import FacadeStore, Servers, serve
from tests._dev2243_fixtures import dataset, document_text, field, metric, store_document
from tests._ossie_case_scripts import QUERY
from tests._ossie_gate_fixtures import QUERY_DS, QUERY_MODELS, Table
from tests._wire_fixtures import (
    EMP_FIELDS,
    EMP_MEASURES,
    MODEL,
    OSSIE_L2,
    REMARKS_KEY,
    SCOTT_TABLES,
    SLAYER,
    TYPE_NAME_KEY,
    _catalog,
    field_metadata,
    flight_rows,
    flight_run,
    flight_schema,
    flight_schemas,
    flight_tables,
    pg_error,
    pg_run,
    scott_store,
)
from tests.facade._served_catalog import add_datasets

SCOTT = yaml.safe_load((QUERY / QUERY_MODELS["scott"]).read_text(encoding="utf-8"))
EMP = next(d for d in SCOTT["datasets"] if d["name"] == "emp")
#: An Ossie datatype → the type name ``information_schema`` gives it.
UDT = {"Integer": "int8", "String": "text", "Decimal": "float8", "Float": "float8", "Date": "date"}
SYSTEM_SCHEMAS = {"pg_catalog", "information_schema"}

WAREHOUSE = "warehouse"
TRIPS = "trips"
HR = "hr"


def _plain(name: str, data_source: str, *fields: DatasetField, **extra: Any) -> SlayerDataset:
    return SlayerDataset(name=name, data_source=data_source, sql_table=name,
                         fields=list(fields) or [DatasetField(name="id", datatype=DataType.INTEGER)], **extra)


def _text(name: str, **extra: Any) -> DatasetField:
    return DatasetField(name=name, datatype=DataType.STRING, **extra)


#: Two standalone datasets; the datasource's earlier schema name is ``legacy``.
WAREHOUSE_DATASETS = [_plain("bins", WAREHOUSE), _plain("pallets", WAREHOUSE)]

LEGS = _plain(
    "legs", TRIPS, _text("origin", description="Departure airport", label="From"), _text("dest"), _text("carrier"),
    _text("flight_no"),
    description="Flown legs",
    metrics=[DatasetMetric(name="leg_count", expression="count(*)", datatype=DataType.INTEGER, label="Legs",
                           description="Number of legs")],
    relationships=[
        DatasetRelationship(name="leg_origin", to="airports", from_columns=["origin"], to_columns=["code"]),
        DatasetRelationship(name="leg_dest", to="airports", from_columns=["dest"], to_columns=["code"],
                            cardinality=RelationshipCardinality.ONE_TO_ONE),
        DatasetRelationship(name="leg_schedule", to="schedules", from_columns=["flight_no", "carrier"],
                            to_columns=["number", "airline"], cardinality=RelationshipCardinality.ONE_TO_MANY),
    ])
TRIPS_DATASETS = [LEGS, _plain("airports", TRIPS, _text("code")),
                  _plain("schedules", TRIPS, _text("airline"), _text("number"))]

#: A second model holding a dataset named like scott's.
HR_MODEL = document_text(name="hr_model", datasets=[
    dataset("emp", primary_key=["id"], fields=[field("id", datatype="Integer"), field("grade")])])
#: A model with a model-scoped metric.
ORDERS = Table(name="orders", columns=(("id", "INT"), ("quantity", "INT")), rows=((1, 2), (2, 3)))
ORDERS_MODEL = document_text(name="a1_model", datasets=[dataset(
    "orders", primary_key=["id"], fields=[field("id", datatype="Integer"), field("quantity", datatype="Integer")],
    metrics=[metric("total_quantity", "SUM(quantity)")])],
    metrics=[metric("total_twice", "AGG(orders.total_quantity) * 2")])

AUDIT = Table(name="audit", columns=(("id", "INT"),), rows=((1,), (2,), (3,)))
LEDGER = Table(name="ledger", columns=(("id", "INT"),), rows=((1,),))
STAFF = Table(name="staff", columns=(("id", "INT"), ("ssn", "TEXT")), rows=((1, "111"), (2, "222")))
#: Standalone datasets of scott's datasource: hidden, query-backed, and one only ``finance`` may see.
QUERY_EXTRAS = [
    _plain("audit", QUERY_DS, hidden=True),
    _plain("ledger", QUERY_DS, access_tags=["finance"]),
    _plain("staff", QUERY_DS, DatasetField(name="id", datatype=DataType.INTEGER), _text("ssn", hidden=True)),
    SlayerDataset.model_validate({
        "name": "job_totals", "data_source": QUERY_DS,
        "source_queries": [{"population": "emp", "dimensions": ["emp.job"],
                            "metrics": [{"metric": "sum(emp.sal)", "alias": "total"}]}]}),
    SlayerDataset.model_validate({
        "name": "job_notes", "data_source": QUERY_DS,
        "source_queries": [{"population": "emp", "dimensions": ["emp.job"],
                            "metrics": [{"metric": "sum(emp.sal)", "alias": "total"}]}],
        "fields": [{"name": "job", "description": "The job title"}, {"name": "total", "hidden": True}]}),
]


def _extras_store(base: Path) -> FacadeStore:
    store = scott_store(base, tables=[ORDERS, AUDIT, LEDGER, STAFF], documents=[ORDERS_MODEL], datasets=QUERY_EXTRAS)

    async def add() -> None:
        (hr, *_) = await add_datasets(store.storage, base, {HR: [], TRIPS: TRIPS_DATASETS})
        await store_document(store.storage, HR_MODEL, data_source=hr.name)

    asyncio.run(add())
    return store


@pytest.fixture(scope="module")
def store(tmp_path_factory: pytest.TempPathFactory) -> FacadeStore:
    """The scott model, and a datasource ``warehouse`` with two standalone datasets."""
    base = tmp_path_factory.mktemp("discovery")
    built = scott_store(base)
    asyncio.run(add_datasets(built.storage, base, {WAREHOUSE: WAREHOUSE_DATASETS},
                             fields={WAREHOUSE: {"postgres_schema": "legacy"}}))
    return built


@pytest.fixture(scope="module")
def servers(store: FacadeStore) -> Iterator[Servers]:
    with serve(store) as running:
        yield running


@pytest.fixture(scope="module")
def extras_store(tmp_path_factory: pytest.TempPathFactory) -> FacadeStore:
    return _extras_store(tmp_path_factory.mktemp("discovery_extras"))


@pytest.fixture(scope="module")
def extras(extras_store: FacadeStore) -> Iterator[Servers]:
    """Scott plus hidden, query-backed and tagged datasets, two further models and ``trips``."""
    with serve(extras_store) as running:
        yield running


# --------------------------------------------------------------------------- #
# Reading the catalog
# --------------------------------------------------------------------------- #
def _rows(servers: Servers, sql: str) -> list[dict[str, Any]]:
    result = pg_run(servers.pg_port, sql)
    return [dict(zip(result.columns, row)) for row in result.rows]


def _is_schemas(servers: Servers) -> set[str]:
    return {r["schema_name"] for r in _rows(servers, "SELECT schema_name FROM information_schema.schemata")}


def _is_tables(servers: Servers) -> set[tuple[str, str]]:
    return {(r["table_schema"], r["table_name"])
            for r in _rows(servers, "SELECT table_schema, table_name FROM information_schema.tables")}


def _pg_schemas(servers: Servers) -> set[str]:
    return {r["nspname"] for r in _rows(servers, "SELECT nspname FROM pg_catalog.pg_namespace")} - SYSTEM_SCHEMAS


def _pg_tables(servers: Servers) -> set[tuple[str, str]]:
    return {(r["nspname"], r["relname"]) for r in _rows(
        servers, "SELECT n.nspname, c.relname FROM pg_catalog.pg_class c "
                 "JOIN pg_catalog.pg_namespace n ON c.relnamespace = n.oid WHERE c.relkind <> 'i'")}


def _columns(servers: Servers, schema: str, table: str) -> list[dict[str, Any]]:
    return _rows(servers, "SELECT column_name, data_type, udt_name, column_kind, description, label "
                          f"FROM information_schema.columns WHERE table_schema = '{schema}' "
                          f"AND table_name = '{table}' ORDER BY ordinal_position")


def _attributes(servers: Servers, schema: str, table: str) -> list[dict[str, Any]]:
    """``pg_attribute`` ⋈ ``pg_type`` of one relation, in column order."""
    return _rows(servers, "SELECT a.attname, a.attnum, a.atttypid, t.typname FROM pg_catalog.pg_attribute a "
                          "JOIN pg_catalog.pg_class c ON a.attrelid = c.oid "
                          "JOIN pg_catalog.pg_namespace n ON c.relnamespace = n.oid "
                          "JOIN pg_catalog.pg_type t ON a.atttypid = t.oid "
                          f"WHERE n.nspname = '{schema}' AND c.relname = '{table}' AND a.attnum > 0 "
                          "ORDER BY a.attnum")


def _constraints(servers: Servers, where: str = "constraint_type = 'RELATIONSHIP'") -> list[dict[str, Any]]:
    return _rows(servers, "SELECT table_schema, table_name, constraint_name, constraint_type, target_table_schema, "
                          "target_table_name, target_columns, relationship_cardinality "
                          f"FROM information_schema.table_constraints WHERE {where}")


def _key_columns(servers: Servers, constraint: str) -> list[tuple[str, str, str]]:
    rows = _rows(servers, "SELECT table_schema, table_name, column_name FROM information_schema.key_column_usage "
                          f"WHERE constraint_name = '{constraint}' ORDER BY ordinal_position")
    return [(r["table_schema"], r["table_name"], r["column_name"]) for r in rows]


def _listed_everywhere(servers: Servers) -> set[tuple[str, str]]:
    """Every (schema, table) any catalog answer lists."""
    return _is_tables(servers) | _pg_tables(servers) | set(flight_tables(servers.flight_port))


# --------------------------------------------------------------------------- #
# The wire catalog is the relation catalog
# --------------------------------------------------------------------------- #
class TestTheWireCatalogIsTheRelationCatalog:
    @pytest.mark.parametrize("door", ["pg", "flight"])
    def test_a_hidden_dataset_is_unlisted_and_queryable(self, extras: Servers, door: str) -> None:
        assert "audit" not in {table for _, table in _listed_everywhere(extras)}
        assert (QUERY_DS, "job_totals") in _listed_everywhere(extras), "the hidden dataset's schema is served"
        sql = f"SELECT COUNT(*) AS n FROM {QUERY_DS}.audit"
        rows = (pg_run(extras.pg_port, sql).rows if door == "pg" else flight_rows(flight_run(extras.flight_port, sql)))
        assert rows == [(len(AUDIT.rows),)]

    def test_a_hidden_field_is_listed_by_no_catalog_answer(self, extras: Servers) -> None:
        assert [c["column_name"] for c in _columns(extras, QUERY_DS, "staff")] == ["id"]
        assert [a["attname"] for a in _attributes(extras, QUERY_DS, "staff")] == ["id"]
        assert flight_tables(extras.flight_port)[(QUERY_DS, "staff")].names == ["id"]

    @pytest.mark.parametrize("door", ["pg", "flight"])
    def test_a_hidden_field_is_not_described_and_stays_selectable(self, extras: Servers, door: str) -> None:
        def rows(sql: str) -> list[tuple[Any, ...]]:
            return pg_run(extras.pg_port, sql).rows if door == "pg" else flight_rows(flight_run(extras.flight_port, sql))

        assert [name for name, *_ in rows(f"DESCRIBE {QUERY_DS}.staff")] == ["id"]
        assert rows(f"SELECT ssn FROM {QUERY_DS}.staff ORDER BY ssn") == [(ssn,) for _, ssn in STAFF.rows]

    def test_a_query_backed_dataset_lists_its_final_stage(self, extras: Servers) -> None:
        columns = _columns(extras, QUERY_DS, "job_totals")
        assert [(c["column_name"], c["column_kind"]) for c in columns] == [("job", "FIELD"), ("total", "FIELD")]
        assert [c["udt_name"] for c in columns] == ["text", UDT["Decimal"]]
        assert [a["attname"] for a in _attributes(extras, QUERY_DS, "job_totals")] == ["job", "total"]
        assert flight_tables(extras.flight_port)[(QUERY_DS, "job_totals")].names == ["job", "total"]

    def test_a_query_backed_datasets_columns_keep_what_their_stored_fields_say(self, extras: Servers) -> None:
        columns = _columns(extras, QUERY_DS, "job_notes")
        assert [(c["column_name"], c["udt_name"], c["description"]) for c in columns] == [
            ("job", "text", "The job title")]

    def test_a_withheld_dataset_appears_in_no_answer(self, extras_store: FacadeStore, extras: Servers) -> None:
        assert (QUERY_DS, "ledger") in _listed_everywhere(extras), "the unrestricted caller sees it"
        view = AccessFilteredStorage(extras_store.storage, tags=frozenset(), bypass=False)
        with serve(FacadeStore.model_construct(storage=view, datasource=extras_store.datasource)) as restricted:
            listed = _listed_everywhere(restricted)
            assert (MODEL, "emp") in listed
            assert "ledger" not in {table for _, table in listed}
            assert not _columns(restricted, QUERY_DS, "ledger")


# --------------------------------------------------------------------------- #
# One schema per model
# --------------------------------------------------------------------------- #
class TestOneSchemaPerModel:
    def test_schemas_are_models(self, servers: Servers) -> None:
        assert _is_schemas(servers) - SYSTEM_SCHEMAS == {MODEL, WAREHOUSE}
        tables = _is_tables(servers)
        assert {t for s, t in tables if s == MODEL} == set(SCOTT_TABLES)
        assert {t for s, t in tables if s == WAREHOUSE} == {"bins", "pallets"}

    def test_no_schema_for_a_name_that_only_resolves_for_compatibility(self, servers: Servers) -> None:
        advertised = _is_schemas(servers) | _pg_schemas(servers) | set(flight_schemas(servers.flight_port))
        assert MODEL in advertised
        assert not advertised & {"public", "legacy", QUERY_DS}

    @pytest.mark.parametrize("fixture", ["servers", "extras"])
    def test_the_doors_agree(self, request: pytest.FixtureRequest, fixture: str) -> None:
        running: Servers = request.getfixturevalue(fixture)
        schemas = _is_schemas(running) - SYSTEM_SCHEMAS
        assert MODEL in schemas
        assert _pg_schemas(running) == schemas
        assert set(flight_schemas(running.flight_port)) - SYSTEM_SCHEMAS == schemas
        tables = {(s, t) for s, t in _is_tables(running) if s not in SYSTEM_SCHEMAS}
        assert (MODEL, "emp") in tables
        assert {(s, t) for s, t in _pg_tables(running) if s not in SYSTEM_SCHEMAS} == tables
        assert set(flight_tables(running.flight_port)) == tables

    def test_two_models_each_list_a_dataset_of_one_name(self, extras: Servers) -> None:
        listed = _listed_everywhere(extras)
        assert {(MODEL, "emp"), ("hr_model", "emp")} <= listed
        assert [c["column_name"] for c in _columns(extras, "hr_model", "emp")] == ["id", "grade"]
        assert [c["column_name"] for c in _columns(extras, MODEL, "emp")][:len(EMP_FIELDS)] == list(EMP_FIELDS)

    def test_every_model_and_datasource_of_the_store_is_a_schema(self, extras: Servers) -> None:
        assert _is_schemas(extras) - SYSTEM_SCHEMAS == {MODEL, "a1_model", "hr_model", QUERY_DS, TRIPS}


# --------------------------------------------------------------------------- #
# Measures are columns marked as measures
# --------------------------------------------------------------------------- #
class TestMeasuresAreMarkedColumns:
    def test_information_schema_columns(self, servers: Servers) -> None:
        columns = _columns(servers, MODEL, "emp")
        assert [c["column_name"] for c in columns] == [f["name"] for f in EMP["fields"]] + [
            m["name"] for m in EMP["metrics"]]
        assert [c["column_name"] for c in columns] == [*EMP_FIELDS, *EMP_MEASURES]
        fields, measures = columns[:len(EMP_FIELDS)], columns[len(EMP_FIELDS):]
        assert {c["column_kind"] for c in fields} == {"FIELD"}
        assert {c["column_kind"] for c in measures} == {"MEASURE"}
        assert [(c["data_type"], c["udt_name"]) for c in fields] == [
            (UDT[f["datatype"]], UDT[f["datatype"]]) for f in EMP["fields"]]
        assert [(c["data_type"], c["udt_name"]) for c in measures] == [
            (f"{UDT[m['datatype']]} MEASURE", UDT[m["datatype"]]) for m in EMP["metrics"]]
        emp_count = next(c for c in columns if c["column_name"] == "emp_count")
        assert (emp_count["data_type"], emp_count["udt_name"]) == ("int8 MEASURE", "int8")

    def test_every_scott_relation_lists_its_fields_then_its_measures(self, servers: Servers) -> None:
        for model_dataset in SCOTT["datasets"]:
            columns = _columns(servers, MODEL, model_dataset["name"])
            assert [(c["column_name"], c["column_kind"]) for c in columns] == [
                *((f["name"], "FIELD") for f in model_dataset["fields"]),
                *((m["name"], "MEASURE") for m in model_dataset["metrics"])], model_dataset["name"]

    def test_pg_attribute_and_pg_type_give_a_measure_its_base_type(self, servers: Servers) -> None:
        attributes = _attributes(servers, MODEL, "emp")
        assert [a["attname"] for a in attributes] == [*EMP_FIELDS, *EMP_MEASURES]
        assert [a["attnum"] for a in attributes] == list(range(1, len(attributes) + 1))
        by_name = {a["attname"]: a for a in attributes}
        assert (by_name["emp_count"]["atttypid"], by_name["emp_count"]["typname"]) == (proto.OID_INT8, "int8")
        assert (by_name["sum_sal"]["atttypid"], by_name["sum_sal"]["typname"]) == (proto.OID_FLOAT8, "float8")
        assert not {r["typname"] for r in _rows(servers, "SELECT typname FROM pg_catalog.pg_type")
                    if "MEASURE" in r["typname"].upper()}

    def test_a_row_description_gives_a_measure_its_base_type(self, servers: Servers) -> None:
        result = pg_run(servers.pg_port, f"SELECT deptno, AGG(emp_count) AS n FROM {MODEL}.emp GROUP BY deptno")
        assert result.columns == ["deptno", "n"]
        assert result.type_codes == [proto.OID_INT8, proto.OID_INT8]

    @pytest.mark.parametrize("conformance", [SLAYER, OSSIE_L2])
    def test_a_client_that_ignores_the_marker(self, servers: Servers, conformance: str) -> None:
        sql = f"SELECT deptno, AGG(emp_count) AS n FROM {MODEL}.emp GROUP BY deptno"
        want = [(10, 3), (20, 5), (30, 6)]
        over_pg = pg_run(servers.pg_port, sql, conformance=conformance)
        assert sorted(over_pg.rows) == want
        assert all(type(n) is int for _, n in over_pg.rows)
        over_flight = flight_run(servers.flight_port, sql, conformance=conformance)
        assert over_flight.schema.field("n").type == pa.int64()
        assert sorted(flight_rows(over_flight)) == want

    def test_flight_field_metadata_in_a_table_schema(self, servers: Servers) -> None:
        emp = flight_tables(servers.flight_port)[(MODEL, "emp")]
        assert emp.names == [*EMP_FIELDS, *EMP_MEASURES]
        deptno, emp_count = emp.field("deptno"), emp.field("emp_count")
        assert deptno.type == emp_count.type == pa.int64()
        field_name = field_metadata(deptno, TYPE_NAME_KEY)
        assert field_name is not None
        assert field_metadata(emp_count, TYPE_NAME_KEY) == f"{field_name} MEASURE"
        assert not [f.name for f in emp if f.name in EMP_FIELDS
                    and (field_metadata(f, TYPE_NAME_KEY) or "").endswith("MEASURE")]
        assert [f.name for f in emp if (field_metadata(f, TYPE_NAME_KEY) or "").endswith(" MEASURE")] == list(
            EMP_MEASURES)

    def test_flight_field_metadata_in_a_statement_schema(self, servers: Servers) -> None:
        schema = flight_schema(servers.flight_port,
                               f"SELECT deptno, AGG(emp_count) AS n FROM {MODEL}.emp GROUP BY deptno")
        assert schema.names == ["deptno", "n"]
        field_name = field_metadata(schema.field("deptno"), TYPE_NAME_KEY)
        assert field_name is not None
        assert schema.field("n").type == pa.int64()
        assert field_metadata(schema.field("n"), TYPE_NAME_KEY) == f"{field_name} MEASURE"

    def test_a_model_scoped_metric_is_no_column(self, extras: Servers) -> None:
        assert [c["column_name"] for c in _columns(extras, "a1_model", "orders")] == ["id", "quantity", "total_quantity"]
        assert flight_tables(extras.flight_port)[("a1_model", "orders")].names == ["id", "quantity", "total_quantity"]
        everywhere = {r["column_name"] for r in _rows(extras, "SELECT column_name FROM information_schema.columns")}
        everywhere |= {r["attname"] for r in _rows(extras, "SELECT attname FROM pg_catalog.pg_attribute")}
        assert "total_quantity" in everywhere
        assert "total_twice" not in everywhere


# --------------------------------------------------------------------------- #
# Relationships are RELATIONSHIP constraints
# --------------------------------------------------------------------------- #
def _constraint(table_schema: str, table: str, name: str, target: str, columns: str,
                cardinality: str = "MANY_TO_ONE") -> dict[str, Any]:
    return {"table_schema": table_schema, "table_name": table, "constraint_name": name,
            "constraint_type": "RELATIONSHIP", "target_table_schema": table_schema, "target_table_name": target,
            "target_columns": columns, "relationship_cardinality": cardinality}


class TestRelationshipsAreConstraints:
    def test_a_relationship_is_listed_on_its_source(self, servers: Servers) -> None:
        listed = _constraints(servers)
        assert _constraint(MODEL, "emp", "emp_to_dept", "dept", "deptno") in listed
        assert [(r["table_name"], r["constraint_name"]) for r in listed if r["table_name"] == "dept"] == []
        assert sorted((r["table_name"], r["constraint_name"]) for r in listed if r["table_schema"] == MODEL) == sorted(
            (r["from"], r["name"]) for r in SCOTT["relationships"])

    def test_every_scott_relationship_carries_its_target_and_columns(self, servers: Servers) -> None:
        listed = [r for r in _constraints(servers) if r["table_schema"] == MODEL]
        want = [_constraint(MODEL, r["from"], r["name"], r["to"], ",".join(r["to_columns"]))
                for r in SCOTT["relationships"]]
        assert sorted(listed, key=lambda r: r["constraint_name"]) == sorted(want, key=lambda r: r["constraint_name"])

    def test_key_column_usage_holds_the_source_columns(self, servers: Servers) -> None:
        for relationship in SCOTT["relationships"]:
            assert _key_columns(servers, relationship["name"]) == [
                (MODEL, relationship["from"], column) for column in relationship["from_columns"]]

    def test_a_relationship_to_a_declared_key_is_also_a_foreign_key(self, servers: Servers) -> None:
        assert _constraints(servers), "relationships are listed"
        keyed = {"emp_to_dept_fkey", "emp_to_manager_fkey", "pet_to_owner_fkey"}
        assert {r["constraint_name"] for r in _constraints(servers, "constraint_type = 'FOREIGN KEY'")
                if r["table_schema"] == MODEL} == keyed
        assert {r["conname"] for r in _rows(servers, "SELECT conname FROM pg_catalog.pg_constraint WHERE contype = 'f'")
                } == keyed
        assert "bonus_to_emp_fkey" not in {r["conname"] for r in _rows(servers, "SELECT conname FROM pg_catalog.pg_constraint")}

    def test_a_self_relationship_and_two_to_one_target(self, extras: Servers) -> None:
        listed = _constraints(extras)
        assert _constraint(MODEL, "emp", "emp_to_manager", "emp", "empno") in listed
        assert _constraint(MODEL, "emp", "emp_to_dept", "dept", "deptno") in listed
        assert _constraint(TRIPS, "legs", "leg_origin", "airports", "code") in listed
        assert _constraint(TRIPS, "legs", "leg_dest", "airports", "code", "ONE_TO_ONE") in listed
        assert sorted(r["constraint_name"] for r in listed if r["table_schema"] == TRIPS) == [
            "leg_dest", "leg_origin", "leg_schedule"]

    def test_joined_column_pairs_keep_their_order(self, extras: Servers) -> None:
        assert _constraint(TRIPS, "legs", "leg_schedule", "schedules", "number,airline", "ONE_TO_MANY") in _constraints(
            extras)
        assert _key_columns(extras, "leg_schedule") == [(TRIPS, "legs", "flight_no"), (TRIPS, "legs", "carrier")]

    def test_no_stored_cardinality_reads_many_to_one(self, extras: Servers) -> None:
        by_name = {r["constraint_name"]: r["relationship_cardinality"] for r in _constraints(extras)}
        assert by_name["leg_origin"] == "MANY_TO_ONE"
        assert by_name["emp_to_dept"] == "MANY_TO_ONE"


# --------------------------------------------------------------------------- #
# Primary and foreign keys are listed where the model declares a key
# --------------------------------------------------------------------------- #
KEYS = "keys"


def _int(name: str, **extra: Any) -> DatasetField:
    return DatasetField(name=name, datatype=DataType.INTEGER, **extra)


def _rel(name: str, to: str, pairs: list[tuple[str, str]],
         cardinality: RelationshipCardinality | None = None) -> DatasetRelationship:
    return DatasetRelationship(name=name, to=to, from_columns=[a for a, _ in pairs], to_columns=[b for _, b in pairs],
                               cardinality=cardinality)


#: ``a`` → ``b`` in each cardinality; ``shipments`` → a composite key, a partial key, no key and a hidden key;
#: ``stash`` → ``b`` over a hidden column.
KEYS_DATASETS = [
    _plain("a", KEYS, _int("id", primary_key=True), _int("b_id"), relationships=[
        _rel("a_b_many", "b", [("b_id", "id")], RelationshipCardinality.MANY_TO_ONE),
        _rel("a_b_one", "b", [("b_id", "id")], RelationshipCardinality.ONE_TO_ONE),
        _rel("a_b_mm", "b", [("b_id", "id")], RelationshipCardinality.MANY_TO_MANY)]),
    _plain("b", KEYS, _int("id", primary_key=True), relationships=[
        _rel("b_a", "a", [("id", "b_id")], RelationshipCardinality.ONE_TO_MANY)]),
    _plain("lines", KEYS, _int("order_id", primary_key=True), _int("line_no", primary_key=True), _int("qty")),
    _plain("notes", KEYS, _int("id")),
    _plain("secret", KEYS, _int("id", primary_key=True, hidden=True), _int("level")),
    _plain("shipments", KEYS, _int("id", primary_key=True), _int("order_id"), _int("line_no"), _int("note_id"),
           _int("secret_id"), relationships=[
               _rel("ship_line", "lines", [("line_no", "line_no"), ("order_id", "order_id")]),
               _rel("ship_line_partial", "lines", [("line_no", "line_no")]),
               _rel("ship_note", "notes", [("note_id", "id")]),
               _rel("ship_secret", "secret", [("secret_id", "id")])]),
    _plain("stash", KEYS, _int("id", primary_key=True), _int("b_id", hidden=True), relationships=[
        _rel("stash_b", "b", [("b_id", "id")])]),
]


@pytest.fixture(scope="module")
def keyed(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Servers]:
    """Scott, and the datasource ``keys``."""
    base = tmp_path_factory.mktemp("discovery_keys")
    built = scott_store(base)
    asyncio.run(add_datasets(built.storage, base, {KEYS: KEYS_DATASETS}))
    with serve(built) as running:
        yield running


def _pg_keys(servers: Servers, schema: str) -> dict[str, dict[str, Any]]:
    """``pg_constraint`` keys of ``schema`` by name: type, table, referenced table, and the key columns' names."""
    rows = _rows(servers, "SELECT c.conname, c.contype, c.conkey, c.confkey, r.relname AS tbl, f.relname AS ref "
                          "FROM pg_catalog.pg_constraint c JOIN pg_catalog.pg_class r ON c.conrelid = r.oid "
                          "JOIN pg_catalog.pg_namespace n ON r.relnamespace = n.oid "
                          "LEFT JOIN pg_catalog.pg_class f ON c.confrelid = f.oid "
                          f"WHERE n.nspname = '{schema}' AND c.contype IN ('p', 'f')")
    names = {(r["tbl"], r["attnum"]): r["attname"] for r in _rows(
        servers, "SELECT c.relname AS tbl, a.attnum, a.attname FROM pg_catalog.pg_attribute a "
                 "JOIN pg_catalog.pg_class c ON a.attrelid = c.oid JOIN pg_catalog.pg_namespace n "
                 f"ON c.relnamespace = n.oid WHERE n.nspname = '{schema}'")}
    return {r["conname"]: {"type": r["contype"], "table": r["tbl"], "ref": r["ref"],
                           "columns": [names[(r["tbl"], k)] for k in r["conkey"]],
                           "ref_columns": [names[(r["ref"], k)] for k in r["confkey"] or []]} for r in rows}


def _is_keys(servers: Servers, schema: str) -> dict[str, tuple[str, str, list[str]]]:
    """``information_schema`` keys of ``schema`` by name: type, table, and key columns in order."""
    listed = _rows(servers, "SELECT constraint_name, constraint_type, table_name FROM information_schema.table_constraints "
                            f"WHERE table_schema = '{schema}' AND constraint_type IN ('PRIMARY KEY', 'FOREIGN KEY')")
    return {r["constraint_name"]: (r["constraint_type"], r["table_name"], [
        c for (_, _, c) in _key_columns(servers, r["constraint_name"])]) for r in listed}


def _flight_keys(servers: Servers, command: str, **fields: str) -> list[dict[str, Any]]:
    message = getattr(fsql_pb, command)()
    for name, value in fields.items():
        setattr(message, name, value)
    return _catalog(servers.flight_port, message, command)


class TestPrimaryAndForeignKeys:
    def test_a_many_to_one_relationship_to_a_key(self, servers: Servers) -> None:
        keys = _pg_keys(servers, MODEL)
        assert {name: k["type"] for name, k in keys.items() if name in {"emp_pkey", "dept_pkey", "emp_to_dept_fkey"}} == {
            "emp_pkey": "p", "dept_pkey": "p", "emp_to_dept_fkey": "f"}
        assert (keys["emp_pkey"]["table"], keys["emp_pkey"]["columns"]) == ("emp", ["empno"])
        assert (keys["dept_pkey"]["table"], keys["dept_pkey"]["columns"]) == ("dept", ["deptno"])
        fk = keys["emp_to_dept_fkey"]
        assert (fk["table"], fk["columns"], fk["ref"], fk["ref_columns"]) == ("emp", ["deptno"], "dept", ["deptno"])
        listed = _is_keys(servers, MODEL)
        assert listed["emp_pkey"] == ("PRIMARY KEY", "emp", ["empno"])
        assert listed["dept_pkey"] == ("PRIMARY KEY", "dept", ["deptno"])
        assert listed["emp_to_dept_fkey"] == ("FOREIGN KEY", "emp", ["deptno"])

    def test_information_schema_names_the_referenced_key(self, servers: Servers) -> None:
        referential = _rows(servers, "SELECT constraint_name, unique_constraint_name "
                                     "FROM information_schema.referential_constraints "
                                     f"WHERE constraint_schema = '{MODEL}' AND constraint_name = 'emp_to_dept_fkey'")
        assert referential == [{"constraint_name": "emp_to_dept_fkey", "unique_constraint_name": "dept_pkey"}]
        used = _rows(servers, "SELECT table_name, column_name FROM information_schema.constraint_column_usage "
                              f"WHERE constraint_schema = '{MODEL}' AND constraint_name = 'emp_to_dept_fkey'")
        assert used == [{"table_name": "dept", "column_name": "deptno"}]
        position = _rows(servers, "SELECT column_name, position_in_unique_constraint "
                                  "FROM information_schema.key_column_usage "
                                  f"WHERE table_schema = '{MODEL}' AND constraint_name = 'emp_to_dept_fkey'")
        assert position == [{"column_name": "deptno", "position_in_unique_constraint": 1}]

    def test_a_primary_keys_index(self, servers: Servers) -> None:
        index = _rows(servers, "SELECT ci.relname, ci.relkind, i.indisprimary, i.indisunique, i.indnkeyatts "
                               "FROM pg_catalog.pg_index i JOIN pg_catalog.pg_class ct ON i.indrelid = ct.oid "
                               "JOIN pg_catalog.pg_class ci ON i.indexrelid = ci.oid "
                               "JOIN pg_catalog.pg_namespace n ON ct.relnamespace = n.oid "
                               f"WHERE n.nspname = '{MODEL}' AND ct.relname = 'dept'")
        assert index == [{"relname": "dept_pkey", "relkind": "i", "indisprimary": True, "indisunique": True,
                          "indnkeyatts": 1}]

    def test_flight_serves_the_keys(self, servers: Servers) -> None:
        primary = _flight_keys(servers, "CommandGetPrimaryKeys", db_schema=MODEL, table="emp")
        assert [(r["table_name"], r["column_name"], r["key_name"], r["key_sequence"]) for r in primary] == [
            ("emp", "empno", "emp_pkey", 1)]

        def pairs(rows: list[dict[str, Any]]) -> set[tuple[str, ...]]:
            return {(r["fk_key_name"], r["fk_table_name"], r["fk_column_name"], r["pk_table_name"], r["pk_column_name"])
                    for r in rows}

        by_dept = ("emp_to_dept_fkey", "emp", "deptno", "dept", "deptno")
        assert by_dept in pairs(_flight_keys(servers, "CommandGetImportedKeys", db_schema=MODEL, table="emp"))
        assert pairs(_flight_keys(servers, "CommandGetExportedKeys", db_schema=MODEL, table="dept")) == {by_dept}
        assert pairs(_flight_keys(servers, "CommandGetCrossReference", pk_db_schema=MODEL, pk_table="dept",
                                  fk_db_schema=MODEL, fk_table="emp")) == {by_dept}

    def test_each_cardinality(self, keyed: Servers) -> None:
        keys = _pg_keys(keyed, KEYS)
        foreign = {name: (k["table"], k["columns"], k["ref"], k["ref_columns"]) for name, k in keys.items()
                   if k["type"] == "f"}
        held_by_a = ("a", ["b_id"], "b", ["id"])
        assert {name: foreign.get(name) for name in ("a_b_many_fkey", "a_b_one_fkey", "b_a_fkey", "a_b_mm_fkey")} == {
            "a_b_many_fkey": held_by_a, "a_b_one_fkey": held_by_a, "b_a_fkey": held_by_a, "a_b_mm_fkey": None}
        assert _is_keys(keyed, KEYS)["b_a_fkey"] == ("FOREIGN KEY", "a", ["b_id"])
        assert {r["constraint_name"]: r["unique_constraint_name"] for r in _rows(
            keyed, "SELECT constraint_name, unique_constraint_name FROM information_schema.referential_constraints "
                   f"WHERE constraint_schema = '{KEYS}'") if r["constraint_name"].startswith(("a_", "b_"))} == {
            "a_b_many_fkey": "b_pkey", "a_b_one_fkey": "b_pkey", "b_a_fkey": "b_pkey"}

    def test_a_composite_key(self, keyed: Servers) -> None:
        keys = _pg_keys(keyed, KEYS)
        assert (keys["lines_pkey"]["type"], keys["lines_pkey"]["columns"]) == ("p", ["order_id", "line_no"])
        fk = keys["ship_line_fkey"]
        assert (fk["table"], fk["columns"], fk["ref"], fk["ref_columns"]) == (
            "shipments", ["order_id", "line_no"], "lines", ["order_id", "line_no"])
        assert _is_keys(keyed, KEYS)["ship_line_fkey"] == ("FOREIGN KEY", "shipments", ["order_id", "line_no"])

    def test_no_key_a_partial_key_a_hidden_key(self, keyed: Servers) -> None:
        keys = _pg_keys(keyed, KEYS)
        assert not {"ship_line_partial_fkey", "ship_note_fkey", "ship_secret_fkey", "secret_pkey"} & set(keys)
        assert not {"ship_line_partial_fkey", "ship_note_fkey", "ship_secret_fkey", "secret_pkey"} & set(_is_keys(keyed, KEYS))
        relationships = {r["constraint_name"] for r in _constraints(keyed) if r["table_schema"] == KEYS}
        assert {"ship_line_partial", "ship_note", "ship_secret", "ship_line"} <= relationships
        assert _flight_keys(keyed, "CommandGetPrimaryKeys", db_schema=KEYS, table="secret") == []

    def test_a_hidden_holder_column_is_no_foreign_key(self, keyed: Servers) -> None:
        keys = _pg_keys(keyed, KEYS)
        assert "stash_b_fkey" not in keys
        assert keys["stash_pkey"]["columns"] == ["id"]
        assert "stash_b" in {r["constraint_name"] for r in _constraints(keyed) if r["table_schema"] == KEYS}


# --------------------------------------------------------------------------- #
# The catalog relations are Postgres's
# --------------------------------------------------------------------------- #
class TestTheCatalogRelationsArePostgres:
    def test_array_columns(self, servers: Servers) -> None:
        assert pg_run(servers.pg_port, "SELECT conkey[1], array_length(conkey, 1) FROM pg_catalog.pg_constraint "
                                       "WHERE conname = 'dept_pkey'").rows == [(1, 1)]
        assert pg_run(servers.pg_port, "SELECT a.attname FROM pg_catalog.pg_attribute a, pg_catalog.pg_constraint c "
                                       "WHERE c.conname = 'dept_pkey' AND a.attrelid = c.conrelid "
                                       "AND a.attnum = ANY(c.conkey)").rows == [("deptno",)]

    def test_unnest_and_generate_subscripts(self, servers: Servers) -> None:
        sql = ("SELECT unnest(conkey) AS k, generate_subscripts(conkey, 1) AS s FROM pg_catalog.pg_constraint "
               "WHERE conname = 'bonus_pkey'")
        assert sorted(pg_run(servers.pg_port, sql).rows, key=lambda r: r[1]) == [(1, 1), (2, 2), (3, 3), (4, 4)]

    def test_format_type(self, servers: Servers) -> None:
        assert pg_run(servers.pg_port, "SELECT format_type(20, -1), format_type(701, -1), format_type(1114, -1), "
                                       "format_type(99999, -1), format_type(0, -1)").rows == [
            ("bigint", "double precision", "timestamp without time zone", "???", "-")]

    def test_a_catalog_column_has_its_postgres_type(self, servers: Servers) -> None:
        result = pg_run(servers.pg_port, "SELECT attnum, attrelid, attname FROM pg_catalog.pg_attribute LIMIT 1")
        assert result.type_codes == [21, 26, 19]
        result = pg_run(servers.pg_port, "SELECT i.indkey, c.conkey, c.contype FROM pg_catalog.pg_index i "
                                         "JOIN pg_catalog.pg_constraint c ON c.conindid = i.indexrelid "
                                         "WHERE c.conname = 'bonus_pkey'")
        assert result.type_codes == [22, 1005, 18]
        assert result.rows == [("1 2 3 4", [1, 2, 3, 4], "p")]

    def test_every_reported_catalog_type_is_listed_in_pg_type(self, servers: Servers) -> None:
        reported = {pg_type_oid(kind) for columns in PG14_COLUMNS.values() for _name, kind in columns}
        listed = {row[0] for row in pg_run(servers.pg_port, "SELECT oid FROM pg_catalog.pg_type").rows}
        assert reported - listed == set()
        named = pg_run(servers.pg_port, "SELECT format_type(1005, -1), format_type(1003, -1), format_type(22, -1), "
                                        "t.typelem FROM pg_catalog.pg_type t WHERE t.typname = '_int2'").rows
        assert named == [("smallint[]", "name[]", "int2vector", 21)]

    def test_format_type_names_every_listed_type(self, servers: Servers) -> None:
        sql = ("SELECT format_type(16, -1), format_type(25, -1), format_type(1082, -1), format_type(1083, -1), "
               "pg_catalog.format_type(20, NULL)")
        assert pg_run(servers.pg_port, sql).rows == [("boolean", "text", "date", "time without time zone", "bigint")]

    @pytest.mark.parametrize("relation", ["pg_sequence"])
    def test_an_empty_relation_a_driver_reads(self, servers: Servers, relation: str) -> None:
        result = pg_run(servers.pg_port, f"SELECT * FROM pg_catalog.{relation}")
        assert result.rows == []
        assert result.columns[:3] == ["seqrelid", "seqtypid", "seqstart"]

    @pytest.mark.parametrize(("relation", "columns"), [
        ("pg_constraint", ["oid", "conname", "connamespace", "contype", "condeferrable", "condeferred",
                           "convalidated", "conrelid", "contypid", "conindid", "conparentid", "confrelid",
                           "confupdtype", "confdeltype", "confmatchtype", "conislocal", "coninhcount",
                           "connoinherit", "conkey", "confkey", "conpfeqop", "conppeqop", "conffeqop", "conexclop",
                           "conbin"]),
        ("pg_index", ["indexrelid", "indrelid", "indnatts", "indnkeyatts", "indisunique", "indisprimary",
                      "indisexclusion", "indimmediate", "indisclustered", "indisvalid", "indcheckxmin", "indisready",
                      "indislive", "indisreplident", "indkey", "indcollation", "indclass", "indoption", "indexprs",
                      "indpred"]),
    ])
    def test_a_relation_has_postgres_14_columns(self, servers: Servers, relation: str, columns: list[str]) -> None:
        assert pg_run(servers.pg_port, f"SELECT * FROM pg_catalog.{relation} LIMIT 0").columns == columns

    def test_json_build_object_and_catalog_functions(self, servers: Servers) -> None:
        assert pg_run(servers.pg_port, "SELECT json_build_object('a', 1, 'b', 'x')::text FROM pg_catalog.pg_namespace "
                                       "WHERE nspname = 'pg_catalog'").rows == [
            ('{"a" : 1, "b" : "x"}',)]
        assert pg_run(servers.pg_port, "SELECT json_build_object(7, 'x')::text, json_build_object('a', NULL)::text "
                                       "FROM pg_catalog.pg_namespace WHERE nspname = 'pg_catalog'").rows == [
            ('{"7" : "x"}', '{"a" : null}')]
        assert pg_run(servers.pg_port, f"SELECT pg_get_serial_sequence('{MODEL}.emp', 'empno') FROM pg_catalog.pg_namespace "
                                       "WHERE nspname = 'pg_catalog'").rows == [(None,)]
        assert pg_run(servers.pg_port, "SELECT pg_get_constraintdef(oid) FROM pg_catalog.pg_constraint "
                                       "WHERE conname = 'emp_to_dept_fkey'").rows == [
            (f"FOREIGN KEY (deptno) REFERENCES {MODEL}.dept(deptno)",)]
        assert pg_run(servers.pg_port, "SELECT pg_get_constraintdef(oid) FROM pg_catalog.pg_constraint "
                                       "WHERE conname = 'dept_pkey'").rows == [("PRIMARY KEY (deptno)",)]
        assert pg_run(servers.pg_port, "SELECT pg_get_indexdef(indexrelid) FROM pg_catalog.pg_index i "
                                       "JOIN pg_catalog.pg_class c ON i.indexrelid = c.oid "
                                       "WHERE c.relname = 'dept_pkey'").rows == [
            (f"CREATE UNIQUE INDEX dept_pkey ON {MODEL}.dept USING btree(deptno)",)]

    def test_pg_expandarray(self, servers: Servers) -> None:
        sql = ("SELECT (information_schema._pg_expandarray(conkey)).x AS x, "
               "(information_schema._pg_expandarray(conkey)).n AS n FROM pg_catalog.pg_constraint "
               "WHERE conname = 'emp_to_dept_fkey'")
        assert pg_run(servers.pg_port, sql).rows == [(8, 1)]


# --------------------------------------------------------------------------- #
# Labels and descriptions are comments
# --------------------------------------------------------------------------- #
class TestCommentsCarryLabelsAndDescriptions:
    def test_a_measures_description(self, servers: Servers) -> None:
        (described,) = [m["description"] for m in EMP["metrics"] if m["name"] == "sum_sal"]
        assert described == "Total salary"
        columns = {c["column_name"]: c for c in _columns(servers, MODEL, "emp")}
        assert columns["sum_sal"]["description"] == described
        position = [*EMP_FIELDS, *EMP_MEASURES].index("sum_sal") + 1
        assert _rows(servers, f"SELECT col_description('{MODEL}.emp'::regclass, {position}) AS d") == [
            {"d": described}]
        assert described in {r["description"] for r in _rows(
            servers, "SELECT d.description FROM pg_catalog.pg_description d "
                     "JOIN pg_catalog.pg_class c ON d.objoid = c.oid "
                     f"WHERE c.relname = 'emp' AND d.objsubid = {position}")}
        emp = flight_tables(servers.flight_port)[(MODEL, "emp")]
        assert field_metadata(emp.field("sum_sal"), REMARKS_KEY) == described
        statement = flight_schema(servers.flight_port, f"SELECT AGG(sum_sal) AS s FROM {MODEL}.emp")
        assert statement.names == ["s"]

    def test_every_scott_measure_carries_its_description(self, servers: Servers) -> None:
        for model_dataset in SCOTT["datasets"]:
            columns = {c["column_name"]: c["description"] for c in _columns(servers, MODEL, model_dataset["name"])}
            assert {m["name"]: columns.get(m["name"]) for m in model_dataset["metrics"]} == {
                m["name"]: m["description"] for m in model_dataset["metrics"]}

    def test_a_tables_and_a_fields_comment(self, extras: Servers) -> None:
        assert _rows(extras, f"SELECT obj_description('{TRIPS}.legs'::regclass) AS d") == [{"d": "Flown legs"}]
        assert _rows(extras, f"SELECT col_description('{TRIPS}.legs'::regclass, 1) AS d") == [
            {"d": "Departure airport"}]
        columns = {c["column_name"]: c for c in _columns(extras, TRIPS, "legs")}
        assert columns["origin"]["description"] == "Departure airport"
        assert columns["dest"]["description"] is None
        legs = flight_tables(extras.flight_port)[(TRIPS, "legs")]
        assert field_metadata(legs.field("origin"), REMARKS_KEY) == "Departure airport"
        assert field_metadata(legs.field("leg_count"), REMARKS_KEY) == "Number of legs"

    def test_a_label_is_in_the_label_column(self, extras: Servers) -> None:
        columns = {c["column_name"]: c for c in _columns(extras, TRIPS, "legs")}
        assert columns["leg_count"]["column_kind"] == "MEASURE"
        assert {name: c["label"] for name, c in columns.items()} == {
            "origin": "From", "dest": None, "carrier": None, "flight_no": None, "leg_count": "Legs"}


# --------------------------------------------------------------------------- #
# The metric and dimension registries are gone
# --------------------------------------------------------------------------- #
class TestTheRegistriesAreGone:
    @pytest.mark.parametrize("relation", ["METRICS", "DIMENSIONS"])
    def test_a_removed_relation(self, servers: Servers, relation: str) -> None:
        refusal = pg_error(servers.pg_port, f"SELECT * FROM INFORMATION_SCHEMA.{relation}")
        assert refusal.sqlstate == "42P01"
        assert relation.lower() in str(refusal.diag.message_primary).lower()
        with pytest.raises(Exception, match=f"(?i){relation}"):
            flight_run(servers.flight_port, f"SELECT * FROM INFORMATION_SCHEMA.{relation}")

    @pytest.mark.parametrize("column", ["sal_sum", "row_count", '"dept.dname"'])
    def test_a_removed_name(self, servers: Servers, column: str) -> None:
        refusal = pg_error(servers.pg_port, f"SELECT {column} FROM {MODEL}.emp")
        assert refusal.sqlstate == "42703"
        assert column.strip('"') in str(refusal.diag.message_primary)
        with pytest.raises(Exception, match=column.strip('"').replace(".", r"\.")):
            flight_run(servers.flight_port, f"SELECT {column} FROM {MODEL}.emp")

    def test_the_same_values_are_written_as_aggregates_and_paths(self, servers: Servers) -> None:
        sql = f"SELECT SUM(sal), COUNT(*) FROM {MODEL}.emp"
        (row,) = pg_run(servers.pg_port, sql).rows
        assert (float(row[0]), row[1]) == (29025.0, 14)
        assert len(flight_rows(flight_run(servers.flight_port, sql))) == 1
        paths = pg_run(servers.pg_port, f"SELECT dept.dname, COUNT(*) FROM {MODEL}.emp GROUP BY dept.dname").rows
        assert sorted(paths) == [("ACCOUNTING", 3), ("RESEARCH", 5), ("SALES", 6)]

    def test_no_relation_lists_a_generated_name(self, servers: Servers) -> None:
        listed = {r["column_name"] for r in _rows(servers, "SELECT column_name FROM information_schema.columns "
                                                           f"WHERE table_schema = '{MODEL}'")}
        assert set(EMP_FIELDS) | set(EMP_MEASURES) <= listed
        assert not {name for name in listed if name == "row_count" or "." in name or name == "sal_sum"}
        assert not {name for schema in flight_tables(servers.flight_port).values() for name in schema.names
                    if name == "row_count" or "." in name}


# --------------------------------------------------------------------------- #
# lang/discovery › DESCRIBE over the wire
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("conformance", [SLAYER, OSSIE_L2])
def test_describe_over_the_wire_returns_what_the_engine_returns(store: FacadeStore, servers: Servers,
                                                               conformance: str) -> None:
    sql = f"DESCRIBE {MODEL}.emp"
    over_pg = pg_run(servers.pg_port, sql, conformance=conformance)
    over_flight = flight_run(servers.flight_port, sql, conformance=conformance)
    engine = SlayerQueryEngine(storage=store.storage)
    try:
        response = run_sync(engine.execute_slayer_sql(sql, conformance=conformance))
    finally:
        engine.close()
    want = [tuple(row[column] for column in response.columns) for row in response.data]
    assert response.columns == ["column_name", "data_type", "comment"]
    assert ("sum_sal", "DECIMAL MEASURE", "Total salary") in want
    assert over_pg.columns == over_flight.column_names == response.columns
    assert over_pg.rows == want
    assert flight_rows(over_flight) == want
