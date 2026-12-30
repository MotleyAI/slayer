"""Spec: models/field-expressions (A field reads its own column the same way in every position; Every writer stores a
field that reads back as its live column), models/stored-format › A column field is stored in Ossie's spelling and
models/schema-drift › Drift compares a field's column by its name and exactness."""

from __future__ import annotations

import contextlib
import shutil
from collections.abc import AsyncGenerator, Sequence
from pathlib import Path
from typing import Any

import pytest
import sqlalchemy as sa
import sqlglot
import yaml
from sqlalchemy.sql.elements import quoted_name
from sqlglot import exp

from slayer.core.enums import DataType
from slayer.core.errors import SchemaDriftError
from slayer.core.models import DatasetField, DatasetRelationship, DatasourceConfig, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.database import engine_factory
from slayer.database.client import DelegatingSqlClient, SlayerSQLClient
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.inspect.dataset_render import render_dataset_inspection
from slayer.live_schema.ingestion import (
    IntrospectedColumn,
    _additive_merge_existing,
    _fields_to_dataset,
    ingest_datasource_idempotent,
    introspect_table_columns,
)
from slayer.live_schema.schema_drift import EditDatasetDelete, IdempotentIngestResult, _introspect_one_table
from slayer.live_schema.schema_scope import SchemaRef
from slayer.osi.importer import import_osi
from slayer.sql.dialects import get_dialect
from slayer.sql.dialects.reflection import (
    ReflectedColumn,
    SchemaLocation,
    TableKeys,
    TableLocation,
    without_primary_key,
)
from slayer.storage.base import StorageBackend
from slayer.storage.yaml_storage import YAMLStorage
from tests._engine_helpers import _engine_generate, disposable_engine, owned_query_engine
from tests._pg_helpers import pg_database
from tests._stored_format_fixtures import reopen, slayer_entry, store_with_datasource, stored_dataset, texts

pytest.importorskip("pytest_postgresql")

from pytest_postgresql import factories  # ALLOW(import-not-top): optional DB driver, gated by pytest.importorskip above

postgresql_proc = factories.postgresql_proc(port=None, postgres_options="-c unix_socket_directories=")

DS = "shop"
EARLIER_RELEASE = Path(__file__).parent / "fixtures" / "column_spelling" / "earlier_release"


# --------------------------------------------------------------------------- #
# Helpers
# --------------------------------------------------------------------------- #
def seed(url: str, statements: Sequence[str]) -> None:
    with disposable_engine(url) as engine, engine.connect() as conn:
        for statement in statements:
            conn.execute(sa.text(statement))
        conn.commit()


def local_datasource(tmp_path: Path, ds_type: str, statements: Sequence[str]) -> DatasourceConfig:
    """A DuckDB or SQLite file loaded with ``statements``."""
    db = tmp_path / ("shop.duckdb" if ds_type == "duckdb" else "shop.db")
    seed(f"{ds_type}:///{db}", statements)
    return DatasourceConfig(name=DS, type=ds_type, database=str(db))


@contextlib.asynccontextmanager
async def engine_over(ds: DatasourceConfig, base: Path, datasets: Sequence[SlayerDataset] = (),
                      ) -> AsyncGenerator[tuple[YAMLStorage, SlayerQueryEngine]]:
    storage = YAMLStorage(base_dir=str(base / "store"))
    async with owned_query_engine(storage=storage, datasources=[ds]) as engine:
        for dataset in datasets:
            await storage.save_dataset(dataset)
        yield storage, engine


async def values(engine: SlayerQueryEngine, query: dict[str, Any]) -> list[Any]:
    """The one result column of ``query``, sorted."""
    rows = (await engine.execute(SlayerQuery.model_validate(query))).data
    return sorted(next(iter(r.values())) for r in rows)


async def numbers(engine: SlayerQueryEngine, query: dict[str, Any]) -> list[float]:
    return [round(float(v), 6) for v in await values(engine, query)]


async def ingest(ds: DatasourceConfig, storage: YAMLStorage) -> IdempotentIngestResult:
    engine = SlayerQueryEngine(storage=storage)
    try:
        return await ingest_datasource_idempotent(datasource=ds, storage=storage, client=engine.client_for(ds))
    finally:
        await engine.aclose()
        engine.close()


async def must_get(storage: StorageBackend, name: str) -> SlayerDataset:
    found = await storage.get_dataset(name, data_source=DS)
    assert found is not None, name
    return found


def expressions(dataset: SlayerDataset) -> dict[str, Any]:
    return {f.name: f.expression for f in dataset.fields}


async def assert_reingest_changes_nothing(ds: DatasourceConfig, storage: YAMLStorage, name: str) -> None:
    before = (await must_get(storage, name)).model_dump()
    again = await ingest(ds, storage)
    assert again.errors == []
    assert [a.dataset_name for a in again.additions if a.created or a.has_changes] == []
    assert again.to_delete == []
    assert (await must_get(storage, name)).model_dump() == before


def field(name: str, datatype: DataType | None = DataType.INTEGER, **extra: Any) -> DatasetField:
    return DatasetField(name=name, datatype=datatype, **extra)


def dataset(*fields: DatasetField, name: str = "t", source: str = "t", **extra: Any) -> SlayerDataset:
    return SlayerDataset(name=name, data_source=DS, source=source, fields=list(fields), **extra)


def columns_named(sql: str, *, dialect: str, name: str) -> list[exp.Column]:
    return [c for c in sqlglot.parse_one(sql, read=dialect).find_all(exp.Column) if c.name == name]


# --------------------------------------------------------------------------- #
# A field reads its own column the same way in every position
# --------------------------------------------------------------------------- #
UNIT_PRICE_PG = ('CREATE TABLE t (id INTEGER PRIMARY KEY, "Unit Price" NUMERIC(10,2))',
                 'INSERT INTO t VALUES (1, 1.50), (2, 2.25)')


async def test_a_column_name_with_a_space_is_grouped_summed_and_filtered(postgresql_proc: Any, tmp_path: Path) -> None:
    unit_price = dataset(field("id"), field("Unit Price", DataType.FLOAT))
    with pg_database(postgresql_proc, statements=UNIT_PRICE_PG, name=DS) as ds:
        async with engine_over(ds, tmp_path, [unit_price]) as (_, engine):
            assert await numbers(engine, {"dimensions": ['t."Unit Price"']}) == [1.5, 2.25]
            assert await numbers(engine, {"metrics": ['sum(t."Unit Price")']}) == [3.75]
            assert await numbers(engine, {"metrics": ["count(t.*)"], "filters": ['t."Unit Price" > 2']}) == [1]
            response = await engine.execute_slayer_sql('SELECT sum("Unit Price") AS s FROM t')
            assert [round(float(r["s"]), 6) for r in response.data] == [3.75]


HYPHEN = ('CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, b INTEGER, "a-b" INTEGER)',
          "INSERT INTO t VALUES (1, 10, 1, 5), (2, 20, 2, 7)")


async def test_a_hyphen_is_part_of_the_name_never_a_subtraction(tmp_path: Path) -> None:
    ds = local_datasource(tmp_path, "duckdb", HYPHEN)
    async with engine_over(ds, tmp_path, [dataset(field("id"), field("a"), field("b"), field("a-b"))]) as (_, engine):
        assert await numbers(engine, {"metrics": ['sum(t."a-b")']}) == [12]
        assert await values(engine, {"dimensions": ['t."a-b"']}) == [5, 7]


@pytest.mark.parametrize("ds_type", ["duckdb", "sqlite"])
async def test_a_double_quote_in_a_column_name(tmp_path: Path, ds_type: str) -> None:
    ds = local_datasource(tmp_path, ds_type, ('CREATE TABLE t (id INTEGER PRIMARY KEY, "Weird""Q" INTEGER)',
                                              "INSERT INTO t VALUES (1, 1), (2, 2)"))
    async with engine_over(ds, tmp_path, [dataset(field("id"), field('Weird"Q'))]) as (_, engine):
        assert await numbers(engine, {"metrics": ['sum(t."Weird""Q")']}) == [3]
        assert await values(engine, {"dimensions": ["t.id"]}) == [1, 2]


ODD_NAMES = ('CREATE TABLE t (id INTEGER PRIMARY KEY, "order" INTEGER, "1st" INTEGER, "OrderTotal" INTEGER)',
             "INSERT INTO t VALUES (1, 1, 10, 100), (2, 2, 20, 200)")
ODD_FIELDS = (("order", [1, 2], 3), ("1st", [10, 20], 30), ("OrderTotal", [100, 200], 300))


async def _assert_odd_names(engine: SlayerQueryEngine) -> None:
    for name, grouped, total in ODD_FIELDS:
        ref = f't."{name}"'
        assert await values(engine, {"dimensions": [ref]}) == grouped, name
        assert await numbers(engine, {"metrics": [f"sum({ref})"]}) == [total], name


def _odd_dataset() -> SlayerDataset:
    return dataset(field("id"), *(field(name) for name, _, _ in ODD_FIELDS))


@pytest.mark.parametrize("ds_type", ["duckdb", "sqlite"])
async def test_reserved_words_leading_digits_and_mixed_case(tmp_path: Path, ds_type: str) -> None:
    ds = local_datasource(tmp_path, ds_type, ODD_NAMES)
    async with engine_over(ds, tmp_path, [_odd_dataset()]) as (_, engine):
        await _assert_odd_names(engine)


async def test_reserved_words_leading_digits_and_mixed_case_on_postgres(postgresql_proc: Any, tmp_path: Path) -> None:
    with pg_database(postgresql_proc, statements=ODD_NAMES, name=DS) as ds:
        async with engine_over(ds, tmp_path, [_odd_dataset()]) as (_, engine):
            await _assert_odd_names(engine)


RENAMED_KEYS = (
    'CREATE TABLE p (id INTEGER PRIMARY KEY, "Code" TEXT, code TEXT UNIQUE, region TEXT)',
    'CREATE TABLE t (id INTEGER PRIMARY KEY, "Ref" INTEGER, ref INTEGER REFERENCES p(id), '
    'code_ref TEXT REFERENCES p(code))',
    "INSERT INTO p VALUES (1, 'X', 'a', 'north'), (2, 'Y', 'b', 'south')",
    "INSERT INTO t VALUES (10, 2, 1, 'b')",
)


async def test_a_foreign_key_on_a_renamed_column_keys_its_field(postgresql_proc: Any, tmp_path: Path) -> None:
    with pg_database(postgresql_proc, statements=RENAMED_KEYS, name=DS) as ds:
        async with engine_over(ds, tmp_path) as (storage, engine):
            await ingest(ds, storage)
            t = await must_get(storage, "t")
            assert sorted((r.from_columns, r.to_columns) for r in t.relationships) == [
                (["code_ref"], ["code_2"]), (["ref_2"], ["id"])]
            # ``ref`` = 1 and ``code_ref`` = 'b' reach different rows than ``"Ref"`` = 2 and ``"Code"`` would.
            assert await values(engine, {"dimensions": ["t.ref_2.region"]}) == ["north"]
            assert await values(engine, {"dimensions": ["t.code_ref.region"]}) == ["south"]
            await assert_reingest_changes_nothing(ds, storage, "t")
            assert await engine.validate_datasets(data_source=DS) == []


class _UnreadableTable(DelegatingSqlClient):
    """Test double: a client whose column reads of table ``p`` fail."""

    async def reflect_columns(self, location: TableLocation) -> list[ReflectedColumn]:
        if location.name == "p":
            raise RuntimeError("columns of p cannot be read")
        return await super().reflect_columns(location)


async def test_an_unreadable_foreign_key_target_does_not_stop_its_source(tmp_path: Path) -> None:
    ds = local_datasource(tmp_path, "duckdb", ("CREATE TABLE p (id INTEGER PRIMARY KEY)",
                                               "CREATE TABLE t (id INTEGER PRIMARY KEY, ref INTEGER REFERENCES p(id))"))
    async with engine_over(ds, tmp_path) as (storage, engine):
        result = await ingest_datasource_idempotent(
            datasource=ds, storage=storage, client=_UnreadableTable(inner=engine.client_for(ds)))
        assert [s.table_name for s in result.skipped] == ["p"]
        t = await must_get(storage, "t")
        assert [f.name for f in t.fields] == ["id", "ref"]
        assert t.relationships == []


async def test_a_dotted_column_name(tmp_path: Path) -> None:
    ds = local_datasource(tmp_path, "duckdb", ('CREATE TABLE t (id INTEGER PRIMARY KEY, "tax.rate" DOUBLE)',
                                               "INSERT INTO t VALUES (1, 0.1), (2, 0.3)"))
    async with engine_over(ds, tmp_path, [dataset(field("id"), field("tax.rate", DataType.FLOAT))]) as (_, engine):
        assert await numbers(engine, {"metrics": ['avg(t."tax.rate")']}) == [0.2]


@pytest.mark.parametrize("dialect", ["snowflake", "oracle"])
@pytest.mark.parametrize("query", [
    {"dimensions": ['t."a$b"']},
    {"metrics": ["count(t.*)"], "filters": ['t."a$b" > 15']},
    {"metrics": ['sum(t."a$b")']},
])
async def test_a_folded_name_holding_a_dollar_sign_reads_the_folded_column(dialect: str, query: dict[str, Any]) -> None:
    folded = _fields_to_dataset(name="t", data_source=DS, sql_table="t", dialect=get_dialect(dialect), fields=[
        IntrospectedColumn(name="id", type=DataType.INTEGER, primary_key=True),
        IntrospectedColumn(name="a$b", type=DataType.INTEGER)])
    sql = await _engine_generate(query=SlayerQuery.model_validate(query), dataset=folded, dialect=dialect)
    reads = [c.this for c in sqlglot.parse_one(sql, read=dialect).find_all(exp.Column) if c.name.casefold() == "a$b"]
    assert reads
    assert all(not ident.quoted or ident.name == "A$B" for ident in reads), sql


@pytest.mark.parametrize(("dialect", "spelled"), [("mysql", "`Unit Price`"), ("bigquery", "`Unit Price`"),
                                                  ("tsql", "[Unit Price]")])
async def test_every_database_writes_the_column_in_its_own_quotes(dialect: str, spelled: str) -> None:
    unit_price = dataset(field("id"), field("Unit Price"), primary_key=["id"])
    query = SlayerQuery.model_validate({"dimensions": ['t."Unit Price"'], "metrics": ['sum(t."Unit Price")']})
    sql = await _engine_generate(query=query, dataset=unit_price, dialect=dialect)
    tree = sqlglot.parse_one(sql, read=dialect)
    assert isinstance(tree, exp.Select), sql
    summed = [s.this for s in tree.find_all(exp.Sum)]
    grouped = list((tree.find(exp.Group) or exp.Group()).expressions)
    # BigQuery groups by the output alias; its projection reads the column.
    projected = [s.this for s in tree.selects if isinstance(s, exp.Alias) and not s.find(exp.Sum)]
    for read in (summed, projected if dialect == "bigquery" else grouped):
        assert [c.this.sql(dialect=dialect) for c in read if isinstance(c, exp.Column)] == [spelled], sql


RELATED = ('CREATE TABLE customers (id INTEGER PRIMARY KEY, region VARCHAR)',
           "INSERT INTO customers VALUES (1, 'EU'), (2, 'US')",
           'CREATE TABLE orders (id INTEGER PRIMARY KEY, "Customer Id" INTEGER)',
           "INSERT INTO orders VALUES (1, 1), (2, 1), (3, 2)")


async def test_a_relationship_keyed_on_a_field_with_no_expression(tmp_path: Path) -> None:
    ds = local_datasource(tmp_path, "duckdb", RELATED)
    customers = dataset(field("id"), field("region", DataType.STRING), name="customers", source="customers",
                        primary_key=["id"])
    orders = dataset(field("id"), field("Customer Id"), name="orders", source="orders", primary_key=["id"],
                     relationships=[DatasetRelationship(to="customers", from_columns=["Customer Id"],
                                                        to_columns=["id"])])
    async with engine_over(ds, tmp_path, [customers, orders]) as (storage, engine):
        assert (await must_get(storage, "orders")).relationships
        rows = (await engine.execute({"population": "orders", "dimensions": ["customers.region"],
                                      "metrics": ["count(orders.*)"]})).data
        assert sorted(tuple(r.values()) for r in rows) == [("EU", 2), ("US", 1)]


PRICES = ('CREATE TABLE t (id INTEGER PRIMARY KEY, price DECIMAL(10,2))', "INSERT INTO t VALUES (1, 1.50), (2, 2.25)")


async def test_an_sql_mode_dataset_reads_its_result_column_the_same_way(tmp_path: Path) -> None:
    ds = local_datasource(tmp_path, "duckdb", PRICES)
    prices = dataset(field("id"), field("Unit Price", DataType.FLOAT), name="prices",
                     source='SELECT id, price AS "Unit Price" FROM t')
    table = dataset(field("id"), field("price", DataType.FLOAT))
    async with engine_over(ds, tmp_path, [prices, table]) as (_, engine):
        assert await numbers(engine, {"metrics": ['sum(prices."Unit Price")']}) == [3.75]
        assert await numbers(engine, {"metrics": ["sum(t.price)"]}) == [3.75]


UNIT_PRICE_DUCK = ('CREATE TABLE t (id INTEGER PRIMARY KEY, "Unit Price" DECIMAL(10,2))',
                   "INSERT INTO t VALUES (1, 1.50), (2, 2.25)")


async def test_an_untyped_field_with_a_space_is_typed_by_the_live_probe(tmp_path: Path) -> None:
    ds = local_datasource(tmp_path, "duckdb", UNIT_PRICE_DUCK)
    async with engine_over(ds, tmp_path, [dataset(field("id"), field("Unit Price", None))]) as (_, engine):
        assert await numbers(engine, {"metrics": ['sum(t."Unit Price")']}) == [3.75]
        assert await numbers(engine, {"metrics": ["count(t.*)"], "filters": ['t."Unit Price" > 2']}) == [1]


async def test_an_untyped_date_with_a_space_is_typed_by_the_live_probe(tmp_path: Path) -> None:
    ds = local_datasource(tmp_path, "duckdb", ORDER_DATES)
    async with engine_over(ds, tmp_path, [dataset(field("id"), field("Order Date", None))]) as (_, engine):
        rows = (await engine.execute({"time_dimensions": [{"field": 't."Order Date"', "granularity": "month"}],
                                      "metrics": ["count(t.*)"]})).data
        assert [list(r.values())[-1] for r in rows] == [1, 1]


async def test_a_definition_referencing_a_field_with_a_space(tmp_path: Path) -> None:
    ds = local_datasource(tmp_path, "duckdb", UNIT_PRICE_DUCK)
    doubled = dataset(field("id"), field("Unit Price", DataType.FLOAT),
                      field("double_price", DataType.FLOAT, expression='"Unit Price" * 2'))
    async with engine_over(ds, tmp_path, [doubled]) as (_, engine):
        assert await numbers(engine, {"metrics": ["sum(t.double_price)"]}) == [7.5]


ORDER_DATES = ('CREATE TABLE t (id INTEGER PRIMARY KEY, "Order Date" DATE)',
               "INSERT INTO t VALUES (1, DATE '2024-01-03'), (2, DATE '2024-02-05')")


async def test_a_time_dimension_with_a_space(tmp_path: Path) -> None:
    ds = local_datasource(tmp_path, "duckdb", ORDER_DATES)
    async with engine_over(ds, tmp_path, [dataset(field("id"), field("Order Date", DataType.DATE))]) as (_, engine):
        rows = (await engine.execute({"time_dimensions": [{"field": 't."Order Date"', "granularity": "month"}],
                                      "metrics": ["count(t.*)"]})).data
        assert [list(r.values())[-1] for r in rows] == [1, 1]


async def test_the_displayed_definition_reads_the_column(tmp_path: Path) -> None:
    storage = await store_with_datasource("yaml", tmp_path)
    shown = dataset(field("id"), field("Unit Price"))
    await storage.save_dataset(shown)
    text = await render_dataset_inspection(dataset=await must_get(storage, "t"), storage=storage, engine=None,
                                           show_sql=True, sections=["fields"])
    (row,) = [line for line in text.splitlines() if line.startswith("| Unit Price |")]
    shown = row.split(" | ")[2]
    read = sqlglot.parse_one(shown, read="duckdb")
    assert isinstance(read, exp.Column), shown
    assert read.name == "Unit Price", shown
    assert read.this.quoted, shown


# --------------------------------------------------------------------------- #
# Every writer stores a field that reads back as its live column
# --------------------------------------------------------------------------- #
PEOPLE = ('CREATE TABLE names ("First Name" VARCHAR PRIMARY KEY, nick VARCHAR)',
          "INSERT INTO names VALUES ('Ann', 'A'), ('Bob', 'B')",
          'CREATE TABLE people (id INTEGER PRIMARY KEY, "First Name" VARCHAR REFERENCES names ("First Name"))',
          "INSERT INTO people VALUES (1, 'Ann'), (2, 'Bob'), (3, 'Ann')")


async def test_the_issue_repro(tmp_path: Path) -> None:
    ds = local_datasource(tmp_path, "duckdb", PEOPLE)
    async with engine_over(ds, tmp_path) as (storage, engine):
        await ingest(ds, storage)
        people = await must_get(storage, "people")
        assert expressions(people)["First Name"] is None
        assert people.relationships
        assert await values(engine, {"dimensions": ['people."First Name"']}) == ["Ann", "Bob"]
        assert await values(engine, {"metrics": ["count(people.*)"],
                                     "filters": ["people.\"First Name\" = 'Ann'"]}) == [2]
        assert await values(engine, {"metrics": ['count_distinct(people."First Name")']}) == [2]
        assert await values(engine, {"population": "people", "dimensions": ["names.nick"]}) == ["A", "B"]
        await assert_reingest_changes_nothing(ds, storage, "people")
        assert await engine.validate_datasets(data_source=DS) == []


TAX = ('CREATE TABLE t (id INTEGER PRIMARY KEY, "tax.rate" DOUBLE)', "INSERT INTO t VALUES (1, 0.1), (2, 0.3)")


async def test_a_dotted_column_is_ingested(tmp_path: Path) -> None:
    ds = local_datasource(tmp_path, "duckdb", TAX)
    async with engine_over(ds, tmp_path) as (storage, engine):
        await ingest(ds, storage)
        assert expressions(await must_get(storage, "t")) == {"id": None, "tax.rate": None}
        assert await numbers(engine, {"metrics": ['avg(t."tax.rate")']}) == [0.2]
        await assert_reingest_changes_nothing(ds, storage, "t")
        assert await engine.validate_datasets(data_source=DS) == []


class _ReflectingColumns(DelegatingSqlClient):
    """Test double: a client reflecting ``columns`` for any table, with no keys."""

    def __init__(self, ds_type: str, columns: Sequence[str]) -> None:
        super().__init__(inner=SlayerSQLClient(datasource=DatasourceConfig(name=DS, type=ds_type)))
        self.columns = list(columns)

    async def reflect_columns(self, location: TableLocation) -> list[ReflectedColumn]:
        return [ReflectedColumn(name=n, type=DataType.STRING) for n in self.columns]

    async def reflect_table_keys(self, location: TableLocation) -> TableKeys:
        return TableKeys()


class _ReflectingTwins(DelegatingSqlClient):
    """Test double: Oracle twins ``FOO`` and ``"foo"``, keyed on one, as SQLAlchemy reports them."""

    def __init__(self, *, keyed_quoted: bool = True) -> None:
        super().__init__(inner=SlayerSQLClient(datasource=DatasourceConfig(name=DS, type="oracle")))
        self.key = quoted_name("foo", True) if keyed_quoted else "foo"

    async def reflect_columns(self, location: TableLocation) -> list[ReflectedColumn]:
        return [ReflectedColumn(name="foo", type=DataType.INTEGER),
                ReflectedColumn(name=quoted_name("foo", True), type=DataType.INTEGER, quoted=True)]

    async def reflect_table_keys(self, location: TableLocation) -> TableKeys:
        return TableKeys(primary_key=[self.key])


async def test_a_live_key_on_a_quoted_twin_names_that_twin() -> None:
    live = await _introspect_one_table(client=_ReflectingTwins(), table_name="twin",
                                       ref=SchemaRef(location=SchemaLocation(name="s")))
    assert set(live.columns) == {"FOO", "foo"}
    assert live.key_sets == [["foo"]]


@pytest.mark.parametrize(("ds_type", "reflected", "kept"), [
    ("bigquery", ["id", "addr", "addr.city", "addr.geo", "addr.geo.lat"], ["id", "addr"]),
    ("duckdb", ["id", "tax.rate"], ["id", "tax.rate"]),
])
async def test_a_struct_subfield_is_not_a_field_and_a_dotted_column_is(ds_type: str, reflected: list[str],
                                                                       kept: list[str]) -> None:
    client = _ReflectingColumns(ds_type, reflected)
    ref = SchemaRef(location=SchemaLocation(name="s"))
    columns = await introspect_table_columns(client=client, table_name="t", ref=ref)
    assert [c.name for c in columns] == kept


@pytest.mark.parametrize("dialect", ["snowflake", "oracle"])
def test_ingested_snowflake_and_oracle_columns_read_exactly_their_column(dialect: str) -> None:
    reflected = [("id", False), ("a$b", False), ("foo", False), ("foo", True), ("c$d", True), ("Unit Price", False)]
    model = _fields_to_dataset(name="twin", data_source=DS, sql_table="twin", dialect=get_dialect(dialect), fields=[
        IntrospectedColumn(name=quoted_name(n, True) if q else n, type=DataType.INTEGER, quoted=q)
        for n, q in reflected])
    assert expressions(model) == {"id": None, "a$b": None, "foo": None, "foo_2": '"foo"', "c$d": '"c$d"',
                                  "Unit Price": None}


@pytest.mark.parametrize(("keyed_quoted", "field"), [(False, "foo"), (True, "foo_2")])
def test_a_key_on_one_of_two_twins_keys_its_own_field(keyed_quoted: bool, field: str) -> None:
    key = quoted_name("foo", True) if keyed_quoted else "foo"
    model = _fields_to_dataset(
        name="twin", data_source=DS, sql_table="twin", dialect=get_dialect("oracle"), enforces_keys=True,
        primary_key=["id"], unique_keys=[[key]], fields=[
            IntrospectedColumn(name="id", type=DataType.INTEGER, primary_key=True, nullable=False),
            IntrospectedColumn(name="foo", type=DataType.INTEGER, nullable=keyed_quoted),
            IntrospectedColumn(name=quoted_name("foo", True), type=DataType.INTEGER, quoted=True,
                               nullable=not keyed_quoted)])
    assert model.unique_keys == [[field]]
    assert model.enforced_keys == [["id"], [field]]
    assert model.enforced_not_null == [field]


def test_a_unique_key_on_a_twin_of_the_primary_key_is_kept() -> None:
    quoted = quoted_name("foo", True)
    assert without_primary_key(["foo"], [[quoted], ["foo"]]) == [[quoted]]


@pytest.mark.parametrize("keyed_quoted", [False, True])
async def test_a_reflected_primary_key_on_one_of_two_twins_marks_only_that_twin(keyed_quoted: bool) -> None:
    client = _ReflectingTwins(keyed_quoted=keyed_quoted)
    columns = await introspect_table_columns(client=client, table_name="twin",
                                             ref=SchemaRef(location=SchemaLocation(name="s")))
    assert [c.quoted for c in columns if c.primary_key] == [keyed_quoted]


def test_reingest_fills_each_field_from_the_column_it_reads() -> None:
    def stored(*fields: DatasetField) -> SlayerDataset:
        return SlayerDataset(name="t", data_source=DS, source="t", fields=list(fields))

    swapped = stored(DatasetField(name="code", expression='"Code"', datatype=DataType.STRING),
                     DatasetField(name="Code", expression="code", datatype=DataType.STRING))
    live = stored(DatasetField(name="Code", datatype=DataType.STRING, description="upper"),
                  DatasetField(name="code_2", expression="code", datatype=DataType.STRING, description="lower"))
    merged = _additive_merge_existing(persisted=swapped, fresh=live, dialect=get_dialect("postgres")).merged
    assert [(f.name, f.description) for f in merged.fields] == [("code", "upper"), ("Code", "lower")]


def live_table(dialect: str, *columns: tuple[str, bool], key: tuple[str, bool] | None = None) -> SlayerDataset:
    """A fresh ingest of ``columns`` (name, quoted), keyed on the column ``key``, if any."""
    return _fields_to_dataset(name="t", data_source=DS, sql_table="t", dialect=get_dialect(dialect), fields=[
        IntrospectedColumn(name=quoted_name(n, True) if q else n, type=DataType.INTEGER, quoted=q,
                           primary_key=(n, q) == key)
        for n, q in columns])


TWINS = (("id", False), ("foo", False), ("foo", True))


def reingested(stored: SlayerDataset, fresh: SlayerDataset, *, dialect: str) -> SlayerDataset:
    """``stored`` merged with ``fresh``; merging ``fresh`` into the result again changes nothing."""
    merged = _additive_merge_existing(persisted=stored, fresh=fresh, dialect=get_dialect(dialect)).merged
    again = _additive_merge_existing(persisted=merged, fresh=fresh, dialect=get_dialect(dialect))
    assert not again.has_changes, again
    return merged


@pytest.mark.parametrize("dialect", ["snowflake", "oracle"])
def test_reingest_adds_a_quoted_twin_beside_a_base_field(dialect: str) -> None:
    stored = live_table(dialect, ("id", False), ("foo", False))
    merged = reingested(stored, live_table(dialect, *TWINS), dialect=dialect)
    assert expressions(merged) == {"id": None, "foo": None, "foo_2": '"foo"'}


@pytest.mark.parametrize("dialect", ["snowflake", "oracle"])
def test_reingest_adds_a_folded_twin_beside_a_field_reading_the_quoted_one(dialect: str) -> None:
    stored = dataset(field("id"), field("x", expression='"foo"'))
    merged = reingested(stored, live_table(dialect, *TWINS), dialect=dialect)
    assert expressions(merged) == {"id": None, "x": '"foo"', "foo": None}


def test_a_derived_field_covers_only_the_column_its_name_denotes() -> None:
    stored = dataset(field("id"), field("foo", expression="id + 1"))
    merged = reingested(stored, live_table("snowflake", *TWINS), dialect="snowflake")
    assert expressions(merged) == {"id": None, "foo": "id + 1", "foo_2": '"foo"'}


def test_a_derived_field_named_like_a_live_column_covers_it() -> None:
    stored = dataset(field("id"), field("FOO", expression="id + 1"))
    merged = reingested(stored, live_table("snowflake", ("id", False), ("foo", False)), dialect="snowflake")
    assert expressions(merged) == {"id": None, "FOO": "id + 1"}


def test_a_renamed_base_field_does_not_cover_its_names_column() -> None:
    stored = dataset(field("id"), field("amount_col", expression="amount"))
    live = live_table("postgres", ("id", False), ("amount", False), ("amount_col", False))
    merged = reingested(stored, live, dialect="postgres")
    assert expressions(merged) == {"id": None, "amount_col": "amount", "amount_col_2": "amount_col"}


@pytest.mark.parametrize("dialect", ["snowflake", "oracle"])
@pytest.mark.parametrize(("stored", "key", "keyed"), [
    (dataset(field("id"), field("foo")), ("foo", True), ["foo_2"]),
    (dataset(field("id"), field("x", expression='"foo"')), ("foo", False), ["foo"]),
], ids=["key-on-quoted", "key-on-folded"])
def test_a_live_key_on_a_new_twin_keys_a_keyless_dataset(dialect: str, stored: SlayerDataset,
                                                         key: tuple[str, bool], keyed: list[str]) -> None:
    fresh = live_table(dialect, *TWINS, key=key)
    assert fresh.primary_key, fresh
    merged = _additive_merge_existing(persisted=stored, fresh=fresh, dialect=get_dialect(dialect)).merged
    assert merged.primary_key == keyed


@pytest.mark.parametrize("dialect", ["snowflake", "oracle"])
def test_a_lone_quoted_lower_case_column_keeps_its_quotes(dialect: str) -> None:
    model = _fields_to_dataset(name="lone", data_source=DS, sql_table="lone", dialect=get_dialect(dialect), fields=[
        IntrospectedColumn(name=quoted_name("foo", True), type=DataType.INTEGER, quoted=True)])
    assert expressions(model) == {"foo": '"foo"'}


async def test_an_imported_field_over_a_column_with_a_space(tmp_path: Path) -> None:
    ds = local_datasource(tmp_path, "duckdb", ('CREATE TABLE people (id INTEGER PRIMARY KEY, "First Name" VARCHAR)',
                                               "INSERT INTO people VALUES (1, 'Ann'), (2, 'Bob')"))
    doc = {"version": "0.3.0.dev0", "name": "hr", "datasets": [{"name": "people", "source": "people", "fields": [
        {"name": "id", "expression": {"sql": "id"}, "datatype": "Integer"},
        {"name": "First Name", "expression": {"sql": '"First Name"'}, "datatype": "String"}]}]}
    (tmp_path / "hr.yaml").write_text(yaml.safe_dump(doc, sort_keys=False))
    async with engine_over(ds, tmp_path) as (storage, engine):
        result = await import_osi(storage=storage, path=tmp_path / "hr.yaml", data_source=DS, engine=engine)
        assert result.refused == []
        assert [e for e in result.entries if e.kind in {"field_added", "not_evaluable"}] == []
        assert expressions(await must_get(storage, "people"))["First Name"] is None
        assert await values(engine, {"dimensions": ['people."First Name"']}) == ["Ann", "Bob"]


async def test_an_ingested_column_with_a_double_quote(tmp_path: Path) -> None:
    ds = local_datasource(tmp_path, "duckdb", ('CREATE TABLE t (id INTEGER PRIMARY KEY, "Weird""Q" INTEGER)',
                                               "INSERT INTO t VALUES (1, 1), (2, 2)"))
    async with engine_over(ds, tmp_path) as (storage, engine):
        await ingest(ds, storage)
        assert expressions(await must_get(storage, "t")) == {"id": None, 'Weird"Q': None}
        assert await numbers(engine, {"metrics": ['sum(t."Weird""Q")']}) == [3]
        await assert_reingest_changes_nothing(ds, storage, "t")
        assert await engine.validate_datasets(data_source=DS) == []


async def test_a_renamed_field_reads_its_column(tmp_path: Path) -> None:
    ds = local_datasource(tmp_path, "duckdb", ("CREATE TABLE t (id INTEGER PRIMARY KEY, _count INTEGER)",
                                               "INSERT INTO t VALUES (1, 2), (2, 3)"))
    async with engine_over(ds, tmp_path) as (storage, engine):
        await ingest(ds, storage)
        assert expressions(await must_get(storage, "t"))["count_col"] == "_count"
        assert await numbers(engine, {"metrics": ["sum(t.count_col)"]}) == [5]


# --------------------------------------------------------------------------- #
# A column field is stored in Ossie's spelling
# --------------------------------------------------------------------------- #
def stored_field(base: Path, name: str, *, dataset_name: str = "t") -> dict[str, Any]:
    (entry,) = [f for f in stored_dataset("yaml", base, dataset_name)["fields"] if f["name"] == name]
    return entry


async def assert_round_trip_writes_the_same_files(base: Path) -> None:
    before = texts("yaml", base)
    loaded = await must_get(reopen("yaml", base), "t")
    await reopen("yaml", base).save_dataset(loaded)
    assert texts("yaml", base) == before


async def test_a_hyphenated_column_field(tmp_path: Path) -> None:
    storage = await store_with_datasource("yaml", tmp_path)
    await storage.save_dataset(dataset(field("id"), field("a-b")))
    assert stored_field(tmp_path, "a-b") == {"name": "a-b", "expression": {"sql": '"a-b"'}, "datatype": "Integer"}
    assert expressions(await must_get(reopen("yaml", tmp_path), "t"))["a-b"] is None
    await assert_round_trip_writes_the_same_files(tmp_path)


async def test_a_column_field_with_a_space_is_stored_in_core(tmp_path: Path) -> None:
    storage = await store_with_datasource("yaml", tmp_path)
    await storage.save_dataset(dataset(field("id"), field("Unit Price")))
    stored = stored_field(tmp_path, "Unit Price")
    assert stored["expression"] == {"sql": '"Unit Price"'}
    assert "expression" not in ((slayer_entry(stored) or {}).get("field") or {})


async def test_an_ingested_column_field_with_a_space_is_stored_in_core(tmp_path: Path) -> None:
    ds = local_datasource(tmp_path, "duckdb", UNIT_PRICE_DUCK)
    async with engine_over(ds, tmp_path) as (storage, _):
        await ingest(ds, storage)
    stored = stored_field(tmp_path, "Unit Price")
    assert stored["expression"] == {"sql": '"Unit Price"'}
    assert "expression" not in ((slayer_entry(stored) or {}).get("field") or {})


async def test_with_no_known_database_only_a_plain_name_is_stored_bare(tmp_path: Path) -> None:
    storage = YAMLStorage(base_dir=str(tmp_path / "store"))
    await storage.save_dataset(dataset(*(field(n) for n in ("foo", "_foo2", "Foo2", "order", "a-b"))))
    stored = {f["name"]: f["expression"] for f in stored_dataset("yaml", tmp_path, "t")["fields"]}
    assert stored == {"foo": {"sql": "foo"}, "_foo2": {"sql": "_foo2"}, "Foo2": {"sql": "Foo2"},
                      "order": {"sql": '"order"'}, "a-b": {"sql": '"a-b"'}}


async def test_a_folded_dollar_sign_name_is_stored_in_its_folded_spelling(tmp_path: Path) -> None:
    storage = await store_with_datasource("yaml", tmp_path, ds_type="snowflake")
    await storage.save_dataset(dataset(field("id"), field("a$b")))
    assert stored_field(tmp_path, "a$b")["expression"] == {"sql": '"A$B"'}
    assert expressions(await must_get(reopen("yaml", tmp_path), "t"))["a$b"] is None


async def test_a_quoted_expression_that_is_not_the_fields_own_column_stays(tmp_path: Path) -> None:
    storage = await store_with_datasource("yaml", tmp_path, ds_type="snowflake")
    await storage.save_dataset(dataset(field("id"), field("foo", expression='"foo"')))
    loaded = await must_get(reopen("yaml", tmp_path), "t")
    assert expressions(loaded)["foo"] == '"foo"'
    sql = await _engine_generate(query=SlayerQuery.model_validate({"dimensions": ["t.foo"]}), dataset=loaded,
                                 dialect="snowflake")
    reads = columns_named(sql, dialect="snowflake", name="foo")
    assert reads, sql
    assert all(c.this.quoted for c in reads), sql


EARLIER = ('CREATE TABLE t (id INTEGER PRIMARY KEY, "a-b" INTEGER, "Unit Price" INTEGER)',
           "INSERT INTO t VALUES (1, 5, 3), (2, 7, 4)")


async def test_a_file_written_by_an_earlier_release(tmp_path: Path) -> None:
    ds = local_datasource(tmp_path, "duckdb", EARLIER)
    async with engine_over(ds, tmp_path) as (storage, engine):
        target = tmp_path / "store" / "semantic_models" / DS
        target.mkdir(parents=True, exist_ok=True)
        for path in EARLIER_RELEASE.iterdir():
            shutil.copy(path, target / path.name)
        loaded = await must_get(storage, "t")
        assert expressions(loaded) == {"id": None, "a-b": None, "Unit Price": None}
        assert await values(engine, {"metrics": ['sum(t."a-b")']}) == [12]
        assert await values(engine, {"metrics": ['sum(t."Unit Price")']}) == [7]
        await storage.save_dataset(loaded.model_copy(update={"description": "touched"}))
        stored = {f["name"]: f["expression"] for f in stored_dataset("yaml", tmp_path, "t")["fields"]}
        assert (stored["a-b"], stored["Unit Price"]) == ({"sql": '"a-b"'}, {"sql": '"Unit Price"'})


# --------------------------------------------------------------------------- #
# Drift compares a field's column by its name and exactness
# --------------------------------------------------------------------------- #
DRIFTING = ('CREATE TABLE t (id INTEGER PRIMARY KEY, "First Name" VARCHAR, "tax.rate" DOUBLE)',
            "INSERT INTO t VALUES (1, 'Ann', 0.1)")


async def test_non_plain_names_are_matched_and_dropped_by_name(tmp_path: Path) -> None:
    ds = local_datasource(tmp_path, "duckdb", DRIFTING)
    async with engine_over(ds, tmp_path) as (storage, engine):
        await ingest(ds, storage)
        assert set(expressions(await must_get(storage, "t"))) == {"id", "First Name", "tax.rate"}
        assert await engine.validate_datasets(data_source=DS) == []
    engine_factory.invalidate_engine(ds)
    seed(f"duckdb:///{ds.database}", ('ALTER TABLE t DROP COLUMN "First Name"',))
    async with engine_over(ds, tmp_path) as (storage, engine):
        entries = await engine.validate_datasets(data_source=DS)
        assert removed_fields(entries) == [("EditDatasetDelete", ["First Name"])]
        with pytest.raises(SchemaDriftError) as raised:
            await engine.execute({"dimensions": ['t."First Name"']})
        assert removed_fields(raised.value.to_delete) == [("EditDatasetDelete", ["First Name"])]
        assert await numbers(engine, {"metrics": ['avg(t."tax.rate")']}) == [0.1]
        assert removed_fields((await ingest(ds, storage)).to_delete) == [("EditDatasetDelete", ["First Name"])]


def removed_fields(entries: Sequence[Any]) -> list[tuple[str, list[str] | None]]:
    return [(type(e).__name__, e.remove.fields if isinstance(e, EditDatasetDelete) else None) for e in entries]
