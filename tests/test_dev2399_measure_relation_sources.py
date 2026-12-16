"""Measure-relation sources against a stub BigQuery catalog: load warnings, the source form, discovery, binding and
the rule-9 checks (Ossie Metric Scoping rules 7–9).

Spec: compatibility/measure-relation-sources; models/semantic-model-documents › Entities SLayer cannot evaluate yet
still load, A source that is neither a name nor a query is refused.
"""

from __future__ import annotations

from collections import OrderedDict
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any

import pytest
import yaml
from sqlglot.dialects.dialect import Dialect

from slayer.core.enums import DataType
from slayer.core.errors import AggArgumentError, StoredDocumentLoadError, UnevaluableEntityError
from slayer.core.errors import DatasetFilterCycleError
from slayer.core.field_expression import DialectEntry, ExpressionObject
from slayer.core.models import DatasetField, DatasetMetric, DatasetRelationship, DatasourceConfig, SlayerDataset
from slayer.inspect.service import InspectService
from slayer.sql.dialects import dialect_for_ds_type
from slayer.sql import ossie_source
from slayer.sql.ossie_source import measure_relation_of, parse_source
from slayer.storage.yaml_storage import YAMLStorage
from tests._dev2243_fixtures import DS as DUCK_DS
from tests._dev2243_fixtures import document_engine, metric, place_document, store_document
from tests._dev2394_fixtures import source_measures_text
from tests._dev2399_fixtures import (
    ACCEPTED_FORM, COMPLIANCE_PAGE, DS, GRAPH, MEASURE, MEASURE_REASON, REVENUE, SOURCE, bq_datasource,
    catalog_engine, dialect_name, dry_sql, errors_name, graph_document, native_orders,
)

#: Every datasource type: the bare-call refusal holds on each.
ALL_TYPES = ("athena", "bigquery", "clickhouse", "databricks", "duckdb", "mariadb", "motherduck", "mysql", "oracle",
             "postgres", "presto", "redshift", "snowflake", "spark", "sqlite", "sqlserver", "trino")
BARE_CALL = f"GRAPH_EXPAND('{GRAPH}')"
REVENUE_Q = {"population": "orders", "dimensions": ["orders.Orders_region"], "metrics": ["orders.revenue"]}


def _source_error() -> type[Exception]:
    return errors_name("DatasetSourceError")


def _read_error() -> type[Exception]:
    return errors_name("MeasureReadError")


async def _warning(engine: Any, name: str = "revenue", *, dataset: str = "orders", data_source: str = DS) -> str:
    stored = await engine.storage.get_dataset(dataset, data_source=data_source)
    assert stored is not None
    return next(m for m in stored.metrics if m.name == name).load_warning or ""


# --------------------------------------------------------------------------- #
# A source that is neither a name nor a query
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("ds_type", ALL_TYPES)
@pytest.mark.parametrize("source", [BARE_CALL, "my_tvf(1, 2)", "  FLATTEN(input => x)  ", "my_tvf('select')",
                                    "my_tvf('a', 'it''s select * from x')"])
def test_parse_source_refuses_a_bare_call_on_every_dialect(ds_type: str, source: str) -> None:
    dialect = dialect_for_ds_type(ds_type)
    with pytest.raises(_source_error()) as info:
        parse_source(source, dialect=dialect)
    message = str(info.value)
    assert source.strip() in message
    assert f"SELECT * FROM {source.strip()}" in message


#: The datasource types whose string literals take a backslash escape.
BACKSLASH_TYPES = tuple(t for t in ALL_TYPES if "\\" in Dialect.get_or_raise(
    dialect_for_ds_type(t).sqlglot_name).tokenizer_class.STRING_ESCAPES)


@pytest.mark.parametrize("ds_type", BACKSLASH_TYPES)
def test_a_backslash_escaped_quote_stays_inside_its_literal(ds_type: str) -> None:
    dialect = dialect_for_ds_type(ds_type)
    with pytest.raises(_source_error()):
        parse_source(r"my_tvf('it\'s select * from x')", dialect=dialect)


@pytest.mark.parametrize("source", ["my_tvf('''it's select''')", 'my_tvf("""a "b" select""")'])
def test_a_bigquery_triple_quoted_literal_is_one_literal(source: str) -> None:
    dialect = dialect_for_ds_type("bigquery")
    with pytest.raises(_source_error()):
        parse_source(source, dialect=dialect)


@pytest.mark.parametrize("ds_type", ALL_TYPES)
def test_names_and_queries_still_parse(ds_type: str) -> None:
    dialect = dialect_for_ds_type(ds_type)
    table = parse_source("db.sales.orders", dialect=dialect)
    query = parse_source(SOURCE, dialect=dialect)
    assert (table.is_query, table.table, table.schema_name, table.database) == (False, "orders", "sales", "db")
    assert (query.is_query, query.query) == (True, SOURCE)


@pytest.mark.parametrize("ds_type", ALL_TYPES)
@pytest.mark.parametrize("source", ["VALUES (1, 2)", "values (1, 'a'), (2, 'b')"])
def test_a_values_source_is_a_query_not_a_bare_call(ds_type: str, source: str) -> None:
    parsed = parse_source(source, dialect=dialect_for_ds_type(ds_type))
    assert (parsed.is_query, parsed.query) == (True, source)


def test_a_quoted_name_holding_parentheses_is_still_a_name() -> None:
    parsed = parse_source('sales."orders(2024)"', dialect=dialect_for_ds_type("postgres"))
    assert (parsed.is_query, parsed.table) == (False, "orders(2024)")


def test_the_source_verdicts_kept_are_bounded(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(ossie_source, "_RELATIONS", OrderedDict())
    monkeypatch.setattr(ossie_source, "_RELATIONS_CACHE_SIZE", 2)
    dialect = dialect_for_ds_type("bigquery")
    sources = [f"SELECT * FROM GRAPH_EXPAND('ds.g{i}')" for i in range(3)]
    for source in sources:
        measure_relation_of(native_orders(sql=source), dialect=dialect)
    assert [key[1] for key in ossie_source._RELATIONS] == sources[1:]


async def test_a_bare_table_function_source_is_refused_at_store(tmp_path: Path) -> None:
    """Spec scenario: A bare table-function source is refused."""
    storage = YAMLStorage(base_dir=str(tmp_path / "store"))
    await storage.save_datasource(bq_datasource())
    text = graph_document(source=BARE_CALL)
    with pytest.raises(_source_error()) as info:
        await store_document(storage, text, data_source=DS)
    message = str(info.value)
    assert "orders" in message
    assert BARE_CALL in message
    assert f"SELECT * FROM {BARE_CALL}" in message


#: Document writes besides the text store, each storing ``text`` as document ``graph``.
DOCUMENT_WRITES: dict[str, Callable[[YAMLStorage, str], Awaitable[None]]] = {
    "adopt": lambda s, text: s.adopt_semantic_model(data_source=DS, name="graph", text=text, replacing=[]),
    "split": lambda s, text: s.store_split_model(data_source=DS, document=yaml.safe_load(text)),
}


@pytest.mark.parametrize("write", sorted(DOCUMENT_WRITES))
async def test_every_document_write_refuses_a_bare_table_function_source(tmp_path: Path, write: str) -> None:
    storage = YAMLStorage(base_dir=str(tmp_path / "store"))
    await storage.save_datasource(bq_datasource())
    store, text = DOCUMENT_WRITES[write], graph_document(source=BARE_CALL)
    with pytest.raises(_source_error()) as info:
        await store(storage, text)
    assert BARE_CALL in str(info.value)
    assert await storage.list_semantic_models(data_source=DS) == []


async def test_a_hand_placed_bare_table_function_source_fails_to_load(tmp_path: Path) -> None:
    storage = YAMLStorage(base_dir=str(tmp_path / "store"))
    await storage.save_datasource(bq_datasource())
    place_document(tmp_path, graph_document(source=BARE_CALL), name="graph", data_source=DS)
    with pytest.raises(StoredDocumentLoadError) as info:
        await storage.get_dataset("orders", data_source=DS)
    assert isinstance(info.value.__cause__, _source_error())
    assert "orders" in str(info.value)
    assert f"SELECT * FROM {BARE_CALL}" in str(info.value)


async def test_names_and_queries_still_load() -> None:
    """Spec scenario: Names and queries still load."""
    table_doc = graph_document(source="db.sales.orders", metrics=[metric("paid", "SUM(Orders_amount)")])
    async with catalog_engine(documents=(table_doc,)) as (engine, _):
        table = await engine.storage.get_dataset("orders", data_source=DS)
    async with catalog_engine(documents=(graph_document(),)) as (engine, _):
        query = await engine.storage.get_dataset("orders", data_source=DS)
    assert table is not None
    assert query is not None
    assert (table.source_table(), table.source_query()) == ("db.sales.orders", None)
    assert (query.source_table(), query.source_query()) == (None, SOURCE)


# --------------------------------------------------------------------------- #
# Load warnings: supported and unsupported sources
# --------------------------------------------------------------------------- #
async def test_a_graph_expand_source_metric_loads_without_a_warning() -> None:
    """Spec scenario: A GRAPH_EXPAND source evaluates its source measure (load; values are live)."""
    async with catalog_engine(documents=(graph_document(),)) as (engine, clients):
        assert await _warning(engine) == ""
    assert all(c.described == [] for c in clients)


async def test_another_engine_refuses_with_its_name() -> None:
    """Spec scenario: Another engine refuses with its name."""
    snowflake = DatasourceConfig(name="sf", type="snowflake", connection_string="snowflake://u:p@acct/db/sch")
    doc = graph_document(source="db.sch.revenue_view", metrics=[metric("revenue", "AGG(source.total_revenue)")])
    async with catalog_engine(documents=(doc,), datasource=snowflake) as (engine, clients):
        warning = await _warning(engine, data_source="sf")
        with pytest.raises(UnevaluableEntityError) as info:
            await engine.execute({"population": "orders", "metrics": ["orders.revenue"]})
    assert "Snowflake" in warning, warning
    assert COMPLIANCE_PAGE in warning, warning
    assert "revenue" in str(info.value)
    assert "Snowflake" in str(info.value)
    assert all(c.executed == [] for c in clients)


async def test_duckdb_names_itself_in_the_warning_and_the_error() -> None:
    """Spec scenario (modified): A source-measure metric loads and fails only when read."""
    async with document_engine(documents=(source_measures_text(),)) as engine:
        warning = await _warning(engine, "revenue_total", data_source=DUCK_DS)
        with pytest.raises(UnevaluableEntityError) as info:
            await engine.execute({"population": "orders", "metrics": ["orders.revenue_total"]})
    assert MEASURE_REASON in warning, warning
    assert "DuckDB" in warning, warning
    assert "DuckDB" in str(info.value)


async def test_a_bigquery_table_source_refuses() -> None:
    """Spec scenario: A BigQuery table source refuses."""
    doc = graph_document(source="ds.orders", metrics=[metric("revenue", "AGG(source.amount)")])
    async with catalog_engine(documents=(doc,)) as (engine, _):
        warning = await _warning(engine)
        before = await engine.storage.get_semantic_model_text("graph", DS)
        stored = await engine.storage.get_dataset("orders", data_source=DS)
        assert stored is not None
        added = stored.model_copy(update={"metrics": [
            *stored.metrics, DatasetMetric(name="revenue2", expression="AGG(source.amount)")]})
        with pytest.raises(UnevaluableEntityError) as info:
            await engine.save_dataset(added)
        after = await engine.storage.get_semantic_model_text("graph", DS)
    assert "GRAPH_EXPAND" in warning, warning
    assert ACCEPTED_FORM in warning, warning
    assert "revenue2" in str(info.value)
    assert "GRAPH_EXPAND" in str(info.value)
    assert after == before


@pytest.mark.parametrize(("source", "deviation"), [
    (f"{SOURCE} WHERE Orders_amount > 15", "WHERE"),
    (f"SELECT * FROM GRAPH_EXPAND('{GRAPH}', flatten_results => FALSE)", "flatten_results => FALSE"),
], ids=["filtered", "unflattened"])
async def test_a_deviating_graph_expand_source_refuses(source: str, deviation: str) -> None:
    """Spec scenarios: A filtered GRAPH_EXPAND source refuses with the accepted form; Unflattened results refuse."""
    async with catalog_engine(documents=(graph_document(source=source),)) as (engine, clients):
        warning = await _warning(engine)
        with pytest.raises(UnevaluableEntityError) as info:
            await engine.execute({"population": "orders", "metrics": ["orders.revenue"]})
    assert deviation in warning, warning
    assert ACCEPTED_FORM in warning, warning
    assert "revenue" in str(info.value)
    assert deviation in str(info.value)
    assert all(c.executed == [] for c in clients)


async def test_a_query_backed_dataset_is_not_a_measure_relation() -> None:
    stage = SlayerDataset.model_validate({
        "name": "staged", "data_source": DS,
        "source_queries": [{"population": "orders", "dimensions": ["orders.Orders_region"]}],
        "metrics": [{"name": "r", "expression": "AGG(source.Orders_total_revenue)"}]})
    async with catalog_engine(documents=(graph_document(),)) as (engine, clients):
        with pytest.raises(UnevaluableEntityError, match=MEASURE_REASON):
            await engine.save_dataset(stage)
    assert all(c.described == [] for c in clients)


# --------------------------------------------------------------------------- #
# Discovery
# --------------------------------------------------------------------------- #
def _relation(**kwargs: Any) -> Any:
    return dialect_name("MeasureRelation")(graph=GRAPH, **kwargs)


TWO_MEASURES = [metric("revenue", REVENUE), metric("order_count", "AGG(source.Orders_order_count)")]


async def test_the_catalog_is_read_once_per_query_and_reused() -> None:
    query = {"population": "orders", "dimensions": ["orders.Orders_region"],
             "metrics": ["orders.revenue", "orders.order_count"]}
    async with catalog_engine(documents=(graph_document(metrics=TWO_MEASURES),)) as (engine, clients):
        await dry_sql(engine, query)
        await dry_sql(engine, query)
    assert [r for c in clients for r in c.described] == [_relation()]


async def test_each_start_node_is_its_own_catalog_read() -> None:
    other = native_orders(sql=f"SELECT * FROM GRAPH_EXPAND('{GRAPH}', start_node => 'Orders')").model_copy(
        update={"name": "orders2"})
    async with catalog_engine(documents=(graph_document(),), datasets=(other,)) as (engine, clients):
        await dry_sql(engine, REVENUE_Q)
        await dry_sql(engine, {"population": "orders2", "metrics": ["orders2.revenue"]})
    assert sorted((r.graph, r.start_node or "") for c in clients for r in c.described) == [
        (GRAPH, ""), (GRAPH, "Orders")]


async def test_a_query_without_source_measures_reads_no_catalog() -> None:
    doc = graph_document(metrics=[metric("revenue", REVENUE), metric("n", "COUNT(*)")])
    async with catalog_engine(documents=(doc,)) as (engine, clients):
        await dry_sql(engine, {"population": "orders", "metrics": ["orders.n"]})
    assert all(c.described == [] for c in clients)


async def test_a_failed_catalog_read_fails_the_query() -> None:
    """Spec scenario: A failed catalog read fails the query."""
    async with catalog_engine(documents=(graph_document(),), fail=True) as (engine, clients):
        with pytest.raises(errors_name("MeasureCatalogError")) as info:
            await engine.execute(REVENUE_Q)
    assert DS in str(info.value)
    assert GRAPH in str(info.value)
    assert all(c.executed == [] for c in clients)


async def test_a_failed_catalog_read_keeps_an_unrelated_planning_error() -> None:
    query = {**REVENUE_Q, "dimensions": ["orders.nope"]}
    async with catalog_engine(documents=(graph_document(),), fail=True) as (engine, clients):
        with pytest.raises(errors_name("UnknownReferenceError")) as info:
            await engine.execute(query)
    assert "orders.nope" in str(info.value)
    assert [r for c in clients for r in c.described] == [_relation()]
    assert all(c.executed == [] for c in clients)


async def test_the_metric_type_comes_from_the_catalog() -> None:
    """Spec scenario: The metric's type comes from the catalog (planning and SLayer SQL discovery)."""
    query = {"population": "orders", "metrics": ["orders.revenue", "orders.order_count"]}
    text = "SELECT AGG(revenue) AS r, AGG(order_count) AS c FROM graph.orders"
    async with catalog_engine(documents=(graph_document(metrics=TWO_MEASURES),)) as (engine, _):
        planned = await engine.planned_column_types(query, data_source=DS)
        described = await engine.describe_slayer_sql(text, data_source=DS)
    assert planned == [DataType.FLOAT, DataType.INTEGER]
    assert [c.datatype for c in described] == [DataType.FLOAT, DataType.INTEGER]


async def _inspected_revenue(*, fail: bool) -> str:
    async with catalog_engine(documents=(graph_document(),), fail=fail) as (engine, _):
        service = InspectService(storage=engine.storage, engine=engine)
        return await service.inspect(reference=f"{DS}.orders.revenue", entity_type="metric", compact=False)


async def test_inspect_shows_the_catalog_type_of_a_source_measure_metric() -> None:
    """Spec scenario: The metric's type comes from the catalog (inspect)."""
    shown = await _inspected_revenue(fail=False)
    assert f"Type: {DataType.FLOAT.value}" in shown
    assert "Warning" not in shown


async def test_inspect_warns_when_the_catalog_cannot_be_read() -> None:
    shown = await _inspected_revenue(fail=True)
    assert "Type: " not in shown
    assert "> Warning: Metric 'revenue' is shown without its type" in shown
    assert GRAPH in shown


# --------------------------------------------------------------------------- #
# Binding and Ossie rule 9
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("spelling", [MEASURE.lower(), MEASURE.upper(), f'"{MEASURE.lower()}"'])
async def test_a_measure_spelled_in_another_case_evaluates(spelling: str) -> None:
    """BigQuery resolves a measure's name ignoring case, quoted or not (probed live)."""
    dataset = native_orders(metrics=[("revenue", f"AGG(source.{spelling})")])
    async with catalog_engine() as (engine, clients):
        await engine.save_dataset(dataset)
        await engine.execute({"population": "orders", "metrics": ["orders.revenue"]})
    [sql] = [q for c in clients for q in c.executed if "AGG(" in q]
    assert MEASURE.casefold() in sql.casefold()


async def test_agg_of_a_non_measure_is_refused_at_save() -> None:
    """Spec scenario: AGG of a non-measure column is refused."""
    async with catalog_engine(datasets=(native_orders(),)) as (engine, _):
        bad = native_orders(metrics=[("revenue", REVENUE), ("bad", "AGG(source.Orders_amount)")])
        with pytest.raises(AggArgumentError) as info:
            await engine.save_dataset(bad)
        stored = await engine.storage.get_dataset("orders", data_source=DS)
    assert "bad" in str(info.value)
    assert "Orders_amount" in str(info.value)
    assert stored is not None
    assert "bad" not in {m.name for m in stored.metrics}


async def test_a_native_graph_expand_dataset_saves() -> None:
    async with catalog_engine() as (engine, clients):
        await engine.save_dataset(native_orders())
        stored = await engine.storage.get_dataset("orders", data_source=DS)
    assert stored is not None
    assert [m.name for m in stored.metrics] == ["revenue"]
    assert [r for c in clients for r in c.described] == [_relation()]


async def test_an_unreachable_catalog_at_save_defers_the_check() -> None:
    """Spec scenario: An unreachable catalog at save defers the check."""
    bad = native_orders(metrics=[("bad", "AGG(source.Orders_amount)")])
    async with catalog_engine(fail=True) as (engine, clients):
        await engine.save_dataset(bad)
        stored = await engine.storage.get_dataset("orders", data_source=DS)
        assert [r for c in clients for r in c.described] == [_relation()]
        for client in clients:
            client.fail = False
        with pytest.raises(AggArgumentError) as info:
            await engine.execute({"population": "orders", "metrics": ["orders.bad"]})
    assert stored is not None
    assert [m.name for m in stored.metrics] == ["bad"]
    assert "bad" in str(info.value)
    assert "Orders_amount" in str(info.value)


async def test_a_save_without_a_client_skips_the_live_check(tmp_path: Path) -> None:
    storage = YAMLStorage(base_dir=str(tmp_path / "store"))
    await storage.save_datasource(bq_datasource())
    await storage.save_dataset(native_orders(metrics=[("bad", "AGG(source.Orders_amount)")]))
    stored = await storage.get_dataset("orders", data_source=DS)
    assert stored is not None
    assert [m.name for m in stored.metrics] == ["bad"]


def _with_field(name: str, expression: str, **extra: Any) -> SlayerDataset:
    base = native_orders()
    return base.model_copy(update={"fields": [*base.fields, DatasetField(name=name, expression=expression, **extra)]})


def _with_filtered(name: str, expression: str) -> SlayerDataset:
    """``orders`` with field ``name`` over ``expression`` whose own ``filter`` reads the measure."""
    return _with_field(name, expression, datatype=DataType.FLOAT, filter=f"{MEASURE} > 0")


def _measure_column(**extra: Any) -> DatasetField:
    return DatasetField(name=MEASURE, expression=MEASURE, datatype=DataType.FLOAT, **extra)


def _bigquery_native(name: str, text: str) -> SlayerDataset:
    """``native_orders`` plus field ``name`` defined only by its BigQuery-native ``text``."""
    field = DatasetField(name=name, datatype=DataType.FLOAT, expression=ExpressionObject(
        nonportable_dialects=[DialectEntry(dialect="BIGQUERY", expression=text)]))
    return native_orders(fields=[*native_orders().fields, field])


#: (case id, the dataset, what the error names besides the measure).
SAVED_READERS: list[tuple[str, SlayerDataset, str]] = [
    ("field", _with_field("rev", MEASURE), "rev"),
    ("expression", _with_field("rev", f"{MEASURE} * 2"), "rev"),
    ("derived_field", _with_field("rev", MEASURE).model_copy(update={"fields": [
        *_with_field("rev", MEASURE).fields, DatasetField(name="rev2", expression="orders.rev * 2")]}), "rev"),
    ("filter", native_orders(filters=[f"{MEASURE} > 100"]), f"{MEASURE} > 100"),
    ("physical_field_filter", _with_filtered("paid", "Orders_amount"), "paid"),
    ("derived_field_filter", _with_filtered("paid", "Orders_amount * 2"), "paid"),
    # Native text is read in the datasource's dialect: BigQuery's backticks quote an identifier.
    ("backtick_filter", native_orders(filters=[f"`{MEASURE}` > 100"]), f"`{MEASURE}` > 100"),
    ("backtick_field", _bigquery_native("rev", f"`{MEASURE}` * 2"), "rev"),
    ("metric", native_orders(metrics=[("s", f"SUM(source.{MEASURE})")]), "s"),
    ("metric_outside_agg", native_orders(metrics=[("t", f"{REVENUE} + MAX(source.{MEASURE})")]), "t"),
    ("primary_key", native_orders(fields=[*native_orders().fields, _measure_column(primary_key=True)]), MEASURE),
    ("unique_key", native_orders(fields=[*native_orders().fields, _measure_column(unique=True)]), MEASURE),
    ("join_key", native_orders(fields=[*native_orders().fields, _measure_column()], relationships=[
        DatasetRelationship(to="teams", from_columns=[MEASURE], to_columns=["region"])]), MEASURE),
    ("default_time_dimension", native_orders(fields=[*native_orders().fields, DatasetField(
        name="rev_day", expression=f"CAST({MEASURE} AS DATE)", datatype=DataType.DATE)],
        default_time_dimension="rev_day"), "rev_day"),
]


@pytest.mark.parametrize(("dataset", "entity"), [(d, e) for _, d, e in SAVED_READERS],
                         ids=[i for i, _, _ in SAVED_READERS])
async def test_a_read_of_a_measure_outside_agg_is_refused_at_save(dataset: SlayerDataset, entity: str) -> None:
    """Spec scenarios: A field reading a measure is refused; A dataset filter reading a measure is refused; A metric
    reading a measure outside AGG is refused (and every other reader kind)."""
    async with catalog_engine() as (engine, _):
        with pytest.raises(_read_error()) as info:
            await engine.save_dataset(dataset)
        stored = await engine.storage.get_dataset("orders", data_source=DS)
    assert entity in str(info.value)
    assert MEASURE in str(info.value)
    assert stored is None


async def test_a_join_key_named_like_a_measure_but_reading_another_column_saves() -> None:
    teams = SlayerDataset(name="teams", source="ds.teams", data_source=DS, fields=[
        DatasetField(name=n, expression=n, datatype=DataType.STRING) for n in ("region", "member")])
    key = DatasetField(name=MEASURE, expression="Orders_region", datatype=DataType.STRING)
    orders = native_orders(fields=[*native_orders().fields, key], relationships=[
        DatasetRelationship(to="teams", from_columns=[MEASURE], to_columns=["region"])])
    async with catalog_engine(datasets=(teams,)) as (engine, _):
        await engine.save_dataset(orders)
        stored = await engine.storage.get_dataset("orders", data_source=DS)
    assert stored is not None
    assert [r.from_columns for r in stored.relationships] == [[MEASURE]]


async def test_a_document_field_reading_a_measure_is_refused() -> None:
    """Spec scenario: A field reading a measure is refused (a dataset tool on a document)."""
    async with catalog_engine(documents=(graph_document(),)) as (engine, _):
        stored = await engine.storage.get_dataset("orders", data_source=DS)
        assert stored is not None
        edited = stored.model_copy(update={"fields": [*stored.fields, DatasetField(name="rev", expression=MEASURE)]})
        with pytest.raises(_read_error()) as info:
            await engine.save_dataset(edited)
    assert "rev" in str(info.value)
    assert MEASURE in str(info.value)


#: Datasets stored unchecked, and a query reading through the reader each holds.
QUERIED_READERS: list[tuple[str, SlayerDataset, dict[str, Any]]] = [
    ("field", _with_field("rev", MEASURE), {"population": "orders", "dimensions": ["orders.rev"]}),
    ("derived_field", _with_field("rev", MEASURE).model_copy(update={"fields": [
        *_with_field("rev", MEASURE).fields, DatasetField(name="rev2", expression="orders.rev * 2")]}),
     {"population": "orders", "dimensions": ["orders.rev2"]}),
    ("filter", native_orders(filters=[f"{MEASURE} > 100"]), REVENUE_Q),
    ("physical_field_filter", _with_filtered("paid", "Orders_amount"),
     {"population": "orders", "metrics": ["sum(orders.paid)"]}),
    ("derived_field_filter", _with_filtered("paid", "Orders_amount * 2"),
     {"population": "orders", "metrics": ["sum(orders.paid)"]}),
    ("backtick_filter", native_orders(filters=[f"`{MEASURE}` > 100"]), REVENUE_Q),
    ("backtick_field", _bigquery_native("rev", f"`{MEASURE}` * 2"), {"population": "orders", "dimensions": ["orders.rev"]}),
    ("metric", native_orders(metrics=[("s", f"SUM(source.{MEASURE})")]),
     {"population": "orders", "metrics": ["orders.s"]}),
    ("default_time_dimension", native_orders(fields=[*native_orders().fields, DatasetField(
        name="rev_day", expression=f"CAST({MEASURE} AS DATE)", datatype=DataType.DATE)], default_time_dimension="rev_day"),
     {"population": "orders", "metrics": ["cumsum(orders.revenue)"],
      "time_dimensions": [{"field": "orders.rev_day", "granularity": "month"}]}),
]


@pytest.mark.parametrize(("dataset", "query"), [(d, q) for _, d, q in QUERIED_READERS],
                         ids=[i for i, _, _ in QUERIED_READERS])
async def test_a_read_of_a_measure_outside_agg_is_refused_at_query_time(dataset: SlayerDataset,
                                                                        query: dict[str, Any]) -> None:
    async with catalog_engine(datasets=(dataset,)) as (engine, clients):
        with pytest.raises(_read_error()) as info:
            await engine.execute(query)
    assert MEASURE in str(info.value)
    assert all(c.executed == [] for c in clients)


async def test_a_backtick_filter_reading_its_own_windowed_field_is_a_cycle_at_save() -> None:
    dataset = _bigquery_native("rk", "ROW_NUMBER() OVER (ORDER BY Orders_amount)").model_copy(
        update={"filters": ["`orders`.`rk` > 1"]})
    async with catalog_engine() as (engine, _):
        with pytest.raises(DatasetFilterCycleError) as info:
            await engine.save_dataset(dataset)
        stored = await engine.storage.get_dataset("orders", data_source=DS)
    assert "rk" in str(info.value)
    assert stored is None


async def test_a_measure_named_as_a_query_dimension_is_refused() -> None:
    async with catalog_engine(datasets=(native_orders(),)) as (engine, _):
        with pytest.raises((_read_error(), errors_name("UnknownReferenceError"))) as info:
            await engine.execute({"population": "orders", "dimensions": [f"orders.{MEASURE}"]})
    assert MEASURE in str(info.value)


async def test_an_ordinary_source_column_keeps_its_reader() -> None:
    """Spec scenario: An ordinary source column keeps its meaning (binding; values are live)."""
    doc = graph_document(metrics=[metric("paid", "SUM(source.Orders_amount)"), metric("revenue", REVENUE)])
    async with catalog_engine(documents=(doc,)) as (engine, _):
        sql = await dry_sql(engine, {"population": "orders", "dimensions": ["orders.Orders_region"],
                                     "metrics": ["orders.paid", "orders.revenue"]})
    assert "Orders_amount" in sql
    assert "'Orders_amount'" not in sql, sql


DISTINCT_AGG = native_orders(metrics=[("d", f"AGG(DISTINCT source.{MEASURE})")])


async def test_agg_distinct_of_a_source_measure_is_refused_at_save() -> None:
    async with catalog_engine() as (engine, _):
        with pytest.raises((AggArgumentError, _read_error())) as info:
            await engine.save_dataset(DISTINCT_AGG)
    assert "DISTINCT" in str(info.value)
    assert MEASURE in str(info.value)


async def test_agg_distinct_of_a_source_measure_is_refused_at_query_time() -> None:
    async with catalog_engine(datasets=(DISTINCT_AGG,)) as (engine, clients):
        with pytest.raises((AggArgumentError, _read_error())) as info:
            await engine.execute({"population": "orders", "metrics": ["orders.d"]})
    assert "DISTINCT" in str(info.value)
    assert MEASURE in str(info.value)
    assert all(c.executed == [] for c in clients)
