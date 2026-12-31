"""Spec: models/stored-format › Each Ossie construct is stored as Ossie defines it.

Each construct runs through import → YAML / SQLite storage → load → unchanged save and an unrelated edit → export,
in a named document and in the datasource model (reached by re-importing a merged export whose other datasets belong
to no recorded document).
"""

from __future__ import annotations

import asyncio
import contextlib
import copy
from collections.abc import Callable
from pathlib import Path
from typing import Any

import duckdb
import pytest
import yaml
from pydantic import BaseModel, ConfigDict

from slayer.core import slayer_extension as ext
from slayer.core.enums import DataType
from slayer.core.format import NumberFormat, NumberFormatType
from slayer.core.models import DatasetMetric, DatasourceConfig, SlayerDataset
from slayer.core.ossie_content import AIContextObject
from slayer.core.ossie_expression import OSIExpression
from slayer.core.query import SetQuery, SlayerQuery
from slayer.osi.exporter import export_osi
from slayer.osi.importer import import_osi
from slayer.storage import document_mapping
from slayer.sql.ossie_dialects import expression_digest, source_digest
from slayer.storage.semantic_models import decompose
from tests._dev2698_fixtures import ai
from tests._engine_helpers import owned_query_engine
from tests._stored_format_fixtures import (
    DS, STORAGES, dataset_documents, link, make_storage, model_documents, recorded, reopen, slayer_entry, snapshot,
    stored_dataset, store_with_datasource, table_dataset, texts, upgrade_warning_names,
)

SALES = "sales"
SUPPORT = "support"
HOMES = ("document", "datasource")
SLAYER = "SLAYER"

SEED_SQL = (
    "CREATE TABLE orders (order_id VARCHAR, line INTEGER, code VARCHAR, region VARCHAR, period INTEGER, "
    "ordered_on DATE, shipped_on DATE, amount DECIMAL(10,2), at_time TIME, at_tz TIMESTAMPTZ, fx DOUBLE, "
    "status VARCHAR)",
    "INSERT INTO orders VALUES ('O1', 1, 'c1', 'n', 202401, DATE '2024-01-02', DATE '2024-01-03', 10.5, "
    "TIME '10:00:00', TIMESTAMPTZ '2024-01-02 10:00:00+00', 1.0, 'open')",
    "CREATE TABLE customers (code VARCHAR, segment VARCHAR)",
    "INSERT INTO customers VALUES ('c1', 'b2b')",
    "CREATE TABLE tickets (ticket_id VARCHAR)",
    "INSERT INTO tickets VALUES ('T1')",
)


def seed(db: Path) -> None:
    with contextlib.closing(duckdb.connect(str(db))) as con:
        for statement in SEED_SQL:
            con.execute(statement)


def _f(name: str, sql: str | None = None, *, datatype: str | None = "String", **extra: Any) -> dict[str, Any]:
    out: dict[str, Any] = {"name": name, "expression": {"sql": sql or name}}
    if datatype is not None:
        out["datatype"] = datatype
    return {**out, **extra}


ORDERS: dict[str, Any] = {
    "name": "orders",
    "source": "seed.main.orders",
    "primary_key": ["order_id", "line"],
    "unique_keys": [["order_id", "line"], ["code", "region"]],
    "description": "Order lines.",
    "ai_context": {"instructions": "One row per order line.", "synonyms": ["sales orders"]},
    "nonportable_extensions": [{"vendor_name": "SNOWFLAKE", "data": {"cluster_by": ["order_id"]}}],
    "fields": [
        _f("order_id", label="Order", ai_context="The order id.",
           nonportable_extensions=[{"vendor_name": "SNOWFLAKE", "data": {"masking_policy": "pii"}}]),
        _f("line", datatype="Integer"),
        _f("code"),
        _f("region", ai_context={"synonyms": ["area"]}),
        _f("period", datatype="Integer", dimension={"is_time": True}),
        _f("ordered_on", datatype="Date", dimension={"is_time": False}),
        _f("shipped_on", datatype="Date"),
        {"name": "amount", "datatype": "Decimal", "expression": {"nonportable_dialects": [
            {"dialect": "ANSI_SQL", "expression": "amount"},
            {"dialect": "BIGQUERY", "expression": "SAFE_CAST(amount AS NUMERIC)"}]}},
        _f("at_time", datatype="Time"),
        _f("at_tz", datatype="DateTimeTz"),
        {"name": "fx", "datatype": "Float", "expression": {"nonportable_dialects": [
            {"dialect": "SNOWFLAKE", "expression": "TRY_TO_DOUBLE(fx)"}]}},
        _f("running_total", "SUM(amount) OVER (ORDER BY ordered_on)", datatype="Float"),
    ],
    "metrics": [{"name": "total", "expression": {"sql": "SUM(amount)"}, "ai_context": "Gross revenue.",
                 "nonportable_extensions": [{"vendor_name": "DBT", "data": {"meta": {"owner": "finance"}}}]}],
}
CUSTOMERS: dict[str, Any] = {
    "name": "customers", "source": "SELECT code, segment FROM customers", "primary_key": ["code"],
    "fields": [_f("code"), _f("segment")],
}
TICKETS: dict[str, Any] = {"name": "tickets", "source": "tickets", "fields": [_f("ticket_id")]}
RELATIONSHIP: dict[str, Any] = {
    "name": "orders_to_customers", "from": "orders", "to": "customers", "from_columns": ["code"],
    "to_columns": ["code"], "ai_context": "Each line's buyer.",
    "nonportable_extensions": [{"vendor_name": "DBT", "data": {"tests": ["relationships"]}}],
}
MODEL_METRIC: dict[str, Any] = {"name": "revenue_per_customer",
                                "expression": {"sql": "SUM(orders.amount) / COUNT(DISTINCT customers.code)"},
                                "ai_context": {"synonyms": ["ARPU"]}}

SALES_DOC: dict[str, Any] = {
    "version": "0.3.0.dev0", "name": SALES, "ai_context": "Sales model.",
    "nonportable_extensions": [{"vendor_name": "DBT", "data": {"project": "jaffle"}}],
    "datasets": [ORDERS, CUSTOMERS], "relationships": [RELATIONSHIP], "metrics": [MODEL_METRIC],
}
#: A merged export of datasource ``shop`` recording only ``support``: ``orders`` and ``customers`` belong to no recorded
#: document, so a re-import puts them in the datasource model.
MERGED_DOC: dict[str, Any] = {
    "version": "0.3.0.dev0", "name": DS,
    "datasets": [ORDERS, CUSTOMERS, TICKETS], "relationships": [RELATIONSHIP],
    "nonportable_extensions": [{"vendor_name": SLAYER, "data": {
        "version": 3, "kind": "semantic_model", "entity": DS, "documents": [{"name": SUPPORT, "datasets": ["tickets"]}],
    }}],
}


class Flow(BaseModel):
    """What one import → store → save → export run produced."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    imported: dict[str, Any]
    saved: dict[str, Any]
    exported: dict[str, Any]


def _view(kind: str, base: Path, *, model: str) -> dict[str, Any]:
    """Model ``model``'s stored content as one flat document: its datasets resolved from inline or dataset documents."""
    doc = model_documents(kind, base).get(model)
    assert doc is not None, f"model {model!r} is not stored; models: {sorted(model_documents(kind, base))}"
    return {**doc, "datasets": [stored_dataset(kind, base, e["name"]) for e in doc["datasets"]]}


async def _run_flow(*, home: str, kind: str, base: Path) -> Flow:
    db = base / "seed.duckdb"
    seed(db)
    storage = make_storage(kind, base)
    source = base / "import.yaml"
    source.write_text(yaml.safe_dump(SALES_DOC if home == "document" else MERGED_DOC, sort_keys=False),
                      encoding="utf-8")
    model = SALES if home == "document" else DS
    async with owned_query_engine(storage=storage, datasources=[
            DatasourceConfig(name=DS, type="duckdb", database=str(db))]) as engine:
        await import_osi(storage=storage, path=source, data_source=DS, engine=engine)
        imported = _view(kind, base, model=model)
        for name in ("orders", "customers"):
            loaded = await storage.get_dataset(name, data_source=DS)
            assert loaded is not None, name
            await storage.save_dataset(loaded)
        orders = await storage.get_dataset("orders", data_source=DS)
        assert orders is not None
        await storage.save_dataset(orders.model_copy(update={"description": "Order lines, edited."}))
        saved = _view(kind, base, model=model)
        exported = (await export_osi(engine=engine, datasource=DS)).document
    return Flow(imported=imported, saved=saved, exported=exported)


_FLOWS: dict[tuple[str, str], Flow | BaseException] = {}


@pytest.fixture(scope="module")
def flow_root(tmp_path_factory: pytest.TempPathFactory) -> Path:
    return tmp_path_factory.mktemp("construct_flows")


def flow(*, home: str, kind: str, root: Path) -> Flow:
    """The cached run for ``(home, kind)``; its failure re-raised in every test that reads it."""
    key = (home, kind)
    if key not in _FLOWS:
        base = root / f"{home}-{kind}"
        base.mkdir()
        try:
            _FLOWS[key] = asyncio.run(_run_flow(home=home, kind=kind, base=base))
        except Exception as exc:  # noqa: BLE001 — re-raised per test, so each fails rather than errors
            _FLOWS[key] = exc
    result = _FLOWS[key]
    if isinstance(result, BaseException):
        raise result
    return result


# --------------------------------------------------------------------------- #
# Construct accessors over a flat document view
# --------------------------------------------------------------------------- #
def _ds(doc: dict[str, Any], name: str) -> dict[str, Any]:
    hits = [d for d in doc["datasets"] if d["name"] == name]
    assert len(hits) == 1, f"dataset {name!r}: {[d['name'] for d in doc['datasets']]}"
    return hits[0]


def _field(doc: dict[str, Any], dataset: str, name: str) -> dict[str, Any]:
    hits = [f for f in _ds(doc, dataset).get("fields") or [] if f["name"] == name]
    assert len(hits) == 1, f"field {dataset}.{name}"
    return hits[0]


def _metric(doc: dict[str, Any], dataset: str, name: str) -> dict[str, Any]:
    hits = [m for m in _ds(doc, dataset).get("metrics") or [] if m["name"] == name]
    assert len(hits) == 1, f"metric {dataset}.{name}"
    return hits[0]


def _relationship(doc: dict[str, Any], name: str) -> dict[str, Any]:
    hits = [r for r in doc.get("relationships") or [] if r["name"] == name]
    assert len(hits) == 1, f"relationship {name!r}"
    return hits[0]


def _foreign(entity: dict[str, Any]) -> list[dict[str, Any]]:
    """``entity``'s non-portable extension entries of every vendor but SLayer's."""
    return [e for e in entity.get("nonportable_extensions") or [] if e.get("vendor_name") != SLAYER]


def _dimension(field: dict[str, Any]) -> Any:
    return field.get("dimension", "<absent>")


Getter = Callable[[dict[str, Any]], Any]

#: ``(id, accessor)``; the accessor reads the construct from a flat document holding ``orders`` and ``customers``.
DATASET_CONSTRUCTS: list[tuple[str, Getter]] = [
    ("source-table", lambda d: _ds(d, "orders")["source"]),
    ("source-query", lambda d: _ds(d, "customers")["source"]),
    ("composite-primary-key", lambda d: _ds(d, "orders")["primary_key"]),
    ("multi-field-unique-keys", lambda d: _ds(d, "orders").get("unique_keys")),
    ("dataset-extension", lambda d: _foreign(_ds(d, "orders"))),
    ("field-extension", lambda d: _foreign(_field(d, "orders", "order_id"))),
    ("metric-extension", lambda d: _foreign(_metric(d, "orders", "total"))),
    ("relationship-extension", lambda d: _foreign(_relationship(d, "orders_to_customers"))),
    ("dataset-ai-context", lambda d: _ds(d, "orders").get("ai_context")),
    ("field-ai-context-string", lambda d: _field(d, "orders", "order_id").get("ai_context")),
    ("field-ai-context-object", lambda d: _field(d, "orders", "region").get("ai_context")),
    ("metric-ai-context", lambda d: _metric(d, "orders", "total").get("ai_context")),
    ("relationship-ai-context", lambda d: _relationship(d, "orders_to_customers").get("ai_context")),
    ("is-time-true", lambda d: _dimension(_field(d, "orders", "period"))),
    ("is-time-false", lambda d: _dimension(_field(d, "orders", "ordered_on"))),
    ("is-time-unset", lambda d: _dimension(_field(d, "orders", "shipped_on"))),
    ("foreign-dialect-beside-a-runnable-one", lambda d: _field(d, "orders", "amount")["expression"]),
    ("foreign-dialect-only", lambda d: _field(d, "orders", "fx")["expression"]),
    ("decimal", lambda d: _field(d, "orders", "amount").get("datatype")),
    ("time", lambda d: _field(d, "orders", "at_time").get("datatype")),
    ("datetimetz", lambda d: _field(d, "orders", "at_tz").get("datatype")),
    ("field-label", lambda d: _field(d, "orders", "order_id").get("label")),
    ("unevaluable-field", lambda d: _field(d, "orders", "running_total")["expression"]),
]
_ORIGINAL = {"datasets": [ORDERS, CUSTOMERS], "relationships": [RELATIONSHIP]}


@pytest.mark.parametrize("kind", STORAGES)
@pytest.mark.parametrize("home", HOMES)
@pytest.mark.parametrize(("construct", "get"), DATASET_CONSTRUCTS, ids=[c for c, _ in DATASET_CONSTRUCTS])
def test_each_construct_is_stored_as_written(flow_root: Path, home: str, kind: str, construct: str,
                                             get: Getter) -> None:
    run = flow(home=home, kind=kind, root=flow_root)
    expected = get(_ORIGINAL)
    assert get(run.imported) == expected, construct
    assert get(run.saved) == expected, construct


@pytest.mark.parametrize("kind", STORAGES)
@pytest.mark.parametrize("home", HOMES)
@pytest.mark.parametrize(("construct", "get"), DATASET_CONSTRUCTS, ids=[c for c, _ in DATASET_CONSTRUCTS])
def test_each_construct_exports_as_imported(flow_root: Path, home: str, kind: str, construct: str,
                                            get: Getter) -> None:
    run = flow(home=home, kind=kind, root=flow_root)
    assert get(run.exported) == get(_ORIGINAL), construct


@pytest.mark.parametrize("kind", STORAGES)
@pytest.mark.parametrize("home", HOMES)
def test_constructs_survive_a_round_trip(flow_root: Path, home: str, kind: str) -> None:
    """Spec scenario: Constructs survive a round trip."""
    run = flow(home=home, kind=kind, root=flow_root)
    for construct, get in DATASET_CONSTRUCTS:
        assert get(run.exported) == get(_ORIGINAL), construct


@pytest.mark.parametrize("kind", STORAGES)
@pytest.mark.parametrize(("key", "expected"), [
    ("ai_context", SALES_DOC["ai_context"]), ("nonportable_extensions", SALES_DOC["nonportable_extensions"])],
    ids=["ai-context", "extensions"])
def test_model_level_constructs_are_stored_as_written(flow_root: Path, kind: str, key: str, expected: Any) -> None:
    run = flow(home="document", kind=kind, root=flow_root)
    assert run.imported.get(key) == expected
    assert run.saved.get(key) == expected
    assert run.exported.get(key) == expected


@pytest.mark.parametrize("kind", STORAGES)
def test_a_model_scoped_metrics_constructs_are_stored_as_written(flow_root: Path, kind: str) -> None:
    run = flow(home="document", kind=kind, root=flow_root)
    for doc in (run.imported, run.saved, run.exported):
        [stored] = [m for m in doc.get("metrics") or [] if m["name"] == MODEL_METRIC["name"]]
        assert stored == MODEL_METRIC


@pytest.mark.parametrize("kind", STORAGES)
def test_datasource_model_datasets_are_dataset_documents_in_ossie_core(flow_root: Path, kind: str) -> None:
    run = flow(home="datasource", kind=kind, root=flow_root)
    orders = _ds(run.saved, "orders")
    assert orders["primary_key"] == ["order_id", "line"]
    assert orders["unique_keys"] == ORDERS["unique_keys"]
    assert orders["ai_context"] == ORDERS["ai_context"]
    assert slayer_entry(orders) is None or "unique_keys" not in str(slayer_entry(orders))
    assert all(not f.get("primary_key") for f in orders["fields"])


# --------------------------------------------------------------------------- #
# A metric's label is its core display_name
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("kind", STORAGES)
@pytest.mark.parametrize("home", HOMES)
async def test_a_metric_label_is_stored_as_its_display_name(tmp_path: Path, home: str, kind: str) -> None:
    db = tmp_path / "seed.duckdb"
    seed(db)
    storage = make_storage(kind, tmp_path)
    source = tmp_path / "import.yaml"
    source.write_text(yaml.safe_dump(SALES_DOC if home == "document" else MERGED_DOC, sort_keys=False),
                      encoding="utf-8")
    async with owned_query_engine(storage=storage, datasources=[
            DatasourceConfig(name=DS, type="duckdb", database=str(db))]) as engine:
        await import_osi(storage=storage, path=source, data_source=DS, engine=engine)
        orders = await storage.get_dataset("orders", data_source=DS)
        assert orders is not None
        metrics = [m.model_copy(update={"label": "Total revenue"}) if m.name == "total" else m for m in orders.metrics]
        await storage.save_dataset(orders.model_copy(update={"metrics": metrics}))
        [stored] = [m for m in stored_dataset(kind, tmp_path, "orders").get("metrics") or [] if m["name"] == "total"]
        assert stored["display_name"] == "Total revenue"
        assert "label" not in ((slayer_entry(stored) or {}).get("metric") or {})
        reloaded = await reopen(kind, tmp_path).get_dataset("orders", data_source=DS)
        assert reloaded is not None
        assert {m.name: m.label for m in reloaded.metrics}["total"] == "Total revenue"
        exported = (await export_osi(engine=engine, datasource=DS)).document
        [out] = [m for m in _ds(exported, "orders").get("metrics") or [] if m["name"] == "total"]
        assert out["display_name"] == "Total revenue"
        assert "label" not in ((slayer_entry(out) or {}).get("metric") or {})


# --------------------------------------------------------------------------- #
# A load's derived dialect entry is never stored
# --------------------------------------------------------------------------- #
SNOWFLAKE_ONLY = {"nonportable_dialects": [{"dialect": "SNOWFLAKE", "expression": "TRY_TO_DOUBLE(fx)"}]}


@pytest.mark.parametrize("kind", STORAGES)
@pytest.mark.parametrize("home", HOMES)
async def test_a_loads_derived_dialect_entry_is_not_stored(tmp_path: Path, home: str, kind: str) -> None:
    """Spec scenario: A load's derived dialect entry is not stored."""
    db = tmp_path / "seed.duckdb"
    seed(db)
    storage = make_storage(kind, tmp_path)
    source = tmp_path / "import.yaml"
    source.write_text(yaml.safe_dump(SALES_DOC if home == "document" else MERGED_DOC, sort_keys=False),
                      encoding="utf-8")
    async with owned_query_engine(storage=storage, datasources=[
            DatasourceConfig(name=DS, type="duckdb", database=str(db))]):
        await import_osi(storage=storage, path=source, data_source=DS)
        orders = await storage.get_dataset("orders", data_source=DS)
        assert orders is not None
        fields = [f.model_copy(update={"description": "FX rate."}) if f.name == "fx" else f for f in orders.fields]
        await storage.save_dataset(orders.model_copy(update={"fields": fields}))
    [stored] = [f for f in stored_dataset(kind, tmp_path, "orders")["fields"] if f["name"] == "fx"]
    assert stored["expression"] == SNOWFLAKE_ONLY
    assert stored.get("description") == "FX rate."
    payload = slayer_entry(stored) or {}
    content = payload.get("field") or {}
    assert content.get("expression") is None, payload
    assert content.get("sql") is None, payload


# --------------------------------------------------------------------------- #
# The SLAYER payload shape
# --------------------------------------------------------------------------- #
_COMMON = {"version", "kind", "entity", "fingerprint"}
_DATASET_KEYS = _COMMON | {"source", "hidden", "access_tags", "default_time_dimension", "meta", "aggregations",
                           "fields", "metrics", "relationships", "enforced_keys"}
_SOURCE_KEYS = {"sql_table", "source_kind", "sql", "filters", "source_queries", "query_variables"}


def _check_dataset_payload(payload: dict[str, Any] | None, *, entity: str) -> dict[str, Any]:
    assert payload is not None
    assert set(payload) <= _DATASET_KEYS, set(payload) - _DATASET_KEYS
    assert (payload["version"], payload["kind"], payload["entity"]) == (4, "dataset", entity)
    assert isinstance(payload["fingerprint"], str)
    assert payload["fingerprint"]
    assert set(payload.get("source") or {}) <= _SOURCE_KEYS
    return payload


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_datasource_model_datasets_slayer_entry_has_the_frozen_shape(tmp_path: Path, kind: str) -> None:
    storage = make_storage(kind, tmp_path)
    await storage.save_datasource(DatasourceConfig(name=DS, type="duckdb", database=str(tmp_path / "absent.duckdb")))
    await storage.save_dataset(table_dataset("orders", fields=["id", "status"], filters=["status <> 'test'"],
                                             hidden=True), _validate=False)
    stored = stored_dataset(kind, tmp_path, "orders")
    payload = _check_dataset_payload(slayer_entry(stored), entity="orders")
    assert payload["hidden"] is True
    assert payload["source"]["filters"] == ["status <> 'test'"]
    assert stored["source"] == "orders"


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_filtered_column_field_loads_as_written(tmp_path: Path, kind: str) -> None:
    storage = make_storage(kind, tmp_path)
    await storage.save_datasource(DatasourceConfig(name=DS, type="duckdb", database=str(tmp_path / "absent.duckdb")))
    written = table_dataset("orders", fields=["id", "amount", "status"])
    written.fields[1] = written.fields[1].model_copy(update={"filter": "status = 'paid'"})
    await storage.save_dataset(written, _validate=False)
    loaded = await reopen(kind, tmp_path).get_dataset("orders", data_source=DS)
    assert loaded is not None
    amount = loaded.get_field("amount")
    assert amount is not None
    assert (amount.expression, amount.filter) == (None, "status = 'paid'")


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_query_backed_datasets_core_source_is_its_name(tmp_path: Path, kind: str) -> None:
    storage = make_storage(kind, tmp_path)
    await storage.save_datasource(DatasourceConfig(name=DS, type="duckdb", database=str(tmp_path / "absent.duckdb")))
    await storage.save_dataset(table_dataset("orders", fields=["id", "status"]), _validate=False)
    backed = table_dataset("open_orders", fields=["id"]).model_copy(update={
        "source": None, "source_queries": [{"population": "orders", "dimensions": ["orders.id"]}]})
    await storage.save_dataset(backed, _validate=False)
    stored = stored_dataset(kind, tmp_path, "open_orders")
    assert stored["source"] == "open_orders"
    payload = _check_dataset_payload(slayer_entry(stored), entity="open_orders")
    assert payload["source"]["source_queries"]


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_query_backed_datasets_declared_field_is_stored_with_its_expression(tmp_path: Path, kind: str) -> None:
    db = tmp_path / "seed.duckdb"
    seed(db)
    storage = make_storage(kind, tmp_path)
    async with owned_query_engine(storage=storage, datasources=[
            DatasourceConfig(name=DS, type="duckdb", database=str(db))]) as engine:
        await storage.save_dataset(SlayerDataset.model_validate({
            "name": "orders", "data_source": DS, "source": "orders",
            "fields": [{"name": "region", "datatype": "String"}, {"name": "amount", "datatype": "Decimal"}]}),
            _validate=False)
        await engine.save_dataset(SlayerDataset.model_validate({
            "name": "by_region", "data_source": DS,
            "source_queries": [{"population": "orders", "dimensions": ["orders.region"],
                                "metrics": ["sum(orders.amount)"]}],
            "fields": [{"name": "double", "expression": "amount_sum * 2", "datatype": "Float"}]}))
    stored = {f["name"]: f["expression"] for f in stored_dataset(kind, tmp_path, "by_region")["fields"]}
    assert stored == {"region": {"sql": "region"}, "amount_sum": {"sql": "amount_sum"},
                      "double": {"sql": "amount_sum * 2"}}
    loaded = await reopen(kind, tmp_path).get_dataset("by_region", data_source=DS)
    assert loaded is not None
    assert {f.name: f.expression for f in loaded.fields} == {"region": None, "amount_sum": None,
                                                             "double": "amount_sum * 2"}
    assert {f.name: f.datatype for f in loaded.fields} == {"region": DataType.STRING, "amount_sum": DataType.DECIMAL,
                                                           "double": DataType.FLOAT}


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_set_query_stage_is_stored_unversioned_and_loads_as_one(tmp_path: Path, kind: str) -> None:
    storage = make_storage(kind, tmp_path)
    await storage.save_datasource(DatasourceConfig(name=DS, type="duckdb", database=str(tmp_path / "absent.duckdb")))
    await storage.save_dataset(table_dataset("orders", fields=["id"]), _validate=False)
    union = {"operation": "union", "inputs": ["low", "high"]}
    backed = table_dataset("both", fields=["id"]).model_copy(update={"source": None, "source_queries": [
        *(SlayerQuery.model_validate({"name": n, "population": "orders", "dimensions": ["orders.id"]})
          for n in ("low", "high")),
        SetQuery.model_validate(union)]})
    await storage.save_dataset(backed, _validate=False)
    stored = _check_dataset_payload(slayer_entry(stored_dataset(kind, tmp_path, "both")), entity="both")
    assert stored["source"]["source_queries"][-1] == union
    loaded = await reopen(kind, tmp_path).get_dataset("both", data_source=DS)
    assert loaded is not None
    assert loaded.source_queries == backed.source_queries


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_field_slayer_entry_has_the_frozen_shape(tmp_path: Path, kind: str) -> None:
    storage = make_storage(kind, tmp_path)
    await storage.save_datasource(DatasourceConfig(name=DS, type="duckdb", database=str(tmp_path / "absent.duckdb")))
    dataset = table_dataset("orders", fields=["id", "amount"])
    fields = [f.model_copy(update={"hidden": True, "format": NumberFormat(type=NumberFormatType.CURRENCY)})
              if f.name == "amount" else f for f in dataset.fields]
    await storage.save_dataset(dataset.model_copy(update={"fields": fields}), _validate=False)
    [amount] = [f for f in stored_dataset(kind, tmp_path, "orders")["fields"] if f["name"] == "amount"]
    payload = slayer_entry(amount)
    assert payload is not None
    assert set(payload) <= _COMMON | {"field"}
    assert (payload["version"], payload["kind"], payload["entity"]) == (4, "field", "amount")
    assert "hidden" not in payload["field"]
    assert payload["field"]["format"]["type"] == "currency"
    assert amount["extended_metadata"] == {"hidden": True}


# --------------------------------------------------------------------------- #
# A document without SLAYER entries reads as current
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("kind", STORAGES)
async def test_a_datasource_model_without_slayer_entries_reads_as_current(tmp_path: Path, kind: str) -> None:
    db = tmp_path / "seed.duckdb"
    seed(db)
    storage = make_storage(kind, tmp_path)
    source = tmp_path / "import.yaml"
    plain = copy.deepcopy(MERGED_DOC)
    plain["datasets"] = [CUSTOMERS, TICKETS]
    plain["relationships"] = []
    source.write_text(yaml.safe_dump(plain, sort_keys=False), encoding="utf-8")
    async with owned_query_engine(storage=storage, datasources=[
            DatasourceConfig(name=DS, type="duckdb", database=str(db))]):
        await import_osi(storage=storage, path=source, data_source=DS)
    assert all(slayer_entry(d["dataset"]) is None for d in dataset_documents(kind, tmp_path).values())
    assert stored_dataset(kind, tmp_path, "customers")["source"] == CUSTOMERS["source"]
    before = texts(kind, tmp_path)
    files = snapshot(tmp_path)
    with recorded() as record:
        loaded, errs = await reopen(kind, tmp_path).load_datasets(data_source=DS)
    assert {d.name for d in loaded} >= {"customers", "tickets"}
    assert errs == []
    assert upgrade_warning_names(record) == []
    assert texts(kind, tmp_path) == before
    assert snapshot(tmp_path) == files


# --------------------------------------------------------------------------- #
# Core holds what the export renders
# --------------------------------------------------------------------------- #
@pytest.mark.parametrize("kind", STORAGES)
async def test_a_field_edited_into_slayer_only_content_leaves_core(tmp_path: Path, kind: str) -> None:
    storage = make_storage(kind, tmp_path)
    await storage.save_datasource(DatasourceConfig(name=DS, type="duckdb", database=str(tmp_path / "absent.duckdb")))
    await storage.save_dataset(table_dataset("customers", fields=["code", "segment"], primary_key=["code"]))
    orders = table_dataset("orders", fields=["id", "code", "seg"], primary_key=["id"]).model_copy(update={
        "relationships": [link("customers", from_columns=["code"], to_columns=["code"])]})
    await storage.save_dataset(orders)
    assert "seg" in [f["name"] for f in stored_dataset(kind, tmp_path, "orders")["fields"]]
    loaded = await storage.get_dataset("orders", data_source=DS)
    assert loaded is not None
    joined = [f.model_copy(update={"expression": "customers.segment"}) if f.name == "seg" else f for f in loaded.fields]
    await storage.save_dataset(loaded.model_copy(update={"fields": joined}))
    assert "seg" not in [f["name"] for f in stored_dataset(kind, tmp_path, "orders")["fields"]]
    reloaded = await reopen(kind, tmp_path).get_dataset("orders", data_source=DS)
    assert reloaded is not None
    assert (reloaded.get_field("seg") or loaded.fields[0]).expression == "customers.segment"


# --------------------------------------------------------------------------- #
# Core is derived: every save of a dataset re-renders what SLayer defined
# --------------------------------------------------------------------------- #
def _text(entity: dict[str, Any]) -> str:
    """An entity's core expression text: its portable SQL, else its dialect entries'."""
    expression = entity["expression"]
    return expression.get("sql") or " ".join(d["expression"] for d in expression.get("nonportable_dialects") or [])


def _stored_field(kind: str, base: Path, name: str) -> dict[str, Any]:
    [found] = [f for f in stored_dataset(kind, base, "orders")["fields"] if f["name"] == name]
    return found


def _stored_metric(kind: str, base: Path, name: str) -> dict[str, Any]:
    [found] = [m for m in stored_dataset(kind, base, "orders").get("metrics") or [] if m["name"] == name]
    return found


async def _saved_orders(kind: str, base: Path, **updates: Any):
    storage = await store_with_datasource(kind, base)
    await storage.save_dataset(table_dataset("orders", fields=["id", "amount", "discount", "status"]).model_copy(
        update=updates), _validate=False)
    loaded = await storage.get_dataset("orders", data_source=DS)
    assert loaded is not None
    return storage, loaded


def _with_field(dataset: Any, name: str, **update: Any) -> Any:
    return dataset.model_copy(update={"fields": [f.model_copy(update=update) if f.name == name else f
                                                 for f in dataset.fields]})


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_filter_edit_rewrites_the_fields_core_mask(tmp_path: Path, kind: str) -> None:
    base = table_dataset("orders", fields=["id", "amount", "discount", "status"])
    storage, loaded = await _saved_orders(kind, tmp_path, fields=_with_field(base, "amount",
                                                                           filter="status = 'paid'").fields)
    assert "'paid'" in _text(_stored_field(kind, tmp_path, "amount"))
    await storage.save_dataset(_with_field(loaded, "amount", filter="status = 'done'"), _validate=False)
    text = _text(_stored_field(kind, tmp_path, "amount"))
    assert "'done'" in text
    assert "'paid'" not in text
    reloaded = await reopen(kind, tmp_path).get_dataset("orders", data_source=DS)
    assert reloaded is not None
    amount = reloaded.get_field("amount")
    assert amount is not None
    assert (amount.expression, amount.filter) == (None, "status = 'done'")


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_field_edit_rewrites_the_core_of_a_field_reading_it(tmp_path: Path, kind: str) -> None:
    base = table_dataset("orders", fields=["id", "amount", "discount", "status", "gross", "net"])
    fields = _with_field(_with_field(base, "gross", expression="amount * 2"), "net",
                         expression="orders.gross - discount").fields
    storage, loaded = await _saved_orders(kind, tmp_path, fields=fields)
    assert "amount * 2" in _text(_stored_field(kind, tmp_path, "net"))
    await storage.save_dataset(_with_field(loaded, "gross", expression="amount * 3"), _validate=False)
    text = _text(_stored_field(kind, tmp_path, "net"))
    assert "amount * 3" in text
    assert "amount * 2" not in text
    reloaded = await reopen(kind, tmp_path).get_dataset("orders", data_source=DS)
    assert reloaded is not None
    net = reloaded.get_field("net")
    assert net is not None
    assert net.expression == "orders.gross - discount"


@pytest.mark.parametrize("kind", STORAGES)
async def test_retyping_a_field_rewrites_the_core_of_an_unchanged_metric_over_it(tmp_path: Path, kind: str) -> None:
    base = table_dataset("orders", fields=["id", "flag"])
    storage, loaded = await _saved_orders(
        kind, tmp_path, fields=_with_field(base, "flag", datatype=DataType.INTEGER).fields,
        metrics=[DatasetMetric(name="flagged", expression="sum(flag)")])
    before = _text(_stored_metric(kind, tmp_path, "flagged"))
    assert "CAST" not in before.upper()
    await storage.save_dataset(_with_field(loaded, "flag", datatype=DataType.BOOLEAN), _validate=False)
    after = _text(_stored_metric(kind, tmp_path, "flagged"))
    assert "CAST" in after.upper(), after
    reloaded = await reopen(kind, tmp_path).get_dataset("orders", data_source=DS)
    assert reloaded is not None
    assert [m.expression for m in reloaded.metrics] == ["sum(flag)"]


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_metric_saved_in_the_rendered_spelling_has_no_slayer_entry(tmp_path: Path, kind: str) -> None:
    base = table_dataset("orders", fields=["id", "amount"])
    await _saved_orders(kind, tmp_path, fields=_with_field(base, "amount", datatype=DataType.FLOAT).fields,
                        metrics=[DatasetMetric(name="total", expression="SUM(amount)")])
    stored = _stored_metric(kind, tmp_path, "total")
    assert stored["expression"] == {"sql": "SUM(amount)"}
    assert slayer_entry(stored) is None


THIRD_PARTY_DOC: dict[str, Any] = {
    "version": "0.3.0.dev0", "name": SALES,
    "datasets": [{
        "name": "orders", "source": "orders",
        "fields": [_f("id"), _f("amount", datatype="Float"), _f("doubled", "amount  *  2", datatype="Float")],
        "metrics": [{"name": "total", "expression": {"sql": "sum( amount )"}}],
    }],
}


@pytest.mark.parametrize("kind", STORAGES)
async def test_an_unrelated_edit_leaves_third_party_text_as_written(tmp_path: Path, kind: str) -> None:
    storage = await store_with_datasource(kind, tmp_path)
    await storage.save_semantic_model_text(data_source=DS, name=SALES,
                                           text=yaml.safe_dump(THIRD_PARTY_DOC, sort_keys=False))
    loaded = await storage.get_dataset("orders", data_source=DS)
    assert loaded is not None
    await storage.save_dataset(_with_field(loaded, "id", description="The order."), _validate=False)
    assert _stored_field(kind, tmp_path, "id").get("description") == "The order."
    assert _stored_field(kind, tmp_path, "doubled")["expression"] == {"sql": "amount  *  2"}
    total = _stored_metric(kind, tmp_path, "total")
    assert total["expression"] == {"sql": "sum( amount )"}
    assert slayer_entry(total) is None


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_slayer_only_edit_of_a_third_party_metric_derives_its_core(tmp_path: Path, kind: str) -> None:
    doc = copy.deepcopy(THIRD_PARTY_DOC)
    doc["datasets"][0]["fields"].append(_f("flag", datatype="Boolean"))
    doc["datasets"][0]["metrics"] = [{"name": "flagged", "expression": {"sql": "sum(flag)"}}]
    storage = await store_with_datasource(kind, tmp_path)
    await storage.save_semantic_model_text(data_source=DS, name=SALES, text=yaml.safe_dump(doc, sort_keys=False))
    loaded = await storage.get_dataset("orders", data_source=DS)
    assert loaded is not None
    owned = [m.model_copy(update={"meta": {"owner": "finance"}}) for m in loaded.metrics]
    await storage.save_dataset(loaded.model_copy(update={"metrics": owned}), _validate=False)
    stored = _stored_metric(kind, tmp_path, "flagged")
    assert "CAST" in _text(stored).upper(), stored
    payload = slayer_entry(stored)
    assert payload is not None
    assert payload["metric"]["expression"] == "sum(flag)"


# --------------------------------------------------------------------------- #
# A dataset that fails to build never hides its model's others
# --------------------------------------------------------------------------- #
def _metric_entry(*, name: str, dataset: str, expression: str, core: str) -> dict[str, Any]:
    payload = ext.MetricPayload(entity=name, dataset=dataset, metric=DatasetMetric(name=name, expression=expression))
    return ext.encode(payload, ossie=expression_digest(OSIExpression.model_validate({"sql": core})))


def test_a_failed_datasets_restored_metrics_do_not_fail_the_model() -> None:
    broken = ext.encode(ext.DatasetPayload(entity="orders", source=ext.SourceStructure(
        source_queries=[{"no_such_key": 1}])), ossie=source_digest("orders", reader="duckdb"))
    doc = {"version": "0.3.0.dev0", "name": SALES, "datasets": [
        {"name": "orders", "source": "orders", "fields": [_f("id"), _f("amount", datatype="Float")],
         "metrics": [{"name": "total", "expression": {"sql": "SUM(amount)"}, "nonportable_extensions": [
             _metric_entry(name="total", dataset="orders", expression="sum(amount)", core="SUM(amount)")]}],
         "nonportable_extensions": [broken]},
        {"name": "customers", "source": "customers", "fields": [_f("code")],
         "metrics": [{"name": "orders_n", "expression": {"sql": "COUNT(*)"}, "nonportable_extensions": [
             _metric_entry(name="orders_n", dataset="orders", expression="count(*)", core="COUNT(*)")]}]}]}
    found = decompose(text=yaml.safe_dump(doc, sort_keys=False), name=SALES, data_source=DS, ds_type="duckdb",
                      granularities=[])
    assert [name for name, _ in found.failed] == ["orders"]
    [customers] = found.datasets
    assert [(m.name, m.expression) for m in customers.metrics] == [("orders_n", "COUNT(*)")]


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_stash_that_is_no_list_reads_as_empty(tmp_path: Path, kind: str) -> None:
    entry = ext.encode(ext.FieldPayload(entity="code", field=ext.FieldContent(
        meta={"osi_nonportable_extensions": 5, "owner": "x"})), ossie=expression_digest(OSIExpression(sql="code")))
    doc = {"version": "0.3.0.dev0", "name": SALES, "datasets": [
        {"name": "orders", "source": "orders", "fields": [_f("code", nonportable_extensions=[entry])]}]}
    storage = await store_with_datasource(kind, tmp_path)
    await storage.save_semantic_model_text(data_source=DS, name=SALES, text=yaml.safe_dump(doc, sort_keys=False))
    loaded = await storage.get_dataset("orders", data_source=DS)
    assert loaded is not None
    code = loaded.get_field("code")
    assert code is not None
    assert not code.nonportable_extensions
    assert code.meta == {"owner": "x"}


@pytest.mark.parametrize("kind", STORAGES)
async def test_slayer_only_members_keep_their_ossie_content(tmp_path: Path, kind: str) -> None:
    storage = await store_with_datasource(kind, tmp_path)
    await storage.save_dataset(table_dataset("customers", fields=["code", "segment"], primary_key=["code"]))
    orders = table_dataset("orders", fields=["id", "code", "seg"], primary_key=["id"]).model_copy(update={
        "relationships": [link("customers", from_columns=["code"], to_columns=["code"])],
        "metrics": [DatasetMetric(name="running", expression="cumsum(count(*))", ai_context="Running count.")]})
    context = AIContextObject(synonyms=["tier"])
    await storage.save_dataset(_with_field(orders, "seg", expression="customers.segment", ai_context=context),
                               _validate=False)
    stored = stored_dataset(kind, tmp_path, "orders")
    assert "seg" not in [f["name"] for f in stored["fields"]]
    assert "running" not in [m["name"] for m in stored.get("metrics") or []]
    loaded = await reopen(kind, tmp_path).get_dataset("orders", data_source=DS)
    assert loaded is not None
    seg = loaded.get_field("seg")
    assert seg is not None
    assert ai(seg) == {"synonyms": ["tier"]}
    assert "osi_ai_context" not in (seg.meta or {})
    assert [ai(m) for m in loaded.metrics] == ["Running count."]
    assert all("osi_ai_context" not in (m.meta or {}) for m in loaded.metrics)


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_key_field_leaving_core_takes_its_key_out_of_core(tmp_path: Path, kind: str) -> None:
    storage = await store_with_datasource(kind, tmp_path)
    await storage.save_dataset(table_dataset("customers", fields=["code", "segment"], primary_key=["code"]))
    orders = table_dataset("orders", fields=["id", "code", "seg"], primary_key=["id"]).model_copy(update={
        "relationships": [link("customers", from_columns=["code"], to_columns=["code"])]})
    await storage.save_dataset(orders.model_copy(update={"unique_keys": [["seg"]]}), _validate=False)
    assert stored_dataset(kind, tmp_path, "orders").get("unique_keys") == [["seg"]]
    loaded = await storage.get_dataset("orders", data_source=DS)
    assert loaded is not None
    await storage.save_dataset(_with_field(loaded, "seg", expression="customers.segment"), _validate=False)
    stored = stored_dataset(kind, tmp_path, "orders")
    assert "seg" not in [f["name"] for f in stored["fields"]]
    assert not stored.get("unique_keys")
    assert stored["primary_key"] == ["id"]
    assert (slayer_entry(stored) or {}).get("unique_keys") == [["seg"]]
    reloaded = await reopen(kind, tmp_path).get_dataset("orders", data_source=DS)
    assert reloaded is not None
    assert reloaded.unique_keys == [["seg"]]


@pytest.mark.parametrize("kind", STORAGES)
async def test_a_save_checks_each_trial_edit_once(tmp_path: Path, kind: str, monkeypatch: pytest.MonkeyPatch) -> None:
    storage = await store_with_datasource(kind, tmp_path)
    fields = ["id", *(f"f{i}" for i in range(6))]
    await storage.save_dataset(table_dataset("orders", fields=fields), _validate=False)
    loaded = await storage.get_dataset("orders", data_source=DS)
    assert loaded is not None
    checked: list[int] = []
    real = document_mapping.ossie_validity_errors
    monkeypatch.setattr(document_mapping, "ossie_validity_errors", lambda doc: checked.append(1) or real(doc))
    trials: list[int] = []
    real_try = document_mapping._Writer._try
    monkeypatch.setattr(document_mapping._Writer, "_try", lambda self, apply: trials.append(1) or real_try(self, apply))
    described = [f.model_copy(update={"description": f"The {f.name}."}) for f in loaded.fields]
    await storage.save_dataset(loaded.model_copy(update={"fields": described}), _validate=False)
    assert len(trials) >= len(fields)
    assert len(checked) <= len(trials) + 1
