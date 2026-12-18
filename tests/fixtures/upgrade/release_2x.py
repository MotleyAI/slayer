"""The 2.x upgrade corpora's shared writer; each ``v2_*_0/generate.py`` runs ``main`` under its own release (not in CI).

One DuckDB file serves every datasource::

    customers (customer_id, region)
    orders    (order_id, customer_id, amount, status)
    invoices  (invoice_id, order_id, total)             -- one per order
    tags      (tag, status)                             -- many per order status
    events    (id, created_at, amount)

From 2.1.0 on, datasource ``flights`` also holds the vendored flights semantic model, ontology ``Flights`` and mapping
``flights_mapping`` as the release vendored them (the ontology in the shape before Ossie 0.3.0). The 2.2.0 store adds
datasources with Tier-2 connection fields.
"""

import asyncio
import json
import shutil
import subprocess
from importlib.metadata import version
from pathlib import Path
from typing import Any

import duckdb
import yaml

import slayer
from slayer.core import slayer_extension
from slayer.core.models import DatasourceConfig, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.storage.base import StorageBackend
from slayer.storage.migrations import CURRENT_VERSIONS
from slayer.storage.sqlite_storage import SQLiteStorage
from slayer.storage.yaml_storage import YAMLStorage

REPO = Path(__file__).resolve().parents[3]
OSSIE = "0.3.0.dev0"
#: Release → (``SLAYER`` payload version, dataset model version) it writes.
FORMATS = {"2.0.0": (3, 30), "2.1.0": (3, 32), "2.2.0": (3, 32), "2.3.0": (3, 33)}
ONTOLOGY_RELEASES = frozenset({"2.1.0", "2.2.0", "2.3.0"})
FLIGHTS_DS = "flights"
FLIGHTS_EXAMPLES = "tests/fixtures/ossie_corpus/examples"
#: Datasources with Tier-2 connection fields and no datasets, stored by 2.2.0; the credentials are placeholders.
TIER2_DATASOURCES = [
    {"name": "lake", "type": "athena", "region": "eu-west-1", "s3_staging_dir": "s3://corpus-results/athena/",
     "workgroup": "primary", "schema_name": "analytics", "username": "corpus-key-id",
     "password": "corpus-placeholder"},  # NOSONAR(S2068) — a fixture placeholder
    {"name": "bricks", "type": "databricks", "host": "dbc-corpus.cloud.databricks.com",
     "http_path": "/sql/1.0/warehouses/corpus", "catalog": "main", "schema_name": "sales",
     "password": "corpus-placeholder"},  # NOSONAR(S2068) — a fixture placeholder
]

_DDL = """
CREATE TABLE customers (customer_id VARCHAR PRIMARY KEY, region VARCHAR);
INSERT INTO customers VALUES ('C1', 'EAST'), ('C2', 'EAST'), ('C3', 'WEST');
CREATE TABLE orders (order_id VARCHAR PRIMARY KEY, customer_id VARCHAR, amount INTEGER, status VARCHAR);
INSERT INTO orders VALUES ('O1', 'C1', 100, 'open'), ('O2', 'C1', 200, 'done'), ('O3', 'C2', 50, 'open'),
    ('O4', 'C3', 300, 'done');
CREATE TABLE invoices (invoice_id VARCHAR PRIMARY KEY, order_id VARCHAR, total INTEGER);
INSERT INTO invoices VALUES ('I1', 'O1', 110), ('I2', 'O2', 220), ('I3', 'O3', 55), ('I4', 'O4', 330);
CREATE TABLE tags (tag VARCHAR PRIMARY KEY, status VARCHAR);
INSERT INTO tags VALUES ('urgent', 'open'), ('slow', 'open'), ('archived', 'done');
CREATE TABLE events (id INTEGER PRIMARY KEY, created_at TIMESTAMP, amount DOUBLE);
INSERT INTO events VALUES (1, '2025-01-20', 1.0), (2, '2025-02-10', 2.0), (3, '2025-02-20', 4.0),
    (4, '2025-03-01', 8.0);
"""


def _field(name: str, datatype: str = "String", **expression: Any) -> dict[str, Any]:
    return {"name": name, "expression": expression or {"sql": name}, "datatype": datatype}


def _dataset(name: str, *, key: str, fields: list[dict[str, Any]], metrics: dict[str, str] | None = None) -> dict:
    out: dict[str, Any] = {"name": name, "source": name, "primary_key": [key], "fields": fields}
    if metrics:
        out["metrics"] = [{"name": n, "expression": {"sql": sql}} for n, sql in metrics.items()]
    return out


def _document(name: str, *datasets: dict[str, Any]) -> str:
    return yaml.safe_dump({"version": OSSIE, "name": name, "datasets": list(datasets)}, sort_keys=False)


_CUSTOMERS = _dataset("customers", key="customer_id", fields=[_field("customer_id"), _field("region")])
_ORDERS_FIELDS = [_field("order_id"), _field("customer_id"), _field("amount", "Integer"), _field("status")]
_ORDERS = _dataset("orders", key="order_id", fields=_ORDERS_FIELDS, metrics={"total_revenue": "SUM(amount)"})
_INVOICES = _dataset("invoices", key="invoice_id", metrics={"invoice_total": "SUM(total)"},
                     fields=[_field("invoice_id"), _field("order_id"), _field("total", "Integer")])
_TAGS = _dataset("tags", key="tag", fields=[_field("tag"), _field("status")], metrics={"tag_count": "COUNT(tag)"})

#: Datasource → the documents stored in it as text, before any relationship is saved through a dataset.
DOCUMENTS = {
    "o2o": [_document("billing", _ORDERS, _INVOICES, _CUSTOMERS)],
    "o2m": [_document("sales", _dataset("orders", key="order_id", metrics={"total_revenue": "SUM(amount)"}, fields=[
        _field("order_id"), _field("buyer_id", sql="customer_id"), _field("amount", "Integer")]), _CUSTOMERS)],
    "m2m": [_document("tagging", _ORDERS, _TAGS)],
    "unset": [_document("routing", _ORDERS, _CUSTOMERS)],
    "shop": [_document("ledger", _dataset("orders", key="order_id", fields=[
        *_ORDERS_FIELDS,
        _field("amount_number", "Integer", sql="amount",
               dialects=[{"dialect": "SNOWFLAKE", "expression": "amount::NUMBER"}]),
        _field("doubled", "Integer", dialects=[{"dialect": "DUCKDB", "expression": "amount * 2"}]),
    ]), _CUSTOMERS)],
    "payload": [_document("labelled", _ORDERS)],
    "casts": [_document("plain", _CUSTOMERS)],
    # A lowercase aggregate and a ``dialects`` field; ``RESAVE_EDIT`` adds a metric over a custom aggregation.
    "resave": [_document("totals", _dataset("orders", key="order_id", metrics={"lower_total": "sum(amount)"}, fields=[
        *_ORDERS_FIELDS, _field("doubled", "Integer", dialects=[{"dialect": "DUCKDB", "expression": "amount * 2"}])]))],
}
#: The 2.1.0 store alone holds a document with ``::``, which later releases refuse.
CASTING = _document("casting", _dataset("cast_orders", key="order_id", fields=[
    _field("order_id"), {"name": "amount_int", "expression": {"sql": "amount::int"}, "datatype": "Integer"}])
    | {"source": "orders"})

#: Datasource → (dataset, key, entries) appended through a dataset save, so the release writes each ``SLAYER`` entry.
EDITS: dict[str, tuple[str, str, list[dict[str, Any]]]] = {
    "o2o": ("orders", "relationships", [{"name": "orders_to_invoices", "to": "invoices", "from_columns": ["order_id"],
                                         "to_columns": ["order_id"], "cardinality": "one_to_one"}]),
    "o2m": ("customers", "relationships", [{"name": "customer_orders", "to": "orders", "from_columns": ["customer_id"],
                                            "to_columns": ["buyer_id"], "cardinality": "one_to_many"}]),
    "m2m": ("orders", "relationships", [{"name": "orders_to_tags", "to": "tags", "from_columns": ["status"],
                                         "to_columns": ["status"], "cardinality": "many_to_many"}]),
    # No cardinality: kept in the core list with an entry declaring none.
    "unset": ("orders", "relationships", [{"name": "orders_to_customers", "to": "customers",
                                           "from_columns": ["customer_id"], "to_columns": ["customer_id"]}]),
    # A label is SLayer-only, so the metric's whole definition is repeated in its ``SLAYER`` payload.
    "payload": ("orders", "metrics", [{"name": "labelled_total", "label": "Total", "expression": {
        "sql": "SUM(amount)", "dialects": [{"dialect": "SNOWFLAKE", "expression": "SUM(amount)::NUMBER"}]}}]),
}
#: Datasource → (dataset, {key: entries}) appended through one dataset save after ``EDITS``.
RESAVE_EDIT = ("resave", ("orders", {"aggregations": [{"name": "triple", "expression": "SUM({value}) * 3"}],
                                     "metrics": [{"name": "tripled_total", "expression": "triple(amount)"}]}))


def _standalone(name: str, *, data_source: str, table: str, fields: list[dict[str, Any]], **extra: Any) -> dict:
    return {"name": name, "data_source": data_source, "sql_table": table, "fields": fields, **extra}


_ID = {"name": "order_id", "datatype": "String", "primary_key": True}
_AMOUNT = {"name": "amount", "datatype": "Integer"}
_STATUS = {"name": "status", "datatype": "String"}
_DOUBLE = {"name": "metric", "expression": "SUM({value}) * 2"}
_BY_STATUS = {"population": "orders", "dimensions": ["orders.status"],
              "metrics": [{"metric": "metric(orders.amount)", "alias": "m"}]}

DATASETS: list[dict[str, Any]] = [
    _standalone("items", data_source="shop", table="orders", fields=[
        _ID, _AMOUNT, {"name": "doubled", "datatype": "Integer",
                       "expression": {"dialects": [{"dialect": "DUCKDB", "expression": "amount * 2"}]}}]),
    _standalone("raw_orders", data_source="casts", table="orders", fields=[_ID, _AMOUNT]),
    _standalone("orders", data_source="agg", table="orders", fields=[_ID, _AMOUNT, _STATUS], aggregations=[_DOUBLE],
                metrics=[{"name": "double_revenue", "expression": "metric(amount)"}]),
    {"name": "doubled_by_status", "data_source": "agg", "source_queries": [_BY_STATUS]},
    _standalone("orders", data_source="agg_taken", table="orders", fields=[_ID, _AMOUNT, _STATUS],
                aggregations=[_DOUBLE, {"name": "metric_aggregation", "expression": "SUM({value}) * 3"}]),
    _standalone("events", data_source="gran", table="events", fields=[
        {"name": "id", "datatype": "Integer", "primary_key": True}, {"name": "created_at", "datatype": "DateTime"},
        {"name": "amount", "datatype": "Float"}]),
]
_BUCKETED = {"population": "events", "time_dimensions": [{"field": "events.created_at", "granularity": "metric"}],
             "metrics": [{"metric": "sum(events.amount)", "alias": "s"}]}
DATASETS.append({"name": "bucketed", "data_source": "gran", "source_queries": [_BUCKETED]})

#: Months starting on the 15th, under a name these releases still allow.
GRANULARITIES = {"gran": [{"name": "metric", "base": "month", "origin": "2000-01-15"}]}
MEMORIES = [{"id": "m_double", "learning": "Doubled revenue by status.", "entities": ["agg.orders"],
             "query": _BY_STATUS}]
DATASOURCES = ("o2o", "o2m", "m2m", "unset", "shop", "payload", "casts", "agg", "agg_taken", "gran", "resave")

QUERIES: dict[str, tuple[str, dict[str, Any]]] = {
    "dataset_dialect_field": ("shop", {"population": "items", "dimensions": ["items.order_id", "items.doubled"]}),
    "document_dialect_field": ("shop", {"population": "orders", "dimensions": ["orders.order_id", "orders.doubled"]}),
    "document_sql_and_dialect_field": ("shop", {"population": "orders",
                                                "dimensions": ["orders.order_id", "orders.amount_number"]}),
    "payload_dialect_metric": ("payload", {"population": "orders", "metrics": ["orders.labelled_total"]}),
    "metric_aggregation_dataset_metric": ("agg", {"population": "orders", "metrics": ["orders.double_revenue"]}),
    "metric_aggregation_saved_query": ("agg", {"population": "doubled_by_status",
                                               "dimensions": ["doubled_by_status.status", "doubled_by_status.m"]}),
    "sum_by_status": ("agg", {"population": "orders", "dimensions": ["orders.status"],
                              "metrics": [{"metric": "sum(orders.amount)", "alias": "s"}]}),
    "metric_granularity_bucket": ("gran", {"population": "bucketed", "dimensions": ["bucketed.created_at", "bucketed.s"]}),
    "one_to_one_forward": ("o2o", {"dimensions": ["invoices.invoice_id"], "metrics": ["orders.total_revenue"]}),
    "one_to_many": ("o2m", {"dimensions": ["customers.region"], "metrics": ["orders.total_revenue"]}),
    "resave_totals": ("resave", {"population": "orders", "metrics": ["orders.lower_total", "orders.tripled_total"]}),
}


def _release_example(release: str, name: str) -> str:
    """The vendored flights example ``name`` exactly as release ``release`` committed it."""
    return subprocess.run(["git", "-C", str(REPO), "show", f"v{release}:{FLIGHTS_EXAMPLES}/{name}"],
                          capture_output=True, text=True, check=True).stdout


def _seed_db(db: Path) -> None:
    db.unlink(missing_ok=True)
    con = duckdb.connect(str(db), config={"default_block_size": 16384})  # keeps the committed file small
    try:
        con.execute(_DDL)
    finally:
        con.close()


async def _must_get(storage: StorageBackend, name: str, *, data_source: str) -> SlayerDataset:
    found = await storage.get_dataset(name, data_source=data_source)
    assert found is not None, (data_source, name)
    return found


def _datasources(release: str, *, database: str) -> list[dict[str, Any]]:
    out = [{"name": n, "type": "duckdb", "database": database, "granularities": GRANULARITIES.get(n, [])}
           for n in DATASOURCES]
    if release in ONTOLOGY_RELEASES:
        out.append({"name": FLIGHTS_DS, "type": "duckdb", "database": database})
    return out + (TIER2_DATASOURCES if release == "2.2.0" else [])


async def _populate(storage: StorageBackend, *, release: str, db: Path) -> None:
    for raw in _datasources(release, database=str(db)):
        await storage.save_datasource(DatasourceConfig.model_validate(raw))
    documents = {**DOCUMENTS, "casts": [CASTING, *DOCUMENTS["casts"]]} if release == "2.1.0" else DOCUMENTS
    for data_source, texts in documents.items():
        for text in texts:
            name = yaml.safe_load(text)["name"]
            await storage.save_semantic_model_text(data_source=data_source, name=name, text=text)
    for data_source, (name, key, entries) in EDITS.items():
        dumped = (await _must_get(storage, name, data_source=data_source)).model_dump(mode="json", exclude_none=True)
        dumped[key] = [*dumped.get(key, []), *entries]
        await storage.save_dataset(SlayerDataset.model_validate(dumped))
    data_source, (name, additions) = RESAVE_EDIT
    dumped = (await _must_get(storage, name, data_source=data_source)).model_dump(mode="json", exclude_none=True)
    for key, entries in additions.items():
        dumped[key] = [*dumped.get(key, []), *entries]
    await storage.save_dataset(SlayerDataset.model_validate(dumped))
    for raw in DATASETS:
        await storage.save_dataset(SlayerDataset.model_validate(raw))
    for memory in MEMORIES:
        await storage.save_memory(id=memory["id"], learning=memory["learning"], entities=memory["entities"],
                                  query=SlayerQuery.model_validate(memory["query"]))
    if release in ONTOLOGY_RELEASES:
        model = _release_example(release, "flights.semantic_model.yaml")
        await storage.save_semantic_model_text(data_source=FLIGHTS_DS, name=yaml.safe_load(model)["name"], text=model)
        ontology = _release_example(release, "flights.ontology.yaml")
        assert "\nontology:\n" in ontology, "not the shape before Ossie 0.3.0"
        await storage.save_ontology_text(name=yaml.safe_load(ontology)["name"], text=ontology)
        mapping = _release_example(release, "flights.mapping.yaml")
        await storage.save_ontology_mapping_text(data_source=FLIGHTS_DS, name=yaml.safe_load(mapping)["name"],
                                                 text=mapping)
        assert await storage.ontology_mapping_problems(yaml.safe_load(mapping)["name"], FLIGHTS_DS) == []


def _cell(value: Any) -> Any:
    return round(value, 6) if isinstance(value, float) else (None if value is None else str(value))


async def _record(storage: StorageBackend) -> dict[str, Any]:
    engine = SlayerQueryEngine(storage=storage)
    queries = {**QUERIES, **{f"memory:{m['id']}": ("agg", m["query"]) for m in MEMORIES}}
    out = {}
    try:
        for key, (data_source, query) in queries.items():
            resp = await engine.execute(SlayerQuery.model_validate(query), data_source=data_source)
            rows = [{k.rsplit(".", 1)[-1]: _cell(v) for k, v in row.items()} for row in resp.data]
            out[key] = {"query": query, "data_source": data_source, "ordered": False,
                        "rows": sorted(rows, key=lambda r: json.dumps(r, sort_keys=True))}
    finally:
        await engine.aclose()
        engine.close()
    return out


async def _write(release: str, out: Path) -> None:
    assert version("motley-slayer") == release, version("motley-slayer")
    assert "site-packages" in slayer.__file__, slayer.__file__
    found = (slayer_extension.PAYLOAD_VERSION, CURRENT_VERSIONS["SlayerModel"])
    assert found == FORMATS[release], (release, found)
    db, yaml_store, sqlite_store = out / "data.duckdb", out / "yaml_store", out / "sqlite_store.db"
    _seed_db(db)
    shutil.rmtree(yaml_store, ignore_errors=True)
    sqlite_store.unlink(missing_ok=True)
    stores = (YAMLStorage(base_dir=str(yaml_store)), SQLiteStorage(db_path=str(sqlite_store)))
    results = []
    for storage in stores:
        await _populate(storage, release=release, db=db)
        results.append(await _record(storage))
    for key in results[0]:
        assert results[0][key] == results[1][key], (key, results[0][key], results[1][key])
    (out / "expected.json").write_text(json.dumps(results[0], indent=2, sort_keys=True) + "\n")
    for storage in stores:
        # Bare data file name; the test points it at a copy.
        for raw in _datasources(release, database=db.name):
            await storage.save_datasource(DatasourceConfig.model_validate(raw))
    for lock in yaml_store.rglob("*.lock"):
        lock.unlink()
    leaked = [str(p) for p in yaml_store.rglob("*") if p.is_file() and str(out) in p.read_bytes().decode(
        "utf-8", "replace")]
    assert leaked == [], leaked


def main(*, release: str, out: Path) -> None:
    """Write release ``release``'s corpus into ``out``."""
    asyncio.run(_write(release, out))
