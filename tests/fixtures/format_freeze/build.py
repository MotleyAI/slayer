"""Writes the format-freeze corpus: a YAML store (``yaml/``) and a SQLite store (``store.db``) in the stored format.

Run once when the format is declared, from the repository root: ``poetry run python tests/fixtures/format_freeze/build.py``
(an argument writes it under that directory instead). The committed output is what later versions must load unchanged;
never regenerate it to make a test pass.
"""

from __future__ import annotations

import asyncio
import shutil
import sys
from pathlib import Path
from typing import Any

import yaml

from slayer.core import slayer_extension as ext
from slayer.core.enums import DataType, JoinType, RelationshipCardinality
from slayer.core.format import NumberFormat, NumberFormatType
from slayer.core.models import (
    Aggregation, DatasetField, DatasetMetric, DatasetRelationship, DatasourceConfig, SlayerDataset,
)
from slayer.core.query import SlayerQuery
from slayer.osi.importer import import_osi
from slayer.storage.base import StorageBackend
from slayer.storage.sqlite_storage import SQLiteStorage
from slayer.storage.yaml_storage import YAMLStorage

HERE = Path(__file__).parent
EXAMPLES = HERE.parent / "ossie_corpus" / "examples"
DS = "shop"
LAKE = "lake"
FLIGHTS_DS = "flights"
#: A dataset name whose readable file stem is past the 120-byte cut.
LONG_NAME = "archived_support_ticket_history_" + "and_its_escalations_" * 5


def _f(name: str, sql: str | None = None, *, datatype: str = "String", **extra: object) -> dict[str, object]:
    return {"name": name, "expression": {"sql": sql or name}, "datatype": datatype, **extra}


SALES = {
    "version": "0.3.0.dev0", "name": "sales", "ai_context": "Sales model.",
    "nonportable_extensions": [{"vendor_name": "DBT", "data": {"project": "jaffle"}}],
    "datasets": [
        {"name": "orders", "source": "main.orders", "primary_key": ["order_id", "line"],
         "unique_keys": [["order_id", "line"], ["code", "region"]], "description": "Order lines.",
         "ai_context": {"instructions": "One row per order line.", "synonyms": ["sales orders"]},
         "nonportable_extensions": [{"vendor_name": "SNOWFLAKE", "data": {"cluster_by": ["order_id"]}}],
         "fields": [
             _f("order_id", label="Order", ai_context="The order id.",
                nonportable_extensions=[{"vendor_name": "SNOWFLAKE", "data": {"masking_policy": "pii"}}]),
             _f("line", datatype="Integer"), _f("code"), _f("region", ai_context={"synonyms": ["area"]}),
             _f("product"),
             _f("period", datatype="Integer", dimension={"is_time": True}),
             _f("ordered_on", datatype="Date", dimension={"is_time": False},
                extended_metadata={"default_time_granularity": "month"}),
             _f("shipped_on", datatype="Date"),
             {"name": "amount", "datatype": "Decimal", "expression": {"nonportable_dialects": [
                 {"dialect": "ANSI_SQL", "expression": "amount"},
                 {"dialect": "BIGQUERY", "expression": "SAFE_CAST(amount AS NUMERIC)"}]},
              "display_name": "Amount",
              "extended_metadata": {"group_labels": ["Revenue"], "default_aggregation": "sum"}},
             {"name": "quarter_amount", "datatype": "Float", "expression": {"nonportable_dialects": [
                 {"dialect": "OSSIE_SQL_2026", "expression": "amount / 4"}]}},
             _f("at_time", datatype="Time"), _f("at_tz", datatype="DateTimeTz"),
             {"name": "fx", "datatype": "Float", "expression": {"nonportable_dialects": [
                 {"dialect": "SNOWFLAKE", "expression": "TRY_TO_DOUBLE(fx)"}]}},
         ],
         "metrics": [{"name": "total", "expression": {"sql": "SUM(amount)"}, "ai_context": "Gross revenue.",
                      "display_name": "Total",
                      "extended_metadata": {"group_labels": ["Revenue"], "desired_direction": "higher_is_better"},
                      "nonportable_extensions": [{"vendor_name": "DBT", "data": {"meta": {"owner": "finance"}}}]},
                     {"name": "internal_total", "expression": {"sql": "SUM(amount)"},
                      "extended_metadata": {"hidden": True}}]},
        {"name": "eu_customers", "source": {"kind": "table", "identifier": ["main", "eu.customers"]},
         "primary_key": ["code"], "fields": [_f("code")]},
        {"name": "customers", "source": "SELECT code, segment FROM customers", "primary_key": ["code"],
         "fields": [_f("code"), _f("segment")]},
        {"name": "lines", "source": "main.lines", "primary_key": ["line_id"],
         "fields": [_f("line_id"), _f("note"), _f("order_id"), _f("product")]},
        {"name": "products", "source": "main.products", "primary_key": ["product"], "fields": [_f("product")]},
    ],
    "relationships": [
        {"name": "orders_to_customers", "from": "orders", "to": "customers", "from_columns": ["code"],
         "to_columns": ["code"], "ai_context": "Each line's buyer.",
         "nonportable_extensions": [{"vendor_name": "DBT", "data": {"tests": ["relationships"]}}]},
        {"name": "orders_to_lines", "from": "orders", "to": "lines", "from_columns": ["order_id"],
         "to_columns": ["order_id"], "cardinality": "OneToMany"},
        {"name": "lines_to_products", "from": "lines", "to": "products", "from_columns": ["product"],
         "to_columns": ["product"], "cardinality": "ManyToOne"},
        {"name": "customers_to_eu", "from": "customers", "to": "eu_customers", "from_columns": ["code"],
         "to_columns": ["code"], "cardinality": "OneToOne"},
    ],
    "metrics": [{"name": "revenue_per_customer",
                 "expression": {"sql": "SUM(orders.amount) / COUNT(DISTINCT customers.code)"},
                 "ai_context": {"synonyms": ["ARPU"]}, "display_name": "Revenue per customer",
                 "extended_metadata": {"hidden": True}}],
}


def _field(name: str, datatype: DataType = DataType.STRING, **extra: Any) -> DatasetField:
    return DatasetField(name=name, datatype=datatype, **extra)


def _datasource_model_datasets() -> list[SlayerDataset]:
    """Datasets of the datasource model: every SLayer-only setting in SLAYER entries, and names that are not file
    names."""
    agents = SlayerDataset(name="agents", data_source=DS, sql_table="agents", source_kind="view",
                           fields=[_field("agent_id", primary_key=True), _field("team")])
    queues = SlayerDataset(name="queues", data_source=DS, sql="SELECT queue_id, name FROM queues",
                           filters=["name <> 'spam'"], fields=[_field("queue_id", primary_key=True), _field("name")])
    tickets = SlayerDataset(
        name="tickets", data_source=DS, sql_table="tickets", filters=["status <> 'test'"], hidden=True,
        access_tags=["support"], default_time_dimension="opened_at", meta={"team": "support"},
        aggregations=[Aggregation(name="trimmed_sum", expression="SUM(CASE WHEN {value} < 100 THEN {value} END)")],
        enforced_keys=[["ticket_id", "status"]],
        primary_key=["ticket_id"], unique_keys=[["agent_team", "ticket_id"]],
        fields=[
            _field("ticket_id"), _field("agent_id"), _field("queue_id"), _field("site_id"),
            _field("return_id"),
            _field("status", hidden=True, group_labels=["Triage"]),
            _field("labels", DataType.ARRAY, element_type=DataType.STRING),
            _field("priority", DataType.INTEGER, format=NumberFormat(type=NumberFormatType.INTEGER),
                   allowed_aggregations=["sum", "avg", "max"], meta={"owner": "ops"}, db_type="SMALLINT",
                   sampled="1, 2, 3", sampled_values=["1", "2", "3"], distinct_count=3),
            _field("opened_at", DataType.DATETIME, time_zone="Europe/Berlin"),
            _field("opened_day", DataType.DATETIME, granularity="day"),
            _field("urgent", DataType.INTEGER, expression="priority", filter="priority > 2"),
            _field("agent_team", expression="agents.team"),
        ],
        metrics=[DatasetMetric(name="ticket_count", expression="COUNT(*)", label="Tickets", meta={"owner": "ops"}),
                 DatasetMetric(name="agent_teams", expression="COUNT(DISTINCT agents.team)")],
        relationships=[
            DatasetRelationship(to="agents", from_columns=["agent_id"], to_columns=["agent_id"],
                                cardinality=RelationshipCardinality.MANY_TO_ONE, join_type=JoinType.INNER,
                                trusted=True),
            DatasetRelationship(to="queues", from_columns=["queue_id"], to_columns=["queue_id"],
                                cardinality=RelationshipCardinality.MANY_TO_MANY),
            DatasetRelationship(to="sites", from_columns=["site_id"], to_columns=["site_id"]),
            DatasetRelationship(to="returns", from_columns=["return_id"], to_columns=["return_id"],
                                cardinality=RelationshipCardinality.MANY_TO_ONE),
        ])
    backed = SlayerDataset(name="open_tickets", data_source=DS,
                           source_queries=[SlayerQuery.model_validate(
                               {"population": "tickets", "dimensions": ["tickets.status"],
                                "filters": ["tickets.status = '{state}'"]})],
                           query_variables={"state": "open"},
                           fields=[DatasetField(name="status", datatype=DataType.STRING)])
    sites = SlayerDataset(name="sites", data_source=DS, sql_table="sites", fields=[_field("site_id", primary_key=True)])
    shifts = SlayerDataset(name="shifts", data_source=DS, sql_table="shifts", primary_key=["shift_day", "agent_team"],
                           fields=[_field("shift_day"), _field("agent_id"), _field("agent_team", expression="agents.team")],
                           relationships=[DatasetRelationship(to="agents", from_columns=["agent_id"],
                                                              to_columns=["agent_id"],
                                                              cardinality=RelationshipCardinality.MANY_TO_ONE)])
    oddly = SlayerDataset(name="tickets/2024 Q1", data_source=DS, sql_table="Tickets2024",
                          fields=[_field("ticket_id")])
    long = SlayerDataset(name=LONG_NAME, data_source=DS, sql_table="ticket_history", fields=[_field("ticket_id")])
    returns = SlayerDataset(name="returns", data_source=DS, sql_table="returns",
                            fields=[_field("return_id", primary_key=True), _field("order_id"), _field("line")],
                            relationships=[DatasetRelationship(to="orders", from_columns=["order_id", "line"],
                                                               to_columns=["order_id", "line"])])
    return [agents, queues, sites, shifts, tickets, backed, oddly, long, returns]


def _ledger_text() -> str:
    """Named model ``ledger``: a model-scoped metric core cannot hold and the boundaries of a merged export, in its
    ``SLAYER`` entry."""
    payload = ext.DocumentPayload(entity="ledger", metrics=[ext.ModelMetricContent(
        name="doubled_payments", expression="payments_sum * 2", description="Reads a metric by name.")],
        documents=[ext.DocumentBoundary(name="ledger", datasets=["payments"], metrics=["doubled_payments"])])
    document = {"version": "0.3.0.dev0", "name": "ledger", "datasets": [
        {"name": "payments", "source": "payments", "primary_key": ["payment_id"],
         "fields": [_f("payment_id"), _f("method"), _f("amount", datatype="Integer")],
         "metrics": [{"name": "payment_total", "expression": {"sql": "SUM(amount)"}}]}],
        "metrics": [{"name": "payments_sum", "expression": {"sql": "SUM(payments.amount)"}}],
        "nonportable_extensions": [ext.encode(payload, ossie="ledger")]}
    return yaml.safe_dump(document, sort_keys=False, allow_unicode=True)


def _mixed_text() -> tuple[str, dict[str, str]]:
    """Named model ``mixed``: one inline dataset and one dataset document."""
    model = {"version": "0.3.0.dev0", "name": "mixed", "datasets": [
        {"name": "refunds", "source": "refunds", "primary_key": ["refund_id"], "fields": [_f("refund_id")]},
        {"name": "credits", "iri": "credits.dataset.yaml"}]}
    credits = {"version": "0.3.0.dev0", "dataset": {
        "name": "credits", "source": "credits", "primary_key": ["credit_id"], "fields": [_f("credit_id")]}}
    return (yaml.safe_dump(model, sort_keys=False),
            {"credits.dataset.yaml": yaml.safe_dump(credits, sort_keys=False)})


async def _shop(storage: StorageBackend, *, scratch: Path) -> None:
    await storage.save_datasource(DatasourceConfig(name=DS, type="duckdb", database="corpus.duckdb"))
    source = scratch / "sales.yaml"
    source.write_text(yaml.safe_dump(SALES, sort_keys=False), encoding="utf-8")
    result = await import_osi(storage=storage, path=source, data_source=DS)
    assert result.refused == [], result.refused
    for dataset in _datasource_model_datasets():
        await storage.save_dataset(dataset, _validate=False)
    await storage.create_semantic_model(data_source=DS, name="Support / EMEA", datasets=["returns"])
    await storage.save_semantic_model_text(data_source=DS, name="ledger", text=_ledger_text())
    text, documents = _mixed_text()
    await storage.adopt_semantic_model(data_source=DS, name="mixed", text=text, replacing=[], datasets=documents,
                                       file="mixed.semantic_model.yaml")
    switched = {"version": "0.3.0.dev0", "name": "switched", "datasets": [
        {"name": "vouchers", "source": "vouchers", "primary_key": ["voucher_id"], "fields": [_f("voucher_id")]}]}
    await storage.create_semantic_model(data_source=DS, content=switched, layout="flat")
    await storage.edit_semantic_model("switched", data_source=DS, layout="split")
    twin = {"version": "0.3.0.dev0", "name": "Ledger", "datasets": [  # the case twin of model ``ledger``
        {"name": "fees", "source": "fees", "primary_key": ["fee_id"], "fields": [_f("fee_id")]}]}
    await storage.create_semantic_model(data_source=DS, content=twin, layout="flat")


async def _lake(storage: StorageBackend) -> None:
    """Datasource ``lake``, whose datasource model is flat."""
    await storage.save_datasource(DatasourceConfig(name=LAKE, type="duckdb", database="lake.duckdb"))
    await storage.save_dataset(SlayerDataset(name="events", data_source=LAKE, sql_table="events",
                                             fields=[_field("event_id", primary_key=True)]), _validate=False)
    await storage.edit_semantic_model(LAKE, data_source=LAKE, layout="flat")


async def _flights(storage: StorageBackend) -> None:
    """Datasource ``flights``: the vendored flights model, its ontology and its mapping."""
    await storage.save_datasource(DatasourceConfig(name=FLIGHTS_DS, type="duckdb", database="flights.duckdb"))
    await storage.save_ontology_text(name="Flights", text=(EXAMPLES / "flights.ontology.yaml").read_text("utf-8"))
    await storage.save_semantic_model_text(data_source=FLIGHTS_DS, name="Flights semantic model",
                                           text=(EXAMPLES / "flights.semantic_model.yaml").read_text("utf-8"))
    await storage.save_ontology_mapping_text(data_source=FLIGHTS_DS, name="flights_mapping",
                                             text=(EXAMPLES / "flights.mapping.yaml").read_text("utf-8"))


async def build(storage: StorageBackend, *, scratch: Path) -> None:
    await _shop(storage, scratch=scratch)
    await _lake(storage)
    await _flights(storage)


def main() -> None:
    root = Path(sys.argv[1]) if len(sys.argv) > 1 else HERE
    target = root / "yaml"
    database = root / "store.db"
    shutil.rmtree(target, ignore_errors=True)
    database.unlink(missing_ok=True)
    scratch = root / ".scratch"
    scratch.mkdir(parents=True, exist_ok=True)
    try:
        asyncio.run(build(YAMLStorage(base_dir=str(target)), scratch=scratch))
        asyncio.run(build(SQLiteStorage(db_path=str(database)), scratch=scratch))
    finally:
        shutil.rmtree(scratch, ignore_errors=True)
    for transient in (".locks", ".staging", "embeddings.db", "models", "memories"):
        path = target / transient
        if path.is_dir():
            shutil.rmtree(path)
        else:
            path.unlink(missing_ok=True)
    print(f"wrote {target} and {database}", file=sys.stderr)


if __name__ == "__main__":
    main()
