"""Shared documents, a stub BigQuery catalog client and SQL-shape helpers for the measure-relation source tests.

Spec: compatibility/measure-relation-sources. The graph is the spec's: an ``Orders`` node of eight orders with the
measure ``total_revenue = SUM(amount)``; ``GRAPH_EXPAND`` flattens it to ``Orders_<property>`` columns.

New names are reached through the accessors below, so a name the implementation has not added yet fails the one
test that needs it rather than the whole module's collection.
"""

from __future__ import annotations

import contextlib
import importlib
import json
import re
import tempfile
from collections.abc import AsyncGenerator, Mapping, Sequence
from pathlib import Path
from typing import Any

import sqlglot
from sqlglot import exp

from slayer.core.enums import DataType
from slayer.core.models import DatasetField, DatasetMetric, DatasourceConfig, SlayerDataset
from slayer.database.client import ExecutionResult
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.sql.dialects import base as dialect_base
from tests._dev2243_fixtures import document_text, make_storage, metric, store_document
from tests._engine_helpers import owned_query_engine

DS = "bq"
GRAPH = "ds.g"
SOURCE = f"SELECT * FROM GRAPH_EXPAND('{GRAPH}')"
MEASURE = "Orders_total_revenue"
REVENUE = f"AGG(source.{MEASURE})"
#: The accepted form a BigQuery refusal states.
ACCEPTED_FORM = "SELECT * FROM GRAPH_EXPAND("
COMPLIANCE_PAGE = "engine-compliance"
MEASURE_REASON = "measure of its source"

#: (column, BigQuery type, is_measure) of ``GRAPH_EXPAND('ds.g')``, as ``BQ.SHOW_GRAPH_EXPAND_SCHEMA`` names them.
ORDERS_CATALOG: tuple[tuple[str, str, bool], ...] = (
    ("Orders_order_id", "INTEGER", False), ("Orders_region", "STRING", False), ("Orders_order_date", "DATE", False),
    ("Orders_amount", "FLOAT", False), (MEASURE, "FLOAT", True), ("Orders_order_count", "INTEGER", True),
)
CUSTOMERS_GRAPH = "ds.cg"
CUSTOMERS_SOURCE = f"SELECT * FROM GRAPH_EXPAND('{CUSTOMERS_GRAPH}')"
CUSTOMERS_CATALOG: tuple[tuple[str, str, bool], ...] = (
    ("Customers_customer_id", "INTEGER", False), ("Customers_credit_limit", "FLOAT", False),
    ("Customers_total_credit", "FLOAT", True),
)


# --------------------------------------------------------------------------- #
# Accessors for names this change adds
# --------------------------------------------------------------------------- #
def dialect_name(name: str) -> Any:
    """A new name of ``slayer.sql.dialects.base``."""
    return getattr(dialect_base, name)


def errors_name(name: str) -> type[Exception]:
    return getattr(importlib.import_module("slayer.core.errors"), name)


def catalog_columns(spec: Sequence[tuple[str, str, bool]]) -> list[Any]:
    """``spec`` as the ``MeasureRelationColumn`` list a catalog read returns."""
    column = dialect_name("MeasureRelationColumn")
    types = {"INTEGER": DataType.INTEGER, "STRING": DataType.STRING, "DATE": DataType.DATE, "FLOAT": DataType.FLOAT}
    return [column(name=n, datatype=types[t], is_measure=m) for n, t, m in spec]


def schema_json(spec: Sequence[tuple[str, str, bool]]) -> str:
    """``spec`` as the JSON ``BQ.SHOW_GRAPH_EXPAND_SCHEMA`` writes (probe 1.1 on DEV-2399)."""
    fields = [{"name": n, "type": t, "mode": "NULLABLE", **({"is_measure": True} if m else {})} for n, t, m in spec]
    return json.dumps({"fields": fields}, separators=(",", ":"))


# --------------------------------------------------------------------------- #
# The stub BigQuery client
# --------------------------------------------------------------------------- #
#: A statement whose outermost projection is ``*`` (matched as text: rendered SQL is never re-parsed).
_TOP_STAR = re.compile(r"\s*SELECT\s+\*\s", re.IGNORECASE)


class CatalogClient:
    """A BigQuery client answering catalog reads from ``catalogs`` (graph → columns) and recording every call.

    ``fail`` makes every catalog read raise; statements return no rows. Any other operation is refused, so a test
    sees an unexpected database access as a failure.
    """

    def __init__(self, datasource: DatasourceConfig, *, catalogs: Mapping[str, Sequence[tuple[str, str, bool]]],
                 fail: bool = False) -> None:
        self.datasource = datasource
        self.catalogs = catalogs
        self.fail = fail
        self.described: list[Any] = []
        self.executed: list[str] = []
        self.probed: list[str] = []

    async def describe_measure_relation(self, relation: Any) -> list[Any]:
        self.described.append(relation)
        if self.fail:
            raise ConnectionError("BigQuery is unreachable")
        return catalog_columns(self.catalogs[relation.graph])

    async def execute(self, sql: str) -> ExecutionResult:
        self.executed.append(sql)
        return ExecutionResult(rows=[])

    async def get_result_column_types(self, sql: str) -> dict[str, Any]:
        """Refuses, as BigQuery does, a probe whose top-level ``SELECT *`` reads ``GRAPH_EXPAND``; else no types."""
        text = str(sql)
        self.probed.append(text)
        if _TOP_STAR.match(text) and "GRAPH_EXPAND" in text.upper():
            raise ValueError("400 Returning MEASURE type is not supported")
        return {}

    async def aclose(self) -> None:
        return None

    def close(self) -> None:
        return None

    def __getattr__(self, name: str) -> Any:
        raise AttributeError(f"CatalogClient: unexpected client operation {name!r}")


def bq_datasource() -> DatasourceConfig:
    return DatasourceConfig(name=DS, type="bigquery", connection_string="bigquery://proj/ds")


@contextlib.asynccontextmanager
async def catalog_engine(
    *, documents: tuple[str, ...] = (), datasets: tuple[SlayerDataset, ...] = (), fail: bool = False,
    catalogs: Mapping[str, Sequence[tuple[str, str, bool]]] | None = None, kind: str = "yaml",
    datasource: DatasourceConfig | None = None,
) -> AsyncGenerator[tuple[SlayerQueryEngine, list[CatalogClient]]]:
    """An engine on ``datasource`` (BigQuery ``bq`` by default) whose clients are ``CatalogClient``s; yields it with
    its clients. ``datasets`` are stored unchecked."""
    clients: list[CatalogClient] = []
    known = catalogs if catalogs is not None else {GRAPH: ORDERS_CATALOG, CUSTOMERS_GRAPH: CUSTOMERS_CATALOG}

    def factory(ds: DatasourceConfig) -> CatalogClient:
        clients.append(CatalogClient(ds, catalogs=known, fail=fail))
        return clients[-1]

    with tempfile.TemporaryDirectory() as tmp:
        storage = make_storage(kind, Path(tmp))
        async with owned_query_engine(storage=storage, datasources=[datasource or bq_datasource()],
                                      client_factory=factory) as engine:
            for text in documents:
                await store_document(storage, text, data_source=(datasource or bq_datasource()).name)
            for dataset in datasets:
                await storage.save_dataset(dataset, _validate=False)
            yield engine, clients


async def dry_sql(engine: SlayerQueryEngine, query: dict[str, Any]) -> str:
    """The BigQuery SQL ``query`` generates."""
    response = await engine.execute(query, dry_run=True)
    assert response.sql is not None
    return response.sql


# --------------------------------------------------------------------------- #
# Documents and datasets
# --------------------------------------------------------------------------- #
def _field(name: str, datatype: str) -> dict[str, Any]:
    return {"name": name, "expression": {"sql": name}, "datatype": datatype}


ORDERS_FIELDS = [_field("Orders_order_id", "Integer"), _field("Orders_region", "String"),
                 _field("Orders_order_date", "Date"), _field("Orders_amount", "Float")]


def orders_dataset_doc(*, source: str = SOURCE, metrics: list[dict[str, Any]] | None = None,
                       fields: list[dict[str, Any]] | None = None, **extra: Any) -> dict[str, Any]:
    return {"name": "orders", "source": source, "primary_key": ["Orders_order_id"], **extra,
            "fields": fields if fields is not None else list(ORDERS_FIELDS),
            "metrics": metrics if metrics is not None else [metric("revenue", REVENUE)]}


def graph_document(*, source: str = SOURCE, metrics: list[dict[str, Any]] | None = None,
                   model_metrics: list[dict[str, Any]] | None = None, **extra: Any) -> str:
    """Document ``graph`` with dataset ``orders`` over ``source`` (by default the metric ``revenue``)."""
    return document_text(name="graph", datasets=[orders_dataset_doc(source=source, metrics=metrics, **extra)],
                         metrics=model_metrics)


def team_document(*, source: str = SOURCE, teams_table: str = "ds.teams") -> str:
    """``orders`` with a one-to-many relationship on its region to ``teams``: (EU, Alice, North), (EU, Bob, North),
    (US, Carol, South)."""
    teams = {"name": "teams", "source": teams_table, "primary_key": ["member"],
             "fields": [_field("region", "String"), _field("member", "String"), _field("team", "String")]}
    rel = {"name": "teams", "from": "orders", "to": "teams", "from_columns": ["Orders_region"],
           "to_columns": ["region"]}
    return document_text(name="graph", datasets=[orders_dataset_doc(source=source), teams], relationships=[rel])


def credit_document(*, customers_source: str = CUSTOMERS_SOURCE, orders_table: str = "ds.orders") -> str:
    """An ordinary ``orders`` table with a to-one relationship to ``customers``, whose ``GRAPH_EXPAND`` source has the
    measure ``Customers_total_credit``; ``customers.credit = AGG(source.Customers_total_credit)``."""
    orders = {"name": "orders", "source": orders_table, "primary_key": ["order_id"],
              "fields": [_field("order_id", "Integer"), _field("customer_id", "Integer"), _field("region", "String")]}
    customers = {"name": "customers", "source": customers_source, "primary_key": ["Customers_customer_id"],
                 "fields": [_field("Customers_customer_id", "Integer"), _field("Customers_credit_limit", "Float")],
                 "metrics": [metric("credit", "AGG(source.Customers_total_credit)")]}
    rel = {"name": "orders_to_customers", "from": "orders", "to": "customers", "from_columns": ["customer_id"],
           "to_columns": ["Customers_customer_id"]}
    return document_text(name="credit", datasets=[orders, customers], relationships=[rel])


def native_orders(*, sql: str = SOURCE, metrics: Sequence[tuple[str, str]] = (("revenue", REVENUE),),
                  fields: Sequence[DatasetField] | None = None, data_source: str = DS, **extra: Any) -> SlayerDataset:
    """A native dataset ``orders`` over ``sql`` (SQL mode) with ``metrics`` as (name, expression)."""
    types = {"Orders_order_id": DataType.INTEGER, "Orders_region": DataType.STRING,
             "Orders_order_date": DataType.DATE, "Orders_amount": DataType.FLOAT}
    return SlayerDataset(
        name="orders", source=sql, data_source=data_source,
        primary_key=["Orders_order_id"] if fields is None else [],
        fields=list(fields) if fields is not None else [
            DatasetField(name=n, expression=n, datatype=t) for n, t in types.items()],
        metrics=[DatasetMetric(name=n, expression=e) for n, e in metrics], **extra,
    )


# --------------------------------------------------------------------------- #
# SQL shapes
# --------------------------------------------------------------------------- #
def parsed(sql: str) -> exp.Expr:
    tree = sqlglot.parse_one(sql, dialect="bigquery")
    assert tree is not None
    return tree


def agg_calls(sql: str) -> list[exp.Expr]:
    """The ``AGG(…)`` calls of BigQuery ``sql``, in either sqlglot shape."""
    agg = getattr(exp, "Agg", None)
    return [n for n in parsed(sql).find_all(exp.Func)
            if (agg is not None and isinstance(n, agg)) or (isinstance(n, exp.Anonymous) and n.name.upper() == "AGG")]


def agg_columns(sql: str) -> list[str]:
    """The column each ``AGG`` call of ``sql`` reads."""
    out = []
    for call in agg_calls(sql):
        [column] = list(call.find_all(exp.Column))
        out.append(column.name)
    return out


def ordinary_aggregates_over(sql: str, column: str) -> list[str]:
    """The non-``AGG`` aggregate calls of ``sql`` reading ``column``: a per-entity pick or re-aggregation."""
    agg = getattr(exp, "Agg", None)
    return [type(n).__name__ for n in parsed(sql).find_all(exp.AggFunc)
            if not (agg is not None and isinstance(n, agg)) and any(c.name == column for c in n.find_all(exp.Column))]


def assert_reads_measure(sql: str, *, measure: str = MEASURE, count: int | None = 1) -> None:
    """``sql`` reads ``measure`` only inside ``count`` engine ``AGG`` calls (``None``: at least one), never through an
    ordinary aggregate."""
    found = agg_columns(sql).count(measure)
    assert found >= 1 if count is None else found == count, sql
    assert ordinary_aggregates_over(sql, measure) == [], sql
    windowed = [c for c in agg_calls(sql) if isinstance(c.parent, exp.Window)]
    assert windowed == [], sql


def first_cast_of_agg(sql: str) -> exp.Cast | None:
    for call in agg_calls(sql):
        parent = call.parent
        if isinstance(parent, exp.Cast):
            return parent
    return None
