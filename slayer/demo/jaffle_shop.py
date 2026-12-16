"""Jaffle Shop demo dataset — bundled, one-command setup.

Generates ~2 years of seeded synthetic coffee-shop data via ``jafgen``, loads it into
a DuckDB file under the storage directory, registers a ``jaffle_shop``
datasource, and (optionally) auto-ingests SLayer datasets enriched with curated
labels, descriptions, formats, and example metrics (``DEMO_ENRICHMENT``). Bump
``--years`` for a richer dataset (only the first four jafgen stores open within the first 2 years).

All operations are idempotent: re-running with the same storage path reuses
an up-to-date DuckDB file and rebuilds one whose schema or generator stamp is stale.
"""

import datetime as dt
import os
import random
import subprocess
import sys
import tempfile
import uuid
from collections import deque
from functools import lru_cache
from importlib.metadata import version
from importlib.util import find_spec
from typing import IO

import duckdb
import numpy as np
import sqlglot
from pydantic import BaseModel, Field, ValidationError
from sqlglot import exp
from sqlglot.expressions.core import Expr

from slayer.async_utils import run_sync
from slayer.core.enums import DataType, RelationshipCardinality
from slayer.core.format import NumberFormat, NumberFormatType
from slayer.core.models import (
    Aggregation,
    AggregationParam,
    DatasetField,
    DatasetRelationship,
    DatasourceConfig,
    DatasetMetric,
    SlayerDataset,
)
from slayer.core.errors import SlayerError
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.database import engine_factory
from slayer.live_schema.schema_drift import IdempotentIngestResult
from slayer.storage.base import StorageBackend, storage_base_dir
from slayer.storage.document_loading import DocumentLoadFailures

DEMO_NAME = "jaffle_shop"
DEFAULT_DEMO_YEARS = 2

_JAFGEN_SEED = 20180901
_JAFGEN_UUID_SEED = 1879
# Bump whenever the seeding or the generated data changes for the same jafgen/Faker versions.
DEMO_SEED_RECIPE = 2
_STAMP_MACRO = "_slayer_demo_stamp"
_SEEDED_JAFGEN = (
    "from slayer.demo.jaffle_shop import seed_jafgen_generators; seed_jafgen_generators(); "
    "from jafgen.cli import app; app()"
)

DEFAULT_TIME_DIMENSIONS = {
    "orders": "ordered_at",
    "tweets": "tweeted_at",
}

# Monetary columns stored in cents in the jafgen CSVs; converted to dollars on load.
CENTS_FIELDS = {
    "orders": ["subtotal", "tax_paid", "order_total"],
    "products": ["price"],
    "supplies": ["cost"],
}

LOAD_ORDER = [
    "regions", "customers", "stores", "products", "orders", "items", "supplies", "tweets", "loyalty_accounts",
    "promotions",
]

# CSV file stem (jafgen's ``raw_<name>.csv``) → DuckDB table name. Names match
# 1:1 today, but the mapping keeps the seam open if jafgen renames a file.
TABLE_NAMES = {name: name for name in LOAD_ORDER}

# Seeded by the loader (jafgen has no regions); region id → name.
REGIONS = {
    "northeast": "Northeast",
    "midwest": "Midwest",
    "south": "South",
    "west": "West",
}

# jafgen store name → region id.
STORE_REGIONS = {
    "Philadelphia": "northeast",
    "Brooklyn": "northeast",
    "Chicago": "midwest",
    "San Francisco": "west",
    "Los Angeles": "west",
    "New Orleans": "south",
}


def _store_region_sql() -> str:
    cases = " ".join(f"WHEN '{store}' THEN '{region}'" for store, region in STORE_REGIONS.items())
    return f"CASE name {cases} END"


# Stable per-order bucket 0..99 from the id's md5 (≈90% completed, 7% refunded, 3% cancelled).
_ORDER_STATUS_SQL = (
    "CASE WHEN CAST('0x' || substr(md5(id), 1, 8) AS BIGINT) % 100 < 90 THEN 'completed' "
    "WHEN CAST('0x' || substr(md5(id), 1, 8) AS BIGINT) % 100 < 97 THEN 'refunded' "
    "ELSE 'cancelled' END"
)

# Columns computed on load from the CSV row: table → {column: SQL expression over the raw columns}.
DERIVED_FIELDS = {
    "stores": {"region_id": _store_region_sql()},
    "orders": {"status": _ORDER_STATUS_SQL},
}

# Tables whose CSV column names diverge from our schema. Maps CSV name → SQL
# column name. Loader uses an explicit column-list INSERT for these tables so
# the rename is applied without depending on column ordering.
FIELD_RENAMES = {
    "orders": {"customer": "customer_id"},
}

# Date columns per table — used to shift jafgen's hard-coded 2018-09-01 epoch
# forward so the demo data always ends near "today".
DATE_FIELDS = {
    "stores": ["opened_at"],
    "orders": ["ordered_at"],
    "tweets": ["tweeted_at"],
    "loyalty_accounts": ["joined_at"],
    "promotions": ["starts_at", "ends_at"],
}

# List columns computed on insert from a sibling CSV (table ``source``), per table: column → (source CSV, per-row list).
_LIST_SOURCE = "source"
LIST_FIELDS = {
    "products": {"ingredients": (
        "supplies", "SELECT list(DISTINCT s.name ORDER BY s.name) FROM source AS s WHERE s.sku = _products_raw.sku",
    )},
    "orders": {"item_skus": (
        "items", "SELECT list(i.sku ORDER BY i.id) FROM source AS i WHERE i.order_id = _orders_raw.id",
    )},
}


JAFFLE_SCHEMA_SQL = """\
CREATE TABLE regions (
    id VARCHAR PRIMARY KEY,
    name VARCHAR NOT NULL
);

CREATE TABLE customers (
    id VARCHAR PRIMARY KEY,
    name VARCHAR NOT NULL
);

CREATE TABLE stores (
    id VARCHAR PRIMARY KEY,
    name VARCHAR NOT NULL,
    opened_at DATE NOT NULL,
    tax_rate DOUBLE NOT NULL,
    region_id VARCHAR NOT NULL REFERENCES regions(id)
);

CREATE TABLE products (
    sku VARCHAR PRIMARY KEY,
    name VARCHAR NOT NULL,
    type VARCHAR NOT NULL,
    price DECIMAL(12,2) NOT NULL,
    description VARCHAR NOT NULL,
    ingredients VARCHAR[]
);

CREATE TABLE orders (
    id VARCHAR PRIMARY KEY,
    customer_id VARCHAR NOT NULL REFERENCES customers(id),
    ordered_at DATE NOT NULL,
    store_id VARCHAR NOT NULL REFERENCES stores(id),
    subtotal DECIMAL(12,2) NOT NULL,
    tax_paid DECIMAL(12,2) NOT NULL,
    order_total DECIMAL(12,2) NOT NULL,
    status VARCHAR NOT NULL,
    item_skus VARCHAR[]
);

CREATE TABLE items (
    id VARCHAR PRIMARY KEY,
    order_id VARCHAR NOT NULL REFERENCES orders(id),
    sku VARCHAR NOT NULL REFERENCES products(sku)
);

CREATE TABLE supplies (
    id VARCHAR NOT NULL,
    name VARCHAR NOT NULL,
    cost DECIMAL(12,2) NOT NULL,
    perishable VARCHAR NOT NULL,
    sku VARCHAR NOT NULL REFERENCES products(sku),
    PRIMARY KEY (id, sku)
);

CREATE TABLE tweets (
    id VARCHAR PRIMARY KEY,
    user_id VARCHAR NOT NULL REFERENCES customers(id),
    tweeted_at DATE NOT NULL,
    content VARCHAR NOT NULL
);

CREATE TABLE loyalty_accounts (
    customer_id VARCHAR PRIMARY KEY REFERENCES customers(id),
    tier VARCHAR NOT NULL,
    joined_at DATE NOT NULL,
    referrer_id VARCHAR REFERENCES customers(id),
    home_store_id VARCHAR NOT NULL
);

CREATE TABLE promotions (
    id VARCHAR PRIMARY KEY,
    product_type VARCHAR NOT NULL,
    discount DOUBLE NOT NULL,
    starts_at DATE NOT NULL,
    ends_at DATE NOT NULL
);
"""

# Seeded by the loader after the jafgen tables, before the date shift; table → whole INSERT statement.
# Members: customers with an order and an md5 bucket below 33; joined at their first order's date and store.
_LOYALTY_ACCOUNTS_SEED_SQL = """\
INSERT INTO loyalty_accounts (customer_id, tier, joined_at, referrer_id, home_store_id)
SELECT
    m.customer_id,
    CASE WHEN CAST('0x' || substr(md5(m.customer_id || ':tier'), 1, 8) AS BIGINT) % 100 < 60 THEN 'bronze'
         WHEN CAST('0x' || substr(md5(m.customer_id || ':tier'), 1, 8) AS BIGINT) % 100 < 90 THEN 'silver'
         ELSE 'gold' END,
    m.ordered_at,
    CASE WHEN CAST('0x' || substr(md5(m.customer_id || ':referred'), 1, 8) AS BIGINT) % 100 < 25 THEN (
        SELECT c.id FROM customers AS c WHERE c.id <> m.customer_id ORDER BY md5(c.id || m.customer_id), c.id LIMIT 1
    ) END,
    m.store_id
FROM (
    SELECT o.customer_id, o.ordered_at, o.store_id,
           row_number() OVER (PARTITION BY o.customer_id ORDER BY o.ordered_at, o.id) AS rn
    FROM orders AS o
    WHERE CAST('0x' || substr(md5(o.customer_id), 1, 8) AS BIGINT) % 100 < 33
) AS m
WHERE m.rn = 1
"""

# Eight promotions spread over the order dates, cycling through the product types.
_PROMOTIONS_SEED_SQL = """\
INSERT INTO promotions (id, product_type, discount, starts_at, ends_at)
SELECT
    'promo-' || CAST(s.k + 1 AS VARCHAR),
    t.type,
    0.05 * (1 + s.k % 4),
    span.first_day + CAST(floor(span.days * s.k / 8) AS INTEGER),
    span.first_day + CAST(floor(span.days * s.k / 8 + span.days / 16) AS INTEGER)
FROM (SELECT range AS k FROM range(8)) AS s
CROSS JOIN (
    SELECT min(ordered_at) AS first_day, date_diff('day', min(ordered_at), max(ordered_at)) AS days FROM orders
) AS span
JOIN (
    SELECT type, row_number() OVER (ORDER BY type) - 1 AS i, count(*) OVER () AS n
    FROM (SELECT DISTINCT type FROM products)
) AS t ON t.i = s.k % t.n
"""

SEED_SQL = {
    "loyalty_accounts": _LOYALTY_ACCOUNTS_SEED_SQL,
    "promotions": _PROMOTIONS_SEED_SQL,
}


# --- curated semantic enrichment --------------------------------------------
#
# Hand-curated labels, descriptions, formats, and metrics layered on top of
# the bare auto-ingested datasets. Monetary columns are exact DECIMAL(12,2) dollars
# (the loader converts jafgen's cents on insert — see CENTS_FIELDS).


def _currency() -> NumberFormat:
    return NumberFormat(type=NumberFormatType.CURRENCY, symbol="$", precision=2)


MONEY_DB_TYPE = "DECIMAL(12,2)"
_CUSTOMER_ID_LABEL = "Customer ID"
_ROW_COUNT = "count(id)"


def _percent() -> NumberFormat:
    return NumberFormat(type=NumberFormatType.PERCENT, precision=1)


class _FieldEnrichment(BaseModel):
    label: str
    description: str | None = None
    format: NumberFormat | None = None
    db_type: str | None = None


class _TableEnrichment(BaseModel):
    description: str | None = None
    fields: dict[str, _FieldEnrichment] = Field(default_factory=dict)
    metrics: list[DatasetMetric] = Field(default_factory=list)
    aggregations: list[Aggregation] = Field(default_factory=list)


def _build_demo_enrichment() -> dict[str, _TableEnrichment]:
    return {
        "orders": _TableEnrichment(
            description=(
                "Customer orders — one row per order. Monetary amounts are in "
                "dollars. The fact table at the center of the demo: has relationships "
                "to customers and stores, and is referenced by items."
            ),
            # Default the weighted_avg weight to subtotal, so a bare
            # ``weighted_avg(order_total)`` is a sales-weighted average.
            aggregations=[
                Aggregation(
                    name="weighted_avg",
                    params=[AggregationParam(name="weight", sql="subtotal")],
                    description="Weighted average defaulting the weight to order subtotal.",
                ),
            ],
            fields={
                "id": _FieldEnrichment(label="Order ID"),
                "ordered_at": _FieldEnrichment(
                    label="Order Date", description="When the order was placed."
                ),
                "store_id": _FieldEnrichment(
                    label="Store ID", description="Store where the order was placed."
                ),
                "customer_id": _FieldEnrichment(
                    label=_CUSTOMER_ID_LABEL, description="Customer who placed the order."
                ),
                "subtotal": _FieldEnrichment(
                    label="Net Sales",
                    description="Pre-tax order amount, in dollars.",
                    format=_currency(),
                    db_type=MONEY_DB_TYPE,
                ),
                "tax_paid": _FieldEnrichment(
                    label="Tax Paid",
                    description="Tax charged on the order, in dollars.",
                    format=_currency(),
                    db_type=MONEY_DB_TYPE,
                ),
                "order_total": _FieldEnrichment(
                    label="Order Total",
                    description="Final order amount including tax, in dollars.",
                    format=_currency(),
                    db_type=MONEY_DB_TYPE,
                ),
                "status": _FieldEnrichment(
                    label="Status",
                    description=(
                        "Order status: completed, refunded or cancelled. Refunded and "
                        "cancelled orders keep their order_total."
                    ),
                ),
                "item_skus": _FieldEnrichment(
                    label="Item SKUs",
                    description="The SKU of each item on the order, one entry per unit (repeats kept).",
                ),
            },
            metrics=[
                DatasetMetric(
                    name="total_revenue",
                    expression="sum(order_total)",
                    label="Total Revenue",
                    description=(
                        "Gross sales including tax, in dollars, counting refunded and "
                        "cancelled orders too."
                    ),
                    datatype=DataType.FLOAT,
                ),
                DatasetMetric(
                    name="net_sales",
                    expression="sum(subtotal)",
                    label="Net Sales (pre-tax)",
                    description="Sales before tax, in dollars.",
                    datatype=DataType.FLOAT,
                ),
                DatasetMetric(
                    name="tax_collected",
                    expression="sum(tax_paid)",
                    label="Tax Collected",
                    description="Total tax collected, in dollars.",
                    datatype=DataType.FLOAT,
                ),
                DatasetMetric(
                    name="order_count",
                    expression=_ROW_COUNT,
                    label="Orders",
                    description="Number of orders.",
                    datatype=DataType.INTEGER,
                ),
                DatasetMetric(
                    name="unique_customers",
                    expression="count_distinct(customer_id)",
                    label="Unique Customers",
                    description="Distinct customers who ordered.",
                    datatype=DataType.INTEGER,
                ),
                DatasetMetric(
                    name="avg_order_value",
                    expression="sum(order_total) / nullif(count(id), 0)",
                    label="Average Order Value",
                    description="Revenue per order, in dollars.",
                    datatype=DataType.FLOAT,
                ),
                DatasetMetric(
                    name="effective_tax_rate",
                    expression="sum(tax_paid) / nullif(sum(subtotal), 0)",
                    label="Effective Tax Rate",
                    description="Tax collected as a share of net sales.",
                    datatype=DataType.FLOAT,
                ),
                DatasetMetric(
                    name="sales_weighted_aov",
                    expression="weighted_avg(order_total)",
                    label="Sales-Weighted Avg Order",
                    description=(
                        "Average order total weighted by subtotal (larger orders "
                        "weigh more), in dollars."
                    ),
                    datatype=DataType.FLOAT,
                ),
            ],
        ),
        "customers": _TableEnrichment(
            description="Customers of the Jaffle Shop — one row per person.",
            fields={
                "id": _FieldEnrichment(label=_CUSTOMER_ID_LABEL),
                "name": _FieldEnrichment(label="Customer", description="Customer name."),
            },
            metrics=[
                DatasetMetric(
                    name="customer_count",
                    expression="count_distinct(id)",
                    label="Customers",
                    description="Number of distinct customers.",
                    datatype=DataType.INTEGER,
                ),
            ],
        ),
        "stores": _TableEnrichment(
            description="Physical Jaffle Shop locations, each in one region.",
            fields={
                "id": _FieldEnrichment(label="Store ID"),
                "name": _FieldEnrichment(label="Store", description="Store name."),
                "opened_at": _FieldEnrichment(
                    label="Opened", description="When the store opened."
                ),
                "tax_rate": _FieldEnrichment(
                    label="Tax Rate",
                    description="Local sales-tax rate.",
                    format=_percent(),
                ),
                "region_id": _FieldEnrichment(
                    label="Region ID", description="Region the store belongs to."
                ),
            },
            metrics=[
                DatasetMetric(
                    name="store_count",
                    expression="count_distinct(id)",
                    label="Stores",
                    description="Number of stores.",
                    datatype=DataType.INTEGER,
                ),
            ],
        ),
        "regions": _TableEnrichment(
            description="Sales regions grouping the stores — one row per region.",
            fields={
                "id": _FieldEnrichment(label="Region ID"),
                "name": _FieldEnrichment(label="Region", description="Region name."),
            },
        ),
        "products": _TableEnrichment(
            description="Menu items sold at the Jaffle Shop — jaffles and beverages.",
            fields={
                "sku": _FieldEnrichment(label="SKU", description="Product identifier."),
                "name": _FieldEnrichment(label="Product", description="Product name."),
                "type": _FieldEnrichment(
                    label="Category", description="Product category (jaffle or beverage)."
                ),
                "price": _FieldEnrichment(
                    label="Price",
                    description="List price, in dollars.",
                    format=_currency(),
                    db_type=MONEY_DB_TYPE,
                ),
                "description": _FieldEnrichment(
                    label="Description", description="Product description."
                ),
                "ingredients": _FieldEnrichment(
                    label="Ingredients",
                    description="The supplies the product is made from, a list sorted by name.",
                ),
            },
            metrics=[
                DatasetMetric(
                    name="product_count",
                    expression="count_distinct(sku)",
                    label="Products",
                    description="Number of distinct products.",
                    datatype=DataType.INTEGER,
                ),
                DatasetMetric(
                    name="avg_price",
                    expression="avg(price)",
                    label="Average Price",
                    description="Average list price, in dollars.",
                    datatype=DataType.FLOAT,
                ),
            ],
        ),
        "items": _TableEnrichment(
            description="Order line items — one row per unit sold on an order.",
            fields={
                "id": _FieldEnrichment(label="Item ID"),
                "order_id": _FieldEnrichment(
                    label="Order", description="Order this line belongs to."
                ),
                "sku": _FieldEnrichment(
                    label="Product", description="Product sold on this line."
                ),
            },
            metrics=[
                DatasetMetric(
                    name="units_sold",
                    expression=_ROW_COUNT,
                    label="Units Sold",
                    description="Number of item units sold.",
                    datatype=DataType.INTEGER,
                ),
            ],
        ),
        "supplies": _TableEnrichment(
            description=(
                "Supplies (ingredients and packaging) used per product, with "
                "unit costs in dollars."
            ),
            fields={
                "id": _FieldEnrichment(label="Supply ID"),
                "name": _FieldEnrichment(label="Supply", description="Supply name."),
                "cost": _FieldEnrichment(
                    label="Unit Cost",
                    description="Cost per unit, in dollars.",
                    format=_currency(),
                    db_type=MONEY_DB_TYPE,
                ),
                "perishable": _FieldEnrichment(
                    label="Perishable", description="Whether the supply is perishable."
                ),
                "sku": _FieldEnrichment(
                    label="Product", description="Product this supply is used for."
                ),
            },
            metrics=[
                DatasetMetric(
                    name="total_supply_cost",
                    expression="sum(cost)",
                    label="Total Supply Cost",
                    description="Total supply cost, in dollars.",
                    datatype=DataType.FLOAT,
                ),
                DatasetMetric(
                    name="avg_unit_cost",
                    expression="avg(cost)",
                    label="Avg Unit Cost",
                    description="Average supply unit cost, in dollars.",
                    datatype=DataType.FLOAT,
                ),
            ],
        ),
        "tweets": _TableEnrichment(
            description="Synthetic customer tweets mentioning the Jaffle Shop.",
            fields={
                "id": _FieldEnrichment(label="Tweet ID"),
                "user_id": _FieldEnrichment(
                    label=_CUSTOMER_ID_LABEL, description="Customer who tweeted."
                ),
                "tweeted_at": _FieldEnrichment(
                    label="Tweet Date", description="When the tweet was posted."
                ),
                "content": _FieldEnrichment(label="Tweet", description="Tweet text."),
            },
            metrics=[
                DatasetMetric(
                    name="tweet_count",
                    expression=_ROW_COUNT,
                    label="Tweets",
                    description="Number of tweets.",
                    datatype=DataType.INTEGER,
                ),
            ],
        ),
        "loyalty_accounts": _TableEnrichment(
            description="Loyalty programme accounts — at most one per customer; about a third of customers have one.",
            fields={
                "customer_id": _FieldEnrichment(label=_CUSTOMER_ID_LABEL, description="The account's customer."),
                "tier": _FieldEnrichment(label="Tier", description="Loyalty tier: bronze, silver or gold."),
                "joined_at": _FieldEnrichment(label="Joined", description="When the customer joined the programme."),
                "referrer_id": _FieldEnrichment(
                    label="Referrer ID", description="The customer who referred this member, if any."
                ),
                "home_store_id": _FieldEnrichment(
                    label="Home Store ID", description="The store where the member joined (no relationship declared)."
                ),
            },
        ),
        "promotions": _TableEnrichment(
            description="Discount promotions on a product category, each running between two dates.",
            fields={
                "id": _FieldEnrichment(label="Promotion ID"),
                "product_type": _FieldEnrichment(
                    label="Category", description="The product category (jaffle or beverage) the promotion discounts."
                ),
                "discount": _FieldEnrichment(
                    label="Discount", description="Price discount, as a fraction of the list price.", format=_percent()
                ),
                "starts_at": _FieldEnrichment(label="Starts", description="First day of the promotion."),
                "ends_at": _FieldEnrichment(label="Ends", description="Last day of the promotion."),
            },
        ),
    }


DEMO_ENRICHMENT = _build_demo_enrichment()


def _is_auto_default_format(fmt: NumberFormat | None) -> bool:
    """True when ``fmt`` is unset or the bare INTEGER/FLOAT default that
    auto-ingestion stamps on numeric fields (safe to override)."""
    if fmt is None:
        return True
    if fmt.type not in (NumberFormatType.INTEGER, NumberFormatType.FLOAT):
        return False
    return fmt.precision is None and fmt.symbol is None


def _enrich_field(field: DatasetField, col_spec: _FieldEnrichment) -> bool:
    """Fill unset label / description / db_type / auto-default format on one field."""
    changed = False
    if field.label is None:
        field.label = col_spec.label
        changed = True
    if field.description is None and col_spec.description is not None:
        field.description = col_spec.description
        changed = True
    if (
        col_spec.format is not None
        and field.format != col_spec.format
        and _is_auto_default_format(field.format)
    ):
        field.format = col_spec.format.model_copy(deep=True)
        changed = True
    if col_spec.db_type is not None and not field.db_type:
        field.db_type = col_spec.db_type
        changed = True
    return changed


def _new_named_entries(existing: list, additions: list) -> list:
    """Deep-copied ``additions`` whose ``name`` isn't already in ``existing``.
    Copies keep the shared spec isolated from later dataset mutations."""
    taken = {item.name for item in existing if item.name}
    return [item.model_copy(deep=True) for item in additions if item.name not in taken]


def apply_demo_enrichment(dataset: SlayerDataset) -> bool:
    """Additively apply the curated enrichment to an ingested demo dataset.

    Fills only unset fields and merges metrics/aggregations by name, so
    user edits survive and re-runs are no-ops. Skips datasets not backed by
    ``sql_table``. Returns ``True`` if the dataset was modified.
    """
    spec = DEMO_ENRICHMENT.get(dataset.name)
    if spec is None or dataset.sql_table is None:
        return False

    changed = False

    if dataset.description is None and spec.description is not None:
        dataset.description = spec.description
        changed = True

    if (
        dataset.default_time_dimension is None
        and dataset.name in DEFAULT_TIME_DIMENSIONS
    ):
        dataset.default_time_dimension = DEFAULT_TIME_DIMENSIONS[dataset.name]
        changed = True

    by_name: dict[str, DatasetField] = {c.name: c for c in dataset.fields}
    for col_name, col_spec in spec.fields.items():
        field = by_name.get(col_name)
        if field is not None and _enrich_field(field, col_spec):
            changed = True

    new_metrics = _new_named_entries(dataset.metrics, spec.metrics)
    if new_metrics:
        dataset.metrics = list(dataset.metrics) + new_metrics
        changed = True

    new_aggs = _new_named_entries(dataset.aggregations, spec.aggregations)
    if new_aggs:
        dataset.aggregations = list(dataset.aggregations) + new_aggs
        changed = True

    return changed


# Definitions ingestion never creates, added by demo setup when absent: dataset → relationships / fields.
DEMO_RELATIONSHIPS: dict[str, list[DatasetRelationship]] = {
    "products": [DatasetRelationship(
        to="promotions", from_columns=["type"], to_columns=["product_type"],
        cardinality=RelationshipCardinality.MANY_TO_MANY,
        description="The promotions running on the product's category.",
    )],
}
DEMO_DERIVED_FIELDS: dict[str, list[DatasetField]] = {
    "customers": [DatasetField(
        name="loyalty_tier", expression="customer.tier", datatype=DataType.STRING, label="Loyalty Tier",
        description="The customer's loyalty tier, NULL without a loyalty account.",
    )],
}


def apply_demo_definitions(dataset: SlayerDataset) -> bool:
    """Add the absent ``DEMO_RELATIONSHIPS`` (by target) and ``DEMO_DERIVED_FIELDS`` (by name); whether any was."""
    targets = {r.to for r in dataset.relationships}
    relationships = [r.model_copy(deep=True) for r in DEMO_RELATIONSHIPS.get(dataset.name, []) if r.to not in targets]
    fields = _new_named_entries(dataset.fields, DEMO_DERIVED_FIELDS.get(dataset.name, []))
    if relationships:
        dataset.relationships = [*dataset.relationships, *relationships]
    if fields:
        dataset.fields = [*dataset.fields, *fields]
    return bool(relationships or fields)


def resolve_demo_db_path(storage_path: str) -> str:
    """Return the path to the Jaffle Shop DuckDB file for a given storage path.

    Creates the parent ``demo/`` directory if missing.
    """
    demo_dir = os.path.join(storage_base_dir(storage_path), "demo")
    os.makedirs(demo_dir, exist_ok=True)
    return os.path.join(demo_dir, "jaffle_shop.duckdb")


def _stream_fileno(stream) -> int | None:
    """Return ``stream.fileno()`` if it points at a real file descriptor, else None.

    ipykernel / nbclient replace ``sys.stdout`` / ``sys.stderr`` with shim
    streams whose ``fileno()`` raises ``io.UnsupportedOperation``; same with
    ``io.StringIO``. ``subprocess.run(stdout=stream)`` walks ``fileno()``
    unconditionally, so we need to detect that up front and fall back to a
    pumped Popen.
    """
    try:
        return stream.fileno()
    except (AttributeError, ValueError, OSError):
        return None


def seed_jafgen_generators() -> None:
    """Seed every RNG jafgen draws from; UUIDs get their own RNG so they never shift jafgen's ``random`` stream."""
    random.seed(_JAFGEN_SEED)
    np.random.seed(_JAFGEN_SEED)
    uuid_rng = random.Random(_JAFGEN_UUID_SEED)
    uuid.uuid4 = lambda: uuid.UUID(int=uuid_rng.getrandbits(128), version=4)


def _jafgen_cmd(years: int) -> list[str]:
    """Run jafgen's CLI, seeded, through the current interpreter (its console script may not be on PATH)."""
    years_arg = str(max(1, years))
    if find_spec("jafgen") is not None:
        return [sys.executable, "-c", _SEEDED_JAFGEN, years_arg]
    raise RuntimeError(
        "jafgen is required to generate the demo data but was not found. "
        "It ships with motley-slayer — reinstall the package, or run "
        "`pip install jafgen` in the environment running slayer."
    )


def generate_data(
    output_dir: str,
    years: int = 1,
    *,
    stream: IO[str] | None = None,
) -> str:
    """Run ``jafgen`` into ``output_dir``; return the path to the generated CSVs.

    jafgen prints Rich progress bars to its own stdout. To keep them visible
    (and to avoid corrupting stdio-based protocols like MCP), both jafgen's
    stdout and stderr are routed to ``stream`` (default: this process's
    stderr). When ``stream`` is a real OS file (e.g. a TTY), the child
    inherits it directly so Rich can animate the bars in place. When it is a
    shim without ``fileno()`` (Jupyter ``OutStream``, ``io.StringIO``, …), we
    pump the child's output line by line into ``stream`` instead.
    """
    cmd = _jafgen_cmd(years)
    out = stream if stream is not None else sys.stderr
    # Force the child into Python UTF-8 mode (PEP 540). jafgen's Rich progress
    # bars emit non-Latin-1 glyphs (e.g. the 🥪 emoji); on Windows the child's
    # default stdio encoding is the ANSI code page (cp1252), which can't encode
    # them, so jafgen would die with UnicodeEncodeError and exit 1. PYTHONUTF8=1
    # switches its stdio to UTF-8 regardless of the host code page.
    child_env = {**os.environ, "PYTHONUTF8": "1", "PYTHONIOENCODING": "utf-8", "PYTHONHASHSEED": "0"}
    if _stream_fileno(out) is not None:
        try:
            subprocess.run(
                args=cmd, cwd=output_dir, check=True, stdout=out, stderr=out, env=child_env
            )
        except subprocess.CalledProcessError as e:
            raise RuntimeError(f"jafgen failed with exit code {e.returncode}") from e
        return os.path.join(output_dir, "jaffle-data")

    # Decode the pipe as UTF-8 (matching the child's forced encoding); errors are
    # replaced so the pump loop never crashes on a stray byte.
    tail: deque = deque(maxlen=25)
    with subprocess.Popen(
        args=cmd,
        cwd=output_dir,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        encoding="utf-8",
        errors="replace",
        bufsize=1,
        env=child_env,
    ) as proc:
        assert proc.stdout is not None
        for line in proc.stdout:
            tail.append(line)
            out.write(line)
            try:
                out.flush()
            except Exception:
                pass
        rc = proc.wait()
    if rc != 0:
        detail = "".join(tail).rstrip()
        suffix = f":\n{detail}" if detail else ""
        raise RuntimeError(f"jafgen failed with exit code {rc}{suffix}")
    return os.path.join(output_dir, "jaffle-data")


def create_schema(
    conn: "duckdb.DuckDBPyConnection",
    schema_path: str | None = None,
) -> None:
    """Create the Jaffle Shop tables on ``conn``.

    By default uses the schema bundled in ``JAFFLE_SCHEMA_SQL``; pass
    ``schema_path`` to load a custom ``.sql`` file instead.
    """
    if schema_path is None:
        sql = JAFFLE_SCHEMA_SQL
    else:
        with open(schema_path) as f:
            sql = f.read()
    # Strip SQL comments (lines starting with ``--``) before splitting on ``;``.
    lines = [line for line in sql.splitlines() if not line.strip().startswith("--")]
    clean_sql = "\n".join(lines)
    for statement in clean_sql.split(";"):
        statement = statement.strip()
        if statement:
            conn.execute(statement)


def shift_dates_to_today(conn: "duckdb.DuckDBPyConnection") -> None:
    """Shift all date columns forward so ``MAX(orders.ordered_at) == today``.

    jafgen hard-codes its simulation epoch at 2018-09-01, so the generated
    data always ends on a fixed historical date regardless of the ``years``
    argument. This post-load step keeps the demo feeling current without
    having to patch jafgen internals.
    """
    row = conn.execute("SELECT MAX(ordered_at) FROM orders").fetchone()
    if row is None or row[0] is None:
        return
    max_date: dt.date = row[0]
    delta_days = (dt.date.today() - max_date).days
    if delta_days == 0:
        return
    shift = exp.Interval(this=exp.Literal.string(str(delta_days)), unit=exp.Var(this="DAY"))
    for table, cols in DATE_FIELDS.items():
        declared = _declared_fields(conn, table)
        for col in (c for c in cols if c in declared):
            shifted = exp.Add(this=exp.column(col), expression=shift.copy())
            update = exp.Update(this=exp.table_(table), expressions=[exp.column(col).eq(shifted)])
            conn.execute(update.sql(dialect="duckdb"))


def _csv_source(path: str, *, alias: str) -> exp.Table:
    """``read_csv_auto('<path>') AS <alias>``; the path is a SQL string literal, not a bound parameter."""
    return exp.Table(
        this=exp.Anonymous(this="read_csv_auto", expressions=[exp.Literal.string(path)]),
        alias=exp.TableAlias(this=exp.to_identifier(alias)),
    )


def _require_store_regions(conn: "duckdb.DuckDBPyConnection", *, csv_source: exp.Table) -> None:
    query = exp.select("name").distinct().from_(csv_source)
    names = {name for (name,) in conn.execute(query.sql(dialect="duckdb")).fetchall()}
    unmapped = sorted(names - STORE_REGIONS.keys())
    if unmapped:
        raise SlayerError(f"Demo stores without a region assignment: {', '.join(unmapped)}")


def _declared_fields(conn: "duckdb.DuckDBPyConnection", table: str) -> set[str]:
    return {
        name
        for (name,) in conn.execute(
            "SELECT column_name FROM duckdb_columns() WHERE database_name = current_database() "
            "AND schema_name = 'main' AND table_name = ?",
            [table],
        ).fetchall()
    }


def load_data(
    conn: "duckdb.DuckDBPyConnection",
    data_dir: str,
    prefix: str = "raw",
) -> None:
    """Load jafgen CSVs from ``data_dir`` into the already-created tables.

    Seeds ``REGIONS`` first. Monetary columns listed in ``CENTS_FIELDS`` are converted exactly
    from cents to ``DECIMAL(12,2)`` dollars, and the ``DERIVED_FIELDS`` the schema declares are
    computed on insert; a store missing from ``STORE_REGIONS`` raises ``SlayerError``. After
    loading, all ``DATE_FIELDS`` are shifted forward so the latest ``orders.ordered_at`` is today
    (see ``shift_dates_to_today``).
    """
    if _declared_fields(conn, TABLE_NAMES["regions"]):
        insert = exp.insert(exp.values(list(REGIONS.items())), TABLE_NAMES["regions"], columns=["id", "name"])
        conn.execute(insert.sql(dialect="duckdb"))
    for csv_name in LOAD_ORDER:
        table = TABLE_NAMES[csv_name]
        csv_path = os.path.join(data_dir, f"{prefix}_{csv_name}.csv")
        if not os.path.exists(csv_path):
            continue

        cents_cols = CENTS_FIELDS.get(csv_name, [])
        renames = FIELD_RENAMES.get(csv_name, {})
        csv_source = _csv_source(csv_path, alias=f"_{table}_raw")
        describe = exp.Describe(this=exp.select("*").from_(csv_source.copy()))
        csv_columns = [row[0] for row in conn.execute(describe.sql(dialect="duckdb")).fetchall()]
        select_parts = []
        target_columns = []
        for col in csv_columns:
            target_col = renames.get(col, col)
            target_columns.append(target_col)
            value: Expr = exp.column(col)
            if col in cents_cols:
                cents = exp.cast(value, to="DECIMAL(18,0)")
                value = exp.cast(exp.Mul(this=cents, expression=exp.Literal.number("0.01")), to=MONEY_DB_TYPE)
            select_parts.append(exp.alias_(value, target_col))
        declared = _declared_fields(conn, table)
        derived: dict[str, Expr] = {
            c: sqlglot.parse_one(e, dialect="duckdb")
            for c, e in DERIVED_FIELDS.get(csv_name, {}).items() if c in declared
        }
        derived |= _list_expressions(csv_name, declared=declared, data_dir=data_dir, prefix=prefix)
        for target_col, derived_expr in derived.items():
            target_columns.append(target_col)
            select_parts.append(exp.alias_(derived_expr, target_col))
        if csv_name == "stores" and "region_id" in derived:
            _require_store_regions(conn, csv_source=csv_source.copy())
        insert = exp.insert(
            expression=exp.select(*select_parts).from_(csv_source), into=exp.table_(table),
            columns=[exp.to_identifier(c) for c in target_columns],
        )
        conn.execute(insert.sql(dialect="duckdb"))

    _seed_tables(conn)
    shift_dates_to_today(conn)


def _seed_tables(conn: "duckdb.DuckDBPyConnection") -> None:
    """Run ``SEED_SQL`` for each of its tables the schema declares."""
    for table, seed in SEED_SQL.items():
        if _declared_fields(conn, TABLE_NAMES[table]):
            conn.execute(seed)


def _list_expressions(csv_name: str, *, declared: set[str], data_dir: str, prefix: str) -> dict[str, Expr]:
    """The declared ``LIST_FIELDS`` of ``csv_name`` whose source CSV exists, as insert expressions (``[]`` for a
    row with none)."""
    out: dict[str, Expr] = {}
    for column, (source, values) in LIST_FIELDS.get(csv_name, {}).items():
        path = os.path.join(data_dir, f"{prefix}_{source}.csv")
        if column not in declared or not os.path.exists(path):
            continue
        rows = sqlglot.parse_one(values, dialect="duckdb")
        table = next(t for t in rows.find_all(exp.Table) if t.name == _LIST_SOURCE)
        table.set("this", exp.Anonymous(this="read_csv_auto", expressions=[exp.Literal.string(path)]))
        out[column] = exp.Coalesce(this=exp.Subquery(this=rows), expressions=[exp.Array(expressions=[])])
    return out


def verify(conn: "duckdb.DuckDBPyConnection") -> dict:
    """Return row counts, FK-orphan counts, and a couple of sample joins.

    Useful as a smoke test after a fresh load.
    """
    results: dict = {}

    counts = {}
    for table in TABLE_NAMES.values():
        count = exp.select(exp.Count(this=exp.Star())).from_(exp.table_(table))
        row = conn.execute(count.sql(dialect="duckdb")).fetchone()
        assert row is not None
        counts[table] = row[0]
    results["row_counts"] = counts

    fk_checks = {
        "orders->customers": "SELECT COUNT(*) FROM orders WHERE customer_id NOT IN (SELECT id FROM customers)",
        "orders->stores": "SELECT COUNT(*) FROM orders WHERE store_id NOT IN (SELECT id FROM stores)",
        "stores->regions": "SELECT COUNT(*) FROM stores WHERE region_id NOT IN (SELECT id FROM regions)",
        "items->orders": "SELECT COUNT(*) FROM items WHERE order_id NOT IN (SELECT id FROM orders)",
        "items->products": "SELECT COUNT(*) FROM items WHERE sku NOT IN (SELECT sku FROM products)",
        "supplies->products": "SELECT COUNT(*) FROM supplies WHERE sku NOT IN (SELECT sku FROM products)",
        "tweets->customers": "SELECT COUNT(*) FROM tweets WHERE user_id NOT IN (SELECT id FROM customers)",
        "loyalty_accounts.customer_id->customers": (
            "SELECT COUNT(*) FROM loyalty_accounts WHERE customer_id NOT IN (SELECT id FROM customers)"
        ),
        "loyalty_accounts.referrer_id->customers": (
            "SELECT COUNT(*) FROM loyalty_accounts WHERE referrer_id NOT IN (SELECT id FROM customers)"
        ),
        "loyalty_accounts.home_store_id->stores": (
            "SELECT COUNT(*) FROM loyalty_accounts WHERE home_store_id NOT IN (SELECT id FROM stores)"
        ),
        "promotions.product_type->products": (
            "SELECT COUNT(*) FROM promotions WHERE product_type NOT IN (SELECT type FROM products)"
        ),
    }
    results["fk_orphans"] = {
        name: conn.execute(query).fetchone()[0] for name, query in fk_checks.items()
    }

    results["revenue_by_store"] = conn.execute(
        """
        SELECT s.name, COUNT(*) AS order_count, SUM(o.order_total) AS revenue
        FROM orders o JOIN stores s ON o.store_id = s.id
        GROUP BY s.name ORDER BY revenue DESC
        """
    ).fetchall()

    results["top_customers"] = conn.execute(
        """
        SELECT c.name, COUNT(*) AS order_count
        FROM orders o JOIN customers c ON o.customer_id = c.id
        GROUP BY c.name ORDER BY order_count DESC LIMIT 5
        """
    ).fetchall()

    return results


def _schema_projection(conn: "duckdb.DuckDBPyConnection") -> list[tuple]:
    """Canonical ``(table, column_index, column, type)`` rows of the demo tables in ``conn``'s own catalog."""
    return conn.execute(
        "SELECT table_name, column_index, column_name, data_type FROM duckdb_columns() "
        "WHERE database_name = current_database() AND schema_name = 'main' "
        "AND list_contains(?, table_name) ORDER BY table_name, column_index",
        [list(TABLE_NAMES.values())],
    ).fetchall()


@lru_cache(maxsize=1)
def _bundled_schema_projection() -> tuple[tuple, ...]:
    """``_schema_projection`` of ``JAFFLE_SCHEMA_SQL``, built in memory."""
    conn = duckdb.connect()
    try:
        create_schema(conn)
        return tuple(_schema_projection(conn))
    finally:
        conn.close()


class DemoSetupError(SlayerError):
    """The demo could not be set up; ``reason`` says why."""

    def __init__(self, reason: str) -> None:
        self.reason = reason
        super().__init__(f"Failed to set up the Jaffle Shop demo: {reason}")


class DemoStamp(BaseModel):
    """What built a demo database: generator versions, seed recipe and years."""

    jafgen_version: str
    faker_version: str
    recipe: int
    years: int

    def same_generator(self, other: "DemoStamp") -> bool:
        return self.model_dump(exclude={"years"}) == other.model_dump(exclude={"years"})


def current_demo_stamp(*, years: int) -> DemoStamp:
    """The stamp this environment would write for a ``years``-year demo."""
    return DemoStamp(
        jafgen_version=version("jafgen"), faker_version=version("Faker"), recipe=DEMO_SEED_RECIPE, years=years,
    )


def write_demo_stamp(conn: "duckdb.DuckDBPyConnection", stamp: DemoStamp) -> None:
    """Store ``stamp`` as a scalar macro: persisted, yet neither a table nor a view."""
    create = exp.Create(
        kind="MACRO", replace=True,
        this=exp.UserDefinedFunction(this=exp.table_(_STAMP_MACRO), wrapped=True),
        expression=exp.Literal.string(stamp.model_dump_json()),
    )
    conn.execute(create.sql(dialect="duckdb"))


def read_demo_stamp(conn: "duckdb.DuckDBPyConnection") -> DemoStamp | None:
    """The database's stamp, or ``None`` when it has none (or an unreadable one)."""
    found = conn.execute(
        "SELECT count(*) FROM duckdb_functions() WHERE database_name = current_database() AND function_name = ?",
        [_STAMP_MACRO],
    ).fetchone()
    if not found or not found[0]:
        return None
    row = conn.execute(exp.select(exp.Anonymous(this=_STAMP_MACRO)).sql(dialect="duckdb")).fetchone()
    try:
        return DemoStamp.model_validate_json(row[0]) if row else None
    except ValidationError:
        return None


def _is_up_to_date(conn: "duckdb.DuckDBPyConnection", *, years: int | None) -> bool:
    if tuple(_schema_projection(conn)) != _bundled_schema_projection():
        return False
    stamp = read_demo_stamp(conn)
    if stamp is None or not stamp.same_generator(current_demo_stamp(years=stamp.years)):
        return False
    return years is None or stamp.years == years


def _release_factory_engine(db_path: str) -> None:
    """Have ``engine_factory`` dispose its cached engine on ``db_path``, if any."""
    engine_factory.invalidate_engine(
        DatasourceConfig(name=DEMO_NAME, type="duckdb", database=db_path)
    )


def _connect_existing(db_path: str) -> "duckdb.DuckDBPyConnection":
    """Open the existing demo DB; a failure (e.g. another process's lock) is one line naming it."""
    _release_factory_engine(db_path)
    try:
        return duckdb.connect(db_path)
    except duckdb.Error as exc:
        reason = (str(exc).strip().splitlines() or [type(exc).__name__])[0]
        raise SlayerError(f"Cannot open the demo database {db_path}: {reason}") from exc


def _remove_db_files(path: str) -> None:
    for leftover in (path, f"{path}.wal"):
        if os.path.exists(leftover):
            os.remove(leftover)


def build_jaffle_shop(
    db_path: str,
    *,
    years: int | None = None,
    force: bool = False,
    stream: IO[str] | None = None,
) -> bool:
    """Generate the Jaffle Shop DuckDB at ``db_path`` unless an up-to-date one exists.

    Returns ``True`` when generated: the file is missing, its schema differs from
    ``JAFFLE_SCHEMA_SQL``, its generator stamp is missing or from another generator,
    explicit ``years`` differ from the stamp's, or ``force``. ``years=None`` reuses a
    demo of any years and builds ``DEFAULT_DEMO_YEARS``. A reused DB has its dates
    re-shifted so ``MAX(orders.ordered_at) == today``. A rebuild is written to a sibling
    file and then replaces ``db_path``, so the demo is never left without a complete DB.
    ``stream`` is forwarded to ``generate_data`` so jafgen's progress stays visible.
    """
    if years is not None:
        years = max(1, years)  # what jafgen builds, so the stamp matches the data
    if os.path.exists(db_path):
        conn = _connect_existing(db_path)
        try:
            if _is_up_to_date(conn, years=years) and not force:
                shift_dates_to_today(conn)
                return False
        finally:
            conn.close()

    build_years = DEFAULT_DEMO_YEARS if years is None else years
    sibling = f"{db_path}.building"
    _remove_db_files(sibling)
    try:
        with tempfile.TemporaryDirectory(prefix="jaffle_") as tmpdir:
            data_dir = generate_data(output_dir=tmpdir, years=build_years, stream=stream)
            conn = duckdb.connect(sibling)
            try:
                create_schema(conn)
                load_data(conn=conn, data_dir=data_dir)
                write_demo_stamp(conn, current_demo_stamp(years=build_years))
            finally:
                conn.close()
        _release_factory_engine(db_path)
        if os.path.exists(f"{db_path}.wal"):
            os.remove(f"{db_path}.wal")
        os.replace(sibling, db_path)
    finally:
        _remove_db_files(sibling)
    return True


class DemoIngestResult(BaseModel):
    """The demo's ingest result and its enriched stored datasets."""

    ingest: IdempotentIngestResult
    datasets: list[SlayerDataset]


def ingest_demo_datasets(*, storage: StorageBackend, datasource: DatasourceConfig) -> DemoIngestResult:
    """Idempotently ingest the demo datasets, then apply the curated enrichment.

    Creates missing datasets and additively merges existing ones (missing relationships
    reconciled in), so every user edit survives.
    """
    engine = SlayerQueryEngine(storage=storage)
    try:
        result = engine.ingest_idempotent_sync(datasource)
        stored = {
            m.name: m
            for m in DocumentLoadFailures().skip(
                engine.run_sync(engine.storage.load_datasets(data_source=datasource.name))
            )
        }
    finally:
        engine.close()
    missing = [t for t in TABLE_NAMES if t not in stored]
    if missing:
        causes = "; ".join(f"{e.dataset_name}: {e.error}" for e in result.errors if e.dataset_name in missing)
        raise SlayerError(f"Demo setup did not store the datasets {', '.join(missing)}" + (f" ({causes})" if causes else ""))
    datasets: list[SlayerDataset] = []
    for table in TABLE_NAMES:
        dataset = stored[table]
        enriched = apply_demo_enrichment(dataset)
        if apply_demo_definitions(dataset) or enriched:
            run_sync(storage.save_dataset(dataset))
        datasets.append(dataset)
    return DemoIngestResult(ingest=result, datasets=datasets)


def ensure_demo_datasource(
    storage: StorageBackend,
    *,
    storage_path: str,
    name: str = DEMO_NAME,
    years: int | None = None,
    ingest_datasets: bool = True,
    assume_yes: bool = True,
    stream: IO[str] | None = None,
) -> tuple[DatasourceConfig, list[SlayerDataset], bool]:
    """Ensure the Jaffle Shop demo is fully set up in ``storage``.

    - Builds the DuckDB at ``<storage_base_dir>/demo/jaffle_shop.duckdb`` if missing or stale.
    - Registers a datasource record (``name``, default ``jaffle_shop``); an existing
      record is overwritten only with ``assume_yes``.
    - Optionally ingests the datasets through ``ingest_demo_datasets``.

    Returns ``(datasource, jaffle_datasets, db_built)``: the Jaffle Shop datasets now in
    storage, and whether the DuckDB file was generated this call.
    """
    db_path = resolve_demo_db_path(storage_path)
    db_built = build_jaffle_shop(db_path=db_path, years=years, stream=stream)

    ds = DatasourceConfig.model_validate(
        {
            "name": name,
            "type": "duckdb",
            "database": db_path,
            "description": "Jaffle Shop demo (synthetic data via jafgen)",
        }
    )

    existing_ds = run_sync(storage.get_datasource(name))
    if existing_ds is None or assume_yes:
        run_sync(storage.save_datasource(ds))

    if not ingest_datasets:
        return ds, [], db_built
    return ds, ingest_demo_datasets(storage=storage, datasource=ds).datasets, db_built
