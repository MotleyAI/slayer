"""Seed data and SLayer dataset builders for the Ossie export tests."""

from __future__ import annotations

from typing import Any

from slayer.core.enums import DataType, RelationshipCardinality
from slayer.core.format import NumberFormat, NumberFormatType
from slayer.core.models import Aggregation, DatasetField, DatasetRelationship, DatasetMetric, SlayerDataset
from slayer.core.query import SlayerQuery

DATASOURCE = "osids"

EXPORT_DDL = [
    "CREATE TABLE orders (o_orderkey INTEGER PRIMARY KEY, o_custkey INTEGER, o_totalprice DECIMAL(18,2), "
    "amount DOUBLE, quantity INTEGER, price DOUBLE, discount DOUBLE, status VARCHAR, region VARCHAR, "
    "is_paid BOOLEAN, ordered_on DATE, ordered_at TIMESTAMP, deleted_at TIMESTAMP, order_year INTEGER, "
    "note VARCHAR, \"LegalType\" VARCHAR)",
    "CREATE TABLE customers (c_custkey INTEGER PRIMARY KEY, segment VARCHAR, discount DOUBLE, rate DOUBLE, "
    "email VARCHAR)",
    "CREATE TABLE visits (visit_id INTEGER PRIMARY KEY, status VARCHAR, customer_id INTEGER)",
    "INSERT INTO orders VALUES "
    "(1, 101, 10.00, 10, 1, 10, 0, 'completed', 'US', TRUE, '2026-01-05', '2026-01-05 10:00:00', NULL, 2026, "
    "NULL, 'llc'), "
    "(2, 101, 5.00, 5, 2, 2.5, 1, 'open', 'EU', FALSE, '2026-01-06', '2026-01-06 11:00:00', NULL, 2026, "
    "NULL, 'gmbh'), "
    "(3, 102, 7.00, 7, 3, 3, 0.5, 'completed', 'US', TRUE, '2026-02-01', '2026-02-01 12:00:00', NULL, 2026, "
    "NULL, 'llc'), "
    "(4, 102, 4.00, 4, 1, 4, 0, 'test', 'US', NULL, '2026-02-03', '2026-02-03 09:00:00', NULL, 2025, "
    "NULL, NULL), "
    "(5, 101, 20.00, 20, 4, 5, 2, 'completed', 'EU', TRUE, '2026-03-02', '2026-03-02 08:00:00', "
    "'2026-03-05 00:00:00', 2026, NULL, 'llc')",
    "INSERT INTO customers VALUES (101, 'b2b', 1.0, 0.1, 'a@x.io'), (102, 'b2c', 0.5, 0.2, 'b@x.io'), "
    "(103, 'b2b', 2.0, 0.3, 'c@x.io')",
    "INSERT INTO visits VALUES (1, 'completed', 101), (2, 'completed', 101), (3, 'open', 102), "
    "(4, 'completed', 103)",
]


def col(name: str, type_: DataType = DataType.FLOAT, expression: str | None = None, **extra: Any) -> DatasetField:
    return DatasetField(name=name, expression=expression, datatype=type_, **extra)


def slayer_metric(name: str, expression: str, **extra: Any) -> DatasetMetric:
    return DatasetMetric(name=name, expression=expression, **extra)


def to_customers(**extra: Any) -> DatasetRelationship:
    """``orders`` → ``customers`` on ``customer_id = id``, many-to-one unless overridden."""
    extra.setdefault("cardinality", RelationshipCardinality.MANY_TO_ONE)
    return DatasetRelationship(to="customers", from_columns=["customer_id"], to_columns=["id"], **extra)


def orders_fields() -> list[DatasetField]:
    return [
        col("id", DataType.INTEGER, "o_orderkey", primary_key=True),
        col("customer_id", DataType.INTEGER, "o_custkey"),
        col("total_amount", DataType.FLOAT, "o_totalprice", db_type="DECIMAL(18,2)"),
        col("amount"),
        col("quantity", DataType.INTEGER),
        col("price"),
        col("discount"),
        col("status", DataType.STRING),
        col("region", DataType.STRING),
        col("is_paid", DataType.BOOLEAN),
        col("ordered_on", DataType.DATE),
        col("ordered_at", DataType.DATETIME),
        col("order_year", DataType.INTEGER),
        col("note", DataType.STRING),
    ]


def orders(*, fields: list[DatasetField] | None = None, metrics: list[DatasetMetric] | None = None,
           relationships: list[DatasetRelationship] | None = None, **extra: Any) -> SlayerDataset:
    """The ``orders`` table dataset; by default related many-to-one to ``customers``."""
    return SlayerDataset(
        name=extra.pop("name", "orders"), sql_table=extra.pop("sql_table", "orders"), data_source=DATASOURCE,
        fields=orders_fields() if fields is None else fields,
        metrics=metrics or [],
        relationships=[to_customers()] if relationships is None else relationships,
        default_time_dimension=extra.pop("default_time_dimension", "ordered_on"),
        **extra,
    )


def customers(*, metrics: list[DatasetMetric] | None = None, relationships: list[DatasetRelationship] | None = None,
              **extra: Any) -> SlayerDataset:
    return SlayerDataset(
        name="customers", sql_table="customers", data_source=DATASOURCE,
        fields=[
            col("id", DataType.INTEGER, "c_custkey", primary_key=True),
            col("segment", DataType.STRING),
            col("discount"),
            col("rate"),
            col("email", DataType.STRING, unique=True),
        ],
        metrics=metrics or [],
        relationships=relationships or [],
        **extra,
    )


def visits(**extra: Any) -> SlayerDataset:
    """A sql-mode dataset over ``visits``."""
    return SlayerDataset(
        name="visits", sql="SELECT visit_id, status, customer_id FROM visits", data_source=DATASOURCE,
        fields=[
            col("visit_id", DataType.INTEGER, primary_key=True),
            col("status", DataType.STRING),
            col("customer_id", DataType.INTEGER),
        ],
        **extra,
    )


def monthly_revenue() -> SlayerDataset:
    """A query-backed dataset with a ``{region}`` variable defaulting to ``US``."""
    return SlayerDataset(
        name="monthly_revenue", data_source=DATASOURCE,
        source_queries=[SlayerQuery.model_validate({
            "population": "orders",
            "time_dimensions": [{"field": "orders.ordered_on", "granularity": "month"}],
            "metrics": [{"metric": "sum(orders.amount)", "alias": "revenue"}],
            "filters": ["orders.region = '{region}'"],
        })],
        query_variables={"region": "US"},
    )


BASIC_METRICS = [
    slayer_metric("revenue", "sum(amount)"),
    slayer_metric("n", "count(*)"),
    slayer_metric("aov", "revenue / n"),
]


def rich_orders() -> SlayerDataset:
    """``orders`` exercising every exportable metric family plus SLayer-only attributes."""
    columns = orders_fields()
    for c in columns:
        if c.name == "amount":
            c.format = NumberFormat(type=NumberFormatType.CURRENCY, precision=2)
            c.label = "Order amount"
            c.description = "Gross order value"
            c.meta = {"unit": "usd"}
        if c.name == "status":
            c.allowed_aggregations = ["count", "count_distinct"]
        if c.name == "ordered_on":
            c.granularity = "day"
        if c.name == "note":
            c.hidden = True
    columns += [
        col("gross", expression="price * quantity"),
        col("net", expression="orders.gross - discount"),
        col("completed_amount", expression="amount", filter="status = 'completed'"),
        col("paid_flag", DataType.BOOLEAN, expression="is_paid", filter="status <> 'test'"),
        col("segment", DataType.STRING, expression="customers.segment"),
    ]
    return orders(
        fields=columns,
        aggregations=[Aggregation(name="trimmed_sum", expression="SUM(CASE WHEN {value} < 15 THEN {value} END)")],
        metrics=[
            *BASIC_METRICS,
            slayer_metric("avg_amount", "avg(amount)", label="Average amount", datatype=DataType.FLOAT,
                    meta={"owner": "finance"}),
            slayer_metric("min_amount", "min(amount)"),
            slayer_metric("max_amount", "max(amount)"),
            slayer_metric("n_amount", "count(amount)"),
            slayer_metric("n_customers", "count_distinct(customer_id)"),
            slayer_metric("p90", "percentile(amount, 0.9)"),
            slayer_metric("med", "median(amount)"),
            slayer_metric("sd", "stddev_samp(amount)"),
            slayer_metric("sdp", "stddev_pop(amount)"),
            slayer_metric("vs", "var_samp(amount)"),
            slayer_metric("vp", "var_pop(amount)"),
            slayer_metric("r", "corr(amount, other=quantity)"),
            slayer_metric("cvs", "covar_samp(amount, other=quantity)"),
            slayer_metric("cvp", "covar_pop(amount, other=quantity)"),
            slayer_metric("wavg", "weighted_avg(price, weight=quantity)"),
            slayer_metric("paid_count", "sum(is_paid)"),
            slayer_metric("paid_masked", "sum(paid_flag)"),
            slayer_metric("done_amount", "sum(completed_amount)"),
            slayer_metric("done_count", "count(completed_amount)"),
            slayer_metric("net_total", "sum(net)"),
            slayer_metric("notes", "count(note)"),
            slayer_metric("max_note", "max(note)"),
            slayer_metric("trimmed", "trimmed_sum(amount)"),
            slayer_metric("customer_discount", "sum(customers.discount)"),
            slayer_metric("aov_per_customer", "sum(amount) / count_distinct(customers.id)"),
            slayer_metric("discounted", "sum(amount * customers.rate)"),
            slayer_metric("revenue_growth", "change_pct(revenue)"),
            slayer_metric("running", "cumsum(revenue)"),
            slayer_metric("latest_amount", "last(amount)"),
            slayer_metric("rev_30d", "sum(amount, window='30d')"),
            slayer_metric("region_total", "sum(amount, partition_by=region)"),
        ],
    )

PG_DDL = [s.replace(" DOUBLE,", " DOUBLE PRECISION,").replace(" DOUBLE)", " DOUBLE PRECISION)") for s in EXPORT_DDL]
