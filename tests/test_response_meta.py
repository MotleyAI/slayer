"""response_meta.build_response_metadata.

Asserts the typed-plan-derived ``attributes`` + ``expected_columns`` match
what the legacy enriched-query path produced: result keys read straight from
the statement's projection, dimensions vs metrics split by phase, metric format
inferred (currency inheritance, count→integer), labels propagated.
"""

from __future__ import annotations

import datetime
from decimal import Decimal
from typing import Any, Optional

import pytest
import sqlglot

from slayer.core.enums import DataType
from slayer.core.format import JsonText, NumberFormat, NumberFormatType
from slayer.core.models import Aggregation, DatasetField, DatasetMetric, DatasetRelationship, SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.engine.response_meta import build_response_metadata, list_cells
from slayer.ir.source_bundle import ResolvedSourceBundle
from slayer.engine.plan import plan_query
from slayer.sql.generator import generate_from_planned


def _orders() -> SlayerDataset:
    return SlayerDataset(
        name="orders",
        data_source="prod",
        source="orders",
        fields=[
            DatasetField(name="id", datatype=DataType.INTEGER),
            DatasetField(name="customer_id", datatype=DataType.INTEGER),
            DatasetField(
                name="amount",
                datatype=DataType.FLOAT,
                format=NumberFormat(type=NumberFormatType.CURRENCY, symbol="€"),
            ),
            DatasetField(name="quantity", datatype=DataType.FLOAT),
            DatasetField(name="status", datatype=DataType.STRING, label="Order status"),
        ], primary_key=['id'],
        relationships=[
            DatasetRelationship(to="customers", from_columns=["customer_id"], to_columns=["id"]),
        ],
    )


def _customers() -> SlayerDataset:
    return SlayerDataset(
        name="customers",
        data_source="prod",
        source="customers",
        fields=[
            DatasetField(name="id", datatype=DataType.INTEGER),
            DatasetField(
                name="revenue",
                datatype=DataType.FLOAT,
                format=NumberFormat(type=NumberFormatType.CURRENCY, symbol="$"),
            ),
            DatasetField(name="name", datatype=DataType.STRING),
        ], primary_key=['id'],
    )


def _bundle() -> ResolvedSourceBundle:
    return ResolvedSourceBundle(
        dialect="postgres",
        population=_orders(), referenced_datasets=[_customers()]
    )


def _meta_for(query: SlayerQuery, bundle: Optional[ResolvedSourceBundle] = None):
    bundle = bundle or _bundle()
    planned = plan_query(query=query, bundle=bundle)
    sql = generate_from_planned(planned, bundle=bundle, dialect="postgres")
    attrs, cols = build_response_metadata(
        root_planned=planned, bundle=bundle, statement=sqlglot.parse_one(sql, dialect="postgres"),
    )
    return attrs, cols, sql


def test_expected_columns_match_rendered_result_keys():
    q = SlayerQuery.model_validate({
        "population": "orders",
        "dimensions": ["orders.status"],
        "metrics": [{"metric": "sum(orders.amount)"}],
    })
    _attrs, cols, _sql = _meta_for(q)
    assert set(cols) == {"orders.status", "orders.amount_sum"}


def test_dimension_vs_measure_split_and_label():
    q = SlayerQuery.model_validate({
        "population": "orders",
        "dimensions": ["orders.status"],
        "metrics": [{"metric": "sum(orders.amount)"}],
    })
    attrs, _cols, _sql = _meta_for(q)
    assert "orders.status" in attrs.dimensions
    assert "orders.amount_sum" in attrs.metrics
    # Dimension label flows from the DatasetField.label.
    assert attrs.dimensions["orders.status"].label == "Order status"


def test_sum_inherits_currency_format():
    q = SlayerQuery.model_validate({"population": "orders", "metrics": [{"metric": "sum(orders.amount)"}]})
    attrs, _cols, _sql = _meta_for(q)
    fm = attrs.metrics["orders.amount_sum"]
    assert fm.format is not None
    assert fm.format.type == NumberFormatType.CURRENCY
    assert fm.format.symbol == "€"


def test_star_count_is_integer():
    q = SlayerQuery.model_validate({"population": "orders", "metrics": [{"metric": "count(orders.*)"}]})
    attrs, cols, _sql = _meta_for(q)
    assert "orders._count" in cols
    fm = attrs.metrics["orders._count"]
    assert fm.format.type == NumberFormatType.INTEGER


def test_renamed_measure_result_key_and_format():
    q = SlayerQuery.model_validate({"population": "orders", "metrics": [{"metric": "sum(orders.amount)", "alias": "rev"}]})
    attrs, cols, _sql = _meta_for(q)
    assert cols == ["rev"]
    assert "rev" in attrs.metrics


def test_joined_dimension_result_key_full_path():
    q = SlayerQuery.model_validate({
        "population": "orders",
        "dimensions": ["customers.name"],
        "metrics": [{"metric": "sum(orders.amount)"}],
    })
    _attrs, cols, _sql = _meta_for(q)
    assert "customers.name" in cols


def test_cross_model_aggregate_format_integer_for_count():
    q = SlayerQuery.model_validate({
        "population": "orders",
        "dimensions": ["orders.status"],
        "metrics": [{"metric": "sum(customers.revenue)"}],
    })
    attrs, cols, _sql = _meta_for(q)
    assert "customers.revenue_sum" in cols
    fm = attrs.metrics["customers.revenue_sum"]
    # sum inherits the target field's currency format.
    assert fm.format is not None
    assert fm.format.type == NumberFormatType.CURRENCY
    assert fm.format.symbol == "$"


# ---------------------------------------------------------------------------
# Stat/parametric aggregation display format through the full
# response-metadata path (query → plan → build_response_metadata → attributes).
# ---------------------------------------------------------------------------


def test_float_plain_aggregation_is_plain_float():
    # var_samp is in squared units — the source currency is NOT inherited.
    q = SlayerQuery.model_validate({"population": "orders", "metrics": [{"metric": "var_samp(orders.amount)"}]})
    attrs, _cols, _sql = _meta_for(q)
    fm = attrs.metrics["orders.amount_var_samp"]
    assert fm.format.type == NumberFormatType.FLOAT


def test_avg_inherits_currency_format():
    q = SlayerQuery.model_validate({"population": "orders", "metrics": [{"metric": "avg(orders.amount)"}]})
    attrs, _cols, _sql = _meta_for(q)
    fm = attrs.metrics["orders.amount_avg"]
    assert fm.format.type == NumberFormatType.CURRENCY
    assert fm.format.symbol == "€"


def test_avg_unformatted_measure_is_plain_float():
    q = SlayerQuery.model_validate({"population": "orders", "metrics": [{"metric": "avg(orders.quantity)"}]})
    attrs, _cols, _sql = _meta_for(q)
    fm = attrs.metrics["orders.quantity_avg"]
    assert fm.format.type == NumberFormatType.FLOAT


def test_preserving_unformatted_measure_omits_format_entry():
    # quantity:sum has no source format and no label → no attributes entry,
    # though the column is still projected in expected_columns.
    q = SlayerQuery.model_validate({"population": "orders", "metrics": [{"metric": "sum(orders.quantity)"}]})
    attrs, cols, _sql = _meta_for(q)
    assert "orders.quantity_sum" in cols
    assert "orders.quantity_sum" not in attrs.metrics


# ---------------------------------------------------------------------------
# Metric and dimension labels (queries/column-metadata, queries/saved-measures).
# ---------------------------------------------------------------------------


def _labelled_bundle() -> ResolvedSourceBundle:
    orders = SlayerDataset(
        name="orders", data_source="prod", source="orders", default_time_dimension="created_at",
        fields=[
            DatasetField(name="id", datatype=DataType.INTEGER, label="Order ID"),
            DatasetField(name="customer_id", datatype=DataType.INTEGER),
            DatasetField(name="amount", datatype=DataType.FLOAT, label="Amount"),
            DatasetField(name="status", datatype=DataType.STRING, label="Status"),
            DatasetField(name="created_at", datatype=DataType.DATETIME),
        ], primary_key=['id'],
        metrics=[
            DatasetMetric(name="order_count", expression="count(id)", label="Orders"),
            DatasetMetric(name="unlabelled_revenue", expression="sum(amount)"),
        ],
        aggregations=[Aggregation(name="pick", expression="MAX({value})")],
        relationships=[DatasetRelationship(to="customers", from_columns=["customer_id"], to_columns=["id"])],
    )
    customers = SlayerDataset(
        name="customers", data_source="prod", source="customers",
        fields=[
            DatasetField(name="id", datatype=DataType.INTEGER),
            DatasetField(name="name", datatype=DataType.STRING, label="Customer"),
            DatasetField(name="spend", datatype=DataType.FLOAT),
            DatasetField(name="signup_at", datatype=DataType.DATETIME),
        ], primary_key=['id'],
        metrics=[DatasetMetric(name="aov", expression="avg(spend)", label="AOV", description="Average order value")],
    )
    return ResolvedSourceBundle(dialect="postgres", population=orders, referenced_datasets=[customers])


def _labels(query: dict[str, Any]) -> tuple[dict[str, Optional[str]], dict[str, Optional[str]]]:
    """``(dimension labels, metric labels)`` per result key; an unlabelled column maps to ``None``."""
    attrs, cols, _sql = _meta_for(SlayerQuery.model_validate({"population": "orders", **query}),
                                  bundle=_labelled_bundle())
    dims = {c: (attrs.dimensions[c].label if c in attrs.dimensions else None) for c in cols}
    metrics = {c: (attrs.metrics[c].label if c in attrs.metrics else None) for c in cols}
    return dims, metrics


def test_saved_metric_label():
    _dims, metrics = _labels({"metrics": ["orders.order_count"]})
    assert metrics["orders.order_count"] == "Orders"


def test_query_label_beats_saved_label():
    _dims, metrics = _labels({"metrics": [{"metric": "orders.order_count", "label": "Order volume"}]})
    assert metrics["orders.order_count"] == "Order volume"


@pytest.mark.parametrize("metric", [
    "count(orders.id)", "count_distinct(orders.id)", "sum(orders.amount)", "avg(orders.amount)",
    "orders.unlabelled_revenue", "pick(orders.amount)", "max(orders.amount * 2)", "max(orders.amount) + 1",
    "rank(max(orders.amount), direction='desc')",
])
def test_non_observed_aggregate_inherits_no_label(metric: str):
    _dims, metrics = _labels({"metrics": [{"metric": metric, "alias": "m"}]})
    assert metrics["m"] is None


@pytest.mark.parametrize("metric", [
    "max(orders.amount)", "min(orders.amount)", "first(orders.amount, orders.created_at)",
    "last(orders.amount, orders.created_at)", "percentile_disc(orders.amount, 0.5)",
])
def test_observed_value_inherits_field_label(metric: str):
    _dims, metrics = _labels({"metrics": [{"metric": metric, "alias": "m"}]})
    assert metrics["m"] == "Amount"


@pytest.mark.parametrize(("metric", "label"), [
    ("max(orders.amount) FILTER (WHERE orders.status = 'paid')", "Amount"),
    ("max(orders.amount, partition_by=[])", "Amount"),
    ("max(orders.amount, window='90d')", "Amount"),
    ("first(orders.customers.name, orders.customers.signup_at)", "Customer"),
    ("last(orders.customers.name, orders.customers.signup_at)", "Customer"),
])
def test_modifiers_and_joins_keep_inheritance(metric: str, label: str):
    _dims, metrics = _labels({
        "time_dimensions": [{"field": "orders.created_at", "granularity": "month"}],
        "metrics": [{"metric": metric, "alias": "m"}],
    })
    assert metrics["m"] == label


def test_two_metric_columns_over_one_value_keep_their_labels():
    _dims, metrics = _labels({"metrics": [
        "orders.order_count", {"metric": "count(orders.id)", "alias": "n", "label": "Rows"},
    ]})
    assert (metrics["orders.order_count"], metrics["n"]) == ("Orders", "Rows")


def test_two_dimension_columns_over_one_field_keep_their_labels():
    dims, _metrics = _labels({"dimensions": [
        {"field": "orders.status", "alias": "a", "label": "A"},
        {"field": "orders.status", "alias": "b", "label": "B"},
    ]})
    assert (dims["a"], dims["b"]) == ("A", "B")


def test_dimension_takes_field_label():
    dims, _metrics = _labels({"dimensions": ["orders.status"]})
    assert dims["orders.status"] == "Status"


def test_dotted_saved_metric_label_and_entry_override():
    _dims, metrics = _labels({"metrics": [
        "customers.aov", {"metric": "customers.aov", "alias": "x", "label": "Mean order"},
    ]})
    assert (metrics["customers.aov"], metrics["x"]) == ("AOV", "Mean order")


def test_saved_metric_labels_beside_a_labelled_formula():
    """The reported case: saved labels win, a count inherits nothing, a shared value keeps per-column labels."""
    orders = SlayerDataset(
        name="orders", data_source="prod", source="orders",
        fields=[
            DatasetField(name="id", datatype=DataType.INTEGER, label="Order ID"),
            DatasetField(name="order_total", datatype=DataType.FLOAT, label="Order Total"),
            DatasetField(name="status", datatype=DataType.STRING, label="Status"),
        ], primary_key=['id'],
        metrics=[
            DatasetMetric(name="order_count", expression="count(id)", label="Orders"),
            DatasetMetric(name="total_revenue", expression="sum(order_total)", label="Total Revenue"),
            DatasetMetric(name="unlabelled_rev", expression="sum(order_total)"),
            DatasetMetric(name="aov", expression="sum(order_total) / nullif(count(id), 0)", label="AOV"),
        ],
    )
    q = SlayerQuery.model_validate({
        "population": "orders",
        "metrics": ["orders.order_count", "orders.total_revenue", "orders.unlabelled_rev", "orders.aov",
                    {"metric": "count(orders.id)", "alias": "n", "label": "Query label"}],
        "dimensions": ["orders.status"],
    })
    attrs, cols, _sql = _meta_for(q, bundle=ResolvedSourceBundle(
        dialect="postgres", population=orders, referenced_datasets=[]))
    labels = {c: (attrs.metrics[c].label if c in attrs.metrics else None) for c in cols if c != "orders.status"}
    assert labels == {
        "orders.order_count": "Orders", "orders.total_revenue": "Total Revenue", "orders.unlabelled_rev": None,
        "orders.aov": "AOV", "n": "Query label",
    }



class TestListCells:
    """A list cell a database returns as JSON text (Redshift's SUPER) reads as its list, by its element type."""

    @pytest.mark.parametrize(("element", "cell", "expected"), [
        (DataType.STRING, JsonText('["go","sql"]'), ["go", "sql"]),
        (DataType.INTEGER, JsonText("[]"), []),
        (DataType.DATE, JsonText('["2024-01-02", null]'), [datetime.date(2024, 1, 2), None]),
        (DataType.DATETIME, JsonText('["2024-01-02 03:04:05.5"]'), [datetime.datetime(2024, 1, 2, 3, 4, 5, 500000)]),
        (DataType.DECIMAL, JsonText("[0.1, 2]"), [Decimal("0.1"), 2]),
        (None, JsonText('[{"k": 1}]'), [{"k": 1}]),
    ])
    def test_json_text_reads_as_a_typed_list(self, element: Optional[DataType], cell: str, expected: list[Any]) -> None:
        assert list_cells([{"c": cell, "o": "x"}], columns={"c": element}) == [{"c": expected, "o": "x"}]

    def test_a_driver_list_and_null_are_kept(self) -> None:
        rows = [{"c": ["a"]}, {"c": None}]
        assert list_cells(rows, columns={"c": DataType.STRING}) == rows
