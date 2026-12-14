"""The OSI round trip's coverage check: every exported field, metric and relationship route must have run."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from slayer.core.enums import DataType
from tests._osi_export_fixtures import col, customers, orders, orders_fields, slayer_metric
from tests._osi_export_helpers import coverage_gaps, export_datasets, make_env

_KEEP = ("id", "customer_id", "amount", "region", "ordered_on")
_ORDER_DIMS = [*_KEEP, "segment"]
_CUSTOMER_DIMS = ["id", "segment", "discount", "rate", "email"]
_ORDER_METRICS = ["revenue", "n", "discounted"]
_ALL_FIELDS = {"population": "orders", "dimensions": _ORDER_DIMS}
_UNGROUPED = {"population": "orders", "metrics": _ORDER_METRICS}
_GROUPED = {"population": "orders", "metrics": _ORDER_METRICS, "dimensions": ["region"]}
_ACROSS = {"population": "orders", "dimensions": ["customers.segment"], "metrics": ["revenue"]}
_CUSTOMER_PAYLOADS = [
    {"population": "customers", "dimensions": _CUSTOMER_DIMS},
    {"population": "customers", "metrics": ["n_customers"]},
    {"population": "customers", "metrics": ["n_customers"], "dimensions": ["segment"]},
]
FULL = [_ALL_FIELDS, _UNGROUPED, _GROUPED, _ACROSS, *_CUSTOMER_PAYLOADS]


@pytest.fixture
async def document(tmp_path: Path) -> dict[str, Any]:
    env = await make_env(tmp_path, dialect="duckdb")
    fields = [c for c in orders_fields() if c.name in _KEEP] + [col("segment", DataType.STRING, "customers.segment")]
    metrics = [slayer_metric("revenue", "sum(amount)"), slayer_metric("n", "count(*)"),
               slayer_metric("discounted", "sum(amount * customers.rate)")]
    result = await export_datasets(env, customers(metrics=[slayer_metric("n_customers", "count(*)")]),
                                   orders(fields=fields, metrics=metrics))
    return result.document


def _without(payloads: list[dict[str, Any]], *dropped: dict[str, Any]) -> list[dict[str, Any]]:
    return [p for p in payloads if all(p is not d for d in dropped)]


def test_the_full_set_has_no_gap(document: dict[str, Any]) -> None:
    assert coverage_gaps(document=document, payloads=FULL) == []


def test_a_field_never_grouped_by_is_a_gap(document: dict[str, Any]) -> None:
    all_but_amount = {"population": "orders", "dimensions": [d for d in _ORDER_DIMS if d != "amount"]}
    payloads = [all_but_amount, *_without(FULL, _ALL_FIELDS)]
    assert coverage_gaps(document=document, payloads=payloads) == ["field orders.amount"]


def test_a_metric_never_run_ungrouped_is_a_gap(document: dict[str, Any]) -> None:
    assert coverage_gaps(document=document, payloads=_without(FULL, _UNGROUPED)) == [
        "metric orders.discounted ungrouped", "metric orders.n ungrouped", "metric orders.revenue ungrouped",
    ]


def test_a_metric_never_run_grouped_is_a_gap(document: dict[str, Any]) -> None:
    assert coverage_gaps(document=document, payloads=_without(FULL, _GROUPED)) == [
        "metric orders.discounted grouped", "metric orders.n grouped",
    ]


def test_a_route_never_crossed_is_a_gap(document: dict[str, Any]) -> None:
    no_segment = {"population": "orders", "dimensions": list(_KEEP)}
    no_discounted = {"population": "orders", "metrics": ["revenue", "n"]}
    payloads = [no_segment, no_discounted, {**no_discounted, "dimensions": ["region"]}, *_CUSTOMER_PAYLOADS]
    assert "relationship orders.customers" in coverage_gaps(document=document, payloads=payloads)


def test_a_metric_reading_across_a_route_crosses_it(document: dict[str, Any]) -> None:
    payloads = [{"population": "orders", "dimensions": list(_KEEP)}, _UNGROUPED, _GROUPED, *_CUSTOMER_PAYLOADS]
    assert "relationship orders.customers" not in coverage_gaps(document=document, payloads=payloads)


async def test_a_rowset_read_across_a_route_crosses_it(tmp_path: Path) -> None:
    env = await make_env(tmp_path, dialect="duckdb")
    fields = [c for c in orders_fields() if c.name in _KEEP]
    across = await export_datasets(env, customers(), orders(
        fields=fields, metrics=[slayer_metric("customer_rows", "count(customers.*)")]))
    gaps = coverage_gaps(document=across.document, payloads=[{"population": "orders", "metrics": ["customer_rows"]}])
    assert "relationship orders.customers" not in gaps


def test_qualified_spellings_and_time_dimensions_count(document: dict[str, Any]) -> None:
    month = [{"field": "orders.ordered_on", "granularity": "month"}]
    payloads = [
        {"population": "orders", "dimensions": [f"orders.{d}" for d in _ORDER_DIMS if d != "ordered_on"],
         "time_dimensions": month},
        {"population": "orders", "metrics": [f"orders.{m}" for m in _ORDER_METRICS]},
        {"population": "orders", "metrics": [f"orders.{m}" for m in _ORDER_METRICS], "time_dimensions": month},
        _ACROSS, *_CUSTOMER_PAYLOADS,
    ]
    assert coverage_gaps(document=document, payloads=payloads) == []
