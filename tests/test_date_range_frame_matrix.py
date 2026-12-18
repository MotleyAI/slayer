"""A date range is a filter on a windowed or shifted metric's rows however it is written (spec: sql/statement-assembly ›
A producer is emitted once per statement). Expected rows are main's."""

from __future__ import annotations

from typing import Any

import pytest

from tests._dev2212_fixtures import BACKENDS
from tests._two_time_fields_seed import orders_engine

CREATED = {"field": "orders.created_at", "granularity": "month"}
SHIPPED = {"field": "orders.shipped_at", "granularity": "month"}
RANGE = ["2024-02-01", "2024-04-30"]
LO, HI = "'2024-02-01'", "'2024-05-01'"
METRICS = {"window": "sum(orders.amount, window='2m')", "shift": "time_shift(sum(orders.amount), -1)"}

SHAPES: dict[str, dict[str, Any]] = {
    "frame field": {"time_dimensions": [{**CREATED, "date_range": RANGE}]},
    "another projected time field": {"time_dimensions": [CREATED, {**SHIPPED, "date_range": RANGE}],
                                     "main_time_dimension": "orders.created_at"},
    "an unprojected time field": {"time_dimensions": [CREATED],
                                  "filters": [f"orders.shipped_at >= {LO}", f"orders.shipped_at < {HI}"]},
    "one combined filter string": {"time_dimensions": [CREATED],
                                   "filters": [f"orders.created_at >= {LO} and orders.created_at < {HI}"]},
    "whole periods only": {"time_dimensions": [{**CREATED, "date_range": ["2024-02-10", "2024-04-20"]}],
                           "whole_periods_only": True},
}

#: ``(created month[, shipped month], sum, metric)`` per (metric, shape).
EXPECTED: dict[tuple[str, str], list[tuple]] = {
    ("window", "frame field"): [("2024-02", 132.0, 247.5), ("2024-03", 60.0, 192.0), ("2024-04", 8.0, 68.0)],
    ("window", "another projected time field"): [
        ("2024-01", "2024-02", 75.5, 75.5), ("2024-02", "2024-02", 12.0, 87.5), ("2024-02", "2024-03", 120.0, 120.0),
        ("2024-03", "2024-03", 60.0, 180.0)],
    ("window", "an unprojected time field"): [("2024-01", 75.5, 75.5), ("2024-02", 132.0, 207.5),
                                              ("2024-03", 60.0, 192.0)],
    ("window", "one combined filter string"): [("2024-02", 132.0, 247.5), ("2024-03", 60.0, 192.0),
                                               ("2024-04", 8.0, 68.0)],
    ("window", "whole periods only"): [("2024-02", 132.0, 247.5), ("2024-03", 60.0, 192.0)],
    ("shift", "frame field"): [("2024-02", 132.0, 115.5), ("2024-03", 60.0, 132.0), ("2024-04", 8.0, 60.0)],
    ("shift", "another projected time field"): [
        ("2024-01", "2024-02", 75.5, None), ("2024-02", "2024-02", 12.0, 75.5), ("2024-02", "2024-03", 120.0, None),
        ("2024-03", "2024-03", 60.0, 120.0)],
    ("shift", "an unprojected time field"): [("2024-01", 75.5, None), ("2024-02", 132.0, 75.5),
                                             ("2024-03", 60.0, 132.0)],
    ("shift", "one combined filter string"): [("2024-02", 132.0, 115.5), ("2024-03", 60.0, 132.0),
                                              ("2024-04", 8.0, 60.0)],
    ("shift", "whole periods only"): [("2024-02", 132.0, 115.5), ("2024-03", 60.0, 132.0)],
}


def _month(v: Any) -> str:
    return str(v)[:7]


@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.parametrize("shape", sorted(SHAPES))
@pytest.mark.parametrize("metric", sorted(METRICS))
async def test_rows_are_unchanged(backend: str, metric: str, shape: str) -> None:
    query = {"population": "orders", **SHAPES[shape],
             "metrics": [{"metric": "sum(orders.amount)", "alias": "s"}, {"metric": METRICS[metric], "alias": "v"}]}
    async with orders_engine(backend) as engine:
        resp = await engine.execute(query)
    times = [td["field"] for td in SHAPES[shape]["time_dimensions"]]
    assert sorted((*(_month(r[t]) for t in times), r["s"], r["v"]) for r in resp.data) == EXPECTED[(metric, shape)]
