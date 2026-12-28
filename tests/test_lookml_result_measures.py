"""Measures Looker computes over the rendered result import in their order-free form; period-over-period measures
import as time shifts (spec: importers/lookml-import › Result-table measures import in their order-free form,
› Measures import as metrics)."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from slayer.core.errors import TimeAxisError
from tests._lookml_fixtures import ORDERS, import_shop, ts

SHARE = "measure: amount_share { type: percent_of_total sql: ${total_amount} ;; }"
RUNNING = "measure: amount_running { type: running_total sql: ${total_amount} ;; }"
PREVIOUS = "measure: amount_vs_previous { type: percent_of_previous sql: ${total_amount} ;; }"
#: Order 13 moved to April, so March has no orders.
NO_MARCH = ORDERS.model_copy(update={"rows": (*ORDERS.rows[:3], (13, None, "paid", 5, ts("2025-04-01 08:00")))})


def _orders(tmp_path: Path, *lines: str, **kwargs):
    return import_shop(tmp_path, views={"orders": "\n  ".join(lines)}, **kwargs)


def _monthly(imported, metric: str, *dimensions: str) -> dict[Any, Any]:
    """``metric`` of ``orders_view`` by month of ``created``, keyed ``YYYY-MM`` (with each of ``dimensions``)."""
    response = imported.execute({
        "population": "orders_view", "metrics": [{"metric": f"orders_view.{metric}", "alias": "v"}],
        "dimensions": [{"field": f"orders_view.{d}", "alias": d} for d in dimensions],
        "time_dimensions": [{"field": "orders_view.created", "granularity": "month", "alias": "t"}]})
    return {(str(row["t"])[:7], *(row[d] for d in dimensions)) if dimensions else str(row["t"])[:7]: row["v"]
            for row in response.data}


def test_a_share_of_the_total(tmp_path: Path) -> None:
    imported = _orders(tmp_path, SHARE)
    got = imported.by("orders_view.status", "orders_view.amount_share", population="orders_view")
    assert got == {"paid": pytest.approx(100 * 175 / 225), "open": pytest.approx(100 * 50 / 225)}
    assert imported.entries("orders", "amount_share", severity="adapted")


def test_a_share_is_of_the_rows_passing_the_querys_filters(tmp_path: Path) -> None:
    imported = _orders(tmp_path, SHARE)
    response = imported.execute({"population": "orders_view", "filters": ["orders_view.amount >= 50"],
                                 "dimensions": [{"field": "orders_view.status", "alias": "k"}],
                                 "metrics": [{"metric": "orders_view.amount_share", "alias": "v"}]})
    assert {r["k"]: r["v"] for r in response.data} == {"paid": pytest.approx(100 * 170 / 220),
                                                    "open": pytest.approx(100 * 50 / 220)}


def test_a_running_total_over_time(tmp_path: Path) -> None:
    imported = _orders(tmp_path, RUNNING)
    assert _monthly(imported, "amount_running") == {"2025-01": 100, "2025-02": 220, "2025-03": 225}
    assert imported.entries("orders", "amount_running", severity="adapted")


def test_a_running_total_per_group(tmp_path: Path) -> None:
    imported = _orders(tmp_path, RUNNING)
    assert _monthly(imported, "amount_running", "status") == {
        ("2025-01", "paid"): 100, ("2025-02", "paid"): 170, ("2025-03", "paid"): 175, ("2025-02", "open"): 50}


@pytest.mark.parametrize("line", [RUNNING, PREVIOUS], ids=["running_total", "percent_of_previous"])
def test_no_time_dimension(tmp_path: Path, line: str) -> None:
    imported = _orders(tmp_path, line)
    name = line.split()[1]
    with pytest.raises(TimeAxisError):
        imported.by("orders_view.status", f"orders_view.{name}", population="orders_view")


def test_against_the_previous_time_bucket(tmp_path: Path) -> None:
    """The measure as a percentage of its previous value: 120 after 100 reads 120."""
    imported = _orders(tmp_path, PREVIOUS)
    assert _monthly(imported, "amount_vs_previous") == {
        "2025-01": None, "2025-02": pytest.approx(120), "2025-03": pytest.approx(100 * 5 / 120)}
    assert imported.entries("orders", "amount_vs_previous", severity="adapted")


def test_the_previous_bucket_is_the_previous_one_present(tmp_path: Path) -> None:
    imported = _orders(tmp_path, PREVIOUS, tables=[NO_MARCH])
    assert _monthly(imported, "amount_vs_previous")["2025-04"] == pytest.approx(100 * 5 / 120)


# --------------------------------------------------------------------------- #
# Period over period
# --------------------------------------------------------------------------- #
def _period(kind: str) -> str:
    return (f"measure: amount_{kind} {{ type: period_over_period based_on: total_amount based_on_time: created_date "
            f"period: month kind: {kind} }}")


@pytest.mark.parametrize(("kind", "want"), [
    ("previous", {"2025-01": None, "2025-02": 100, "2025-03": 120}),
    ("difference", {"2025-01": None, "2025-02": 20, "2025-03": -115}),
    ("relative_change", {"2025-01": None, "2025-02": pytest.approx(0.2), "2025-03": pytest.approx(-115 / 120)}),
])
def test_period_over_period(tmp_path: Path, kind: str, want: dict[str, Any]) -> None:
    imported = _orders(tmp_path, _period(kind))
    assert _monthly(imported, f"amount_{kind}") == want
    assert not imported.entries(f"amount_{kind}")


def test_a_period_is_a_calendar_period(tmp_path: Path) -> None:
    """April compares with March, which has no orders, not with February."""
    imported = _orders(tmp_path, _period("previous"), tables=[NO_MARCH])
    assert _monthly(imported, "amount_previous")["2025-04"] is None
