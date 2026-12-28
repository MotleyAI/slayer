"""The LookML importer reads every known ambiguous form, and every adapted form, with Looker's numbers
(importers principle 1; spec: importers/lookml-import › The importer is checked against Looker's numbers)."""

from __future__ import annotations

from typing import Any

import pytest

from tests._dev2171_fixtures import seed
from tests._lookml_fixtures import FIXTURES, run_import

UPPER_COUNTS = {"PAID": 2, "OPEN": 1}


@pytest.fixture(scope="module")
def imported(tmp_path_factory: pytest.TempPathFactory):
    base = tmp_path_factory.mktemp("meaning")
    return run_import(FIXTURES / "meaning", base, database=seed(base))


def _counts(imported, dataset: str, dimension: str) -> dict[Any, int]:
    return imported.by(f"{dataset}.{dimension}", f"count({dataset}.*)", population=dataset)


def _values(imported, dataset: str, *names: str) -> dict[str, Any]:
    return {name: imported.value(f"{dataset}.{name}", population=dataset) for name in names}


def _daily(imported, metric: str) -> list[Any]:
    response = imported.execute({
        "population": "orders_view", "metrics": [{"metric": f"orders_view.{metric}", "alias": "v"}],
        "time_dimensions": [{"field": "orders_view.created", "granularity": "day", "alias": "t"}],
        "order": [{"field": "orders_view.created", "direction": "asc"}]})
    return [row["v"] for row in response.data]


def test_dimensions_read_the_physical_columns(imported) -> None:
    assert _counts(imported, "orders_view", "status_upper") == UPPER_COUNTS
    assert _counts(imported, "orders_view", "is_paid") == {True: 2, False: 1}
    assert imported.per_order("amount_x2") == {1: 20, 2: 40, 3: 10}


def test_a_list_column(imported) -> None:
    tags = imported.field("orders_view", "tags")
    assert (tags["datatype"], tags["element_type"]) == ("Array", "String")


def test_raw_aggregates_filtered_helpers_and_dotted_references(imported) -> None:
    names = ("total", "paid_cnt", "paid_amount", "paid_sum", "via_dotted", "via_plain", "share", "tag_cnt")
    assert _values(imported, "orders_view", *names) == pytest.approx({
        "total": 35, "paid_cnt": 2, "paid_amount": 30, "paid_sum": 30, "via_dotted": 30, "via_plain": 30, "share": 10,
        "tag_cnt": 2})


@pytest.mark.parametrize("refused", ["tag_kinds", "windowed"])
def test_each_refusal_is_in_the_report(imported, refused: str) -> None:
    assert refused not in imported.own("orders_view", "metrics")
    assert imported.entries("orders", refused, severity="dropped")


def test_a_dimension_named_like_a_column_it_does_not_read(imported) -> None:
    assert _counts(imported, "orders_clash_view", "status") == {"open": 1, "paid": 1, "x": 1}
    assert _counts(imported, "orders_clash_view", "status_upper") == UPPER_COUNTS
    assert _counts(imported, "orders_clash_view", "is_paid") == {True: 2, False: 1}
    # a measure filter names the dimension, never the column of its name
    assert _values(imported, "orders_clash_view", "paid_cnt", "paid_by_column", "paid_by_dimension") == {
        "paid_cnt": 2, "paid_by_column": 30, "paid_by_dimension": 20}


def test_a_join_key_named_like_another_column(imported) -> None:
    assert imported.by("orders.customers.name", "count(orders.orders.*)", population="orders") == {"Ann": 2, "Bo": 1}
    assert imported.by("orders_clash.customers.name", "count(orders_clash.orders_clash.*)",
                       population="orders_clash") == {"Bo": 2, "Ann": 1}


def test_a_self_named_transform(imported) -> None:
    assert _counts(imported, "orders_self_view", "status") == UPPER_COUNTS
    assert imported.value("orders_self_view.paid_sum", population="orders_self_view") == 30
    assert imported.value("orders_self_view.lower_paid_sum", population="orders_self_view") in (None, 0)


def test_the_order_free_forms(imported) -> None:
    assert list(imported.value("orders_view.statuses", population="orders_view")) == ["OPEN", "PAID"]
    assert imported.by("orders_view.status_upper", "orders_view.total_share", population="orders_view") == {
        "PAID": pytest.approx(100 * 30 / 35), "OPEN": pytest.approx(100 * 5 / 35)}
    assert _daily(imported, "total_running") == [10, 30, 35]
    assert _daily(imported, "total_vs_previous") == [None, pytest.approx(200), pytest.approx(25)]
    for name in ("total_share", "total_running", "total_vs_previous"):
        assert imported.entries("orders", name, severity="adapted"), name
    assert imported.entries("orders", "statuses", severity="info")


def test_the_query_free_forms(imported) -> None:
    assert imported.value("orders_inner.orders.total", population="orders_inner") == 35
    assert _values(imported, "orders_full", "customers.count", "orders.total") == {"customers.count": 2,
                                                                                    "orders.total": 35}
    for name in ("orders_inner", "orders_full"):
        assert imported.entries(name, "customers", severity="adapted"), name
    assert not imported.entries("orders_clash", severity="adapted")
