"""A native derived table imports as a saved query over its explore's composite (spec: importers/lookml-import ›
A native derived table imports as a saved query over its explore)."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from tests._lookml_fixtures import BANDS, JOIN_CUSTOMERS, MODEL_HEAD, dim, explore, import_shop, view

TOTALS = {1: 150, 2: 70, None: 5}
JOIN_TOTALS = ("join: customer_totals { relationship: many_to_one "
               "sql_on: ${orders.customer_id} = ${customer_totals.customer_id} ;; }")
BACK = {150: 2, 70: 1, None: 1}


def _totals(*extra: str, source: str = "orders", name: str = "customer_totals") -> str:
    """A derived table of each customer's total amount over explore ``source``."""
    double = "  dimension: double { type: number }\n" if any("derived_column" in line for line in extra) else ""
    return (f"view: {name} {{\n  derived_table: {{\n    explore_source: {source} {{\n"
            "      column: customer_id { field: orders.customer_id }\n"
            "      column: total { field: orders.total_amount }\n      " + "\n      ".join(extra) + "\n    }\n  }\n"
            "  dimension: customer_id { type: number }\n  dimension: total { type: number }\n" + double + "}\n")


def _import(tmp_path: Path, *explore_lines: str, totals: str | None = None, views_orders: str | None = None,
            **files: str):
    model = explore("orders", *explore_lines, JOIN_CUSTOMERS)
    return import_shop(tmp_path, model=model, views={"orders": views_orders} if views_orders else None,
                       files={"views/customer_totals.view.lkml": totals or _totals(), **files})


def _rows(imported, field: str = "total", name: str = "customer_totals_view") -> dict[Any, Any]:
    response = imported.execute({"population": name, "dimensions": [{"field": f"{name}.customer_id", "alias": "k"},
                                                                    {"field": f"{name}.{field}", "alias": "v"}]})
    return {row["k"]: row["v"] for row in response.data}


def test_totals_per_customer(tmp_path: Path) -> None:
    imported = _import(tmp_path)
    assert _rows(imported) == TOTALS
    stored = imported.stored("customer_totals_view")
    assert stored.hidden is True
    assert stored.source_queries


def test_a_filter_of_the_derived_table(tmp_path: Path) -> None:
    imported = _import(tmp_path, totals=_totals('filters: [orders.status: "paid"]'))
    assert _rows(imported) == {1: 100, 2: 70, None: 5}


def test_a_derived_column(tmp_path: Path) -> None:
    imported = _import(tmp_path, totals=_totals("derived_column: double { sql: total * 2 ;; }"))
    assert _rows(imported, "double") == {1: 300, 2: 140, None: 10}


def test_joined_back_into_its_own_explore(tmp_path: Path) -> None:
    imported = _import(tmp_path, JOIN_TOTALS)
    assert imported.by("orders.customer_totals.total", "orders.orders.count", population="orders") == BACK
    assert _rows(imported) == TOTALS
    assert "customer_totals" in imported.members("orders")
    hidden = imported.stored("orders_for_customer_totals")
    assert hidden.hidden is True
    assert set(imported.members("orders_for_customer_totals")) == {"orders", "customers"}


def test_joined_back_with_a_filter_on_the_explore(tmp_path: Path) -> None:
    imported = _import(tmp_path, JOIN_TOTALS, "sql_always_where: ${orders.status} = 'paid' ;;")
    assert _rows(imported) == {1: 100, 2: 70, None: 5}
    assert imported.value("orders.orders.count", population="orders") == 3


def test_the_hidden_composite_keeps_join_types(tmp_path: Path) -> None:
    """Looker's query for the derived table still applies the explore's always-joined inner join."""
    model = explore("orders", "always_join: [customers]", JOIN_TOTALS,
                    "join: customers { type: inner relationship: many_to_one "
                    "sql_on: ${orders.customer_id} = ${customers.id} ;; }")
    imported = import_shop(tmp_path, model=model, files={"views/customer_totals.view.lkml": _totals()})
    assert _rows(imported) == {1: 150, 2: 70}
    assert imported.members("orders_for_customer_totals")["customers"]["type"] == "inner"


def test_joined_back_under_always_join(tmp_path: Path) -> None:
    imported = _import(tmp_path, JOIN_TOTALS, "always_join: [customer_totals]")
    assert "customer_totals_view" not in imported.names()
    assert set(imported.members("orders")) == {"orders", "customers"}
    assert imported.entries("customer_totals", "always_join", severity="dropped")
    assert imported.value("orders.orders.total_amount", population="orders") == 225


def test_joined_back_under_a_filter_that_reads_it(tmp_path: Path) -> None:
    imported = _import(tmp_path, JOIN_TOTALS, "sql_always_where: ${customer_totals.total} > 0 ;;")
    assert "customer_totals_view" not in imported.names()
    assert imported.entries("customer_totals", "sql_always_where", severity="dropped")
    assert "orders_view" in imported.names()


def test_joined_back_through_another_derived_table(tmp_path: Path) -> None:
    """``big_customers`` is computed from ``customer_totals`` and joined into the explore both come from."""
    big = ("view: big_customers {\n  derived_table: {\n    explore_source: totals {\n"
           "      column: customer_id { field: customer_totals.customer_id }\n"
           "      column: total { field: customer_totals.total }\n"
           '      filters: [customer_totals.total: ">=100"]\n    }\n  }\n'
           "  dimension: customer_id { type: number }\n  dimension: total { type: number }\n}\n")
    join = ("join: big_customers { relationship: many_to_one "
            "sql_on: ${orders.customer_id} = ${big_customers.customer_id} ;; }")
    model = explore("orders", join, JOIN_CUSTOMERS) + explore("totals", "view_name: customer_totals")
    imported = import_shop(tmp_path, model=model, files={"views/customer_totals.view.lkml": _totals(),
                                                         "views/big_customers.view.lkml": big})
    assert _rows(imported) == TOTALS
    assert _rows(imported, name="big_customers_view") == {1: 150}
    assert imported.by("orders.big_customers.total", "orders.orders.count", population="orders") == {150: 2, None: 2}


def test_joined_back_behind_an_always_joined_join(tmp_path: Path) -> None:
    """``bands`` is joined from ``customer_totals`` and always joined, so Looker's own query needs the derived table."""
    bands = view("bands", dim("name", "string"), dim("lo"), dim("hi"))
    join = ("join: bands { relationship: many_to_one "
            "sql_on: ${customer_totals.total} >= ${bands.lo} AND ${customer_totals.total} < ${bands.hi} ;; }")
    model = explore("orders", JOIN_TOTALS, join, "always_join: [bands]", JOIN_CUSTOMERS)
    imported = import_shop(tmp_path, model=model, tables=[BANDS],
                           files={"views/customer_totals.view.lkml": _totals(), "views/bands.view.lkml": bands})
    assert "customer_totals_view" not in imported.names()
    assert imported.entries("customer_totals", "always_join", severity="dropped")


def test_a_derived_table_reading_an_explore_field_that_reads_another(tmp_path: Path) -> None:
    """``tagged`` reads ``orders.big``, which reads ``customer_totals``: ``tagged`` depends on it, not the reverse."""
    tagged = ("view: tagged {\n  derived_table: {\n    explore_source: orders {\n"
              "      column: id { field: orders.id }\n      column: big { field: orders.big }\n    }\n  }\n"
              "  dimension: id { type: number }\n  dimension: big { type: yesno }\n}\n")
    join = "join: tagged { relationship: one_to_one sql_on: ${orders.id} = ${tagged.id} ;; }"
    imported = _import(tmp_path, JOIN_TOTALS, join, **{"views/tagged.view.lkml": tagged},
                       views_orders="dimension: big { type: yesno sql: ${customer_totals.total} >= 100 ;; }")
    assert _rows(imported) == TOTALS
    response = imported.execute({"population": "tagged_view", "dimensions": [
        {"field": "tagged_view.id", "alias": "k"}, {"field": "tagged_view.big", "alias": "v"}]})
    assert {row["k"]: row["v"] for row in response.data} == {10: True, 11: True, 12: False, 13: False}


def test_two_models_sharing_a_derived_table_keep_the_first_ones(tmp_path: Path) -> None:
    second = MODEL_HEAD + "\n" + explore("orders", JOIN_CUSTOMERS, "sql_always_where: ${orders.status} = 'paid' ;;")
    imported = _import(tmp_path, **{"zz.model.lkml": second})
    assert _rows(imported) == TOTALS
    assert imported.entries("customer_totals", "zz", "reads differently", severity="info")


def test_a_derived_fields_access_grant_is_reported(tmp_path: Path) -> None:
    totals = _totals().replace("dimension: total { type: number }",
                               "dimension: total { type: number required_access_grants: [finance] }")
    imported = _import(tmp_path, totals=totals)
    assert _rows(imported) == TOTALS
    assert imported.entries("customer_totals", "total", "required_access_grants", severity="unconverted")


@pytest.mark.parametrize(("line", "names"), [
    ("bind_all_filters: yes", "bind_all_filters"),
    ("bind_filters: { from_field: orders.status to_field: orders.status }", "bind_filters"),
    ("expression_custom_filter: ${orders.amount} > 10 ;;", "expression_custom_filter"),
    ("derived_column: double { sql: MY_UDF((total ;; }", "double"),
])
def test_a_derived_table_that_does_not_import(tmp_path: Path, line: str, names: str) -> None:
    imported = _import(tmp_path, totals=_totals(line))
    assert "customer_totals_view" not in imported.names()
    assert imported.entries("customer_totals", names, severity="dropped")
    assert imported.value("orders.orders.count", population="orders") == 4


def test_a_derived_table_over_an_explore_that_did_not_import(tmp_path: Path) -> None:
    imported = _import(tmp_path, totals=_totals(source="ghost"))
    assert "customer_totals_view" not in imported.names()
    assert imported.entries("customer_totals", "ghost", severity="dropped")
