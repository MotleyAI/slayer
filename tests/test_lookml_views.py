"""Views import as hidden datasets, dimensions as fields, measures as metrics (spec: importers/lookml-import ›
A view imports as a hidden dataset, › Dimensions import as fields, › Measures import as metrics, › Distinct measures
count each key once, › Measure filters import with Looker's filter expressions)."""

from __future__ import annotations

import datetime
import json
from pathlib import Path

import pytest

from tests._lookml_fixtures import BANDS, ORDER_ITEMS, ORDERS, dim, import_shop, ts, view, with_rows

PAID_ORDERS = view("paid_orders", "derived_table: { sql: SELECT id, amount FROM orders WHERE status = 'paid' ;; }",
                   dim("id"), dim("amount"), table="")


def _orders(tmp_path: Path, *lines: str, **kwargs):
    return import_shop(tmp_path, views={"orders": "\n  ".join(lines)}, **kwargs)


def _count(imported, name: str = "orders_view") -> int:
    return imported.value(f"count({name}.*)", population=name)


# --------------------------------------------------------------------------- #
# › A view imports as a hidden dataset
# --------------------------------------------------------------------------- #
def test_a_table_view(tmp_path: Path) -> None:
    imported = import_shop(tmp_path)
    orders = imported.stored("orders_view")
    assert orders.hidden is True
    assert orders.source == "orders"
    assert _count(imported) == 4


def test_a_sql_derived_table(tmp_path: Path) -> None:
    imported = import_shop(tmp_path, files={"views/paid_orders.view.lkml": PAID_ORDERS})
    assert imported.stored("paid_orders_view").hidden is True
    assert _count(imported, "paid_orders_view") == 3


@pytest.mark.parametrize(("reads", "want"), [("paid_orders", 2), ("orders", 3)], ids=["a_query", "a_table"])
def test_a_derived_table_reading_another_views_table(tmp_path: Path, reads: str, want: int) -> None:
    big = view("big", f"derived_table: {{ sql: SELECT * FROM ${{{reads}.SQL_TABLE_NAME}} WHERE amount >= 50 ;; }}",
               dim("id"), dim("amount"), table="")
    imported = import_shop(tmp_path, files={"views/paid_orders.view.lkml": PAID_ORDERS, "views/big.view.lkml": big})
    assert _count(imported, "big_view") == want


@pytest.mark.parametrize("sql", ["DELETE FROM orders", "SELECT id FROM orders; DELETE FROM orders"],
                         ids=["a_write", "a_write_after_a_query"])
def test_a_derived_table_that_writes_is_not_imported(tmp_path: Path, sql: str) -> None:
    writes = view("purge", f"derived_table: {{ sql: {sql} ;; }}", dim("id"), table="")
    imported = import_shop(tmp_path, files={"views/purge.view.lkml": writes})
    assert "purge_view" not in imported.names()
    assert imported.entries("purge", "read-only", severity="dropped")
    assert _count(imported) == 4


@pytest.mark.parametrize(("key", "line"), [
    ("persist_for", 'persist_for: "24 hours"'),
    ("datagroup_trigger", "datagroup_trigger: nightly"),
    ("sql_trigger_value", "sql_trigger_value: SELECT CURRENT_DATE ;;"),
    ("materialized_view", "materialized_view: yes"),
])
def test_a_persisted_derived_table(tmp_path: Path, key: str, line: str) -> None:
    paid = PAID_ORDERS.replace("derived_table: {", f"derived_table: {{ {line}")
    imported = import_shop(tmp_path, files={"views/paid_orders.view.lkml": paid})
    assert _count(imported, "paid_orders_view") == 3
    assert imported.entries("paid_orders", key, severity="info")
    assert not imported.entries("paid_orders", severity="dropped")


def test_an_aggregate_table_is_reported_for_information(tmp_path: Path) -> None:
    model = ("explore: orders {\n  aggregate_table: by_status {\n    query: { dimensions: [orders.status] "
             "measures: [orders.count] }\n    materialization: { persist_for: \"1 hour\" }\n  }\n}\n")
    imported = import_shop(tmp_path, model=model)
    assert imported.entries("aggregate_table", severity="info")
    assert imported.value("orders.orders.count", population="orders") == 4


def test_a_view_with_no_table_and_no_query_reads_the_table_of_its_name(tmp_path: Path) -> None:
    bands = view("bands", dim("name", "string"), dim("lo"), table="")
    imported = import_shop(tmp_path, files={"views/bands.view.lkml": bands}, tables=[BANDS])
    assert imported.stored("bands_view").source == "bands"
    assert _count(imported, "bands_view") == 2
    assert not imported.entries("bands")


def test_a_views_label_and_description(tmp_path: Path) -> None:
    imported = _orders(tmp_path, 'label: "All orders"', 'description: "One row per order"')
    assert imported.stored("orders_view").description == "One row per order"
    assert "All orders" in json.dumps(imported.dump("orders_view"))


# --------------------------------------------------------------------------- #
# › Dimensions import as fields
# --------------------------------------------------------------------------- #
def test_a_dimension_without_sql(tmp_path: Path) -> None:
    imported = import_shop(tmp_path)
    assert set(imported.by("orders_view.status", "count(orders_view.*)", population="orders_view")) == {"open", "paid"}


def test_a_yesno_dimension(tmp_path: Path) -> None:
    imported = _orders(tmp_path, "dimension: is_big { type: yesno sql: ${amount} >= 70 ;; }")
    assert imported.field("orders_view", "is_big")["datatype"] == "Boolean"
    assert imported.per_order("is_big") == {10: True, 11: False, 12: True, 13: False}


def test_types_follow_the_database_then_the_dimension(tmp_path: Path) -> None:
    imported = _orders(tmp_path, "dimension: zip { type: zipcode sql: ${TABLE}.status ;; }",
                       "dimension: made_on { type: date sql: CAST(${TABLE}.created_at AS DATE) ;; }",
                       "dimension: made_at { type: date_time sql: ${TABLE}.created_at ;; }")
    types = {name: imported.field("orders_view", name)["datatype"]
             for name in ("id", "status", "amount", "zip", "made_on", "made_at")}
    assert types == {"id": "Integer", "status": "String", "amount": "Integer", "zip": "String", "made_on": "Date",
                     "made_at": "DateTime"}
    assert imported.per_order("made_on")[10] == datetime.date(2025, 1, 5)


def test_a_primary_key(tmp_path: Path) -> None:
    assert import_shop(tmp_path).stored("orders_view").primary_key == ["id"]


@pytest.mark.parametrize(("style", "want"), [
    ("integer", {13: "0 to 49", 11: "50 to 99", 12: "50 to 99", 10: "100 or Above"}),
    ("classic", {13: "T01 [0,50)", 11: "T02 [50,100)", 12: "T02 [50,100)", 10: "T03 [100,inf)"}),
    ("interval", {13: "[0,50)", 11: "[50,100)", 12: "[50,100)", 10: "[100,inf)"}),
    ("relational", {13: ">=0 and < 50", 11: ">=50 and < 100", 12: ">=50 and < 100", 10: ">=100"}),
])
def test_a_tier(tmp_path: Path, style: str, want: dict[int, str]) -> None:
    imported = _orders(
        tmp_path, f"dimension: amount_tier {{ type: tier tiers: [0, 50, 100] style: {style} sql: ${{amount}} ;; }}")
    assert imported.per_order("amount_tier") == want


def test_a_tier_below_its_first_bound(tmp_path: Path) -> None:
    imported = _orders(tmp_path, "dimension: amount_tier { type: tier tiers: [50, 100] style: integer "
                                 "sql: ${amount} ;; }")
    assert imported.per_order("amount_tier") == {13: "Below 50", 11: "50 to 99", 12: "50 to 99", 10: "100 or Above"}


def test_a_case_dimension(tmp_path: Path) -> None:
    imported = _orders(tmp_path, 'dimension: size { case: { when: { sql: ${amount} >= 100 ;; label: "big" } '
                                 'when: { sql: ${amount} >= 50 ;; label: "mid" } else: "small" } }')
    assert imported.per_order("size") == {10: "big", 11: "mid", 12: "mid", 13: "small"}


def test_a_dimension_reading_another(tmp_path: Path) -> None:
    imported = _orders(tmp_path, "dimension: double { type: number sql: ${amount} * 2 ;; }",
                       "dimension: quad { type: number sql: ${double} * 2 ;; }")
    assert imported.per_order("quad") == {10: 400, 11: 200, 12: 280, 13: 20}


def test_a_dimensions_presentation(tmp_path: Path) -> None:
    imported = _orders(tmp_path, 'dimension: net { type: number sql: ${TABLE}.amount ;; label: "Net amount" '
                                 'description: "After discounts" hidden: yes group_label: "Money" '
                                 "value_format_name: usd }")
    net = imported.field("orders_view", "net")
    assert (net["label"], net["description"], net["hidden"], net["group_labels"]) == (
        "Net amount", "After discounts", True, ["Money"])
    assert net["format"]["type"] == "currency"
    assert not imported.entries("net")


@pytest.mark.parametrize("line", [
    "dimension: spot { type: location sql_latitude: ${TABLE}.amount ;; sql_longitude: ${TABLE}.amount ;; }",
    "dimension: spot { type: distance start_location_field: a end_location_field: b units: miles }",
], ids=["location", "distance"])
def test_a_location(tmp_path: Path, line: str) -> None:
    imported = _orders(tmp_path, line)
    assert "spot" not in imported.own("orders_view", "fields")
    assert imported.entries("orders", "spot", severity="dropped")
    assert {"id", "status", "amount", "created"} <= imported.own("orders_view", "fields")


def test_a_fields_access_grant_is_reported_as_a_security_rule(tmp_path: Path) -> None:
    imported = _orders(tmp_path, dim("secret_amount", "number", "${TABLE}.amount", "required_access_grants: [payroll]"))
    assert "secret_amount" in imported.own("orders_view", "fields")
    assert imported.entries("secret_amount", "required_access_grants", severity="unconverted")


def test_unmapped_presentation_goes_to_the_report(tmp_path: Path) -> None:
    imported = _orders(tmp_path, 'dimension: net { type: number sql: ${TABLE}.amount ;; value_format: "0.0,\\"K\\"" '
                                 'tags: ["money"] }')
    assert imported.per_order("net")[10] == 100
    assert imported.entries("net", "value_format")


# --------------------------------------------------------------------------- #
# › Measures import as metrics
# --------------------------------------------------------------------------- #
def test_the_plain_types(tmp_path: Path) -> None:
    imported = _orders(
        tmp_path, "measure: buyers { type: count_distinct sql: ${customer_id} ;; }",
        "measure: mean { type: average sql: ${amount} ;; }", "measure: least { type: min sql: ${amount} ;; }",
        "measure: most { type: max sql: ${amount} ;; }", "measure: middle { type: median sql: ${amount} ;; }",
        "measure: p75 { type: percentile percentile: 75 sql: ${amount} ;; }")
    got = {name: imported.value(f"orders_view.{name}", population="orders_view")
           for name in ("count", "total_amount", "buyers", "mean", "least", "most", "middle", "p75")}
    # a percentile interpolates, as the databases' own percentile does: 75% of 5, 50, 70, 100 is 77.5
    assert got == {"count": 4, "total_amount": 225, "buyers": 2, "mean": pytest.approx(56.25), "least": 5, "most": 100,
                   "middle": pytest.approx(60), "p75": pytest.approx(77.5)}
    assert not imported.marked("dropped")


def test_a_measure_over_measures(tmp_path: Path) -> None:
    imported = _orders(tmp_path, "measure: aov { type: number sql: ${total_amount} / NULLIF(${count}, 0) ;; }")
    assert imported.value("orders_view.aov", population="orders_view") == pytest.approx(56.25)


def test_a_chain_of_measures(tmp_path: Path) -> None:
    imported = _orders(tmp_path, "measure: quad { type: number sql: ${double} * 2 ;; }",
                       "measure: double { type: number sql: ${total_amount} * 2 ;; }")
    assert imported.value("orders_view.quad", population="orders_view") == 900


def test_a_raw_aggregate_in_a_number_measure(tmp_path: Path) -> None:
    imported = _orders(tmp_path, "measure: paid_total { type: number "
                                 "sql: SUM(CASE WHEN ${status} = 'paid' THEN ${amount} END) ;; }")
    assert imported.value("orders_view.paid_total", population="orders_view") == 175


def test_a_list(tmp_path: Path) -> None:
    imported = _orders(tmp_path, "measure: statuses { type: list list_field: status }")
    assert list(imported.value("orders_view.statuses", population="orders_view")) == ["open", "paid"]
    assert imported.entries("orders", "statuses", severity="info")
    assert not imported.marked("adapted")


def test_a_cycle(tmp_path: Path) -> None:
    imported = _orders(tmp_path, "measure: a { type: number sql: ${b} + 1 ;; }",
                       "measure: b { type: number sql: ${a} + 1 ;; }")
    assert not {"a", "b"} & imported.own("orders_view", "metrics")
    assert imported.entries("orders", "cycle", severity="dropped")
    assert imported.value("orders_view.total_amount", population="orders_view") == 225


@pytest.mark.parametrize(("line", "names"), [
    ("measure: odd { type: frobnicate sql: ${amount} ;; }", "frobnicate"),
    ("measure: odd { type: sum sql: MY_UDF((${amount} ;; }", "MY_UDF"),
], ids=["a_type_with_no_rule", "sql_that_does_not_read"])
def test_a_measure_that_does_not_import(tmp_path: Path, line: str, names: str) -> None:
    imported = _orders(tmp_path, line)
    assert "odd" not in imported.own("orders_view", "metrics")
    assert imported.entries("orders", "odd", names, severity="dropped")
    assert imported.value("orders_view.count", population="orders_view") == 4


def test_a_measures_presentation(tmp_path: Path) -> None:
    imported = _orders(tmp_path, 'measure: revenue { type: sum sql: ${amount} ;; label: "Revenue" '
                                 'description: "All amounts" hidden: yes value_format_name: usd }')
    [revenue] = [m for m in imported.dump("orders_view")["metrics"] if m["name"] == "revenue"]
    assert (revenue["label"], revenue["description"], revenue["hidden"]) == ("Revenue", "All amounts", True)
    assert imported.dump("orders_view")["meta"]["lookml"]["revenue"]["value_format_name"] == "usd"
    assert imported.entries("revenue", "value_format_name", severity="info")


# --------------------------------------------------------------------------- #
# › Distinct measures count each key once
# --------------------------------------------------------------------------- #
def _items(tmp_path: Path, *lines: str, **kwargs):
    return import_shop(tmp_path, views={"order_items": "\n  ".join(lines)}, **kwargs)


def _shipping(kind: str, extra: str = "") -> str:
    return f"measure: shipping_{kind} {{ type: {kind} sql_distinct_key: ${{order_id}} ;; sql: ${{shipping}} ;; {extra} }}"


def test_a_value_repeated_on_every_item(tmp_path: Path) -> None:
    imported = _items(tmp_path, "measure: total_shipping { type: sum_distinct sql_distinct_key: ${order_id} ;; "
                                "sql: ${shipping} ;; }")
    assert imported.value("order_items_view.total_shipping", population="order_items_view") == 18
    assert imported.by("order_items_view.sku", "order_items_view.total_shipping", population="order_items_view") == {
        "a": 12, "b": 8, "c": 6}


def test_the_other_distinct_types(tmp_path: Path) -> None:
    imported = _items(tmp_path, _shipping("average_distinct"), _shipping("median_distinct"),
                      _shipping("percentile_distinct", "percentile: 50"))
    for kind in ("average_distinct", "median_distinct", "percentile_distinct"):
        assert imported.value(f"order_items_view.shipping_{kind}", population="order_items_view") == pytest.approx(6)


def test_a_null_key_is_no_key(tmp_path: Path) -> None:
    imported = _items(tmp_path, _shipping("sum_distinct"),
                      tables=[with_rows(ORDER_ITEMS, (104, None, "d", 1, 9), (105, None, "d", 1, 9))])
    assert imported.value("order_items_view.shipping_sum_distinct", population="order_items_view") == 18


def test_a_key_with_differing_values_takes_one_of_them(tmp_path: Path) -> None:
    """Looker leaves the choice undefined: order 10's shipping reads 8 or 3, never both."""
    imported = _items(tmp_path, _shipping("sum_distinct"), tables=[with_rows(ORDER_ITEMS, (104, 10, "d", 1, 3))])
    assert imported.value("order_items_view.shipping_sum_distinct", population="order_items_view") in (18, 13)


@pytest.mark.parametrize("key", ["sql_distinct_key: ${id} ;;", ""], ids=["keyed_on_the_primary_key", "no_key"])
def test_keyed_on_the_primary_key(tmp_path: Path, key: str) -> None:
    imported = _items(tmp_path, f"measure: total_qty {{ type: sum_distinct {key} sql: ${{qty}} ;; }}")
    assert imported.value("order_items_view.total_qty", population="order_items_view") == 7
    assert not imported.entries("total_qty")


def test_no_key_and_no_primary_key(tmp_path: Path) -> None:
    bare = view("bare_items", dim("order_id"), dim("qty"),
                "measure: total_qty { type: sum_distinct sql: ${qty} ;; }",
                "measure: count { type: count }", table="order_items")
    imported = import_shop(tmp_path, files={"views/bare_items.view.lkml": bare})
    assert imported.own("bare_items_view", "metrics") == {"count"}
    assert imported.entries("bare_items", "total_qty", severity="dropped")


# --------------------------------------------------------------------------- #
# › Measure filters import with Looker's filter expressions
# --------------------------------------------------------------------------- #
def _filtered(name: str, filters: str, kind: str = "count", sql: str = "") -> str:
    return f"measure: {name} {{ type: {kind} {sql} filters: [{filters}] }}"


def test_a_string_value(tmp_path: Path) -> None:
    imported = _orders(tmp_path, _filtered("paid_amount", 'status: "paid"', "sum", "sql: ${amount} ;;"))
    assert imported.value("orders_view.paid_amount", population="orders_view") == 175
    assert imported.value("orders_view.total_amount", population="orders_view") == 225
    assert imported.by("orders_view.status", "count(orders_view.*)", population="orders_view") == {"open": 1, "paid": 3}


def test_a_negated_string_keeps_nulls(tmp_path: Path) -> None:
    imported = _orders(tmp_path, _filtered("not_open", 'status: "-open"'),
                       tables=[with_rows(ORDERS, (14, 2, None, 1, ts("2025-03-02 08:00")))])
    assert imported.value("orders_view.not_open", population="orders_view") == 4


def test_a_number_comparison_and_a_month(tmp_path: Path) -> None:
    imported = _orders(tmp_path, _filtered("feb_big", 'amount: ">=50", created_date: "2025-02"'))
    assert imported.value("orders_view.feb_big", population="orders_view") == 2


def test_filters_in_the_block_form_all_hold(tmp_path: Path) -> None:
    imported = _orders(tmp_path, "measure: feb_big { type: count filters: { field: amount value: \">=50\" } "
                                 "filters: { field: created_date value: \"2025-02\" } }")
    assert imported.value("orders_view.feb_big", population="orders_view") == 2


def test_a_value_with_no_form(tmp_path: Path) -> None:
    imported = _orders(tmp_path, _filtered("fiscal", 'created_date: "FY2025"'))
    assert "fiscal" not in imported.own("orders_view", "metrics")
    assert imported.entries("orders", "fiscal", "FY2025", severity="dropped")


#: Orders 10-13 plus order 14: no customer, an empty status, amount 0, on 2025-03-02.
FIFTH = (14, None, "", 0, ts("2025-03-02 08:00"))
FORMS = [
    ('amount: ">=50"', 3), ('amount: "<50"', 2), ('amount: "50"', 1), ('amount: "50, 70"', 2),
    ('amount: "NOT 50"', 4), ('amount: "<>50"', 4), ('amount: "[50,100]"', 3), ('amount: "(50,100)"', 1),
    ('amount: "[50,100)"', 2), ('amount: ">=50 AND <100"', 2), ('amount: "50 to 100"', 3),
    ('amount: "NOT 50, 70"', 3), ('amount: ">=50 AND <100 OR 5"', 3),
    ('customer_id: "NULL"', 2), ('customer_id: "NOT NULL"', 3),
    ('status: "paid"', 3), ('status: "paid,open"', 4), ('status: "-paid"', 2), ('status: "p%"', 3),
    ('status: "%pen"', 1), ('status: "%a%"', 3), ('status: "-p%"', 2), ('status: "EMPTY"', 1),
    ('status: "-EMPTY"', 4), ('status: "NULL"', 0), ('status: "-NULL"', 5),
    ('is_big: "yes"', 2), ('is_big: "no"', 3),
    ('created_date: "2025-02-10"', 1), ('created_date: "2025-02"', 2), ('created_date: "2025"', 5),
    ('created_date: "before 2025-02-11"', 2), ('created_date: "after 2025-02-11"', 3),
    ('created_date: "2025-02-10 to 2025-03-01"', 2),
]


@pytest.mark.parametrize("index", range(0, len(FORMS), 8))
def test_filter_expression_forms(tmp_path: Path, index: int) -> None:
    forms = FORMS[index:index + 8]
    imported = _orders(tmp_path, "dimension: is_big { type: yesno sql: ${amount} >= 70 ;; }",
                       *(_filtered(f"m{i}", text) for i, (text, _) in enumerate(forms)),
                       tables=[with_rows(ORDERS, FIFTH)])
    got = {text: imported.value(f"orders_view.m{i}", population="orders_view") for i, (text, _) in enumerate(forms)}
    assert got == dict(forms)
    assert not imported.marked("dropped")


#: Read on Sunday 2025-03-02 at noon: order 14 is today, order 13 yesterday, orders 11 and 12 in February.
NOW = datetime.datetime(2025, 3, 2, 12, 0)
RELATIVE = [
    ("today", 1), ("yesterday", 1), ("2 days", 2), ("1 day ago", 1), ("this month", 2), ("last month", 2),
    ("last 2 months", 4), ("this year", 5), ("2 months ago for 1 month", 1), ("before today", 4),
]


def test_relative_date_forms(tmp_path: Path) -> None:
    imported = _orders(tmp_path, *(_filtered(f"m{i}", f'created_date: "{text}"') for i, (text, _) in enumerate(RELATIVE)),
                       tables=[with_rows(ORDERS, FIFTH)])
    got = {text: imported.value(f"orders_view.m{i}", population="orders_view", now=NOW)
           for i, (text, _) in enumerate(RELATIVE)}
    assert got == dict(RELATIVE)
