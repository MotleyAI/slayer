"""Liquid imports as variables where SLayer has its exact form, and drops what holds it otherwise
(spec: importers/lookml-import › Liquid imports where SLayer has its exact form)."""

from __future__ import annotations

from pathlib import Path

import pytest

from slayer.core.errors import SlayerError
from tests._lookml_fixtures import dim, import_shop, view


def _derived(name: str, where: str, *body: str) -> str:
    return view(name, *body, f"derived_table: {{ sql: SELECT id, amount, status, created_at FROM orders WHERE {where} ;; }}",
                dim("id"), dim("amount"), table="")


def _count(imported, name: str, **variables) -> int:
    return imported.value(f"count({name}_view.*)", population=f"{name}_view", variables=variables or None)


FLOOR = _derived("floor_orders", "amount >= {% parameter min_amount %}",
                 'parameter: min_amount { type: number default_value: "0" }')


def test_a_parameter_in_a_derived_table(tmp_path: Path) -> None:
    imported = import_shop(tmp_path, files={"views/floor_orders.view.lkml": FLOOR})
    assert _count(imported, "floor_orders") == 4
    assert _count(imported, "floor_orders", min_amount=60) == 2
    assert set(imported.stored("floor_orders_view").query_variables) == {"min_amount"}


@pytest.mark.parametrize(("kind", "default", "where", "value", "want"), [
    ("string", "paid", "status = {% parameter pick %}", "open", (3, 1)),
    ("date", "2025-02-01", "created_at >= {% parameter pick %}", "2025-03-01", (3, 1)),
    ("yesno", "yes", "(status = 'paid') = {% parameter pick %}", False, (3, 1)),
])
def test_a_parameter_of_each_type(tmp_path: Path, kind: str, default: str, where: str, value: object,
                                  want: tuple[int, int]) -> None:
    picked = _derived("picked", where, f'parameter: pick {{ type: {kind} default_value: "{default}" }}')
    imported = import_shop(tmp_path, files={"views/picked.view.lkml": picked})
    got = (_count(imported, "picked"), _count(imported, "picked", pick=value))
    assert got == want


def test_a_templated_filter(tmp_path: Path) -> None:
    picked = _derived("picked", "{% condition status_pick %} status {% endcondition %}",
                      "filter: status_pick { type: string }")
    imported = import_shop(tmp_path, files={"views/picked.view.lkml": picked})
    assert _count(imported, "picked") == 4
    assert _count(imported, "picked", status_pick="open") == 1


def test_a_date_window(tmp_path: Path) -> None:
    windowed = _derived("windowed", "created_at >= {% date_start window %} AND created_at < {% date_end window %}",
                        "filter: window { type: date }")
    imported = import_shop(tmp_path, files={"views/windowed.view.lkml": windowed})
    assert _count(imported, "windowed", window_start="2025-02-01", window_end="2025-03-01") == 2


def test_a_user_attribute_is_a_required_variable(tmp_path: Path) -> None:
    mine = _derived("mine", "status = '{{ _user_attributes['order_status'] }}'")
    imported = import_shop(tmp_path, files={"views/mine.view.lkml": mine})
    assert _count(imported, "mine", order_status="paid") == 3
    assert "order_status" not in imported.stored("mine_view").query_variables
    with pytest.raises(SlayerError, match="order_status"):
        _count(imported, "mine")


def test_two_views_declaring_one_parameter(tmp_path: Path) -> None:
    other = FLOOR.replace("floor_orders", "ceiling_orders").replace(">=", "<=").replace('"0"', '"1000"')
    imported = import_shop(tmp_path, files={"views/floor_orders.view.lkml": FLOOR,
                                            "views/ceiling_orders.view.lkml": other})
    assert _count(imported, "floor_orders", floor_orders_min_amount=60) == 2
    assert _count(imported, "ceiling_orders", ceiling_orders_min_amount=60) == 2
    assert imported.entries("min_amount", "floor_orders_min_amount")
    assert imported.entries("min_amount", "ceiling_orders_min_amount")


def test_a_selector(tmp_path: Path) -> None:
    line = ("parameter: pick { type: string }\n  dimension: chosen { type: number sql: "
            "{% if pick._parameter_value == 'a' %} ${amount} {% else %} ${id} {% endif %} ;; }")
    imported = import_shop(tmp_path, views={"orders": line})
    assert "chosen" not in imported.own("orders_view", "fields")
    assert imported.entries("orders", "chosen", "${amount}", "${id}", severity="dropped")
    assert imported.value("orders_view.count", population="orders_view") == 4


def test_a_table_name_from_a_user_attribute(tmp_path: Path) -> None:
    tenant = view("tenant_orders", dim("id"), table="{{ _user_attributes['schema'] }}.orders")
    imported = import_shop(tmp_path, files={"views/tenant_orders.view.lkml": tenant})
    assert "tenant_orders_view" not in imported.names()
    assert imported.entries("tenant_orders", severity="dropped")
    assert "orders_view" in imported.names()


@pytest.mark.parametrize("sql", [
    "{% if orders.status._in_query %} ${amount} {% else %} 0 {% endif %}",
    "{% if orders.status._is_selected %} ${amount} {% else %} 0 {% endif %}",
    "{% if orders.status._is_filtered %} ${amount} {% else %} 0 {% endif %}",
    "${TABLE}.{% parameter column %}",
], ids=["in_query", "is_selected", "is_filtered", "unquoted_parameter"])
def test_liquid_with_no_form_drops_its_field(tmp_path: Path, sql: str) -> None:
    line = (f"parameter: column {{ type: unquoted default_value: \"amount\" }}\n  "
            f"dimension: shifty {{ type: number sql: {sql} ;; }}\n  "
            "measure: shifty_total { type: sum sql: ${shifty} ;; }")
    imported = import_shop(tmp_path, views={"orders": line})
    assert "shifty" not in imported.own("orders_view", "fields")
    assert "shifty_total" not in imported.own("orders_view", "metrics")
    assert imported.entries("orders", "shifty", severity="dropped")
    assert imported.value("orders_view.total_amount", population="orders_view") == 225


def test_a_prefixed_variable_never_takes_another_parameters_name(tmp_path: Path) -> None:
    other = FLOOR.replace("floor_orders", "ceiling_orders").replace(">=", "<=").replace('"0"', '"1000"')
    named = _derived("capped", "amount <= {% parameter floor_orders_min_amount %}",
                     'parameter: floor_orders_min_amount { type: number default_value: "1000" }')
    imported = import_shop(tmp_path, files={"views/floor_orders.view.lkml": FLOOR,
                                            "views/ceiling_orders.view.lkml": other,
                                            "views/capped.view.lkml": named})
    assert _count(imported, "floor_orders", floor_orders_min_amount_2=60) == 2
    assert _count(imported, "capped", floor_orders_min_amount=60) == 2
    assert imported.entries("min_amount", "floor_orders_min_amount_2")


def test_a_derived_table_reading_another_keeps_its_defaults(tmp_path: Path) -> None:
    outer = view("floor_copy", "derived_table: { sql: SELECT id, amount FROM ${floor_orders.SQL_TABLE_NAME} AS f ;; }",
                 dim("id"), dim("amount"), table="")
    imported = import_shop(tmp_path, files={"views/floor_orders.view.lkml": FLOOR,
                                            "views/floor_copy.view.lkml": outer})
    assert _count(imported, "floor_copy") == 4
    assert _count(imported, "floor_copy", min_amount=60) == 2


def test_a_parameter_and_a_user_attribute_of_one_name(tmp_path: Path) -> None:
    both = _derived("both", "status = {% parameter order_status %} OR status = '{{ _user_attributes['order_status'] }}'",
                    'parameter: order_status { type: string default_value: "paid" }')
    imported = import_shop(tmp_path, files={"views/both.view.lkml": both})
    assert "both_view" not in imported.names()
    assert imported.entries("both", "order_status", "user attribute", severity="dropped")


def test_a_user_attribute_named_as_a_parameter_of_the_table_it_reads(tmp_path: Path) -> None:
    inner = _derived("by_status", "status = {% parameter order_status %}",
                     'parameter: order_status { type: string default_value: "paid" }')
    outer = view("mine_by_status", "derived_table: { sql: SELECT id, amount FROM ${by_status.SQL_TABLE_NAME} AS s "
                 "WHERE '{{ _user_attributes['order_status'] }}' <> '' ;; }", dim("id"), dim("amount"), table="")
    imported = import_shop(tmp_path, files={"views/by_status.view.lkml": inner,
                                            "views/mine_by_status.view.lkml": outer})
    assert "by_status_view" in imported.names()
    assert "mine_by_status_view" not in imported.names()
    assert imported.entries("mine_by_status", "order_status", "user attribute", severity="dropped")
