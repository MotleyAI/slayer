"""Importers principle 1, the adapted forms: every construct the LookML importer emits in an adapted form has one
report entry marked ``adapted`` that states its difference, and no other construct is marked adapted
(spec: importers/lookml-import › Result-table measures import in their order-free form, › A join Looker applies only
when read imports in its query-free form)."""

from __future__ import annotations

import pytest

from tests._lookml_fixtures import BANDS, CUSTOMERS_ON, JOIN_CUSTOMERS, dim, explore, import_shop, view

ORDER_FREE = {
    "amount_share": "measure: amount_share { type: percent_of_total sql: ${total_amount} ;; }",
    "amount_running": "measure: amount_running { type: running_total sql: ${total_amount} ;; }",
    "amount_vs_previous": "measure: amount_vs_previous { type: percent_of_previous sql: ${total_amount} ;; }",
}
LIST = {"statuses": "measure: statuses { type: list list_field: status }"}


def _join(kind: str) -> str:
    return f"join: customers {{ type: {kind} relationship: many_to_one {CUSTOMERS_ON} }}"


RANGE = ("join: bands { relationship: many_to_one "
         "sql_on: ${orders.amount} >= ${bands.lo} AND ${orders.amount} < ${bands.hi} ;; }")
#: Each explore whose join Looker applies only when read, with the join's name.
QUERY_FREE = {
    "inner_orders": ("customers", explore("inner_orders", "view_name: orders", _join("inner"))),
    "full_orders": ("customers", explore("full_orders", "view_name: orders", _join("full_outer"))),
    "cross_orders": ("regions", explore("cross_orders", "view_name: orders",
                                        "join: regions { type: cross relationship: many_to_many }")),
    "band_orders": ("bands", explore("band_orders", "view_name: orders", RANGE)),
}
#: Joins that import with Looker's own meaning.
AS_WRITTEN = (explore("orders", JOIN_CUSTOMERS)
              + explore("pinned_orders", "view_name: orders", "always_join: [customers]", _join("inner")))


@pytest.fixture(scope="module")
def imported(tmp_path_factory: pytest.TempPathFactory):
    return import_shop(
        tmp_path_factory.mktemp("adapted"), views={"orders": "\n  ".join({**ORDER_FREE, **LIST}.values())},
        files={"views/bands.view.lkml": view("bands", dim("name", "string"), dim("lo"), dim("hi"))}, tables=[BANDS],
        model=AS_WRITTEN + "".join(text for _, text in QUERY_FREE.values()))


@pytest.mark.parametrize("measure", list(ORDER_FREE))
def test_an_adapted_measure_has_one_entry_stating_its_difference(imported, measure: str) -> None:
    [entry] = imported.entries("orders", measure, severity="adapted")
    assert entry["message"].strip()
    assert measure in imported.own("orders_view", "metrics")


@pytest.mark.parametrize("name", list(QUERY_FREE))
def test_an_adapted_join_has_one_entry_stating_its_difference(imported, name: str) -> None:
    join, _ = QUERY_FREE[name]
    [entry] = imported.entries(name, join, severity="adapted")
    assert entry["message"].strip()
    assert join in imported.members(name)


def test_nothing_else_is_marked_adapted(imported) -> None:
    assert len(imported.marked("adapted")) == len(ORDER_FREE) + len(QUERY_FREE)
    assert not imported.entries("statuses", severity="adapted")  # a list has Looker's meaning in another container
    assert imported.entries("orders", "statuses", severity="info")
    assert not imported.entries("pinned_orders", severity="adapted")
    assert not imported.marked("dropped")


def test_a_join_imported_as_written_keeps_lookers_rows(imported) -> None:
    assert imported.value("pinned_orders.orders.total_amount", population="pinned_orders") == 220
    assert imported.value("inner_orders.orders.total_amount", population="inner_orders") == 225
