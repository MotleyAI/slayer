"""Explores import as composite datasets (spec: importers/lookml-import › An explore imports as a composite dataset,
› Joins import with their keys and cardinality, › A join Looker applies only when read imports in its query-free
form, › Field restrictions import as what members expose, › An explore's always-applied filter imports or the explore
does not, › A field that reads another view imports on the explore).

Every query names its explore as ``population``."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from slayer.core.errors import CompositeBoundaryError, CompositeDatasetInvalidError
from slayer.storage.base import StorageBackend
from slayer.storage.yaml_storage import YAMLStorage
from tests._lookml_fixtures import (
    BANDS, CUSTOMERS_ON, JOIN_CUSTOMERS, JOIN_ORDER_ITEMS, JOIN_REGIONS, ORDERS, dim, explore, import_shop, view,
    with_columns,
)

BY_TIER = {"gold": 150, "silver": 70, None: 5}
BY_REGION = {"North": 150, "South": 70, None: 5}
PAYERS = with_columns(ORDERS, [("payer_id", "INT")], [(2,), (1,), (2,), (3,)])
PAYER_DIM = "dimension: payer_id { type: number sql: ${TABLE}.payer_id ;; }"


def _customers(*body: str) -> str:
    """The shop's ``customers`` join with ``body`` in place of its type and relationship."""
    return f"join: customers {{ {' '.join(body)} {CUSTOMERS_ON} }}"


def _by_tier(imported, name: str = "orders", base: str = "orders") -> dict[Any, Any]:
    return imported.by(f"{name}.customers.tier", f"{name}.{base}.total_amount", population=name)


def _total(imported, name: str = "orders") -> Any:
    return imported.value(f"{name}.orders.total_amount", population=name)


# --------------------------------------------------------------------------- #
# › An explore imports as a composite dataset
# --------------------------------------------------------------------------- #
def test_the_orders_explore(tmp_path: Path) -> None:
    imported = import_shop(tmp_path)
    assert "base" in imported.composite("orders")
    assert _by_tier(imported) == BY_TIER
    assert imported.members("orders")["orders"]["dataset"] == "orders_view"
    assert not imported.stored("orders").hidden


def test_a_second_hop(tmp_path: Path) -> None:
    imported = import_shop(tmp_path)
    assert imported.by("orders.regions.name", "orders.orders.total_amount", population="orders") == BY_REGION
    assert imported.members("orders")["regions"]["from"] == "customers"


def test_joins_declared_out_of_order(tmp_path: Path) -> None:
    imported = import_shop(tmp_path, model=explore("orders", JOIN_REGIONS, JOIN_CUSTOMERS))
    assert imported.by("orders.regions.name", "orders.orders.total_amount", population="orders") == BY_REGION


def test_an_explores_presentation(tmp_path: Path) -> None:
    model = explore("orders", 'label: "Order desk"', 'description: "Orders and who placed them"', "hidden: yes",
                    JOIN_CUSTOMERS)
    imported = import_shop(tmp_path, model=model)
    stored = imported.stored("orders")
    assert (stored.hidden, stored.description) == (True, "Orders and who placed them")
    assert "Order desk" in str(imported.dump("orders"))


def test_flat_names_beside_member_paths(tmp_path: Path) -> None:
    imported = import_shop(tmp_path)
    assert imported.by("orders.customers_tier", "orders.orders_total_amount", population="orders") == BY_TIER
    assert {"orders_total_amount", "customers_tier", "regions_name"} <= imported.columns("orders")


def test_a_to_many_member_has_no_flat_names(tmp_path: Path) -> None:
    imported = import_shop(tmp_path, model=explore("orders", JOIN_CUSTOMERS, JOIN_ORDER_ITEMS))
    own = imported.own("orders", "fields") | imported.own("orders", "metrics")
    assert not [name for name in own if name.startswith("order_items_")]
    assert "order_items_sku" not in imported.columns("orders")
    assert imported.by("orders.order_items.sku", "count(orders.order_items.*)", population="orders") == {
        "a": 2, "b": 1, "c": 1, None: 0}
    assert imported.entries("orders", "order_items", severity="info")


def test_an_explore_named_unlike_its_view(tmp_path: Path) -> None:
    imported = import_shop(tmp_path, model=explore("sales", "from: orders"))
    assert imported.members("sales")["sales"]["dataset"] == "orders_view"
    assert imported.value("sales.sales.count", population="sales") == 4
    assert "sales_count" in imported.columns("sales")  # a member alias equal to its composite's name, flattened


def test_an_explore_with_a_view_name(tmp_path: Path) -> None:
    imported = import_shop(tmp_path, model=explore("sales", "view_name: orders", JOIN_CUSTOMERS))
    assert imported.members("sales")["orders"]["dataset"] == "orders_view"
    assert _by_tier(imported, "sales") == BY_TIER


def test_from_names_the_view_and_view_name_the_alias(tmp_path: Path) -> None:
    join = "join: customers { relationship: many_to_one sql_on: ${o.customer_id} = ${customers.id} ;; }"
    imported = import_shop(tmp_path, model=explore("sales", "from: orders", "view_name: o", join))
    assert imported.members("sales")["o"]["dataset"] == "orders_view"
    assert _by_tier(imported, "sales", base="o") == BY_TIER


def test_one_view_under_two_names(tmp_path: Path) -> None:
    def join(alias: str, key: str) -> str:
        return (f"join: {alias} {{ from: customers relationship: many_to_one "
                f"sql_on: ${{orders.{key}}} = ${{{alias}.id}} ;; }}")

    imported = import_shop(tmp_path, views={"orders": PAYER_DIM}, tables=[PAYERS],
                           model=explore("orders", join("buyer", "customer_id"), join("payer", "payer_id")))
    members = imported.members("orders")
    assert (members["buyer"]["dataset"], members["payer"]["dataset"]) == ("customers_view", "customers_view")
    assert imported.by("orders.buyer.name", "orders.orders.count", population="orders") == {"Ann": 2, "Bob": 1, None: 1}
    assert imported.by("orders.payer.name", "orders.orders.count", population="orders") == {"Ann": 1, "Bob": 2, "Cy": 1}
    assert {"buyer_name", "payer_name"} <= imported.columns("orders")


def test_a_view_joined_to_itself(tmp_path: Path) -> None:
    """Each customer's region id doubles as the id of the customer who referred them."""
    join = ("join: referrer { from: customers relationship: many_to_one "
            "sql_on: ${customers.region_id} = ${referrer.id} ;; }")
    imported = import_shop(tmp_path, model=explore("customers", join))
    assert set(imported.members("customers")) == {"customers", "referrer"}
    assert imported.by("customers.referrer.name", "customers.customers.count", population="customers") == {
        "Ann": 2, "Bob": 1}
    assert {"customers_name", "referrer_name"} <= imported.columns("customers")


def test_the_view_stays_unjoined(tmp_path: Path) -> None:
    imported = import_shop(tmp_path)
    assert imported.stored("orders_view").relationships == []
    assert imported.stored("customers_view").relationships == []


def test_an_explore_whose_base_view_did_not_import(tmp_path: Path) -> None:
    lost = view("lost", dim("id"), table="{{ _user_attributes['schema'] }}.lost")
    imported = import_shop(tmp_path, files={"views/lost.view.lkml": lost},
                           model=explore() + explore("lost", "join: customers { sql_on: ${lost.id} = ${customers.id} ;; }"))
    assert "lost" not in imported.names()
    assert imported.entries("lost", severity="dropped")
    assert _by_tier(imported) == BY_TIER


# --------------------------------------------------------------------------- #
# › Joins import with their keys and cardinality
# --------------------------------------------------------------------------- #
def test_a_joins_keys_type_and_cardinality(tmp_path: Path) -> None:
    imported = import_shop(tmp_path)
    customers = imported.members("orders")["customers"]
    assert customers["on"] == {"customer_id": "id"}
    assert customers.get("cardinality") == "many_to_one"
    assert customers.get("type", "left") == "left"
    assert imported.members("orders")["regions"].get("cardinality") == "many_to_one"  # no relationship declared
    assert not imported.marked("adapted")


def test_a_composite_key(tmp_path: Path) -> None:
    join = ("join: customers { relationship: many_to_one sql_on: ${orders.customer_id} = ${customers.id} "
            "AND ${orders.payer_id} = ${customers.region_id} ;; }")
    imported = import_shop(tmp_path, views={"orders": PAYER_DIM}, tables=[PAYERS], model=explore("orders", join))
    assert imported.members("orders")["customers"]["on"] == {"customer_id": "id", "payer_id": "region_id"}
    assert _by_tier(imported) == {"gold": 50, "silver": 70, None: 105}


def test_a_join_written_the_other_way_round(tmp_path: Path) -> None:
    join = "join: customers { relationship: many_to_one sql_on: ${customers.id} = ${orders.customer_id} ;; }"
    imported = import_shop(tmp_path, model=explore("orders", join))
    assert imported.members("orders")["customers"]["on"] == {"customer_id": "id"}
    assert _by_tier(imported) == BY_TIER


def test_a_foreign_key(tmp_path: Path) -> None:
    imported = import_shop(tmp_path, model=explore("orders", "join: customers { foreign_key: customer_id }"))
    assert _by_tier(imported) == BY_TIER
    assert imported.members("orders")["customers"]["on"] == {"customer_id": "id"}


@pytest.mark.parametrize("relationship", ["many_to_one", "one_to_one", "one_to_many", "many_to_many"])
def test_a_relationship_is_the_members_cardinality(tmp_path: Path, relationship: str) -> None:
    join = f"join: order_items {{ relationship: {relationship} sql_on: ${{orders.id}} = ${{order_items.order_id}} ;; }}"
    imported = import_shop(tmp_path, model=explore("orders", join))
    assert imported.members("orders")["order_items"]["cardinality"] == relationship


def test_a_to_many_join_keeps_each_measures_rows(tmp_path: Path) -> None:
    imported = import_shop(tmp_path, model=explore("orders", JOIN_CUSTOMERS, JOIN_ORDER_ITEMS), views={
        "order_items": "measure: total_shipping { type: sum_distinct sql_distinct_key: ${order_id} ;; "
                       "sql: ${shipping} ;; }"})
    assert imported.by("orders.order_items.sku", "orders.orders.total_amount", population="orders") == {
        "a": 150, "b": 100, "c": 70, None: 5}
    assert _total(imported) == 225
    assert imported.by("orders.customers.tier", "orders.order_items.total_shipping", population="orders") == {
        "gold": 12, "silver": 6, None: None}


def test_a_join_that_does_not_read(tmp_path: Path) -> None:
    join = "join: regions { relationship: many_to_one sql_on: MY_UDF(${customers.region_id}) = ${regions.id} ;; }"
    imported = import_shop(tmp_path, model=explore("orders", JOIN_CUSTOMERS, join))
    assert set(imported.members("orders")) == {"orders", "customers"}
    assert imported.entries("orders", "regions", "MY_UDF", severity="dropped")
    assert _by_tier(imported) == BY_TIER


@pytest.mark.parametrize("customers", [
    _customers("relationship: many_to_one", "sql_where: ${customers.tier} = 'gold' ;;"),
    "join: customers { relationship: many_to_one sql_on: MY_UDF(${orders.customer_id}) = ${customers.id} ;; }",
    "join: customers { relationship: many_to_one sql_on: ${orders.customer_id} = ${customers.ghost} ;; }",
], ids=["sql_where", "unreadable_condition", "a_key_the_view_lacks"])
def test_a_join_behind_a_dropped_join(tmp_path: Path, customers: str) -> None:
    imported = import_shop(tmp_path, model=explore("orders", customers, JOIN_REGIONS, JOIN_ORDER_ITEMS))
    assert set(imported.members("orders")) == {"orders", "order_items"}
    assert imported.entries("orders", "customers", severity="dropped")
    assert imported.entries("orders", "regions", severity="dropped")
    assert _total(imported) == 225


def test_a_join_whose_view_did_not_import(tmp_path: Path) -> None:
    lost = view("lost", dim("id"), table="{{ _user_attributes['schema'] }}.lost")
    join = "join: lost { relationship: many_to_one sql_on: ${orders.customer_id} = ${lost.id} ;; }"
    imported = import_shop(tmp_path, files={"views/lost.view.lkml": lost},
                           model=explore("orders", JOIN_CUSTOMERS, join))
    assert set(imported.members("orders")) == {"orders", "customers"}
    assert imported.entries("orders", "lost", severity="dropped")


def test_a_join_naming_two_earlier_members(tmp_path: Path) -> None:
    """It is no branch of a tree, and reads as a joined relation."""
    join = ("join: regions { relationship: many_to_one sql_on: ${customers.region_id} = ${regions.id} "
            "AND ${orders.customer_id} = ${regions.id} ;; }")
    imported = import_shop(tmp_path, model=explore("orders", JOIN_CUSTOMERS, join))
    assert _total(imported) == 225
    assert "relation" in imported.composite("orders")
    assert imported.by("orders.regions.name", "orders.orders.total_amount", population="orders") == BY_REGION
    assert not imported.entries("orders", "regions", severity="dropped")


# --------------------------------------------------------------------------- #
# › A join Looker applies only when read imports in its query-free form
# --------------------------------------------------------------------------- #
INNER = explore("orders", _customers("type: inner", "relationship: many_to_one"))


def test_an_inner_join_read_by_the_query(tmp_path: Path) -> None:
    imported = import_shop(tmp_path, model=INNER)
    assert _by_tier(imported) == BY_TIER
    assert imported.members("orders")["customers"].get("type", "left") == "left"
    assert imported.entries("orders", "customers", severity="adapted")


def test_an_inner_join_not_read_by_the_query(tmp_path: Path) -> None:
    assert _total(import_shop(tmp_path, model=INNER)) == 225


def test_an_inner_join_under_always_join(tmp_path: Path) -> None:
    model = explore("orders", "always_join: [customers]", _customers("type: inner", "relationship: many_to_one"))
    imported = import_shop(tmp_path, model=model)
    assert _total(imported) == 220
    assert imported.members("orders")["customers"]["type"] == "inner"
    assert not imported.entries("customers", severity="adapted")


def test_a_full_outer_join(tmp_path: Path) -> None:
    model = explore("orders", _customers("type: full_outer", "relationship: many_to_one"))
    imported = import_shop(tmp_path, model=model)
    assert "relation" in imported.composite("orders")
    assert imported.value("orders.customers.count", population="orders") == 3
    assert _total(imported) == 225
    assert imported.entries("orders", "customers", severity="adapted")


def test_flat_names_on_a_joined_relation(tmp_path: Path) -> None:
    model = explore("orders", _customers("type: full_outer", "relationship: many_to_one"))
    imported = import_shop(tmp_path, model=model)
    assert imported.by("orders.customers_tier", "orders.orders_total_amount", population="orders") == BY_TIER
    assert {"orders_total_amount", "customers_tier"} <= imported.columns("orders")


def test_a_cross_join(tmp_path: Path) -> None:
    model = explore("orders", "join: regions { type: cross relationship: many_to_many }")
    imported = import_shop(tmp_path, model=model)
    assert "relation" in imported.composite("orders")
    assert imported.value("count(orders.*)", population="orders") == 8
    assert _total(imported) == 225
    assert imported.entries("orders", "regions", severity="adapted")


def test_a_range_join(tmp_path: Path) -> None:
    bands = view("bands", dim("name", "string"), dim("lo"), dim("hi"))
    join = ("join: bands { relationship: many_to_one "
            "sql_on: ${orders.amount} >= ${bands.lo} AND ${orders.amount} < ${bands.hi} ;; }")
    imported = import_shop(tmp_path, files={"views/bands.view.lkml": bands}, tables=[BANDS],
                           model=explore("orders", join))
    assert "relation" in imported.composite("orders")
    assert imported.by("orders.bands.name", "orders.orders.total_amount", population="orders") == {
        "small": 55, "large": 170}
    assert imported.entries("orders", "bands", severity="adapted")


def test_an_equality_join_beside_a_range_join(tmp_path: Path) -> None:
    """One join of the last kind makes the explore a joined relation as a whole."""
    bands = view("bands", dim("name", "string"), dim("lo"), dim("hi"))
    join = ("join: bands { relationship: many_to_one "
            "sql_on: ${orders.amount} >= ${bands.lo} AND ${orders.amount} < ${bands.hi} ;; }")
    imported = import_shop(tmp_path, files={"views/bands.view.lkml": bands}, tables=[BANDS],
                           model=explore("orders", JOIN_CUSTOMERS, JOIN_REGIONS, join))
    assert "relation" in imported.composite("orders")
    assert _by_tier(imported) == BY_TIER
    assert imported.by("orders.regions.name", "orders.orders.total_amount", population="orders") == BY_REGION
    assert imported.value("orders.customers.count", population="orders") == 2


# --------------------------------------------------------------------------- #
# › Field restrictions import as what members expose
# --------------------------------------------------------------------------- #
def _reads(imported, field: str, population: str = "orders") -> bool:
    try:
        imported.execute({"population": population, "dimensions": [field]})
    except CompositeBoundaryError:
        return False
    return True


@pytest.mark.parametrize("fields", ["[customers.name]", "[name]"], ids=["scoped", "unscoped"])
def test_a_restricted_join(tmp_path: Path, fields: str) -> None:
    model = explore("orders", _customers("relationship: many_to_one", f"fields: {fields}"))
    imported = import_shop(tmp_path, model=model)
    assert _reads(imported, "orders.customers.name")
    assert not _reads(imported, "orders.customers.tier")
    assert "customers_name" in imported.columns("orders")
    assert "customers_tier" not in imported.columns("orders")


SETS = "set: inner { fields: [name] }\n  set: public { fields: [inner*, tier] }"


def test_a_set_with_an_exclusion(tmp_path: Path) -> None:
    model = explore("orders", "fields: [ALL_FIELDS*, -customers.tier]", JOIN_CUSTOMERS)
    imported = import_shop(tmp_path, model=model, views={"customers": SETS})
    assert _reads(imported, "orders.customers.name")
    assert not _reads(imported, "orders.customers.tier")
    assert _reads(imported, "orders.orders.status")


@pytest.mark.parametrize(("fields", "reads", "hidden"), [
    ("[orders*, customers.public*]", ["orders.orders.status", "orders.customers.name", "orders.customers.tier"],
     ["orders.customers.region_id"]),
    ("[orders.id, orders.count, customers*]", ["orders.orders.id", "orders.customers.region_id"],
     ["orders.orders.status"]),
    ("[ALL_FIELDS*, -customers.public*]", ["orders.customers.region_id"],
     ["orders.customers.name", "orders.customers.tier"]),
], ids=["a_set_of_sets", "single_fields_and_a_view", "an_excluded_set"])
def test_the_forms_of_an_explores_fields(tmp_path: Path, fields: str, reads: list[str], hidden: list[str]) -> None:
    imported = import_shop(tmp_path, model=explore("orders", f"fields: {fields}", JOIN_CUSTOMERS),
                           views={"customers": SETS})
    assert [f for f in reads if not _reads(imported, f)] == []
    assert [f for f in hidden if _reads(imported, f)] == []


def test_a_restriction_covers_metrics(tmp_path: Path) -> None:
    imported = import_shop(tmp_path, model=explore("orders", "fields: [orders.id, orders.count]"))
    assert imported.value("orders.orders.count", population="orders") == 4
    with pytest.raises(CompositeBoundaryError):
        imported.value("orders.orders.total_amount", population="orders")


def test_a_joins_fields_narrow_the_explores(tmp_path: Path) -> None:
    model = explore("orders", "fields: [ALL_FIELDS*, -customers.tier]",
                    _customers("relationship: many_to_one", "fields: [name, tier]"))
    imported = import_shop(tmp_path, model=model)
    assert _reads(imported, "orders.customers.name")
    assert not _reads(imported, "orders.customers.tier")
    assert not _reads(imported, "orders.customers.region_id")
    assert _by_tier_hidden_key_still_joins(imported)


def _by_tier_hidden_key_still_joins(imported) -> bool:
    """A join works whatever its members expose."""
    return imported.by("orders.customers.name", "orders.orders.total_amount", population="orders") == {
        "Ann": 150, "Bob": 70, None: 5}


def test_an_entry_naming_no_field(tmp_path: Path) -> None:
    model = explore("orders", "fields: [ALL_FIELDS*, -customers.ghost]", JOIN_CUSTOMERS)
    imported = import_shop(tmp_path, model=model)
    assert imported.entries("orders", "customers.ghost")
    assert _by_tier(imported) == BY_TIER


# --------------------------------------------------------------------------- #
# › An explore's always-applied filter imports or the explore does not
# --------------------------------------------------------------------------- #
def _filtered(*lines: str) -> str:
    return explore("orders", *lines, JOIN_CUSTOMERS, JOIN_REGIONS)


def _count(imported) -> int:
    return imported.value("orders.orders.count", population="orders")


def test_a_portable_condition(tmp_path: Path) -> None:
    imported = import_shop(tmp_path, model=_filtered("sql_always_where: ${orders.status} = 'paid' ;;"))
    assert (_count(imported), _total(imported)) == (3, 175)
    assert imported.dump("orders")["filters"]


def test_a_condition_on_a_joined_view(tmp_path: Path) -> None:
    imported = import_shop(tmp_path, model=_filtered("sql_always_where: ${customers.tier} = 'gold' ;;"))
    assert (_count(imported), _total(imported)) == (2, 150)


def test_a_condition_with_a_parameter(tmp_path: Path) -> None:
    model = _filtered("sql_always_where: ${orders.amount} >= {% parameter orders.min_amount %} ;;")
    imported = import_shop(tmp_path, model=model,
                           views={"orders": 'parameter: min_amount { type: number default_value: "0" }'})
    assert _count(imported) == 4
    assert imported.value("orders.orders.count", population="orders", variables={"min_amount": 60}) == 2


def _hidden_fields(imported) -> set[str]:
    return {f["name"] for f in imported.dump("orders_view")["fields"] if f.get("hidden")}


def test_a_one_view_condition_in_the_databases_own_sql(tmp_path: Path) -> None:
    plain = import_shop(tmp_path / "plain")
    imported = import_shop(tmp_path / "own", model=_filtered(
        "sql_always_where: regexp_matches(${orders.status}, '^p') ;;"))
    assert _count(imported) == 3
    added = _hidden_fields(imported) - _hidden_fields(plain)
    [carrier] = added
    assert imported.field("orders_view", carrier)["datatype"] == "Boolean"
    [condition] = imported.dump("orders")["filters"]
    assert f"orders.{carrier}" in condition
    assert "status" not in condition.replace(carrier, "")


def test_a_condition_in_own_sql_over_two_views(tmp_path: Path) -> None:
    condition = "regexp_matches(${orders.status}, ${customers.tier})"
    imported = import_shop(tmp_path, model=_filtered(f"sql_always_where: {condition} ;;"))
    assert "orders" not in imported.names()
    assert imported.entries("orders", "regexp_matches", severity="dropped")
    assert "orders_view" in imported.names()


def test_a_filter_on_results(tmp_path: Path) -> None:
    imported = import_shop(tmp_path, model=_filtered("sql_always_having: ${orders.count} > 1 ;;"))
    assert "orders" not in imported.names()
    assert {"orders_view", "customers_view", "regions_view", "order_items_view"} <= imported.names()
    assert imported.entries("orders", "${orders.count} > 1", severity="dropped")


@pytest.mark.parametrize(("line", "key"), [
    ('always_filter: { filters: [orders.status: "paid"] }', "always_filter"),
    ('conditionally_filter: { filters: [orders.status: "paid"] unless: [orders.id] }', "conditionally_filter"),
])
def test_a_filter_users_can_change_is_reported_and_not_applied(tmp_path: Path, line: str, key: str) -> None:
    imported = import_shop(tmp_path, model=_filtered(line))
    assert _count(imported) == 4
    assert imported.entries("orders", key)


def test_an_access_filter(tmp_path: Path) -> None:
    imported = import_shop(tmp_path, model=_filtered("access_filter: { field: customers.tier user_attribute: tier }"))
    assert _by_tier(imported) == BY_TIER
    [entry] = imported.entries("orders", "access_filter", "customers.tier")
    assert entry["severity"] in ("unconverted", "dropped")
    assert "security" in str(entry).lower()


# --------------------------------------------------------------------------- #
# › A field that reads another view imports on the explore
# --------------------------------------------------------------------------- #
GOLD = 'measure: gold_amount { type: sum sql: ${amount} ;; filters: [customers.tier: "gold"] }'
LABEL_LINE = "dimension: label_line { type: string sql: CONCAT(${customers.name}, ' ', ${status}) ;; }"
SOLO = explore("solo", "view_name: orders")


def test_a_measure_filtered_on_a_joined_view(tmp_path: Path) -> None:
    imported = import_shop(tmp_path, views={"orders": GOLD}, model=explore() + SOLO)
    assert "gold_amount" not in imported.own("orders_view", "metrics")
    assert imported.value("orders.orders_gold_amount", population="orders") == 150
    assert imported.by("orders.regions.name", "orders.orders_gold_amount", population="orders")["North"] == 150
    # an explore that does not hold both views has no form for it
    assert "orders_gold_amount" not in imported.own("solo", "metrics")
    assert imported.entries("solo", "gold_amount", severity="dropped")
    assert imported.value("solo.orders.total_amount", population="solo") == 225


def test_a_dimension_over_two_views(tmp_path: Path) -> None:
    imported = import_shop(tmp_path, views={"orders": LABEL_LINE})
    assert "label_line" not in imported.own("orders_view", "fields")
    got = imported.execute({"population": "orders", "dimensions": [{"field": "orders.orders.id", "alias": "id"},
                                                                   {"field": "orders.orders_label_line", "alias": "v"}]})
    assert {row["id"]: row["v"] for row in got.data}[10] == "Ann paid"
    assert "orders_label_line" in imported.columns("orders")


def test_a_measure_over_another_views_measure(tmp_path: Path) -> None:
    line = "measure: per_customer { type: number sql: ${total_amount} / NULLIF(${customers.count}, 0) ;; }"
    imported = import_shop(tmp_path, views={"orders": line})
    assert "per_customer" not in imported.own("orders_view", "metrics")
    assert imported.value("orders.orders_per_customer", population="orders") == pytest.approx(225 / 2)


def test_a_dimension_reading_a_to_many_view(tmp_path: Path) -> None:
    imported = import_shop(tmp_path, model=explore("orders", JOIN_CUSTOMERS, JOIN_REGIONS, JOIN_ORDER_ITEMS),
                           views={"orders": "dimension: first_sku { type: string sql: ${order_items.sku} ;; }"})
    assert "orders_first_sku" not in imported.own("orders", "fields")
    assert imported.entries("orders", "first_sku", "order_items", severity="dropped")
    assert imported.by("orders.customers_tier", "orders.orders_total_amount", population="orders") == BY_TIER
    assert set(imported.members("orders")) == {"orders", "customers", "regions", "order_items"}


def test_a_measure_filtered_on_a_to_many_view(tmp_path: Path) -> None:
    """Where the composite's save rules refuse it, it is dropped alone; where they take it, it counts each order once."""
    line = 'measure: a_amount { type: sum sql: ${amount} ;; filters: [order_items.sku: "a"] }'
    imported = import_shop(tmp_path, model=explore("orders", JOIN_CUSTOMERS, JOIN_ORDER_ITEMS), views={"orders": line})
    assert _by_tier(imported) == BY_TIER
    if "orders_a_amount" in imported.own("orders", "metrics"):
        assert imported.value("orders.orders_a_amount", population="orders") == 150
    else:
        assert imported.entries("orders", "a_amount", severity="dropped")


def test_a_refusal_naming_nothing_of_the_explore_leaves_it_out(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """No composite is stored unresolved: the other explore imports, and the report names the refusal."""
    save = YAMLStorage.save_dataset

    async def refusing(self: YAMLStorage, dataset: Any, **kwargs: Any) -> Any:
        if dataset.name == "doomed" and dataset.composite is not None:
            raise CompositeDatasetInvalidError(dataset="doomed", reasons=["its rows cannot be told apart"])
        return await save(self, dataset, **kwargs)

    monkeypatch.setattr(YAMLStorage, "save_dataset", refusing)
    monkeypatch.setattr(YAMLStorage, "save_datasets", StorageBackend.save_datasets)
    imported = import_shop(tmp_path, model=explore() + explore("doomed", "view_name: orders", JOIN_CUSTOMERS))
    assert "doomed" not in imported.names()
    assert imported.entries("doomed", "its rows cannot be told apart", severity="dropped")
    assert _by_tier(imported) == BY_TIER
