"""A filtered composite's rows and member counts, per row definition: values that hold however its filters are read.

Every expected value is counted by hand from the shop's tables (``tests/_composite_shop.py``).
"""

from __future__ import annotations

import datetime
from pathlib import Path
from typing import Any

import pytest

from slayer.core.models import SlayerDataset
from tests._composite_shop import (
    SHOP_DS, Backend, asc, composite, customer_def, edited, member, month, order_desk_def, plain_datasets,
    plain_definitions, sales_def, shop_engine, shop_fixtures,
)
from tests._dev2501_fixtures import join, joined
from tests._slayer_sql_fixtures import assert_rows

backend, shop = shop_fixtures()

JAN, FEB, MAR, APR, MAY = (datetime.date(2025, m, 1) for m in (1, 2, 3, 4, 5))
#: ``(query, rows)``; rows compare as a multiset unless the query orders them.
Read = tuple[dict[str, Any], list[tuple[Any, ...]]]


async def _assert_reads(backend: Backend, base: Path, definition: dict[str, Any], *reads: Read,
                        grouped_base: dict[str, Any] | None = None) -> None:
    """Each query over the shop with ``definition`` saved returns its rows; ``grouped_base`` is saved first."""
    async with shop_engine(backend, base, composites=[]) as engine:
        if grouped_base is not None:
            await engine.save_dataset(SlayerDataset.model_validate(grouped_base))
        await engine.save_dataset(composite(definition))
        for query, want in reads:
            assert_rows(await engine.execute(query), want, backend=backend, ordered="order" in query)


def _counts(name: str, *measures: str) -> dict[str, Any]:
    """``count(name.*)`` then ``measures``, each qualified by ``name``."""
    return {"metrics": [f"count({name}.*)", *(m.replace("@", f"{name}.") for m in measures)]}


# --------------------------------------------------------------------------- #
# key
# --------------------------------------------------------------------------- #
CUSTOMER_MEMBERS = ("count(@profiles.*)", "count(@acquisition.*)", "count(@delivery.*)")


def _customer(*, complete: bool = False, orders: bool = False, **changes: Any) -> dict[str, Any]:
    """``customer``, with ``profiles`` complete and ``orders`` a to-many member on demand."""
    out = edited(customer_def(), **changes)
    if complete:
        member(out, "profiles")["complete"] = True
    if orders:
        out["composite"]["members"].append({"dataset": "orders", "on": {"id": "customer_id"}})
    return out


def _by_id(*fields: str, metrics: tuple[str, ...] = ()) -> dict[str, Any]:
    return {"population": "customer", "dimensions": ["customer.id", *fields], "metrics": list(metrics),
            "order": asc("customer.id")}


async def test_a_key_part_filter_on_a_key_composite_with_a_complete_member(backend: Backend, tmp_path: Path) -> None:
    # profiles complete: ids 1-3; id >= 2 keeps 2, 3
    await _assert_reads(
        backend, tmp_path, _customer(complete=True, filters=["id >= 2"]),
        (_counts("customer", *CUSTOMER_MEMBERS), [(2, 2, 2, 0)]),
        (_by_id("customer.plan", "customer.channel", "customer.zone"), [(2, "free", "ads", None),
                                                                        (3, "pro", "seo", None)]),
        ({"population": "customer", "dimensions": ["customer.channel"], "metrics": ["count(customer.*)"]},
         [("ads", 1), ("seo", 1)]))


async def test_a_member_field_filter_on_a_key_composite_with_a_complete_member(backend: Backend,
                                                                              tmp_path: Path) -> None:
    # ads are ids 2 and 4; 4 has no profile
    await _assert_reads(
        backend, tmp_path, _customer(complete=True, filters=["acquisition.channel = 'ads'"]),
        (_counts("customer", *CUSTOMER_MEMBERS), [(1, 1, 1, 0)]),
        (_by_id("customer.plan", "customer.channel"), [(2, "free", "ads")]))


async def test_an_own_field_filter_on_a_key_composite_with_a_complete_member(backend: Backend, tmp_path: Path) -> None:
    # pro: ids 1, 3; orders of 1: 100 + 50; none of 3
    await _assert_reads(
        backend, tmp_path, _customer(complete=True, orders=True, filters=["plan = 'pro'"]),
        (_counts("customer", *CUSTOMER_MEMBERS, "count(@orders.*)", "sum(@orders.amount)"), [(2, 2, 1, 1, 2, 150)]),
        (_by_id(metrics=("sum(customer.orders.amount)", "count(customer.acquisition.*)")), [(1, 150, 0),
                                                                                            (3, None, 1)]))


async def test_a_filter_for_a_missing_member_on_a_key_composite(backend: Backend, tmp_path: Path) -> None:
    # no delivery: ids 2, 3, 4
    await _assert_reads(
        backend, tmp_path, _customer(filters=["zone IS NULL"]),
        (_counts("customer", *CUSTOMER_MEMBERS), [(3, 2, 3, 0)]),
        (_by_id("customer.plan", "customer.channel"), [(2, "free", "ads"), (3, "pro", "seo"), (4, None, "ads")]),
        ({"population": "customer", "dimensions": ["customer.plan"], "metrics": ["count(customer.*)"]},
         [("free", 1), ("pro", 1), (None, 1)]))


def _computed_key(**changes: Any) -> dict[str, Any]:
    """``customer`` with ``acquisition`` bound by an expression, so to-many: no own field reads it."""
    out = _customer(**changes)
    out["fields"] = [f for f in out["fields"] if f["name"] != "channel"]
    member(out, "acquisition")["on"] = {"id": "customer_id + 0"}
    return out


BY_CHANNEL = {"population": "customer", "dimensions": ["customer.acquisition.channel"],
              "metrics": ["count(customer.*)"]}


async def test_a_key_part_filter_on_a_key_composite_with_a_computed_key(backend: Backend, tmp_path: Path) -> None:
    # id > 2: 3 (profile, seo), 4 (ads), 5 (south)
    await _assert_reads(
        backend, tmp_path, _computed_key(filters=["id > 2"]),
        ({"population": "customer", **_counts("customer", *CUSTOMER_MEMBERS)}, [(3, 1, 2, 1)]),
        (_by_id("customer.plan", "customer.zone"), [(3, "pro", None), (4, None, None), (5, None, "south")]),
        (BY_CHANNEL, [("seo", 1), ("ads", 1), (None, 1)]))


async def test_an_own_field_filter_on_a_key_composite_with_a_computed_key(backend: Backend, tmp_path: Path) -> None:
    # no profile: ids 4 (ads), 5 (south)
    await _assert_reads(
        backend, tmp_path, _computed_key(filters=["plan IS NULL"]),
        ({"population": "customer", **_counts("customer", *CUSTOMER_MEMBERS)}, [(2, 0, 1, 1)]),
        (_by_id("customer.zone"), [(4, None), (5, "south")]),
        (BY_CHANNEL, [("ads", 1), (None, 1)]))


async def test_a_filter_on_a_key_composite_with_a_complete_member_and_a_computed_key(backend: Backend,
                                                                                    tmp_path: Path) -> None:
    # pro: ids 1 (north), 3 (seo)
    await _assert_reads(
        backend, tmp_path, _computed_key(complete=True, filters=["plan = 'pro'"]),
        ({"population": "customer", **_counts("customer", *CUSTOMER_MEMBERS)}, [(2, 2, 1, 1)]),
        (_by_id("customer.zone"), [(1, "north"), (3, None)]),
        (BY_CHANNEL, [("seo", 1), (None, 1)]))


# --------------------------------------------------------------------------- #
# shared
# --------------------------------------------------------------------------- #
SALES_MEMBERS = ("count(@orders.*)", "sum(@orders.amount)", "count(@returns.*)", "sum(@returns.amount)",
                 "count(@events.*)", "sum(@events.amount)")
SALES_BY_MONTH = {"population": "sales", "time_dimensions": [month("sales.date")],
                  "metrics": ["count(sales.*)", "sum(sales.orders.amount)", "sum(sales.returns.amount)",
                              "count(sales.events.*)"], "order": asc("sales.date")}


async def test_a_filter_over_a_shared_relationship_drops_the_member_that_binds_none(backend: Backend,
                                                                                  tmp_path: Path) -> None:
    # not Bob: Ann (orders 10, 11; return 20), Cy (return 21); order 13 and the events hold no customer
    await _assert_reads(
        backend, tmp_path, edited(sales_def(), filters=["customer <> 2"]),
        (_counts("sales", *SALES_MEMBERS), [(4, 2, 150, 2, 40, 0, None)]),
        ({"population": "sales", "dimensions": ["sales.customer.name"],
          "metrics": ["count(sales.*)", "sum(sales.orders.amount)", "sum(sales.returns.amount)"]},
         [("Ann", 3, 150, 30), ("Cy", 1, None, 10)]))


async def test_a_filter_for_no_customer_keeps_the_member_that_binds_none(backend: Backend, tmp_path: Path) -> None:
    # order 13 (March) has no customer; neither event (January, May) binds one
    await _assert_reads(
        backend, tmp_path, edited(sales_def(), filters=["customer IS NULL"]),
        (_counts("sales", *SALES_MEMBERS), [(3, 1, 5, 0, None, 2, 3)]),
        (SALES_BY_MONTH, [(JAN, 1, None, None, 1), (MAR, 1, 5, None, 0), (MAY, 1, None, None, 1)]))


async def test_a_time_axis_filter_on_a_shared_composite(backend: Backend, tmp_path: Path) -> None:
    # from February: orders 11-13, both returns (by processed_at), event 31
    await _assert_reads(
        backend, tmp_path, edited(sales_def(), filters=["date >= '2025-02-01'"]),
        (_counts("sales", *SALES_MEMBERS), [(6, 3, 125, 2, 40, 1, 2)]),
        (SALES_BY_MONTH, [(FEB, 3, 120, 30, 0), (MAR, 1, 5, None, 0), (APR, 1, None, 10, 0), (MAY, 1, None, None, 1)]))


async def test_a_time_axis_and_shared_relationship_filter_together(backend: Backend, tmp_path: Path) -> None:
    # Ann's, February and March: order 11, return 20
    filters = ["date >= '2025-02-01'", "date < '2025-04-01' AND customer = 1"]
    await _assert_reads(
        backend, tmp_path, edited(sales_def(), filters=filters),
        (_counts("sales", *SALES_MEMBERS), [(2, 1, 50, 1, 30, 0, None)]),
        (SALES_BY_MONTH, [(FEB, 2, 50, 30, 0)]))


async def test_own_field_filters_on_a_shared_composite(backend: Backend, tmp_path: Path) -> None:
    # Bob's from February: order 12
    fields = [{"name": "d", "expression": "date"}, {"name": "cid", "expression": "customer"}]
    await _assert_reads(
        backend, tmp_path, edited(sales_def(), fields=fields, filters=["d >= '2025-02-01'", "cid = 2"]),
        (_counts("sales", *SALES_MEMBERS), [(1, 1, 70, 0, None, 0, None)]),
        ({"population": "sales", "dimensions": ["sales.cid", "sales.customer.name"], "metrics": ["count(sales.*)"]},
         [(2, "Bob", 1)]))


# --------------------------------------------------------------------------- #
# base
# --------------------------------------------------------------------------- #
DESK_MEMBERS = ("sum(@orders.amount)", "count(@customers.*)", "count(@regions.*)")
DESK_BY_REGION = {"population": "order_desk", "dimensions": ["order_desk.regions.name"],
                  "metrics": ["count(order_desk.*)", "sum(order_desk.orders.amount)"]}


def _desk(*, customers: str = "inner", **changes: Any) -> dict[str, Any]:
    out = edited(order_desk_def(), **changes)
    member(out, "customers")["type"] = customers
    return out


async def test_a_base_filter_on_a_base_composite_with_an_inner_member(backend: Backend, tmp_path: Path) -> None:
    # under 100: orders 11, 12; 13 has no customer
    await _assert_reads(
        backend, tmp_path, _desk(filters=["orders.amount < 100"]),
        (_counts("order_desk", *DESK_MEMBERS), [(2, 120, 2, 2)]),
        (DESK_BY_REGION, [("North", 1, 50), ("South", 1, 70)]))


async def test_a_filter_on_a_joined_member_of_a_base_composite(backend: Backend, tmp_path: Path) -> None:
    # gold: Ann's orders 10, 11
    await _assert_reads(
        backend, tmp_path, _desk(filters=["customers.tier = 'gold'"]),
        (_counts("order_desk", *DESK_MEMBERS), [(2, 150, 1, 1)]),
        (DESK_BY_REGION, [("North", 2, 150)]))


async def test_a_filter_on_a_member_joined_from_a_member(backend: Backend, tmp_path: Path) -> None:
    # South: Bob's order 12
    await _assert_reads(
        backend, tmp_path, _desk(filters=["regions.name = 'South'"]),
        (_counts("order_desk", *DESK_MEMBERS), [(1, 70, 1, 1)]),
        ({"population": "order_desk", "dimensions": ["order_desk.customers.name"],
          "metrics": ["sum(order_desk.orders.amount)"]}, [("Bob", 70)]))


async def test_a_filter_for_a_missing_left_member_of_a_base_composite(backend: Backend, tmp_path: Path) -> None:
    # order 13 has no customer
    await _assert_reads(
        backend, tmp_path, _desk(customers="left", filters=["customers.tier IS NULL"]),
        (_counts("order_desk", *DESK_MEMBERS), [(1, 5, 0, 0)]))


async def test_a_base_filter_keeps_the_row_a_left_member_misses(backend: Backend, tmp_path: Path) -> None:
    # under 100: orders 11, 12, 13
    await _assert_reads(
        backend, tmp_path, _desk(customers="left", filters=["orders.amount < 100"]),
        (_counts("order_desk", *DESK_MEMBERS), [(3, 125, 2, 2)]),
        (DESK_BY_REGION, [("North", 1, 50), ("South", 1, 70), (None, 1, 5)]))


async def test_own_field_filters_on_a_base_composite(backend: Backend, tmp_path: Path) -> None:
    # gold and over 60: order 10
    fields = [{"name": "amt", "expression": "orders.amount"}, {"name": "tier", "expression": "customers.tier"}]
    await _assert_reads(
        backend, tmp_path, _desk(fields=fields, filters=["amt > 60", "tier = 'gold'"]),
        (_counts("order_desk", *DESK_MEMBERS), [(1, 100, 1, 1)]),
        ({"population": "order_desk", "dimensions": ["order_desk.tier", "order_desk.amt"],
          "metrics": ["count(order_desk.*)"]}, [("gold", 100, 1)]))


#: ``orders`` per customer: ``(1, 150)``, ``(2, 70)``, ``(NULL, 5)``.
BY_CUSTOMER = {"name": "by_customer", "data_source": SHOP_DS, "source_queries": [{
    "population": "orders", "dimensions": [{"field": "orders.customer_id", "alias": "customer_id"}],
    "metrics": [{"metric": "sum(orders.amount)", "alias": "total"}]}]}
TOTALS_ROWS = {"population": "totals", "dimensions": ["totals.by_customer.customer_id", "totals.by_customer.total"],
               "metrics": ["count(totals.*)"]}


def _totals(*filters: str, customers: bool = False) -> dict[str, Any]:
    """A base composite over ``by_customer``, joining ``customers`` on demand."""
    members = [{"dataset": "customers", "on": {"customer_id": "id"}}] if customers else []
    return {"name": "totals", "data_source": SHOP_DS, "filters": list(filters),
            "composite": {"base": "by_customer", "members": members}}


async def test_a_filter_on_a_grouped_base_keeps_its_null_group(backend: Backend, tmp_path: Path) -> None:
    await _assert_reads(
        backend, tmp_path, _totals("by_customer.total < 100"),
        (_counts("totals", "sum(@by_customer.total)"), [(2, 75)]),
        (TOTALS_ROWS, [(2, 70, 1), (None, 5, 1)]), grouped_base=BY_CUSTOMER)


async def test_a_filter_for_the_null_grain_of_a_grouped_base(backend: Backend, tmp_path: Path) -> None:
    await _assert_reads(
        backend, tmp_path, _totals("by_customer.customer_id IS NULL"),
        (_counts("totals", "sum(@by_customer.total)"), [(1, 5)]),
        (TOTALS_ROWS, [(None, 5, 1)]), grouped_base=BY_CUSTOMER)


async def test_a_member_filter_on_a_grouped_base_holding_a_null_grain(backend: Backend, tmp_path: Path) -> None:
    # not gold: Bob's group and the group with no customer
    await _assert_reads(
        backend, tmp_path, _totals("customers.tier IS NULL OR customers.tier <> 'gold'", customers=True),
        (_counts("totals", "sum(@by_customer.total)", "count(@customers.*)"), [(2, 75, 1)]),
        ({**TOTALS_ROWS, "dimensions": [*TOTALS_ROWS["dimensions"], "totals.customers.name"]},
         [(2, 70, "Bob", 1), (None, 5, None, 1)]), grouped_base=BY_CUSTOMER)


# --------------------------------------------------------------------------- #
# relation
# --------------------------------------------------------------------------- #
PAID_MEMBERS = ("sum(@o.amount)", "count(@c.*)", "count(@p.*)")


def _paid(**changes: Any) -> dict[str, Any]:
    """Each order ``o`` with its customer ``c`` and its payer ``p``, two aliases of ``customers``."""
    relation = joined("orders", "o", join("left", "customers", "c", on="o.customer_id = c.id"),
                      join("left", "customers", "p", on="o.payer_id = p.id"))
    return {"name": "paid", "data_source": SHOP_DS, **changes,
            "composite": {"relation": relation, "members": [{"alias": "o"}, {"alias": "c"}, {"alias": "p"}]}}


async def test_a_filter_comparing_two_aliases_of_a_relation_composite(backend: Backend, tmp_path: Path) -> None:
    # customer and payer of one tier: orders 11 (Ann, Ann), 12 (Bob, Bob)
    await _assert_reads(
        backend, tmp_path, _paid(filters=["c.tier = p.tier"]),
        (_counts("paid", *PAID_MEMBERS), [(2, 120, 2, 2)]),
        ({"population": "paid", "dimensions": ["paid.c.name", "paid.p.name"], "metrics": ["sum(paid.o.amount)"]},
         [("Ann", "Ann", 50), ("Bob", "Bob", 70)]))


async def test_a_filter_over_two_aliases_keeping_an_unmatched_row(backend: Backend, tmp_path: Path) -> None:
    # paid by another: order 10 (Ann, Bob); no customer: order 13 (paid by Cy)
    await _assert_reads(
        backend, tmp_path, _paid(filters=["c.id IS NULL OR c.id <> p.id"]),
        (_counts("paid", *PAID_MEMBERS), [(2, 105, 1, 2)]),
        ({"population": "paid", "dimensions": ["paid.c.name", "paid.p.name"], "metrics": ["sum(paid.o.amount)"]},
         [("Ann", "Bob", 100), (None, "Cy", 5)]))


@pytest.mark.parametrize("filters, want", [
    ([], [("gold", 300, 150), ("silver", 140, 70), (None, 10, 5)]),
    (["o.amount > 60"], [("gold", 200, 100), ("silver", 140, 70)]),
], ids=["unfiltered", "filtered"])
async def test_an_own_field_reads_the_member_aliased_like_its_relation_composite(
    backend: Backend, tmp_path: Path, filters: list[str], want: list[tuple[Any, ...]],
) -> None:
    relation = joined("orders", "o", join("left", "customers", "c", on="o.customer_id = c.id"))
    definition = {"name": "o", "data_source": SHOP_DS, "filters": filters,
                  "fields": [{"name": "doubled", "expression": "o.amount * 2"}],
                  "composite": {"relation": relation, "members": [{"alias": "o"}, {"alias": "c"}]}}
    await _assert_reads(
        backend, tmp_path, definition,
        ({"population": "o", "dimensions": ["o.c.tier"], "metrics": ["sum(o.doubled)", "sum(o.o.amount)"]}, want))


async def test_an_own_field_reads_a_keyless_member_aliased_like_its_relation_composite(backend: Backend,
                                                                                      tmp_path: Path) -> None:
    orders = plain_definitions()["orders"]
    del orders["primary_key"]
    relation = joined("orders", "o", join("left", "customers", "c", on="o.customer_id = c.id"))
    definition = {"name": "o", "data_source": SHOP_DS, "fields": [{"name": "doubled", "expression": "o.amount * 2"}],
                  "composite": {"relation": relation, "members": [{"alias": "o"}, {"alias": "c"}]}}
    async with shop_engine(backend, tmp_path, composites=[], datasets=plain_datasets(orders=orders)) as engine:
        await engine.save_dataset(composite(definition))
        response = await engine.execute({"population": "o", "dimensions": ["o.c.tier"], "metrics": ["sum(o.doubled)"]})
    assert_rows(response, [("gold", 300), ("silver", 140), (None, 10)], backend=backend, ordered=False)


async def test_own_field_filters_over_two_aliases_of_a_relation_composite(backend: Backend, tmp_path: Path) -> None:
    # paid by Bob for a gold customer: order 10
    fields = [{"name": "payer", "expression": "p.name"}, {"name": "tier", "expression": "c.tier"}]
    await _assert_reads(
        backend, tmp_path, _paid(fields=fields, filters=["payer = 'Bob'", "tier = 'gold'"]),
        (_counts("paid", *PAID_MEMBERS), [(1, 100, 1, 1)]),
        ({"population": "paid", "dimensions": ["paid.payer", "paid.tier"], "metrics": ["count(paid.*)"]},
         [("Bob", "gold", 1)]))
