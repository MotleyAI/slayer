"""Spec: queries/composite-datasets › names, the rows of each row definition, a member's reached rows, filters, rows
independent of what is read, a composite used as any dataset, a read as an ordinary query (semantics Axiom 17), a
reading that takes no declared name, a composite's own fields as fields of the dataset it is read as."""

from __future__ import annotations

import datetime
import re
from pathlib import Path
from typing import Any

import pytest

from slayer.core.composite import resolve
from slayer.core.errors import SlayerSqlColumnError
from slayer.core.models import SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.core.warnings import DeprecatedInputWarning
from slayer.engine.composite_queries import CompositeReadView
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from slayer.storage.yaml_storage import YAMLStorage
from tests._composite_shop import (
    ACQUISITION, COPY_NAMESAKE, SHOP_DS, Backend, asc, composite, copy_namesake, customer_def, edited, member, month,
    order_desk_def, people_def, plain_datasets, plain_definitions, sales_def, shop_engine, shop_fixtures,
)
from tests._dev2501_fixtures import join, joined, self_join
from tests._ossie_gate import logical_problem, multiset_problem
from tests._ossie_gate_fixtures import QUERY_DS, Table
from tests._slayer_sql_fixtures import MODULE_LOOP, assert_rows, result_rows, run, scott_engine

backend, shop = shop_fixtures()

JAN, FEB, MAR, APR, MAY = (datetime.date(2025, m, 1) for m in (1, 2, 3, 4, 5))


def _complete_customer() -> dict[str, Any]:
    """``customer`` with ``profiles`` complete."""
    out = edited(customer_def())
    member(out, "profiles")["complete"] = True
    return out


def _orders_to_customer() -> dict[str, Any]:
    """``orders`` with a relationship to the composite ``customer`` on ``customer_id``."""
    orders = plain_definitions()["orders"]
    orders["relationships"] = [*orders["relationships"], {"to": "customer", "from_columns": ["customer_id"],
                                                          "to_columns": ["id"], "cardinality": "many_to_one"}]
    return orders


def _assert_projected(response: SlayerResponse, want: list[tuple[Any, ...]], *, width: int, backend: str) -> None:
    """The response's first ``width`` columns are ``want`` as a multiset."""
    got = [row[:width] for row in result_rows(response)]
    problem = multiset_problem(got, want, engine=backend)
    assert problem is None, f"{problem}\n{response.sql}"


def _names_table(sql: str, table: str) -> bool:
    return re.search(rf"\b{table}\b", sql) is not None


# --------------------------------------------------------------------------- #
# Names through a composite
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_each_kind_of_name_runs_keyed_by_the_references_as_written(shop: SlayerQueryEngine) -> None:
    response = await shop.execute({"population": "sales", "dimensions": ["sales.date", "sales.customer.tier"],
                                   "metrics": ["sales.orders.revenue", "count(sales.*)"]})
    assert response.columns == ["sales.date", "sales.customer.tier", "sales.orders.revenue", "sales._count"]


@MODULE_LOOP
async def test_a_composite_is_a_table_in_slayer_sql(shop: SlayerQueryEngine, backend: str) -> None:
    response = await run(shop, "SELECT id, plan FROM customer ORDER BY id")
    assert_rows(response, [(1, "pro"), (2, "free"), (3, "pro"), (4, None), (5, None)], backend=backend)


@MODULE_LOOP
async def test_a_star_over_a_composite_with_no_fields_names_a_member_field(shop: SlayerQueryEngine,
                                                                          backend: str) -> None:
    with pytest.raises(SlayerSqlColumnError, match=r"'order_desk' has no fields of its own") as refused:
        await run(shop, "SELECT * FROM order_desk")
    suggested = refused.value.candidates[0]
    assert suggested in str(refused.value)
    response = await run(shop, f"SELECT count(*) FROM (SELECT {suggested} FROM order_desk) AS picked")
    assert_rows(response, [(3,)], backend=backend)


@MODULE_LOOP
@pytest.mark.parametrize("text", ["SELECT customers.name FROM order_desk",
                                  "SELECT d.customers.name FROM order_desk AS d",
                                  "SELECT order_desk.customers.name FROM order_desk"])
async def test_a_member_field_in_slayer_sql_reads_the_member_through_the_composite(shop: SlayerQueryEngine,
                                                                                  backend: str, text: str) -> None:
    response = await run(shop, text)
    assert_rows(response, [("Ann",), ("Ann",), ("Bob",)], backend=backend, ordered=False)


# --------------------------------------------------------------------------- #
# A key composite's rows are its members' keys
# --------------------------------------------------------------------------- #
CUSTOMER_UNION = {"population": "customer",
                  "dimensions": ["customer.id", "customer.plan", "customer.channel", "customer.zone"],
                  "order": asc("customer.id")}


@MODULE_LOOP
async def test_a_key_composite_holds_the_union_of_its_members_keys(shop: SlayerQueryEngine, backend: str) -> None:
    assert_rows(await shop.execute(CUSTOMER_UNION),
                [(1, "pro", None, "north"), (2, "free", "ads", None), (3, "pro", "seo", None),
                 (4, None, "ads", None), (5, None, None, "south")], backend=backend)


@MODULE_LOOP
async def test_count_star_counts_a_key_composites_rows(shop: SlayerQueryEngine, backend: str) -> None:
    assert_rows(await shop.execute({"metrics": ["count(customer.*)"]}), [(5,)], backend=backend)


async def test_a_complete_member_alone_gives_the_keys(backend: Backend, tmp_path: Path) -> None:
    async with shop_engine(backend, tmp_path, composites=[_complete_customer()]) as engine:
        ids = await engine.execute({"population": "customer", "dimensions": ["customer.id"],
                                    "order": asc("customer.id")})
        assert_rows(ids, [(1,), (2,), (3,)], backend=backend)
        assert_rows(await engine.execute({"metrics": ["count(customer.*)"]}), [(3,)], backend=backend)


async def test_a_key_with_a_null_part_is_no_row(backend: Backend, tmp_path: Path) -> None:
    acquisition = Table(name="acquisition", columns=ACQUISITION.columns, rows=(*ACQUISITION.rows, (None, "mail")))
    async with shop_engine(backend, tmp_path, composites=[customer_def()], tables=[acquisition]) as engine:
        assert_rows(await engine.execute({"metrics": ["count(customer.*)"]}), [(5,)], backend=backend)


async def test_a_to_many_member_counts_its_own_rows_once(backend: Backend, tmp_path: Path) -> None:
    definition = edited(customer_def())
    definition["composite"]["members"].append({"dataset": "orders", "on": {"id": "customer_id"}})
    async with shop_engine(backend, tmp_path, composites=[definition]) as engine:
        response = await engine.execute({"population": "customer", "dimensions": ["customer.id"],
                                         "metrics": ["sum(customer.orders.amount)"], "order": asc("customer.id")})
    assert_rows(response, [(1, 150), (2, 70), (3, None), (4, None), (5, None)], backend=backend)


# --------------------------------------------------------------------------- #
# A shared composite's rows are its members' rows stacked
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_every_member_stacks_on_one_date(shop: SlayerQueryEngine, backend: str) -> None:
    response = await shop.execute({
        "population": "sales", "time_dimensions": [month("sales.date")],
        "metrics": ["sum(sales.orders.amount)", "sum(sales.returns.amount)", "count(sales.events.*)"],
        "order": asc("sales.date")})
    assert_rows(response, [(JAN, 100, None, 1), (FEB, 120, 30, 0), (MAR, 5, None, 0), (APR, None, 10, 0),
                           (MAY, None, None, 1)], backend=backend)


@MODULE_LOOP
async def test_count_star_counts_every_members_rows(shop: SlayerQueryEngine, backend: str) -> None:
    assert_rows(await shop.execute({"metrics": ["count(sales.*)"]}), [(8,)], backend=backend)


@MODULE_LOOP
async def test_the_metrics_choose_the_rows_when_no_population_is_named(shop: SlayerQueryEngine,
                                                                       backend: str) -> None:
    orders_only = await shop.execute({"time_dimensions": [month("sales.date")],
                                      "metrics": ["sum(sales.orders.amount)"], "order": asc("sales.date")})
    assert_rows(orders_only, [(JAN, 100), (FEB, 120), (MAR, 5)], backend=backend)
    with_returns = await shop.execute({"time_dimensions": [month("sales.date")],
                                       "metrics": ["sum(sales.orders.amount)", "sum(sales.returns.amount)"],
                                       "order": asc("sales.date")})
    assert_rows(with_returns, [(JAN, 100, None), (FEB, 120, 30), (MAR, 5, None), (APR, None, 10)], backend=backend)


@MODULE_LOOP
async def test_a_member_that_binds_no_customer_falls_in_the_null_row(shop: SlayerQueryEngine, backend: str) -> None:
    response = await shop.execute({"population": "sales", "dimensions": ["sales.customer.tier"],
                                   "metrics": ["sum(sales.orders.amount)", "count(sales.events.*)"]})
    assert_rows(response, [("gold", 150, 0), ("silver", 70, 0), (None, 5, 2)], backend=backend, ordered=False)


async def test_one_dataset_under_two_aliases_stacks_twice(backend: Backend, tmp_path: Path) -> None:
    definition = {"name": "return_days", "data_source": SHOP_DS,
                  "composite": {"shared": [{"name": "date", "time": True}], "members": [
                      {"dataset": "returns", "alias": "returned", "on": {"date": "return_date"}},
                      {"dataset": "returns", "alias": "processed", "on": {"date": "processed_at"}}]}}
    async with shop_engine(backend, tmp_path, composites=[definition]) as engine:
        response = await engine.execute({
            "population": "return_days", "time_dimensions": [month("return_days.date")],
            "metrics": ["sum(return_days.returned.amount)", "sum(return_days.processed.amount)"],
            "order": asc("return_days.date")})
    assert_rows(response, [(JAN, 30, None), (FEB, None, 30), (APR, 10, 10)], backend=backend)


async def test_a_metric_across_members(backend: Backend, tmp_path: Path) -> None:
    definition = edited(sales_def(),
                        metrics=[{"name": "net", "expression": "AGG(orders.revenue) - AGG(returns.return_amount)"}])
    async with shop_engine(backend, tmp_path, composites=[definition]) as engine:
        response = await engine.execute({"population": "sales", "time_dimensions": [month("sales.date")],
                                         "metrics": ["sales.net"], "order": asc("sales.date")})
    february = [row for row in result_rows(response) if logical_problem(row[0], FEB, engine=backend) is None]
    assert len(february) == 1, response.sql
    assert logical_problem(february[0][1], 90, engine=backend) is None, february


# --------------------------------------------------------------------------- #
# A base composite's rows are its base's rows
# --------------------------------------------------------------------------- #
DESK_BY_TIER = {"population": "order_desk", "dimensions": ["order_desk.customers.tier"],
                "metrics": ["sum(order_desk.orders.amount)"]}


@MODULE_LOOP
async def test_an_inner_member_restricts_the_base_rows(shop: SlayerQueryEngine, backend: str) -> None:
    assert_rows(await shop.execute(DESK_BY_TIER), [("gold", 150), ("silver", 70)], backend=backend, ordered=False)
    assert_rows(await shop.execute({"metrics": ["count(order_desk.*)"]}), [(3,)], backend=backend)


async def test_a_left_member_never_restricts_the_base_rows(backend: Backend, tmp_path: Path) -> None:
    definition = edited(order_desk_def())
    member(definition, "customers")["type"] = "left"
    async with shop_engine(backend, tmp_path, composites=[definition]) as engine:
        assert_rows(await engine.execute(DESK_BY_TIER), [("gold", 150), ("silver", 70), (None, 5)],
                    backend=backend, ordered=False)
        assert_rows(await engine.execute({"metrics": ["count(order_desk.*)"]}), [(4,)], backend=backend)


@MODULE_LOOP
async def test_a_second_hop(shop: SlayerQueryEngine, backend: str) -> None:
    response = await shop.execute({"population": "order_desk", "dimensions": ["order_desk.regions.name"],
                                   "metrics": ["sum(order_desk.orders.amount)"]})
    assert_rows(response, [("North", 150), ("South", 70)], backend=backend, ordered=False)


async def test_a_base_told_apart_by_a_unique_key(backend: Backend, tmp_path: Path) -> None:
    base = plain_definitions()["orders"]
    fields = [{**f, "not_null": True} if f["name"] == "id" else f for f in base["fields"]]
    orders = {**base, "fields": fields, "primary_key": [], "unique_keys": [["id"]]}
    definition = {"name": "desk", "data_source": SHOP_DS, "composite": {"base": "orders", "members": []}}
    async with shop_engine(backend, tmp_path, composites=[definition], datasets=plain_datasets(orders=orders)) as engine:
        response = await engine.execute({"population": "desk", "metrics": ["count(desk.*)", "sum(desk.orders.amount)"]})
    assert_rows(response, [(4, 225)], backend=backend)


@pytest.mark.parametrize("filters", [[], ["by_customer.total > 0"]], ids=["unfiltered", "filtered"])
async def test_a_grouped_base_keeps_its_null_group(backend: Backend, tmp_path: Path, filters: list[str]) -> None:
    grouped = SlayerDataset.model_validate({"name": "by_customer", "data_source": SHOP_DS, "source_queries": [{
        "population": "orders", "dimensions": [{"field": "orders.customer_id", "alias": "customer_id"}],
        "metrics": [{"metric": "sum(orders.amount)", "alias": "total"}]}]})
    definition = {"name": "totals", "data_source": SHOP_DS, "filters": filters,
                  "composite": {"base": "by_customer", "members": []}}
    async with shop_engine(backend, tmp_path, composites=[]) as engine:
        await engine.save_dataset(grouped)
        await engine.save_dataset(composite(definition))
        response = await engine.execute({"population": "totals", "metrics": ["count(totals.*)"],
                                         "dimensions": ["totals.by_customer.customer_id", "totals.by_customer.total"]})
    assert_rows(response, [(1, 150, 1), (2, 70, 1), (None, 5, 1)], backend=backend, ordered=False)


async def test_a_base_grouped_by_an_unaliased_time_dimension(backend: Backend, tmp_path: Path) -> None:
    grouped = SlayerDataset.model_validate({"name": "by_month", "data_source": SHOP_DS, "source_queries": [{
        "population": "orders", "time_dimensions": [month("orders.order_date")],
        "metrics": [{"metric": "sum(orders.amount)", "alias": "total"}]}]})
    definition = {"name": "monthly", "data_source": SHOP_DS, "composite": {"base": "by_month", "members": []}}
    async with shop_engine(backend, tmp_path, composites=[]) as engine:
        await engine.save_dataset(grouped)
        await engine.save_dataset(composite(definition))
        response = await engine.execute({"population": "monthly", "metrics": ["count(monthly.*)",
                                                                              "sum(monthly.by_month.total)"]})
    assert_rows(response, [(3, 225)], backend=backend)


async def test_a_base_grouped_by_an_unaliased_path_dimension(backend: Backend, tmp_path: Path) -> None:
    grouped = SlayerDataset.model_validate({"name": "by_name", "data_source": SHOP_DS, "source_queries": [{
        "population": "orders", "dimensions": ["orders.customers.name"],
        "metrics": [{"metric": "sum(orders.amount)", "alias": "total"}]}]})
    definition = {"name": "named", "data_source": SHOP_DS, "composite": {"base": "by_name", "members": []}}
    async with shop_engine(backend, tmp_path, composites=[]) as engine:
        await engine.save_dataset(grouped)
        await engine.save_dataset(composite(definition))
        response = await engine.execute({"population": "named", "metrics": ["count(named.*)",
                                                                            "sum(named.by_name.total)"]})
    assert_rows(response, [(3, 225)], backend=backend)


async def _read_grouped_base(engine: SlayerQueryEngine, stage: dict[str, Any], query: dict[str, Any], *,
                             flatten: bool = False) -> SlayerResponse:
    """``query`` over the composite ``grouped`` whose base is the saved dataset ``g`` of ``stage``."""
    await engine.save_dataset(SlayerDataset.model_validate({"name": "g", "data_source": SHOP_DS,
                                                            "source_queries": [stage]}))
    base: Any = {"dataset": "g", "flatten": True} if flatten else "g"
    await engine.save_dataset(composite({"name": "grouped", "data_source": SHOP_DS,
                                         "composite": {"base": base, "members": []}}))
    return await engine.execute({"population": "grouped", **query})


_TOTAL = {"metric": "sum(orders.amount)", "alias": "total"}


async def test_a_base_grouped_by_an_unaliased_expression(backend: Backend, tmp_path: Path) -> None:
    stage = {"population": "orders", "metrics": [_TOTAL],
             "dimensions": [{"field": "orders.customer_id", "alias": "customer_id"}, "orders.payer_id + 0"]}
    async with shop_engine(backend, tmp_path, composites=[]) as engine:
        response = await _read_grouped_base(engine, stage, {
            "dimensions": ["grouped.g.customer_id", "grouped.g.total"], "metrics": ["count(grouped.*)"]})
    assert_rows(response, [(1, 100, 1), (1, 50, 1), (2, 70, 1), (None, 5, 1)], backend=backend, ordered=False)


async def test_a_grain_written_in_another_case(backend: Backend, tmp_path: Path) -> None:
    stage = {"population": "orders", "dimensions": ["orders.CUSTOMER_ID"], "metrics": [_TOTAL]}
    async with shop_engine(backend, tmp_path, composites=[]) as engine:
        response = await _read_grouped_base(engine, stage, {"dimensions": ["grouped.g.customer_id",
                                                                           "grouped.g.total"]})
    assert_rows(response, [(1, 150), (2, 70), (None, 5)], backend=backend, ordered=False)


async def test_a_composite_as_the_base(backend: Backend, tmp_path: Path) -> None:
    atlas = {"name": "atlas", "data_source": SHOP_DS, "composite": {"base": "people", "members": [
        {"dataset": "regions", "on": {"region_id": "id"}}]}}
    async with shop_engine(backend, tmp_path, composites=[]) as engine:
        for definition in (people_def(), atlas):
            await engine.save_dataset(composite(definition))
        response = await engine.execute({"population": "atlas", "dimensions": ["atlas.people.name",
                                                                               "atlas.regions.name"],
                                         "order": asc("atlas.people.name")})
    assert_rows(response, [("Ann", "North"), ("Bob", "South"), ("Cy", "North")], backend=backend)


async def test_a_composite_base_keyed_on_a_grouped_grain(backend: Backend, tmp_path: Path) -> None:
    stage = {"population": "orders", "dimensions": [{"field": "orders.customer_id", "alias": "customer_id"}],
             "metrics": [_TOTAL]}
    b = {"name": "b", "data_source": SHOP_DS, "primary_key": ["customer_id"],
         "composite": {"base": {"dataset": "g", "flatten": True}, "members": []}}
    c = {"name": "c", "data_source": SHOP_DS, "composite": {"base": "b", "members": []}}
    async with shop_engine(backend, tmp_path, composites=[]) as engine:
        await engine.save_dataset(SlayerDataset.model_validate({"name": "g", "data_source": SHOP_DS,
                                                                "source_queries": [stage]}))
        for definition in (b, c):
            await engine.save_dataset(composite(definition))
        direct = await engine.execute({"population": "b", "dimensions": ["b.customer_id", "b.total"]})
        nested = await engine.execute({"population": "c", "dimensions": ["c.b.customer_id", "c.b.total"]})
    want = [(1, 150), (2, 70), (None, 5)]
    assert_rows(direct, want, backend=backend, ordered=False)
    assert_rows(nested, want, backend=backend, ordered=False)


async def test_a_composite_as_the_base_and_as_an_inner_member(backend: Backend, tmp_path: Path) -> None:
    refs = {"name": "refs", "data_source": SHOP_DS, "composite": {"base": "people", "members": [
        {"dataset": "people", "alias": "referrer", "on": {"region_id": "id"}, "type": "inner",
         "cardinality": "many_to_one"}]}}
    async with shop_engine(backend, tmp_path, composites=[]) as engine:
        for definition in (people_def(), refs):
            await engine.save_dataset(composite(definition))
        response = await engine.execute({"population": "refs", "dimensions": ["refs.people.name",
                                                                              "refs.referrer.name"],
                                         "order": asc("refs.people.name")})
    assert_rows(response, [("Ann", "Ann"), ("Bob", "Bob"), ("Cy", "Ann")], backend=backend)


async def test_a_hop_from_a_composite_member(backend: Backend, tmp_path: Path) -> None:
    desk = {"name": "desk", "data_source": SHOP_DS, "composite": {"base": "orders", "members": [
        {"dataset": "people", "on": {"customer_id": "id"}},
        {"dataset": "regions", "from": "people", "on": {"region_id": "id"}}]}}
    async with shop_engine(backend, tmp_path, composites=[]) as engine:
        for definition in (people_def(), desk):
            await engine.save_dataset(composite(definition))
        response = await engine.execute({"population": "desk", "dimensions": ["desk.regions.name"],
                                         "metrics": ["sum(desk.orders.amount)"]})
    assert_rows(response, [("North", 150), ("South", 70), (None, 5)], backend=backend, ordered=False)


async def test_the_bases_own_dataset_as_a_member(backend: Backend, tmp_path: Path) -> None:
    definition = {"name": "people", "data_source": SHOP_DS, "composite": {"base": "customers", "members": [
        {"dataset": "customers", "alias": "referrer", "on": {"region_id": "id"}, "cardinality": "many_to_one"}]}}
    async with shop_engine(backend, tmp_path, composites=[definition]) as engine:
        response = await engine.execute({"population": "people",
                                         "dimensions": ["people.customers.name", "people.referrer.name"],
                                         "order": asc("people.customers.name")})
    assert_rows(response, [("Ann", "Ann"), ("Bob", "Bob"), ("Cy", "Ann")], backend=backend)


async def test_a_query_over_a_base_composite_as_a_member(backend: Backend, tmp_path: Path) -> None:
    cust_view = {**plain_definitions()["customers"], "name": "cust_view", "relationships": []}
    people = {"name": "people", "data_source": SHOP_DS,
              "composite": {"base": {"dataset": "cust_view", "alias": "cust"}, "members": []}}
    gold_view = {"name": "gold_view", "data_source": SHOP_DS, "source_queries": [
        {"population": "people", "dimensions": [{"field": "people.cust.id", "alias": "id"},
                                                {"field": "people.cust.tier", "alias": "tier"}],
         "filters": ["people.cust.tier = 'gold'"]}]}
    desk = {"name": "desk", "data_source": SHOP_DS, "composite": {"base": "orders", "members": [
        {"dataset": "gold_view", "alias": "gold", "on": {"customer_id": "id"}, "cardinality": "many_to_one"}]}}
    async with shop_engine(backend, tmp_path, composites=[]) as engine:
        for definition in (cust_view, people, gold_view, desk):
            await engine.save_dataset(SlayerDataset.model_validate(definition))
        response = await engine.execute({"population": "desk", "dimensions": ["desk.gold.tier"],
                                         "metrics": ["count(desk.orders.*)"]})
    assert_rows(response, [("gold", 2), (None, 2)], backend=backend, ordered=False)


async def test_one_dataset_under_two_aliases_joins_twice(backend: Backend, tmp_path: Path) -> None:
    definition = {"name": "payments", "data_source": SHOP_DS,
                  "composite": {"base": "orders", "members": [
                      {"dataset": "customers", "alias": "buyer", "on": {"customer_id": "id"}},
                      {"dataset": "customers", "alias": "payer", "on": {"payer_id": "id"}}]}}
    async with shop_engine(backend, tmp_path, composites=[definition]) as engine:
        by_payer = await engine.execute({"population": "payments", "dimensions": ["payments.payer.name"],
                                         "metrics": ["sum(payments.orders.amount)"]})
        by_buyer = await engine.execute({"population": "payments", "dimensions": ["payments.buyer.name"],
                                         "metrics": ["sum(payments.orders.amount)"]})
    assert_rows(by_payer, [("Ann", 50), ("Bob", 170), ("Cy", 5)], backend=backend, ordered=False)
    assert_rows(by_buyer, [("Ann", 150), ("Bob", 70), (None, 5)], backend=backend, ordered=False)


@MODULE_LOOP
async def test_adding_a_measure_changes_no_row(shop: SlayerQueryEngine, backend: str) -> None:
    response = await shop.execute({**DESK_BY_TIER,
                                   "metrics": [*DESK_BY_TIER["metrics"], "count(order_desk.regions.*)"]})
    _assert_projected(response, [("gold", 150), ("silver", 70)], width=2, backend=backend)


# --------------------------------------------------------------------------- #
# A relation composite reads as its joined relation
# --------------------------------------------------------------------------- #
async def test_a_relation_composite_reads_as_its_range_join(backend: Backend, tmp_path: Path) -> None:
    definition = {"name": "emp_grades", "data_source": QUERY_DS,
                  "composite": {"relation": joined("emp", "e", join("inner", "salgrade", "s",
                                                                    on="e.sal BETWEEN s.losal AND s.hisal")),
                                "members": [{"alias": "e"}, {"alias": "s"}]}}
    async with scott_engine(backend, tmp_path) as engine:
        await engine.storage.save_dataset(composite(definition))
        response = await engine.execute({"population": "emp_grades", "dimensions": ["emp_grades.e.deptno"],
                                         "metrics": ["emp_grades.e.emp_count", "emp_grades.s.grade_count"],
                                         "order": asc("emp_grades.e.deptno")})
    assert_rows(response, [(10, 3, 3), (20, 5, 2), (30, 6, 4)], backend=backend)


async def test_a_relation_composite_reads_as_its_full_self_join(backend: Backend, tmp_path: Path) -> None:
    definition = {"name": "emp_mgr", "data_source": QUERY_DS,
                  "composite": {"relation": self_join("full"), "members": [{"alias": "e"}, {"alias": "m"}]}}
    async with scott_engine(backend, tmp_path) as engine:
        await engine.storage.save_dataset(composite(definition))
        response = await engine.execute({"population": "emp_mgr",
                                         "metrics": ["emp_mgr.e.emp_count", "emp_mgr.m.emp_count"]})
    assert_rows(response, [(14, 14)], backend=backend)


# --------------------------------------------------------------------------- #
# A member read through a composite holds the rows its rows reach
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_a_member_holds_only_the_rows_the_base_reaches(shop: SlayerQueryEngine, backend: str) -> None:
    response = await shop.execute({"metrics": ["count(order_desk.customers.*)", "count(customers.*)"]})
    assert_rows(response, [(2, 3)], backend=backend)


async def test_a_complete_member_lacking_a_key_holds_only_the_rows_reached(backend: Backend, tmp_path: Path) -> None:
    async with shop_engine(backend, tmp_path, composites=[_complete_customer()]) as engine:
        response = await engine.execute({"metrics": ["count(customer.acquisition.*)"]})
    assert_rows(response, [(2,)], backend=backend)


@MODULE_LOOP
async def test_only_the_composite_is_a_population_candidate(shop: SlayerQueryEngine, backend: str) -> None:
    response = await shop.execute({"dimensions": ["customer.plan"]})
    assert_rows(response, [("free",), ("pro",), (None,)], backend=backend, ordered=False)


@MODULE_LOOP
async def test_a_member_adds_no_route(shop: SlayerQueryEngine, backend: str) -> None:
    response = await shop.execute({"population": "customers", "dimensions": ["customers.name"],
                                   "metrics": ["sum(sales.orders.amount)"]})
    assert_rows(response, [("Ann", 150), ("Bob", 70), ("Cy", None)], backend=backend, ordered=False)


# --------------------------------------------------------------------------- #
# A member's field read with no population
# --------------------------------------------------------------------------- #
_DESC_CUSTOMER = [{"field": "sales.orders.customer_id", "direction": "desc"}]
#: ``(composite, query without population, rows, ordered)``; named as population, the composite returns the same rows
#: plus, for ``customer``, a NULL row for the keys its member lacks.
_MEMBER_READS: dict[str, tuple[str, dict[str, Any], list[tuple[Any, ...]], bool]] = {
    "shared-dimension": ("sales", {"dimensions": ["sales.orders.customer_id"], "metrics": ["sum(sales.orders.amount)"]},
                         [(1, 150), (2, 70), (None, 5)], False),
    "shared-filter": ("sales", {"metrics": ["sum(sales.orders.amount)"], "filters": ["sales.orders.customer_id = 1"]},
                      [(150,)], True),
    "shared-order": ("sales", {"dimensions": ["sales.orders.customer_id"], "metrics": ["sum(sales.orders.amount)"],
                               "order": _DESC_CUSTOMER}, [(2, 70), (1, 150), (None, 5)], True),
    "key-member": ("customer", {"dimensions": ["customer.acquisition.channel"],
                                "metrics": ["count(customer.acquisition.*)"]}, [("ads", 2), ("seo", 1)], False),
    "key-own-field": ("customer", {"dimensions": ["customer.plan"], "metrics": ["count(customer.profiles.*)"]},
                      [("free", 1), ("pro", 2)], False),
    "base-member": ("order_desk", {"dimensions": ["order_desk.orders.customer_id"],
                                   "metrics": ["sum(order_desk.orders.amount)"]}, [(1, 150), (2, 70)], False),
    "base-joined-member": ("order_desk", {"dimensions": ["order_desk.customers.tier"],
                                          "metrics": ["count(order_desk.customers.*)"]},
                           [("gold", 1), ("silver", 1)], False),
}
_NO_KEY_ROWS = {"key-member": [(None, 0)], "key-own-field": [(None, 0)]}


@MODULE_LOOP
@pytest.mark.parametrize("case", sorted(_MEMBER_READS))
async def test_a_member_field_read_through_the_named_composite(shop: SlayerQueryEngine, backend: str,
                                                              case: str) -> None:
    population, query, rows, ordered = _MEMBER_READS[case]
    response = await shop.execute({"population": population, **query})
    assert_rows(response, [*rows, *_NO_KEY_ROWS.get(case, [])], backend=backend, ordered=ordered)


@MODULE_LOOP
@pytest.mark.parametrize("case", sorted(_MEMBER_READS))
async def test_a_member_field_read_with_no_population(shop: SlayerQueryEngine, backend: str, case: str) -> None:
    _, query, rows, ordered = _MEMBER_READS[case]
    response = await shop.execute(query)
    assert_rows(response, rows, backend=backend, ordered=ordered)


# --------------------------------------------------------------------------- #
# A composite's filters decide its rows
# --------------------------------------------------------------------------- #
async def test_a_filter_on_the_base_decides_every_members_rows(backend: Backend, tmp_path: Path) -> None:
    definition = edited(order_desk_def(), filters=["orders.amount > 80"])
    async with shop_engine(backend, tmp_path, composites=[definition]) as engine:
        response = await engine.execute({"metrics": ["count(order_desk.*)", "sum(order_desk.orders.amount)",
                                                     "count(order_desk.customers.*)"]})
    assert_rows(response, [(1, 100, 1)], backend=backend)


async def test_a_filter_on_a_shared_relationship(backend: Backend, tmp_path: Path) -> None:
    definition = edited(sales_def(), filters=["date >= '2025-02-01'"])
    async with shop_engine(backend, tmp_path, composites=[definition]) as engine:
        assert_rows(await engine.execute({"metrics": ["count(sales.*)"]}), [(6,)], backend=backend)


async def test_a_filtered_composite_as_a_relationship_target_finds_no_row_it_filters(backend: Backend,
                                                                                      tmp_path: Path) -> None:
    definition = edited(customer_def(), filters=["plan = 'pro'"])
    async with shop_engine(backend, tmp_path, composites=[definition],
                           datasets=plain_datasets(orders=_orders_to_customer())) as engine:
        response = await engine.execute({"population": "orders", "dimensions": ["customer.plan"],
                                         "metrics": ["sum(orders.amount)"]})
    assert_rows(response, [("pro", 150), (None, 75)], backend=backend, ordered=False)


async def test_an_own_field_expression_is_a_dimension_in_the_default_order(backend: Backend, tmp_path: Path) -> None:
    definition = edited(customer_def(), fields=[{"name": "loud", "expression": "upper(profiles.plan)"}])
    async with shop_engine(backend, tmp_path, composites=[definition],
                           datasets=plain_datasets(orders=_orders_to_customer())) as engine:
        own = await engine.execute({"population": "customer", "dimensions": ["customer.loud"]})
        through = await engine.execute({"population": "orders", "dimensions": ["customer.loud"],
                                        "metrics": ["sum(orders.amount)"]})
    assert own.columns == ["customer.loud"]
    assert_rows(own, [("FREE",), ("PRO",), (None,)], backend=backend)
    assert_rows(through, [("FREE", 70), ("PRO", 150), (None, 5)], backend=backend)


# --------------------------------------------------------------------------- #
# A composite's rows never depend on what a query reads
# --------------------------------------------------------------------------- #
async def test_a_member_not_read_is_absent_from_the_sql(backend: Backend, tmp_path: Path) -> None:
    async with shop_engine(backend, tmp_path, composites=[_complete_customer()]) as engine:
        response = await engine.execute({"population": "customer", "dimensions": ["customer.id", "customer.plan"]},
                                        dry_run=True)
    sql = response.sql or ""
    assert _names_table(sql, "profiles"), sql
    assert not _names_table(sql, "acquisition"), sql
    assert not _names_table(sql, "delivery"), sql


@MODULE_LOOP
async def test_the_same_rows_whichever_field_is_read(shop: SlayerQueryEngine, backend: str) -> None:
    for field in ("customer.plan", "customer.zone"):
        response = await shop.execute({"population": "customer", "dimensions": ["customer.id", field],
                                       "order": asc("customer.id")})
        _assert_projected(response, [(1,), (2,), (3,), (4,), (5,)], width=1, backend=backend)


# --------------------------------------------------------------------------- #
# A composite is used as any dataset
# --------------------------------------------------------------------------- #
async def test_a_relationship_onto_a_key_composite(backend: Backend, tmp_path: Path) -> None:
    async with shop_engine(backend, tmp_path, composites=[customer_def()],
                           datasets=plain_datasets(orders=_orders_to_customer())) as engine:
        response = await engine.execute({"population": "orders", "dimensions": ["customer.channel"],
                                         "metrics": ["sum(orders.amount)"]})
    assert_rows(response, [("ads", 70), (None, 155)], backend=backend, ordered=False)


async def test_a_relationship_onto_a_key_composite_saves_through_the_engine(backend: Backend, tmp_path: Path) -> None:
    async with shop_engine(backend, tmp_path, composites=[customer_def()]) as engine:
        await engine.save_dataset(SlayerDataset.model_validate(_orders_to_customer()))
        response = await engine.execute({"population": "orders", "dimensions": ["customer.channel"],
                                         "metrics": ["sum(orders.amount)"]})
    assert_rows(response, [("ads", 70), (None, 155)], backend=backend, ordered=False)


async def test_a_relationship_onto_a_composite_keyed_on_a_members_field_is_refused(backend: Backend,
                                                                                    tmp_path: Path) -> None:
    orders = plain_definitions()["orders"]
    orders["relationships"] = [*orders["relationships"], {"to": "customer", "from_columns": ["payer_id"],
                                                          "to_columns": ["plan"], "cardinality": "many_to_one"}]
    dataset = SlayerDataset.model_validate(orders)
    async with shop_engine(backend, tmp_path, composites=[customer_def()]) as engine:
        with pytest.raises(Exception, match=r"\bplan\b"):  # noqa: B017 — the key error, however it is wrapped
            await engine.save_dataset(dataset)
        stored = await engine.storage.get_dataset("orders", data_source=SHOP_DS)
    assert stored is not None
    assert all(r.to != "customer" for r in stored.relationships)


async def test_a_relationship_declared_on_a_composite(backend: Backend, tmp_path: Path) -> None:
    keyed = edited(customer_def(), relationships=[{"to": "regions", "from_columns": ["id"], "to_columns": ["id"],
                                                   "cardinality": "many_to_one"}])
    async with shop_engine(backend, tmp_path, composites=[]) as engine:
        await engine.save_dataset(composite(keyed))
        response = await engine.execute({"population": "customer", "dimensions": ["customer.regions.name"],
                                         "metrics": ["count(customer.*)"]})
    assert_rows(response, [("North", 1), ("South", 1), (None, 3)], backend=backend, ordered=False)


async def test_a_composite_as_a_shared_relationships_target(backend: Backend, tmp_path: Path) -> None:
    sales = edited(sales_def())
    sales["composite"]["shared"] = [{"name": "date", "time": True}, {"name": "customer", "to": "customer"}]
    async with shop_engine(backend, tmp_path, composites=[customer_def(), sales]) as engine:
        response = await engine.execute({"population": "sales", "dimensions": ["sales.customer.channel"],
                                         "metrics": ["sum(sales.orders.amount)"]})
    assert_rows(response, [("ads", 70), (None, 155), ("seo", None)], backend=backend, ordered=False)


@MODULE_LOOP
async def test_a_composite_as_a_joined_relation_operand(shop: SlayerQueryEngine, backend: str) -> None:
    population = joined("orders", "o", join("left", "customer", "c", on="o.customer_id = c.id"))
    response = await shop.execute({"population": population, "dimensions": ["c.plan"], "metrics": ["count(o.*)"]})
    assert_rows(response, [("pro", 2), ("free", 1), (None, 1)], backend=backend, ordered=False)


# --------------------------------------------------------------------------- #
# A read through a composite is an ordinary query
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_a_dry_run_returns_sql_reading_every_member(shop: SlayerQueryEngine) -> None:
    response = await shop.execute(CUSTOMER_UNION, dry_run=True)
    sql = response.sql or ""
    for table in ("profiles", "acquisition", "delivery"):
        assert _names_table(sql, table), sql


async def test_a_saved_query_through_a_composite_reads_the_edited_metric(backend: Backend, tmp_path: Path) -> None:
    saved = SlayerDataset(name="sales_revenue", data_source=SHOP_DS,
                          source_queries=[SlayerQuery.model_validate({"population": "sales",
                                                                      "metrics": ["sales.orders.revenue"]})])
    async with shop_engine(backend, tmp_path) as engine:
        await engine.storage.save_dataset(saved)
        assert_rows(await engine.execute("sales_revenue"), [(225,)], backend=backend)
        orders = plain_definitions()["orders"]
        orders["metrics"] = [{"name": "revenue", "expression": "sum(amount) * 2"}]
        await engine.storage.save_dataset(SlayerDataset.model_validate(orders))
        assert_rows(await engine.execute("sales_revenue"), [(450,)], backend=backend)


async def test_same_named_composites_of_two_datasources_read_apart(tmp_path: Path) -> None:
    storage = YAMLStorage(base_dir=str(tmp_path))
    for ds in ("east", "west"):
        for dataset in plain_datasets(data_source=ds):
            await storage.save_dataset(dataset, _validate=False)
        await storage.save_dataset(composite({**customer_def(data_source=ds), "description": ds}), _validate=False)
    loaded, _ = await CompositeReadView(storage).load_datasets()
    assert sorted((d.data_source, d.description) for d in loaded if d.name == "customer") == [
        ("east", "east"), ("west", "west")]


async def test_a_composite_keeps_the_type_of_a_time_of_day_field(tmp_path: Path) -> None:
    visits = Table(name="visits", columns=(("customer_id", "INT"), ("seen_at", "TIMESTAMP")),
                   rows=((1, datetime.datetime(2026, 1, 1, 9, 30)), (2, datetime.datetime(2026, 1, 2, 17, 5))))
    plain = [*plain_datasets(), SlayerDataset.model_validate({
        "name": "visits", "data_source": SHOP_DS, "source": "visits", "primary_key": ["customer_id"],
        "fields": [{"name": "customer_id", "datatype": "Integer"},
                   {"name": "at", "datatype": "Time", "expression": "CAST(seen_at AS TIME)"}]})]
    seen = {"name": "seen", "data_source": SHOP_DS, "composite": {
        "base": {"dataset": "visits", "flatten": True}, "members": [{"dataset": "profiles", "on": {"customer_id": "id"}}]}}
    async with shop_engine("duckdb", tmp_path, composites=[seen], datasets=plain, tables=[visits]) as engine:
        query = {"population": "seen", "dimensions": ["seen.at"], "filters": ["seen.at IS NOT NULL"]}
        response = await engine.execute(query)
        sql = (await engine.execute(query, dry_run=True)).sql or ""
    assert sorted(r["seen.at"] for r in response.data) == [datetime.time(9, 30), datetime.time(17, 5)]
    assert "VARCHAR" not in sql.upper(), sql


# --------------------------------------------------------------------------- #
# A composite as a member of another
# --------------------------------------------------------------------------- #
def _people(binding: str = "id") -> dict[str, Any]:
    """A key composite over ``profiles`` (complete) and the composite ``customer``, bound by ``binding``."""
    return {"name": "people", "data_source": SHOP_DS,
            "composite": {"key": ["id"], "members": [
                {"dataset": "profiles", "on": {"id": "id"}, "complete": True},
                {"dataset": "customer", "on": {"id": binding}}]}}


async def test_a_composite_member_holds_only_the_rows_reached(backend: Backend, tmp_path: Path) -> None:
    async with shop_engine(backend, tmp_path, composites=[customer_def(), _people()]) as engine:
        response = await engine.execute({"metrics": ["count(people.customer.*)", "count(customer.*)"]})
    assert_rows(response, [(3, 5)], backend=backend)


@pytest.mark.parametrize("binding", ["id", "id + 0"])
async def test_a_field_of_a_composite_member(backend: Backend, tmp_path: Path, binding: str) -> None:
    async with shop_engine(backend, tmp_path, composites=[customer_def(), _people(binding)]) as engine:
        response = await engine.execute({"dimensions": ["people.customer.channel"], "metrics": ["count(people.*)"]})
    _assert_projected(response, [("ads", 1), ("seo", 1), (None, 1)], width=2, backend=backend)


def _keyed(*members: dict[str, Any], name: str = "people") -> dict[str, Any]:
    """A key composite on ``id`` over ``profiles`` (complete) and ``members``."""
    return {"name": name, "data_source": SHOP_DS, "composite": {"key": ["id"], "members": [
        {"dataset": "profiles", "on": {"id": "id"}, "complete": True}, *members]}}


async def test_a_composite_member_reads_its_own_filters_and_metrics(backend: Backend, tmp_path: Path) -> None:
    pro = edited(customer_def(), filters=["customer.plan = 'pro'"],
                 metrics=[{"name": "n_pro", "expression": "count(customer.*)"}])
    async with shop_engine(backend, tmp_path, composites=[pro, _people()]) as engine:
        response = await engine.execute({"metrics": ["count(people.customer.*)", "people.customer.n_pro"]})
    assert_rows(response, [(2, 2)], backend=backend)


async def test_a_composite_member_two_levels_deep(backend: Backend, tmp_path: Path) -> None:
    top = _keyed({"dataset": "people", "on": {"id": "id"}}, name="top")
    member(top, "profiles")["on"] = {"id": "id"}
    async with shop_engine(backend, tmp_path, composites=[customer_def(), _people(), top]) as engine:
        response = await engine.execute({"metrics": ["count(top.people.*)"]})
    assert_rows(response, [(3,)], backend=backend)


async def test_a_query_backed_member_with_a_computed_binding(backend: Backend, tmp_path: Path) -> None:
    async with shop_engine(backend, tmp_path, composites=[]) as engine:
        await engine.create_dataset_from_query({"population": "acquisition", "dimensions": [
            "acquisition.customer_id", "acquisition.channel"]}, name="acq_q")
        await engine.storage.save_dataset(composite(_keyed({"dataset": "acq_q", "on": {"id": "customer_id + 0"}})))
        response = await engine.execute({"population": "people", "dimensions": ["people.acq_q.channel"],
                                         "metrics": ["count(people.*)"]})
    _assert_projected(response, [("ads", 1), ("seo", 1), (None, 1)], width=2, backend=backend)


async def test_a_complete_member_bound_to_a_derived_field(backend: Backend, tmp_path: Path) -> None:
    profiles = plain_definitions()["profiles"]
    profiles["fields"] = [*profiles["fields"], {"name": "pid", "datatype": "Integer", "expression": "id + 0"}]
    definition = _keyed({"dataset": "acquisition", "on": {"id": "customer_id"}})
    member(definition, "profiles")["on"] = {"id": "pid"}
    async with shop_engine(backend, tmp_path, composites=[definition],
                           datasets=plain_datasets(profiles=profiles)) as engine:
        response = await engine.execute({"population": "people", "metrics": ["count(people.profiles.*)"]})
    assert_rows(response, [(3,)], backend=backend)


@pytest.mark.xfail(strict=True, reason="DEV-2830: the inferred population's key predicate names a derived key as a column")
async def test_a_computed_binding_read_with_the_population_inferred(backend: Backend, tmp_path: Path) -> None:
    definition = _keyed({"dataset": "acquisition", "on": {"id": "customer_id + 0"}})
    async with shop_engine(backend, tmp_path, composites=[definition]) as engine:
        response = await engine.execute({"dimensions": ["people.acquisition.channel"]})
    _assert_projected(response, [("ads",), ("seo",), (None,)], width=1, backend=backend)


async def test_a_filter_on_an_own_field_of_a_shared_composite(backend: Backend, tmp_path: Path) -> None:
    sales = edited(sales_def(), fields=[{"name": "d", "expression": "date"}], filters=["d >= '2025-02-01'"])
    async with shop_engine(backend, tmp_path, composites=[sales]) as engine:
        response = await engine.execute({"population": "sales", "metrics": ["count(sales.*)"]})
    assert_rows(response, [(6,)], backend=backend)


def _desk(*, customers: str = "left") -> dict[str, Any]:
    return {"name": "desk", "data_source": SHOP_DS, "composite": {"base": "orders", "members": [
        {"dataset": "customers", "on": {"customer_id": "id"}, "type": customers},
        {"dataset": "regions", "from": "customers", "on": {"region_id": "id"}}]}}


def _orders_edge(**settings: Any) -> list[SlayerDataset]:
    orders = plain_definitions()["orders"]
    orders["relationships"][0].update(settings)
    return plain_datasets(orders=orders)


async def test_a_base_member_ignores_a_stored_edge_s_condition(backend: Backend, tmp_path: Path) -> None:
    async with shop_engine(backend, tmp_path, composites=[_desk(customers="inner")],
                           datasets=_orders_edge(condition="customers.tier = 'gold'")) as engine:
        response = await engine.execute({"population": "desk", "metrics": ["count(desk.*)"]})
    assert_rows(response, [(3,)], backend=backend)


@pytest.mark.xfail(strict=True, reason="DEV-2835: an extension edge takes the parallel stored edge's join type")
async def test_a_left_member_ignores_a_stored_edge_s_inner_join(backend: Backend, tmp_path: Path) -> None:
    async with shop_engine(backend, tmp_path, composites=[_desk()], datasets=_orders_edge(join_type="inner")) as engine:
        response = await engine.execute({"population": "desk", "metrics": ["count(desk.*)"]})
    assert_rows(response, [(4,)], backend=backend)


_DOUBLED = [{"name": "doubled", "expression": "SUM({value}) * 2"}]


def _flat_desk(**changes: Any) -> dict[str, Any]:
    return {"name": "desk", "data_source": SHOP_DS, "aggregations": _DOUBLED, **changes,
            "composite": {"base": {"dataset": "orders", "flatten": True},
                          "members": [{"dataset": "customers", "on": {"customer_id": "id"}}]}}


async def test_a_composite_s_custom_aggregation_applies_to_its_columns(backend: Backend, tmp_path: Path) -> None:
    desk = _flat_desk(metrics=[{"name": "dbl", "expression": "doubled(amount)"}])
    async with shop_engine(backend, tmp_path, composites=[desk]) as engine:
        response = await engine.execute({"population": "desk", "metrics": ["desk.dbl", "doubled(desk.amount)"]})
    assert_rows(response, [(450, 450)], backend=backend)


async def test_a_custom_aggregation_of_an_own_field_reading_a_member(backend: Backend, tmp_path: Path) -> None:
    desk = _flat_desk(fields=[{"name": "amt", "expression": "orders.amount"}])
    async with shop_engine(backend, tmp_path, composites=[desk]) as engine:
        response = await engine.execute({"population": "desk", "metrics": ["doubled(desk.amt)"]})
    assert_rows(response, [(450,)], backend=backend)


async def test_copy_names_of_two_composites_never_collide(backend: Backend, tmp_path: Path) -> None:
    first = {"name": "a__b", "data_source": SHOP_DS, "composite": {"key": ["id"], "members": [
        {"dataset": "profiles", "alias": "c", "on": {"id": "id"}}]}}
    second = {"name": "a", "data_source": SHOP_DS, "composite": {"key": ["id"], "members": [
        {"dataset": "acquisition", "alias": "b__c", "on": {"id": "customer_id"}}]}}
    async with shop_engine(backend, tmp_path, composites=[first, second]) as engine:
        plans = await engine.execute({"population": "a__b", "dimensions": ["a__b.c.plan"]})
        channels = await engine.execute({"population": "a", "dimensions": ["a.b__c.channel"]})
    _assert_projected(plans, [("pro",), ("free",)], width=1, backend=backend)
    _assert_projected(channels, [("ads",), ("seo",)], width=1, backend=backend)


_TAGGED = SlayerDataset.model_validate({
    "name": "tagged", "data_source": SHOP_DS, "primary_key": ["id"],
    "source": "SELECT 1 AS id, ['a', 'b'] AS tags, 7 AS n UNION ALL SELECT 2, ['c'], 8",
    "fields": [{"name": "id", "datatype": "Integer"}, {"name": "tags", "datatype": "Array", "element_type": "String"},
               {"name": "n", "datatype": "Integer"}]})


async def test_a_base_composite_flattens_a_list_field(tmp_path: Path) -> None:
    desk = {"name": "tag_desk", "data_source": SHOP_DS,
            "composite": {"base": {"dataset": "tagged", "flatten": True}, "members": []}}
    async with shop_engine("duckdb", tmp_path, composites=[desk], datasets=[*plain_datasets(), _TAGGED]) as engine:
        response = await engine.execute({"population": "tag_desk", "dimensions": ["tag_desk.n"],
                                         "metrics": ["count(tag_desk.*)"]})
        reading = await CompositeReadView(engine.storage).get_dataset("tag_desk", data_source=SHOP_DS)
    _assert_projected(response, [(7, 1), (8, 1)], width=2, backend="duckdb")
    assert reading is not None
    tags = reading.get_field("tags")
    assert tags is not None
    assert tags.element_type is not None
    assert tags.element_type.value == "String", tags


# --------------------------------------------------------------------------- #
# A composite's reading takes no declared name
# --------------------------------------------------------------------------- #
_INTERNAL_LIKE = ("_slayer_reached", "_slayer_row_0", "__slayer_reached")


async def test_a_flattened_field_named_like_an_internal_column(backend: Backend, tmp_path: Path) -> None:
    stage = {"population": "orders", "dimensions": [{"field": "orders.customer_id", "alias": "customer_id"}],
             "metrics": [{"metric": "sum(orders.amount)", "alias": name} for name in _INTERNAL_LIKE]}
    async with shop_engine(backend, tmp_path, composites=[]) as engine:
        response = await _read_grouped_base(engine, stage, {"dimensions": [
            "grouped.customer_id", *(f"grouped.{name}" for name in _INTERNAL_LIKE)]}, flatten=True)
    assert_rows(response, [(1, 150, 150, 150), (2, 70, 70, 70), (None, 5, 5, 5)], backend=backend, ordered=False)


async def test_a_dataset_named_like_a_members_private_reading(backend: Backend, tmp_path: Path) -> None:
    async with shop_engine(backend, tmp_path, composites=[order_desk_def()],
                           datasets=[*plain_datasets(), SlayerDataset.model_validate(copy_namesake())]) as engine:
        namesake = await engine.execute({"metrics": [f"count({COPY_NAMESAKE}.*)"]})
        by_tier = await engine.execute(DESK_BY_TIER)
    assert_rows(namesake, [(3,)], backend=backend)
    assert_rows(by_tier, [("gold", 150), ("silver", 70)], backend=backend, ordered=False)


async def test_a_shared_list_value_unbound_by_a_member(tmp_path: Path) -> None:
    stack = {"name": "tag_stack", "data_source": SHOP_DS, "composite": {"shared": [{"name": "tags"}], "members": [
        {"dataset": "tagged", "on": {"tags": "tags"}}, {"dataset": "orders", "on": {}}]}}
    async with shop_engine("duckdb", tmp_path, composites=[stack], datasets=[*plain_datasets(), _TAGGED]) as engine:
        response = await engine.execute({"population": "tag_stack", "metrics": ["count(tag_stack.*)"]})
    assert_rows(response, [(6,)], backend="duckdb")


# --------------------------------------------------------------------------- #
# A composite's own fields are fields of the dataset it is read as
# --------------------------------------------------------------------------- #
_DOUBLED_FIELD = {"name": "doubled", "expression": "orders.amount * 2"}
_TIER_FIELD = {"name": "tier", "expression": "customers.tier"}
#: The filter scenarios' read: the composite's rows, its base's amount, its joined member's rows.
_DESK_COUNTS = {"metrics": ["count(order_desk.*)", "sum(order_desk.orders.amount)", "count(order_desk.customers.*)"]}


def _orders_to_keyed_desk() -> dict[str, Any]:
    """``orders`` with a relationship to the composite ``order_desk`` on ``id``."""
    orders = plain_definitions()["orders"]
    orders["relationships"] = [*orders["relationships"], {"to": "order_desk", "from_columns": ["id"],
                                                          "to_columns": ["id"], "cardinality": "many_to_one"}]
    return orders


def _deprecated_inputs(response: SlayerResponse) -> list[tuple[str, str, str]]:
    """``(old, new, removal)`` of each deprecated-input warning of the response."""
    return [(w.old, w.new, w.removal) for w in response.warnings or [] if isinstance(w, DeprecatedInputWarning)]


async def test_a_relationship_onto_a_base_composites_own_key(backend: Backend, tmp_path: Path) -> None:
    desk = edited(order_desk_def(), fields=[{"name": "id", "expression": "orders.id"}], primary_key=["id"])
    async with shop_engine(backend, tmp_path, composites=[desk],
                           datasets=plain_datasets(orders=_orders_to_keyed_desk())) as engine:
        response = await engine.execute({"population": "orders", "dimensions": ["order_desk.customers.tier"],
                                         "metrics": ["sum(orders.amount)"]})
    assert_rows(response, [("gold", 150), ("silver", 70), (None, 5)], backend=backend, ordered=False)
    # a database folding unquoted names finds the rows' column only by its exact spelling
    assert re.search(r'ON orders\.id = order_desk\."\w+"', response.sql or "")


async def test_an_own_field_in_the_composites_filter(backend: Backend, tmp_path: Path) -> None:
    by_field = edited(order_desk_def(), fields=[_DOUBLED_FIELD], filters=["doubled > 160"])
    by_member = edited(order_desk_def(), filters=["orders.amount > 80"])
    for at, definition in (("field", by_field), ("member", by_member)):
        async with shop_engine(backend, tmp_path / at, composites=[definition]) as engine:
            assert_rows(await engine.execute(_DESK_COUNTS), [(1, 100, 1)], backend=backend)


async def test_an_own_field_over_a_joined_member_in_the_filter(backend: Backend, tmp_path: Path) -> None:
    definition = edited(order_desk_def(), fields=[_TIER_FIELD], filters=["tier = 'silver'"])
    async with shop_engine(backend, tmp_path, composites=[definition]) as engine:
        assert_rows(await engine.execute(_DESK_COUNTS), [(1, 70, 1)], backend=backend)


async def test_an_own_field_in_an_own_metric(backend: Backend, tmp_path: Path) -> None:
    definition = edited(order_desk_def(), fields=[_DOUBLED_FIELD],
                        metrics=[{"name": "doubled_total", "expression": "sum(doubled)"}])
    async with shop_engine(backend, tmp_path, composites=[definition]) as engine:
        response = await engine.execute({"population": "order_desk", "metrics": ["order_desk.doubled_total"]})
    assert response.columns == ["order_desk.doubled_total"]
    assert_rows(response, [(440,)], backend=backend)


async def test_an_own_field_over_another_own_field(backend: Backend, tmp_path: Path) -> None:
    definition = edited(customer_def())
    definition["fields"].append({"name": "plan_tag", "expression": "plan || '!'"})
    async with shop_engine(backend, tmp_path, composites=[definition]) as engine:
        response = await engine.execute({"population": "customer", "dimensions": ["customer.id", "customer.plan_tag"],
                                         "order": asc("customer.id")})
    assert_rows(response, [(1, "pro!"), (2, "free!"), (3, "pro!"), (4, None), (5, None)], backend=backend)


async def test_an_inner_composites_own_field(backend: Backend, tmp_path: Path) -> None:
    account = {"name": "account", "data_source": SHOP_DS, "fields": [{"name": "p", "expression": "customer.plan"}],
               "composite": {"key": ["id"], "members": [{"dataset": "customer", "on": {"id": "id"}}]}}
    async with shop_engine(backend, tmp_path, composites=[customer_def(), account]) as engine:
        outer = await engine.execute({"population": "account", "dimensions": ["account.id", "account.p"],
                                      "order": asc("account.id")})
        inner = await engine.execute({"population": "customer", "dimensions": ["customer.id", "customer.plan"],
                                      "order": asc("customer.id")})
    want = [(1, "pro"), (2, "free"), (3, "pro"), (4, None), (5, None)]
    assert_rows(inner, want, backend=backend)
    assert_rows(outer, want, backend=backend)


async def test_an_own_field_and_its_member_read_together(backend: Backend, tmp_path: Path) -> None:
    definition = edited(order_desk_def(), fields=[_TIER_FIELD])
    async with shop_engine(backend, tmp_path, composites=[definition]) as engine:
        response = await engine.execute({"population": "order_desk", "dimensions": ["order_desk.tier"],
                                         "metrics": ["count(order_desk.customers.*)"]})
    assert_rows(response, [("gold", 1), ("silver", 1)], backend=backend, ordered=False)


@pytest.mark.parametrize("changes", [
    {"filters": ["customer.tier = 'gold'"]},
    {"fields": [{"name": "tier", "expression": "customer.tier"}], "filters": ["tier = 'gold'"]},
], ids=["path", "own-field"])
async def test_a_shared_composites_filter_reads_through_a_shared_relationship(
    backend: Backend, tmp_path: Path, changes: dict[str, Any],
) -> None:
    """Counts what the query-level filter ``sales.customer.tier = 'gold'`` counts."""
    async with shop_engine(backend, tmp_path, composites=[edited(sales_def(), **changes)]) as engine:
        response = await engine.execute({"population": "sales", "metrics": ["count(sales.*)"]})
    assert_rows(response, [(4,)], backend=backend)


#: ``spelling → (query, result keys)``, read with ``orders`` related to ``customer`` on ``customer_id``.
_SPELLINGS: dict[str, tuple[dict[str, Any], list[str]]] = {
    "qualified": ({"population": "customer", "dimensions": ["customer.plan"]}, ["customer.plan"]),
    "aliased": ({"population": "customer", "dimensions": [{"field": "customer.plan", "alias": "p"}]}, ["p"]),
    "order-only": ({"population": "customer", "dimensions": ["customer.id"], "order": asc("customer.plan")},
                   ["customer.id"]),
    "joined-relation": ({"population": joined("orders", "o", join("left", "customer", "c", on="o.customer_id = c.id")),
                         "dimensions": ["c.plan"]}, ["c.plan"]),
    "relationship": ({"population": "orders", "dimensions": ["customer.plan"]}, ["customer.plan"]),
}


@pytest.mark.parametrize("spelling", sorted(_SPELLINGS))
async def test_each_spelling_keeps_its_result_key(backend: Backend, tmp_path: Path, spelling: str) -> None:
    query, keys = _SPELLINGS[spelling]
    async with shop_engine(backend, tmp_path, composites=[customer_def()],
                           datasets=plain_datasets(orders=_orders_to_customer())) as engine:
        response = await engine.execute(query)
    assert response.columns == keys
    assert _deprecated_inputs(response) == []


@MODULE_LOOP
async def test_a_bare_own_field_is_keyed_and_warned_as_a_bare_key_part(shop: SlayerQueryEngine, backend: str) -> None:
    key_part = await shop.execute({"population": "customer", "dimensions": ["id"]})
    assert key_part.columns == ["customer.id"]
    assert _deprecated_inputs(key_part) == [("id", "customer.id", "3.0")]
    own = await shop.execute({"population": "customer", "dimensions": ["plan"]})
    assert own.columns == ["customer.plan"]
    assert _deprecated_inputs(own) == [("plan", "customer.plan", "3.0")]
    assert_rows(own, [("free",), ("pro",), (None,)], backend=backend, ordered=False)


async def test_an_own_field_of_the_reading_carries_what_the_composite_resolves(backend: Backend,
                                                                              tmp_path: Path) -> None:
    definition = edited(customer_def(), fields=[
        {"name": "plan", "expression": "profiles.plan", "label": "Plan", "description": "The plan.", "hidden": True},
        {"name": "rate", "expression": "profiles.id", "format": {"type": "percent", "precision": 1}}])
    resolved = resolve(composite(definition), peers={d.name: d for d in plain_datasets()})
    assert not resolved.problems
    async with shop_engine(backend, tmp_path, composites=[definition]) as engine:
        reading = await CompositeReadView(engine.storage).get_dataset("customer", data_source=SHOP_DS)
    assert reading is not None
    for name in ("plan", "rate"):
        want = next(f for f in resolved.fields if f.name == name)
        got = reading.get_field(name)
        assert got is not None, [f.name for f in reading.fields]
        assert (got.datatype, got.label, got.description, got.format, got.hidden) == (
            want.datatype, want.label, want.description, want.format, want.hidden), name
    plan = reading.get_field("plan")
    assert plan is not None
    assert (plan.datatype.value if plan.datatype else None, plan.label, plan.description, plan.hidden) == (
        "String", "Plan", "The plan.", True)
    rate = reading.get_field("rate")
    assert rate is not None
    assert rate.format is not None
    assert (rate.format.type.value, rate.format.precision) == ("percent", 1)
