"""Spec: queries/composite-datasets › Composites run on every Tier-1 database (the server engines): every scenario of
the key, shared, base, filter and own-field requirements.

Every server engine of ``tests._ossie_gate.SERVER``; ``$SLAYER_GATE_ENGINES`` selects some and
requires them. SQLite and DuckDB run the same scenarios in ``tests/test_composite_datasets.py``, whose rows these
mirror. The shop's tables are seeded beside the gate's, prefixed so their names do not collide; each variant a
scenario needs is a composite or dataset of its own name, so one engine serves the module.
"""

from __future__ import annotations

import copy
import datetime
from collections.abc import AsyncGenerator, Generator, Sequence
from typing import Any

import pytest
import pytest_asyncio
from pytest_postgresql import factories
from sqlglot import exp

from slayer.core.models import SlayerDataset
from slayer.core.warnings import DeprecatedInputWarning
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from tests._composite_shop import (
    ACQUISITION, SHOP_DS, TABLES, Backend, asc, customer_def, edited, member, month, order_desk_def,
    plain_definitions, sales_def, shop_engine,
)
from tests._dev2501_fixtures import join, joined
from tests._ossie_gate import logical_problem, multiset_problem
from tests._ossie_gate_fixtures import Placement, Table, seed_statements
from tests._slayer_sql_fixtures import assert_rows, result_rows
from tests.integration._ossie_gate_servers import ServerProvider, server_provider, server_runs

pytestmark = pytest.mark.integration
MODULE_LOOP = pytest.mark.asyncio(loop_scope="module")

postgresql_proc = factories.postgresql_proc(port=None)

PREFIX = "shop_"
#: ``shop_engine`` reads its backend only when it builds its own provider.
UNUSED_BACKEND: Backend = "sqlite"
JAN, FEB, MAR, APR, MAY = (datetime.date(2025, m, 1) for m in (1, 2, 3, 4, 5))

#: ``acquisition`` with a NULL key, for the NULL-key scenario.
ACQUISITION_MAIL = Table(name="acquisition_mail", columns=ACQUISITION.columns, rows=(*ACQUISITION.rows, (None, "mail")))
SEEDED: tuple[Table, ...] = (*TABLES, ACQUISITION_MAIL)


class _SeedPlacement(Placement):
    """SQL Server reserves ``plan``: its seed quotes every name."""

    def ident(self, name: str) -> str:
        return exp.to_identifier(name, quoted=True).sql(dialect="tsql") if self.engine == "tsql" else super().ident(name)


def _placed(table: Table) -> Table:
    return table.model_copy(update={"name": f"{PREFIX}{table.name}"})


def _definitions() -> dict[str, dict[str, Any]]:
    """The shop's plain datasets, plus ``acquisition_mail`` and ``orders_pro`` (``orders`` related to
    ``pro_customer``)."""
    out = plain_definitions()
    out["acquisition_mail"] = {**copy.deepcopy(out["acquisition"]), "name": "acquisition_mail",
                               "source": "acquisition_mail"}
    orders_pro = copy.deepcopy(out["orders"])
    orders_pro["name"] = "orders_pro"
    orders_pro["relationships"] = [*orders_pro["relationships"], {
        "to": "pro_customer", "from_columns": ["customer_id"], "to_columns": ["id"], "cardinality": "many_to_one"}]
    out["orders_pro"] = orders_pro
    return out


def placed_datasets(placement: Placement) -> list[SlayerDataset]:
    """The plain datasets, each ``source`` naming its prefixed table on ``placement``."""
    tables = {t.name: _placed(t) for t in SEEDED}
    return [SlayerDataset.model_validate({**d, "source": placement.ref(tables[d["source"]])})
            for d in _definitions().values()]


def _own_field_datasets(placement: Placement) -> list[SlayerDataset]:
    """The shop's plain datasets placed, plus ``orders`` related to a composite: ``orders_customer`` (``customer``)
    and ``orders_keyed`` (``field_desk``, on its own key)."""
    out = plain_definitions()
    for name, target, column in (("orders_customer", "customer", "customer_id"), ("orders_keyed", "field_desk", "id")):
        related = copy.deepcopy(out["orders"])
        related["name"] = name
        related["relationships"] = [*related["relationships"], {
            "to": target, "from_columns": [column], "to_columns": ["id"], "cardinality": "many_to_one"}]
        out[name] = related
    tables = {t.name: _placed(t) for t in TABLES}
    return [SlayerDataset.model_validate({**d, "source": placement.ref(tables[d["source"]])}) for d in out.values()]


def _customer_variant(name: str) -> dict[str, Any]:
    return edited(customer_def(), name=name)


_DOUBLED = {"name": "doubled", "expression": "orders.amount * 2"}
_TIER = {"name": "tier", "expression": "customers.tier"}


def _own_field_composites() -> list[dict[str, Any]]:
    """``customer`` and the variants the own-field scenarios read; ``field_desk`` is unfiltered and keyed on its own
    ``id``."""
    tagged = _customer_variant("tagged_customer")
    tagged["fields"].append({"name": "plan_tag", "expression": "plan || '!'"})
    return [
        customer_def(),
        edited(order_desk_def(), name="field_desk", primary_key=["id"],
               fields=[{"name": "id", "expression": "orders.id"}, _DOUBLED, _TIER],
               metrics=[{"name": "doubled_total", "expression": "sum(doubled)"}]),
        edited(order_desk_def(), name="doubled_desk", fields=[_DOUBLED], filters=["doubled > 160"]),
        edited(order_desk_def(), name="silver_desk", fields=[_TIER], filters=["tier = 'silver'"]),
        tagged,
        {"name": "account", "data_source": SHOP_DS, "fields": [{"name": "p", "expression": "customer.plan"}],
         "composite": {"key": ["id"], "members": [{"dataset": "customer", "on": {"id": "id"}}]}},
    ]


def composites() -> list[dict[str, Any]]:
    """The shop's three composites and every variant a scenario reads, each under a name of its own."""
    complete = _customer_variant("customer_complete")
    member(complete, "profiles")["complete"] = True
    null_key = _customer_variant("customer_mail")
    member(null_key, "acquisition").update(dataset="acquisition_mail", alias="acquisition")
    to_many = _customer_variant("customer_orders")
    to_many["composite"]["members"].append({"dataset": "orders", "on": {"id": "customer_id"}})
    left_desk = edited(order_desk_def(), name="left_desk")
    member(left_desk, "customers")["type"] = "left"
    return [
        customer_def(), sales_def(), order_desk_def(), complete, null_key, to_many, left_desk,
        {"name": "return_days", "data_source": SHOP_DS,
         "composite": {"shared": [{"name": "date", "time": True}], "members": [
             {"dataset": "returns", "alias": "returned", "on": {"date": "return_date"}},
             {"dataset": "returns", "alias": "processed", "on": {"date": "processed_at"}}]}},
        edited(sales_def(), name="sales_net",
               metrics=[{"name": "net", "expression": "AGG(orders.revenue) - AGG(returns.return_amount)"}]),
        {"name": "payments", "data_source": SHOP_DS,
         "composite": {"base": "orders", "members": [
             {"dataset": "customers", "alias": "buyer", "on": {"customer_id": "id"}},
             {"dataset": "customers", "alias": "payer", "on": {"payer_id": "id"}}]}},
        edited(order_desk_def(), name="big_desk", filters=["orders.amount > 80"]),
        edited(sales_def(), name="late_sales", filters=["date >= '2025-02-01'"]),
        edited(customer_def(), name="pro_customer", filters=["plan = 'pro'"]),
    ]


@pytest.fixture(scope="module", params=server_runs(), ids=lambda run: run.id)
def provider(request: pytest.FixtureRequest) -> Generator[ServerProvider]:
    with server_provider(request.param, request) as seeded:
        placement = _SeedPlacement.model_validate(seeded.placement.model_dump())
        seeded.run(seed_statements(placement, [_placed(t) for t in SEEDED]))
        yield seeded


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def shop(provider: ServerProvider,
               tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[SlayerQueryEngine]:
    async with shop_engine(UNUSED_BACKEND, tmp_path_factory.mktemp("composite_shop"), provider=provider,
                           datasets=placed_datasets(provider.placement), composites=composites()) as engine:
        yield engine


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def own_shop(provider: ServerProvider,
                   tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[SlayerQueryEngine]:
    """An engine of its own over the own-field composites: a read costs with the composites its engine stores."""
    async with shop_engine(UNUSED_BACKEND, tmp_path_factory.mktemp("own_field_shop"), provider=provider,
                           datasets=_own_field_datasets(provider.placement),
                           composites=_own_field_composites()) as engine:
        yield engine


def _rows(response: SlayerResponse, want: Sequence[Sequence[Any]], *, provider: ServerProvider,
          ordered: bool = True) -> None:
    assert_rows(response, want, backend=provider.engine, ordered=ordered)


def _assert_projected(response: SlayerResponse, want: list[tuple[Any, ...]], *, width: int, engine: str) -> None:
    """The response's first ``width`` columns are ``want`` as a multiset."""
    problem = multiset_problem([row[:width] for row in result_rows(response)], want, engine=engine)
    assert problem is None, f"{problem}\n{response.sql}"


# --------------------------------------------------------------------------- #
# A key composite's rows are its members' keys
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_a_key_composite_holds_the_union_of_its_members_keys(shop: SlayerQueryEngine,
                                                                   provider: ServerProvider) -> None:
    response = await shop.execute({"population": "customer",
                                   "dimensions": ["customer.id", "customer.plan", "customer.channel", "customer.zone"],
                                   "order": asc("customer.id")})
    _rows(response, [(1, "pro", None, "north"), (2, "free", "ads", None), (3, "pro", "seo", None),
                     (4, None, "ads", None), (5, None, None, "south")], provider=provider)


@MODULE_LOOP
async def test_count_star_counts_a_key_composites_rows(shop: SlayerQueryEngine, provider: ServerProvider) -> None:
    _rows(await shop.execute({"metrics": ["count(customer.*)"]}), [(5,)], provider=provider)


@MODULE_LOOP
async def test_a_complete_member_alone_gives_the_keys(shop: SlayerQueryEngine, provider: ServerProvider) -> None:
    ids = await shop.execute({"population": "customer_complete", "dimensions": ["customer_complete.id"],
                              "order": asc("customer_complete.id")})
    _rows(ids, [(1,), (2,), (3,)], provider=provider)
    _rows(await shop.execute({"metrics": ["count(customer_complete.*)"]}), [(3,)], provider=provider)


@MODULE_LOOP
async def test_a_key_with_a_null_part_is_no_row(shop: SlayerQueryEngine, provider: ServerProvider) -> None:
    _rows(await shop.execute({"metrics": ["count(customer_mail.*)"]}), [(5,)], provider=provider)


@MODULE_LOOP
async def test_a_to_many_member_counts_its_own_rows_once(shop: SlayerQueryEngine, provider: ServerProvider) -> None:
    response = await shop.execute({"population": "customer_orders", "dimensions": ["customer_orders.id"],
                                   "metrics": ["sum(customer_orders.orders.amount)"],
                                   "order": asc("customer_orders.id")})
    _rows(response, [(1, 150), (2, 70), (3, None), (4, None), (5, None)], provider=provider)


# --------------------------------------------------------------------------- #
# A shared composite's rows are its members' rows stacked
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_every_member_stacks_on_one_date(shop: SlayerQueryEngine, provider: ServerProvider) -> None:
    response = await shop.execute({
        "population": "sales", "time_dimensions": [month("sales.date")],
        "metrics": ["sum(sales.orders.amount)", "sum(sales.returns.amount)", "count(sales.events.*)"],
        "order": asc("sales.date")})
    _rows(response, [(JAN, 100, None, 1), (FEB, 120, 30, 0), (MAR, 5, None, 0), (APR, None, 10, 0),
                     (MAY, None, None, 1)], provider=provider)


@MODULE_LOOP
async def test_count_star_counts_every_members_rows(shop: SlayerQueryEngine, provider: ServerProvider) -> None:
    _rows(await shop.execute({"metrics": ["count(sales.*)"]}), [(8,)], provider=provider)


@MODULE_LOOP
async def test_the_metrics_choose_the_rows_when_no_population_is_named(shop: SlayerQueryEngine,
                                                                       provider: ServerProvider) -> None:
    orders_only = await shop.execute({"time_dimensions": [month("sales.date")],
                                      "metrics": ["sum(sales.orders.amount)"], "order": asc("sales.date")})
    _rows(orders_only, [(JAN, 100), (FEB, 120), (MAR, 5)], provider=provider)
    with_returns = await shop.execute({"time_dimensions": [month("sales.date")],
                                       "metrics": ["sum(sales.orders.amount)", "sum(sales.returns.amount)"],
                                       "order": asc("sales.date")})
    _rows(with_returns, [(JAN, 100, None), (FEB, 120, 30), (MAR, 5, None), (APR, None, 10)], provider=provider)


@MODULE_LOOP
async def test_a_member_that_binds_no_customer_falls_in_the_null_row(shop: SlayerQueryEngine,
                                                                     provider: ServerProvider) -> None:
    response = await shop.execute({"population": "sales", "dimensions": ["sales.customer.tier"],
                                   "metrics": ["sum(sales.orders.amount)", "count(sales.events.*)"]})
    _rows(response, [("gold", 150, 0), ("silver", 70, 0), (None, 5, 2)], provider=provider, ordered=False)


@MODULE_LOOP
async def test_one_dataset_under_two_aliases_stacks_twice(shop: SlayerQueryEngine, provider: ServerProvider) -> None:
    response = await shop.execute({
        "population": "return_days", "time_dimensions": [month("return_days.date")],
        "metrics": ["sum(return_days.returned.amount)", "sum(return_days.processed.amount)"],
        "order": asc("return_days.date")})
    _rows(response, [(JAN, 30, None), (FEB, None, 30), (APR, 10, 10)], provider=provider)


@MODULE_LOOP
async def test_a_metric_across_members(shop: SlayerQueryEngine, provider: ServerProvider) -> None:
    response = await shop.execute({"population": "sales_net", "time_dimensions": [month("sales_net.date")],
                                   "metrics": ["sales_net.net"], "order": asc("sales_net.date")})
    february = [row for row in result_rows(response) if logical_problem(row[0], FEB, engine=provider.engine) is None]
    assert len(february) == 1, response.sql
    assert logical_problem(february[0][1], 90, engine=provider.engine) is None, february


# --------------------------------------------------------------------------- #
# A base composite's rows are its base's rows
# --------------------------------------------------------------------------- #
def _by_tier(desk: str) -> dict[str, Any]:
    return {"population": desk, "dimensions": [f"{desk}.customers.tier"], "metrics": [f"sum({desk}.orders.amount)"]}


@MODULE_LOOP
async def test_an_inner_member_restricts_the_base_rows(shop: SlayerQueryEngine, provider: ServerProvider) -> None:
    _rows(await shop.execute(_by_tier("order_desk")), [("gold", 150), ("silver", 70)], provider=provider,
          ordered=False)
    _rows(await shop.execute({"metrics": ["count(order_desk.*)"]}), [(3,)], provider=provider)


@MODULE_LOOP
async def test_a_left_member_never_restricts_the_base_rows(shop: SlayerQueryEngine, provider: ServerProvider) -> None:
    _rows(await shop.execute(_by_tier("left_desk")), [("gold", 150), ("silver", 70), (None, 5)], provider=provider,
          ordered=False)
    _rows(await shop.execute({"metrics": ["count(left_desk.*)"]}), [(4,)], provider=provider)


@MODULE_LOOP
async def test_a_second_hop(shop: SlayerQueryEngine, provider: ServerProvider) -> None:
    response = await shop.execute({"population": "order_desk", "dimensions": ["order_desk.regions.name"],
                                   "metrics": ["sum(order_desk.orders.amount)"]})
    _rows(response, [("North", 150), ("South", 70)], provider=provider, ordered=False)


@MODULE_LOOP
async def test_one_dataset_under_two_aliases_joins_twice(shop: SlayerQueryEngine, provider: ServerProvider) -> None:
    by_payer = await shop.execute({"population": "payments", "dimensions": ["payments.payer.name"],
                                   "metrics": ["sum(payments.orders.amount)"]})
    by_buyer = await shop.execute({"population": "payments", "dimensions": ["payments.buyer.name"],
                                   "metrics": ["sum(payments.orders.amount)"]})
    _rows(by_payer, [("Ann", 50), ("Bob", 170), ("Cy", 5)], provider=provider, ordered=False)
    _rows(by_buyer, [("Ann", 150), ("Bob", 70), (None, 5)], provider=provider, ordered=False)


@MODULE_LOOP
async def test_adding_a_measure_changes_no_row(shop: SlayerQueryEngine, provider: ServerProvider) -> None:
    query = _by_tier("order_desk")
    response = await shop.execute({**query, "metrics": [*query["metrics"], "count(order_desk.regions.*)"]})
    _assert_projected(response, [("gold", 150), ("silver", 70)], width=2, engine=provider.engine)


# --------------------------------------------------------------------------- #
# A composite's filters decide its rows
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_a_filter_on_the_base_decides_every_members_rows(shop: SlayerQueryEngine, provider: ServerProvider) -> None:
    response = await shop.execute({"metrics": ["count(big_desk.*)", "sum(big_desk.orders.amount)",
                                               "count(big_desk.customers.*)"]})
    _rows(response, [(1, 100, 1)], provider=provider)


@MODULE_LOOP
async def test_a_filter_on_a_shared_relationship(shop: SlayerQueryEngine, provider: ServerProvider) -> None:
    _rows(await shop.execute({"metrics": ["count(late_sales.*)"]}), [(6,)], provider=provider)


@MODULE_LOOP
async def test_a_filtered_composite_as_a_relationship_target_finds_no_row_it_filters(
        shop: SlayerQueryEngine, provider: ServerProvider) -> None:
    response = await shop.execute({"population": "orders_pro", "dimensions": ["pro_customer.plan"],
                                   "metrics": ["sum(orders_pro.amount)"]})
    _rows(response, [("pro", 150), (None, 75)], provider=provider, ordered=False)


# --------------------------------------------------------------------------- #
# A composite's own fields are fields of the dataset it is read as
# --------------------------------------------------------------------------- #
def _counts(desk: str) -> dict[str, Any]:
    return {"metrics": [f"count({desk}.*)", f"sum({desk}.orders.amount)", f"count({desk}.customers.*)"]}


def _deprecated_inputs(response: SlayerResponse) -> list[tuple[str, str, str]]:
    """``(old, new, removal)`` of each deprecated-input warning of the response."""
    return [(w.old, w.new, w.removal) for w in response.warnings or [] if isinstance(w, DeprecatedInputWarning)]


@MODULE_LOOP
async def test_a_relationship_onto_a_base_composites_own_key(own_shop: SlayerQueryEngine, provider: ServerProvider) -> None:
    response = await own_shop.execute({"population": "orders_keyed", "dimensions": ["field_desk.customers.tier"],
                                   "metrics": ["sum(orders_keyed.amount)"]})
    _rows(response, [("gold", 150), ("silver", 70), (None, 5)], provider=provider, ordered=False)


@MODULE_LOOP
async def test_an_own_field_in_the_composites_filter(own_shop: SlayerQueryEngine, shop: SlayerQueryEngine,
                                                     provider: ServerProvider) -> None:
    _rows(await own_shop.execute(_counts("doubled_desk")), [(1, 100, 1)], provider=provider)
    _rows(await shop.execute(_counts("big_desk")), [(1, 100, 1)], provider=provider)


@MODULE_LOOP
async def test_an_own_field_over_a_joined_member_in_the_filter(own_shop: SlayerQueryEngine,
                                                               provider: ServerProvider) -> None:
    _rows(await own_shop.execute(_counts("silver_desk")), [(1, 70, 1)], provider=provider)


@MODULE_LOOP
async def test_an_own_field_in_an_own_metric(own_shop: SlayerQueryEngine, provider: ServerProvider) -> None:
    response = await own_shop.execute({"population": "field_desk", "metrics": ["field_desk.doubled_total"]})
    _rows(response, [(440,)], provider=provider)


@MODULE_LOOP
async def test_an_own_field_over_another_own_field(own_shop: SlayerQueryEngine, provider: ServerProvider) -> None:
    response = await own_shop.execute({"population": "tagged_customer",
                                   "dimensions": ["tagged_customer.id", "tagged_customer.plan_tag"],
                                   "order": asc("tagged_customer.id")})
    _rows(response, [(1, "pro!"), (2, "free!"), (3, "pro!"), (4, None), (5, None)], provider=provider)


@MODULE_LOOP
async def test_an_inner_composites_own_field(own_shop: SlayerQueryEngine, provider: ServerProvider) -> None:
    outer = await own_shop.execute({"population": "account", "dimensions": ["account.id", "account.p"],
                                "order": asc("account.id")})
    inner = await own_shop.execute({"population": "customer", "dimensions": ["customer.id", "customer.plan"],
                                "order": asc("customer.id")})
    want = [(1, "pro"), (2, "free"), (3, "pro"), (4, None), (5, None)]
    _rows(inner, want, provider=provider)
    _rows(outer, want, provider=provider)


@MODULE_LOOP
async def test_an_own_field_and_its_member_read_together(own_shop: SlayerQueryEngine, provider: ServerProvider) -> None:
    response = await own_shop.execute({"population": "field_desk", "dimensions": ["field_desk.tier"],
                                   "metrics": ["count(field_desk.customers.*)"]})
    _rows(response, [("gold", 1), ("silver", 1)], provider=provider, ordered=False)


#: ``spelling → (query, result keys)``.
_SPELLINGS: dict[str, tuple[dict[str, Any], list[str]]] = {
    "qualified": ({"population": "customer", "dimensions": ["customer.plan"]}, ["customer.plan"]),
    "aliased": ({"population": "customer", "dimensions": [{"field": "customer.plan", "alias": "p"}]}, ["p"]),
    "order-only": ({"population": "customer", "dimensions": ["customer.id"], "order": asc("customer.plan")},
                   ["customer.id"]),
    "joined-relation": ({"population": joined("orders", "o", join("left", "customer", "c", on="o.customer_id = c.id")),
                         "dimensions": ["c.plan"]}, ["c.plan"]),
    "relationship": ({"population": "orders_customer", "dimensions": ["customer.plan"]}, ["customer.plan"]),
}


@MODULE_LOOP
@pytest.mark.parametrize("spelling", sorted(_SPELLINGS))
async def test_each_spelling_keeps_its_result_key(own_shop: SlayerQueryEngine, spelling: str) -> None:
    query, keys = _SPELLINGS[spelling]
    response = await own_shop.execute(query)
    assert response.columns == keys
    assert _deprecated_inputs(response) == []


@MODULE_LOOP
async def test_a_bare_own_field_is_keyed_and_warned_as_a_bare_key_part(own_shop: SlayerQueryEngine,
                                                                       provider: ServerProvider) -> None:
    key_part = await own_shop.execute({"population": "customer", "dimensions": ["id"]})
    assert key_part.columns == ["customer.id"]
    assert _deprecated_inputs(key_part) == [("id", "customer.id", "3.0")]
    own = await own_shop.execute({"population": "customer", "dimensions": ["plan"]})
    assert own.columns == ["customer.plan"]
    assert _deprecated_inputs(own) == [("plan", "customer.plan", "3.0")]
    _rows(own, [("free",), ("pro",), (None,)], provider=provider, ordered=False)
