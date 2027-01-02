"""Spec: queries/attribution-modes › An association counts every row of its home — a home's rows are told apart by its
row identity, a NULL part of it being a value, never by a NULL test."""

from __future__ import annotations

import contextlib
from collections.abc import AsyncGenerator
from typing import Any

import pytest

from slayer.core.errors import AmbiguousRelationshipPathError
from slayer.core.models import SlayerDataset
from slayer.core.query import SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from tests import _conditioned_fixtures as cf
from tests._dev2120_fixtures import contractors_dataset, contractors_engine
from tests._dev2137_fixtures import ASSIGNMENTS_DDL, ASSIGNMENTS_INSERT, assignments_dataset, num
from tests._dev2501_fixtures import join, joined

GRAIN = ["customer_id", "tier", "valid_from", "valid_to"]
NAME = "orders.customer.name"
#: Per customer: the count, the star-count and the max tier of its ``tier_history`` rows.
PER_CUSTOMER = {"Ann": (2, 2, "silver"), "Bob": (1, 1, "bronze"), "Cy": (0, 0, None)}
COUNTS = {"Ann": (2, 2), "Bob": (1, 1), "Cy": (0, 0)}


def _qb(name: str, *fields: str) -> SlayerDataset:
    return SlayerDataset(name=name, data_source=cf.DS, source_queries=[
        cf.q(population="tier_history", dimensions=[f"tier_history.{f}" for f in fields])])


def _on_customer(to: str, name: str, source_key: str = "customer_id") -> Any:
    return cf.rel(to, pairs=[(source_key, "customer_id")], name=name)


def _datasets(*, forwards: bool, **replace: SlayerDataset) -> list[SlayerDataset]:
    """The seed plus ``tier_qb``, ``end_qb`` and ``tier_pk``, reached from ``orders`` (and from ``customers``:
    ``forwards``)."""
    orders = cf.orders_dataset()
    orders = orders.model_copy(update={"relationships": [
        *orders.relationships, _on_customer("tier_history", "tiers"), _on_customer("tier_qb", "tiers_qb"),
        _on_customer("tier_pk", "tiers_pk"), cf.rel("end_qb", pairs=[("order_date", "valid_to")], name="ends")]})
    customers = cf.customers_dataset()
    if forwards:
        customers = customers.model_copy(update={"relationships": [
            *customers.relationships, _on_customer("tier_history", "held_tiers", "id"),
            _on_customer("tier_qb", "held_tiers_qb", "id")]})
    tier_pk = cf.dataset("tier_pk", cf.tier_history_dataset().fields, primary_key=["customer_id", "valid_to"])
    tier_pk = tier_pk.model_copy(update={"source": "tier_history"})
    base = cf.all_datasets(orders=orders, customers=customers, **replace)
    return [*base, tier_pk, _qb("tier_qb", *GRAIN), _qb("end_qb", "valid_to")]


@contextlib.asynccontextmanager
async def _engine(backend: str, *, forwards: bool = False,
                  **replace: SlayerDataset) -> AsyncGenerator[SlayerQueryEngine]:
    async with cf.engine(backend, _datasets(forwards=forwards, **replace)) as eng:
        yield eng


def _m(expression: str, alias: str) -> dict[str, str]:
    return {"metric": expression, "alias": alias}


def _cells(resp: SlayerResponse, key: str, *values: str) -> dict[Any, tuple]:
    out: dict[Any, tuple] = {}
    for row in resp.data:
        k = cf.norm(row[key])
        assert k not in out, (k, resp.data)
        out[k] = tuple(cf.norm(row[v]) for v in values)
    return out


def _per_customer(path: str) -> SlayerQuery:
    return cf.q(population="orders", dimensions=[NAME], metrics=[
        _m(f"count({path}.tier)", "n"), _m(f"count({path}.*)", "rows"), _m(f"max({path}.tier)", "top")])


async def _counts(eng: SlayerQueryEngine, query: Any, key: str) -> dict[Any, tuple]:
    return _cells(await eng.execute(query), key, "n", "rows")


def _numbers_rows(resp: SlayerResponse) -> bool:
    """The per-query row identity is in the emitted SQL."""
    return "__slayer_row_id" in cf.sql_of(resp)


@pytest.fixture(params=cf.BACKENDS)
def backend(request: pytest.FixtureRequest) -> str:
    return request.param


# --------------------------------------------------------------------------- #
# A query-backed dataset whose grain holds NULLs
# --------------------------------------------------------------------------- #
async def test_a_composite_grain_holding_nulls_reached_backwards(backend: str) -> None:
    async with _engine(backend) as eng:
        over_qb = await eng.execute(_per_customer("orders.tiers_qb"))
        over_table = await eng.execute(_per_customer("orders.tiers"))
    assert _cells(over_qb, NAME, "n", "rows", "top") == PER_CUSTOMER
    assert _cells(over_table, NAME, "n", "rows", "top") == PER_CUSTOMER


async def test_a_ranked_aggregation_over_a_grain_holding_nulls(backend: str) -> None:
    def ranked(path: str) -> Any:
        return cf.q(population="orders", dimensions=[NAME], metrics=[
            _m(f"first({path}.tier, {path}.valid_from)", "f"), _m(f"last({path}.tier, {path}.valid_to)", "l")])

    want = {"Ann": ("silver", "silver"), "Bob": ("bronze", None), "Cy": (None, None)}
    async with _engine(backend) as eng:
        over_qb = await eng.execute(ranked("orders.tiers_qb"))
        over_table = await eng.execute(ranked("orders.tiers"))
    assert _cells(over_qb, NAME, "f", "l") == want
    assert _cells(over_table, NAME, "f", "l") == want


async def test_a_single_field_grain_identifies_its_rows(backend: str) -> None:
    async with _engine(backend) as eng:
        resp = await eng.execute(cf.q(population="orders", dimensions=[NAME],
                                      metrics=[_m("count(orders.ends.*)", "rows")]))
    assert _cells(resp, NAME, "rows") == {"Ann": (1,), "Bob": (0,), "Cy": (0,)}
    assert not _numbers_rows(resp), cf.sql_of(resp)


# --------------------------------------------------------------------------- #
# A sibling stage read as a dataset
# --------------------------------------------------------------------------- #
def _stage(*fields: str) -> Any:
    return cf.q(name="s", population="tier_history", dimensions=[f"tier_history.{f}" for f in fields])


async def test_a_sibling_stage_read_as_a_dataset(backend: str) -> None:
    reader = cf.q(population="orders", dimensions=["orders.account_id"], metrics=[
        _m("count(orders.customer.s.tier)", "n"), _m("count(orders.customer.s.*)", "rows"),
        _m("max(orders.customer.s.valid_to)", "top")])
    async with _engine(backend) as eng:
        resp = await eng.execute([_stage(*GRAIN), reader])
    assert _cells(resp, "orders.account_id", "n", "rows", "top") == {
        1: (2, 2, "2025-01-01"), 2: (3, 3, "2025-01-01"), 3: (1, 1, None)}


async def test_a_sibling_stage_with_a_two_field_grain(backend: str) -> None:
    reader = cf.q(population="orders", dimensions=["orders.account_id"],
                  metrics=[_m("count(orders.customer.s.*)", "rows")])
    async with _engine(backend) as eng:
        resp = await eng.execute([_stage("customer_id", "valid_to"), reader])
    assert _cells(resp, "orders.account_id", "rows") == {1: (2,), 2: (3,), 3: (1,)}


# --------------------------------------------------------------------------- #
# Every route agrees with the table
# --------------------------------------------------------------------------- #
async def test_every_route_agrees_with_the_table(backend: str) -> None:
    routes: dict[str, dict[str, Any]] = {}
    async with _engine(backend, forwards=True) as eng:
        for dataset, edge in (("tier_qb", "tiers_qb"), ("tier_history", "tiers")):
            own = await eng.execute(cf.q(population=dataset, metrics=[
                _m(f"count({dataset}.tier)", "n"), _m("count(*)", "rows")]))
            forwards = cf.q(population="customers", dimensions=["customers.name"], metrics=[
                _m(f"count(customers.held_{edge}.tier)", "n"), _m(f"count(customers.held_{edge}.*)", "rows")])
            backwards = cf.q(population="orders", dimensions=[NAME], metrics=[
                _m(f"count(orders.{edge}.tier)", "n"), _m(f"count(orders.{edge}.*)", "rows")])
            routes[dataset] = {"own": [(cf.norm(r["n"]), cf.norm(r["rows"])) for r in own.data],
                               "forwards": await _counts(eng, forwards, "customers.name"),
                               "backwards": await _counts(eng, backwards, NAME)}
    assert routes["tier_qb"] == routes["tier_history"]
    assert routes["tier_history"] == {"own": [(3, 3)], "forwards": COUNTS, "backwards": COUNTS}


# --------------------------------------------------------------------------- #
# Aliases
# --------------------------------------------------------------------------- #
def _aliased(operand: str) -> dict[str, Any]:
    return {"population": joined("orders", "o", join("inner", operand, "t", on="o.customer_id = t.customer_id")),
            "dimensions": ["o.customer.name"], "metrics": [_m("count(t.tier)", "n"), _m("count(t.*)", "rows")]}


async def test_an_alias_whose_operand_is_the_query_backed_dataset(backend: str) -> None:
    async with _engine(backend) as eng:
        got = await _counts(eng, _aliased("tier_qb"), "o.customer.name")
    assert got == {"Ann": (2, 2), "Bob": (1, 1)}


async def test_an_alias_whose_operand_is_the_stage(backend: str) -> None:
    async with _engine(backend) as eng:
        got = _cells(await eng.execute([_stage(*GRAIN), _aliased("s")]), "o.customer.name", "n", "rows")
    assert got == {"Ann": (2, 2), "Bob": (1, 1)}


def _through(edge: str) -> dict[str, Any]:
    return {"population": joined("customers", "c", join("inner", "orders", "o", on="o.customer_id = c.id")),
            "dimensions": ["c.name"],
            "metrics": [_m(f"count(o.{edge}.tier)", "n"), _m(f"count(o.{edge}.*)", "rows")]}


async def test_a_hop_from_an_alias_into_a_query_backed_dataset(backend: str) -> None:
    async with _engine(backend) as eng:
        assert await _counts(eng, _through("tiers_qb"), "c.name") == COUNTS


@pytest.mark.xfail(strict=True, raises=AmbiguousRelationshipPathError,
                   reason="DEV-2847: the hop back into alias o cannot name one of orders' three edges to tier_history")
async def test_a_hop_from_an_alias_over_one_of_parallel_edges(backend: str) -> None:
    async with _engine(backend) as eng:
        assert await _counts(eng, _through("tiers"), "c.name") == COUNTS


# --------------------------------------------------------------------------- #
# Regression guards and keys
# --------------------------------------------------------------------------- #
async def test_a_windowed_association_over_a_grain_holding_nulls(backend: str) -> None:
    def windowed(edge: str) -> Any:
        return cf.q(population="orders", dimensions=[NAME],
                    time_dimensions=[{"field": "orders.order_date", "granularity": "year", "alias": "y"}],
                    metrics=[_m(f"count(orders.{edge}.*, window='2y')", "rows")])

    async with _engine(backend) as eng:
        over_qb = cf.rows(await eng.execute(windowed("tiers_qb")), NAME, "y", "rows")
        over_table = cf.rows(await eng.execute(windowed("tiers")), NAME, "y", "rows")
    assert over_qb == over_table
    assert over_table == [("Ann", "2024-01-01", 2), ("Ann", "2025-01-01", 2), ("Bob", "2024-01-01", 1),
                          ("Cy", "2024-01-01", 0)]


async def test_a_declared_primary_key_holding_a_null(backend: str) -> None:
    async with _engine(backend) as eng:
        resp = await eng.execute(cf.q(population="orders", dimensions=[NAME],
                                      metrics=[_m("count(orders.tiers_pk.*)", "rows")]))
    assert _cells(resp, NAME, "rows") == {"Ann": (2,), "Bob": (1,), "Cy": (0,)}


async def test_fan_out_copies_count_once_and_a_keyless_table_is_numbered(backend: str) -> None:
    keyless = cf.tier_history_dataset().model_copy(update={"primary_key": []})
    async with _engine(backend, tier_history=keyless) as eng:
        resp = await eng.execute(_per_customer("orders.tiers"))
    assert _cells(resp, NAME, "n", "rows", "top") == PER_CUSTOMER
    assert _numbers_rows(resp), cf.sql_of(resp)


# --------------------------------------------------------------------------- #
# A parent with an empty list (contractor 3, assignment 4)
# --------------------------------------------------------------------------- #
#: ``count(contractors.skills.*)`` per assignment; assignment 4's contractor has an empty list.
ELEMENTS = {1: 3.0, 2: 3.0, 3: 1.0, 4: 0.0, 5: 1.0, 6: 0.0}


async def test_a_parent_with_an_empty_list() -> None:
    """DuckDB alone: SQLite has no lists."""
    async with contractors_engine("duckdb", datasets=[contractors_dataset(), assignments_dataset()],
                                  extra=(ASSIGNMENTS_DDL, ASSIGNMENTS_INSERT)) as eng:
        resp = await eng.execute({"population": "assignments", "dimensions": ["assignments.id"],
                                  "metrics": [_m("count(contractors.skills.*)", "v")]})
    assert {int(r["assignments.id"]): num(r["v"]) for r in resp.data} == ELEMENTS
