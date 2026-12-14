"""An inferred stage's row plan does not depend on the host it was typed under (DEV-2524 design decisions 8, 14)."""

from __future__ import annotations

from typing import Any

import pytest

from slayer.core.errors import UnknownReferenceError
from slayer.engine.compile import row_supply

from tests._dev1737_fixtures import seed_backend
from tests._dev2015_fixtures import m, spine_engine, spine_query
from tests._dev2212_fixtures import BACKENDS, run, seed_engine
from tests._engine_helpers import seeded_exec_engine
import tests.test_dev2212_home_routing as home_routing

AB = ("coalesce(sum(returns.amount, partition_by=[customers.region]), 0) + "
      "coalesce(count(orders.order_id, partition_by=[customers.segment]), 0)")

#: case → (query, seed): each typed under its dimension anchor (else the first dataset it names) and planned from
#: the host its rows pick.
CASES: dict[str, tuple[dict[str, Any], str]] = {
    # typed under customers, planned from orders, which reaches customers
    "reachability": ({"dimensions": ["customers.region"], "metrics": ["orders.total_revenue"]}, "appendix_b"),
    # typed under regions, planned from orders, from which managers is reached two ways
    "ambiguous_detour": ({"dimensions": ["regions.name"], "metrics": ["orders.total_revenue"]}, "home_routing"),
    # a filter read from regions is ambiguous (orders is reached two ways), read from orders is not
    "host_dependent_filter": ({"dimensions": ["regions.name"], "metrics": ["orders.total_revenue"],
                               "filter": ["orders.amount > 60"]}, "home_routing"),
    # typed under the product's first component; tickets reaches customers only across the product
    "product_hop": ({"dimensions": ["customers.region", "tickets.priority"], "metrics": ["tickets.ticket_count"]},
                    "appendix_b"),
    "several_homes": ({"dimensions": ["customers.region"], "metrics": ["orders.total_revenue",
                                                                       "returns.total_returns"]}, "appendix_b"),
    "extended_operand": ({"dimensions": ["customers.region", "customers.segment"],
                          "metrics": [{"metric": f"sum({AB})", "alias": "v"}]}, "appendix_b"),
    "unit": ({"metrics": ["tickets.ticket_count", "orders.total_revenue"]}, "appendix_b"),
}


@pytest.fixture
def plans(monkeypatch: pytest.MonkeyPatch) -> list[Any]:
    """Every row plan computed while the test runs; ``row_plan`` is called through its module."""
    seen: list[Any] = []
    real = row_supply.row_plan

    def spy(*args: Any, **kwargs: Any) -> Any:
        out = real(*args, **kwargs)
        seen.append(out)
        return out

    monkeypatch.setattr(row_supply, "row_plan", spy)
    return seen


async def _execute(backend: str, query: dict[str, Any], seed: str) -> None:
    if seed == "home_routing":
        async with seeded_exec_engine(dialect=backend, seed=lambda p: seed_backend(backend, p, home_routing.TABLES),
                                      datasets=home_routing.DATASETS) as (eng, _):
            await run(eng, **query)
        return
    async with seed_engine(backend) as eng:
        await run(eng, **query)


def _assert_one_plan(plans: list[Any]) -> None:
    assert len(plans) >= 2, f"expected the typing plan and the final plan, got {len(plans)}"
    assert all(p == plans[0] for p in plans[1:]), plans


@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.parametrize("case", list(CASES))
async def test_the_row_plan_is_the_same_under_the_provisional_and_the_final_host(
        plans: list[Any], backend: str, case: str) -> None:
    query, seed = CASES[case]
    await _execute(backend, query, seed)
    _assert_one_plan(plans)


@pytest.mark.parametrize("backend", BACKENDS)
async def test_a_spine_row_plan_is_the_same_under_the_provisional_and_the_final_host(
        plans: list[Any], backend: str) -> None:
    async with spine_engine(backend) as eng:
        await eng.execute(spine_query(metrics=[m("sum(orders.amount)", "o"), m("sum(returns.amount)", "r")],
                                      dimensions=["customers.region"]))
    _assert_one_plan(plans)


async def test_a_typing_bind_failure_propagates() -> None:
    async with seed_engine("duckdb") as eng:
        with pytest.raises(UnknownReferenceError, match="no_such_field"):
            await run(eng, dimensions=["customers.region"], metrics=["sum(orders.no_such_field)"])


#: (metric, dimensions) → each branch as (its cells' dataset, its anchor, the datasets of its restrictions).
SHAPES: dict[str, tuple[str, list[str], list[tuple[str, tuple[str, ...], tuple[str, ...]]]]] = {
    # 1.1: no constituent at the union grain — the anchor's cells agreeing with each constituent, united
    "union_of_extended_cells": (f"sum({AB})", ["customers.region", "customers.segment"], [
        ("customers", ("customers",), ("orders",)), ("customers", ("customers",), ("returns",))]),
    # 1.2: each constituent at the union grain supplies its home's cells
    "full_grain_homes": ("sum(coalesce(sum(returns.amount), 0) + count(orders.order_id))", ["customers.region"], [
        ("orders", (), ()), ("returns", (), ())]),
    # 1.7: a finer operand read on a coarser grain keeps its finer restriction inside its branch
    "finer_restriction": ("sum(coalesce(sum(returns.amount, partition_by=[customers.customer_id]), 0) + "
                          "coalesce(count(visits.visit_id, partition_by=[customers.region]), 0))",
                          ["customers.segment"], [
                              ("customers", ("customers",), ("returns",)), ("customers", ("customers",), ("visits",))]),
}


@pytest.mark.parametrize("shape", list(SHAPES))
async def test_the_supply_rule_over_bound_keys(monkeypatch: pytest.MonkeyPatch, shape: str) -> None:
    metric, dims, expected = SHAPES[shape]
    seen: list[Any] = []
    real = row_supply.stage_branches

    def spy(*args: Any, **kwargs: Any) -> Any:
        out = real(*args, **kwargs)
        seen.append(out)
        return out

    monkeypatch.setattr(row_supply, "stage_branches", spy)
    async with seed_engine("duckdb") as eng:
        await run(eng, dimensions=dims, metrics=[{"metric": metric, "alias": "v"}])
    got = sorted((b.cells.home, b.cells.anchor, tuple(r.cells.home for r in b.restrict)) for b in seen[-1])
    assert got == sorted(expected)
