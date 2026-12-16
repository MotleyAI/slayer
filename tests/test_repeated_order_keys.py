"""Spec: queries/result-order › A repeated order key orders once."""

from __future__ import annotations

from collections.abc import AsyncIterator
from typing import Any

import pytest

from slayer.engine.query_engine import SlayerQueryEngine
from tests._engine_helpers import seeded_exec_engine
from tests.test_default_result_order import _SEEDS, _datasets, _outer_order, _sql

COUNT = "count(orders.*)"
#: A field selected bare and under an alias, with no declared order.
BARE_AND_ALIASED: dict[str, Any] = {"population": "orders", "metrics": [COUNT],
                                    "dimensions": ["customers.name", {"field": "customers.name", "alias": "who"}]}
BARE: dict[str, Any] = {"population": "orders", "metrics": [COUNT], "dimensions": ["customers.name"]}
STATUS: dict[str, Any] = {"population": "orders", "metrics": [COUNT], "dimensions": ["orders.status"]}
EMITTED = ["tsql", "duckdb", "sqlite", "postgres", "mysql", "clickhouse", "trino", "snowflake", "bigquery"]


def _keys(sql: str, *, dialect: str) -> list[str]:
    order = _outer_order(sql, dialect=dialect)
    assert order is not None, sql
    return [key.this.sql(dialect=dialect) for key in order.expressions]


def _ordered(status_first: dict[str, Any], *repeats: dict[str, Any]) -> dict[str, Any]:
    return {**STATUS, "order": [status_first, *repeats]}


@pytest.fixture(params=["sqlite", "duckdb"])
async def engine(request: pytest.FixtureRequest) -> AsyncIterator[SlayerQueryEngine]:
    async with seeded_exec_engine(dialect=request.param, seed=_SEEDS[request.param], datasets=_datasets()) as (eng, _):
        yield eng


@pytest.mark.parametrize("dialect", EMITTED)
async def test_a_field_selected_bare_and_aliased_is_ordered_once(dialect: str) -> None:
    """Spec scenario: A field selected bare and aliased answers on SQL Server (no column ordered twice)."""
    keys = _keys(await _sql(BARE_AND_ALIASED, dialect=dialect), dialect=dialect)
    assert len(keys) == len(set(keys)), keys
    assert keys == _keys(await _sql(BARE, dialect=dialect), dialect=dialect)


async def test_a_field_selected_bare_and_aliased_returns_rows_ordered_by_it(engine: SlayerQueryEngine) -> None:
    response = await engine.execute(BARE_AND_ALIASED)
    names = [row["customers.name"] for row in response.data]
    assert names == sorted(names)
    assert [row["who"] for row in response.data] == names
    assert names == [row["customers.name"] for row in (await engine.execute(BARE)).data]


@pytest.mark.parametrize("repeat", [
    pytest.param({"field": "orders.status", "direction": "desc"}, id="other-direction"),
    pytest.param({"field": "orders.status", "direction": "asc"}, id="same-direction"),
    pytest.param({"field": "orders.status", "direction": "desc", "nulls": "first"}, id="other-nulls"),
])
@pytest.mark.parametrize("dialect", ["tsql", "duckdb", "postgres"])
async def test_a_repeated_key_is_not_ordered_again(dialect: str, repeat: dict[str, Any]) -> None:
    """Spec scenario: A repeated key with another direction orders as the first entry alone."""
    first = {"field": "orders.status", "direction": "asc"}
    assert await _sql(_ordered(first, repeat), dialect=dialect) == await _sql(_ordered(first), dialect=dialect)


async def test_a_repeated_key_with_another_direction_orders_by_the_first(engine: SlayerQueryEngine) -> None:
    first = {"field": "orders.status", "direction": "asc", "nulls": "last"}
    repeated = await engine.execute(_ordered(first, {"field": "orders.status", "direction": "desc"}))
    alone = await engine.execute(_ordered(first))
    assert [row["orders.status"] for row in repeated.data] == [row["orders.status"] for row in alone.data]


@pytest.mark.parametrize("dialect", ["tsql", "duckdb"])
async def test_distinct_expressions_are_both_ordered(dialect: str) -> None:
    """Spec scenario: Distinct expressions are both ordered."""
    query = _ordered({"field": "orders.status"}, {"field": "lower(orders.status)"})
    assert len(set(_keys(await _sql(query, dialect=dialect), dialect=dialect))) == 2
