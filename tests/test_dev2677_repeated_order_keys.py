"""Spec: queries/result-order › A value named more than once in an order sorts by its first entry.

SQL Server runs the scenarios in ``tests/integration/test_integration_sqlserver.py``.
"""

from __future__ import annotations

import contextlib
from collections.abc import AsyncGenerator
from pathlib import Path

import pytest
from pydantic import ValidationError

import slayer.engine.query_engine as query_engine_module
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.ir.planned import PlannedQuery, _iter_plans_with_producers
from tests._dev2217_fixtures import fixture_texts, sql_engine
from tests._dev2677_fixtures import (
    SALES_SQL, SHAPES, Shape, emission_engine, order_lists, order_terms, ordered_rows, run_shape, sales_dataset, sql_of,
    unread_ctes,
)
from tests.test_default_result_order import _outer_order, _sql

BY_NAME = {s.name: s for s in SHAPES}
DISTINCT_STATUS = {"population": "orders", "metrics": ["count(orders.*)"], "dimensions": ["orders.status"],
                   "order": [{"field": "orders.status"}, {"field": "lower(orders.status)"}]}


@contextlib.asynccontextmanager
async def duckdb_engine(base: Path) -> AsyncGenerator[SlayerQueryEngine]:
    retail_sql, model = fixture_texts("retail")
    async with sql_engine(base, sql=retail_sql + SALES_SQL, documents=[model], datasets=[sales_dataset()]) as engine:
        yield engine


@pytest.fixture
def planned_calls(monkeypatch: pytest.MonkeyPatch) -> list[list[PlannedQuery]]:
    """Every ``plan_stages`` result, in call order."""
    calls: list[list[PlannedQuery]] = []
    real = query_engine_module.plan_stages

    def spy(*, queries, bundle):
        out = real(queries=queries, bundle=bundle)
        calls.append(list(out))
        return out

    monkeypatch.setattr(query_engine_module, "plan_stages", spy)
    return calls


def assert_no_repeated_term(sql: str, *, dialect: str) -> None:
    assert order_terms(sql, dialect=dialect), sql
    for terms in order_lists(sql, dialect=dialect):
        assert len(set(terms)) == len(terms), sql


@pytest.mark.parametrize("shape", SHAPES, ids=lambda s: s.name)
async def test_rows_follow_each_values_first_entry(tmp_path: Path, shape: Shape) -> None:
    async with duckdb_engine(tmp_path) as engine:
        response = await run_shape(engine, shape)
        assert ordered_rows(response, shape.keys) == shape.rows
        if shape.first_only is not None:
            first = await run_shape(engine, shape, shape.first_only)
            assert ordered_rows(response, shape.keys) == ordered_rows(first, shape.keys)
    assert_no_repeated_term(sql_of(response), dialect="duckdb")


@pytest.mark.parametrize("shape", SHAPES, ids=lambda s: s.name)
async def test_tsql_order_by_repeats_no_term(tmp_path: Path, shape: Shape) -> None:
    async with emission_engine(tmp_path) as engine:
        response = await run_shape(engine, shape, dry_run=True)
    assert_no_repeated_term(sql_of(response), dialect="tsql")


@pytest.mark.parametrize("shape", SHAPES, ids=lambda s: s.name)
async def test_planned_order_names_each_slot_once(tmp_path: Path, shape: Shape,
                                                  planned_calls: list[list[PlannedQuery]]) -> None:
    async with duckdb_engine(tmp_path) as engine:
        await run_shape(engine, shape)
    for plan in _iter_plans_with_producers([p for call in planned_calls for p in call]):
        slots = [e.slot_id for e in plan.order]
        assert len(set(slots)) == len(slots)
    assert [(e.direction, e.nulls) for e in planned_calls[-1][-1].order] == shape.planned


async def test_a_planned_query_refuses_a_repeated_order_slot(tmp_path: Path,
                                                             planned_calls: list[list[PlannedQuery]]) -> None:
    async with duckdb_engine(tmp_path) as engine:
        await run_shape(engine, BY_NAME["field_and_alias"])
    plan = planned_calls[-1][-1]
    entry = plan.order[0]
    fields = {name: getattr(plan, name) for name in PlannedQuery.model_fields}
    PlannedQuery.model_validate({**fields, "order": [entry]})
    repeated = {**fields, "order": [entry, entry.model_copy(update={"direction": "desc"})]}
    with pytest.raises(ValidationError, match="order"):
        PlannedQuery.model_validate(repeated)


async def test_an_unprojected_field_ascending_and_descending_keeps_both_sorts(
        tmp_path: Path, planned_calls: list[list[PlannedQuery]]) -> None:
    shape = BY_NAME["unprojected_min_max"]
    async with duckdb_engine(tmp_path / "duckdb") as engine:
        response = await run_shape(engine, shape)
    async with emission_engine(tmp_path / "tsql") as engine:
        dry = await run_shape(engine, shape, dry_run=True)
    order = planned_calls[0][-1].order
    assert len({e.slot_id for e in order}) == 2
    for sql, dialect in ((sql_of(response), "duckdb"), (sql_of(dry), "tsql")):
        assert len(order_terms(sql, dialect=dialect)) == 2
        assert "MIN(" in sql
        assert "MAX(" in sql
        assert unread_ctes(sql, dialect=dialect) == set()


@pytest.mark.parametrize("dialect", ["tsql", "duckdb"])
async def test_distinct_expressions_are_both_ordered(dialect: str) -> None:
    order = _outer_order(await _sql(DISTINCT_STATUS, dialect=dialect), dialect=dialect)
    assert order is not None
    assert len({key.this.sql(dialect=dialect) for key in order.expressions}) == 2
