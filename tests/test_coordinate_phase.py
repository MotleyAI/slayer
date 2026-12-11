"""An aggregate read by another aggregate, or as a coordinate aligning its cells, answers from any population.

Spec: queries/semantics › An aggregate read by another aggregate answers from any population.
Data: ``tests/_cohort_fixtures.py``.
"""

from __future__ import annotations

import re
from collections.abc import AsyncGenerator

import pytest
import pytest_asyncio

from slayer.core.keys import AggregateKey, EdgeRole, FieldKey, Grain, Phase, child_edges, substitute_consumer_keys
from slayer.core.query import SlayerQuery
from slayer.engine.query_engine import SlayerQueryEngine
from slayer.ir.source_bundle import ResolvedSourceBundle
from tests._cohort_fixtures import BACKENDS, INDEX, POPULATIONS, cells, cohort_engine, cohort_query, run
from tests._dev2101_fixtures import dev2101_datasets
from tests._engine_helpers import plan_as_producer
from tests._module_engines import MODULE_LOOP, checked

COHORT_INDEX = "lineitem.revenue / first(lineitem.revenue)"
RANGED = {k: v for k, v in INDEX.items() if k[0] in ("1992", "1993")}


@pytest_asyncio.fixture(scope="module", loop_scope="module", params=BACKENDS)
async def engine(request: pytest.FixtureRequest) -> AsyncGenerator[SlayerQueryEngine]:
    async with checked(cohort_engine(request.param)) as e:
        yield e


@MODULE_LOOP
@pytest.mark.parametrize("population", POPULATIONS)
async def test_a_cohort_index_rooted_anywhere(engine: SlayerQueryEngine, population: str | None) -> None:
    resp = await run(engine, cohort_query(COHORT_INDEX, population=population, cohort_range=True))
    assert cells(resp, "first_order_year", "order_year") == RANGED


@MODULE_LOOP
@pytest.mark.parametrize("population", POPULATIONS)
async def test_the_cohort_index_without_the_date_range(engine: SlayerQueryEngine, population: str | None) -> None:
    resp = await run(engine, cohort_query(COHORT_INDEX, population=population))
    assert cells(resp, "first_order_year", "order_year") == INDEX


@MODULE_LOOP
@pytest.mark.parametrize("cohort_range", [True, False], ids=["ranged", "unranged"])
async def test_the_cohort_aggregate_has_one_producer(engine: SlayerQueryEngine, cohort_range: bool) -> None:
    query = cohort_query(COHORT_INDEX, population="orders", cohort_range=cohort_range)
    resp = await run(engine, query, dry_run=True)
    assert resp.sql is not None
    assert len(re.findall(r"\bMIN\(", resp.sql, flags=re.IGNORECASE)) == 1, resp.sql
    assert cells(await run(engine, query), "first_order_year", "order_year") == (RANGED if cohort_range else INDEX)


def test_a_slot_declared_as_dimension_and_measure_answers_both() -> None:
    """One aggregate as a producer's dimension and measure interns to one slot, which answers at both phases."""
    city_total = "sum(orders.amount, partition_by=orders.city)"
    datasets = dev2101_datasets()
    orders = next(d for d in datasets if d.name == "orders")
    plan = plan_as_producer(query=SlayerQuery.model_validate({
        "population": "orders", "dimensions": [{"field": city_total, "alias": "d"}],
        "metrics": [{"metric": city_total, "alias": "m"}]}),
        bundle=ResolvedSourceBundle(dialect="duckdb", population=orders, referenced_datasets=datasets))
    assert {a.phase for a in plan.answer_slots} == {Phase.ROW, Phase.AGGREGATE}
    assert len({a.slot_id for a in plan.answer_slots}) == 1


def test_a_source_equal_to_a_partition_key_is_still_an_input() -> None:
    """``sum(orders.id, partition_by=orders.id)``: the source is read as an input, the partition key as a coordinate."""
    order_id = FieldKey(path=(), leaf="id")
    key = AggregateKey(source=order_id, agg="sum", partition_keys=Grain.of([order_id]))
    assert [role for _child, role in child_edges(key)] == [EdgeRole.INPUT, EdgeRole.COORDINATE]


def test_a_source_equal_to_a_partition_key_is_substituted_as_an_input() -> None:
    order_id = FieldKey(path=(), leaf="id")
    as_input, as_coordinate = FieldKey(path=(), leaf="input"), FieldKey(path=(), leaf="coordinate")
    key = AggregateKey(source=order_id, agg="sum", partition_keys=Grain.of([order_id]))
    out = substitute_consumer_keys(key, {order_id: as_input}, coordinates={order_id: as_coordinate})
    assert isinstance(out, AggregateKey)
    assert (out.source, out.partition_keys) == (as_input, Grain.of([as_coordinate]))
