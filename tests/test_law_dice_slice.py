"""LAW dice–slice (semantics.arc42.md §3 law 5): filtering the
population to ``d = v`` yields the same aggregate value as slicing the ``v``
cell of the same query grouped by ``d``. Holds by default and under ``to_many_handling:
"associate"`` for every reachable dimension; explicit ``"broadcast"`` does not
satisfy it (its warning hint is the disclosure).

Spec: openspec …/specs/queries/semantics — "Dice–slice correspondence under
associate". Generated over a metric × dimension × value family on SQLite +
DuckDB; the two runs are compared to each other, so no hand oracle is needed.
"""

from __future__ import annotations

import pytest

from tests._dev1841_fixtures import (
    assoc_q,
    make_exec_engine,
    q,
    rows_by,
)
from tests._dev2618_fixtures import BACKENDS, plans_query, subscription_engine
from slayer.core.query import QueryMetric

#: metric root spans local field, star-count, deep hop, and percentile family.
METRICS = {
    "spend": "sum(customers.spend)",
    "count": "count(customers.*)",
    "pop": "sum(customers.regions.pop)",
    "median": "median(customers.spend)",
}
#: reachable dimensions and their (host-local) values.
DIMENSIONS = {"status": ["ok", "new"], "channel": ["app", "web"]}

FAMILY = [
    pytest.param(m, d, v, id=f"{m}-{d}-{v}")
    for m in METRICS
    for d, values in DIMENSIONS.items()
    for v in values
]


@pytest.fixture(params=["sqlite", "duckdb"])
async def exec_backend(request):
    async for engine in make_exec_engine(request):
        yield request.param, engine


@pytest.mark.parametrize("measure_key,dim,value", FAMILY)
async def test_filtered_value_equals_sliced_cell(exec_backend, measure_key, dim, value):
    _, engine = exec_backend
    measure = QueryMetric(metric=METRICS[measure_key], alias="m")

    filtered = await engine.execute(
        assoc_q(metrics=[measure], filters=[f"orders.{dim} = '{value}'"]))
    sliced = await engine.execute(
        assoc_q(dimensions=[f"orders.{dim}"], metrics=[measure]))

    filtered_value = float(filtered.data[0]["m"])
    sliced_cell = rows_by(sliced, f"orders.{dim}")[(value,)]["m"]
    assert filtered_value == pytest.approx(float(sliced_cell)), (
        f"LAW dice–slice violated for {measure_key} on {dim}={value!r}: "
        f"filtered {filtered_value} != sliced {sliced_cell}")


@pytest.mark.parametrize("measure_key,dim,value", FAMILY)
async def test_holds_by_default(exec_backend, measure_key, dim, value):
    _, engine = exec_backend
    measure = QueryMetric(metric=METRICS[measure_key], alias="m")

    filtered = await engine.execute(q(metrics=[measure], filters=[f"orders.{dim} = '{value}'"]))
    sliced = await engine.execute(q(dimensions=[f"orders.{dim}"], metrics=[measure]))

    sliced_cell = rows_by(sliced, f"orders.{dim}")[(value,)]["m"]
    assert float(filtered.data[0]["m"]) == pytest.approx(float(sliced_cell))


@pytest.mark.parametrize("backend", BACKENDS)
@pytest.mark.parametrize("plans", ["statuses.subscriptions.plans", "subscriptions.plans"])
@pytest.mark.parametrize("product", ["core", "addon"])
@pytest.mark.parametrize("mode", [{}, {"to_many_handling": "error"}], ids=["default", "error"])
async def test_holds_across_a_shared_prefix_that_fans_backwards(backend: str, plans: str, product: str,
                                                                mode: dict[str, str]) -> None:
    """The metric's home lies three hops out, past the dimension's dataset; one core plan has no status row."""
    dim = f"{plans}.product"
    async with subscription_engine(backend) as engine:
        filtered = await engine.execute(plans_query(plans, filters=[f"{dim} = '{product}'"], **mode))
        sliced = await engine.execute(plans_query(plans, dimensions=[dim], **mode))
    cell = next(r for r in sliced.data if r[dim] == product)
    for metric in ("cancelled", "value"):
        assert float(filtered.data[0][metric]) == pytest.approx(float(cell[metric])), metric
