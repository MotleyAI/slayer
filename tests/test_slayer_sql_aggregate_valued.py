"""Spec: lang/conformance › The default conformance accepts every native expression — whether an expression is
aggregate-valued is what the native query finds for it."""

from __future__ import annotations

from collections.abc import AsyncGenerator
from typing import Any

import pytest
import pytest_asyncio

from slayer.engine.query_engine import SlayerQueryEngine, SlayerResponse
from tests._aggregate_valued_fixtures import (
    LIBRARY_NAMED, MAX_AMOUNT, PLAIN_ROUNDED, RANK_OF_REGION, aggregate_valued_engine,
)
from tests._ossie_gate import IN_PROCESS
from tests._rank_direction_fixtures import NULL_FIRST_KEY_RANK, TIE_RANK_ASC_CITY
from tests._slayer_sql_fixtures import MODULE_LOOP, Backend, assert_rows, converted, result_rows, run
from tests._slayer_sql_shop import shop_engine


@pytest.fixture(scope="module", params=IN_PROCESS, name="backend")
def _backend(request: pytest.FixtureRequest) -> str:
    return request.param


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def store(backend: Backend, tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[SlayerQueryEngine]:
    async with aggregate_valued_engine(backend, tmp_path_factory.mktemp(f"agg_{backend}")) as engine:
        yield engine


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def shop(backend: Backend, tmp_path_factory: pytest.TempPathFactory) -> AsyncGenerator[SlayerQueryEngine]:
    async with shop_engine(tmp_path_factory.mktemp(f"agg_shop_{backend}"), backend=backend) as engine:
        yield engine


async def _as_the_native_query(engine: SlayerQueryEngine, text: str, native: dict[str, Any], *,
                               backend: str) -> SlayerResponse:
    """``text``'s response, its rows being the rows of ``native``."""
    expected = result_rows(await engine.execute(native))
    assert expected
    response = await run(engine, text)
    assert_rows(response, expected, backend=backend, ordered=False)
    return response


# --------------------------------------------------------------------------- #
# An aggregation named like a library function
# --------------------------------------------------------------------------- #
@MODULE_LOOP
@pytest.mark.parametrize("name", LIBRARY_NAMED)
async def test_an_aggregation_named_like_a_library_function(store: SlayerQueryEngine, backend: str,
                                                            name: str) -> None:
    text = f"SELECT {name}(fn.amount) AS m FROM fn"
    native = {"population": "fn", "metrics": [{"metric": f"{name}(fn.amount)", "alias": "m"}]}
    response = await _as_the_native_query(store, text, native, backend=backend)
    assert_rows(response, [(MAX_AMOUNT,)], backend=backend)


@MODULE_LOOP
@pytest.mark.parametrize("name", LIBRARY_NAMED)
async def test_its_converted_metric_keeps_the_written_name(store: SlayerQueryEngine, name: str) -> None:
    *_, final = await converted(store, f"SELECT {name}(fn.amount) AS m FROM fn")
    assert not final.get("dimensions")
    [metric] = final["metrics"]
    assert f"{name}(" in str(metric["metric"]).lower()


@MODULE_LOOP
async def test_another_dataset_keeps_the_library_function(store: SlayerQueryEngine, backend: str) -> None:
    response = await run(store, "SELECT round(amount) AS r FROM plain")
    assert_rows(response, PLAIN_ROUNDED, backend=backend, ordered=False)


# --------------------------------------------------------------------------- #
# A metric that is a window over an aggregate
# --------------------------------------------------------------------------- #
@MODULE_LOOP
@pytest.mark.parametrize("spelling", ["AGG(orders.revenue_rank)", "orders.revenue_rank", "revenue_rank"])
async def test_a_metric_that_is_a_window_over_an_aggregate(store: SlayerQueryEngine, backend: str,
                                                           spelling: str) -> None:
    native = {"population": "orders", "dimensions": [{"field": "orders.region", "alias": "d"}],
              "metrics": [{"metric": "orders.revenue_rank", "alias": "m"}]}
    response = await _as_the_native_query(
        store, f"SELECT orders.region AS d, {spelling} AS m FROM orders GROUP BY 1", native, backend=backend)
    assert {region: int(rank) for region, rank in result_rows(response)} == RANK_OF_REGION


# --------------------------------------------------------------------------- #
# A name FROM does not capture
# --------------------------------------------------------------------------- #
@MODULE_LOOP
@pytest.mark.parametrize("name", ["revenue_per_customer", "customers.customer_count"])
async def test_an_uncaptured_metric_groups_the_statement(shop: SlayerQueryEngine, backend: str, name: str) -> None:
    native = {"population": "orders", "dimensions": ["orders.status"], "metrics": [name]}
    response = await _as_the_native_query(shop, f"SELECT status, {name} FROM orders", native, backend=backend)
    assert sorted(row[0] for row in result_rows(response)) == ["open", "paid", "void"]


@MODULE_LOOP
async def test_an_uncaptured_field_lists_rows(shop: SlayerQueryEngine, backend: str) -> None:
    response = await run(shop, "SELECT status, customers.region FROM orders")
    assert_rows(response, [("paid", "EU"), ("paid", "EU"), ("void", "EU"), ("paid", "EU"), ("open", "US"),
                           ("paid", "US"), ("open", "APAC"), ("paid", None)], backend=backend, ordered=False)


# --------------------------------------------------------------------------- #
# Sort keys of a rank
# --------------------------------------------------------------------------- #
SORT_KEYS = {
    "fields": ("rank(order_by=[asc(sales.city), asc(sales.region)])", NULL_FIRST_KEY_RANK),
    "an aggregate": ("rank(order_by=[desc(sum(sales.amount)), asc(sales.city)], partition_by=sales.region)",
                     TIE_RANK_ASC_CITY),
}


@MODULE_LOOP
@pytest.mark.parametrize("case", sorted(SORT_KEYS))
async def test_sort_keys_of_a_rank(store: SlayerQueryEngine, backend: str, case: str) -> None:
    metric, ranks = SORT_KEYS[case]
    native = {"population": "sales", "dimensions": ["sales.region", "sales.city"],
              "metrics": [{"metric": metric, "alias": "r"}]}
    response = await _as_the_native_query(
        store, f"SELECT sales.region, sales.city, {metric} AS r FROM sales GROUP BY 1, 2", native, backend=backend)
    got = {(region, city): None if rank is None else int(rank) for region, city, rank in result_rows(response)}
    assert got == ranks
