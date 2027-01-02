"""Spec: lang/measures › A plain aggregate over a path is refused."""

from __future__ import annotations

from collections.abc import AsyncGenerator, Awaitable, Callable
from typing import Any

import pytest
import pytest_asyncio

from slayer.core.errors import DistinctDimensionValuesError
from slayer.engine.query_engine import SlayerQueryEngine
from tests._list_fix_fixtures import assert_no_minted_name, fix_text
from tests._ossie_gate import IN_PROCESS
from tests._ossie_gate_fixtures import file_provider, gate_engine
from tests._slayer_sql_fixtures import (
    CONFORMANCES, MODULE_LOOP, OSSIE, OSSIE_L2_ERROR, Backend, assert_rows, refused, run, seal_database,
)
from tests._slayer_sql_shop import CUSTOMERS, ORDERS, SHOP_DS, SHOP_MODEL, shop_engine

PATH_SUM = "SUM(customers.id * 1)"
TO_ONE = f"SELECT {PATH_SUM} AS s FROM orders"
#: The subquery's column summed over its rows: once per order.
BY_STATUS = [("open", 7), ("paid", 7), ("void", 2)]
#: ``orders`` with one more row, whose customer no row of ``customers`` holds.
DANGLING = ORDERS.model_copy(update={"rows": (*ORDERS.rows, (9, 99, "paid", 1.0, None, ORDERS.rows[0][-1]))})
#: What no part of a statement's refusal names.
UNSPELLED = ("__slayer_", "sql_stage_", "_r1", "distinct_dimension_values")


@pytest.fixture(scope="module", params=IN_PROCESS, name="backend")
def backend_fixture(request: pytest.FixtureRequest) -> Backend:
    return request.param


@pytest_asyncio.fixture(scope="module", loop_scope="module", name="shop")
async def shop_fixture(backend: Backend, tmp_path_factory: pytest.TempPathFactory,
                       ) -> AsyncGenerator[SlayerQueryEngine]:
    async with shop_engine(tmp_path_factory.mktemp(f"shop_{backend}"), backend=backend) as engine:
        yield engine


@pytest_asyncio.fixture(scope="module", loop_scope="module", name="dangling")
async def dangling_fixture(backend: Backend, tmp_path_factory: pytest.TempPathFactory,
                           ) -> AsyncGenerator[SlayerQueryEngine]:
    base = tmp_path_factory.mktemp(f"dangling_{backend}")
    provider = file_provider(backend, base / "db", [DANGLING, CUSTOMERS])
    async with gate_engine(provider, base / "engine", data_source=SHOP_DS, documents=[SHOP_MODEL]) as engine:
        yield engine


# --------------------------------------------------------------------------- #
# A to-one path, its AGG form, and the join written out
# --------------------------------------------------------------------------- #
def _place(refusal: Exception) -> str | None:
    prefix = "  at "
    return next((line.removeprefix(prefix) for line in str(refusal).splitlines() if line.startswith(prefix)), None)


async def _path_refusal(engine: SlayerQueryEngine, text: str) -> DistinctDimensionValuesError:
    with pytest.MonkeyPatch.context() as patch:
        seal_database(patch)
        with pytest.raises(DistinctDimensionValuesError) as raised:
            await run(engine, text)
    return raised.value


@MODULE_LOOP
async def test_a_to_one_path_is_refused(shop: SlayerQueryEngine) -> None:
    refusal = await _path_refusal(shop, TO_ONE)
    assert _place(refusal) == "s", refusal
    fix = fix_text(refusal)
    assert f"AGG({PATH_SUM})" in fix, fix
    assert "UNNEST" not in fix, fix
    assert_no_minted_name(f"{refusal} {fix}")


@MODULE_LOOP
async def test_its_agg_form(shop: SlayerQueryEngine, backend: str) -> None:
    once = f"SELECT AGG({PATH_SUM}) AS once FROM orders"
    assert_rows(await run(shop, once), [(10,)], backend=backend)
    assert_rows(await run(shop, f"{once} WHERE status = 'void'"), [(2,)], backend=backend)


@MODULE_LOOP
async def test_a_metric_defined_over_the_path_is_no_plain_aggregate(shop: SlayerQueryEngine, backend: str) -> None:
    assert_rows(await run(shop, f"SELECT METRIC({PATH_SUM}) AS m FROM orders"), [(10,)], backend=backend)


@MODULE_LOOP
async def test_grouped_and_a_row_that_reaches_nothing(shop: SlayerQueryEngine, backend: str) -> None:
    response = await run(shop, f"SELECT status, AGG({PATH_SUM}) AS s FROM orders GROUP BY 1 ORDER BY 1")
    assert_rows(response, [("open", 7), ("paid", 6), ("void", 2)], backend=backend)


@MODULE_LOOP
async def test_the_same_rows_with_the_join_written_out(shop: SlayerQueryEngine, backend: str) -> None:
    joined = await run(shop, "SELECT SUM(c.id * 1) AS s FROM orders o LEFT JOIN customers c ON o.customer_id = c.id")
    assert_rows(joined, [(16,)], backend=backend)


@MODULE_LOOP
async def test_a_path_past_a_joins_alias(shop: SlayerQueryEngine) -> None:
    refusal = await _path_refusal(
        shop, "SELECT SUM(o.customers.id * 1) AS s FROM orders o JOIN customers c ON c.id = o.customer_id")
    assert _place(refusal) == "s", refusal
    assert "AGG(SUM(o.customers.id * 1))" in fix_text(refusal), refusal


@MODULE_LOOP
async def test_a_key_no_row_holds_reaches_nothing(dangling: SlayerQueryEngine, backend: str) -> None:
    response = await run(dangling, f"SELECT AGG({PATH_SUM}) AS s, AGG(COUNT(customers.id)) AS c, COUNT(*) AS n "
                                   "FROM orders")
    assert_rows(response, [(10, 4, 9)], backend=backend)


# --------------------------------------------------------------------------- #
# A to-many path has no value per row
# --------------------------------------------------------------------------- #
Door = Callable[[SlayerQueryEngine, str], Awaitable[Any]]
DOORS: dict[str, Door] = {
    "run": lambda engine, text: run(engine, text),
    "dry-run": lambda engine, text: run(engine, text, dry_run=True),
    "described": lambda engine, text: engine.describe_slayer_sql(text),
}


@MODULE_LOOP
@pytest.mark.parametrize("door", DOORS)
async def test_a_to_many_path_is_refused(shop: SlayerQueryEngine, door: str) -> None:
    text = "SELECT region, SUM(orders.amount) AS s FROM customers GROUP BY 1"
    with pytest.MonkeyPatch.context() as patch:
        seal_database(patch)
        with pytest.raises(DistinctDimensionValuesError) as raised:
            await DOORS[door](shop, text)
    refusal = raised.value
    assert _place(refusal) == "s", refusal
    fix = fix_text(refusal)
    assert "AGG(SUM(orders.amount))" in fix, fix
    assert "CROSS JOIN UNNEST(orders)" in fix, fix
    shown = f"{refusal} {fix}"
    assert not [name for name in UNSPELLED if name in shown], shown
    assert_no_minted_name(shown)


@MODULE_LOOP
async def test_the_fix_returns_each_row_once(shop: SlayerQueryEngine, backend: str) -> None:
    response = await run(shop, "SELECT region, AGG(SUM(orders.amount)) AS s FROM customers GROUP BY 1 ORDER BY 1")
    assert_rows(response, [("APAC", 210.0), ("EU", 247.5), ("US", 68.0)], backend=backend)


@MODULE_LOOP
async def test_a_to_many_path_as_a_grouping_key(shop: SlayerQueryEngine, backend: str) -> None:
    response = await run(shop, "SELECT orders.status, COUNT(*) AS n FROM customers GROUP BY 1 ORDER BY 1")
    assert_rows(response, [("open", 2), ("paid", 3), ("void", 1)], backend=backend)
    assert [w.kind for w in response.warnings] == ["associated"]


# --------------------------------------------------------------------------- #
# A subquery's column, the relation's own fields, ossie
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_a_path_through_a_subquery(shop: SlayerQueryEngine, backend: str) -> None:
    response = await run(shop, "SELECT status, SUM(x) AS s FROM (SELECT status, customers.id * 1 AS x FROM orders) t "
                               "GROUP BY 1 ORDER BY 1")
    assert_rows(response, BY_STATUS, backend=backend)


@MODULE_LOOP
@pytest.mark.parametrize("conformance", CONFORMANCES)
async def test_the_relations_own_fields(shop: SlayerQueryEngine, backend: str, conformance: str) -> None:
    response = await run(shop, "SELECT status, SUM(amount) AS s, COUNT(*) AS n FROM orders GROUP BY 1",
                         conformance=conformance)
    assert_rows(response, [("open", 270.0, 2), ("paid", 276.5, 5), ("void", 12.0, 1)], backend=backend,
                ordered=False)
    assert response.warnings == []


@MODULE_LOOP
async def test_ossie_refuses_the_path(shop: SlayerQueryEngine) -> None:
    refusal = await refused(shop, TO_ONE, OSSIE_L2_ERROR, conformance=OSSIE)
    assert "customers.id" in refusal.construct
