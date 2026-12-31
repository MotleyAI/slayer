"""Spec: lang/measures › A plain aggregate reads the rows of FROM."""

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
from tests._repeated_rows import assert_none, assert_one
from tests._slayer_sql_fixtures import (
    CONFORMANCES, MODULE_LOOP, OSSIE, OSSIE_L2_ERROR, Backend, assert_rows, refused, result_rows, run, seal_database,
)
from tests._slayer_sql_shop import CUSTOMERS, ORDERS, SHOP_DS, SHOP_MODEL, shop_engine
from tests._statement_warning_fixtures import names_part, place_problems

PATH_SUM = "SUM(customers.id * 1)"
ONCE_PER_ROW = f"SELECT {PATH_SUM} AS s, AGG({PATH_SUM}) AS once FROM orders"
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
# A to-one path is a value of each row of FROM
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_a_to_one_path_once_per_row_of_from(shop: SlayerQueryEngine, backend: str) -> None:
    response = await run(shop, ONCE_PER_ROW)
    assert_rows(response, [(16, 10)], backend=backend)
    warning = assert_one(response.warnings, texts=(PATH_SUM, f"AGG({PATH_SUM})"))
    assert place_problems(warning, names=["s"]) == []


@MODULE_LOOP
async def test_grouped_and_a_row_that_reaches_nothing(shop: SlayerQueryEngine, backend: str) -> None:
    response = await run(shop, f"SELECT status, {PATH_SUM} AS s FROM orders GROUP BY 1 ORDER BY 1")
    assert_rows(response, BY_STATUS, backend=backend)


@MODULE_LOOP
async def test_the_same_rows_with_the_join_written_out(shop: SlayerQueryEngine, backend: str) -> None:
    joined = await run(shop, "SELECT SUM(c.id * 1) AS s FROM orders o LEFT JOIN customers c ON o.customer_id = c.id")
    assert_rows(joined, [(16,)], backend=backend)
    assert_rows(await run(shop, f"SELECT {PATH_SUM} AS s FROM orders"), result_rows(joined), backend=backend)


@MODULE_LOOP
async def test_aggregates_beside_one_another_read_the_same_rows(shop: SlayerQueryEngine, backend: str) -> None:
    select = "SELECT COUNT(DISTINCT customers.id) AS d, MAX(customers.id) AS m"
    alone = await run(shop, f"{select} FROM orders")
    assert_rows(alone, [(4, 4)], backend=backend)
    assert_none(alone.warnings)
    beside = await run(shop, f"{select}, {PATH_SUM} AS s FROM orders")
    assert_rows(beside, [(4, 4, 16)], backend=backend)
    warning = assert_one(beside.warnings, texts=(PATH_SUM,))
    assert names_part(warning.location, ["s"]), warning.location
    assert not names_part(warning.location, ["d", "m"]), warning.location


@MODULE_LOOP
async def test_a_null_key_reaches_nothing_and_keeps_its_row(shop: SlayerQueryEngine, backend: str) -> None:
    response = await run(shop, f"SELECT {PATH_SUM} AS s, COUNT(customers.id) AS c, COUNT(*) AS n FROM orders")
    assert_rows(response, [(16, 7, 8)], backend=backend)


@MODULE_LOOP
async def test_a_key_no_row_holds_reaches_nothing_and_keeps_its_row(dangling: SlayerQueryEngine,
                                                                    backend: str) -> None:
    response = await run(dangling, f"SELECT {PATH_SUM} AS s, COUNT(customers.id) AS c, COUNT(*) AS n FROM orders")
    assert_rows(response, [(16, 7, 9)], backend=backend)
    grouped = await run(dangling, f"SELECT status, {PATH_SUM} AS s, COUNT(*) AS n FROM orders GROUP BY 1 ORDER BY 1")
    assert_rows(grouped, [("open", 7, 2), ("paid", 7, 6), ("void", 2, 1)], backend=backend)


# --------------------------------------------------------------------------- #
# A to-many path has no value per row
# --------------------------------------------------------------------------- #
Door = Callable[[SlayerQueryEngine, str], Awaitable[Any]]
DOORS: dict[str, Door] = {
    "run": lambda engine, text: run(engine, text),
    "dry-run": lambda engine, text: run(engine, text, dry_run=True),
    "described": lambda engine, text: engine.describe_slayer_sql(text),
}


def _place(refusal: Exception) -> str | None:
    prefix = "  at "
    return next((line.removeprefix(prefix) for line in str(refusal).splitlines() if line.startswith(prefix)), None)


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
    refusal = await refused(shop, ONCE_PER_ROW, OSSIE_L2_ERROR, conformance=OSSIE)
    assert "customers.id" in refusal.construct
