"""Spec: lang/relations › A statement follows a relationship from either end; lang/entry-point › A naked aggregate
over a to-many path in a joined FROM names AGG and UNNEST."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Sequence
from typing import Any

import pytest

from slayer.core.errors import DistinctDimensionValuesError
from slayer.engine.query_engine import SlayerQueryEngine
from tests._list_fix_fixtures import assert_no_minted_name, either_end_fixture, fix_text
from tests._slayer_sql_fixtures import MODULE_LOOP, assert_rows, result_rows, run, seal_database

shop = either_end_fixture()

BY_TAG = "SELECT e AS tag, {measure} AS s FROM customers CROSS JOIN UNNEST(tags) AS e GROUP BY 1 ORDER BY 1"
ALIASED = "SELECT e AS tag, {select} FROM customers c CROSS JOIN UNNEST(c.tags) AS e GROUP BY 1{rest}"
#: What no part of a statement's refusal names.
UNSPELLED = ("__slayer_", "sql_stage_", "_r1", "distinct_dimension_values")
TODAYS_FIX = ("Read the finer dataset in FROM, declare the hop's cardinality or a covering unique key, or aggregate "
              "the statement with GROUP BY.")


async def _rows(engine: SlayerQueryEngine, text: str, want: Sequence[Sequence[Any]]) -> None:
    assert_rows(await run(engine, text), want, backend="duckdb")


# --------------------------------------------------------------------------- #
# A statement follows a relationship from either end
# --------------------------------------------------------------------------- #
@MODULE_LOOP
async def test_the_control_query(shop: SlayerQueryEngine) -> None:
    fix = fix_text(await _refusal(shop, "SELECT tier, SUM(orders.amount) AS s FROM customers GROUP BY 1 ORDER BY 1"))
    assert "AGG(SUM(orders.amount))" in fix, fix
    assert "CROSS JOIN UNNEST(orders)" in fix, fix
    await _rows(shop, "SELECT tier, AGG(SUM(orders.amount)) AS s FROM customers GROUP BY 1 ORDER BY 1",
                [("gold", 15.0), ("silver", 20.0)])


@MODULE_LOOP
@pytest.mark.parametrize("path", ["customers.orders.amount", "orders.amount"],
                         ids=["the related rows' measure", "written from the relation it starts at"])
async def test_a_measure_of_the_related_rows_beside_a_lists_elements(shop: SlayerQueryEngine, path: str) -> None:
    await _rows(shop, BY_TAG.format(measure=f"AGG(SUM({path}))"), [("a", 15.0), ("b", 35.0)])


@MODULE_LOOP
async def test_a_qualified_path_in_a_single_relation_from(shop: SlayerQueryEngine) -> None:
    await _rows(shop, "SELECT orders.customers.name AS name, COUNT(*) AS n FROM orders GROUP BY 1 ORDER BY 1",
                [("Ann", 2), ("Bob", 1)])


@MODULE_LOOP
async def test_unnest_of_a_relationship_declared_on_the_other_dataset(shop: SlayerQueryEngine) -> None:
    await _rows(shop, "SELECT c.tier, AGG(SUM(o.amount)) AS s, COUNT(*) AS n FROM customers c "
                      "CROSS JOIN UNNEST(c.orders) AS o GROUP BY 1 ORDER BY 1",
                [("gold", 15.0, 2), ("silver", 20.0, 1)])


@MODULE_LOOP
async def test_unnest_in_a_correlated_subquery(shop: SlayerQueryEngine) -> None:
    await _rows(shop, "SELECT c.id FROM customers c WHERE EXISTS (SELECT 1 FROM UNNEST(c.orders) AS o "
                      "WHERE o.amount > 6) ORDER BY 1", [(1,), (2,)])


@MODULE_LOOP
async def test_describe_lists_declared_relationships_only(shop: SlayerQueryEngine) -> None:
    listed = {}
    for relation in ("customers", "orders"):
        dataset = await shop.storage.get_dataset(relation)
        assert dataset is not None
        rows = result_rows(await run(shop, f"DESCRIBE {relation}"))
        listed[relation] = [name for name, datatype, _ in rows if "RELATIONSHIP" in datatype]
        assert listed[relation] == [edge.to for edge in dataset.relationships], rows
    assert sorted(listed["customers"] + listed["orders"]) in (["customers"], ["orders"]), listed


# --------------------------------------------------------------------------- #
# A naked aggregate over a to-many path in a joined FROM
# --------------------------------------------------------------------------- #
Door = Callable[[SlayerQueryEngine, str], Awaitable[Any]]
DOORS: dict[str, Door] = {
    "run": lambda engine, text: run(engine, text),
    "dry-run": lambda engine, text: run(engine, text, dry_run=True),
    "described": lambda engine, text: engine.describe_slayer_sql(text),
}


async def _refusal(engine: SlayerQueryEngine, text: str, *, door: str = "run") -> DistinctDimensionValuesError:
    with pytest.MonkeyPatch.context() as patch:
        seal_database(patch)
        with pytest.raises(DistinctDimensionValuesError) as raised:
            await DOORS[door](engine, text)
    return raised.value


def _place(refused: Exception) -> str | None:
    prefix = "  at "
    return next((line.removeprefix(prefix) for line in str(refused).splitlines() if line.startswith(prefix)), None)


def _assert_names_both_spellings(refused: Exception, *, path: str, aggregate: str) -> None:
    fix = fix_text(refused)
    assert f"AGG({aggregate})" in fix, fix
    assert f"CROSS JOIN UNNEST({path})" in fix, fix
    text = f"{refused} {fix}"
    for name in UNSPELLED:
        assert name not in text, text
    assert_no_minted_name(text)


@MODULE_LOOP
@pytest.mark.parametrize("door", DOORS)
async def test_a_naked_sum_over_a_to_many_path(shop: SlayerQueryEngine, door: str) -> None:
    text = "SELECT e AS tag, SUM(customers.orders.amount) AS s FROM customers CROSS JOIN UNNEST(tags) AS e GROUP BY 1"
    refused = await _refusal(shop, text, door=door)
    assert _place(refused) == "s", refused
    _assert_names_both_spellings(refused, path="customers.orders", aggregate="SUM(customers.orders.amount)")


@MODULE_LOOP
async def test_a_naked_sum_through_an_alias(shop: SlayerQueryEngine) -> None:
    refused = await _refusal(shop, ALIASED.format(select="SUM(c.orders.amount) AS s", rest=""))
    _assert_names_both_spellings(refused, path="c.orders", aggregate="SUM(c.orders.amount)")


@MODULE_LOOP
@pytest.mark.parametrize(("argument", "path"), [('c.orders."amount"', "c.orders"),
                                                ('"c"."orders"."amount"', '"c"."orders"')],
                         ids=["a quoted last segment", "every segment quoted"])
async def test_a_naked_sum_over_a_quoted_path(shop: SlayerQueryEngine, argument: str, path: str) -> None:
    refused = await _refusal(shop, ALIASED.format(select=f"SUM({argument}) AS s", rest=""))
    _assert_names_both_spellings(refused, path=path, aggregate=f"SUM({argument})")


@MODULE_LOOP
@pytest.mark.parametrize("rest", [" HAVING SUM(c.orders.amount) > 1", " ORDER BY SUM(c.orders.amount)"],
                         ids=["having", "order by"])
async def test_a_naked_sum_in_having_and_order_by(shop: SlayerQueryEngine, rest: str) -> None:
    refused = await _refusal(shop, ALIASED.format(select="COUNT(*) AS n", rest=rest))
    assert "SUM(c.orders.amount)" in (_place(refused) or ""), refused
    _assert_names_both_spellings(refused, path="c.orders", aggregate="SUM(c.orders.amount)")


@MODULE_LOOP
async def test_an_aggregate_no_join_repeats_beside_one_a_join_does(shop: SlayerQueryEngine) -> None:
    refused = await _refusal(shop, ALIASED.format(select="MAX(c.orders.amount) AS m, SUM(c.id) AS s", rest=""))
    assert _place(refused) == "m", refused
    _assert_names_both_spellings(refused, path="c.orders", aggregate="MAX(c.orders.amount)")


@MODULE_LOOP
async def test_a_path_outside_an_aggregate_beside_a_naked_aggregate_names_no_added_column(
        shop: SlayerQueryEngine) -> None:
    refused = await _refusal(shop, ALIASED.format(select="c.orders.amount AS a, SUM(c.id) AS s", rest=", 2"))
    assert fix_text(refused) == TODAYS_FIX
    for name in ("__slayer_", "sql_stage_", "_r2"):
        assert name not in str(refused), refused


@MODULE_LOOP
async def test_a_path_outside_an_aggregate_keeps_its_fix(shop: SlayerQueryEngine) -> None:
    refused = await _refusal(shop, "SELECT e AS tag, c.orders.amount AS a FROM customers c "
                                   "CROSS JOIN UNNEST(c.tags) AS e")
    assert fix_text(refused) == TODAYS_FIX
